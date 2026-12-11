"""``start_ably_relay()`` and ``AblyRelay.complete()``, which run in the source workflow (TMPR4-TMPR8).

They run in the user's own workflow, so a worker that upgrades this package replays the user's running
workflows on the new code. Change the commands they make (the child workflow and the timer) only behind
``workflow.patched()``, so that those workflows still replay.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from datetime import timedelta
from typing import Any, Protocol

from temporalio import workflow

from ably.pubsub.server.temporal._common.activity_options import to_wire as activity_options_to_wire
from ably.pubsub.server.temporal._common.relay import (
    COMPLETION,
    RELAY_COMPLETED_SIGNAL,
    RELAY_TOPIC,
    RELAY_WORKFLOW_TYPE,
    AblyRelayCompletion,
    RelayRoute,
    RelayRouteOutcome,
)
from ably.pubsub.server.temporal._workflow.failure import ably_failure, invalid_argument

DEFAULT_COMPLETE_TIMEOUT_MS = 60_000


class AblyRelayStream(Protocol):
    """The part of a ``WorkflowStream`` that :func:`start_ably_relay` uses."""

    def topic(self, name: str) -> Any: ...


class AblyRelay:
    """A relay started by :func:`start_ably_relay`."""

    def __init__(self, stream: AblyRelayStream, complete_timeout_ms: int):
        self.__stream = stream
        self.__complete_timeout_ms = complete_timeout_ms
        self.__answer: list[RelayRouteOutcome] | None = None
        self.__called = False
        self.__info = workflow.info()

    def _on_completed(self, signal: Any) -> None:
        """Handles the relay's ``ably.relay.completed`` signal (TMPR7)."""
        if not isinstance(signal, Mapping):
            return
        # A relay started for an earlier workflow with the same ID would name that workflow's first run.
        if signal.get('sourceRunId') != self.__info.first_execution_run_id:
            return
        completed_run_id = signal.get('completedRunId')
        if completed_run_id is None or completed_run_id == self.__info.run_id:
            self.__answer = list(signal.get('routes') or [])

    async def complete(self) -> AblyRelayCompletion:
        """Waits until the relay has relayed every event that this run has published so far, and closed each
        route's adapter (TMPR8).

        Call it once in each run of the workflow, after the last event the run publishes, in a ``finally``
        block, so that the relay is not cut off when the run closes. It does not end the relay.

        Returns ``{"status": "succeeded" | "failed" | "timed-out", "routes": [...]}``.

        :raises ApplicationError: of type ``AblyError`` if the run has already called it.
        """
        # The relay identifies the call by its run, so a second call would be answered by the first's answer.
        if self.__called:
            raise ably_failure(
                'relay.complete() was called more than once in one run of the workflow', 40000, 400,
                'Call relay.complete() once in each run of the workflow, in a finally block around the code '
                'that publishes to the stream. Remove any other call.')
        self.__called = True
        self.__stream.topic(RELAY_TOPIC).publish({'type': COMPLETION, 'runId': self.__info.run_id})
        try:
            await workflow.wait_condition(lambda: self.__answer is not None,
                                          timeout=timedelta(milliseconds=self.__complete_timeout_ms))
        except asyncio.TimeoutError:
            pass
        if not self.__answer:
            workflow.logger.warning(
                'Ably: the relay did not confirm within complete_timeout_ms that it had relayed every event, '
                'so events may be lost when this workflow closes',
                extra={'completeTimeoutMs': self.__complete_timeout_ms})
            return {'status': 'timed-out', 'routes': []}
        outcomes = self.__answer
        failed = [index for index, route in enumerate(outcomes) if route.get('status') == 'failed']
        if failed:
            workflow.logger.warning(
                'Ably: relay routes failed, so their events after the failure were not relayed',
                extra={'routes': failed})
            return {'status': 'failed', 'routes': outcomes}
        return {'status': 'succeeded', 'routes': outcomes}


async def start_ably_relay(stream: AblyRelayStream, *, routes: Sequence[RelayRoute],
                           checkpoint_budget: int | None = None, idle_checkpoint_ms: int | None = None,
                           complete_timeout_ms: int | None = None,
                           activity_options: Mapping[str, Any] | None = None) -> AblyRelay:
    """Starts relaying a Workflow Stream to Ably channels, from the workflow that owns the stream (TMPR4).

    On the workflow's first run, it starts ``ablyRelayWorkflow`` as a child workflow that outlives this
    workflow, and waits for it to start. On a later run of the chain, after Continue-As-New or a retry,
    the relay is already running, so call it again only to get the handle for ``complete()``. The relay
    keeps the routes and options it was started with.

    The workers must register ``AblyRelayPlugin`` from ``ably.pubsub.server.temporal``, with the adapter
    that each route names.

    :param stream: The workflow's ``WorkflowStream``.
    :param routes: The routes, each ``{"topics": [...], "adapter": "...", "channel": "..."}``.
    :param checkpoint_budget: The number of events an activity relays before it checkpoints. Defaults to 100.
    :param idle_checkpoint_ms: How long an activity waits for the next event before it checkpoints.
        Defaults to 30000.
    :param complete_timeout_ms: How long ``complete()`` waits for the relay. Defaults to 60000.
    :param activity_options: Options for the relay's activities, as ``workflow.execute_activity()`` takes
        them, applied over the relay's defaults. The fields of ``retry_policy`` that are set replace the
        default policy's.
    :raises ApplicationError: of type ``AblyError`` if an option is invalid or the workflow has a cron
        schedule.
    """
    _validate(routes, {'checkpointBudget': checkpoint_budget, 'idleCheckpointMs': idle_checkpoint_ms,
                       'completeTimeoutMs': complete_timeout_ms})
    info = workflow.info()
    if info.cron_schedule:
        raise invalid_argument(
            'start_ably_relay() was called from a workflow with a cron schedule, whose runs the relay cannot '
            'follow',
            'Start the workflow from a Temporal Schedule instead of with a cron schedule. A Schedule starts '
            'each run as a workflow of its own, which gets a relay of its own.')

    relay = AblyRelay(stream, complete_timeout_ms or DEFAULT_COMPLETE_TIMEOUT_MS)
    workflow.set_signal_handler(RELAY_COMPLETED_SIGNAL, relay._on_completed)

    if info.continued_run_id is None:
        checkpoints = {key: value for key, value in (('checkpointBudget', checkpoint_budget),
                                                     ('idleCheckpointMs', idle_checkpoint_ms))
                       if value is not None}
        relay_input: dict[str, Any] = {
            'sourceWorkflowId': info.workflow_id,
            'sourceRunId': info.first_execution_run_id,
            'routes': [dict(route) for route in routes],
            'checkpoints': checkpoints,
        }
        if activity_options:
            relay_input['activityOptions'] = activity_options_to_wire(activity_options)
        await workflow.start_child_workflow(
            RELAY_WORKFLOW_TYPE, relay_input,
            id=f'{info.workflow_id}:ably:{info.first_execution_run_id}',
            parent_close_policy=workflow.ParentClosePolicy.ABANDON,
        )
    return relay


def _validate(routes: Any, numbers: Mapping[str, Any]) -> None:
    """Checks the options of :func:`start_ably_relay` (TMPR5)."""
    if not isinstance(routes, (list, tuple)) or not routes:
        raise invalid_argument(
            'start_ably_relay() was called without any routes',
            'Pass at least one route in routes, such as {"topics": ["agent"], "adapter": "events", '
            '"channel": "chat:123"}.')
    for index, route in enumerate(routes):
        topics = route.get('topics') if isinstance(route, Mapping) else None
        if (not isinstance(topics, (list, tuple)) or not topics
                or not all(isinstance(topic, str) and topic for topic in topics)):
            raise invalid_argument(
                f'start_ably_relay() route {index} has no topics, or a topic that is not a non-empty string',
                'Set the route topics to the names of the Workflow Stream topics it relays, such as ["agent"].')
        if RELAY_TOPIC in topics:
            raise invalid_argument(
                f'start_ably_relay() route {index} includes the topic {RELAY_TOPIC}, which the relay reserves '
                'for itself',
                f'Publish your events to a topic other than {RELAY_TOPIC}, and route that topic instead.')
        for field in ('adapter', 'channel'):
            value = route.get(field)
            if not isinstance(value, str) or not value:
                raise invalid_argument(
                    f'start_ably_relay() route {index} has no {field}, or one that is not a non-empty string',
                    'Set the route adapter to the name of an adapter registered in the adapters option of '
                    'AblyRelayPlugin.' if field == 'adapter' else
                    'Set the route channel to the name of the Ably channel to publish to.')
    for wire_name, value in numbers.items():
        if value is not None and not (isinstance(value, int) and not isinstance(value, bool) and value > 0):
            name = _snake_case(wire_name)
            raise invalid_argument(
                f'start_ably_relay() option {name} is not a positive integer',
                f'Set {name} to a positive integer, or leave it out to use the default.')


def _snake_case(name: str) -> str:
    return ''.join(f'_{char.lower()}' if char.isupper() else char for char in name)
