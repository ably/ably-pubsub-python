"""The relay workflow, ``ablyRelayWorkflow`` (TMPRW).

A worker that upgrades this package replays running relays on the new code, and a relay runs as long as
its source. Change the commands this workflow makes (its activities, the signal to the source,
Continue-As-New and how it ends) only behind ``workflow.patched()``. Keep its input, including the state
it carries across Continue-As-New, and the completion signal readable by the relay workflows of other
releases and other languages.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ActivityError, ApplicationError, is_cancelled_exception

from ably.pubsub.server.temporal._common.activity_options import from_wire, retry_from_wire
from ably.pubsub.server.temporal._common.relay import (
    RELAY_ACTIVITY_NAME,
    RELAY_COMPLETED_SIGNAL,
    RELAY_ROUTE_FAILED_TYPE,
    RELAY_WORKFLOW_TYPE,
    RelayRouteOutcome,
)

DEFAULT_RELAY_ACTIVITY_OPTIONS: dict[str, Any] = {
    'start_to_close_timeout': timedelta(hours=1),
    'heartbeat_timeout': timedelta(seconds=30),
}
"""The options the relay activities run with by default, apart from the retry policy (TMPRW2)."""

DEFAULT_RELAY_RETRY: dict[str, Any] = {'initialInterval': 1000, 'maximumInterval': 10_000, 'maximumAttempts': 30}
"""The relay activities' default retry policy, in the JSON form of activity options (TMPRW2)."""


@workflow.defn(name=RELAY_WORKFLOW_TYPE)
class AblyRelayWorkflow:
    """The relay workflow, started by ``start_ably_relay()`` as a child of the source workflow.

    It runs one chain of relay activities for each route, concurrently, each from its route's last
    checkpoint, until the source workflow has closed or every route has failed. Register it on the worker,
    which ``AblyRelayPlugin`` does.
    """

    def __init__(self) -> None:
        self.__answered: str | None = None
        self.__started = 0
        self.__suggested_at: int | None = None
        self.__running: set[int] = set()

    @workflow.run
    async def run(self, input: dict[str, Any]) -> None:
        source_workflow_id: str = input['sourceWorkflowId']
        routes: list[dict[str, Any]] = input['routes']
        state: list[dict[str, Any]] = input.get('state') or [
            {'status': 'running', 'offset': 0, 'handoff': None, 'runId': input['sourceRunId'], 'skipped': 0}
            for _ in routes
        ]
        self.__answered = input.get('answered')
        wire_options = input.get('activityOptions') or {}
        options = {
            **DEFAULT_RELAY_ACTIVITY_OPTIONS,
            **from_wire(wire_options),
            # The fields of the retry policy are applied over the default one by one (TMPRW2).
            'retry_policy': retry_from_wire({**DEFAULT_RELAY_RETRY, **(wire_options.get('retry') or {})}),
        }

        async def answer_completion() -> None:
            """Answers a run's ``complete()`` call once every route has relayed its event or failed (TMPRW5)."""
            relaying = [route for route in state if route['status'] != 'failed']
            run_id = relaying[0].get('completedRunId') if relaying else None
            if (run_id is None or run_id == self.__answered
                    or any(route.get('completedRunId') != run_id or route['status'] == 'source-closed'
                           for route in relaying)):
                return
            # Set before the signal is sent, so that a route returning meanwhile doesn't send it again.
            self.__answered = run_id
            await _signal_source(source_workflow_id, run_id, {
                'sourceRunId': input['sourceRunId'],
                'completedRunId': run_id,
                'routes': _outcomes(routes, state),
            })

        async def relay_route(index: int) -> None:
            route = routes[index]
            while state[index]['status'] == 'running' and not self.__ready_to_continue():
                activity = self.__started
                self.__started += 1
                self.__running.add(activity)
                current = state[index]
                try:
                    result = await workflow.execute_activity(RELAY_ACTIVITY_NAME, {
                        'sourceWorkflowId': source_workflow_id,
                        'route': route,
                        'routeIndex': index,
                        'checkpoint': {'offset': current['offset'], 'handoff': current['handoff'],
                                       'runId': current['runId']},
                        'options': input.get('checkpoints'),
                    }, **options)
                    completed_run_id = result.get('completedRunId') or current.get('completedRunId')
                    state[index] = {
                        'status': 'source-closed' if result['status'] == 'source-closed' else 'running',
                        'offset': result['offset'],
                        'handoff': result.get('handoff'),
                        'runId': result['runId'],
                        'skipped': current.get('skipped', 0) + result.get('skipped', 0),
                        **({'completedRunId': completed_run_id} if completed_run_id else {}),
                    }
                except Exception as err:
                    # A route whose activity fails without being retried stops, and the others carry on.
                    if is_cancelled_exception(err) or not isinstance(err, ActivityError):
                        raise
                    error = _failure_of(err)
                    state[index] = {**current, 'status': 'failed', 'error': error}
                    workflow.logger.warning('Ably: a relay route failed, so the relay has stopped relaying it',
                                            extra={'route': index, 'errorType': error.get('type')})
                finally:
                    self.__running.discard(activity)
                await answer_completion()

        await asyncio.gather(*(relay_route(index) for index in range(len(routes))))

        if any(route['status'] == 'running' for route in state):
            workflow.continue_as_new({**input, 'state': state,
                                      **({'answered': self.__answered} if self.__answered else {})})
        outcomes = _outcomes(routes, state)
        if all(route['status'] == 'failed' for route in state):
            # No run is known to be current, so the signal goes to the latest run (TMPRW6a).
            await _signal_source(source_workflow_id, None, {'sourceRunId': input['sourceRunId'],
                                                            'routes': outcomes})
        failed = [route for route in outcomes if route['status'] == 'failed']
        if failed:
            details = ' '.join(f'Channel {route["channel"]}: {route.get("error", {}).get("message")}'
                               for route in failed)
            raise ApplicationError(
                f'Ably: {len(failed)} of {len(outcomes)} relay routes failed. {details}',
                outcomes, type=RELAY_ROUTE_FAILED_TYPE, non_retryable=True)

    def __ready_to_continue(self) -> bool:
        """Whether Temporal has suggested Continue-As-New and every activity started before the suggestion
        has returned (TMPRW4)."""
        if not workflow.info().is_continue_as_new_suggested():
            return False
        if self.__suggested_at is None:
            self.__suggested_at = self.__started
        return not any(activity < self.__suggested_at for activity in self.__running)


def _outcomes(routes: list[dict[str, Any]], state: list[dict[str, Any]]) -> list[RelayRouteOutcome]:
    outcomes: list[RelayRouteOutcome] = []
    for route, route_state in zip(routes, state):
        outcome: RelayRouteOutcome = {
            'channel': route['channel'],
            'topics': route['topics'],
            'status': 'failed' if route_state['status'] == 'failed' else 'completed',
            'skipped': route_state.get('skipped', 0),
        }
        if route_state.get('error'):
            outcome['error'] = route_state['error']
        outcomes.append(outcome)
    return outcomes


def _failure_of(err: ActivityError) -> dict[str, str]:
    """The message and type of the error that a relay activity failed with."""
    cause = err.cause
    if isinstance(cause, ApplicationError):
        return {'message': cause.message, **({'type': cause.type} if cause.type else {})}
    failure = cause or err
    return {'message': getattr(failure, 'message', None) or str(failure)}


async def _signal_source(source_workflow_id: str, run_id: str | None, signal: dict[str, Any]) -> None:
    """Tells the source workflow how each route stands. The run may have closed, so a failure to signal it
    is logged rather than failing the relay (TMPRW5c)."""
    try:
        await workflow.get_external_workflow_handle(source_workflow_id, run_id=run_id).signal(
            RELAY_COMPLETED_SIGNAL, signal)
    except Exception as err:
        if is_cancelled_exception(err):
            raise
        workflow.logger.warning('Ably: the relay could not tell the source workflow how its routes ended',
                                extra={'sourceWorkflowId': source_workflow_id, 'error': str(err)})
