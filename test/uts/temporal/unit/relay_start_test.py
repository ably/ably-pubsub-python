"""Derived from uts/temporal/unit/relay_start.md in ably/specification.

Spec points: TMPR4, TMPR5a, TMPR5b, TMPR5c, TMPR5d, TMPR5e, TMPR6a, TMPR6b, TMPR6c, TMPR7a, TMPR7b, TMPR8a,
TMPR8b, TMPR8c, TMPR8d, TMPR8e, TMPR8f

`body` calls `start_ably_relay` with a fake stream inside the harness workflow. The worker registers
`ablyRelayWorkflow` but no relay activity, so the child relay starts but relays nothing; each test
terminates it. The options are `start_ably_relay`'s keyword arguments, the snake_case of the spec's.
"""

import asyncio
import contextlib
from datetime import timedelta

import pytest
from temporalio import workflow
from temporalio.api.enums.v1 import EventType, ParentClosePolicy

from ably.pubsub.server.temporal.workflow import AblyRelayWorkflow, start_ably_relay
from test.uts.helpers.client import wall_clock_poll_until
from test.uts.temporal.helpers.relay_harness import FakeStream, capture_workflow_log
from test.uts.temporal.helpers.workflow_harness import capture_error, run_workflow

pytestmark = pytest.mark.timeout(60)

ROUTE = {'topics': ['agent'], 'adapter': 'events', 'channel': 'chat'}


def child_events(run):
    return [event for event in run.history.events
            if event.event_type == EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED]


async def terminate_child(client, run):
    for event in child_events(run):
        with contextlib.suppress(Exception):
            await client.get_workflow_handle(
                event.start_child_workflow_execution_initiated_event_attributes.workflow_id).terminate('test over')


async def run_source(client, body):
    return await run_workflow(client, body, workflows=[AblyRelayWorkflow])


# UTS: temporal/unit/TMPR5/invalid-options-0
async def test_tmpr5_invalid_options(temporal_client):
    cases = [
        {'routes': []},                                                                  # TMPR5a
        {'routes': 'chat'},                                                              # TMPR5a
        {'routes': [ROUTE, {'topics': [], 'adapter': 'events', 'channel': 'c'}]},       # TMPR5b
        {'routes': [{'topics': ['agent', ''], 'adapter': 'events', 'channel': 'c'}]},    # TMPR5b
        {'routes': [{'topics': ['__ably'], 'adapter': 'events', 'channel': 'c'}]},       # TMPR5c
        {'routes': [{'topics': ['agent'], 'adapter': '', 'channel': 'c'}]},              # TMPR5d
        {'routes': [{'topics': ['agent'], 'adapter': 'events'}]},                        # TMPR5d
        {'routes': [ROUTE], 'checkpoint_budget': 0},                                     # TMPR5e
        {'routes': [ROUTE], 'idle_checkpoint_ms': 1.5},                                  # TMPR5e
        {'routes': [ROUTE], 'complete_timeout_ms': -1},                                  # TMPR5e
    ]
    messages = []
    for options in cases:
        stream = FakeStream()
        run = await run_source(temporal_client,
                               lambda options=options, stream=stream: capture_error(
                                   lambda: start_ably_relay(stream, **options)))
        assert run.task_failure is None, run.task_failure
        assert run.result['is_application_failure'] is True
        assert run.result['details']['code'] == 40003
        assert run.result['details']['statusCode'] == 400
        assert run.result['non_retryable'] is True
        assert child_events(run) == []
        messages.append(run.result['message'])

    # The message for the third case, the second route of which is invalid, names the route by its index.
    assert 'route 1' in messages[2]


# UTS: temporal/unit/TMPR6/start-child-0
async def test_tmpr6_start_child(temporal_client):
    stream = FakeStream()

    async def body():
        await start_ably_relay(stream, routes=[ROUTE], checkpoint_budget=5,
                               activity_options={'heartbeat_timeout': timedelta(seconds=10)})
        return workflow.info()

    run = await run_source(temporal_client, body)
    try:
        assert run.failure is None and run.task_failure is None, (run.failure, run.task_failure)
        info = run.result
        [event] = child_events(run)
        child = event.start_child_workflow_execution_initiated_event_attributes
        [child_input] = temporal_client.data_converter.payload_converter.from_payloads(child.input.payloads)

        assert child.workflow_type.name == 'ablyRelayWorkflow'
        assert child.workflow_id == f'{info.workflow_id}:ably:{info.first_execution_run_id}'
        assert child.parent_close_policy == ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON
        assert child_input == {
            'sourceWorkflowId': info.workflow_id,
            'sourceRunId': info.first_execution_run_id,
            'routes': [ROUTE],
            'checkpoints': {'checkpointBudget': 5},
            # Python writes a duration as milliseconds, which the JSON form of activity options also takes.
            'activityOptions': {'heartbeatTimeout': 10000},
        }
    finally:
        await terminate_child(temporal_client, run)


class Source:
    """A source workflow run in the background, which the test signals once it has published its
    completion event."""

    def __init__(self, client):
        self.client = client
        self.stream = FakeStream()
        self.info = None

    def start(self, body):
        async def wrapped():
            self.info = workflow.info()
            return await body(self.stream)
        return asyncio.ensure_future(run_source(self.client, wrapped))

    async def signal_after_completion_event(self, *signals):
        await wall_clock_poll_until(lambda: self.stream.published, timeout=20)
        handle = self.client.get_workflow_handle(self.info.workflow_id, run_id=self.info.run_id)
        for signal in signals:
            await handle.signal('ably.relay.completed', signal)


# UTS: temporal/unit/TMPR8/complete-succeeded-0
async def test_tmpr8_complete_succeeded(temporal_client):
    outcomes = [{'channel': 'chat', 'topics': ['agent'], 'status': 'completed', 'skipped': 0}]
    source = Source(temporal_client)

    async def body(stream):
        relay = await start_ably_relay(stream, routes=[ROUTE])
        result = await relay.complete()
        second = await capture_error(relay.complete)
        return {'result': result, 'second': second, 'published': list(stream.published),
                'runId': workflow.info().run_id}

    pending = source.start(body)
    await wall_clock_poll_until(lambda: source.stream.published, timeout=20)
    await source.signal_after_completion_event({
        'sourceRunId': source.info.first_execution_run_id, 'completedRunId': source.info.run_id,
        'routes': outcomes})
    run = await pending
    try:
        assert run.failure is None and run.task_failure is None, (run.failure, run.task_failure)
        assert run.result['published'] == [
            {'topic': '__ably', 'data': {'type': '__ably_completion', 'runId': run.result['runId']}}]
        assert run.result['result'] == {'status': 'succeeded', 'routes': outcomes}
        assert run.result['second']['details']['code'] == 40000
        assert run.result['second']['details']['statusCode'] == 400
        assert run.result['second']['non_retryable'] is True
    finally:
        await terminate_child(temporal_client, run)


# UTS: temporal/unit/TMPR7a/ignore-other-signals-0
async def test_tmpr7a_ignore_other_signals(temporal_client):
    failed = [{'channel': 'chat', 'topics': ['agent'], 'status': 'failed', 'skipped': 0,
               'error': {'message': 'x'}}]
    source = Source(temporal_client)

    async def body(stream):
        relay = await start_ably_relay(stream, routes=[ROUTE], complete_timeout_ms=600_000)
        return await relay.complete()

    with capture_workflow_log() as log:
        pending = source.start(body)
        await wall_clock_poll_until(lambda: source.stream.published, timeout=20)
        first_run_id = source.info.first_execution_run_id
        await source.signal_after_completion_event(
            {'sourceRunId': 'another-run', 'routes': []},                                   # ignored (TMPR7a)
            {'sourceRunId': first_run_id, 'completedRunId': 'another-run', 'routes': []},   # ignored (TMPR7b)
            {'sourceRunId': first_run_id, 'routes': failed},                                # answers (TMPR7b)
        )
        run = await pending
    try:
        assert run.failure is None and run.task_failure is None, (run.failure, run.task_failure)
        assert run.result == {'status': 'failed', 'routes': failed}
        assert any(line.level == 'WARN' and line.attributes.get('routes') == [0] for line in log)
    finally:
        await terminate_child(temporal_client, run)


# UTS: temporal/unit/TMPR8d/complete-timeout-0
async def test_tmpr8d_complete_timeout(temporal_client):
    stream = FakeStream()

    async def body():
        relay = await start_ably_relay(stream, routes=[ROUTE], complete_timeout_ms=1000)
        return await relay.complete()

    # The dev server does not skip time, so the test waits for the timeout.
    with capture_workflow_log() as log:
        run = await run_source(temporal_client, body)
    try:
        assert run.failure is None and run.task_failure is None, (run.failure, run.task_failure)
        assert run.result == {'status': 'timed-out', 'routes': []}
        assert any(line.level == 'WARN' and line.attributes.get('completeTimeoutMs') == 1000 for line in log)
    finally:
        await terminate_child(temporal_client, run)
