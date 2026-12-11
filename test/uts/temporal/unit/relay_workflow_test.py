"""Derived from uts/temporal/unit/relay_workflow.md in ably/specification.

Spec points: TMPR2a, TMPRW1b, TMPRW2, TMPRW3, TMPRW3a, TMPRW3b, TMPRW5, TMPRW5a, TMPRW5b, TMPRW5c, TMPRW6a,
TMPRW6b, TMPRW6c

`ablyRelayWorkflow` runs on the session's local Temporal dev server, with a scripted `ably.relay.route`
stub and a signal recorder workflow standing in for the source (helpers/relay_harness.py).
"""

import pytest
from temporalio.exceptions import ApplicationError

from test.uts.temporal.helpers.relay_harness import (
    SIGNALLED,
    RelayWorkflowEnv,
    gated,
    route_done,
    route_result,
)

pytestmark = pytest.mark.timeout(60)

ROUTE_A = {'topics': ['agent'], 'adapter': 'events', 'channel': 'chat-a'}
ROUTE_B = {'topics': ['status'], 'adapter': 'events', 'channel': 'chat-b'}


# UTS: temporal/unit/TMPRW1b/initial-state-0
async def test_tmprw1b_initial_state(temporal_client):
    env = RelayWorkflowEnv(temporal_client)
    run = await env.run_relay(lambda env: env.source_input([ROUTE_A]), [[
        route_result('checkpoint', 4, 'r1', handoff='h4'),
        route_result('source-closed', 6, 'r1'),
    ]])
    calls = run.relay.calls

    assert len(calls) == 2
    assert calls[0].name == 'ably.relay.route'
    assert calls[0].input == {
        'sourceWorkflowId': env.source_workflow_id, 'route': ROUTE_A, 'routeIndex': 0,
        'checkpoint': {'offset': 0, 'handoff': None, 'runId': env.source_run_id},
        'options': {'checkpointBudget': 10},
    }
    assert calls[1].input['checkpoint'] == {'offset': 4, 'handoff': 'h4', 'runId': 'r1'}
    assert run.relay.failure is None
    assert run.relay.task_failure is None
    assert run.signals == []


# UTS: temporal/unit/TMPRW2/activity-options-0
async def test_tmprw2_activity_options(temporal_client):
    default_run = await RelayWorkflowEnv(temporal_client).run_relay(
        lambda env: env.source_input([ROUTE_A]), [[route_result('source-closed', 0, 'r1')]])
    # The options cross from start_ably_relay in their JSON form, as the TypeScript SDK writes them.
    custom_run = await RelayWorkflowEnv(temporal_client).run_relay(
        lambda env: env.source_input([ROUTE_A], {'heartbeatTimeout': '5 seconds',
                                                 'retry': {'maximumAttempts': 3}}),
        [[route_result('source-closed', 0, 'r1')]])

    d = default_run.relay.scheduled[0]
    assert d.start_to_close_timeout_ms == 3_600_000
    assert d.heartbeat_timeout_ms == 30_000
    assert d.retry.initial_interval.ToMilliseconds() == 1000
    assert d.retry.maximum_interval.ToMilliseconds() == 10_000
    assert d.retry.maximum_attempts == 30

    c = custom_run.relay.scheduled[0]
    assert c.start_to_close_timeout_ms == 3_600_000
    assert c.heartbeat_timeout_ms == 5000
    assert c.retry.initial_interval.ToMilliseconds() == 1000
    assert c.retry.maximum_interval.ToMilliseconds() == 10_000
    assert c.retry.maximum_attempts == 3


# UTS: temporal/unit/TMPRW5/answer-completion-0
async def test_tmprw5_answer_completion(temporal_client):
    env = RelayWorkflowEnv(temporal_client)

    def results(env):
        r = env.source_run_id
        return [
            [route_result('checkpoint', 3, r, skipped=1),
             route_result('completed', 5, r, completed_run_id=r, skipped=1),
             gated(SIGNALLED, route_result('completed', 7, r, completed_run_id=r)),
             gated(SIGNALLED, route_result('source-closed', 7, r))],
            [route_result('completed', 2, r, completed_run_id=r),
             gated(SIGNALLED, route_result('source-closed', 2, r))],
        ]

    run = await env.run_relay(lambda env: env.source_input([ROUTE_A, ROUTE_B]), results)
    r = env.source_run_id

    assert run.signals == [{
        'sourceRunId': r,
        'completedRunId': r,
        'routes': [
            {'channel': 'chat-a', 'topics': ['agent'], 'status': 'completed', 'skipped': 2},
            {'channel': 'chat-b', 'topics': ['status'], 'status': 'completed', 'skipped': 0},
        ],
    }]
    assert run.relay.failure is None


# UTS: temporal/unit/TMPRW5c/signal-not-delivered-0
async def test_tmprw5c_signal_not_delivered(temporal_client):
    env = RelayWorkflowEnv(temporal_client)

    def results(env):
        r = env.source_run_id
        return [[route_result('completed', 2, r, completed_run_id=r), route_result('source-closed', 2, r)]]

    # The signal recorder closes before the relay answers.
    run = await env.run_relay(lambda env: env.source_input([ROUTE_A]), results,
                              before=lambda env: env.close_source())

    assert run.relay.failure is None
    assert len(run.relay.calls) == 2
    warnings = [line for line in run.log if line.level == 'WARN'
                and line.attributes.get('sourceWorkflowId') == env.source_workflow_id]
    assert len(warnings) == 1
    assert warnings[0].attributes.get('error')


# UTS: temporal/unit/TMPRW3b/route-failure-0
async def test_tmprw3b_route_failure(temporal_client):
    env = RelayWorkflowEnv(temporal_client)

    def results(env):
        r = env.source_run_id
        return [
            [ApplicationError('rejected', type='AblyError', non_retryable=True)],
            [gated(route_done(0), route_result('completed', 2, r, completed_run_id=r)),
             gated(SIGNALLED, route_result('source-closed', 2, r))],
        ]

    run = await env.run_relay(lambda env: env.source_input([ROUTE_A, ROUTE_B]), results)
    r = env.source_run_id
    outcomes = [
        {'channel': 'chat-a', 'topics': ['agent'], 'status': 'failed', 'skipped': 0,
         'error': {'message': 'rejected', 'type': 'AblyError'}},
        {'channel': 'chat-b', 'topics': ['status'], 'status': 'completed', 'skipped': 0},
    ]

    assert run.signals == [{'sourceRunId': r, 'completedRunId': r, 'routes': outcomes}]
    assert len([call for call in run.relay.calls if call.input['routeIndex'] == 1]) == 2
    failure = run.relay.failure.cause
    assert failure.type == 'AblyRelayRouteFailed'
    assert failure.non_retryable is True
    assert 'chat-a' in failure.message
    assert 'rejected' in failure.message
    assert failure.details[0] == outcomes


# UTS: temporal/unit/TMPRW6a/all-routes-failed-0
async def test_tmprw6a_all_routes_failed(temporal_client):
    env = RelayWorkflowEnv(temporal_client)
    run = await env.run_relay(
        lambda env: env.source_input([ROUTE_A]),
        [[ApplicationError('bad', type='AblyRelayInvalidAdapter', non_retryable=True)]])

    assert run.signals == [{
        'sourceRunId': env.source_run_id,
        'routes': [{'channel': 'chat-a', 'topics': ['agent'], 'status': 'failed', 'skipped': 0,
                    'error': {'message': 'bad', 'type': 'AblyRelayInvalidAdapter'}}],
    }]
    assert run.relay.failure.cause.type == 'AblyRelayRouteFailed'
