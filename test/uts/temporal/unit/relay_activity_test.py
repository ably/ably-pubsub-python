"""Derived from uts/temporal/unit/relay_activity.md in ably/specification.

Spec points: TMPRA1c, TMPRA3a, TMPRA3b, TMPRA3c, TMPRA3d, TMPRA4, TMPRA4a, TMPRA4b, TMPRA4c, TMPRA5a,
TMPRA5b, TMPRA5c, TMPRA6a, TMPRA6b, TMPRA6c, TMPRA7a, TMPRA7b, TMPRA7c, TMPRA8a, TMPRA8b, TMPRA8c, TMPRA9,
TMPRA11

The relay activity runs in an activity context with a fake pool, a fake source and recording adapters. The
fake source is given to the activity through `create_relay_activities(open_source=...)`, and fake timers
through its `clock=`. A Temporal cancellation reaches a Python activity as `asyncio.CancelledError`.
"""

import asyncio
import dataclasses
import json
from types import SimpleNamespace

import pytest

from ably.pubsub.server.temporal import RelayEvent, unsupported_relay_event
from ably.pubsub.util.exceptions import AblyException
from test.uts.helpers.client import poll_until
from test.uts.helpers.clock import FakeClock
from test.uts.temporal.helpers.activity_harness import activity_context
from test.uts.temporal.helpers.relay_harness import (
    FakePool,
    FakeSource,
    FakeSourceRun,
    RecordingAdapterLog,
    recording_adapter,
    relay_activity,
    run_with,
)

ROUTE = {'topics': ['agent'], 'adapter': 'events', 'channel': 'chat'}
HOUR_MS = 3_600_000


def relay_input(checkpoint=None, options=None, route=None):
    return {'sourceWorkflowId': 'wf', 'route': route or ROUTE, 'routeIndex': 0,
            'checkpoint': checkpoint or {'offset': 0, 'handoff': None, 'runId': 'run-1'},
            'options': options or {}}


class Relay:
    def __init__(self, clock=None):
        self.pool = FakePool()
        self.log = RecordingAdapterLog()
        self.adapters = {'events': recording_adapter(self.log)}
        self.source = FakeSource()
        self.clock = clock

    def context(self, start_to_close_timeout_ms=HOUR_MS):
        return activity_context(clock=self.clock, start_to_close_timeout_ms=start_to_close_timeout_ms)

    async def run(self, input, context=None):
        context = context or self.context()
        return await context.run(relay_activity(self.pool, self.adapters, self.source, self.clock), input)

    def start(self, input, context):
        return asyncio.ensure_future(
            context.run(relay_activity(self.pool, self.adapters, self.source, self.clock), input))


async def settle(passes=20):
    for _ in range(passes):
        await asyncio.sleep(0)


async def noop():
    pass


# UTS: temporal/unit/TMPRA3a/unknown-adapter-0
async def test_tmpra3a_unknown_adapter():
    relay = Relay()
    relay.source.runs['run-1'] = run_with('run-1', [0])
    with pytest.raises(Exception) as failure:
        await relay.run(relay_input(route={**ROUTE, 'adapter': 'missing'}))

    assert failure.value.type == 'AblyRelayUnknownAdapter'
    assert failure.value.non_retryable is True
    assert 'missing' in failure.value.message
    assert 'events' in failure.value.message
    assert relay.source.subscriptions == []


# UTS: temporal/unit/TMPRA3c/invalid-adapter-0
async def test_tmpra3c_invalid_adapter():
    relay = Relay()

    def fn(*_args):
        return None

    for returned in [None, SimpleNamespace(write=fn, flush=fn),
                     SimpleNamespace(write=fn, flush=fn, close=fn, abort='no')]:
        relay.adapters['bad'] = lambda channel, handoff, returned=returned: returned
        relay.source.runs['run-1'] = run_with('run-1', [0])
        with pytest.raises(Exception) as failure:
            await relay.run(relay_input(route={**ROUTE, 'adapter': 'bad'}))
        assert failure.value.type == 'AblyRelayInvalidAdapter'
        assert failure.value.non_retryable is True

    assert relay.pool.channels['chat'].released == 3


# UTS: temporal/unit/TMPRA4/relay-to-completion-0
async def test_tmpra4_relay_to_completion():
    relay = Relay()
    relay.source.runs['run-2'] = FakeSourceRun('run-2', [
        {'topic': 'agent', 'offset': 5, 'data': {'text': 'a'}},
        {'topic': '__ably', 'offset': 6, 'data': {'type': '__ably_wake'}},
        {'topic': 'agent', 'offset': 7, 'data': 'b'},
        {'topic': '__ably', 'offset': 8, 'data': {'type': '__ably_completion', 'runId': 'run-2'}},
        {'topic': 'agent', 'offset': 9, 'data': 'after'},
    ])

    result = await relay.run(relay_input({'offset': 5, 'handoff': 'h0', 'runId': 'run-2'}))

    assert relay.source.subscriptions == [{'runId': 'run-2', 'topics': ['agent', '__ably'], 'fromOffset': 5}]
    assert relay.log.created == [{'channel': 'chat', 'handoff': 'h0'}]
    assert relay.log.calls == ['write:5', 'write:7', 'close']
    assert relay.log.written[0] == RelayEvent(topic='agent', offset=5, data={'text': 'a'})
    assert result == {'status': 'completed', 'offset': 9, 'handoff': 'h1', 'runId': 'run-2', 'skipped': 0,
                      'completedRunId': 'run-2'}
    assert relay.pool.channels['chat'].released == 1


# UTS: temporal/unit/TMPRA5a/skip-unsupported-0
async def test_tmpra5a_skip_unsupported():
    relay = Relay()

    def on_write(event):
        if event.offset == 1:
            raise unsupported_relay_event('secret reason')

    relay.adapters['events'] = recording_adapter(relay.log, on_write=on_write)
    relay.source.runs['run-1'] = run_with('run-1', [0, 1, 2], open=True)
    context = relay.context()

    result = await relay.run(relay_input(options={'checkpointBudget': 2}), context)

    assert result['status'] == 'checkpoint'
    assert result['offset'] == 3
    assert result['skipped'] == 1
    assert relay.log.calls == ['write:0', 'write:1', 'write:2', 'flush']
    warning = next(line for line in context.log if line.level == 'WARN')
    assert warning.attributes == {'route': 0, 'adapter': 'events', 'topic': 'agent', 'offset': 1}
    assert 'secret reason' not in json.dumps(dataclasses.asdict(warning))


# UTS: temporal/unit/TMPRA5b/async-write-0
async def test_tmpra5b_async_write():
    relay = Relay()

    async def flush():
        return {'handoff': None}

    # An `async def write()` returns a coroutine, Python's equivalent of a promise.
    relay.adapters['events'] = lambda channel, handoff: SimpleNamespace(
        write=lambda event: noop(), flush=flush, close=flush)
    relay.source.runs['run-1'] = run_with('run-1', [0])
    with pytest.raises(Exception) as failure:
        await relay.run(relay_input())

    assert failure.value.type == 'AblyRelayInvalidAdapter'
    assert failure.value.non_retryable is True


# UTS: temporal/unit/TMPRA5c/write-error-0
async def test_tmpra5c_write_error():
    relay = Relay()

    def on_write(event):
        raise AblyException('chat is rejected', 401, 40160)

    relay.adapters['events'] = recording_adapter(relay.log, with_abort=True, on_write=on_write)
    relay.source.runs['run-1'] = run_with('run-1', [0])
    context = relay.context()
    with pytest.raises(Exception) as failure:
        await relay.run(relay_input(), context)

    assert failure.value.type == 'AblyError'
    assert failure.value.non_retryable is True
    assert relay.log.calls == ['write:0', 'abort']
    assert relay.pool.channels['chat'].released == 1
    for line in context.log:
        if line.message.startswith('Ably: '):
            assert 'chat' not in json.dumps(dataclasses.asdict(line), default=str)


# UTS: temporal/unit/TMPRA8a/abort-throws-0
async def test_tmpra8a_abort_throws():
    relay = Relay()

    def write(event):
        raise Exception('write failed')

    def abort():
        raise TypeError('abort failed')

    async def flush():
        return {'handoff': None}

    relay.adapters['events'] = lambda channel, handoff: SimpleNamespace(
        write=write, flush=flush, close=flush, abort=abort)
    relay.source.runs['run-1'] = run_with('run-1', [0])
    context = relay.context()
    with pytest.raises(Exception) as failure:
        await relay.run(relay_input(), context)

    assert 'write failed' in str(failure.value)
    warning = next(line for line in context.log if line.level == 'WARN')
    assert warning.attributes['errorType'] == 'TypeError'


# UTS: temporal/unit/TMPRA6a/budget-checkpoint-0
async def test_tmpra6a_budget_checkpoint():
    relay = Relay()
    relay.source.runs['run-1'] = run_with('run-1', [0, 1, 2, 3], open=True)

    result = await relay.run(relay_input(options={'checkpointBudget': 3}))

    assert relay.log.calls == ['write:0', 'write:1', 'write:2', 'flush']
    assert result == {'status': 'checkpoint', 'offset': 3, 'handoff': 'h1', 'runId': 'run-1', 'skipped': 0}


# UTS: temporal/unit/TMPRA6b/idle-checkpoint-0
async def test_tmpra6b_idle_checkpoint():
    clock = FakeClock()
    relay = Relay(clock)
    relay.source.runs['run-1'] = run_with('run-1', [], open=True)

    pending = relay.start(relay_input(options={'idleCheckpointMs': 1000}), relay.context())
    await clock.settle()
    await clock.advance(5000)
    assert not pending.done()
    relay.source.append('run-1', {'topic': 'agent', 'offset': 0, 'data': 'e0'})
    await clock.settle()
    await clock.advance(999)
    assert not pending.done()
    await clock.advance(1)
    result = await pending
    await settle()

    assert result == {'status': 'checkpoint', 'offset': 1, 'handoff': 'h1', 'runId': 'run-1', 'skipped': 0}
    assert relay.source.wakes == ['run-1']


# UTS: temporal/unit/TMPRA6c/deadline-checkpoint-0
async def test_tmpra6c_deadline_checkpoint():
    clock = FakeClock()
    relay = Relay(clock)
    relay.source.runs['run-1'] = run_with('run-1', [0], open=True)

    # Timeout 20 s: the margin is min(10 s, 4 s) = 4 s, so the deadline is 16 s after the start.
    pending = relay.start(relay_input(options={'idleCheckpointMs': HOUR_MS}),
                          relay.context(start_to_close_timeout_ms=20_000))
    await clock.settle()
    await clock.advance(15_999)
    assert not pending.done()
    await clock.advance(1)
    result = await pending

    assert result['status'] == 'checkpoint'
    assert result['offset'] == 1
    assert relay.log.calls == ['write:0', 'flush']


# UTS: temporal/unit/TMPRA7a/continue-as-new-0
async def test_tmpra7a_continue_as_new():
    relay = Relay()
    relay.source.runs['run-1'] = run_with('run-1', [0, 1], next={'runId': 'run-2', 'freshStream': False})
    relay.source.runs['run-2'] = FakeSourceRun('run-2', [
        {'topic': 'agent', 'offset': 2, 'data': 'e2'},
        {'topic': '__ably', 'offset': 3, 'data': {'type': '__ably_completion', 'runId': 'run-2'}},
    ])

    result = await relay.run(relay_input())

    assert relay.source.subscriptions == [
        {'runId': 'run-1', 'topics': ['agent', '__ably'], 'fromOffset': 0},
        {'runId': 'run-2', 'topics': ['agent', '__ably'], 'fromOffset': 2},
    ]
    assert len(relay.log.created) == 1
    assert relay.log.calls == ['write:0', 'write:1', 'write:2', 'close']
    assert result['status'] == 'completed'
    assert result['runId'] == 'run-2'
    assert result['completedRunId'] == 'run-2'


# UTS: temporal/unit/TMPRA7b/retried-run-0
async def test_tmpra7b_retried_run():
    relay = Relay()
    relay.source.runs['run-1'] = run_with('run-1', [0, 1], next={'runId': 'run-2', 'freshStream': True})

    result = await relay.run(relay_input())

    assert relay.log.calls == ['write:0', 'write:1', 'close']
    assert result == {'status': 'checkpoint', 'offset': 0, 'handoff': None, 'runId': 'run-2', 'skipped': 0}


# UTS: temporal/unit/TMPRA7c/source-closed-0
async def test_tmpra7c_source_closed():
    relay = Relay()
    relay.source.runs['run-1'] = run_with('run-1', [0], next=None)

    result = await relay.run(relay_input())

    assert relay.log.calls == ['write:0', 'close']
    assert result == {'status': 'source-closed', 'offset': 1, 'handoff': 'h1', 'runId': 'run-1', 'skipped': 0}


# UTS: temporal/unit/TMPRA8b/cancellation-0
async def test_tmpra8b_cancellation():
    relay = Relay()
    relay.source.runs['run-1'] = run_with('run-1', [0], open=True)
    relay.adapters['events'] = recording_adapter(relay.log, with_abort=True)
    context = relay.context()

    pending = relay.start(relay_input(), context)
    await poll_until(lambda: relay.log.calls == ['write:0'])
    context.cancel()
    # The Temporal cancellation of a Python activity is asyncio.CancelledError.
    with pytest.raises(asyncio.CancelledError):
        await pending
    await settle()

    assert relay.log.calls == ['write:0', 'abort']
    assert relay.source.wakes == ['run-1']
    assert relay.pool.channels['chat'].released == 1
    assert [call for call in relay.pool.calls if call[0] != 'get'] == []


# UTS: temporal/unit/TMPRA8d/cancel-during-flush-0
async def test_tmpra8d_cancel_during_flush():
    relay = Relay()
    flushing = asyncio.Event()

    async def flush():
        flushing.set()
        await asyncio.Future()

    async def close():
        return {'handoff': None}

    relay.adapters['events'] = lambda channel, handoff: SimpleNamespace(
        write=lambda event: None, flush=flush, close=close, abort=lambda: None)
    relay.source.runs['run-1'] = run_with('run-1', [0], open=True)
    context = relay.context()

    pending = relay.start(relay_input(options={'checkpointBudget': 1}), context)
    await poll_until(flushing.is_set)
    context.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(pending, timeout=5)
