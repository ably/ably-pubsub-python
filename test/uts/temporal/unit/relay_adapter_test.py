"""Derived from uts/temporal/unit/relay_adapter.md in ably/specification.

Spec points: TMPRD3, TMPRD4a, TMPRD4b, TMPRD4c, TMPRD4d, TMPRD4e

The adapter is created directly from its factory, with a fake channel. Events are `RelayEvent`s, the
Python form of the spec's `{ topic, offset, data }`.
"""

import asyncio

import pytest
from temporalio.exceptions import ApplicationError

from ably.pubsub.server.temporal import (
    RELAY_UNSUPPORTED_EVENT_TYPE,
    RelayEvent,
    publish_per_event,
    unsupported_relay_event,
)
from ably.pubsub.util.exceptions import AblyException
from test.uts.temporal.helpers.relay_harness import FakeChannel


def new_adapter():
    channel = FakeChannel('chat')
    return channel, publish_per_event()(channel, None)


# UTS: temporal/unit/TMPRD3/unsupported-event-0
def test_tmprd3_unsupported_event():
    failure = unsupported_relay_event('binary data')

    assert isinstance(failure, ApplicationError)
    assert failure.type == 'AblyRelayUnsupportedEvent'
    assert failure.type == RELAY_UNSUPPORTED_EVENT_TYPE
    assert failure.non_retryable is True
    assert failure.message == 'binary data'


# UTS: temporal/unit/TMPRD4a/publish-per-event-0
async def test_tmprd4a_publish_per_event():
    channel, adapter = new_adapter()
    channel.hold_publishes()
    result_of_write = adapter.write(RelayEvent(topic='agent', offset=0, data={'text': 'a'}))
    adapter.write(RelayEvent(topic='status', offset=1, data='b'))
    flushing = asyncio.ensure_future(adapter.flush())
    await asyncio.sleep(0)
    assert not flushing.done()
    channel.release_publishes()
    flushed = await flushing

    assert result_of_write is None
    assert channel.published == [
        {'name': 'agent', 'data': {'text': 'a'}},
        {'name': 'status', 'data': 'b'},
    ]
    assert flushed == {'handoff': None}


# UTS: temporal/unit/TMPRD4b/close-0
async def test_tmprd4b_close():
    channel, adapter = new_adapter()
    adapter.write(RelayEvent(topic='agent', offset=0, data='a'))
    closed = await adapter.close()

    assert len(channel.published) == 1
    assert closed == {'handoff': None}


# UTS: temporal/unit/TMPRD4c/publish-failure-0
async def test_tmprd4c_publish_failure():
    channel, adapter = new_adapter()
    publish_error = AblyException('rejected', 401, 40160)
    channel.fail_publishes_with(publish_error)

    adapter.write(RelayEvent(topic='agent', offset=0, data='a'))
    with pytest.raises(AblyException) as flush_error:
        await adapter.flush()
    with pytest.raises(AblyException) as write_error:
        adapter.write(RelayEvent(topic='agent', offset=1, data='b'))
    with pytest.raises(AblyException) as close_error:
        await adapter.close()

    assert flush_error.value is publish_error
    assert write_error.value is publish_error
    assert close_error.value is publish_error


# UTS: temporal/unit/TMPRD4d/after-close-0
async def test_tmprd4d_after_close():
    channel, adapter = new_adapter()
    await adapter.close()
    with pytest.raises(Exception) as write_error:
        adapter.write(RelayEvent(topic='agent', offset=0, data='a'))
    with pytest.raises(Exception) as flush_error:
        await adapter.flush()
    with pytest.raises(Exception) as close_error:
        await adapter.close()

    assert channel.published == []
    assert write_error.value is not None
    assert flush_error.value is not None
    assert close_error.value is not None


# UTS: temporal/unit/TMPRD4e/no-abort-0
def test_tmprd4e_no_abort():
    _, adapter = new_adapter()

    assert not hasattr(adapter, 'abort')
