"""Derived from uts/channel_pool/unit/pool_lifecycle.md in ably/specification.

Spec points: RCP3, RCP4a, RCP5, RCP6, RCP13

`open()` and `close()` return a task that is already running, so a step the specification leaves
un-awaited (`opening = harness.pool.open()`) is the call itself. A handle operation is a coroutine, and one
the specification leaves un-awaited is started with `as_task`. Timer tests install a `FakeClock` on the pool
through the harness, which is the specification's `enable_fake_timers()`.
"""

import math

import pytest

from ably.pubsub.server import create_realtime_channel_pool, create_realtime_client
from ably.pubsub.types.connectionstate import ConnectionState
from ably.pubsub.types.testoptions import TestOptions
from ably.pubsub.util.exceptions import AblyException
from test.uts.channel_pool.helpers.pool_harness import (
    KEY,
    as_task,
    attempts_of,
    clients_for,
    expect_ably_error,
    fail_client,
    pending_reconnects,
    release_acks,
    release_held,
    setup_pool,
)
from test.uts.helpers.client import await_connection_state, poll_until
from test.uts.helpers.clock import FakeClock, settle
from test.uts.helpers.mock_websocket import ERROR_MESSAGE, MockWebSocket, connected_message

CONNECTED = ConnectionState.CONNECTED
CLOSED = ConnectionState.CLOSED


def states(harness):
    return [client.connection.state for client in harness.clients]


# UTS: channel_pool/unit/RCP13a/default-size-0
async def test_rcp13a_default_size():
    harness = setup_pool()

    await harness.pool.open()

    assert len(harness.clients) == 4


# UTS: channel_pool/unit/RCP13a1/invalid-options-0
@pytest.mark.parametrize('options', [
    {'size': 0},
    {'size': -1},
    {'size': 1.5},
    {'failed_retry_timeout_seconds': -1},
    {'failed_retry_timeout_seconds': math.nan},
    {'failed_retry_timeout_seconds': math.inf},
], ids=['size-0', 'size-negative', 'size-fractional', 'timeout-negative', 'timeout-nan', 'timeout-infinite'])
def test_rcp13a1_invalid_options(options):
    with pytest.raises(AblyException) as excinfo:
        create_realtime_channel_pool({'key': KEY}, **options)

    assert excinfo.value.code == 40003
    assert excinfo.value.status_code == 400


# UTS: channel_pool/unit/RCP3d/no-connection-before-open-0
async def test_rcp3d_no_connection_before_open():
    harness = setup_pool(size=2)

    await settle()

    assert harness.clients == []
    assert harness.attempts == []


# UTS: channel_pool/unit/RCP5c/open-connects-every-client-0
async def test_rcp5c_open_connects_every_client():
    harness = setup_pool(size=3)

    await harness.pool.open()

    assert len(harness.clients) == 3
    assert states(harness) == [CONNECTED, CONNECTED, CONNECTED]
    assert sorted(harness.attempts) == [0, 1, 2]


# UTS: channel_pool/unit/RCP5a/open-idempotent-0
async def test_rcp5a_open_idempotent():
    harness = setup_pool(size=2)

    first = harness.pool.open()
    second = harness.pool.open()
    await first
    await second

    assert second is first
    assert len(harness.clients) == 2
    assert len(harness.attempts) == 2


# UTS: channel_pool/unit/RCP5g/open-with-disconnected-client-0
async def test_rcp5g_open_with_disconnected_client():
    harness = setup_pool(size=2)
    harness.refuse.add(1)

    await harness.pool.open()

    assert harness.clients[0].connection.state == CONNECTED
    assert harness.clients[1].connection.state == ConnectionState.DISCONNECTED


# UTS: channel_pool/unit/RCP5f/open-fails-on-failed-client-0
async def test_rcp5f_open_fails_on_failed_client():
    harness = setup_pool(size=2)
    harness.reject.add(1)

    error = await expect_ably_error(harness.pool.open())
    publish_error = await expect_ably_error(harness.pool.get('chat').publish('e', 'd'))

    assert error.code == 40101
    assert error.status_code == 401
    assert harness.clients[0].connection.state == CLOSED
    assert publish_error.code == 80017


# UTS: channel_pool/unit/RCP5f/lowest-index-error-1
async def test_rcp5f_lowest_index_error():
    harness = setup_pool(size=3)
    harness.hold.update({1, 2})

    opening = harness.pool.open()
    await poll_until(lambda: 1 in harness.held and 2 in harness.held, description='clients 1 and 2 to be held')

    # Client 2 fails first, with a different code from client 1
    harness.held[2].respond_with_error(ERROR_MESSAGE(40102, 'Incompatible credentials', 401))
    harness.held[1].respond_with_error(ERROR_MESSAGE(40101, 'Invalid credentials', 401))

    error = await expect_ably_error(opening)

    assert error.code == 40101


# UTS: channel_pool/unit/RCP5e/close-while-opening-0
async def test_rcp5e_close_while_opening():
    harness = setup_pool(size=1)
    harness.hold.add(0)

    opening = harness.pool.open()
    await poll_until(lambda: 0 in harness.held, description='client 0 to be held')

    await harness.pool.close()
    error = await expect_ably_error(opening)

    assert error.code == 80017
    assert error.status_code == 400
    assert harness.clients[0].connection.state == CLOSED


# UTS: channel_pool/unit/RCP5b/no-reopen-0
async def test_rcp5b_no_reopen():
    harness = setup_pool(size=1)

    await harness.pool.close()
    error = await expect_ably_error(harness.pool.open())

    assert error.code == 80017
    assert error.status_code == 400
    assert harness.clients == []
    assert harness.attempts == []


# UTS: channel_pool/unit/RCP5h/failed-during-opening-reconnected-0
async def test_rcp5h_failed_during_opening_reconnected():
    clock = FakeClock()
    harness = setup_pool(size=2, failed_retry_timeout_seconds=1, clock=clock)
    harness.hold.add(1)

    opening = harness.pool.open()
    await await_connection_state(harness.clients[0], CONNECTED)
    await poll_until(lambda: 1 in harness.held, description='client 1 to be held')

    await fail_client(harness, 0)
    harness.reject.discard(0)
    release_held(harness, 1)
    await opening

    attempts_when_open = attempts_of(harness, 0)
    await clock.advance(1000)
    await await_connection_state(harness.clients[0], CONNECTED)

    assert attempts_of(harness, 0) == attempts_when_open + 1


# UTS: channel_pool/unit/RCP6d/close-waits-for-in-flight-0
async def test_rcp6d_close_waits_for_in_flight():
    harness = setup_pool(size=2)
    await harness.pool.open()
    harness.hold_acks = True

    published = as_task(harness.pool.get('chat').publish('e', 'd'))
    await poll_until(lambda: len(clients_for(harness, 'chat')) == 1, description='the publish to be sent')

    closing = harness.pool.close()
    await settle()

    assert not closing.done()
    assert states(harness) == [CONNECTED, CONNECTED]

    release_acks(harness)
    await published
    await closing

    assert states(harness) == [CLOSED, CLOSED]


# UTS: channel_pool/unit/RCP6b/operation-after-close-0
async def test_rcp6b_operation_after_close():
    harness = setup_pool(size=1)
    await harness.pool.open()
    channel = harness.pool.get('chat')

    closing = harness.pool.close()
    error = await expect_ably_error(channel.publish('e', 'd'))
    await closing

    assert error.code == 80017
    assert error.status_code == 400
    assert clients_for(harness, 'chat') == []


# UTS: channel_pool/unit/RCP6a/close-idempotent-0
async def test_rcp6a_close_idempotent():
    harness = setup_pool(size=1)
    await harness.pool.open()

    first = harness.pool.close()
    second = harness.pool.close()
    await first
    await second

    assert second is first
    assert harness.clients[0].connection.state == CLOSED


# UTS: channel_pool/unit/RCP6c/close-cancels-reconnect-0
async def test_rcp6c_close_cancels_reconnect():
    clock = FakeClock()
    harness = setup_pool(size=1, failed_retry_timeout_seconds=1, clock=clock)
    await harness.pool.open()
    await fail_client(harness, 0)

    pending_before_close = pending_reconnects(harness)
    attempts = len(harness.attempts)
    await harness.pool.close()
    pending_after_close = pending_reconnects(harness)
    await clock.advance(5000)
    await settle()

    assert pending_before_close == 1
    assert pending_after_close == 0
    assert len(harness.attempts) == attempts


# UTS: channel_pool/unit/RCP4a/methods-bound-0
async def test_rcp4a_methods_bound():
    # A Python bound method keeps its receiver, so this holds of any class; it is kept as a check that the
    # methods are usable detached, as the specification's other SDKs need
    harness = setup_pool(size=1)
    get, open, close = harness.pool.get, harness.pool.open, harness.pool.close

    await open()
    await get('chat').publish('e', 'd')
    await close()

    assert clients_for(harness, 'chat') == [0]
    assert harness.clients[0].connection.state == CLOSED


# UTS: channel_pool/unit/RCP5c1/clients-as-standalone-0
async def test_rcp5c1_clients_as_standalone():
    # This test uses the public factory rather than the harness
    attempts = []

    def on_connection_attempt(conn):
        attempts.append(conn)
        conn.respond_with_success(connected_message('c', connectionKey='k'))

    mock_ws = MockWebSocket(on_connection_attempt=on_connection_attempt)
    options = {
        'key': KEY,
        'use_binary_protocol': False,
        'auto_connect': False,
        'fallback_hosts': [],
        '_test_options': TestOptions(websocket_connect=mock_ws.as_connect()),
    }
    options_before = dict(options)

    # create_realtime_client is what ably.pubsub.server offers for a standalone realtime client
    standalone = create_realtime_client(**options)
    standalone.connect()
    await await_connection_state(standalone, CONNECTED)
    # ably-python declares its agent in the Ably-Agent handshake header, where the specification reads the
    # `agent` query parameter (RSC7d allows either)
    standalone_agent = attempts[0].headers['Ably-Agent']
    await standalone.close()

    pool = create_realtime_channel_pool(options, size=2)
    await pool.open()
    await pool.close()

    assert len(attempts) == 3
    assert attempts[1].headers['Ably-Agent'] == standalone_agent
    assert attempts[2].headers['Ably-Agent'] == standalone_agent
    assert 'ably-pubsub-server' in standalone_agent
    assert options == options_before
    assert all(options[name] is value for name, value in options_before.items())
