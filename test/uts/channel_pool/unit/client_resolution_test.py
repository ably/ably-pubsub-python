"""Derived from uts/channel_pool/unit/client_resolution.md in ably/specification.

Spec points: RCP9, RCP10

Timer tests install a `FakeClock` on the pool through the harness, which is the specification's
`enable_fake_timers()`. An operation the specification leaves un-awaited is started with `as_task`.
"""

from ably.pubsub.types.connectionstate import ConnectionState
from test.uts.channel_pool.helpers.pool_harness import (
    as_task,
    attempts_of,
    clients_for,
    disconnect_client,
    expect_ably_error,
    fail_client,
    has_channel,
    pending_reconnects,
    reconnect_client,
    setup_pool,
)
from test.uts.helpers.client import await_connection_state, poll_until
from test.uts.helpers.clock import FakeClock, settle
from test.uts.helpers.mock_http import MockHttpClient


# UTS: channel_pool/unit/RCP9a/name-affinity-0
async def test_rcp9a_name_affinity():
    harness = setup_pool(size=4)
    await harness.pool.open()
    first = harness.pool.get('chat')
    second = harness.pool.get('chat')

    await first.publish('e', '1')
    await second.publish('e', '2')
    await first.publish('e', '3')

    assert len(clients_for(harness, 'chat')) == 3
    assert len(set(clients_for(harness, 'chat'))) == 1


# UTS: channel_pool/unit/RCP9b/balance-by-bound-count-0
async def test_rcp9b_balance_by_bound_count():
    harness = setup_pool(size=3)
    await harness.pool.open()
    names = ['a', 'b', 'c', 'd', 'e', 'f']
    handles = [harness.pool.get(name) for name in names]

    for handle in handles:
        await handle.publish('e', 'd')

    counts = [0, 0, 0]
    for name in names:
        counts[clients_for(harness, name)[0]] += 1
    assert counts == [2, 2, 2]


# UTS: channel_pool/unit/RCP9b/prefer-connected-client-1
async def test_rcp9b_prefer_connected_client():
    harness = setup_pool(size=2)
    await harness.pool.open()
    # Client 1 has one name bound, client 0 none
    held = harness.pool.get('held')
    await disconnect_client(harness, 0)
    await held.publish('e', 'd')

    await harness.pool.get('chat').publish('e', 'd')

    assert clients_for(harness, 'held') == [1]
    assert clients_for(harness, 'chat') == [1]


# UTS: channel_pool/unit/RCP9f/move-off-disconnected-client-0
async def test_rcp9f_move_off_disconnected_client():
    harness = setup_pool(size=2)
    await harness.pool.open()
    channel = harness.pool.get('chat')
    await channel.publish('e', '1')
    bound = clients_for(harness, 'chat')[0]
    other = 1 - bound

    await disconnect_client(harness, bound)
    await channel.publish('e', '2')

    assert clients_for(harness, 'chat') == [bound, other]
    assert has_channel(harness.clients[bound], 'chat') is False
    assert has_channel(harness.clients[other], 'chat') is True


# UTS: channel_pool/unit/RCP9c/keep-binding-none-connected-0
async def test_rcp9c_keep_binding_none_connected():
    harness = setup_pool(size=2)
    await harness.pool.open()
    channel = harness.pool.get('chat')
    await channel.publish('e', '1')
    bound = clients_for(harness, 'chat')[0]
    await disconnect_client(harness, 0)
    await disconnect_client(harness, 1)

    published = as_task(channel.publish('e', '2'))
    await settle()
    sent_while_disconnected = clients_for(harness, 'chat')

    await reconnect_client(harness, bound)
    await published

    assert sent_while_disconnected == [bound]
    assert clients_for(harness, 'chat') == [bound, bound]


# UTS: channel_pool/unit/RCP9d/unbound-none-connected-0
async def test_rcp9d_unbound_none_connected():
    harness = setup_pool(size=2)
    harness.refuse.update({0, 1})
    await harness.pool.open()

    published_a = as_task(harness.pool.get('a').publish('e', 'd'))
    published_b = as_task(harness.pool.get('b').publish('e', 'd'))
    await settle()
    sent_while_disconnected = len(harness.sent)

    await reconnect_client(harness, 0)
    await reconnect_client(harness, 1)
    await published_a
    await published_b

    assert sent_while_disconnected == 0
    assert sorted(clients_for(harness, 'a') + clients_for(harness, 'b')) == [0, 1]


# UTS: channel_pool/unit/RCP9g/failed-client-fails-as-publish-0
async def test_rcp9g_failed_client_fails_as_publish():
    harness = setup_pool(size=1, failed_retry_timeout_seconds=60)
    await harness.pool.open()
    await fail_client(harness, 0)

    error = await expect_ably_error(harness.pool.get('chat').publish('e', 'd'))
    channel_error = await expect_ably_error(harness.clients[0].channels.get('other').publish('e', 'd'))

    assert error.code == channel_error.code
    assert error.status_code == channel_error.status_code
    assert clients_for(harness, 'chat') == []


# UTS: channel_pool/unit/RCP9g/queue-messages-false-1
async def test_rcp9g_queue_messages_false():
    harness = setup_pool(size=1, queue_messages=False)
    await harness.pool.open()
    await disconnect_client(harness, 0)

    error = await expect_ably_error(harness.pool.get('chat').publish('e', 'd'))

    assert error is not None
    assert clients_for(harness, 'chat') == []


# UTS: channel_pool/unit/RCP8b3/get-message-without-connection-1
async def test_rcp8b3_get_message_without_connection():
    mock_http = MockHttpClient(
        on_connection_attempt=lambda conn: conn.respond_with_success(),
        on_request=lambda request: request.respond_with(200, {'name': 'reply', 'data': 'hello', 'serial': 's1'}),
    )
    harness = setup_pool(size=1, failed_retry_timeout_seconds=60, mock_http=mock_http)
    await harness.pool.open()
    await fail_client(harness, 0)

    message = await harness.pool.get('chat').get_message('s1')

    assert message.serial == 's1'


# UTS: channel_pool/unit/RCP10a/reconnect-failed-client-0
async def test_rcp10a_reconnect_failed_client():
    clock = FakeClock()
    harness = setup_pool(size=2, failed_retry_timeout_seconds=1, clock=clock)
    await harness.pool.open()
    await fail_client(harness, 1)
    attempts_when_failed = attempts_of(harness, 1)

    await clock.advance(999)
    await settle()
    attempts_before_timeout = attempts_of(harness, 1)

    await clock.advance(1)
    await poll_until(lambda: attempts_of(harness, 1) == attempts_when_failed + 1,
                     description='client 1 to be reconnected')
    await await_connection_state(harness.clients[1], ConnectionState.FAILED)

    harness.reject.discard(1)
    await clock.advance(1000)
    await await_connection_state(harness.clients[1], ConnectionState.CONNECTED)

    assert attempts_before_timeout == attempts_when_failed
    assert attempts_of(harness, 1) == attempts_when_failed + 2
    assert len(harness.clients) == 2


# UTS: channel_pool/unit/RCP10b/reconnect-skipped-1
async def test_rcp10b_reconnect_skipped():
    clock = FakeClock()
    harness = setup_pool(size=1, failed_retry_timeout_seconds=1, clock=clock)
    await harness.pool.open()
    await fail_client(harness, 0)
    await reconnect_client(harness, 0)
    await disconnect_client(harness, 0)
    await settle()
    attempts = attempts_of(harness, 0)
    assert pending_reconnects(harness) == 1  # the reconnect scheduled when the client failed is still to come

    await clock.advance(1000)
    await settle()

    assert attempts_of(harness, 0) == attempts
    assert harness.clients[0].connection.state == ConnectionState.DISCONNECTED
