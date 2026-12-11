import asyncio

import pytest

from ably.pubsub.realtime.connection import ConnectionState
from test.uts.helpers.client import await_connection_state, close_open_clients, poll_until, realtime_client
from test.uts.helpers.clock import FakeClock, settle
from test.uts.helpers.mock_websocket import CONNECTED_MESSAGE, MockWebSocket


@pytest.fixture(autouse=True)
async def close_clients():
    yield
    await close_open_clients()


# RTN14c
async def test_an_attempt_the_transition_timer_ends_is_cancelled():
    # The server never answers the handshake, so only the transition timer ends the attempt
    mock_ws = MockWebSocket(on_connection_attempt=lambda conn: None)
    clock = FakeClock()
    client = realtime_client(mock_ws, clock=clock, realtime_request_timeout_seconds=1)

    client.connect()
    await settle()
    attempt = client.connection.connection_manager.connect_base_task
    assert not attempt.done()

    await clock.advance(1100)
    await settle()

    assert client.connection.state == ConnectionState.DISCONNECTED
    assert attempt.done()


# RTN14c
async def test_an_attempt_the_transition_timer_ends_does_not_connect_afterwards():
    authorised = asyncio.Event()
    attempts = []

    async def auth_callback(token_params):
        await authorised.wait()
        return 'a-token'

    def on_connection_attempt(conn):
        attempts.append(conn)
        conn.respond_with_success(CONNECTED_MESSAGE)

    mock_ws = MockWebSocket(on_connection_attempt=on_connection_attempt)
    clock = FakeClock()
    client = realtime_client(mock_ws, clock=clock, auth_callback=auth_callback,
                             realtime_request_timeout_seconds=1)

    client.connect()
    await settle()
    await clock.advance(1100)
    assert client.connection.state == ConnectionState.DISCONNECTED

    # The auth callback answers after the attempt it was serving has been given up on
    authorised.set()
    await settle()

    assert client.connection.state == ConnectionState.DISCONNECTED
    assert attempts == []


def _publish_recorder(mock_ws, ack=True):
    """Records the MESSAGEs the client sends, acknowledging each unless told not to."""
    sent = []

    def on_message_from_client(message):
        if message['action'] == 15:  # MESSAGE
            sent.append(message)
            if ack:
                mock_ws.send_to_client({'action': 1, 'msgSerial': message['msgSerial'], 'count': 1})

    mock_ws.on_message_from_client = on_message_from_client
    return sent


async def _drop_and_hold_retry(client, mock_ws, held):
    """Drops the connection and holds the immediate retry (RTN15a) unanswered."""
    mock_ws.on_connection_attempt = held.append
    mock_ws.active_connection.simulate_disconnect()
    await poll_until(lambda: len(held) == 1, description='the immediate retry')


# RTL6c2, RTN19a
async def test_a_message_queued_during_a_failed_attempt_is_sent_once():
    mock_ws = MockWebSocket(on_connection_attempt=lambda conn: conn.respond_with_success(CONNECTED_MESSAGE))
    sent = _publish_recorder(mock_ws)
    client = realtime_client(mock_ws, use_binary_protocol=False, disconnected_retry_timeout_seconds=0.05)
    client.connect()
    await await_connection_state(client, ConnectionState.CONNECTED)
    channel = client.channels.get('chat')

    held = []
    await _drop_and_hold_retry(client, mock_ws, held)
    published = asyncio.ensure_future(channel.publish('e', 'queued'))
    await settle()

    # The held attempt fails, and its transport is torn down; the next attempt connects
    mock_ws.on_connection_attempt = lambda conn: conn.respond_with_success(CONNECTED_MESSAGE)
    held[0].respond_with_dns_error()
    await published
    await settle()

    assert [m['messages'][0]['data'] for m in sent] == ['queued']


# RTL6c2, RTN19a
async def test_an_unacknowledged_and_a_queued_message_are_each_resent_once_in_order():
    mock_ws = MockWebSocket(on_connection_attempt=lambda conn: conn.respond_with_success(CONNECTED_MESSAGE))
    sent = _publish_recorder(mock_ws, ack=False)
    client = realtime_client(mock_ws, use_binary_protocol=False, disconnected_retry_timeout_seconds=0.05)
    client.connect()
    await await_connection_state(client, ConnectionState.CONNECTED)
    channel = client.channels.get('chat')

    first = asyncio.ensure_future(channel.publish('e', 'unacknowledged'))
    await poll_until(lambda: len(sent) == 1, description='the first publish')

    held = []
    await _drop_and_hold_retry(client, mock_ws, held)
    second = asyncio.ensure_future(channel.publish('e', 'queued'))
    await settle()

    sent.clear()
    sent = _publish_recorder(mock_ws)
    mock_ws.on_connection_attempt = lambda conn: conn.respond_with_success(CONNECTED_MESSAGE)
    held[0].respond_with_dns_error()
    await asyncio.gather(first, second)
    await settle()

    assert [m['messages'][0]['data'] for m in sent] == ['unacknowledged', 'queued']
    assert [m['msgSerial'] for m in sent] == [0, 1]
