import asyncio

import pytest

from ably.pubsub.realtime.connection import ConnectionState
from ably.pubsub.transport.websockettransport import ProtocolMessageAction
from ably.pubsub.types.channelstate import ChannelState
from test.uts.helpers.client import await_connection_state, close_open_clients, realtime_client
from test.uts.helpers.clock import FakeClock, settle
from test.uts.helpers.mock_websocket import CONNECTED_MESSAGE, MockWebSocket, attached_message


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


# RTL3a
async def test_a_channel_released_by_its_failed_listener_does_not_keep_the_others_attached():
    def on_message_from_client(msg):
        if msg.get('action') == ProtocolMessageAction.ATTACH:
            mock_ws.send_to_client(attached_message(msg.get('channel')))

    mock_ws = MockWebSocket(
        on_connection_attempt=lambda conn: conn.respond_with_success(CONNECTED_MESSAGE),
        on_message_from_client=on_message_from_client,
    )
    client = realtime_client(mock_ws)
    client.connect()
    await await_connection_state(client, ConnectionState.CONNECTED)
    first = client.channels.get('first')
    second = client.channels.get('second')
    await first.attach()
    await second.attach()
    first.on(ChannelState.FAILED, lambda change: client.channels.release('first'))

    mock_ws.send_to_client({
        'action': int(ProtocolMessageAction.ERROR),
        'error': {'code': 40198, 'statusCode': 403, 'message': 'Account disabled'},
    })
    await await_connection_state(client, ConnectionState.FAILED)
    await settle()

    assert first.state == ChannelState.FAILED
    assert second.state == ChannelState.FAILED
