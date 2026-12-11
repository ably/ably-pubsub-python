"""The channel pool test harness, from uts/channel_pool/helpers/pool_harness.md in ably/specification.

One `MockWebSocket` serves every pool client. Each client's `transport_params` tag its connection attempts
with its index, and the mock hands `on_message_from_client` the connection a message arrived on, so the
harness can tell which client sent each message and answer it on that client's own connection.

Two renderings differ from the pseudocode, for reasons recorded in deviations.md:

- `refuse` answers with `respond_with_dns_error()` rather than `respond_with_refused()`. A refused
  connection is not a caught failure in ably-python, and would leave the client CONNECTING until its
  `realtime_request_timeout_seconds` (trap 10 of the uts-to-python skill).
- The pool's reconnect timer runs on the clock passed to `setup_pool`, a `FakeClock` where a test advances
  time. The pool clients keep the real clock.
"""

from __future__ import annotations

import asyncio

from ably.pubsub.realtime.channelpool import RealtimeChannelPool
from ably.pubsub.transport.websockettransport import ProtocolMessageAction
from ably.pubsub.types.connectionstate import ConnectionState
from ably.pubsub.util.exceptions import AblyException
from test.uts.helpers.client import await_connection_state, realtime_client
from test.uts.helpers.mock_websocket import ERROR_MESSAGE, MockWebSocket, connected_message

MESSAGE = int(ProtocolMessageAction.MESSAGE)
ANNOTATION = int(ProtocolMessageAction.ANNOTATION)
ATTACH = int(ProtocolMessageAction.ATTACH)
ACK = int(ProtocolMessageAction.ACK)

KEY = 'appId.keyId:keySecret'


def fatal_error():
    return ERROR_MESSAGE(40101, 'Invalid credentials', 401)


def pool_connected_message(index):
    return connected_message(f'connection-{index}', connectionKey=f'connection-key-{index}')


def client_index(conn):
    return int(conn.url.query_params['poolClient'])


class PoolHarness:
    def __init__(self):
        self.pool: RealtimeChannelPool | None = None
        self.mock_ws: MockWebSocket | None = None
        self.clients = []
        self.connections = {}  # index -> latest PendingConnection of that client
        self.attempts = []  # client index of every connection attempt, in order
        self.sent = []  # (client index, message) for every ProtocolMessage a client sent
        self.refuse = set()
        self.reject = set()
        self.hold = set()
        self.held = {}  # index -> PendingConnection being held
        self.hold_acks = False
        self.pending_acks = []
        self._connection_index = {}  # MockConnection -> client index
        self.clock = None


def setup_pool(size=None, failed_retry_timeout_seconds=None, queue_messages=True, clock=None,
               mock_http=None) -> PoolHarness:
    """The specification's `setup_pool`. `size` and `failed_retry_timeout_seconds` reach the pool only when
    given, so that its defaults apply otherwise."""
    harness = PoolHarness()
    harness.clock = clock

    def on_connection_attempt(conn):
        i = client_index(conn)
        harness.attempts.append(i)
        harness.connections[i] = conn
        harness._connection_index[conn.connection] = i
        if i in harness.reject:
            conn.respond_with_error(fatal_error())
        elif i in harness.refuse:
            conn.respond_with_dns_error()
        elif i in harness.hold:
            harness.held[i] = conn
        else:
            conn.respond_with_success(pool_connected_message(i))

    def on_message_from_client(msg, connection):
        i = harness._connection_index[connection]
        harness.sent.append((i, msg))
        if msg['action'] in (MESSAGE, ANNOTATION):
            items = msg.get('messages') or msg.get('annotations') or []
            acknowledgement = {
                'action': ACK,
                'msgSerial': msg['msgSerial'],
                'count': 1,
                'res': [{'serials': [f'serial-{i}-{n}' for n in range(len(items))]}],
            }
            if harness.hold_acks:
                harness.pending_acks.append(lambda: connection.send_to_client(acknowledgement))
            else:
                connection.send_to_client(acknowledgement)

    harness.mock_ws = MockWebSocket(
        on_connection_attempt=on_connection_attempt,
        on_message_from_client=on_message_from_client,
    )

    def create_client(index):
        client = realtime_client(
            harness.mock_ws,
            mock_http=mock_http,
            key=KEY,
            use_binary_protocol=False,
            queue_messages=queue_messages,
            transport_params={'poolClient': index},
        )
        harness.clients.append(client)
        return client

    pool_options = {}
    if size is not None:
        pool_options['size'] = size
    if failed_retry_timeout_seconds is not None:
        pool_options['failed_retry_timeout_seconds'] = failed_retry_timeout_seconds
    harness.pool = RealtimeChannelPool(create_client, clock=clock, **pool_options)
    return harness


def release_acks(harness):
    """Releases every held ACK, in the order the messages were sent."""
    acks, harness.pending_acks = harness.pending_acks, []
    for send in acks:
        send()


def release_held(harness, i):
    """Answers a held connection attempt with CONNECTED."""
    harness.hold.discard(i)
    harness.held.pop(i).respond_with_success(pool_connected_message(i))


def clients_for(harness, channel_name):
    """The indexes of the clients that sent each MESSAGE on a channel, in the order they were sent."""
    return [i for i, msg in harness.sent if msg['action'] == MESSAGE and msg.get('channel') == channel_name]


def attempts_of(harness, i):
    """The number of connection attempts a client has made."""
    return harness.attempts.count(i)


async def disconnect_client(harness, i):
    """Drops a connected client's connection, refusing its reconnection attempts."""
    harness.refuse.add(i)
    harness.connections[i].simulate_disconnect()
    await await_connection_state(harness.clients[i], ConnectionState.DISCONNECTED)


async def fail_client(harness, i):
    """Fails a client's connection with a fatal ERROR, rejecting its later attempts too."""
    harness.reject.add(i)
    harness.connections[i].send_to_client_and_close(fatal_error())
    await await_connection_state(harness.clients[i], ConnectionState.FAILED)


async def reconnect_client(harness, i):
    """Lets a client connect again, after `disconnect_client` or `fail_client`."""
    harness.refuse.discard(i)
    harness.reject.discard(i)
    harness.clients[i].connection.connect()
    await await_connection_state(harness.clients[i], ConnectionState.CONNECTED)


def pending_reconnects(harness):
    """The number of reconnects the pool has scheduled and neither run nor cancelled.

    Read from the `FakeClock` the test passed to `setup_pool`: the pool schedules on it and nothing else does,
    since the pool clients keep the real clock.
    """
    if harness.clock is None:
        raise AssertionError('pending_reconnects needs setup_pool(clock=FakeClock())')
    return len(harness.clock.pending)


def has_channel(client, channel_name):
    """Whether the client's channel collection holds the channel, without creating it (RTS2)."""
    return channel_name in client.channels


async def expect_ably_error(awaitable):
    """`AWAIT ... FAILS WITH error`, returning the error."""
    try:
        await awaitable
    except AblyException as error:
        return error
    raise AssertionError('expected the operation to fail with an AblyException')


def as_task(coroutine):
    """Starts an operation the pseudocode leaves un-awaited, as a promise is started on its call."""
    return asyncio.ensure_future(coroutine)
