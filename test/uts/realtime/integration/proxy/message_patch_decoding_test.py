"""Derived from uts/realtime/integration/proxy/message_patch_decoding.md in ably/specification.

Spec points: MPD4, TM2v

Ably does not send a patch operation that the specification does not define, so a direct
sandbox test cannot produce one. The test injects a MESSAGE_PATCH carrying an operation
whose `op` is `move` into a real connection through a `uts-proxy` session, and checks
that the SDK delivers it with the operation kept, and that the channel and connection
carry on working: a message published afterwards still arrives.

A realtime connection carries its credentials in the WebSocket's query string, so `key=`
works over the session's plain `ws://`. There is no `## Protocol Variants` section, so
the test runs against JSON only, which the proxy tier requires in any case.
"""

from ably.pubsub.realtime.connection import ConnectionState
from ably.pubsub.types.channelstate import ChannelState
from ably.pubsub.types.message import MessageAction
from test.uts.helpers.client import await_connection_state, sandbox_realtime_client, wall_clock_poll_until
from test.uts.helpers.sandbox import random_id

# The specification's `AWAIT_STATE ... WITH timeout` and `poll_until` values, as
# wall-clock seconds.
CONNECT_TIMEOUT = 15.0
POLL_TIMEOUT = 10.0


# UTS: realtime/proxy/MPD4/unknown-operation-kept-0
async def test_mpd4_unknown_operation_kept(realtime_sandbox, proxy_session):
    channel_name = f'message-patch-unknown-op-{random_id()}'

    # A clean passthrough session: the patch is injected imperatively once attached
    session = await proxy_session(rules=[])

    client = sandbox_realtime_client(
        key=realtime_sandbox.key_str,
        endpoint='localhost',
        port=session.proxy_port,
        tls=False,
        use_binary_protocol=False,
        auto_connect=False,
    )

    client.connect()
    await await_connection_state(client, ConnectionState.CONNECTED, CONNECT_TIMEOUT)

    channel = client.channels.get(channel_name)
    received = []
    await channel.subscribe(lambda msg: received.append(msg))
    await channel.attach()

    channel_state_changes = []
    channel.on(lambda change: channel_state_changes.append(change))

    # Inject a MESSAGE_PATCH with an operation whose op is unknown
    await session.trigger_action({
        'type': 'inject_to_client',
        'message': {
            'action': 15,
            'channel': channel_name,
            'id': 'injected:0',
            'timestamp': 1700000000000,
            'messages': [{
                'action': 6,
                'serial': 'msg-serial-1',
                'version': {'serial': 'version-serial-2', 'timestamp': 1700000000000},
                'patches': {
                    'data': [
                        {'op': 'append', 'path': '/text', 'data': 'lo'},
                        {'op': 'move', 'path': '/a'},
                    ],
                },
            }],
        },
    })

    await wall_clock_poll_until(lambda: len(received) >= 1, POLL_TIMEOUT, 'the injected patch to arrive')

    # A real message published afterwards still arrives, so the channel is still working
    await channel.publish('after', 'still-working')

    await wall_clock_poll_until(lambda: len(received) >= 2, POLL_TIMEOUT, 'the message published afterwards')

    # The patch was delivered with both of its operations, in order
    patch = received[0]
    assert patch.action == MessageAction.MESSAGE_PATCH
    assert patch.serial == 'msg-serial-1'
    assert patch.version.serial == 'version-serial-2'

    ops = patch.patches.data
    assert len(ops) == 2
    assert ops[0].op == 'append'
    assert ops[0].path == '/text'
    assert ops[0].data == 'lo'

    # The unknown operation is kept as received
    assert ops[1].op == 'move'
    assert ops[1].path == '/a'
    assert ops[1].data is None
    assert ops[1].encoding is None or ops[1].encoding == ''

    # The message published afterwards arrived
    assert received[1].name == 'after'
    assert received[1].data == 'still-working'

    # Neither the channel nor the connection changed state or failed
    assert channel_state_changes == []
    assert channel.state == ChannelState.ATTACHED
    assert channel.error_reason is None
    assert client.connection.state == ConnectionState.CONNECTED
