"""Derived from uts/channel_pool/unit/publisher_channel.md in ably/specification.

Spec points: RCP7, RCP8, RCP11

The specification's keyword publishes (`publish(name: "e", data: "d")`) are positional here, as
`RealtimeChannel.publish()` accepts only that form. An operation the specification leaves un-awaited is
started with `as_task`.

`patchMessage` (RCP8b2) is missing from the handle, because ably-python's `RealtimeChannel` has no
`patch_message` (RTL32): see "channel_pool: RCP8b2 patchMessage" in deviations.md. The every-operation test
drives the other operations, and a separate gated test asserts the patch.
"""

from ably.pubsub.realtime.channelpool import RealtimePublisherChannel
from ably.pubsub.types.annotation import Annotation
from ably.pubsub.types.channelstate import ChannelState
from ably.pubsub.types.message import Message
from test.uts.channel_pool.helpers.pool_harness import (
    ANNOTATION,
    ATTACH,
    MESSAGE,
    as_task,
    clients_for,
    expect_ably_error,
    has_channel,
    release_acks,
    release_held,
    setup_pool,
)
from test.uts.helpers.client import poll_until
from test.uts.helpers.clock import settle
from test.uts.helpers.deviations import deviation
from test.uts.helpers.mock_http import MockHttpClient


# UTS: channel_pool/unit/RCP7c/get-never-fails-0
async def test_rcp7c_get_never_fails():
    harness = setup_pool(size=1)

    before_open = harness.pool.get('a')
    await harness.pool.open()
    while_open = harness.pool.get('b')
    await settle()
    sent_while_open = len(harness.sent)
    has_b = has_channel(harness.clients[0], 'b')
    await harness.pool.close()
    after_close = harness.pool.get('c')

    assert before_open.name == 'a'
    assert while_open.name == 'b'
    assert after_close.name == 'c'
    assert sent_while_open == 0
    assert has_b is False


# UTS: channel_pool/unit/RCP7b/distinct-handles-0
async def test_rcp7b_distinct_handles():
    harness = setup_pool(size=1)
    await harness.pool.open()

    first = harness.pool.get('chat')
    second = harness.pool.get('chat')
    first.release()
    result = await second.publish('e', 'd')

    assert first is not second
    assert result.serials == ['serial-0-0']


# UTS: channel_pool/unit/RCP8b1/publish-without-attach-0
async def test_rcp8b1_publish_without_attach():
    harness = setup_pool(size=1)
    await harness.pool.open()
    channel = harness.pool.get('chat')

    result = await channel.publish('greeting', 'hello')

    assert channel.name == 'chat'
    assert result.serials == ['serial-0-0']
    assert [msg['action'] for _, msg in harness.sent] == [MESSAGE]
    assert harness.sent[0][1]['channel'] == 'chat'
    assert harness.sent[0][1]['messages'][0]['name'] == 'greeting'
    assert harness.sent[0][1]['messages'][0]['data'] == 'hello'
    assert harness.clients[0].channels.get('chat').state == ChannelState.INITIALIZED


# UTS: channel_pool/unit/RCP8b/every-operation-0
async def test_rcp8b_every_operation():
    harness = setup_pool(size=1)
    await harness.pool.open()
    channel = harness.pool.get('chat')

    await channel.publish([Message(name='a'), Message(name='b')])
    await channel.publish(Message(name='c'))
    await channel.publish('d', 'x')
    await channel.update_message(Message(serial='s1', data='edited'))
    await channel.append_message(Message(serial='s1', data=' more'))
    await channel.delete_message(Message(serial='s1'))
    # The specification's patchMessage step is the gated test below
    await channel.annotations.publish('s1', Annotation(type='reaction:distinct.v1', name='like'))
    await channel.annotations.delete('s1', Annotation(type='reaction:distinct.v1', name='like'))

    sent = [msg for _, msg in harness.sent]
    assert [msg['action'] for msg in sent] == [
        MESSAGE, MESSAGE, MESSAGE, MESSAGE, MESSAGE, MESSAGE, ANNOTATION, ANNOTATION
    ]
    assert [m['name'] for m in sent[0]['messages']] == ['a', 'b']
    assert sent[1]['messages'][0]['name'] == 'c'
    assert sent[2]['messages'][0]['name'] == 'd'
    # MESSAGE_UPDATE, MESSAGE_APPEND, MESSAGE_DELETE (TM5)
    assert [msg['messages'][0]['action'] for msg in sent[3:6]] == [1, 5, 2]
    assert all(msg['channel'] == 'chat' for msg in sent)


# UTS: channel_pool/unit/RCP8b/every-operation-0
@deviation
async def test_rcp8b_every_operation_patch_message():
    harness = setup_pool(size=1)
    await harness.pool.open()
    channel = harness.pool.get('chat')

    await channel.patch_message(
        Message(serial='s1', patches={'data': [{'op': 'append', 'path': '/text', 'data': 'lo'}]}))

    assert harness.sent[0][1]['messages'][0]['action'] == 6  # MESSAGE_PATCH (TM5)


# UTS: channel_pool/unit/RCP8b3/get-message-rest-0
async def test_rcp8b3_get_message_rest():
    paths = []

    def on_request(request):
        paths.append(request.url.path)
        request.respond_with(200, {'name': 'reply', 'data': 'hello', 'serial': 's1'})

    mock_http = MockHttpClient(
        on_connection_attempt=lambda conn: conn.respond_with_success(),
        on_request=on_request,
    )
    harness = setup_pool(size=1, mock_http=mock_http)
    await harness.pool.open()
    channel = harness.pool.get('chat')

    message = await channel.get_message('s1')

    assert message.name == 'reply'
    assert message.data == 'hello'
    assert message.serial == 's1'
    assert paths == ['/channels/chat/messages/s1']
    assert [msg for _, msg in harness.sent if msg['action'] == ATTACH] == []


# UTS: channel_pool/unit/RCP8c1/released-handle-0
async def test_rcp8c1_released_handle():
    harness = setup_pool(size=1)
    await harness.pool.open()
    channel = harness.pool.get('chat')
    channel.release()

    publish_error = await expect_ably_error(channel.publish('e', 'd'))
    get_error = await expect_ably_error(channel.get_message('s1'))

    for error in (publish_error, get_error):
        assert error.code == 40000
        assert error.status_code == 400
    assert harness.sent == []


# UTS: channel_pool/unit/RCP8c1/released-before-pool-state-1
async def test_rcp8c1_released_before_pool_state():
    harness = setup_pool(size=1)
    await harness.pool.open()
    channel = harness.pool.get('chat')
    channel.release()
    await harness.pool.close()

    error = await expect_ably_error(channel.publish('e', 'd'))

    assert error.code == 40000


# UTS: channel_pool/unit/RCP8c2/before-open-0
async def test_rcp8c2_before_open():
    harness = setup_pool(size=1)
    channel = harness.pool.get('chat')

    publish_error = await expect_ably_error(channel.publish('e', 'd'))
    get_error = await expect_ably_error(channel.get_message('s1'))

    for error in (publish_error, get_error):
        assert error.code == 40000
        assert error.status_code == 400
    assert harness.clients == []


# UTS: channel_pool/unit/RCP8d/operation-while-opening-0
async def test_rcp8d_operation_while_opening():
    harness = setup_pool(size=1)
    harness.hold.add(0)

    opening = harness.pool.open()
    published = as_task(harness.pool.get('chat').publish('e', 'd'))
    await poll_until(lambda: 0 in harness.held, description='client 0 to be held')
    await settle()
    sent_before_connected = len(clients_for(harness, 'chat'))

    release_held(harness, 0)
    await opening
    result = await published

    assert sent_before_connected == 0
    assert result.serials == ['serial-0-0']
    assert clients_for(harness, 'chat') == [0]


# UTS: channel_pool/unit/RCP8h/dispose-releases-0
async def test_rcp8h_dispose_releases():
    harness = setup_pool(size=1)
    await harness.pool.open()

    # dispose(channel) is the end of a `with` block
    with harness.pool.get('chat') as channel:
        assert isinstance(channel, RealtimePublisherChannel)
    error = await expect_ably_error(channel.publish('e', 'd'))

    assert error.code == 40000


# UTS: channel_pool/unit/RCP11b/release-last-handle-0
async def test_rcp11b_release_last_handle():
    harness = setup_pool(size=1)
    await harness.pool.open()
    first = harness.pool.get('chat')
    second = harness.pool.get('chat')
    await first.publish('e', 'd')

    assert has_channel(harness.clients[0], 'chat') is True
    first.release()
    assert has_channel(harness.clients[0], 'chat') is True
    second.release()
    assert has_channel(harness.clients[0], 'chat') is False


# UTS: channel_pool/unit/RCP11c/release-idempotent-0
async def test_rcp11c_release_idempotent():
    harness = setup_pool(size=2)
    await harness.pool.open()
    held = harness.pool.get('chat')
    released = harness.pool.get('chat')
    await held.publish('e', '1')
    bound = clients_for(harness, 'chat')[0]

    released.release()
    released.release()
    assert has_channel(harness.clients[bound], 'chat') is True

    held.release()
    assert has_channel(harness.clients[bound], 'chat') is False


# UTS: channel_pool/unit/RCP11a/binding-kept-while-in-flight-0
async def test_rcp11a_binding_kept_while_in_flight():
    harness = setup_pool(size=2)
    await harness.pool.open()
    harness.hold_acks = True

    first = harness.pool.get('chat')
    published = as_task(first.publish('e', '1'))
    await poll_until(lambda: len(clients_for(harness, 'chat')) == 1, description='the first publish')
    bound = clients_for(harness, 'chat')[0]
    first.release()
    still_held = has_channel(harness.clients[bound], 'chat')

    second = harness.pool.get('chat')
    republished = as_task(second.publish('e', '2'))
    await poll_until(lambda: len(clients_for(harness, 'chat')) == 2, description='the second publish')
    release_acks(harness)
    await published
    await republished
    second.release()

    assert still_held is True
    assert clients_for(harness, 'chat') == [bound, bound]
    assert has_channel(harness.clients[bound], 'chat') is False


# UTS: channel_pool/unit/RCP11b/released-name-frees-client-1
async def test_rcp11b_released_name_frees_client():
    harness = setup_pool(size=2)
    await harness.pool.open()
    a = harness.pool.get('a')
    b = harness.pool.get('b')
    await a.publish('e', 'd')
    await b.publish('e', 'd')

    a.release()
    await harness.pool.get('c').publish('e', 'd')

    assert clients_for(harness, 'a') != clients_for(harness, 'b')
    assert clients_for(harness, 'c') == clients_for(harness, 'a')
