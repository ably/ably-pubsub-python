"""Derived from uts/rest/unit/channel/patch_message.md in ably/specification.

Spec points: RSL15, RSL15a, RSL15b, RSL15b1, RSL15e, RSL15g, RSL15h, MPD3, MPD3a, MPD3b, MPD3c, MPD3d, MPD3e, MPD3f

The specification's `extras: { "headers": [...] }` is `MessagePatchExtras(headers=[...])`.

The `MessagePatchDataOperation` constructor checks MPD3b itself, so in `MPD3b/patch-values-rejected-0` an
operation that cannot be sent fails as it is built, inside the `patch_message` call that the
specification expects to fail, and still sends no request. The same holds for MPD3f in
`MPD3f/patch-operations-rejected-0`.

ably-python tells absent `data` from `None`, so MPD3f1's `set` without `data` is refused while
`set` with `data=None` sends JSON null (MPD3c). Rows 3 and 7 of MPD3f apply: `data` can hold a number
and `op` an unknown string.
"""

import base64
import json
import uuid

import msgpack
import pytest

from ably.pubsub.types.message import Message
from ably.pubsub.types.messagepatch import (
    MessagePatchDataOperation,
    MessagePatches,
    MessagePatchExtras,
    MessagePatchHeaderOperation,
)
from ably.pubsub.types.operations import UpdateDeleteResult
from ably.pubsub.util.crypto import CipherParams
from ably.pubsub.util.exceptions import AblyException
from test.uts.helpers.client import rest_client
from test.uts.helpers.mock_http import MockHttpClient


def random_id():
    return uuid.uuid4().hex[:8]


def capture_and_respond(captured_requests):
    def on_request(request):
        captured_requests.append(request)
        request.respond_with(200, {'versionSerial': 'vs1'})

    return on_request


def patching_channel(channel_name, captured_requests, **kwargs):
    mock_http = MockHttpClient(
        on_connection_attempt=lambda conn: conn.respond_with_success(),
        on_request=capture_and_respond(captured_requests),
    )
    client = rest_client(mock_http, **kwargs)
    return client.channels.get(channel_name)


# UTS: rest/unit/RSL15b1/patch-sends-patch-action-0
async def test_rsl15b1_patch_sends_patch_action():
    channel_name = f'test-RSL15-patch-{random_id()}'
    captured_requests = []
    channel = patching_channel(channel_name, captured_requests, use_binary_protocol=False)

    result = await channel.patch_message(
        Message(
            serial='msg-serial-1',
            patches=MessagePatches(
                data=[
                    MessagePatchDataOperation(op='append', path='/content/0/text', data=' more text'),
                ],
                extras=MessagePatchExtras(headers=[
                    MessagePatchHeaderOperation(op='set', key='status', value='complete'),
                    MessagePatchHeaderOperation(op='remove', key='draft'),
                ]),
            ),
        ),
    )

    assert len(captured_requests) == 1

    request = captured_requests[0]
    assert request.method == 'PATCH'
    assert request.url.path == f'/channels/{channel_name}/messages/msg-serial-1'

    body = json.loads(request.body)
    assert body['action'] == 6  # MESSAGE_PATCH numeric value
    assert body['serial'] == 'msg-serial-1'
    assert body['patches']['data'] == [
        {'op': 'append', 'path': '/content/0/text', 'data': ' more text'},
    ]
    assert body['patches']['extras']['headers'] == [
        {'op': 'set', 'key': 'status', 'value': 'complete'},
        {'op': 'remove', 'key': 'draft'},
    ]

    assert isinstance(result, UpdateDeleteResult)
    assert result.version_serial == 'vs1'


# UTS: rest/unit/RSL15g/patch-values-encoded-json-0
async def test_rsl15g_patch_values_encoded_json():
    channel_name = f'test-RSL15g-json-{random_id()}'
    captured_requests = []
    channel = patching_channel(channel_name, captured_requests, use_binary_protocol=False)

    await channel.patch_message(
        Message(
            serial='s1',
            patches=MessagePatches(data=[
                MessagePatchDataOperation(op='append', path='/text', data='lo'),
                MessagePatchDataOperation(op='set', path='/obj', data={'b': 1}),
                MessagePatchDataOperation(op='set', path='/list/-', data=[1, 2]),
                MessagePatchDataOperation(op='set', path='/count', data=42),
                MessagePatchDataOperation(op='set', path='/done', data=True),
                MessagePatchDataOperation(op='set', path='/cleared', data=None),
                MessagePatchDataOperation(op='remove', path='/old'),
                MessagePatchDataOperation(op='append', data=base64.b64decode('AQI=')),
            ]),
        ),
    )

    ops = json.loads(captured_requests[0].body)['patches']['data']
    assert len(ops) == 8

    # MPD3a — string unchanged
    assert ops[0] == {'op': 'append', 'path': '/text', 'data': 'lo'}

    # MPD3c — every other JSON value as JSON text
    assert isinstance(ops[1]['data'], str)
    assert json.loads(ops[1]['data']) == {'b': 1}
    assert ops[1]['encoding'] == 'json'
    assert json.loads(ops[2]['data']) == [1, 2]
    assert ops[2]['encoding'] == 'json'
    assert ops[3]['data'] == '42'
    assert ops[3]['encoding'] == 'json'
    assert ops[4]['data'] == 'true'
    assert ops[4]['encoding'] == 'json'
    assert ops[5]['data'] == 'null'
    assert ops[5]['encoding'] == 'json'

    # MPD3d — no data, no encoding
    assert ops[6] == {'op': 'remove', 'path': '/old'}

    # MPD3e — binary as Base64
    assert ops[7] == {'op': 'append', 'data': 'AQI=', 'encoding': 'base64'}


# UTS: rest/unit/RSL15g/patch-values-encoded-msgpack-1
async def test_rsl15g_patch_values_encoded_msgpack():
    channel_name = f'test-RSL15g-msgpack-{random_id()}'
    captured_requests = []
    channel = patching_channel(channel_name, captured_requests, use_binary_protocol=True)

    await channel.patch_message(
        Message(
            serial='s1',
            patches=MessagePatches(data=[
                MessagePatchDataOperation(op='append', path='/text', data='lo'),
                MessagePatchDataOperation(op='set', path='/count', data=42),
                MessagePatchDataOperation(op='append', data=base64.b64decode('AQI=')),
            ]),
        ),
    )

    body = msgpack.unpackb(captured_requests[0].body)
    assert body['action'] == 6
    ops = body['patches']['data']

    assert ops[0]['data'] == 'lo'
    assert 'encoding' not in ops[0] or ops[0]['encoding'] is None

    # JSON value as a MessagePack string
    assert isinstance(ops[1]['data'], str)
    assert ops[1]['data'] == '42'
    assert ops[1]['encoding'] == 'json'

    # binary as MessagePack binary
    assert isinstance(ops[2]['data'], bytes)
    assert ops[2]['data'] == base64.b64decode('AQI=')
    assert 'encoding' not in ops[2] or ops[2]['encoding'] is None


# UTS: rest/unit/MPD3b/patch-values-rejected-0
async def test_mpd3b_patch_values_rejected():
    captured_requests = []
    channel = patching_channel(f'test-MPD3b-{random_id()}', captured_requests)

    for make_op in [
        lambda: MessagePatchDataOperation(op='append', path='/bin', data=base64.b64decode('AQI=')),
        lambda: MessagePatchDataOperation(op='set', data=base64.b64decode('AQI='), encoding='json'),
        lambda: MessagePatchDataOperation(op='set', path='/a', data='x', encoding='utf-8'),
    ]:
        with pytest.raises(AblyException) as excinfo:
            await channel.patch_message(Message(
                serial='s1',
                patches=MessagePatches(data=[make_op()]),
            ))
        assert excinfo.value.code == 40039
        assert excinfo.value.status_code == 400

    assert len(captured_requests) == 0


# UTS: rest/unit/MPD3f/patch-operations-rejected-0
async def test_mpd3f_patch_operations_rejected():
    captured_requests = []
    channel = patching_channel(f'test-MPD3f-{random_id()}', captured_requests, use_binary_protocol=False)

    for make_op in [
        lambda: MessagePatchDataOperation(op='set', path='/a'),  # MPD3f1
        lambda: MessagePatchDataOperation(op='append', path='/text'),  # MPD3f2
        lambda: MessagePatchDataOperation(op='append', path='/count', data=1),  # MPD3f2
        lambda: MessagePatchDataOperation(op='append', path='/text', data='"x"', encoding='json'),  # MPD3f2
        lambda: MessagePatchDataOperation(op='remove', path='/a', data='x'),  # MPD3f3
        lambda: MessagePatchDataOperation(op='remove', path='/a', encoding='json'),  # MPD3f3
        lambda: MessagePatchDataOperation(op='move', path='/a', data='/b'),  # MPD3f4
    ]:
        with pytest.raises(AblyException) as excinfo:
            await channel.patch_message(Message(
                serial='s1',
                patches=MessagePatches(data=[
                    MessagePatchDataOperation(op='set', path='/ok', data='fine'),
                    make_op(),
                ]),
            ))
        assert excinfo.value.code == 40039
        assert excinfo.value.status_code == 400

    assert len(captured_requests) == 0

    # MPD3d — a remove whose data is null is sent, without data or encoding
    await channel.patch_message(Message(
        serial='s1',
        patches=MessagePatches(data=[MessagePatchDataOperation(op='remove', path='/a', data=None)]),
    ))
    assert len(captured_requests) == 1
    assert json.loads(captured_requests[0].body)['patches']['data'] == [{'op': 'remove', 'path': '/a'}]


# UTS: rest/unit/RSL15h/patch-encrypted-channel-rejected-0
async def test_rsl15h_patch_encrypted_channel_rejected():
    captured_requests = []
    mock_http = MockHttpClient(
        on_connection_attempt=lambda conn: conn.respond_with_success(),
        on_request=capture_and_respond(captured_requests),
    )
    client = rest_client(mock_http)
    channel = client.channels.get(
        f'test-RSL15h-{random_id()}',
        cipher=CipherParams(secret_key=base64.b64decode('WUP6u0K7MXI5Zeo0VppPwg=='), algorithm='AES', mode='CBC'))

    with pytest.raises(AblyException) as excinfo:
        await channel.patch_message(Message(
            serial='s1',
            patches=MessagePatches(data=[MessagePatchDataOperation(op='append', path='/text', data='x')]),
        ))
    assert excinfo.value.code == 40000
    assert excinfo.value.status_code == 400
    assert len(captured_requests) == 0

    # Other operations are still sent on an encrypted channel
    await channel.update_message(Message(serial='s1', data='updated'))
    assert len(captured_requests) == 1


# UTS: rest/unit/RSL15a/patch-serial-required-0
async def test_rsl15a_patch_serial_required():
    captured_requests = []
    channel = patching_channel(f'test-RSL15a-patch-{random_id()}', captured_requests)

    with pytest.raises(AblyException) as excinfo:
        await channel.patch_message(Message(
            patches=MessagePatches(data=[MessagePatchDataOperation(op='append', path='/text', data='x')]),
        ))
    assert excinfo.value.code == 40003

    assert len(captured_requests) == 0
