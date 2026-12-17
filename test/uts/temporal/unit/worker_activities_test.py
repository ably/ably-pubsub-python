"""Derived from uts/temporal/unit/worker_activities.md in ably/specification.

Spec points: TMPW2a, TMPW2b, TMPW2c, TMPW3, TMPB2c, TMPB4a, TMPB4b, TMPG1a, TMPG1b, TMPG1c, TMPG3, TMPA6

The Ably activities run in an activity context with a REST client whose HTTP is mocked. The Python worker
has no ``ably.channel.object.*`` activities, because its REST client has no LiveObjects over REST, so the
tests that need them are gated as deviations.
"""

import asyncio
import json

import msgpack
import pytest
from temporalio.exceptions import ApplicationError

from ably.pubsub.server.temporal import create_activities
from test.uts.helpers.client import poll_until
from test.uts.helpers.deviations import deviation
from test.uts.temporal.helpers.activity_harness import mock_ably, run_activity

LINK = ('<./messages?limit=2&direction=backwards>; rel="first", '
        '<./messages?limit=2&direction=backwards>; rel="current", '
        '<./messages?limit=2&direction=backwards&cursor=abc%3A1>; rel="next"')


def as_array(body):
    return body if isinstance(body, list) else [body]


def responder(status, body=None, headers=None):
    return lambda req: req.respond_with(status, body, headers)


# UTS: temporal/unit/TMPW2a/publish-unchanged-0
async def test_tmpw2a_publish_unchanged():
    client, requests = mock_ably(responder(201, {'serials': ['s0', 's1']}))
    activities = create_activities(client)

    result = await run_activity(activities['ably.channel.publish'], {
        'channel': 'chat:1',
        'messages': [
            {'id': 'base:0', 'name': 'status', 'data': {'status': 'thinking'}},
            {'id': 'base:1', 'name': 'bin', 'data': 'AQID', 'encoding': 'base64'},
        ],
        'options': {'quickAck': 'true'},
    })

    assert result == {'serials': ['s0', 's1']}
    assert len(requests) == 1
    assert requests[0].method == 'POST'
    assert requests[0].url.path == '/channels/chat:1/messages'
    assert requests[0].url.query_params['quickAck'] == 'true'
    body = as_array(json.loads(requests[0].body))
    assert [message['id'] for message in body] == ['base:0', 'base:1']
    assert body[1]['data'] == 'AQID'
    assert body[1]['encoding'] == 'base64'


# UTS: temporal/unit/TMPW2a/update-message-1
async def test_tmpw2a_update_message():
    client, requests = mock_ably(responder(200, {'versionSerial': 'v1'}))
    activities = create_activities(client)

    result = await run_activity(activities['ably.channel.updateMessage'], {
        'channel': 'chat',
        'message': {'serial': 'serial-1', 'data': 'edited'},
        'operation': {'description': 'edit'},
        'options': {'idempotencyKey': 'key-1'},
    })

    assert result == {'versionSerial': 'v1'}
    assert requests[0].method == 'PATCH'
    assert requests[0].url.path == '/channels/chat/messages/serial-1'
    assert requests[0].url.query_params['idempotencyKey'] == 'key-1'
    body = json.loads(requests[0].body)
    assert body['action'] == 1  # MESSAGE_UPDATE
    assert body['data'] == 'edited'
    assert body['version'] == {'description': 'edit'}


# UTS: temporal/unit/TMPG1b/wire-page-links-0
async def test_tmpg1b_wire_page_links():
    client, _requests = mock_ably(responder(
        200, [{'id': 'm1', 'name': 'e', 'data': '{"a":1}', 'encoding': 'json', 'timestamp': 1}], {'Link': LINK}))
    activities = create_activities(client)

    page = await run_activity(activities['ably.channel.history'],
                              {'channel': 'chat', 'params': {'limit': 2, 'direction': 'backwards'}})

    assert len(page['items']) == 1
    assert page['items'][0]['id'] == 'm1'
    assert page['items'][0]['data'] == {'a': 1}
    assert page['items'][0].get('encoding') is None
    assert page['links'] == {
        'first': {'limit': '2', 'direction': 'backwards'},
        'current': {'limit': '2', 'direction': 'backwards'},
        'next': {'limit': '2', 'direction': 'backwards', 'cursor': 'abc:1'},
    }


# UTS: temporal/unit/TMPG1b/no-links-1
async def test_tmpg1b_no_links():
    client, _requests = mock_ably(responder(200, []))
    activities = create_activities(client)

    page = await run_activity(activities['ably.channel.presence.get'], {'channel': 'chat'})

    assert page == {'items': [], 'links': {}}


# UTS: temporal/unit/TMPG1c/link-same-as-next-0
async def test_tmpg1c_link_same_as_next():
    client, requests = mock_ably(responder(200, [{'id': 'm1'}], {'Link': LINK}))
    activities = create_activities(client)

    direct = await client.channels.get('chat').history(limit=2, direction='backwards')
    await direct.next()
    via_next = requests[1]

    page = await run_activity(activities['ably.channel.history'],
                              {'channel': 'chat', 'params': {'limit': 2, 'direction': 'backwards'}})
    await run_activity(activities['ably.channel.history'], {'channel': 'chat', 'params': page['links']['next']})
    via_activity = requests[3]

    assert via_activity.method == via_next.method
    assert via_activity.url.path == via_next.url.path
    assert via_activity.url.query_params == via_next.url.query_params


# UTS: temporal/unit/TMPB4a/result-data-base64-0
async def test_tmpb4a_result_data_base64():
    client, _requests = mock_ably(responder(200, [
        {'id': 'm1', 'data': 'CQgH', 'encoding': 'base64'},
        {'id': 'm2', 'data': 'plain'},
    ]))
    activities = create_activities(client)

    page = await run_activity(activities['ably.channel.history'], {'channel': 'chat'})

    assert page['items'][0]['data'] == 'CQgH'
    assert page['items'][0]['encoding'] == 'base64'
    assert page['items'][1]['data'] == 'plain'
    assert page['items'][1].get('encoding') is None


# UTS: temporal/unit/TMPB4b/other-binary-base64-0
@deviation  # The Python REST client has no LiveObjects over REST, so there is no ably.channel.object.get.
async def test_tmpb4b_other_binary_base64():
    client, _requests = mock_ably(
        responder(200, msgpack.packb({'blob': bytes([7, 8])}, use_bin_type=True),
                  {'Content-Type': 'application/x-msgpack'}),
        use_binary_protocol=True)
    activities = create_activities(client)

    result = await run_activity(activities['ably.channel.object.get'], {'channel': 'chat'})

    assert result == {'blob': 'Bwg='}


# UTS: temporal/unit/TMPW2c/object-bytes-decoded-0
@deviation  # The Python REST client has no LiveObjects over REST, so there is no ably.channel.object.publish.
async def test_tmpw2c_object_bytes_decoded():
    client, requests = mock_ably(responder(200, {'messageId': 'm1', 'channel': 'chat', 'objectIds': []}),
                                 use_binary_protocol=True)
    activities = create_activities(client)

    await run_activity(activities['ably.channel.object.publish'], {
        'channel': 'chat',
        'operations': [{'id': 'b:0', 'objectId': 'map:1', 'mapSet': {'key': 'k', 'value': {'bytes': 'Bwg='}}}],
    })

    body = msgpack.unpackb(requests[0].body)
    assert body[0]['mapSet']['value']['bytes'] == bytes([7, 8])
    assert body[0]['id'] == 'b:0'


# UTS: temporal/unit/TMPG3/request-error-response-0
async def test_tmpg3_request_error_response():
    client, requests = mock_ably(responder(
        404, {'error': {'code': 40400, 'statusCode': 404, 'message': 'Not found'}},
        {'X-Ably-Errorcode': '40400', 'X-Ably-Errormessage': 'Not found'}))
    activities = create_activities(client)

    result = await run_activity(activities['ably.request'],
                                {'method': 'get', 'path': '/missing', 'version': 3, 'params': {'a': '1'}})

    assert requests[0].method == 'GET'
    assert requests[0].url.path == '/missing'
    assert requests[0].url.query_params['a'] == '1'
    assert result['statusCode'] == 404
    assert result['success'] is False
    assert result['errorCode'] == 40400
    assert result['errorMessage'] == 'Not found'
    assert result['links'] == {}
    assert isinstance(result['headers'], dict)


# UTS: temporal/unit/TMPW2b/push-list-empty-params-0
async def test_tmpw2b_push_list_empty_params():
    client, requests = mock_ably(responder(200, []))
    activities = create_activities(client)

    page = await run_activity(activities['ably.push.admin.channelSubscriptions.listChannels'], {})

    assert page == {'items': [], 'links': {}}
    assert requests[0].method == 'GET'
    assert requests[0].url.path == '/push/channels'


# UTS: temporal/unit/TMPW2a/push-admin-2
async def test_tmpw2a_push_admin():
    client, requests = mock_ably(responder(200, {'id': 'd1', 'platform': 'ios'}))
    activities = create_activities(client)

    await run_activity(activities['ably.push.admin.publish'],
                       {'recipient': {'clientId': 'c1'}, 'payload': {'notification': {'title': 'Hi'}}})
    got = await run_activity(activities['ably.push.admin.deviceRegistrations.get'], {'argument': 'd1'})
    await run_activity(activities['ably.push.admin.channelSubscriptions.removeWhere'],
                       {'argument': {'channel': 'news'}})

    assert requests[0].method == 'POST'
    assert requests[0].url.path == '/push/publish'
    assert json.loads(requests[0].body)['recipient'] == {'clientId': 'c1'}
    assert requests[1].method == 'GET'
    assert requests[1].url.path == '/push/deviceRegistrations/d1'
    assert got['id'] == 'd1'
    assert requests[2].method == 'DELETE'
    assert requests[2].url.path == '/push/channelSubscriptions'
    assert requests[2].url.query_params['channel'] == 'news'


# UTS: temporal/unit/TMPW3/channel-released-0
async def test_tmpw3_channel_released():
    held = []

    def handler(req):
        if req.url.path == '/channels/chat':
            held.append(req)  # status: held until the test responds
        else:
            req.respond_with(500, {'error': {'code': 50000, 'statusCode': 500, 'message': 'x'}})

    client, _requests = mock_ably(handler)
    activities = create_activities(client)

    first = asyncio.ensure_future(run_activity(activities['ably.channel.status'], {'channel': 'chat'}))
    second = asyncio.ensure_future(run_activity(activities['ably.channel.status'], {'channel': 'chat'}))
    await poll_until(lambda: len(held) == 2)
    held[0].respond_with(200, {'channelId': 'chat'})
    await first
    # RSN2's exists() is `in` on the Python client's channels.
    while_second_running = 'chat' in client.channels
    held[1].respond_with(200, {'channelId': 'chat'})
    await second
    after_both = 'chat' in client.channels
    with pytest.raises(ApplicationError):
        await run_activity(activities['ably.channel.history'], {'channel': 'other'})
    after_failure = 'other' in client.channels

    assert while_second_running is True
    assert after_both is False
    assert after_failure is False


# UTS: temporal/unit/TMPA6/time-0
async def test_tmpa6_time():
    client, requests = mock_ably(responder(200, [1700000000000]))
    activities = create_activities(client)

    result = await run_activity(activities['ably.time'], None)

    assert result == 1700000000000
    assert requests[0].url.path == '/time'
