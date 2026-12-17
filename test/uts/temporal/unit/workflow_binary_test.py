"""Derived from uts/temporal/unit/workflow_binary.md in ably/specification.

Spec points: TMPB1b, TMPB2a, TMPB2b, TMPB3, TMPB5a, TMPB5b, TMPB5c, TMPB6, TMPB7

``bytes([...])`` is Python's ``bytes``. Clients are created with ``idempotent_publishing=False``, so that
inputs carry no generated IDs.
"""

from ably.pubsub.server.temporal.workflow import TemporalAblyHttpClient
from test.uts.temporal.helpers.workflow_harness import capture_error, run_workflow


def client():
    return TemporalAblyHttpClient(idempotent_publishing=False)


# UTS: temporal/unit/TMPB2a/message-data-base64-0
async def test_tmpb2a_message_data_base64(temporal_client):
    async def body():
        channel = client().channels.get('chat')
        await channel.publish('bin', bytes([1, 2, 3]))
        await channel.publish([
            {'name': 'with-encoding', 'data': bytes([1, 2, 3]), 'encoding': 'utf-8'},
            {'name': 'empty-encoding', 'data': bytes([1, 2, 3]), 'encoding': ''},
            {'name': 'text', 'data': 'plain'},
        ])

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].input['messages'] == [{'name': 'bin', 'data': 'AQID', 'encoding': 'base64'}]
    assert run.calls[1].input['messages'] == [
        {'name': 'with-encoding', 'data': 'AQID', 'encoding': 'utf-8/base64'},
        {'name': 'empty-encoding', 'data': 'AQID', 'encoding': 'base64'},
        {'name': 'text', 'data': 'plain'},
    ]


# UTS: temporal/unit/TMPB2b/other-message-arguments-0
async def test_tmpb2b_other_message_arguments(temporal_client):
    async def body():
        ably = client()
        channel = ably.channels.get('chat')
        await ably.batch_publish({'channels': ['a'], 'messages': [{'data': bytes([1, 2, 3])}]})
        await channel.append_message({'serial': 's1', 'data': bytes([1, 2, 3])})
        await channel.get_message({'name': 'no-serial', 'data': bytes([1, 2, 3])})
        await channel.annotations.publish('s1', {'type': 't', 'data': bytes([1, 2, 3])})

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].input['specs']['messages'] == [{'data': 'AQID', 'encoding': 'base64'}]
    assert run.calls[1].input['message'] == {'serial': 's1', 'data': 'AQID', 'encoding': 'base64'}
    assert run.calls[2].input['serialOrMessage'] == {'name': 'no-serial', 'data': 'AQID', 'encoding': 'base64'}
    assert run.calls[3].input['annotation'] == {'type': 't', 'data': 'AQID', 'encoding': 'base64'}


# UTS: temporal/unit/TMPB3/object-bytes-base64-0
async def test_tmpb3_object_bytes_base64(temporal_client):
    async def body():
        await client().channels.get('chat').object.publish([
            {'objectId': 'map:1', 'mapSet': {'key': 'k', 'value': {'bytes': bytes([7, 8])}}},
            {'objectId': 'map:2', 'mapSet': {'key': 'k', 'value': {'string': 's'}}},
        ])
        await client().channels.get('chat').object.publish(
            {'mapCreate': {'semantics': 'lww', 'entries': {'a': {'data': {'bytes': bytes([7, 8])}},
                                                           'b': {'data': {'number': 1}}}}})

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].input['operations'][0]['mapSet']['value'] == {'bytes': 'Bwg='}
    assert run.calls[0].input['operations'][1]['mapSet']['value'] == {'string': 's'}
    assert run.calls[1].input['operations']['mapCreate']['entries'] == {
        'a': {'data': {'bytes': 'Bwg='}}, 'b': {'data': {'number': 1}},
    }


# UTS: temporal/unit/TMPB1b/binary-elsewhere-rejected-0
async def test_tmpb1b_binary_elsewhere_rejected(temporal_client):
    async def body():
        ably = client()
        return [
            await capture_error(lambda: ably.channels.get('chat').publish('e', {'image': bytes([1])})),
            await capture_error(lambda: ably.request('post', '/x', 3, None, {'blob': bytes([1])})),
            await capture_error(
                lambda: ably.push.admin.publish({'clientId': 'c'}, {'data': {'blob': bytes([1])}})),
        ]

    run = await run_workflow(temporal_client, body)

    assert all(error['is_application_failure'] and error['type'] == 'AblyError'
               and error['details']['code'] == 40003 and error['details']['statusCode'] == 400
               for error in run.result)
    assert 'publish()' in run.result[0]['details']['message']
    assert 'messages[0].data.image' in run.result[0]['details']['message']
    assert 'request()' in run.result[1]['details']['message']
    assert 'body.blob' in run.result[1]['details']['message']
    assert 'payload.data.blob' in run.result[2]['details']['message']
    assert len(run.calls) == 0


# UTS: temporal/unit/TMPB5a/result-data-decoded-0
async def test_tmpb5a_result_data_decoded(temporal_client):
    responders = {
        'ably.channel.history': lambda input: {'links': {}, 'items': [
            {'data': 'AQID', 'encoding': 'base64'},
            {'data': 'AQID', 'encoding': 'utf-8/base64'},
            {'data': 'text', 'encoding': None},
            {'data': 'AQID', 'encoding': 'json'},
        ]},
        'ably.channel.getMessage': lambda input: {'serial': 's1', 'data': 'Bwg=', 'encoding': 'base64'},
    }

    async def body():
        channel = TemporalAblyHttpClient().channels.get('chat')
        page = await channel.history()
        message = await channel.get_message('s1')
        return {'items': page.items, 'message': message}

    run = await run_workflow(temporal_client, body, responders)

    items = run.result['items']
    assert isinstance(items[0]['data'], bytes) and items[0]['data'] == bytes([1, 2, 3])
    assert items[0]['encoding'] is None
    assert isinstance(items[1]['data'], bytes) and items[1]['data'] == bytes([1, 2, 3])
    assert items[1]['encoding'] == 'utf-8'
    assert items[2] == {'data': 'text', 'encoding': None}
    assert items[3] == {'data': 'AQID', 'encoding': 'json'}
    assert run.result['message']['data'] == bytes([7, 8])
    assert run.result['message']['encoding'] is None


# UTS: temporal/unit/TMPB6/object-get-bytes-0
async def test_tmpb6_object_get_bytes(temporal_client):
    def object_get(input):
        if input['params']['compact'] is False:
            return {'objectId': 'root', 'map': {'semantics': 'lww', 'entries': {
                'blob': {'data': {'bytes': 'Bwg='}},
                'nested': {'data': {'objectId': 'map:1', 'map': {'semantics': 'lww', 'entries': {
                    'inner': {'data': {'bytes': 'AQID'}}}}}},
                'count': {'data': {'objectId': 'counter:1', 'counter': {'data': {'number': 1}}}},
            }}}
        return {'blob': 'Bwg='}

    async def body():
        object = TemporalAblyHttpClient().channels.get('chat').object
        return {'full': await object.get({'compact': False}), 'compact': await object.get({'compact': True})}

    run = await run_workflow(temporal_client, body, {'ably.channel.object.get': object_get})

    entries = run.result['full']['map']['entries']
    assert isinstance(entries['blob']['data']['bytes'], bytes)
    assert entries['blob']['data']['bytes'] == bytes([7, 8])
    assert entries['nested']['data']['map']['entries']['inner']['data']['bytes'] == bytes([1, 2, 3])
    assert entries['count']['data']['counter'] == {'data': {'number': 1}}
    assert run.result['compact'] == {'blob': 'Bwg='}
    assert run.calls[0].input == {'channel': 'chat', 'params': {'compact': False}}


# UTS: temporal/unit/TMPB7/request-base64-kept-0
async def test_tmpb7_request_base64_kept(temporal_client):
    responders = {'ably.request': lambda input: {
        'items': [{'data': 'AQID', 'encoding': 'base64'}], 'links': {},
        'statusCode': 200, 'success': True, 'headers': {},
    }}

    async def body():
        return (await TemporalAblyHttpClient().request('get', '/x', 3)).items

    run = await run_workflow(temporal_client, body, responders)

    assert run.result == [{'data': 'AQID', 'encoding': 'base64'}]
