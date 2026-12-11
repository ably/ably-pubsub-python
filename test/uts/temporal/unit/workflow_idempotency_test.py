"""Derived from uts/temporal/unit/workflow_idempotency.md in ably/specification.

Spec points: TMPI1a, TMPI1b, TMPI1e, TMPI2, TMPI3, TMPI3a, TMPI4, TMPI5, TMPI6, TMPI7a, TMPI7b, TMPI7c,
TMPO3a, TMPB8

`object.publish()` takes the call's idempotent publishing option as the keyword argument
`idempotent_publishing` (TMP3b), in place of the specification's options object.
"""

from ably.pubsub.server.temporal.workflow import TemporalAblyHttpClient
from test.uts.temporal.helpers.workflow_harness import UUID_PATTERN, capture_error, run_workflow, split_id


# UTS: temporal/unit/TMPI2/generated-message-ids-0
async def test_tmpi2_generated_message_ids(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient().channels.get('chat')
        await channel.publish([{'name': 'a'}, {'name': 'b'}, {'name': 'c'}])
        await channel.publish('d', 'x')

    run = await run_workflow(temporal_client, body)

    first = [split_id(message['id']) for message in run.calls[0].input['messages']]
    second = [split_id(message['id']) for message in run.calls[1].input['messages']]
    assert [id['index'] for id in first] == [0, 1, 2]
    assert all(id['base'] == first[0]['base'] for id in first)
    assert UUID_PATTERN.match(first[0]['base'])
    assert len(second) == 1
    assert second[0]['index'] == 0
    assert UUID_PATTERN.match(second[0]['base'])
    assert second[0]['base'] != first[0]['base']


# UTS: temporal/unit/TMPI2/caller-ids-kept-1
async def test_tmpi2_caller_ids_kept(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient().channels.get('chat')
        await channel.publish([{'name': 'a', 'id': 'mine'}, {'name': 'b'}])
        await channel.publish([{'name': 'c', 'id': ''}])

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].input['messages'] == [{'name': 'a', 'id': 'mine'}, {'name': 'b'}]
    assert UUID_PATTERN.match(split_id(run.calls[1].input['messages'][0]['id'])['base'])


# UTS: temporal/unit/TMPI1e/disabled-no-keys-0
async def test_tmpi1e_disabled_no_keys(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient(idempotent_publishing=False).channels.get('chat')
        await channel.publish('a', 'x')
        await channel.update_message({'serial': 's1'})
        await channel.annotations.publish('s1', {'type': 'reaction:distinct.v1'})
        await channel.object.publish({'objectId': 'counter:1', 'counterInc': {'number': 1}})

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].input['messages'] == [{'name': 'a', 'data': 'x'}]
    assert run.calls[1].input.get('options') is None
    assert run.calls[2].input['annotation'] == {'type': 'reaction:distinct.v1'}
    assert run.calls[3].input['operations'] == {'objectId': 'counter:1', 'counterInc': {'number': 1}}


# UTS: temporal/unit/TMPI1a/replay-same-ids-0
async def test_tmpi1a_replay_same_ids(temporal_client):
    async def body():
        client = TemporalAblyHttpClient()
        channel = client.channels.get('chat')
        await channel.publish([{'name': 'a'}, {'name': 'b'}])
        await channel.update_message({'serial': 's1'})
        await channel.annotations.publish('s1', {'type': 'reaction:distinct.v1'})

    run = await run_workflow(temporal_client, body)
    replayed = await run.replay_inputs()

    assert replayed == [call.input for call in run.calls]


# UTS: temporal/unit/TMPI3/per-spec-bases-0
async def test_tmpi3_per_spec_bases(temporal_client):
    async def body():
        await TemporalAblyHttpClient().batch_publish([
            {'channels': ['a'], 'messages': [{'name': 'x'}, {'name': 'y'}]},
            {'channels': ['b'], 'messages': {'name': 'z'}},
            {'channels': ['c'], 'messages': [{'name': 'w', 'id': 'mine'}]},
        ])

    run = await run_workflow(temporal_client, body)

    specs = run.calls[0].input['specs']
    first = [split_id(message['id']) for message in specs[0]['messages']]
    assert [id['index'] for id in first] == [0, 1]
    assert isinstance(specs[1]['messages'], dict)
    assert split_id(specs[1]['messages']['id'])['index'] == 0
    assert split_id(specs[1]['messages']['id'])['base'] != first[0]['base']
    assert specs[2]['messages'] == [{'name': 'w', 'id': 'mine'}]


# UTS: temporal/unit/TMPI4/idempotency-key-0
async def test_tmpi4_idempotency_key(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient().channels.get('chat')
        await channel.update_message({'serial': 's1'}, None, {'p': '1'})
        await channel.delete_message({'serial': 's1'})
        await channel.update_message({'serial': 's1'}, None, {'idempotencyKey': 'mine'})

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].input['options']['p'] == '1'
    assert UUID_PATTERN.match(run.calls[0].input['options']['idempotencyKey'])
    assert UUID_PATTERN.match(run.calls[1].input['options']['idempotencyKey'])
    assert run.calls[1].input['options']['idempotencyKey'] != run.calls[0].input['options']['idempotencyKey']
    assert run.calls[2].input['options'] == {'idempotencyKey': 'mine'}


# UTS: temporal/unit/TMPI5/no-key-for-append-0
async def test_tmpi5_no_key_for_append(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient().channels.get('chat')
        await channel.append_message({'serial': 's1', 'data': 'more'})
        await channel.patch_message({'serial': 's1'}, None, {'p': '1'})

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].input.get('options') is None
    assert run.calls[1].input['options'] == {'p': '1'}


# UTS: temporal/unit/TMPI6/annotation-id-0
async def test_tmpi6_annotation_id(temporal_client):
    async def body():
        annotations = TemporalAblyHttpClient().channels.get('chat').annotations
        await annotations.publish('s1', {'type': 'reaction:distinct.v1'})
        await annotations.delete('s1', {'type': 'reaction:distinct.v1', 'id': 'mine'})

    run = await run_workflow(temporal_client, body)

    id = split_id(run.calls[0].input['annotation']['id'])
    assert UUID_PATTERN.match(id['base'])
    assert id['index'] == 0
    assert run.calls[1].input['annotation']['id'] == 'mine'


# UTS: temporal/unit/TMPI7c/operation-ids-0
async def test_tmpi7c_operation_ids(temporal_client):
    async def body():
        await TemporalAblyHttpClient().channels.get('chat').object.publish([
            {'objectId': 'counter:1', 'counterInc': {'number': 1}},
            {'path': 'scores.alice', 'counterInc': {'number': 2}},
        ])

    run = await run_workflow(temporal_client, body)

    ids = [split_id(operation['id']) for operation in run.calls[0].input['operations']]
    assert [id['index'] for id in ids] == [0, 1]
    assert UUID_PATTERN.match(ids[0]['base'])
    assert ids[1]['base'] == ids[0]['base']


# UTS: temporal/unit/TMPI7a/not-deduplicated-rejected-0
async def test_tmpi7a_not_deduplicated_rejected(temporal_client):
    async def body():
        object = TemporalAblyHttpClient().channels.get('chat').object
        return [
            await capture_error(lambda: object.publish({'path': 'votes', 'counterCreate': {'count': 0}})),
            await capture_error(lambda: object.publish([
                {'objectId': 'counter:1', 'counterInc': {'number': 1}},
                {'mapCreate': {'semantics': 'lww', 'entries': {}}},
            ])),
            await capture_error(lambda: object.publish({'path': 'scores.*', 'counterInc': {'number': 1}})),
        ]

    run = await run_workflow(temporal_client, body)

    assert all(error['is_application_failure'] and error['type'] == 'AblyError'
               and error['details']['code'] == 40003 and error['details']['statusCode'] == 400
               for error in run.result)
    assert 'operations[1]' in run.result[1]['details']['message']
    assert len(run.calls) == 0


# UTS: temporal/unit/TMPI7a/caller-id-or-disabled-1
async def test_tmpi7a_caller_id_or_disabled(temporal_client):
    async def body():
        object = TemporalAblyHttpClient().channels.get('chat').object
        await object.publish({'path': 'votes', 'counterCreate': {'count': 0}, 'id': 'mine'})
        await object.publish({'path': 'votes', 'counterCreate': {'count': 0}}, idempotent_publishing=False)
        disabled_client = TemporalAblyHttpClient(idempotent_publishing=False)
        await disabled_client.channels.get('chat').object.publish(
            {'objectId': 'counter:1', 'counterInc': {'number': 1}}, idempotent_publishing=True)

    run = await run_workflow(temporal_client, body)

    assert len(run.calls) == 3
    assert run.calls[0].input['operations'] == {'path': 'votes', 'counterCreate': {'count': 0}, 'id': 'mine'}
    assert run.calls[1].input['operations'] == {'path': 'votes', 'counterCreate': {'count': 0}}
    assert UUID_PATTERN.match(split_id(run.calls[2].input['operations']['id'])['base'])


# UTS: temporal/unit/TMPB8/caller-objects-unmodified-0
async def test_tmpb8_caller_objects_unmodified(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient().channels.get('chat')
        message = {'name': 'a', 'data': bytes([1, 2])}
        options = {'p': '1'}
        annotation = {'type': 'reaction:distinct.v1'}
        operation = {'objectId': 'counter:1', 'counterInc': {'number': 1}}
        await channel.publish(message)
        await channel.update_message({'serial': 's1'}, None, options)
        await channel.annotations.publish('s1', annotation)
        await channel.object.publish(operation)
        return {'message': message, 'options': options, 'annotation': annotation, 'operation': operation}

    run = await run_workflow(temporal_client, body)

    assert run.result['message'] == {'name': 'a', 'data': bytes([1, 2])}
    assert run.result['options'] == {'p': '1'}
    assert run.result['annotation'] == {'type': 'reaction:distinct.v1'}
    assert run.result['operation'] == {'objectId': 'counter:1', 'counterInc': {'number': 1}}
