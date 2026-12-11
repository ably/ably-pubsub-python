"""Derived from uts/temporal/unit/workflow_channel.md in ably/specification.

Spec points: TMPN1a, TMPN1b, TMPN1c, TMPN2, TMPN3a-TMPN3e, TMPN4a-TMPN4d, TMPN5, TMPN6a-TMPN6d, TMPN7,
TMPN8a, TMPN8b

Messages, params and results are dicts with the wire field names, and methods have the snake_case names
of the Python API (TMP3b), which the error messages name: `get_message()` rather than `getMessage()`.
"""

from ably.pubsub.server.temporal.workflow import TemporalAblyHttpClient
from test.uts.temporal.helpers.workflow_harness import capture_error, run_workflow


def is_invalid_argument(error):
    return error['type'] == 'AblyError' and error['details']['code'] == 40003


# UTS: temporal/unit/TMPN1a/same-channel-object-0
async def test_tmpn1a_same_channel_object(temporal_client):
    async def body():
        client = TemporalAblyHttpClient()
        a = client.channels.get('chat')
        b = client.channels.get('chat')
        c = client.channels.get('other')
        return {
            'same': a is b, 'different': a is not c, 'name': a.name,
            'has_presence': a.presence is not None, 'has_annotations': a.annotations is not None,
            'has_object': a.object is not None,
        }

    run = await run_workflow(temporal_client, body)

    assert run.result == {'same': True, 'different': True, 'name': 'chat',
                          'has_presence': True, 'has_annotations': True, 'has_object': True}
    assert len(run.calls) == 0


# UTS: temporal/unit/TMPN1c/channel-options-rejected-0
async def test_tmpn1c_channel_options_rejected(temporal_client):
    async def body():
        client = TemporalAblyHttpClient()
        return await capture_error(lambda: client.channels.get('secret', {'cipher': {'key': 'k'}}))

    run = await run_workflow(temporal_client, body)

    assert run.result['type'] == 'AblyError'
    assert run.result['details']['code'] == 40003
    assert run.result['details']['statusCode'] == 400
    assert len(run.calls) == 0


# UTS: temporal/unit/TMPN3a/publish-overloads-0
async def test_tmpn3a_publish_overloads(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient(idempotent_publishing=False).channels.get('chat')
        result = await channel.publish('greeting', 'hello', {'quickAck': True})
        await channel.publish(None, {'a': 1})
        await channel.publish({'name': 'single', 'data': 1}, {'param': 'x'})
        await channel.publish([{'name': 'one'}, {'name': 'two'}])
        return result

    run = await run_workflow(temporal_client, body)

    inputs = [call.input for call in run.calls]
    assert all(call.name == 'ably.channel.publish' for call in run.calls)
    assert inputs[0] == {'channel': 'chat', 'messages': [{'name': 'greeting', 'data': 'hello'}],
                         'options': {'quickAck': True}}
    assert inputs[1] == {'channel': 'chat', 'messages': [{'name': None, 'data': {'a': 1}}]}
    assert inputs[2] == {'channel': 'chat', 'messages': [{'name': 'single', 'data': 1}], 'options': {'param': 'x'}}
    assert inputs[3] == {'channel': 'chat', 'messages': [{'name': 'one'}, {'name': 'two'}]}
    assert run.result == {'serials': [None]}


# UTS: temporal/unit/TMPN3d/invalid-first-argument-0
async def test_tmpn3d_invalid_first_argument(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient().channels.get('chat')
        return [
            await capture_error(lambda: channel.publish(42)),
            await capture_error(lambda: channel.publish(True, 'x')),
        ]

    run = await run_workflow(temporal_client, body)

    assert all(error['is_application_failure'] and is_invalid_argument(error) for error in run.result)
    assert 'publish()' in run.result[0]['details']['message']
    assert len(run.calls) == 0


# UTS: temporal/unit/TMPN4b/serial-argument-0
async def test_tmpn4b_serial_argument(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient().channels.get('chat')
        got = await channel.get_message('serial-1')
        await channel.get_message({'serial': 'serial-2', 'name': 'big', 'data': 'lots of data'})
        await channel.get_message({'name': 'no-serial'})
        await channel.get_message_versions({'serial': 'serial-3'}, {'limit': 5})
        await channel.annotations.get({'serial': 'serial-4', 'data': 'x'}, None)
        return got

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].input == {'channel': 'chat', 'serialOrMessage': 'serial-1'}
    assert run.calls[1].input == {'channel': 'chat', 'serialOrMessage': 'serial-2'}
    assert run.calls[2].input == {'channel': 'chat', 'serialOrMessage': {'name': 'no-serial'}}
    assert run.calls[3].input == {'channel': 'chat', 'serialOrMessage': 'serial-3', 'params': {'limit': 5}}
    assert run.calls[4].input == {'channel': 'chat', 'messageOrSerial': 'serial-4', 'params': None}
    assert run.result == {'serial': 'serial-1', 'name': 'got'}


# UTS: temporal/unit/TMPN4d/invalid-serial-argument-0
async def test_tmpn4d_invalid_serial_argument(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient().channels.get('chat')
        return [
            await capture_error(lambda: channel.get_message(None)),
            await capture_error(lambda: channel.get_message_versions(42)),
            await capture_error(lambda: channel.annotations.publish(None, {'type': 'reaction:distinct.v1'})),
        ]

    run = await run_workflow(temporal_client, body)

    assert all(is_invalid_argument(error) for error in run.result)
    # The message names the Python method, get_message(), for the specification's getMessage() (TMP3b).
    assert 'get_message()' in run.result[0]['details']['message']
    assert len(run.calls) == 0


# UTS: temporal/unit/TMPN5/history-status-input-0
async def test_tmpn5_history_status_input(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient().channels.get('chat')
        page = await channel.history({'limit': 10, 'direction': 'forwards'})
        status = await channel.status()
        return {'items': page.items, 'status': status}

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].name == 'ably.channel.history'
    assert run.calls[0].input == {'channel': 'chat', 'params': {'limit': 10, 'direction': 'forwards'}}
    assert run.calls[1].name == 'ably.channel.status'
    assert run.calls[1].input == {'channel': 'chat'}
    assert run.result == {'items': [], 'status': {'channelId': 'chat'}}


# UTS: temporal/unit/TMPN6b/message-operation-input-0
async def test_tmpn6b_message_operation_input(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient(idempotent_publishing=False).channels.get('chat')
        message = {'serial': 's1', 'data': 'new'}
        operation = {'description': 'edit'}
        result = await channel.update_message(message, operation, {'p': '1'})
        await channel.delete_message(message, operation)
        await channel.append_message(message, operation, {'p': '2'})
        await channel.patch_message(
            {'serial': 's1', 'patches': {'data': [{'op': 'append', 'path': '/t', 'value': 'x'}]}})
        return result

    run = await run_workflow(temporal_client, body)

    assert [call.name for call in run.calls] == ['ably.channel.updateMessage', 'ably.channel.deleteMessage',
                                                 'ably.channel.appendMessage', 'ably.channel.patchMessage']
    assert run.calls[0].input == {'channel': 'chat', 'message': {'serial': 's1', 'data': 'new'},
                                  'operation': {'description': 'edit'}, 'options': {'p': '1'}}
    assert run.calls[1].input.get('options') is None
    assert run.calls[2].input['options'] == {'p': '2'}
    assert run.calls[3].input['message'] == {
        'serial': 's1', 'patches': {'data': [{'op': 'append', 'path': '/t', 'value': 'x'}]}}
    assert run.result == {'versionSerial': 'v1'}


# UTS: temporal/unit/TMPN6a/invalid-message-0
async def test_tmpn6a_invalid_message(temporal_client):
    async def body():
        channel = TemporalAblyHttpClient().channels.get('chat')
        return [
            await capture_error(lambda: channel.update_message(None)),
            await capture_error(lambda: channel.delete_message('s1')),
            await capture_error(lambda: channel.append_message([{'serial': 's1'}])),
            await capture_error(lambda: channel.patch_message(42)),
        ]

    run = await run_workflow(temporal_client, body)

    assert all(is_invalid_argument(error) and error['details']['statusCode'] == 400 for error in run.result)
    # The message names the Python method, update_message(), for the specification's updateMessage() (TMP3b).
    assert 'update_message()' in run.result[0]['details']['message']
    assert len(run.calls) == 0


# UTS: temporal/unit/TMPN7/presence-input-0
async def test_tmpn7_presence_input(temporal_client):
    def presence_get(input):
        return {'items': [{'clientId': 'c1', 'action': 1}], 'links': {}}

    async def body():
        presence = TemporalAblyHttpClient().channels.get('chat').presence
        members = await presence.get({'clientId': 'c1'})
        await presence.history()
        return members.items

    run = await run_workflow(temporal_client, body, {'ably.channel.presence.get': presence_get})

    assert run.calls[0].name == 'ably.channel.presence.get'
    assert run.calls[0].input == {'channel': 'chat', 'params': {'clientId': 'c1'}}
    assert run.calls[1].name == 'ably.channel.presence.history'
    assert run.calls[1].input == {'channel': 'chat'}
    assert run.result == [{'clientId': 'c1', 'action': 1}]


# UTS: temporal/unit/TMPN8a/annotations-input-0
async def test_tmpn8a_annotations_input(temporal_client):
    async def body():
        annotations = TemporalAblyHttpClient(idempotent_publishing=False).channels.get('chat').annotations
        result = await annotations.publish('s1', {'type': 'reaction:distinct.v1', 'name': '👍'})
        await annotations.delete({'serial': 's1'}, {'type': 'reaction:distinct.v1', 'name': '👍'})
        await annotations.get('s1', {'limit': 2})
        return result

    run = await run_workflow(temporal_client, body)

    assert [call.name for call in run.calls] == ['ably.channel.annotations.publish',
                                                 'ably.channel.annotations.delete', 'ably.channel.annotations.get']
    assert run.calls[0].input == {'channel': 'chat', 'messageOrSerial': 's1',
                                  'annotation': {'type': 'reaction:distinct.v1', 'name': '👍'}}
    assert run.calls[1].input['messageOrSerial'] == 's1'
    assert run.calls[2].input == {'channel': 'chat', 'messageOrSerial': 's1', 'params': {'limit': 2}}
    assert run.result is None


# UTS: temporal/unit/TMPN8a/invalid-annotation-1
async def test_tmpn8a_invalid_annotation(temporal_client):
    async def body():
        annotations = TemporalAblyHttpClient().channels.get('chat').annotations
        return [
            await capture_error(lambda: annotations.publish('s1', None)),
            await capture_error(lambda: annotations.delete('s1', ['x'])),
        ]

    run = await run_workflow(temporal_client, body)

    assert all(is_invalid_argument(error) for error in run.result)
    assert len(run.calls) == 0
