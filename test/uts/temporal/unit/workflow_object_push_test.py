"""Derived from uts/temporal/unit/workflow_object_push.md in ably/specification.

Spec points: TMPO2, TMPO3b, TMPO3d, TMPH1, TMPH2a, TMPH2b, TMPH2c, TMPH3a-TMPH3d, TMPH4, TMPH5

The push admin methods take their snake_case names, such as ``device_registrations.remove_where()`` and
``live_activity.start()``. The workflow side has ``create_apns_broadcast()`` and ``live_activity``, which only
schedule activities, although the Python worker registers no activities for them, so TMPH1's Live Activity
test applies here.
"""

from ably.pubsub.server.temporal.workflow import TemporalAblyHttpClient
from test.uts.temporal.helpers.workflow_harness import capture_error, run_workflow


# UTS: temporal/unit/TMPO2/object-get-input-0
async def test_tmpo2_object_get_input(temporal_client):
    async def body():
        object = TemporalAblyHttpClient().channels.get('chat').object
        return [await object.get(), await object.get({'objectId': 'map:1', 'path': 'a.b'})]

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].name == 'ably.channel.object.get'
    assert run.calls[0].input == {'channel': 'chat'}
    assert run.calls[1].input == {'channel': 'chat', 'params': {'objectId': 'map:1', 'path': 'a.b'}}
    assert run.result == [{}, {}]


# UTS: temporal/unit/TMPO3d/single-or-array-0
async def test_tmpo3d_single_or_array(temporal_client):
    async def body():
        object = TemporalAblyHttpClient(idempotent_publishing=False).channels.get('chat').object
        result = await object.publish({'objectId': 'counter:1', 'counterInc': {'number': 1}})
        await object.publish([{'objectId': 'counter:1', 'counterInc': {'number': 1}}])
        return result

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].input == {'channel': 'chat',
                                  'operations': {'objectId': 'counter:1', 'counterInc': {'number': 1}}}
    assert run.calls[1].input['operations'] == [{'objectId': 'counter:1', 'counterInc': {'number': 1}}]
    assert run.result == {'messageId': 'm1', 'channel': 'chat', 'objectIds': []}


# UTS: temporal/unit/TMPO3b/invalid-operation-0
async def test_tmpo3b_invalid_operation(temporal_client):
    async def body():
        object = TemporalAblyHttpClient().channels.get('chat').object
        return [
            await capture_error(lambda: object.publish(None)),
            await capture_error(lambda: object.publish(
                [{'objectId': 'counter:1', 'counterInc': {'number': 1}}, 'x'])),
        ]

    run = await run_workflow(temporal_client, body)

    assert all(error['type'] == 'AblyError' and error['details']['code'] == 40003 for error in run.result)
    assert 'operations[1]' in run.result[1]['details']['message']
    assert len(run.calls) == 0


# UTS: temporal/unit/TMPH1/push-admin-inputs-0
async def test_tmph1_push_admin_inputs(temporal_client):
    async def body():
        admin = TemporalAblyHttpClient().push.admin
        await admin.publish({'clientId': 'c1'}, {'notification': {'title': 'Hi'}})
        saved = await admin.device_registrations.save({'id': 'd1', 'platform': 'ios'})
        await admin.device_registrations.get('d1')
        await admin.device_registrations.get({'id': 'd1', 'platform': 'ios'})
        await admin.device_registrations.remove({'platform': 'ios'})
        devices = await admin.device_registrations.list({'clientId': 'c1'})
        await admin.device_registrations.remove_where({'clientId': 'c1'})
        await admin.channel_subscriptions.save({'channel': 'news', 'clientId': 'c1'})
        await admin.channel_subscriptions.list({'channel': 'news'})
        await admin.channel_subscriptions.list_channels({})
        await admin.channel_subscriptions.remove({'channel': 'news', 'clientId': 'c1'})
        await admin.channel_subscriptions.remove_where({'channel': 'news'})
        return {'saved': saved, 'devices': devices.items}

    run = await run_workflow(temporal_client, body)

    assert [[call.name, call.input] for call in run.calls] == [
        ['ably.push.admin.publish',
         {'recipient': {'clientId': 'c1'}, 'payload': {'notification': {'title': 'Hi'}}}],
        ['ably.push.admin.deviceRegistrations.save', {'argument': {'id': 'd1', 'platform': 'ios'}}],
        ['ably.push.admin.deviceRegistrations.get', {'argument': 'd1'}],
        ['ably.push.admin.deviceRegistrations.get', {'argument': 'd1'}],
        ['ably.push.admin.deviceRegistrations.remove', {'argument': {'platform': 'ios'}}],
        ['ably.push.admin.deviceRegistrations.list', {'params': {'clientId': 'c1'}}],
        ['ably.push.admin.deviceRegistrations.removeWhere', {'argument': {'clientId': 'c1'}}],
        ['ably.push.admin.channelSubscriptions.save', {'argument': {'channel': 'news', 'clientId': 'c1'}}],
        ['ably.push.admin.channelSubscriptions.list', {'params': {'channel': 'news'}}],
        ['ably.push.admin.channelSubscriptions.listChannels', {'params': {}}],
        ['ably.push.admin.channelSubscriptions.remove', {'argument': {'channel': 'news', 'clientId': 'c1'}}],
        ['ably.push.admin.channelSubscriptions.removeWhere', {'argument': {'channel': 'news'}}],
    ]
    assert run.result == {'saved': {'id': 'd1', 'platform': 'ios'}, 'devices': []}


# UTS: temporal/unit/TMPH1/live-activity-inputs-1
async def test_tmph1_live_activity_inputs(temporal_client):
    async def body():
        admin = TemporalAblyHttpClient().push.admin
        broadcast = await admin.create_apns_broadcast({'messageStoragePolicy': 1})
        await admin.live_activity.start({'recipient': {'channels': ['a']}, 'id': 'b1', 'apns': {}})
        await admin.live_activity.update({'id': 'b1', 'apns': {}})
        await admin.live_activity.end({'id': 'b1', 'apns': {}})
        return broadcast

    run = await run_workflow(temporal_client, body)

    assert [call.name for call in run.calls] == [
        'ably.push.admin.createApnsBroadcast', 'ably.push.admin.liveActivity.start',
        'ably.push.admin.liveActivity.update', 'ably.push.admin.liveActivity.end',
    ]
    assert run.calls[1].input == {'argument': {'recipient': {'channels': ['a']}, 'id': 'b1', 'apns': {}}}
    assert run.result == {'messageStoragePolicy': 1}


# UTS: temporal/unit/TMPH2a/invalid-push-arguments-0
async def test_tmph2a_invalid_push_arguments(temporal_client):
    async def body():
        admin = TemporalAblyHttpClient().push.admin
        return [
            await capture_error(lambda: admin.publish(None, {'notification': {}})),
            await capture_error(lambda: admin.publish({'clientId': 'c1'}, 'payload')),
            await capture_error(lambda: admin.live_activity.start({'id': 'b1', 'apns': {}})),
            await capture_error(lambda: admin.device_registrations.save([])),
            await capture_error(lambda: admin.channel_subscriptions.remove_where(None)),
            await capture_error(lambda: admin.device_registrations.get(None)),
        ]

    run = await run_workflow(temporal_client, body)

    assert all(error['is_application_failure'] and error['type'] == 'AblyError'
               and error['details']['code'] == 40003 for error in run.result)
    assert 'recipient' in run.result[0]['details']['message']
    assert 'payload' in run.result[1]['details']['message']
    assert 'params.recipient' in run.result[2]['details']['message']
    assert len(run.calls) == 0
