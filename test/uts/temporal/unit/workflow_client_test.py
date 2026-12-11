"""Derived from uts/temporal/unit/workflow_client.md in ably/specification.

Spec points: TMPC1b, TMPC2d, TMPC3a, TMPC3b, TMPC3c, TMPC3d, TMPC4, TMPC5, TMPC6, TMPC7, TMPC8, TMPF3

The specification's camelCase options and methods are the snake_case ones of the Python API
(TMP3b): `activity_options`, `batch_publish()`, `status_code`, and so on. Activity options take the
form that `workflow.execute_activity()` takes, with `timedelta` durations and a `RetryPolicy`.
"""

from datetime import timedelta

from temporalio.api.enums.v1 import EventType
from temporalio.common import RetryPolicy

from ably.pubsub.server.temporal.workflow import TemporalAblyHttpClient
from test.uts.temporal.helpers.workflow_harness import ably_failure, capture_error, run_workflow


def assert_invalid_argument(error):
    assert error['is_application_failure'] is True
    assert error['type'] == 'AblyError'
    assert error['non_retryable'] is True
    assert error['details']['code'] == 40003
    assert error['details']['statusCode'] == 400
    assert error['details']['href'] == 'https://help.ably.io/error/40003'
    assert isinstance(error['details']['remediation'], str)


# UTS: temporal/unit/TMPC1b/construct-outside-workflow-0
def test_tmpc1b_construct_outside_workflow():
    client = TemporalAblyHttpClient()
    channel = client.channels.get('chat')

    assert isinstance(client, TemporalAblyHttpClient)
    assert channel.name == 'chat'


# UTS: temporal/unit/TMPC2d/both-options-task-failure-0
async def test_tmpc2d_both_options_task_failure(temporal_client):
    async def body():
        client = TemporalAblyHttpClient(activity_options={'start_to_close_timeout': timedelta(seconds=10)},
                                        local_activity_options={'start_to_close_timeout': timedelta(seconds=10)})
        await client.time()

    run = await run_workflow(temporal_client, body)

    assert run.task_failure is not None
    # Python's standard error for an invalid argument value is ValueError, which the task failure names.
    failed = [event.workflow_task_failed_event_attributes.failure for event in run.history.events
              if event.event_type == EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED]
    assert failed[0].application_failure_info.type == 'ValueError'
    assert run.failure is None
    assert len(run.calls) == 0


# UTS: temporal/unit/TMPC3a/default-activity-options-0
async def test_tmpc3a_default_activity_options(temporal_client):
    async def body():
        return await TemporalAblyHttpClient().time()

    run = await run_workflow(temporal_client, body)

    assert run.result == 1700000000000
    assert len(run.calls) == 1
    assert run.calls[0].name == 'ably.time'
    assert run.calls[0].is_local is False
    assert len(run.scheduled) == 1
    assert run.scheduled[0].start_to_close_timeout_ms == 30000


# UTS: temporal/unit/TMPC3a/activity-options-applied-1
async def test_tmpc3a_activity_options_applied(temporal_client):
    async def body():
        client = TemporalAblyHttpClient(activity_options={
            'start_to_close_timeout': timedelta(seconds=10),
            'retry_policy': RetryPolicy(maximum_attempts=3),
        })
        await client.time()

    run = await run_workflow(temporal_client, body)

    assert run.scheduled[0].start_to_close_timeout_ms == 10000
    assert run.scheduled[0].retry.maximum_attempts == 3


# UTS: temporal/unit/TMPC3b/local-activity-options-0
async def test_tmpc3b_local_activity_options(temporal_client):
    async def body():
        client = TemporalAblyHttpClient(local_activity_options={'retry_policy': RetryPolicy(maximum_attempts=2)})
        await client.channels.get('chat').publish('status', 'thinking')

    run = await run_workflow(temporal_client, body)

    assert len(run.calls) == 1
    assert run.calls[0].name == 'ably.channel.publish'
    assert run.calls[0].is_local is True
    assert run.calls[0].start_to_close_timeout_ms == 30000
    assert len(run.scheduled) == 0


# UTS: temporal/unit/TMPC4/summaries-0
async def test_tmpc4_summaries(temporal_client):
    def history(input):
        if input.get('params') == {'page': '2'}:
            return {'items': [], 'links': {}}
        return {'items': [], 'links': {'next': {'page': '2'}}}

    async def body():
        client = TemporalAblyHttpClient()
        channel = client.channels.get('chat:123')
        await channel.publish('e', 'd')
        await channel.presence.get()
        page = await channel.history()
        await page.next()
        await client.time()
        await client.request('post', '/keys', 3, {'secret': 's'}, {'a': 1})
        await client.batch_publish([
            {'channels': ['a', 'b'], 'messages': [{'name': 'x'}]},
            {'channels': ['b'], 'messages': [{'name': 'y'}]},
        ])
        await client.batch_presence(['a'])
        await client.push.admin.device_registrations.save({'id': 'device-1'})

    run = await run_workflow(temporal_client, body, {'ably.channel.history': history})

    # Summaries keep the camelCase operation names of the activity contract (TMP3c).
    assert [activity.summary for activity in run.scheduled] == [
        'publish chat:123',
        'presence.get chat:123',
        'history chat:123',
        'history chat:123 (next page)',
        'time',
        'request POST /keys',
        'batchPublish (2 channels)',
        'batchPresence (1 channel)',
        'push.admin.deviceRegistrations.save',
    ]


# UTS: temporal/unit/TMPC3c/summary-overrides-options-0
async def test_tmpc3c_summary_overrides_options(temporal_client):
    async def body():
        client = TemporalAblyHttpClient(activity_options={'summary': 'mine'})
        await client.channels.get('chat').status()

    run = await run_workflow(temporal_client, body)

    assert run.scheduled[0].summary == 'status chat'


# UTS: temporal/unit/TMPC3d/activity-failure-0
async def test_tmpc3d_activity_failure(temporal_client):
    details = {'code': 40160, 'statusCode': 401, 'message': 'Not permitted'}

    def publish(input):
        raise ably_failure(details, non_retryable=True)

    async def body():
        client = TemporalAblyHttpClient()
        return await capture_error(lambda: client.channels.get('chat').publish('e', 'd'))

    run = await run_workflow(temporal_client, body, {'ably.channel.publish': publish})

    assert run.result['is_activity_failure'] is True
    assert run.result['activity_type'] == 'ably.channel.publish'
    assert run.result['details'] == details
    assert len(run.calls) == 1


# UTS: temporal/unit/TMPC5/time-0
async def test_tmpc5_time(temporal_client):
    async def body():
        return await TemporalAblyHttpClient().time()

    run = await run_workflow(temporal_client, body)

    assert run.result == 1700000000000
    assert run.calls[0].input is None


# UTS: temporal/unit/TMPC6a/invalid-method-path-0
async def test_tmpc6a_invalid_method_path(temporal_client):
    async def body():
        client = TemporalAblyHttpClient()
        return [
            await capture_error(lambda: client.request(42, '/time', 3)),
            await capture_error(lambda: client.request('get', None, 3)),
        ]

    run = await run_workflow(temporal_client, body)

    for error in run.result:
        assert_invalid_argument(error)
    assert 'method' in run.result[0]['details']['message']
    assert 'path' in run.result[1]['details']['message']
    assert len(run.calls) == 0


# UTS: temporal/unit/TMPC6b/request-input-0
async def test_tmpc6b_request_input(temporal_client):
    def request(input):
        return {'items': [{'n': 1}], 'links': {}, 'statusCode': 201, 'success': True,
                'headers': {'content-type': 'application/json'}}

    async def body():
        response = await TemporalAblyHttpClient().request('post', '/things', 3, {'q': '1'}, {'a': 1},
                                                          {'X-Custom': 'y'})
        return {'items': response.items, 'status_code': response.status_code, 'success': response.success,
                'error_code': response.error_code, 'error_message': response.error_message,
                'headers': response.headers}

    run = await run_workflow(temporal_client, body, {'ably.request': request})

    assert run.calls[0].name == 'ably.request'
    assert run.calls[0].input == {
        'method': 'post', 'path': '/things', 'version': 3,
        'params': {'q': '1'}, 'body': {'a': 1}, 'headers': {'X-Custom': 'y'},
    }
    assert run.result == {
        'items': [{'n': 1}], 'status_code': 201, 'success': True,
        'error_code': None, 'error_message': None, 'headers': {'content-type': 'application/json'},
    }


# UTS: temporal/unit/TMPC7/batch-publish-input-0
async def test_tmpc7_batch_publish_input(temporal_client):
    async def body():
        client = TemporalAblyHttpClient(idempotent_publishing=False)
        single = await client.batch_publish({'channels': ['a'], 'messages': [{'name': 'x'}]})
        many = await client.batch_publish([{'channels': ['a'], 'messages': [{'name': 'x'}]}])
        return [single, many]

    run = await run_workflow(temporal_client, body)

    assert run.calls[0].input == {'specs': {'channels': ['a'], 'messages': [{'name': 'x'}]}}
    assert run.calls[1].input == {'specs': [{'channels': ['a'], 'messages': [{'name': 'x'}]}]}
    assert run.result[0] == {'successCount': 0, 'failureCount': 0, 'results': []}
    assert run.result[1] == [{'successCount': 0, 'failureCount': 0, 'results': []}]


# UTS: temporal/unit/TMPC8a/invalid-channels-0
async def test_tmpc8a_invalid_channels(temporal_client):
    async def body():
        client = TemporalAblyHttpClient()
        return [
            await capture_error(lambda: client.batch_presence('a,b')),
            await capture_error(lambda: client.batch_presence(['a', 1])),
        ]

    run = await run_workflow(temporal_client, body)

    assert all(error['type'] == 'AblyError' and error['details']['code'] == 40003 for error in run.result)
    assert len(run.calls) == 0


# UTS: temporal/unit/TMPC8b/batch-presence-decoded-0
async def test_tmpc8b_batch_presence_decoded(temporal_client):
    def batch_presence(input):
        return [{
            'successCount': 1, 'failureCount': 0,
            'results': [{'channel': 'a', 'presence': [{'clientId': 'c1', 'data': 'AQID', 'encoding': 'base64'}]}],
        }]

    async def body():
        batches = await TemporalAblyHttpClient().batch_presence(['a'])
        return batches[0]['results'][0]['presence'][0]

    run = await run_workflow(temporal_client, body, {'ably.batchPresence': batch_presence})

    assert run.calls[0].input == {'channels': ['a']}
    assert isinstance(run.result['data'], bytes)
    assert run.result['data'] == bytes([1, 2, 3])
    assert run.result['encoding'] is None
