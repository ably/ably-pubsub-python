"""Derived from uts/temporal/integration/temporal_http_test.md in ably/specification.

Spec points: TMPA1, TMPB1, TMPB5, TMPI1, TMPI2, TMPW1c, TMPW4b

The worker registers the plugin, so its workflows run in the workflow sandbox with the runner the plugin
sets, as an application's do. The workflows are in `workflows.py`, which the sandbox imports.
"""

import uuid

from temporalio.worker import Worker

from ably.pubsub.server.temporal import AblyHttpPlugin, create_activities
from test.uts.helpers.client import sandbox_rest_client, wall_clock_poll_until
from test.uts.helpers.sandbox import SANDBOX_ENDPOINT, random_id
from test.uts.temporal.helpers.activity_harness import run_activity
from test.uts.temporal.helpers.workflow_harness import UUID_PATTERN, _scheduled, split_id
from test.uts.temporal.integration.workflows import BinaryRoundTripWorkflow, CaptureErrorWorkflow, PublishWorkflow

WORKFLOWS = [PublishWorkflow, BinaryRoundTripWorkflow, CaptureErrorWorkflow]


def http_plugin(key):
    return AblyHttpPlugin(client_options={'key': key, 'endpoint': SANDBOX_ENDPOINT, 'use_binary_protocol': False})


async def execute(client, workflow_run, *args, plugins):
    """Runs a workflow to completion on a worker with `plugins`, and returns its result and history."""
    task_queue = f'ably-temporal-{uuid.uuid4()}'
    async with Worker(client, task_queue=task_queue, workflows=WORKFLOWS, plugins=plugins):
        handle = await client.start_workflow(workflow_run, args=list(args), id=f'ably-it-{uuid.uuid4()}',
                                             task_queue=task_queue)
        result = await handle.result()
        history = await handle.fetch_history()
    return result, await _scheduled(client, history)


async def history_with(rest, channel_name, count):
    async def page_with_count():
        page = await rest.channels.get(channel_name).history(direction='forwards')
        return page if len(page.items) >= count else None

    return await wall_clock_poll_until(page_with_count, timeout=10,
                                       description=f'{count} messages to reach the history of {channel_name}')


# UTS: temporal/integration/TMPI1/publish-with-ids-0
async def test_tmpi1_publish_with_ids(sandbox, temporal_client):
    channel_name = f'temporal-TMPI1-{random_id()}'
    rest = sandbox_rest_client(sandbox.key_str)

    await execute(temporal_client, PublishWorkflow.run, channel_name,
                  [{'name': 'a', 'data': 'one'}, {'name': 'b', 'data': {'n': 2}}],
                  plugins=[http_plugin(sandbox.key_str)])
    history = await history_with(rest, channel_name, 2)

    first, second = split_id(history.items[0].id), split_id(history.items[1].id)
    assert UUID_PATTERN.match(first['base'])
    assert second['base'] == first['base']
    assert [first['index'], second['index']] == [0, 1]
    assert history.items[0].name == 'a'
    assert history.items[0].data == 'one'
    assert history.items[1].data == {'n': 2}


# UTS: temporal/integration/TMPI2/dedup-on-retry-0
async def test_tmpi2_dedup_on_retry(sandbox, temporal_client):
    channel_name = f'temporal-TMPI2-{random_id()}'
    rest = sandbox_rest_client(sandbox.key_str)

    _, scheduled = await execute(temporal_client, PublishWorkflow.run, channel_name, None, 'e', 'data',
                                 plugins=[http_plugin(sandbox.key_str)])
    publish_input = next(activity.input for activity in scheduled if activity.name == 'ably.channel.publish')

    # Runs the same activity input again, as a retry would.
    await run_activity(create_activities(rest)['ably.channel.publish'], publish_input, attempt=2)
    history = await history_with(rest, channel_name, 1)

    assert len(history.items) == 1


# UTS: temporal/integration/TMPB5/binary-round-trip-0
async def test_tmpb5_binary_round_trip(sandbox, temporal_client):
    channel_name = f'temporal-TMPB5-{random_id()}'
    data = bytes([0, 1, 2, 250, 255])
    rest = sandbox_rest_client(sandbox.key_str)

    # The workflow compares the data as it receives it, since bytes cannot be a JSON workflow result.
    result, _ = await execute(temporal_client, BinaryRoundTripWorkflow.run, channel_name, data.hex(),
                              plugins=[http_plugin(sandbox.key_str)])
    rest_history = await history_with(rest, channel_name, 1)

    assert result == {'is_bytes': True, 'hex': data.hex()}
    assert rest_history.items[0].data == data


# UTS: temporal/integration/TMPW4b/capability-error-0
async def test_tmpw4b_capability_error(sandbox, temporal_client):
    subscribe_only_key = sandbox.key(3).key_str

    result, scheduled = await execute(temporal_client, CaptureErrorWorkflow.run, f'temporal-TMPW4b-{random_id()}',
                                      plugins=[http_plugin(subscribe_only_key)])

    assert result['is_activity_failure'] is True
    assert result['details']['code'] == 40160
    assert result['details']['statusCode'] == 401
    assert result['non_retryable'] is True
    assert next(activity for activity in scheduled if activity.name == 'ably.channel.publish').attempts == 1

