"""Derived from uts/temporal/unit/worker_retry_logging.md in ably/specification.

Spec points: TMPW7a, TMPW7b, TMPW7c, TMPW7d, TMPW7e, TMPW8

The activities run in an activity context whose logger records each line. The Python worker has no
``ably.channel.patchMessage`` or ``ably.channel.object.publish`` activity, because its REST client has no
such operation, so the cases that use them are left out.
"""

import json
import time

from ably.pubsub.server.temporal import create_activities
from test.uts.temporal.helpers.activity_harness import activity_context, mock_ably


def now():
    return time.time() * 1000


def every_request_succeeds(req):
    # A device save is answered with the device: the Python REST client builds a DeviceDetails from the
    # response, which needs an id, where ably-js accepts an empty object.
    if req.method == 'PUT' and req.url.path.startswith('/push/deviceRegistrations/'):
        req.respond_with(200, json.loads(req.body))
    else:
        req.respond_with(200, {})


def warnings(context):
    return [line for line in context.log if line.level == 'WARN']


async def run(activity_fn, input, **info):
    context = activity_context(**info)
    await context.run(activity_fn, input)
    return context


def activities():
    client, _requests = mock_ably(every_request_succeeds)
    return create_activities(client)


# UTS: temporal/unit/TMPW7a/not-idempotent-warning-0
async def test_tmpw7a_not_idempotent_warning():
    acts = activities()
    cases = [
        ['ably.channel.appendMessage', {'channel': 'chat', 'message': {'serial': 's1', 'data': 'x'}}],
        # ably.channel.patchMessage is left out: the Python worker has no such activity.
        ['ably.push.admin.publish', {'recipient': {'clientId': 'c'}, 'payload': {'notification': {}}}],
    ]
    for name, input in cases:
        first = await run(acts[name], input, attempt=1)
        assert warnings(first) == []
        retry = await run(acts[name], input, attempt=2)
        assert len(warnings(retry)) == 1
        assert warnings(retry)[0].attributes['reason'] == 'operation is not idempotent'
        assert warnings(retry)[0].message.startswith('Ably: ')


# UTS: temporal/unit/TMPW7b/no-ids-warning-0
async def test_tmpw7b_no_ids_warning():
    acts = activities()
    cases = [
        ['ably.channel.publish', {'channel': 'chat', 'messages': [{'id': 'b:0'}, {'name': 'no-id'}]}],
        ['ably.batchPublish', {'specs': [{'channels': ['a'], 'messages': [{'id': ''}]}]}],
        ['ably.channel.annotations.publish',
         {'channel': 'chat', 'messageOrSerial': 's1', 'annotation': {'type': 't'}}],
    ]
    for name, input in cases:
        context = await run(acts[name], input, attempt=2)
        assert len(warnings(context)) == 1, name
        assert warnings(context)[0].attributes['reason'] == 'no message IDs or idempotencyKey'


# UTS: temporal/unit/TMPW7c/no-key-warning-0
async def test_tmpw7c_no_key_warning():
    acts = activities()
    message = {'serial': 's1', 'data': 'x'}

    without_key = warnings(await run(acts['ably.channel.deleteMessage'], {'channel': 'chat', 'message': message},
                                     attempt=2))
    with_key = warnings(await run(acts['ably.channel.updateMessage'],
                                  {'channel': 'chat', 'message': message, 'options': {'idempotencyKey': 'k'}},
                                  attempt=2, scheduled_timestamp_ms=now() - 1000))

    assert len(without_key) == 1
    assert without_key[0].attributes['reason'] == 'no message IDs or idempotencyKey'
    assert with_key == []


# UTS: temporal/unit/TMPW7d/window-passed-warning-0
async def test_tmpw7d_window_passed_warning():
    acts = activities()

    context = await run(acts['ably.channel.publish'], {'channel': 'chat', 'messages': [{'id': 'b:0'}]},
                        attempt=3, scheduled_timestamp_ms=now() - 180000)

    assert len(warnings(context)) == 1
    assert warnings(context)[0].attributes['elapsedMs'] >= 180000


# UTS: temporal/unit/TMPW7e/no-warning-0
async def test_tmpw7e_no_warning():
    acts = activities()
    cases = [
        ['ably.channel.history', {'channel': 'chat'}],
        ['ably.request', {'method': 'post', 'path': '/x', 'version': 3, 'body': {}}],
        ['ably.push.admin.deviceRegistrations.save', {'argument': {'id': 'd1'}}],
        # ably.channel.object.publish is left out: the Python worker has no such activity.
    ]
    for name, input in cases:
        context = await run(acts[name], input, attempt=5, scheduled_timestamp_ms=now() - 1000)
        assert warnings(context) == [], name


# UTS: temporal/unit/TMPW8/no-sensitive-values-0
async def test_tmpw8_no_sensitive_values():
    acts = activities()

    publish = await run(acts['ably.channel.publish'],
                        {'channel': 'secret-channel', 'messages': [{'name': 'n', 'data': 'secret-data'}]},
                        attempt=2)
    update = await run(acts['ably.channel.updateMessage'],
                       {'channel': 'secret-channel', 'message': {'serial': 's1', 'data': 'secret-data'},
                        'options': {'idempotencyKey': 'secret-key'}},
                       attempt=2, scheduled_timestamp_ms=now() - 300000)

    lines = publish.log + update.log
    assert len(lines) == 2
    for line in lines:
        assert line.message.startswith('Ably: ')
        text = line.message + json.dumps(line.attributes, default=str)
        assert 'secret-channel' not in text
        assert 'secret-data' not in text
        assert 'secret-key' not in text
