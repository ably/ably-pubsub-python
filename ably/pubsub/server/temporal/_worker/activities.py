"""The Ably activities, which perform Ably REST operations on behalf of workflows (TMPW2-TMPW8)."""

from __future__ import annotations

import asyncio
import contextvars
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, TypeVar
from urllib.parse import parse_qsl, quote, urlencode, urlsplit

from temporalio import activity

from ably.pubsub.server.temporal._common.activities import ActivityNames
from ably.pubsub.server.temporal._common.wire import (
    bytes_to_base64,
    encode_binary_data,
    to_wire_value,
)
from ably.pubsub.server.temporal._worker.errors import to_activity_failure
from ably.pubsub.types.annotation import Annotation
from ably.pubsub.types.batch import BatchPublishSpec
from ably.pubsub.types.message import Message
from ably.pubsub.types.mixins import EncodeDataMixin
from ably.pubsub.types.operations import MessageOperation
from ably.pubsub.util.clock import Clock, select_clock
from ably.pubsub.util.exceptions import AblyException

T = TypeVar('T')

DEDUPLICATION_WINDOW_MS = 2 * 60 * 1000
"""How long after Ably accepts a call it deduplicates a retry of it. The worker cannot see when Ably accepted
the first attempt, so the activity's first scheduled time stands in for it."""

NOT_IDEMPOTENT = 'operation is not idempotent'
NO_IDS = 'no message IDs or idempotencyKey'
DEDUPLICATED = 'deduplicated'

UNSUPPORTED_ACTIVITIES = frozenset({
    ActivityNames.PATCH_MESSAGE,
    ActivityNames.OBJECT_GET,
    ActivityNames.OBJECT_PUBLISH,
    ActivityNames.PUSH_CREATE_APNS_BROADCAST,
    ActivityNames.PUSH_LIVE_ACTIVITY_START,
    ActivityNames.PUSH_LIVE_ACTIVITY_UPDATE,
    ActivityNames.PUSH_LIVE_ACTIVITY_END,
})
"""The activities this worker does not register, because the Python REST client has no such operation:
``patch_message``, LiveObjects over REST, and the APNs broadcast and Live Activity calls of push admin. A
workflow that calls one gets an activity that no worker runs, which times out per its activity options."""


def create_activities(client: Any) -> dict[str, Callable[..., Awaitable[Any]]]:
    """Creates the Ably activities, keyed by their names, which perform each operation with ``client``
    (TMPW2).

    ``AblyHttpPlugin`` registers them on a worker, so most applications do not need to call this. Use it
    to register the activities without the plugin, with ``Worker(activities=list(...values()))``.

    Create ``client`` for the activities alone. The activities get each channel from ``client`` when they
    need it, and release it once no activity is using it.

    Every activity fails with an ``ApplicationError`` of type ``AblyError`` when the REST client raises an
    Ably error. The failure is retryable only when the error is likely to be transient.

    While an activity with a ``heartbeat_timeout`` waits for Ably, it heartbeats every half of that
    timeout. Temporal's cancellation of the activity cancels the request in progress, as it cancels any
    ``await`` in an activity.
    """
    clock = select_clock(client.options)
    leases = _ChannelLeases(client)
    admin = client.push.admin

    def define(name: str, body: Callable[[dict[str, Any]], Awaitable[Any]],
               retry: Callable[[dict[str, Any]], str] | str | None = None) -> Callable[..., Awaitable[Any]]:
        async def run_activity(input: dict[str, Any] | None = None) -> Any:
            arguments = input if isinstance(input, dict) else {}
            effect = retry(arguments) if callable(retry) else retry
            return await _run(clock, lambda: body(arguments), effect)

        run_activity.__name__ = run_activity.__qualname__ = name.replace('.', '_')
        return activity.defn(name=name)(run_activity)

    async def publish(input: dict[str, Any]) -> Any:
        messages = [_message(message) for message in input['messages']]
        result = await leases.use(input['channel'],
                                  lambda channel: channel.publish_messages(messages, input.get('options')))
        return {'serials': list(result.serials or [])}

    async def history(input: dict[str, Any]) -> Any:
        return await leases.use(input['channel'], lambda channel: _message_page(
            client, channel.base_path + 'messages', input.get('params')))

    async def status(input: dict[str, Any]) -> Any:
        async def get(channel: Any) -> Any:
            response = await client.http.get('/channels/' + quote(channel.name, safe=':'))
            return _encode(response.to_native())
        return await leases.use(input['channel'], get)

    async def get_message(input: dict[str, Any]) -> Any:
        serial = _serial(input.get('serialOrMessage'), 'get_message')

        async def get(channel: Any) -> Any:
            response = await client.http.get(channel.base_path + 'messages/' + quote(serial, safe=':'))
            return _wire_message(response.to_native())
        return await leases.use(input['channel'], get)

    def message_operation(method: str) -> Callable[[dict[str, Any]], Awaitable[Any]]:
        async def operation(input: dict[str, Any]) -> Any:
            message = _message(input.get('message'), decode=True)
            message_operation = MessageOperation.from_dict(input.get('operation'))
            result = await leases.use(input['channel'], lambda channel: getattr(channel, method)(
                message, message_operation, input.get('options')))
            return {'versionSerial': result.version_serial} if result.version_serial is not None else {}
        return operation

    async def get_message_versions(input: dict[str, Any]) -> Any:
        serial = _serial(input.get('serialOrMessage'), 'get_message_versions')
        return await leases.use(input['channel'], lambda channel: _message_page(
            client, channel.base_path + 'messages/' + quote(serial, safe=':') + '/versions', input.get('params')))

    def presence_query(suffix: str) -> Callable[[dict[str, Any]], Awaitable[Any]]:
        async def query(input: dict[str, Any]) -> Any:
            return await leases.use(input['channel'], lambda channel: _message_page(
                client, channel.base_path + suffix, input.get('params')))
        return query

    def annotation_send(method: str) -> Callable[[dict[str, Any]], Awaitable[Any]]:
        async def send(input: dict[str, Any]) -> None:
            message_or_serial = input.get('messageOrSerial')
            if isinstance(message_or_serial, Mapping):
                message_or_serial = _message(message_or_serial)
            annotation = _annotation(input.get('annotation'))
            await leases.use(input['channel'], lambda channel: getattr(channel.annotations, method)(
                message_or_serial, annotation))
        return send

    async def annotations_get(input: dict[str, Any]) -> Any:
        serial = _serial(input.get('messageOrSerial'), 'annotations.get')
        return await leases.use(input['channel'], lambda channel: _message_page(
            client, channel.base_path + 'messages/' + quote(serial, safe=':') + '/annotations',
            input.get('params')))

    async def time(_input: dict[str, Any]) -> Any:
        return await client.time()

    async def request(input: dict[str, Any]) -> Any:
        params = input.get('params')
        url = input['path'] + _query(params)
        response = await client.http.make_request(
            str(input['method']).upper(), url, version=str(input['version']), headers=input.get('headers'),
            body=input.get('body'), raise_on_error=False)
        try:
            items = response.to_native()
        except AblyException:
            items = None
        items = [] if not items else items if isinstance(items, list) else [items]
        status_code = response.status_code
        headers = {name.lower(): value for name, value in response.headers.items()}
        error_code = headers.get('x-ably-errorcode')
        return _encode({
            'items': items,
            'links': _links(response),
            'statusCode': status_code,
            'success': 200 <= status_code < 300,
            'errorCode': int(error_code) if error_code is not None else None,
            'errorMessage': headers.get('x-ably-errormessage'),
            'headers': headers,
        })

    async def batch_publish(input: dict[str, Any]) -> Any:
        specs = input.get('specs')
        is_list = isinstance(specs, list)
        converted = [_batch_spec(spec) for spec in (specs if is_list else [specs])]
        results = await client.batch_publish(converted if is_list else converted[0])
        return [_batch_result(result) for result in results] if is_list else _batch_result(results)

    async def batch_presence(input: dict[str, Any]) -> Any:
        channels = input.get('channels')
        if isinstance(channels, str) or not isinstance(channels, list):
            raise TypeError('Unexpected channels, expected a list of channel names')
        response = await client.http.get('/presence?' + urlencode({'channels': ','.join(channels)}))
        batch = response.to_native() or {}
        results = [
            {**result, 'presence': [_encode(encode_binary_data(message)) for message in result['presence']]}
            if isinstance(result, Mapping) and isinstance(result.get('presence'), list) else _encode(result)
            for result in batch.get('results') or []
        ]
        # A list of one batch result, as the activity contract has it.
        return [{**_encode(batch), 'results': results}]

    async def push_publish(input: dict[str, Any]) -> None:
        await admin.publish(input.get('recipient'), input.get('payload'))

    async def device_save(input: dict[str, Any]) -> Any:
        return _encode((await admin.device_registrations.save(input.get('argument'))).as_dict())

    async def device_get(input: dict[str, Any]) -> Any:
        device_id = _device_id(input.get('argument'), 'get')
        return _encode((await admin.device_registrations.get(quote(device_id, safe=''))).as_dict())

    async def device_remove(input: dict[str, Any]) -> None:
        device_id = _device_id(input.get('argument'), 'remove')
        await admin.device_registrations.remove(quote(device_id, safe=''))

    async def device_remove_where(input: dict[str, Any]) -> None:
        await admin.device_registrations.remove_where(**_params_argument(input.get('argument')))

    async def subscription_save(input: dict[str, Any]) -> Any:
        return _encode((await admin.channel_subscriptions.save(input.get('argument'))).as_dict())

    async def subscription_remove(input: dict[str, Any]) -> None:
        await admin.channel_subscriptions.remove(input.get('argument'))

    async def subscription_remove_where(input: dict[str, Any]) -> None:
        await admin.channel_subscriptions.remove_where(**_params_argument(input.get('argument')))

    def push_list(path: str) -> Callable[[dict[str, Any]], Awaitable[Any]]:
        async def list_page(input: dict[str, Any]) -> Any:
            # The push admin list activities pass empty params when the input has none (TMPW2b).
            return await _page(client, path, input.get('params') or {}, _encode)
        return list_page

    definitions: list[tuple[str, Callable[[dict[str, Any]], Awaitable[Any]],
                            Callable[[dict[str, Any]], str] | str | None]] = [
        (ActivityNames.PUBLISH, publish, lambda input: _id_retry(input.get('messages'))),
        (ActivityNames.HISTORY, history, None),
        (ActivityNames.STATUS, status, None),
        (ActivityNames.GET_MESSAGE, get_message, None),
        (ActivityNames.UPDATE_MESSAGE, message_operation('update_message'),
         lambda input: _idempotency_key_retry(input.get('options'))),
        (ActivityNames.DELETE_MESSAGE, message_operation('delete_message'),
         lambda input: _idempotency_key_retry(input.get('options'))),
        (ActivityNames.APPEND_MESSAGE, message_operation('append_message'), NOT_IDEMPOTENT),
        (ActivityNames.GET_MESSAGE_VERSIONS, get_message_versions, None),
        (ActivityNames.PRESENCE_GET, presence_query('presence'), None),
        (ActivityNames.PRESENCE_HISTORY, presence_query('presence/history'), None),
        (ActivityNames.ANNOTATIONS_PUBLISH, annotation_send('publish'),
         lambda input: _id_retry([input.get('annotation')])),
        (ActivityNames.ANNOTATIONS_DELETE, annotation_send('delete'),
         lambda input: _id_retry([input.get('annotation')])),
        (ActivityNames.ANNOTATIONS_GET, annotations_get, None),
        (ActivityNames.TIME, time, None),
        (ActivityNames.REQUEST, request, None),
        (ActivityNames.BATCH_PUBLISH, batch_publish, lambda input: _batch_publish_retry(input.get('specs'))),
        (ActivityNames.BATCH_PRESENCE, batch_presence, None),
        (ActivityNames.PUSH_PUBLISH, push_publish, NOT_IDEMPOTENT),
        (ActivityNames.PUSH_DEVICE_REGISTRATIONS_SAVE, device_save, None),
        (ActivityNames.PUSH_DEVICE_REGISTRATIONS_GET, device_get, None),
        (ActivityNames.PUSH_DEVICE_REGISTRATIONS_LIST, push_list('/push/deviceRegistrations'), None),
        (ActivityNames.PUSH_DEVICE_REGISTRATIONS_REMOVE, device_remove, None),
        (ActivityNames.PUSH_DEVICE_REGISTRATIONS_REMOVE_WHERE, device_remove_where, None),
        (ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_SAVE, subscription_save, None),
        (ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_LIST, push_list('/push/channelSubscriptions'), None),
        (ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_LIST_CHANNELS, push_list('/push/channels'), None),
        (ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_REMOVE, subscription_remove, None),
        (ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_REMOVE_WHERE, subscription_remove_where, None),
    ]
    return {str(name): define(str(name), body, retry) for name, body, retry in definitions}


class _ChannelLeases:
    """Gets channels from the client for the activities, and releases each channel once no activity is
    using it, so that the client does not keep every channel the worker has used (TMPW3)."""

    def __init__(self, client: Any):
        self.__client = client
        self.__counts: dict[str, int] = {}

    async def use(self, name: str, operation: Callable[[Any], Awaitable[T]]) -> T:
        channel = self.__client.channels.get(name)
        self.__counts[name] = self.__counts.get(name, 0) + 1
        try:
            return await operation(channel)
        finally:
            count = self.__counts.get(name, 1) - 1
            if count > 0:
                self.__counts[name] = count
            else:
                self.__counts.pop(name, None)
                self.__client.channels.release(name)


async def _run(clock: Clock, body: Callable[[], Awaitable[T]], retry: str | None) -> T:
    """Runs the body of an activity, converting any Ably error it raises into an activity failure (TMPW4).

    Once Temporal has cancelled the activity, it raises the cancellation instead, whatever the body raised
    (TMPW6). While the body runs, it heartbeats (TMPW5). On a retry, it warns when Ably may apply the call
    more than once (TMPW7).
    """
    if not activity.in_activity():
        return await body()
    _warn_of_repeated_retry(clock, retry)
    stop_heartbeating = heartbeat_until_settled(clock)
    try:
        return await body()
    except Exception as err:
        if activity.is_cancelled():
            raise asyncio.CancelledError() from err
        failure = to_activity_failure(err)
        if failure is err:
            raise
        raise failure from err
    finally:
        stop_heartbeating()


def heartbeat_until_settled(clock: Clock) -> Callable[[], None]:
    """Heartbeats every half of the activity's ``heartbeat_timeout`` until the returned function is called
    (TMPW5). An activity without a ``heartbeat_timeout`` must not heartbeat, so for one it does nothing."""
    timeout = activity.info().heartbeat_timeout
    if timeout is None or timeout.total_seconds() <= 0:
        return lambda: None
    interval_ms = timeout.total_seconds() * 1000 / 2
    # The clock may call back from another task, so each heartbeat runs in the activity's context.
    context = contextvars.copy_context()
    stopped = False
    timer: Any = None

    def tick() -> None:
        nonlocal timer
        if stopped:
            return
        context.run(activity.heartbeat)
        timer = clock.timer(interval_ms, tick)

    timer = clock.timer(interval_ms, tick)

    def stop() -> None:
        nonlocal stopped
        stopped = True
        timer.cancel()

    return stop


def _warn_of_repeated_retry(clock: Clock, retry: str | None) -> None:
    info = activity.info()
    if info.attempt <= 1 or retry is None:
        return
    if retry != DEDUPLICATED:
        activity.logger.warning(
            'Ably: retrying a call that Ably does not deduplicate, so it may be applied more than once',
            extra={'reason': retry})
        return
    elapsed_ms = clock.now_ms() - round(info.scheduled_time.timestamp() * 1000)
    if elapsed_ms > DEDUPLICATION_WINDOW_MS:
        activity.logger.warning(
            "Ably: retrying a call more than 2 minutes after it was first scheduled. Ably's deduplication "
            'window may have passed, so the call may be applied more than once. Set '
            'schedule_to_close_timeout in activity_options to keep retries within the window.',
            extra={'elapsedMs': elapsed_ms})


def _has_string(value: Any, key: str) -> bool:
    return isinstance(value, Mapping) and isinstance(value.get(key), str) and value[key] != ''


def _as_list(value: Any) -> list[Any]:
    return list(value) if isinstance(value, (list, tuple)) else [value]


def _id_retry(items: Any) -> str:
    """The retry effect of a call that Ably deduplicates only when every item has an ID (TMPW7b)."""
    return DEDUPLICATED if all(_has_string(item, 'id') for item in _as_list(items)) else NO_IDS


def _batch_publish_retry(specs: Any) -> str:
    messages = [message for spec in _as_list(specs)
                for message in _as_list(spec.get('messages') if isinstance(spec, Mapping) else None)]
    return _id_retry(messages)


def _idempotency_key_retry(options: Any) -> str:
    """The retry effect of an update or delete, which Ably deduplicates by its ``idempotencyKey`` (TMPW7c)."""
    return DEDUPLICATED if _has_string(options, 'idempotencyKey') else NO_IDS


def _encode(value: Any) -> Any:
    """Encodes a result for the activity boundary, replacing any binary value with base64 (TMPB4b)."""
    return to_wire_value(value, lambda data, _path: bytes_to_base64(data))


def _wire_message(item: Any) -> Any:
    """A message, presence message or annotation from Ably, with its ``data`` decoded as the REST client
    decodes it (TMPA4), and binary ``data`` then encoded per TMPB2a (TMPB4a)."""
    if not isinstance(item, Mapping) or item.get('data') is None:
        return _encode(item)
    decoded = EncodeDataMixin.decode(item['data'], item.get('encoding') or '')
    message = {**item, 'data': decoded['data'], 'encoding': decoded['encoding'] or None}
    return _encode(encode_binary_data(message))


def _query(params: Any) -> str:
    if not params:
        return ''
    values = {key: str(value).lower() if isinstance(value, bool) else value for key, value in params.items()
              if value is not None}
    return '?' + urlencode(values) if values else ''


def _links(response: Any) -> dict[str, dict[str, str]]:
    """The query parameters of the ``first``, ``current`` and ``next`` links of a response (TMPG1b)."""
    links: dict[str, dict[str, str]] = {}
    for rel, link in (response.links or {}).items():
        if rel in ('first', 'current', 'next') and isinstance(link, Mapping) and link.get('url'):
            links[rel] = dict(parse_qsl(urlsplit(link['url']).query, keep_blank_values=True))
    return links


async def _page(client: Any, path: str, params: Any, convert_item: Callable[[Any], Any]) -> dict[str, Any]:
    """Runs a paginated query, and returns its first page as a wire page (TMPG1)."""
    response = await client.http.get(path + _query(params))
    items = response.to_native() or []
    if not isinstance(items, list):
        items = [items]
    return {'items': [convert_item(item) for item in items], 'links': _links(response)}


async def _message_page(client: Any, path: str, params: Any) -> dict[str, Any]:
    return await _page(client, path, params, _wire_message)


def _serial(serial_or_message: Any, method: str) -> str:
    """The serial of a serial or a message, which fails as the REST client does when there is none."""
    serial = serial_or_message.get('serial') if isinstance(serial_or_message, Mapping) else serial_or_message
    if not isinstance(serial, str) or not serial:
        raise AblyException(
            f'{method}() was called with a message that lacks a serial. Make sure you have enabled "Message '
            'annotations, updates, and deletes" in channel settings on your dashboard.', 400, 40003)
    return serial


def _device_id(argument: Any, method: str) -> str:
    device_id = argument.get('id') if isinstance(argument, Mapping) else argument
    if not isinstance(device_id, str) or not device_id:
        raise AblyException(
            f'push.admin.device_registrations.{method}() takes a device ID string or device details with an id',
            400, 40000)
    return device_id


def _params_argument(argument: Any) -> dict[str, Any]:
    if not isinstance(argument, Mapping):
        raise AblyException('The filter parameters must be a dict', 400, 40000)
    return dict(argument)


def _message(wire: Any, decode: bool = False) -> Message:
    """A REST client ``Message`` from a message in the activity contract.

    Its ``data`` and ``encoding`` are kept as they are, so that Ably decodes them (TMPB2c). ``decode``
    decodes them first instead, for the message operations, whose REST call sends the ``data`` without its
    ``encoding``.
    """
    if not isinstance(wire, Mapping):
        raise AblyException('A message must be a dict', 400, 40003)
    data = wire.get('data')
    encoding = wire.get('encoding') or ''
    if decode and data is not None and encoding:
        decoded = EncodeDataMixin.decode(data, encoding)
        data, encoding = decoded['data'], decoded['encoding']
    return Message(
        name=wire.get('name'), data=data, client_id=wire.get('clientId'), id=wire.get('id'),
        connection_id=wire.get('connectionId'), connection_key=wire.get('connectionKey'), encoding=encoding,
        timestamp=wire.get('timestamp'), extras=wire.get('extras'), serial=wire.get('serial'),
    )


def _annotation(wire: Any) -> Annotation:
    if not isinstance(wire, Mapping):
        raise AblyException('An annotation must be a dict', 400, 40003)
    return Annotation(
        type=wire.get('type'), name=wire.get('name'), count=wire.get('count'), data=wire.get('data'),
        encoding=wire.get('encoding') or '', id=wire.get('id'), client_id=wire.get('clientId'),
        extras=wire.get('extras'),
    )


def _batch_spec(spec: Any) -> Any:
    if not isinstance(spec, Mapping):
        return spec
    messages = spec.get('messages')
    channels = spec.get('channels')
    return BatchPublishSpec(
        channels=[channels] if isinstance(channels, str) else channels,
        messages=[_message(message) for message in _as_list(messages)] if messages else messages,
    )


def _batch_result(batch: Any) -> dict[str, Any]:
    results = []
    for result in batch.results:
        error = getattr(result, 'error', None)
        if error is not None:
            results.append({'channel': result.channel, 'error': _error_dict(error)})
        else:
            results.append({'channel': result.channel, 'messageId': result.message_id,
                            'serials': list(result.serials)})
    return {'successCount': batch.success_count, 'failureCount': batch.failure_count, 'results': results}


def _error_dict(error: Any) -> dict[str, Any]:
    fields = {'code': getattr(error, 'code', None), 'statusCode': getattr(error, 'status_code', None),
              'message': getattr(error, 'message', None), 'href': getattr(error, 'href', None)}
    return {key: value for key, value in fields.items() if value is not None}
