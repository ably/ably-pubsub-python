"""Channels in workflow code (TMPN, TMPO)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ably.pubsub.server.temporal._common.activities import ActivityNames
from ably.pubsub.server.temporal._common.wire import (
    base64_to_bytes,
    bytes_to_base64,
    decode_binary_data,
    decode_page_data,
    encode_binary_data,
    is_binary,
    map_full_object_bytes,
    map_operation_bytes,
)
from ably.pubsub.server.temporal._workflow.arguments import (
    is_object,
    require_object,
    serial_argument,
)
from ably.pubsub.server.temporal._workflow.failure import invalid_argument
from ably.pubsub.server.temporal._workflow.invoker import ActivityInvoker, compact
from ably.pubsub.server.temporal._workflow.paginated import (
    TemporalAblyPaginatedResult,
    page_summary,
    paginate,
)

_MESSAGE_REMEDIATION = ('Pass the message received from history() or a subscription, which carries a '
                        'serial, with the fields to change.')
_ANNOTATION_REMEDIATION = ('Pass an annotation dict as the second argument, for example '
                           '{"type": "reaction:unique.v1", "name": "👍"}.')
_OPERATION_REMEDIATION = ('Pass an operation dict, such as {"objectId": "counter:abc", "counterInc": '
                          '{"number": 1}}, or a list of operation dicts.')

_MISSING = object()


class TemporalAblyHttpChannel:
    """A channel in workflow code. It mirrors the REST client's channel; each operation runs as one Ably
    activity. Obtain one from ``TemporalAblyHttpClient.channels.get()``."""

    def __init__(self, invoker: ActivityInvoker, name: str):
        self.__invoker = invoker
        self.name = name
        self.presence = TemporalAblyHttpPresence(invoker, name)
        self.annotations = TemporalAblyHttpAnnotations(invoker, name)
        self.object = TemporalAblyHttpObject(invoker, name)

    async def publish(self, *args: Any) -> dict[str, Any]:
        """Publishes messages to the channel (TMPN3).

        Takes ``publish(name, data, options=None)``, where ``name`` is a string or ``None``,
        ``publish(message, options=None)``, where ``message`` is a message dict, or
        ``publish(messages, options=None)``, where ``messages`` is a list of message dicts. ``options``
        are the publish params. Returns the publish result, ``{"serials": [...]}``.
        """
        first = args[0] if args else _MISSING
        if first is None or isinstance(first, str):
            messages = [{'name': first, 'data': args[1] if len(args) > 1 else None}]
            options = args[2] if len(args) > 2 else None
        elif is_object(first):
            messages = [first]
            options = args[1] if len(args) > 1 else None
        elif isinstance(first, (list, tuple)):
            messages = list(first)
            options = args[1] if len(args) > 1 else None
        else:
            raise invalid_argument(
                'publish() expects an event name (a string or None), a message dict, or a list of message '
                'dicts as its first argument',
                'Call publish(name, data) for a single event, or publish(message) or publish(messages) with '
                'message dicts.',
            )
        messages = [encode_binary_data(message) for message in self.__invoker.assign_message_ids(messages)]
        return await self.__invoker.invoke(ActivityNames.PUBLISH, f'publish {self.name}', compact({
            'channel': self.name,
            'messages': messages,
            'options': options,
        }))

    async def history(self, params: Mapping[str, Any] | None = None) -> TemporalAblyPaginatedResult:
        """Retrieves the channel's message history, with ``params`` as the query params (TMPN5)."""
        async def fetch(page_params: Any, relation: Any) -> Any:
            return decode_page_data(await self.__invoker.invoke(
                ActivityNames.HISTORY, page_summary(f'history {self.name}', relation),
                compact({'channel': self.name, 'params': page_params})))

        return await paginate(fetch, params)

    async def status(self) -> dict[str, Any]:
        """Retrieves the channel's details (TMPN5)."""
        return await self.__invoker.invoke(ActivityNames.STATUS, f'status {self.name}', {'channel': self.name})

    async def get_message(self, serial_or_message: Any) -> dict[str, Any]:
        """Retrieves the latest version of a message, by its serial or a message that carries one (TMPN5)."""
        message = await self.__invoker.invoke(ActivityNames.GET_MESSAGE, f'getMessage {self.name}', {
            'channel': self.name,
            'serialOrMessage': serial_argument('get_message', serial_or_message),
        })
        return decode_binary_data(message)

    async def update_message(self, message: Any, operation: Mapping[str, Any] | None = None,
                             options: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Updates a message (TMPN6). An idempotency key is added to ``options`` (TMPI4)."""
        return await self.__message_operation(ActivityNames.UPDATE_MESSAGE, 'update_message', message,
                                              operation, self.__invoker.with_idempotency_key(options))

    async def delete_message(self, message: Any, operation: Mapping[str, Any] | None = None,
                             options: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Deletes a message (TMPN6). An idempotency key is added to ``options`` (TMPI4)."""
        return await self.__message_operation(ActivityNames.DELETE_MESSAGE, 'delete_message', message,
                                              operation, self.__invoker.with_idempotency_key(options))

    async def append_message(self, message: Any, operation: Mapping[str, Any] | None = None,
                             options: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Appends to a message (TMPN6). ``options`` are sent unchanged (TMPI5)."""
        return await self.__message_operation(ActivityNames.APPEND_MESSAGE, 'append_message', message,
                                              operation, options)

    async def patch_message(self, message: Any, operation: Mapping[str, Any] | None = None,
                            options: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Patches a message (TMPN6). ``options`` are sent unchanged (TMPI5)."""
        return await self.__message_operation(ActivityNames.PATCH_MESSAGE, 'patch_message', message,
                                              operation, options)

    async def __message_operation(self, activity_name: str, method: str, message: Any, operation: Any,
                                  options: Any) -> dict[str, Any]:
        require_object(method, 'message', message, _MESSAGE_REMEDIATION)
        operation_name = activity_name.removeprefix('ably.channel.')
        return await self.__invoker.invoke(activity_name, f'{operation_name} {self.name}', compact({
            'channel': self.name,
            'message': encode_binary_data(message),
            'operation': operation,
            'options': options,
        }))

    async def get_message_versions(self, serial_or_message: Any,
                                   params: Mapping[str, Any] | None = None) -> TemporalAblyPaginatedResult:
        """Retrieves the versions of a message (TMPN5)."""
        serial = serial_argument('get_message_versions', serial_or_message)

        async def fetch(page_params: Any, relation: Any) -> Any:
            return decode_page_data(await self.__invoker.invoke(
                ActivityNames.GET_MESSAGE_VERSIONS, page_summary(f'getMessageVersions {self.name}', relation),
                compact({'channel': self.name, 'serialOrMessage': serial, 'params': page_params})))

        return await paginate(fetch, params)


class TemporalAblyHttpChannels:
    """The channels of a ``TemporalAblyHttpClient`` (TMPN1)."""

    def __init__(self, invoker: ActivityInvoker):
        self.__invoker = invoker
        self.__all: dict[str, TemporalAblyHttpChannel] = {}

    def get(self, name: str, options: Any = None, **kwargs: Any) -> TemporalAblyHttpChannel:
        """Returns the channel with this name, creating it if needed. Schedules no activity (TMPN1b).

        Channel options, such as a cipher, are rejected rather than ignored (TMPN1c).
        """
        if options is not None or kwargs:
            raise invalid_argument(
                f'channels.get() in workflow code does not support channel options such as cipher, but was '
                f'called with options for channel "{name}"',
                'Call channels.get() with the channel name only. The Temporal integration does not support '
                'encrypted channels, so use a channel that does not need a cipher.',
            )
        name = str(name)
        channel = self.__all.get(name)
        if channel is None:
            channel = self.__all[name] = TemporalAblyHttpChannel(self.__invoker, name)
        return channel


class TemporalAblyHttpPresence:
    """The presence of a channel in workflow code (TMPN7)."""

    def __init__(self, invoker: ActivityInvoker, channel: str):
        self.__invoker = invoker
        self.__channel = channel

    async def get(self, params: Mapping[str, Any] | None = None) -> TemporalAblyPaginatedResult:
        """Retrieves the members present on the channel."""
        return await self.__query(ActivityNames.PRESENCE_GET, 'presence.get', params)

    async def history(self, params: Mapping[str, Any] | None = None) -> TemporalAblyPaginatedResult:
        """Retrieves the channel's presence history."""
        return await self.__query(ActivityNames.PRESENCE_HISTORY, 'presence.history', params)

    async def __query(self, activity_name: str, operation: str, params: Any) -> TemporalAblyPaginatedResult:
        async def fetch(page_params: Any, relation: Any) -> Any:
            return decode_page_data(await self.__invoker.invoke(
                activity_name, page_summary(f'{operation} {self.__channel}', relation),
                compact({'channel': self.__channel, 'params': page_params})))

        return await paginate(fetch, params)


class TemporalAblyHttpAnnotations:
    """The annotations of a channel in workflow code (TMPN8)."""

    def __init__(self, invoker: ActivityInvoker, channel: str):
        self.__invoker = invoker
        self.__channel = channel

    async def publish(self, message_or_serial: Any, annotation: Any) -> None:
        """Publishes an annotation for a message."""
        await self.__send(ActivityNames.ANNOTATIONS_PUBLISH, 'annotations.publish', message_or_serial, annotation)

    async def delete(self, message_or_serial: Any, annotation: Any) -> None:
        """Deletes an annotation for a message."""
        await self.__send(ActivityNames.ANNOTATIONS_DELETE, 'annotations.delete', message_or_serial, annotation)

    async def __send(self, activity_name: str, method: str, message_or_serial: Any, annotation: Any) -> None:
        require_object(method, 'the annotation', annotation, _ANNOTATION_REMEDIATION)
        serial = serial_argument(method, message_or_serial)
        annotation = encode_binary_data(self.__invoker.assign_message_ids([annotation])[0])
        await self.__invoker.invoke(activity_name, f'{method} {self.__channel}', {
            'channel': self.__channel,
            'messageOrSerial': serial,
            'annotation': annotation,
        })

    async def get(self, message_or_serial: Any,
                  params: Mapping[str, Any] | None = None) -> TemporalAblyPaginatedResult:
        """Retrieves the annotations of a message."""
        serial = serial_argument('annotations.get', message_or_serial)

        async def fetch(page_params: Any, relation: Any) -> Any:
            return decode_page_data(await self.__invoker.invoke(
                ActivityNames.ANNOTATIONS_GET, page_summary(f'annotations.get {self.__channel}', relation),
                {'channel': self.__channel, 'messageOrSerial': serial, 'params': page_params}))

        return await paginate(fetch, params)


def _encode_bytes(value: Any) -> Any:
    return bytes_to_base64(value) if is_binary(value) else value


def _decode_bytes(value: Any) -> Any:
    return base64_to_bytes(value) if isinstance(value, str) else value


def _is_create(operation: Mapping[str, Any]) -> bool:
    return 'mapCreate' in operation or 'counterCreate' in operation


def _not_deduplicated_reason(operation: Any) -> str | None:
    """Why Ably cannot deduplicate a retry of ``operation``, or ``None`` if it can (TMPI7b)."""
    if not is_object(operation):
        return None
    path = operation.get('path')
    if _is_create(operation):
        if isinstance(path, str):
            return 'Ably rejects an operation ID on a create at a path'
        return ('Ably responds to a retried create that it discards as a duplicate with the ID of an object '
                'that it did not create')
    if isinstance(path, str) and '*' in path:
        return 'Ably rejects an operation ID on an operation whose path has a wildcard'
    return None


class TemporalAblyHttpObject:
    """The LiveObjects of a channel in workflow code (TMPO1). It mirrors the REST client's object API,
    without ``generate_object_id``."""

    def __init__(self, invoker: ActivityInvoker, channel: str):
        self.__invoker = invoker
        self.__channel = channel

    async def get(self, params: Mapping[str, Any] | None = None) -> Any:
        """Reads the channel's objects. A full-format result has its ``bytes`` decoded (TMPO2, TMPB6)."""
        result = await self.__invoker.invoke(ActivityNames.OBJECT_GET, f'object.get {self.__channel}',
                                             compact({'channel': self.__channel, 'params': params}))
        if isinstance(params, Mapping) and params.get('compact') is False:
            return map_full_object_bytes(result, _decode_bytes)
        return result

    async def publish(self, op: Any, *, idempotent_publishing: bool | None = None) -> dict[str, Any]:
        """Publishes one operation, or a list of them (TMPO3).

        ``idempotent_publishing``, when set, overrides the client's option for this call (TMPO3a).
        """
        if isinstance(op, (list, tuple)):
            for index, operation in enumerate(op):
                require_object('object.publish', f'operations[{index}]', operation, _OPERATION_REMEDIATION)
            operations = list(op)
        else:
            require_object('object.publish', 'the operation', op, _OPERATION_REMEDIATION)
            operations = [op]
        enabled = self.__invoker.idempotent_publishing if idempotent_publishing is None else idempotent_publishing
        if enabled and not any(operation.get('id') for operation in operations):
            for index, operation in enumerate(operations):
                reason = _not_deduplicated_reason(operation)
                if reason is not None:
                    description = f'operations[{index}]' if isinstance(op, (list, tuple)) else 'the operation'
                    raise _not_deduplicated_failure(description, reason, operation)
        with_ids = [map_operation_bytes(operation, _encode_bytes)
                    for operation in self.__invoker.assign_message_ids(operations, enabled)]
        return await self.__invoker.invoke(ActivityNames.OBJECT_PUBLISH, f'object.publish {self.__channel}', {
            'channel': self.__channel,
            'operations': with_ids if isinstance(op, (list, tuple)) else with_ids[0],
        })


def _not_deduplicated_failure(description: str, reason: str, operation: Mapping[str, Any]) -> Exception:
    return invalid_argument(
        f'object.publish() cannot deduplicate a retry of {description}, because {reason}',
        ' '.join([
            'Pass idempotent_publishing=False to object.publish() to publish without deduplication.',
            'A retried activity then applies every operation in the call again.',
            'Publish the operations that can be deduplicated in a separate call, so that they keep their IDs.',
            'To create an object that a retry does not create again, generate its object ID in an activity '
            'of your own, and publish a mapCreateWithObjectId or counterCreateWithObjectId operation instead.'
            if _is_create(operation) else
            'To deduplicate the operation, target each object by its objectId or by a path without a '
            'wildcard.',
        ]),
    )
