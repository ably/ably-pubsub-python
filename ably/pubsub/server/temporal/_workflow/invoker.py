"""Schedules the Ably activities from workflow code (TMPC3), and draws idempotency keys (TMPI1)."""

from __future__ import annotations

import re
import uuid
import weakref
from collections.abc import Mapping
from datetime import timedelta
from random import Random
from typing import Any

from temporalio import workflow

from ably.pubsub.server.temporal._common.wire import to_wire_value
from ably.pubsub.server.temporal._workflow.failure import invalid_argument

DEFAULT_START_TO_CLOSE_TIMEOUT = timedelta(seconds=30)
"""The default applied beneath the caller's activity options (TMPC3a)."""

MESSAGE_ID_STREAM = 'ably.temporal.messageIds'
"""The name of the random stream that message IDs and idempotency keys are drawn from (TMPI1c)."""

_NO_ARGUMENT = object()

# The random stream of each running workflow, keyed by its workflow instance. Every client in a workflow
# draws from the one stream, so that two clients never derive the same key.
_streams: weakref.WeakKeyDictionary[Any, Random] = weakref.WeakKeyDictionary()


def _message_id_stream() -> Random:
    """Returns the running workflow's random stream for message IDs.

    ``workflow.new_random`` seeds the stream from the workflow's seed and the stream's name, so it gives
    the same values on every replay, and values apart from those of ``workflow.random()``, which workflow
    code draws from (TMPI1c).
    """
    instance = workflow.instance()
    stream = _streams.get(instance)
    if stream is None:
        stream = workflow.new_random(MESSAGE_ID_STREAM)
        _streams[instance] = stream
    return stream


def new_key() -> str:
    """Draws a version 4 UUID from the running workflow's message ID stream (TMPI1a)."""
    return str(uuid.UUID(int=_message_id_stream().getrandbits(128), version=4))


def method_name(activity_name: str) -> str:
    """The name of the method that runs ``activity_name``, for an error message, such as
    ``push.admin.device_registrations.save``."""
    name = re.sub(r'^ably\.(channel\.)?', '', activity_name)
    return '.'.join(re.sub(r'(?<!^)([A-Z])', r'_\1', part).lower() for part in name.split('.'))


def _activity_argument(activity_name: str, argument: Any) -> Any:
    """Returns ``argument`` as it is sent to the activity, after checking that it holds no binary values
    other than those already encoded as base64 (TMPB1b)."""
    def reject(_bytes: bytes, path: str) -> Any:
        raise invalid_argument(
            f'{method_name(activity_name)}() was called with binary data at {path or "its argument"}, '
            'where workflow code cannot pass binary data to an Ably activity',
            'Pass binary data only as the data of a message or annotation, or as the bytes of a '
            'LiveObjects value. Encode any other binary value, such as one nested inside a dict, as a '
            'base64 string.',
        )

    return to_wire_value(argument, reject)


class ActivityInvoker:
    """Runs Ably activities on behalf of a ``TemporalAblyHttpClient`` and the objects it creates.

    Nothing here runs until an operation is called, because the workflow APIs it uses are only
    available inside a running workflow, and a client may be constructed when a module loads (TMPC1b).
    """

    def __init__(self, activity_options: Mapping[str, Any] | None,
                 local_activity_options: Mapping[str, Any] | None, idempotent_publishing: bool):
        self.__activity_options = dict(activity_options or {})
        self.__local_activity_options = None if local_activity_options is None else dict(local_activity_options)
        self.__idempotent_publishing = idempotent_publishing

    @property
    def idempotent_publishing(self) -> bool:
        return self.__idempotent_publishing

    async def invoke(self, activity_name: str, summary: str, argument: Any = _NO_ARGUMENT) -> Any:
        """Runs the activity ``activity_name`` with ``argument`` as its input, and returns its result.

        Binary data in ``argument`` must already be encoded, and binary data in the result is returned
        encoded.
        """
        args = [] if argument is _NO_ARGUMENT else [_activity_argument(activity_name, argument)]
        if self.__local_activity_options is not None:
            options = {'start_to_close_timeout': DEFAULT_START_TO_CLOSE_TIMEOUT,
                       **self.__local_activity_options, 'summary': summary}
            return await workflow.execute_local_activity(str(activity_name), args=args, **options)
        options = {'start_to_close_timeout': DEFAULT_START_TO_CLOSE_TIMEOUT,
                   **self.__activity_options, 'summary': summary}
        return await workflow.execute_activity(str(activity_name), args=args, **options)

    def assign_message_ids(self, messages: list[Any], idempotent_publishing: bool | None = None) -> list[Any]:
        """Returns ``messages`` with an ID ``<base>:<index>`` assigned to each when idempotent publishing
        is enabled and no message has an ID (TMPI2). Messages that need IDs are copied."""
        enabled = self.__idempotent_publishing if idempotent_publishing is None else idempotent_publishing
        if not enabled or not messages or any(_has_id(message) for message in messages):
            return messages
        if not all(isinstance(message, Mapping) for message in messages):
            # Sent as they are, for the worker's REST client to reject.
            return messages
        base = new_key()
        return [{**message, 'id': f'{base}:{index}'} for index, message in enumerate(messages)]

    def with_idempotency_key(self, options: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
        """Returns ``options`` with an ``idempotencyKey`` when idempotent publishing is enabled and it
        has none (TMPI4)."""
        if not self.__idempotent_publishing or (options is not None and 'idempotencyKey' in options):
            return options
        return {**(options or {}), 'idempotencyKey': new_key()}


def compact(fields: Mapping[str, Any]) -> dict[str, Any]:
    """The fields of an activity input whose value is not ``None``. An absent field is omitted from the
    input, as JSON omits an undefined field in the other SDKs."""
    return {key: value for key, value in fields.items() if value is not None}


def _has_id(message: Any) -> bool:
    return isinstance(message, Mapping) and bool(message.get('id'))
