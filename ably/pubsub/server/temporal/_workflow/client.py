"""The Ably HTTP client for workflow code (TMPC)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ably.pubsub.server.temporal._common.activities import ActivityNames
from ably.pubsub.server.temporal._common.wire import decode_binary_data, encode_binary_data
from ably.pubsub.server.temporal._workflow.arguments import require_string, require_string_list
from ably.pubsub.server.temporal._workflow.channel import TemporalAblyHttpChannels
from ably.pubsub.server.temporal._workflow.invoker import ActivityInvoker, compact
from ably.pubsub.server.temporal._workflow.paginated import TemporalAblyHttpPaginatedResponse, page_summary
from ably.pubsub.server.temporal._workflow.push import TemporalAblyHttpPush


class TemporalAblyHttpClient:
    """An Ably HTTP client for workflow code.

    It mirrors the REST client, but each operation runs as a Temporal activity on a worker that has the
    ``AblyHttpPlugin`` from ``ably.pubsub.server.temporal``, which makes the request with its own Ably
    REST client. Constructing it schedules no activity, so it can be constructed when a module loads.

    If an operation fails, it raises the activity's ``ActivityError``. Use ``get_ably_error_details()`` to
    get the Ably error from it. Errors detected in workflow code, such as invalid arguments, are raised as
    an ``ApplicationError`` of type ``AblyError``, which ``get_ably_error_details()`` also accepts.

    Messages, params and results are dicts with the field names of the Ably wire protocol, such as
    ``clientId``. Binary data can be passed as ``bytes`` in the ``data`` of a message or annotation, and in
    the ``bytes`` of a LiveObjects value, and is returned as ``bytes``.

    :param activity_options: Options for the activities, as ``workflow.execute_activity()`` takes them,
        such as ``{"retry_policy": RetryPolicy(maximum_attempts=3)}``. They are applied on top of a
        ``start_to_close_timeout`` of 30 seconds. They cannot set the ``summary``.
    :param local_activity_options: When set, operations run as local activities with these options, as
        ``workflow.execute_local_activity()`` takes them. Cannot be set together with ``activity_options``.
    :param idempotent_publishing: Whether the workflow derives idempotency keys for calls that have none,
        so that Ably deduplicates a retried activity. Defaults to ``True``.
    :raises ValueError: If both ``activity_options`` and ``local_activity_options`` are set.
    """

    def __init__(self, *, activity_options: Mapping[str, Any] | None = None,
                 local_activity_options: Mapping[str, Any] | None = None,
                 idempotent_publishing: bool = True):
        if activity_options and local_activity_options:
            raise ValueError(
                'TemporalAblyHttpClient cannot take both activity_options and local_activity_options. Set '
                'local_activity_options to run Ably operations as local activities, or activity_options to '
                'run them as regular activities.')
        for name, options in (('activity_options', activity_options),
                              ('local_activity_options', local_activity_options)):
            if options is not None and 'summary' in options:
                raise ValueError(f'{name} cannot set the summary. Each activity gets a summary that names '
                                 'its operation and channel.')
        self.__invoker = ActivityInvoker(activity_options, local_activity_options, idempotent_publishing)
        self.channels = TemporalAblyHttpChannels(self.__invoker)
        self.push = TemporalAblyHttpPush(self.__invoker)

    async def time(self) -> int:
        """Retrieves the time from Ably, in milliseconds since the Unix epoch.

        Use ``workflow.now()`` for the current time in workflow logic.
        """
        return await self.__invoker.invoke(ActivityNames.TIME, 'time')

    async def request(self, method: str, path: str, version: int, params: Mapping[str, Any] | None = None,
                      body: Any = None, headers: Mapping[str, str] | None = None
                      ) -> TemporalAblyHttpPaginatedResponse:
        """Makes a request to an Ably REST API endpoint (TMPC4).

        An error response from Ably is returned with ``success`` set to ``False``, rather than raised.
        Binary data in the response is returned as a base64 string.
        """
        require_string('request', 'method', method)
        require_string('request', 'path', path)
        summary = f'request {method.upper()} {path}'

        async def fetch_page(page_params: Any, relation: Any) -> TemporalAblyHttpPaginatedResponse:
            page = await self.__invoker.invoke(ActivityNames.REQUEST, page_summary(summary, relation), compact({
                'method': 'get', 'path': path, 'version': version, 'params': page_params, 'headers': headers,
            }))
            return TemporalAblyHttpPaginatedResponse(page, fetch_page)

        page = await self.__invoker.invoke(ActivityNames.REQUEST, summary, compact({
            'method': method, 'path': path, 'version': version, 'params': params, 'body': body,
            'headers': headers,
        }))
        return TemporalAblyHttpPaginatedResponse(page, fetch_page)

    async def batch_publish(self, spec_or_specs: Any) -> Any:
        """Publishes messages to one or more channels (TMPC5).

        Takes one batch publish spec, ``{"channels": [...], "messages": [...]}``, and returns its result, or
        a list of specs, and returns a list of results. When idempotent publishing is enabled, the messages
        of each spec in which no message has an ``id`` get IDs, with a base for each spec.
        """
        def with_ids(spec: Any) -> Any:
            messages = spec.get('messages') if isinstance(spec, Mapping) else None
            if isinstance(messages, (list, tuple)):
                return {**spec, 'messages': [encode_binary_data(message)
                                             for message in self.__invoker.assign_message_ids(list(messages))]}
            if isinstance(messages, Mapping):
                return {**spec, 'messages': encode_binary_data(self.__invoker.assign_message_ids([messages])[0])}
            return spec

        is_list = isinstance(spec_or_specs, (list, tuple))
        specs = [with_ids(spec) for spec in spec_or_specs] if is_list else with_ids(spec_or_specs)
        channels: set[str] = set()
        for spec in specs if is_list else [specs]:
            names = spec.get('channels') if isinstance(spec, Mapping) else None
            if isinstance(names, str):
                channels.add(names)
            elif isinstance(names, (list, tuple)):
                channels.update(names)
        return await self.__invoker.invoke(ActivityNames.BATCH_PUBLISH,
                                           f'batchPublish ({_channel_count(len(channels))})', {'specs': specs})

    async def batch_presence(self, channels: list[str]) -> list[dict[str, Any]]:
        """Retrieves the presence members of one or more channels (TMPC6).

        Returns a list of batch results. Presence ``data`` is returned as Ably sent it, except that binary
        data is returned as ``bytes``.
        """
        require_string_list('batch_presence', 'channels', channels)
        batches = await self.__invoker.invoke(ActivityNames.BATCH_PRESENCE,
                                              f'batchPresence ({_channel_count(len(channels))})',
                                              {'channels': list(channels)})
        return [_decode_batch_presence(batch) for batch in batches] if isinstance(batches, list) else batches


def _decode_batch_presence(batch: Any) -> Any:
    results = batch.get('results') if isinstance(batch, Mapping) else None
    if not isinstance(results, list):
        return batch
    return {**batch, 'results': [
        {**result, 'presence': [decode_binary_data(message) for message in result['presence']]}
        if isinstance(result, Mapping) and isinstance(result.get('presence'), list) else result
        for result in results
    ]}


def _channel_count(count: int) -> str:
    return '1 channel' if count == 1 else f'{count} channels'
