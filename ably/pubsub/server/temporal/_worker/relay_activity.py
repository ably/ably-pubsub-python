"""The relay activity, ``ably.relay.route``, which relays one route of a source workflow's Workflow Stream
to Ably, from a checkpoint until it returns the next checkpoint or the route finishes (TMPRA)."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol, TypedDict

from temporalio import activity
from temporalio.exceptions import ApplicationError

from ably.pubsub.server.temporal._common.relay import (
    COMPLETION,
    DEFAULT_CHECKPOINT_BUDGET,
    DEFAULT_IDLE_CHECKPOINT_MS,
    RELAY_ACTIVITY_NAME,
    RELAY_TOPIC,
    RELAY_UNSUPPORTED_EVENT_TYPE,
    WAKE,
)
from ably.pubsub.server.temporal._worker.activities import heartbeat_until_settled
from ably.pubsub.server.temporal._worker.errors import to_activity_failure
from ably.pubsub.server.temporal._worker.relay_adapter import (
    RelayAdapter,
    RelayAdapterFactory,
    RelayChannelPool,
    RelayEvent,
)
from ably.pubsub.util.clock import Clock

UNKNOWN_ADAPTER_TYPE = 'AblyRelayUnknownAdapter'
INVALID_ADAPTER_TYPE = 'AblyRelayInvalidAdapter'

DEADLINE_MARGIN_MS = 10_000
"""How long before the attempt's deadline the activity stops reading and flushes its adapter. A short
timeout gets a fifth of its length instead (TMPRA6c)."""


@dataclass(frozen=True)
class RelaySourceItem:
    """An event of one run of the source's Workflow Stream, with its data decoded."""

    topic: str
    offset: int
    data: Any


class RelaySubscription(Protocol):
    """A route's subscription to one run of the source workflow's Workflow Stream."""

    events: AsyncIterator[RelaySourceItem]
    """The run's events. They end once the run has closed."""

    async def wake(self) -> None:
        """Publishes a wake event to the run's ``__ably`` topic, which ends every read that the run is
        holding for a relay (TMPRA9)."""


class RelayNextRun(TypedDict):
    """The run that a closed run of the source led to."""

    runId: str  # noqa: N815 - the shape the relay's tests script, as in the other SDKs
    freshStream: bool  # noqa: N815


class RelaySource(Protocol):
    """The source workflow, addressed one run at a time by its run ID, never as the latest run with its
    workflow ID (TMPRA7d)."""

    async def subscribe(self, run_id: str, topics: list[str], from_offset: int) -> RelaySubscription: ...

    async def next_run(self, run_id: str) -> RelayNextRun | None:
        """The run that a closed run led to, or ``None`` if it led to none."""


OpenRelaySource = Callable[[str], RelaySource]
"""Opens the source for an activity attempt, given the source's workflow ID."""


def create_relay_activities(pool: RelayChannelPool, adapters: Mapping[str, RelayAdapterFactory], *,
                            open_source: OpenRelaySource | None = None,
                            clock: Clock | None = None) -> dict[str, Callable[..., Awaitable[Any]]]:
    """Creates the relay activity, keyed by its name. ``AblyRelayPlugin`` registers it.

    :param pool: The pool that the activity borrows each route's channel from.
    :param adapters: The adapter factories, keyed by the names that routes refer to them by.
    :param open_source: Opens the source workflow's stream. Defaults to reading it through the worker's
        Temporal client. Tests replace it.
    :param clock: The clock for checkpoint timing and heartbeats. Tests replace it.
    """
    adapters = dict(adapters)
    clock = clock or Clock()
    open_source = open_source or _open_workflow_stream

    @activity.defn(name=RELAY_ACTIVITY_NAME)
    async def relay_route(input: dict[str, Any]) -> dict[str, Any]:
        return await _relay_route(input, pool, adapters, open_source, clock)

    return {RELAY_ACTIVITY_NAME: relay_route}


async def _relay_route(input: dict[str, Any], pool: RelayChannelPool, adapters: dict[str, RelayAdapterFactory],
                       open_source: OpenRelaySource, clock: Clock) -> dict[str, Any]:
    route = input['route']
    factory = adapters.get(route['adapter'])
    if factory is None:
        raise ApplicationError(
            f'No relay adapter is registered under the name "{route["adapter"]}", which the route to channel '
            f'"{route["channel"]}" uses. Register it in the adapters option of AblyRelayPlugin on every worker '
            'that polls this task queue, or name one of the registered adapters in the route: '
            f'{", ".join(adapters)}.',
            type=UNKNOWN_ADAPTER_TYPE, non_retryable=True)

    checkpoint = input['checkpoint']
    deadline = _attempt_deadline(clock)
    run = _RouteRun(checkpoint)
    stop_heartbeating = heartbeat_until_settled(clock)
    channel = pool.get(route['channel'])
    source = open_source(input['sourceWorkflowId'])
    topics = [*route['topics'], RELAY_TOPIC]
    adapter: RelayAdapter | None = None
    try:
        run.subscription = await source.subscribe(run.run_id, topics, run.offset)
        adapter = _create_adapter(factory, channel, route['adapter'], checkpoint)
        result = await _relay_until_return(clock, source, topics, adapter, run, input, deadline)
        activity.logger.debug(f'Ably: relay route {result["status"]}', extra={
            'route': input.get('routeIndex'), 'fromOffset': checkpoint['offset'], 'offset': result['offset'],
            'runId': result['runId']})
        return result
    except BaseException as err:
        # The adapter stops before its channel is released, so that nothing from it overwrites the retry.
        _abort_adapter(adapter)
        if isinstance(err, asyncio.CancelledError):
            raise
        if activity.is_cancelled():
            raise asyncio.CancelledError() from err
        if not isinstance(err, Exception):
            raise
        failure = to_activity_failure(err)
        if failure is err:
            raise
        raise failure from err
    finally:
        stop_heartbeating()
        channel.release()
        if run.subscription is not None:
            _end_subscription(run.subscription, run.read)


def _create_adapter(factory: RelayAdapterFactory, channel: Any, name: str,
                    checkpoint: Mapping[str, Any]) -> RelayAdapter:
    """Creates the route's adapter, failing non-retryably if the factory returns something else (TMPRA3c)."""
    adapter = factory(channel, checkpoint.get('handoff'))
    abort = getattr(adapter, 'abort', None)
    if (not all(callable(getattr(adapter, method, None)) for method in ('write', 'flush', 'close'))
            or (abort is not None and not callable(abort))):
        raise ApplicationError(
            f'The relay adapter factory registered as "{name}" returned no adapter with write, flush and close '
            'methods, and an abort method if any. Register the factory itself in the adapters option of '
            'AblyRelayPlugin, for example publish_per_event() rather than publish_per_event.',
            type=INVALID_ADAPTER_TYPE, non_retryable=True)
    return adapter


def _abort_adapter(adapter: RelayAdapter | None) -> None:
    """Stops the adapter of an attempt that has failed or been cancelled, if it has an ``abort()``. An error
    from ``abort()`` is logged rather than raised, so that the activity fails with its own error (TMPRA8a)."""
    abort = getattr(adapter, 'abort', None)
    if abort is None:
        return
    try:
        result = abort()
        if inspect.isawaitable(result):
            future = asyncio.ensure_future(result)
            future.add_done_callback(
                lambda done: _warn_abort(done.exception()) if not done.cancelled() and done.exception() else None)
    except Exception as err:
        _warn_abort(err)


def _warn_abort(err: BaseException) -> None:
    activity.logger.warning('Ably: the relay adapter raised from abort(), which it must not',
                            extra={'errorType': _error_type(err)})


def _error_type(err: Any) -> str:
    """The kind of an error, for a log line, which never carries an error's message (TMPRA11)."""
    error_type = getattr(err, 'type', None)
    if isinstance(error_type, str) and error_type:
        return error_type
    return type(err).__name__


class _RouteRun:
    """The progress of one activity attempt along its route."""

    def __init__(self, checkpoint: Mapping[str, Any]):
        self.offset: int = checkpoint['offset']
        self.run_id: str = checkpoint['runId']
        self.subscription: RelaySubscription | None = None
        self.relayed = 0
        self.skipped = 0
        self.last_event_at = 0.0
        # The read of the source in progress, if any.
        self.read: asyncio.Future[Any] | None = None

    def checkpoint(self, status: str, result: Mapping[str, Any]) -> dict[str, Any]:
        return {'status': status, 'offset': self.offset, 'runId': self.run_id, 'handoff': result.get('handoff'),
                'skipped': self.skipped}


_TIMED_OUT = object()
_ENDED = object()


async def _relay_until_return(clock: Clock, source: RelaySource, topics: list[str], adapter: RelayAdapter,
                              run: _RouteRun, input: Mapping[str, Any], deadline: float) -> dict[str, Any]:
    """Reads the route's events into ``adapter`` until the activity returns (TMPRA4-TMPRA7)."""
    options = input.get('options') or {}
    budget = options.get('checkpointBudget') or DEFAULT_CHECKPOINT_BUDGET
    idle_ms = options.get('idleCheckpointMs') or DEFAULT_IDLE_CHECKPOINT_MS

    while True:
        # Before the first event, a checkpoint would record nothing new, so the activity waits for the
        # route's next event however long that takes, until its deadline (TMPRA6b).
        checkpoint_at = min(deadline, run.last_event_at + idle_ms if run.relayed > 0 else float('inf'))
        now = clock.monotonic_ms()
        if now >= checkpoint_at:
            return run.checkpoint('checkpoint', await adapter.flush())

        if run.read is None:
            assert run.subscription is not None
            run.read = asyncio.ensure_future(_next_item(run.subscription.events))
        item = await _settled_within(clock, run.read, checkpoint_at - now)
        if item is _TIMED_OUT:
            continue
        run.read = None
        if item is _ENDED:
            next_run = await source.next_run(run.run_id)
            if next_run is None:
                return run.checkpoint('source-closed', await adapter.close())
            if next_run['freshStream']:
                # A retry starts again in an empty stream, so the adapter closes, and the next activity reads
                # the retry from its start with a new adapter (TMPRA7b).
                await adapter.close()
                return {'status': 'checkpoint', 'offset': 0, 'handoff': None, 'runId': next_run['runId'],
                        'skipped': run.skipped}
            assert run.subscription is not None
            _end_subscription(run.subscription, None)
            run.run_id = next_run['runId']
            run.subscription = await source.subscribe(run.run_id, topics, run.offset)
            continue

        run.offset = item.offset + 1
        if item.topic == RELAY_TOPIC:
            completed_run_id = _completed_run_of(item.data)
            if completed_run_id is not None:
                result = run.checkpoint('completed', await adapter.close())
                return {**result, 'completedRunId': completed_run_id}
            continue
        if not _write_or_skip(adapter, item, input):
            run.skipped += 1
            continue
        run.relayed += 1
        run.last_event_at = clock.monotonic_ms()
        if run.relayed >= budget:
            return run.checkpoint('checkpoint', await adapter.flush())


async def _next_item(events: AsyncIterator[RelaySourceItem]) -> Any:
    try:
        return await events.__anext__()
    except StopAsyncIteration:
        return _ENDED


async def _settled_within(clock: Clock, read: asyncio.Future[Any], wait_ms: float) -> Any:
    """Waits for ``read``, for at most ``wait_ms``, and returns ``_TIMED_OUT`` if it has not settled.
    ``read`` itself is left running, so that the caller can wait on it again."""
    if wait_ms == float('inf'):
        return await asyncio.shield(read)
    timed_out = asyncio.Event()
    timer = clock.timer(wait_ms, timed_out.set)
    waiting = asyncio.ensure_future(timed_out.wait())
    try:
        await asyncio.wait({read, waiting}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        timer.cancel()
        waiting.cancel()
    if read.done():
        return read.result()
    return _TIMED_OUT


def _write_or_skip(adapter: RelayAdapter, item: RelaySourceItem, input: Mapping[str, Any]) -> bool:
    """Writes a route event to the adapter. Returns ``False`` if the adapter rejected it as unsupported
    (TMPRA5a). Any other error from ``write()`` is raised."""
    route = input['route']
    try:
        result: Any = adapter.write(RelayEvent(topic=item.topic, offset=item.offset, data=item.data))
    except Exception as err:
        if getattr(err, 'type', None) != RELAY_UNSUPPORTED_EVENT_TYPE:
            raise
        activity.logger.warning("Ably: the relay skipped an event that the route's adapter can't write", extra={
            'route': input.get('routeIndex'), 'adapter': route['adapter'], 'topic': item.topic,
            'offset': item.offset})
        return False
    if inspect.isawaitable(result):
        # The activity fails anyway, so the write's own outcome no longer matters.
        if inspect.iscoroutine(result):
            result.close()
        raise ApplicationError(
            f'The relay adapter registered as "{route["adapter"]}" returned an awaitable from write(), which '
            'must return nothing. Make write() synchronous: accept the event, publish it in the background, '
            "and report a failed publish from the adapter's next write(), flush() or close().",
            type=INVALID_ADAPTER_TYPE, non_retryable=True)
    return True


def _completed_run_of(data: Any) -> str | None:
    if not isinstance(data, Mapping) or data.get('type') != COMPLETION:
        return None
    run_id = data.get('runId')
    return run_id if isinstance(run_id, str) else None


def _attempt_deadline(clock: Clock) -> float:
    """When the activity stops reading to checkpoint, on the clock's monotonic time (TMPRA6c)."""
    info = activity.info()
    now = clock.monotonic_ms()
    deadlines = [float('inf')]
    if info.start_to_close_timeout and info.start_to_close_timeout.total_seconds() > 0:
        timeout_ms = info.start_to_close_timeout.total_seconds() * 1000
        deadlines.append(now + timeout_ms - _margin(timeout_ms))
    if info.schedule_to_close_timeout and info.schedule_to_close_timeout.total_seconds() > 0:
        timeout_ms = info.schedule_to_close_timeout.total_seconds() * 1000
        elapsed_ms = clock.now_ms() - info.scheduled_time.timestamp() * 1000
        deadlines.append(now - elapsed_ms + timeout_ms - _margin(timeout_ms))
    return min(deadlines)


def _margin(timeout_ms: float) -> float:
    return min(DEADLINE_MARGIN_MS, timeout_ms / 5)


def _end_subscription(subscription: RelaySubscription, read: asyncio.Future[Any] | None) -> None:
    """Ends a subscription. A read still in progress is a poll that the source holds until its next event,
    so the activity wakes it, without waiting (TMPRA9)."""
    if read is not None and not read.done():
        read.cancel()

        async def wake() -> None:
            try:
                await subscription.wake()
            except Exception as err:
                activity.logger.debug('Ably: the relay could not wake the source workflow',
                                      extra={'error': str(err)})

        asyncio.ensure_future(wake())
    else:
        close = getattr(subscription.events, 'aclose', None)
        if close is not None:
            future = asyncio.ensure_future(close())
            future.add_done_callback(lambda done: done.cancelled() or done.exception())


HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT = 2
"""``temporal.api.enums.v1.HistoryEventFilterType.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT``."""


def _open_workflow_stream(source_workflow_id: str) -> RelaySource:
    return _WorkflowStreamSource(activity.client(), source_workflow_id)


class _WorkflowStreamSource:
    """Reads the source workflow through the worker's Temporal client, one run at a time.

    Each subscription is a ``WorkflowStreamClient`` built from a handle on one run, without a client, so
    that it does not follow Continue-As-New to the latest run with the workflow ID, which could be a later
    workflow that reuses the ID. The relay follows the run's close event instead (TMPRA7d).
    """

    def __init__(self, client: Any, workflow_id: str):
        self.__client = client
        self.__workflow_id = workflow_id

    async def subscribe(self, run_id: str, topics: list[str], from_offset: int) -> RelaySubscription:
        from temporalio.common import RawValue
        from temporalio.contrib.workflow_streams import WorkflowStreamClient

        handle = self.__client.get_workflow_handle(self.__workflow_id, run_id=run_id)
        stream = WorkflowStreamClient(handle)
        converter = self.__client.data_converter.payload_converter

        async def events() -> AsyncIterator[RelaySourceItem]:
            try:
                async for item in stream.subscribe(topics, from_offset, result_type=RawValue):
                    yield RelaySourceItem(item.topic, item.offset, converter.from_payload(item.data.payload))
            except Exception:
                # A subscription pinned to a run that has continued as new fails its poll, rather than
                # ending, so a closed run ends the events either way.
                if await self.__is_closed(handle):
                    return
                raise

        async def wake() -> None:
            stream.topic(RELAY_TOPIC).publish({'type': WAKE})
            await stream.flush()

        return _Subscription(events(), wake)

    async def __is_closed(self, handle: Any) -> bool:
        from temporalio.client import WorkflowExecutionStatus
        try:
            description = await handle.describe()
        except Exception:
            return False
        return description.status != WorkflowExecutionStatus.RUNNING

    async def next_run(self, run_id: str) -> RelayNextRun | None:
        from temporalio.api.common.v1 import WorkflowExecution
        from temporalio.api.workflowservice.v1 import GetWorkflowExecutionHistoryRequest
        from temporalio.client import WorkflowExecutionStatus
        from temporalio.service import RPCError, RPCStatusCode

        try:
            response = await self.__client.workflow_service.get_workflow_execution_history(
                GetWorkflowExecutionHistoryRequest(
                    namespace=self.__client.namespace,
                    execution=WorkflowExecution(workflow_id=self.__workflow_id, run_id=run_id),
                    history_event_filter_type=HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT,
                ))
            events = response.history.events
            if not events:
                raise RuntimeError(
                    f'Ably: the relay found no close event for run {run_id} of workflow {self.__workflow_id}')
            close_event = events[0]
            next_run_id = (
                close_event.workflow_execution_continued_as_new_event_attributes.new_execution_run_id
                or close_event.workflow_execution_failed_event_attributes.new_execution_run_id
                or close_event.workflow_execution_timed_out_event_attributes.new_execution_run_id)
            if not next_run_id:
                return None
            # The close event alone can't say why there is a next run. The run's status can.
            description = await self.__client.get_workflow_handle(self.__workflow_id, run_id=run_id).describe()
            if description.status == WorkflowExecutionStatus.CONTINUED_AS_NEW:
                return {'runId': next_run_id, 'freshStream': False}
            if description.status in (WorkflowExecutionStatus.FAILED, WorkflowExecutionStatus.TIMED_OUT):
                return {'runId': next_run_id, 'freshStream': True}
            return None
        except RPCError as err:
            # The run's history is gone once the namespace's retention period has passed.
            if err.status == RPCStatusCode.NOT_FOUND:
                return None
            raise


@dataclass
class _Subscription:
    events: AsyncIterator[RelaySourceItem]
    _wake: Callable[[], Awaitable[None]]

    async def wake(self) -> None:
        await self._wake()
