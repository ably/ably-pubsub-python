"""The realtime channel pool, specified by the RCP points of channel-pool-features.md in ably/specification.

A pool holds a fixed set of realtime clients and hands out publish-only handles on channel names,
spreading the names across the clients. :func:`ably.pubsub.server.create_realtime_channel_pool` builds
one; the classes here are exported for annotations and reject no construction of their own, but their
constructors take internal arguments.
"""

from __future__ import annotations

import asyncio
import logging
import math
import random
from enum import Enum
from typing import TYPE_CHECKING, Any, Callable

from ably.pubsub.types.connectionstate import ConnectionEvent, ConnectionState, ConnectionStateChange
from ably.pubsub.util.clock import Clock
from ably.pubsub.util.exceptions import AblyException

if TYPE_CHECKING:
    from ably.pubsub.prototypes import PubSubRealtimeClient
    from ably.pubsub.types.message import Message
    from ably.pubsub.types.operations import PublishResult, UpdateDeleteResult

log = logging.getLogger(__name__)

DEFAULT_SIZE = 4  # RCP13a
DEFAULT_FAILED_RETRY_TIMEOUT_SECONDS = 30  # RCP13b

# RCP5d: the states that end a client's first connection attempt
_OPENING_OUTCOMES = frozenset({
    ConnectionState.CONNECTED,
    ConnectionState.DISCONNECTED,
    ConnectionState.SUSPENDED,
    ConnectionState.FAILED,
    ConnectionState.CLOSING,
    ConnectionState.CLOSED,
})

# RCP12d: the states a connection attempt can end in, as distinct from CONNECTING
_ATTEMPT_OUTCOMES = frozenset({
    ConnectionState.CONNECTED,
    ConnectionState.DISCONNECTED,
    ConnectionState.SUSPENDED,
    ConnectionState.FAILED,
})

_UNAVAILABLE = frozenset({ConnectionState.SUSPENDED, ConnectionState.FAILED})


class _PoolState(Enum):  # RCP2e
    INITIALIZED = 'initialized'
    OPENING = 'opening'
    OPEN = 'open'
    CLOSING = 'closing'
    CLOSED = 'closed'


def _describe(error: BaseException | None) -> str:
    """An error as its code and message only (RCP12c): its cause may carry the auth callback's content."""
    if error is None:
        return 'no reason given'
    if isinstance(error, AblyException):
        return f'code {error.code}, message {error.message!r}'
    return type(error).__name__


def _validate_options(size: Any, failed_retry_timeout_seconds: Any) -> None:
    """Raises the RCP13a1 and RCP13b1 errors for an invalid pool option."""
    # bool is an int subclass, and True is not a pool size anyone means
    if isinstance(size, bool) or not isinstance(size, int) or size < 1:
        raise AblyException(
            f'Invalid RealtimeChannelPool size {size!r}; it must be a whole number of 1 or more',
            400, 40003)
    timeout = failed_retry_timeout_seconds
    if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout) or timeout < 0):
        raise AblyException(
            f'Invalid RealtimeChannelPool failed_retry_timeout_seconds {timeout!r}; '
            'it must be a finite number of 0 or more',
            400, 40003)


class _NameRecord:
    """The pool's record of a channel name in use (RCP11), holding its binding (RCP2b)."""

    __slots__ = ('name', 'holds', 'in_flight', 'client_index')

    def __init__(self, name: str):
        self.name = name
        self.holds = 0
        self.in_flight = 0
        self.client_index: int | None = None


class _OpeningOutcome:
    __slots__ = ('state', 'reason')

    def __init__(self, state: ConnectionState, reason: AblyException | None):
        self.state = state
        self.reason = reason


class RealtimeChannelPool:
    """A pool of publish-only realtime channels, served by a fixed set of realtime clients.

    Build one with :func:`ably.pubsub.server.create_realtime_channel_pool`, call :meth:`open`, then
    :meth:`get` a handle for each channel name an operation publishes to and release it afterwards.
    Every handle on a name publishes through the same client while that client is connected, so the
    messages published by consecutive holders of a name keep their order.

    The pool logs to the `ably.pubsub` logger, as its clients do.
    """

    def __init__(
            self,
            create_client: Callable[[int], PubSubRealtimeClient],
            size: int = DEFAULT_SIZE,
            failed_retry_timeout_seconds: float = DEFAULT_FAILED_RETRY_TIMEOUT_SECONDS,
            clock: Clock | None = None,
    ):
        """Internal: use :func:`ably.pubsub.server.create_realtime_channel_pool`.

        `create_client(index)` returns pool client `index`, created with `auto_connect` false.
        """
        _validate_options(size, failed_retry_timeout_seconds)  # RCP3c
        self.__create_client = create_client
        self.__size = size
        self.__failed_retry_timeout_ms = failed_retry_timeout_seconds * 1000
        self.__clock = clock or Clock()

        self.__state = _PoolState.INITIALIZED
        self.__clients: list[PubSubRealtimeClient] = []
        self.__bound_counts: list[int] = []
        self.__records: dict[str, _NameRecord] = {}
        self.__reconnect_timers: dict[int, Any] = {}
        self.__open_task: asyncio.Future | None = None
        self.__close_task: asyncio.Future | None = None

        self.__opening_outcomes: list[_OpeningOutcome | None] = []
        self.__opening_waiters: list[asyncio.Future] = []

        self.__in_flight = 0
        self.__idle: asyncio.Event | None = None

        # RCP12d, RCP12e: the conditions logged when they change
        self.__last_attempt_outcomes: list[ConnectionState | None] = []
        self.__all_unavailable = False
        self.__none_connected = False

    # RCP5
    def open(self) -> asyncio.Future:
        """Creates the pool's clients and connects them.

        Returns an awaitable that completes once every client's first connection attempt has an outcome.
        A client that cannot connect yet does not fail it, and keeps retrying by itself. Every call returns
        the same awaitable as the first.

        The clients exist once this returns, so operations called before the awaitable completes are queued
        on them.

        Raises
        ------
        AblyException
            When awaited: with code 80017 if the pool is closing or closed, including when :meth:`close` was
            called while it opened. If a client's connection fails, the pool closes itself and raises that
            client's error reason, such as 40101 for an invalid key.
        """
        if self.__open_task is not None:  # RCP5a
            return self.__open_task
        loop = asyncio.get_running_loop()

        if self.__state in (_PoolState.CLOSING, _PoolState.CLOSED):  # RCP5b
            future = loop.create_future()
            future.set_exception(AblyException(
                'Cannot open a RealtimeChannelPool that has been closed', 400, 80017))
            self.__open_task = future
            return future

        self.__state = _PoolState.OPENING  # RCP5c
        log.info(f'RealtimeChannelPool: opening with {self.__size} clients')
        try:
            for index in range(self.__size):
                self.__add_client(index, loop)
        except Exception as error:
            # A client the options cannot create fails the open; the clients created so far are closed
            log.error(f'RealtimeChannelPool: could not create client {len(self.__clients)}; '
                      f'{_describe(error)}')
            self.__open_task = asyncio.ensure_future(self.__fail_open_after_close(error))
            return self.__open_task

        for client in self.__clients:
            client.connection.connect()

        # RCP5c2: the clients exist before the caller next runs
        self.__open_task = asyncio.ensure_future(self.__complete_open())
        return self.__open_task

    def __add_client(self, index: int, loop: asyncio.AbstractEventLoop) -> None:
        client = self.__create_client(index)
        self.__clients.append(client)
        self.__bound_counts.append(0)
        self.__opening_outcomes.append(None)
        self.__opening_waiters.append(loop.create_future())
        self.__last_attempt_outcomes.append(None)

        def on_state_change(change: ConnectionStateChange) -> None:
            self.__on_client_state_change(index, change)

        client.connection.on(on_state_change)

    async def __fail_open_after_close(self, error: Exception) -> None:
        await self.close()
        raise error

    async def __complete_open(self) -> None:
        await asyncio.gather(*self.__opening_waiters)  # RCP5d

        if self.__state != _PoolState.OPENING:  # RCP5e
            raise AblyException('RealtimeChannelPool was closed while it was opening', 400, 80017)

        failed = [index for index, outcome in enumerate(self.__opening_outcomes)
                  if outcome is not None and outcome.state == ConnectionState.FAILED]
        if failed:  # RCP5f
            index = failed[0]
            reason = self.__opening_outcomes[index].reason
            log.error(f'RealtimeChannelPool: client {index} failed to connect while opening, so the pool '
                      f'is closing; {_describe(reason)}')
            await self.close()
            raise reason or AblyException(
                f'RealtimeChannelPool client {index} failed to connect', 400, 80000)

        self.__state = _PoolState.OPEN  # RCP5g
        log.info('RealtimeChannelPool: open')
        for index, client in enumerate(self.__clients):  # RCP5h
            if client.connection.state == ConnectionState.FAILED:
                self.__schedule_reconnect(index)
        self.__update_availability()

    # RCP6
    def close(self) -> asyncio.Future:
        """Closes the pool's clients, once every operation in flight has completed.

        Returns an awaitable that completes once every client is closed. Operations called after this
        fail with code 80017, and a closed pool cannot be reopened. Every call returns the same awaitable
        as the first. It may be called in any state, including before :meth:`open` and while opening.
        """
        if self.__close_task is not None:  # RCP6a
            return self.__close_task
        previous = self.__state
        self.__state = _PoolState.CLOSING  # RCP6b
        log.info(f'RealtimeChannelPool: closing, from {previous.value}')
        for timer in self.__reconnect_timers.values():  # RCP6c
            timer.cancel()
        self.__reconnect_timers.clear()
        self.__close_task = asyncio.ensure_future(self.__complete_close())
        return self.__close_task

    async def __complete_close(self) -> None:
        if self.__in_flight:  # RCP6d
            log.info(f'RealtimeChannelPool: waiting for {self.__in_flight} operations in flight')
            self.__idle = asyncio.Event()
            await self.__idle.wait()

        # RCP6e: Realtime.close() returns once the connection is CLOSED, from any state, FAILED included
        results = await asyncio.gather(*(client.close() for client in self.__clients), return_exceptions=True)
        for index, result in enumerate(results):
            if isinstance(result, BaseException):
                log.warning(f'RealtimeChannelPool: client {index} did not close cleanly; {_describe(result)}')

        self.__state = _PoolState.CLOSED  # RCP6f
        log.info('RealtimeChannelPool: closed')

    # RCP7
    def get(self, name: str) -> RealtimePublisherChannel:
        """Returns a new handle on the channel name `name`.

        Each call returns a distinct handle, which holds the name until :meth:`RealtimePublisherChannel.release`
        is called on it. It never fails and performs no I/O: the client that serves the handle is chosen by
        each operation.
        """
        record = self.__records.get(name)
        if record is None:
            record = self.__records[name] = _NameRecord(name)
        record.holds += 1
        return RealtimePublisherChannel(self, name)

    # RCP11c
    def _release(self, name: str) -> None:
        record = self.__records[name]
        record.holds -= 1
        self.__discard_if_unused(record)

    # RCP11b
    def __discard_if_unused(self, record: _NameRecord) -> None:
        if record.holds or record.in_flight:  # RCP11a
            return
        if record.client_index is not None:
            self.__unbind(record)
        del self.__records[record.name]

    def __unbind(self, record: _NameRecord) -> None:
        index = record.client_index
        self.__bound_counts[index] -= 1
        record.client_index = None
        try:
            self.__clients[index].channels.release(record.name)
        except AblyException as error:
            # Not reachable while the pool never attaches; logged rather than failing the release
            log.warning(f'RealtimeChannelPool: client {index} could not release channel {record.name!r}; '
                        f'{_describe(error)}')

    # RCP8b, RCP8c, RCP8d
    async def _operate(self, handle: RealtimePublisherChannel, operation: Callable[[Any], Any]):
        if handle.released:  # RCP8c1
            raise AblyException(
                f'Cannot use the released RealtimePublisherChannel for {handle.name!r}', 400, 40000)
        if self.__state == _PoolState.INITIALIZED:  # RCP8c2
            raise AblyException(
                'Cannot use a RealtimePublisherChannel before RealtimeChannelPool.open() is called', 400, 40000)
        if self.__state in (_PoolState.CLOSING, _PoolState.CLOSED):  # RCP8c3
            raise AblyException(
                'Cannot use a RealtimePublisherChannel once RealtimeChannelPool.close() is called', 400, 80017)

        record = self.__records[handle.name]
        index = self.__resolve(record)
        channel = self.__clients[index].channels.get(handle.name)

        record.in_flight += 1
        self.__in_flight += 1
        try:
            return await operation(channel)
        finally:
            record.in_flight -= 1
            self.__in_flight -= 1
            self.__discard_if_unused(record)  # RCP11d
            if not self.__in_flight and self.__idle is not None:
                self.__idle.set()

    # RCP9
    def __resolve(self, record: _NameRecord) -> int:
        bound = record.client_index
        connected = [index for index, client in enumerate(self.__clients)
                     if client.connection.state == ConnectionState.CONNECTED]
        if bound is not None and bound in connected:  # RCP9a
            return bound
        if connected:  # RCP9b
            return self.__bind(record, connected)
        if bound is not None:  # RCP9c
            return bound
        return self.__bind(record, range(len(self.__clients)))  # RCP9d

    def __bind(self, record: _NameRecord, candidates) -> int:
        lowest = min(self.__bound_counts[index] for index in candidates)
        # RCP9e: ties broken at random
        target = random.choice([index for index in candidates if self.__bound_counts[index] == lowest])
        previous = record.client_index
        if previous is not None:  # RCP9f
            self.__unbind(record)
            log.info(f'RealtimeChannelPool: moved channel {record.name!r} from client {previous}, which is '
                     f'{self.__clients[previous].connection.state.value}, to client {target}')
        else:
            log.debug(f'RealtimeChannelPool: bound channel {record.name!r} to client {target}')
        record.client_index = target
        self.__bound_counts[target] += 1
        return target

    def __on_client_state_change(self, index: int, change: ConnectionStateChange) -> None:
        if change.event == ConnectionEvent.UPDATE:
            return
        state = change.current
        if change.reason is not None:
            log.info(f'RealtimeChannelPool: client {index} connection is {state.value}; '
                     f'{_describe(change.reason)}')
        else:
            log.debug(f'RealtimeChannelPool: client {index} connection is {state.value}')

        if self.__opening_outcomes and self.__opening_outcomes[index] is None and state in _OPENING_OUTCOMES:
            reason = change.reason or self.__clients[index].connection.error_reason
            self.__opening_outcomes[index] = _OpeningOutcome(state, reason)
            waiter = self.__opening_waiters[index]
            if not waiter.done():
                waiter.set_result(None)

        if state in _ATTEMPT_OUTCOMES:
            self.__last_attempt_outcomes[index] = state

        if self.__state == _PoolState.OPEN:
            if state == ConnectionState.FAILED:  # RCP10a
                self.__schedule_reconnect(index)
            self.__update_availability()

    # RCP10
    def __schedule_reconnect(self, index: int) -> None:
        existing = self.__reconnect_timers.pop(index, None)
        if existing is not None:
            existing.cancel()
        log.info(f'RealtimeChannelPool: client {index} connection failed; reconnecting in '
                 f'{self.__failed_retry_timeout_ms:g} ms')

        def reconnect() -> None:
            if self.__reconnect_timers.get(index) is timer:
                del self.__reconnect_timers[index]
            client = self.__clients[index]
            # RCP10b
            if self.__state != _PoolState.OPEN or client.connection.state != ConnectionState.FAILED:
                return
            log.info(f'RealtimeChannelPool: reconnecting client {index}')
            client.connection.connect()  # RCP10c

        timer = self.__clock.timer(self.__failed_retry_timeout_ms, reconnect)
        self.__reconnect_timers[index] = timer

    # RCP12d, RCP12e, RCP12f
    def __update_availability(self) -> None:
        all_unavailable = all(outcome in _UNAVAILABLE for outcome in self.__last_attempt_outcomes)
        if all_unavailable != self.__all_unavailable:
            self.__all_unavailable = all_unavailable
            if all_unavailable:
                log.error('RealtimeChannelPool: every client is suspended or failed, so operations will fail')
            else:
                log.info('RealtimeChannelPool: a client is no longer suspended or failed')

        none_connected = not any(client.connection.state == ConnectionState.CONNECTED
                                 for client in self.__clients)
        if none_connected != self.__none_connected:
            self.__none_connected = none_connected
            if none_connected:
                log.warning('RealtimeChannelPool: no client is connected, so operations will be queued')
            else:
                log.info('RealtimeChannelPool: a client is connected again')


class RealtimePublisherAnnotations:
    """The annotation operations of a :class:`RealtimePublisherChannel` (RCP8b4)."""

    def __init__(self, channel: RealtimePublisherChannel):
        self.__channel = channel

    async def publish(self, msg_or_serial, annotation, params: dict | None = None) -> None:
        """Publishes an annotation, as :meth:`RealtimeAnnotations.publish` does."""
        return await self.__channel._operate(
            lambda channel: channel.annotations.publish(msg_or_serial, annotation, params))

    async def delete(self, msg_or_serial, annotation, params: dict | None = None) -> None:
        """Deletes an annotation, as :meth:`RealtimeAnnotations.delete` does."""
        return await self.__channel._operate(
            lambda channel: channel.annotations.delete(msg_or_serial, annotation, params))


class RealtimePublisherChannel:
    """A publish-only handle on a channel name, from :meth:`RealtimeChannelPool.get`.

    Each operation goes to the channel of the same name on whichever of the pool's clients serves the name
    when it is called, and the handle never attaches the channel. Call :meth:`release` once the handle is no
    longer needed, or use it as a context manager, which releases it on exit::

        with pool.get('my-channel') as channel:
            await channel.publish('event', 'data')
    """

    def __init__(self, pool: RealtimeChannelPool, name: str):
        self.__pool = pool
        self.__name = name
        self.__released = False
        self.__annotations = RealtimePublisherAnnotations(self)

    @property
    def name(self) -> str:  # RCP8a
        """The channel name this handle was obtained for."""
        return self.__name

    @property
    def released(self) -> bool:
        """Whether :meth:`release` has been called on this handle."""
        return self.__released

    @property
    def annotations(self) -> RealtimePublisherAnnotations:  # RCP8b4
        """Publishes and deletes annotations on this channel."""
        return self.__annotations

    async def _operate(self, operation):
        return await self.__pool._operate(self, operation)

    async def publish(self, *args, **kwargs) -> PublishResult:  # RCP8b1
        """Publishes a message or messages, in any form :meth:`RealtimeChannel.publish` accepts.

        Raises
        ------
        AblyException
            With code 40000 if the handle is released or the pool is not yet open, and 80017 once the pool
            is closing. Otherwise as :meth:`RealtimeChannel.publish` does.
        """
        return await self._operate(lambda channel: channel.publish(*args, **kwargs))

    async def update_message(self, message: Message, *args, **kwargs) -> UpdateDeleteResult:  # RCP8b2
        """Updates a message, as :meth:`RealtimeChannel.update_message` does."""
        return await self._operate(lambda channel: channel.update_message(message, *args, **kwargs))

    async def delete_message(self, message: Message, *args, **kwargs) -> UpdateDeleteResult:  # RCP8b2
        """Deletes a message, as :meth:`RealtimeChannel.delete_message` does."""
        return await self._operate(lambda channel: channel.delete_message(message, *args, **kwargs))

    async def append_message(self, message: Message, *args, **kwargs) -> UpdateDeleteResult:  # RCP8b2
        """Appends to a message, as :meth:`RealtimeChannel.append_message` does."""
        return await self._operate(lambda channel: channel.append_message(message, *args, **kwargs))

    async def get_message(self, serial_or_message) -> Message:  # RCP8b3
        """Reads a message over REST, as :meth:`RealtimeChannel.get_message` does.

        It does not depend on the connection state of the client that serves it.
        """
        return await self._operate(lambda channel: channel.get_message(serial_or_message))

    # RCP8g, RCP11c
    def release(self) -> None:
        """Drops this handle's hold on the channel name. Calling it again has no effect.

        An operation already in flight continues. Other handles on the same name are unaffected.
        """
        if self.__released:
            return
        self.__released = True
        self.__pool._release(self.__name)

    # RCP8h
    def __enter__(self) -> RealtimePublisherChannel:
        return self

    def __exit__(self, *exc_info) -> None:
        self.release()

    def __repr__(self) -> str:
        return f'RealtimePublisherChannel({self.__name!r}, released={self.__released})'
