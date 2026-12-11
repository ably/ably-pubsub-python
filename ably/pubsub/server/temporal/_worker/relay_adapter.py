"""Relay adapters, which turn one route's events into Ably messages on one channel (TMPRD)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol, TypedDict, runtime_checkable

from temporalio.exceptions import ApplicationError

from ably.pubsub.server.temporal._common.relay import RELAY_UNSUPPORTED_EVENT_TYPE, JsonValue


class RelayPublisherChannel(Protocol):
    """The channel that a relay adapter publishes to, as a realtime channel pool lends it."""

    name: str

    async def publish(self, name: str, data: Any) -> Any: ...

    def release(self) -> None: ...


@runtime_checkable
class RelayChannelPool(Protocol):
    """A pool of realtime channels that the relay publishes through. ``get()`` lends the channel with a
    name, which the relay releases once it is done with it."""

    def get(self, name: str) -> RelayPublisherChannel: ...


@dataclass(frozen=True)
class RelayEvent:
    """An event of a route, as the relay writes it to the route's adapter (TMPRD1a)."""

    topic: str
    """The Workflow Stream topic the event was published to."""
    offset: int
    """The event's offset in the Workflow Stream."""
    data: Any
    """The event, decoded with the worker client's payload converter."""


class RelayAdapterResult(TypedDict):
    """What ``flush()`` and ``close()`` resolve with (TMPRD1b).

    ``handoff`` is the state the adapter needs to carry on from this point, or ``None``. The relay stores it
    in workflow history with its checkpoint, so keep it small, and never include event content.
    """

    handoff: JsonValue


class RelayAdapter(Protocol):
    """Turns one route's events into Ably messages on one channel (TMPRD1).

    ``write()`` must return nothing, not a coroutine: the relay fails the activity non-retryably if it
    returns an awaitable, as an ``async def write()`` does. An adapter may also have an ``abort()`` method,
    which stops it at once, without waiting, because its activity attempt has failed or been cancelled. It
    must not raise.
    """

    def write(self, event: RelayEvent) -> None: ...

    async def flush(self) -> RelayAdapterResult: ...

    async def close(self) -> RelayAdapterResult: ...


RelayAdapterFactory = Callable[[RelayPublisherChannel, JsonValue], RelayAdapter]
"""Creates the adapter for one activity attempt, from the route's channel and the handoff of its last
checkpoint (TMPRD2)."""


def unsupported_relay_event(reason: str) -> ApplicationError:
    """The error with which an adapter's ``write()`` rejects one event that it can never write, such as an
    event type it does not know (TMPRD3). The relay skips the event, logs it without ``reason``, and counts
    it, rather than failing the route.

    The relay checks the raised error's ``type``, so an adapter can also raise its own exception with a
    ``type`` attribute of ``AblyRelayUnsupportedEvent``.
    """
    return ApplicationError(reason, type=RELAY_UNSUPPORTED_EVENT_TYPE, non_retryable=True)


def publish_per_event() -> RelayAdapterFactory:
    """An adapter factory whose adapter publishes each event as one message, named by the event's topic,
    with the event as its data (TMPRD4)."""
    return lambda channel, _handoff: _PerEventAdapter(channel)


class _PerEventAdapter:
    def __init__(self, channel: RelayPublisherChannel):
        self.__channel = channel
        self.__publishing: set[asyncio.Future[Any]] = set()
        self.__error: BaseException | None = None
        self.__closed = False

    def write(self, event: RelayEvent) -> None:
        self.__raise_if_stopped()
        publish = asyncio.ensure_future(self.__channel.publish(event.topic, event.data))
        self.__publishing.add(publish)
        publish.add_done_callback(self.__on_published)

    def __on_published(self, publish: asyncio.Future[Any]) -> None:
        self.__publishing.discard(publish)
        if not publish.cancelled() and publish.exception() is not None and self.__error is None:
            self.__error = publish.exception()

    async def flush(self) -> RelayAdapterResult:
        self.__raise_if_stopped()
        await self.__settle()
        return {'handoff': None}

    async def close(self) -> RelayAdapterResult:
        self.__raise_if_stopped()
        self.__closed = True
        await self.__settle()
        return {'handoff': None}

    async def __settle(self) -> None:
        """Waits for every publish in progress, and raises the first error any publish failed with."""
        publishing = list(self.__publishing)
        if publishing:
            await asyncio.wait(publishing)
        # The done callbacks may not have run yet, so the publishes are checked here too.
        for publish in publishing:
            self.__on_published(publish)
        if self.__error is not None:
            raise self.__error

    def __raise_if_stopped(self) -> None:
        if self.__error is not None:
            raise self.__error
        if self.__closed:
            raise RuntimeError('The relay adapter is closed, so it accepts no further calls.')
