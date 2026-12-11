"""The contract between the relay's parts: names, the activity's input and result, and the reserved
topic (TMPR2).

The activity's input and result are stored in workflow history, and an activity that one release's
relay scheduled can run on a worker of another, or of another language. Change these shapes only in
ways that both the old and the new code can read, such as by adding an optional field.
"""

from __future__ import annotations

from typing import Any, Literal, TypedDict

JsonValue = Any
"""A JSON value, as a checkpoint's ``handoff`` must be, since it is stored in workflow history."""

RELAY_TOPIC = '__ably'
"""The Workflow Stream topic reserved for the relay's own events (TMPR2d)."""

COMPLETION = '__ably_completion'
"""The ``type`` of the event on :data:`RELAY_TOPIC` that ``relay.complete()`` publishes."""

WAKE = '__ably_wake'
"""The ``type`` of the event on :data:`RELAY_TOPIC` that ends the reads a source holds for a relay."""

RELAY_ACTIVITY_NAME = 'ably.relay.route'
RELAY_WORKFLOW_TYPE = 'ablyRelayWorkflow'
RELAY_COMPLETED_SIGNAL = 'ably.relay.completed'
RELAY_ROUTE_FAILED_TYPE = 'AblyRelayRouteFailed'

RELAY_UNSUPPORTED_EVENT_TYPE = 'AblyRelayUnsupportedEvent'
"""The ``type`` of the error with which an adapter rejects one event that it can never write (TMPR2e).

The relay checks the raised error's ``type`` attribute, not its class, so any exception whose ``type``
is this string counts. :func:`ably.pubsub.server.temporal.unsupported_relay_event` creates one."""

DEFAULT_CHECKPOINT_BUDGET = 100
DEFAULT_IDLE_CHECKPOINT_MS = 30_000


class RelayRoute(TypedDict):
    """Which Workflow Stream topics a route relays, to which Ably channel, through which adapter (TMPR3)."""

    topics: list[str]
    adapter: str
    channel: str


class RelayCheckpoint(TypedDict):
    offset: int
    handoff: JsonValue
    runId: str  # noqa: N815 - a field of the cross-language contract (TMP3c)


class RelayError(TypedDict, total=False):
    message: str
    type: str


class _RelayRouteOutcomeRequired(TypedDict):
    channel: str
    topics: list[str]
    status: Literal['completed', 'failed']
    skipped: int


class RelayRouteOutcome(_RelayRouteOutcomeRequired, total=False):
    """How one route of a relay stood when it answered a ``complete()`` call (TMPR9)."""

    error: RelayError


class AblyRelayCompletion(TypedDict):
    """What ``relay.complete()`` resolves with (TMPR8)."""

    status: Literal['succeeded', 'failed', 'timed-out']
    routes: list[RelayRouteOutcome]
