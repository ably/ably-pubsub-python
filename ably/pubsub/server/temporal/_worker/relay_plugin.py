"""``AblyRelayPlugin``, the worker plugin that registers the relay (TMPRA1)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from temporalio.plugin import SimplePlugin

from ably.pubsub.server.temporal._worker.plugin import with_ably_passthrough
from ably.pubsub.server.temporal._worker.relay_activity import create_relay_activities
from ably.pubsub.server.temporal._worker.relay_adapter import RelayAdapterFactory
from ably.pubsub.server.temporal._workflow.relay_workflow import AblyRelayWorkflow
from ably.pubsub.version import lib_version


class AblyRelayPlugin(SimplePlugin):
    """A Temporal worker plugin that registers the relay activity, ``ably.relay.route``, and the relay
    workflow, ``ablyRelayWorkflow``, which ``start_ably_relay()`` starts.

    :param pool: The realtime channel pool that the relay publishes through. The plugin borrows it: open it
        before the worker runs, and close it once the worker has shut down.
    :param adapters: The adapter factories that routes can use, keyed by the name a route gives in its
        ``adapter``, such as ``{"events": publish_per_event()}``. Register the same names on every worker
        that polls the relay's task queue.
    :raises TypeError: If ``pool`` has no ``get`` method, or ``adapters`` is not a dict of callables.
    """

    def __init__(self, *, pool: Any, adapters: Mapping[str, RelayAdapterFactory]):
        if not callable(getattr(pool, 'get', None)):
            raise TypeError(
                'AblyRelayPlugin takes a realtime channel pool, with a get() method, in pool. Open the pool '
                'and pass it, for example AblyRelayPlugin(pool=pool, adapters={"events": publish_per_event()}).')
        if not isinstance(adapters, Mapping):
            raise TypeError(
                'AblyRelayPlugin takes a dict of adapter factories in adapters. Pass the adapters that routes '
                'can use, keyed by name, for example {"events": publish_per_event()}.')
        for name, factory in adapters.items():
            if not callable(factory):
                raise TypeError(
                    f'AblyRelayPlugin\'s adapter "{name}" is not callable. Pass an adapter factory, such as the '
                    'one publish_per_event() returns.')
        super().__init__(
            'AblyRelayPlugin',
            version=lib_version,
            activities=list(create_relay_activities(pool, adapters).values()),
            workflows=[AblyRelayWorkflow],
            workflow_runner=with_ably_passthrough,
        )
