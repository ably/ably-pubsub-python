"""The Ably integration for Temporal workers.

``AblyHttpPlugin`` registers the activities that ``TemporalAblyHttpClient`` from
``ably.pubsub.server.temporal.workflow`` runs, and ``AblyRelayPlugin`` registers the relay that
``start_ably_relay()`` starts. Import workflow code's API from ``ably.pubsub.server.temporal.workflow``.

Requires the ``temporal`` extra: ``pip install 'ably[temporal]'``.
"""

from ably.pubsub.server.temporal._common.activities import ActivityNames
from ably.pubsub.server.temporal._common.errors import ABLY_ERROR_TYPE, AblyErrorDetails, get_ably_error_details
from ably.pubsub.server.temporal._common.relay import RELAY_UNSUPPORTED_EVENT_TYPE
from ably.pubsub.server.temporal._worker.activities import UNSUPPORTED_ACTIVITIES, create_activities
from ably.pubsub.server.temporal._worker.errors import to_activity_failure
from ably.pubsub.server.temporal._worker.plugin import AblyHttpPlugin
from ably.pubsub.server.temporal._worker.relay_activity import create_relay_activities
from ably.pubsub.server.temporal._worker.relay_adapter import (
    RelayAdapter,
    RelayAdapterFactory,
    RelayAdapterResult,
    RelayChannelPool,
    RelayEvent,
    RelayPublisherChannel,
    publish_per_event,
    unsupported_relay_event,
)
from ably.pubsub.server.temporal._worker.relay_plugin import AblyRelayPlugin

__all__ = [
    'ABLY_ERROR_TYPE',
    'RELAY_UNSUPPORTED_EVENT_TYPE',
    'UNSUPPORTED_ACTIVITIES',
    'AblyErrorDetails',
    'AblyHttpPlugin',
    'AblyRelayPlugin',
    'ActivityNames',
    'RelayAdapter',
    'RelayAdapterFactory',
    'RelayAdapterResult',
    'RelayChannelPool',
    'RelayEvent',
    'RelayPublisherChannel',
    'create_activities',
    'create_relay_activities',
    'get_ably_error_details',
    'publish_per_event',
    'to_activity_failure',
    'unsupported_relay_event',
]
