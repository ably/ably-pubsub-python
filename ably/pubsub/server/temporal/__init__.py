"""The Ably integration for Temporal workers.

``AblyHttpPlugin`` registers the activities that ``TemporalAblyHttpClient`` from
``ably.pubsub.server.temporal.workflow`` runs. Import workflow code's API from
``ably.pubsub.server.temporal.workflow``.

Requires the ``temporal`` extra: ``pip install 'ably[temporal]'``.
"""

from ably.pubsub.server.temporal._common.activities import ActivityNames
from ably.pubsub.server.temporal._common.errors import ABLY_ERROR_TYPE, AblyErrorDetails, get_ably_error_details
from ably.pubsub.server.temporal._worker.activities import UNSUPPORTED_ACTIVITIES, create_activities
from ably.pubsub.server.temporal._worker.errors import to_activity_failure
from ably.pubsub.server.temporal._worker.plugin import AblyHttpPlugin

__all__ = [
    'ABLY_ERROR_TYPE',
    'UNSUPPORTED_ACTIVITIES',
    'AblyErrorDetails',
    'AblyHttpPlugin',
    'ActivityNames',
    'create_activities',
    'get_ably_error_details',
    'to_activity_failure',
]
