"""Push notifications in workflow code (TMPH)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ably.pubsub.server.temporal._common.activities import ActivityNames
from ably.pubsub.server.temporal._workflow.arguments import device_id_argument, require_object
from ably.pubsub.server.temporal._workflow.invoker import ActivityInvoker, compact
from ably.pubsub.server.temporal._workflow.paginated import (
    TemporalAblyPaginatedResult,
    page_summary,
    paginate,
)

_PUBLISH_REMEDIATION = ('Pass the recipient and the payload as dicts, for example publish({"clientId": "user-1"}, '
                        '{"notification": {"title": "Hello"}}).')
_LIVE_ACTIVITY_REMEDIATION = ('Pass a params dict with the apnsBroadcast id returned by create_apns_broadcast() '
                              'and an apns payload.')
_PARAMS_REMEDIATION = 'Pass the filter parameters as a dict, for example {"clientId": "user-1"}.'
_SUBSCRIPTION_REMEDIATION = ('Pass a subscription dict with a channel and either a deviceId or a clientId, for '
                             'example {"channel": "news", "clientId": "user-1"}.')


class TemporalAblyHttpPush:
    """Push notifications from workflow code, obtained from ``TemporalAblyHttpClient.push``."""

    def __init__(self, invoker: ActivityInvoker):
        self.admin = TemporalAblyHttpPushAdmin(invoker)


class TemporalAblyHttpPushAdmin:
    """Manages device registrations and channel subscriptions, and publishes push notifications.

    Ably does not deduplicate the calls that send a notification or create an APNs broadcast channel, so a
    retry of ``publish()``, ``create_apns_broadcast()``, ``live_activity.start()`` or
    ``live_activity.update()`` repeats the call.
    """

    def __init__(self, invoker: ActivityInvoker):
        self.__invoker = invoker
        self.device_registrations = TemporalAblyHttpPushDeviceRegistrations(invoker)
        self.channel_subscriptions = TemporalAblyHttpPushChannelSubscriptions(invoker)
        self.live_activity = TemporalAblyHttpPushLiveActivity(invoker)

    async def publish(self, recipient: Any, payload: Any) -> None:
        """Sends a push notification. A retry sends the notification again."""
        require_object('push.admin.publish', 'recipient', recipient, _PUBLISH_REMEDIATION)
        require_object('push.admin.publish', 'payload', payload, _PUBLISH_REMEDIATION)
        await self.__invoker.invoke(ActivityNames.PUSH_PUBLISH, 'push.admin.publish',
                                    {'recipient': recipient, 'payload': payload})

    async def create_apns_broadcast(self, options: Any) -> dict[str, Any]:
        """Creates an APNs broadcast channel for an iOS Live Activity. A retry creates another channel."""
        require_object('push.admin.create_apns_broadcast', 'options', options,
                       'Pass an options dict with a messageStoragePolicy of 0 or 1, for example '
                       '{"messageStoragePolicy": 1}.')
        return await self.__invoker.invoke(ActivityNames.PUSH_CREATE_APNS_BROADCAST,
                                           'push.admin.createApnsBroadcast', {'argument': options})


class TemporalAblyHttpPushLiveActivity:
    """Controls the lifecycle of iOS Live Activities, obtained from ``push.admin.live_activity``."""

    def __init__(self, invoker: ActivityInvoker):
        self.__invoker = invoker

    async def start(self, params: Any) -> None:
        """Sends a push-to-start notification. A retry sends it again."""
        require_object('push.admin.live_activity.start', 'params', params, _LIVE_ACTIVITY_REMEDIATION)
        require_object('push.admin.live_activity.start', 'params["recipient"]', params.get('recipient'),
                       'Set params["recipient"] to {"channels": [...]} or {"deviceId": "..."}.')
        await self.__invoker.invoke(ActivityNames.PUSH_LIVE_ACTIVITY_START, 'push.admin.liveActivity.start',
                                    {'argument': params})

    async def update(self, params: Any) -> None:
        """Sends a ``content-state`` update. A retry sends it again."""
        require_object('push.admin.live_activity.update', 'params', params, _LIVE_ACTIVITY_REMEDIATION)
        await self.__invoker.invoke(ActivityNames.PUSH_LIVE_ACTIVITY_UPDATE, 'push.admin.liveActivity.update',
                                    {'argument': params})

    async def end(self, params: Any) -> None:
        """Ends the Live Activity. A retry is safe."""
        require_object('push.admin.live_activity.end', 'params', params, _LIVE_ACTIVITY_REMEDIATION)
        await self.__invoker.invoke(ActivityNames.PUSH_LIVE_ACTIVITY_END, 'push.admin.liveActivity.end',
                                    {'argument': params})


class TemporalAblyHttpPushDeviceRegistrations:
    """Registers, retrieves and removes push devices, obtained from ``push.admin.device_registrations``.

    Devices are dicts with the wire field names, such as ``formFactor``.
    """

    def __init__(self, invoker: ActivityInvoker):
        self.__invoker = invoker

    async def save(self, device_details: Any) -> dict[str, Any]:
        """Registers or updates a device. A retried save has the same effect as one attempt."""
        require_object('push.admin.device_registrations.save', 'device_details', device_details,
                       'Pass a device details dict with an id, platform, formFactor and push recipient.')
        return await self.__invoker.invoke(ActivityNames.PUSH_DEVICE_REGISTRATIONS_SAVE,
                                           'push.admin.deviceRegistrations.save', {'argument': device_details})

    async def get(self, device_id_or_details: Any) -> dict[str, Any]:
        """Retrieves a registered device."""
        return await self.__invoker.invoke(ActivityNames.PUSH_DEVICE_REGISTRATIONS_GET,
                                           'push.admin.deviceRegistrations.get', {
            'argument': device_id_argument('push.admin.device_registrations.get', device_id_or_details),
        })

    async def list(self, params: Mapping[str, Any] | None = None) -> TemporalAblyPaginatedResult:
        """Retrieves the registered devices that match the filter parameters."""
        async def fetch(page_params: Any, relation: Any) -> Any:
            return await self.__invoker.invoke(
                ActivityNames.PUSH_DEVICE_REGISTRATIONS_LIST,
                page_summary('push.admin.deviceRegistrations.list', relation), compact({'params': page_params}))

        return await paginate(fetch, params)

    async def remove(self, device_id_or_details: Any) -> None:
        """Removes a registered device, and its channel subscriptions."""
        await self.__invoker.invoke(ActivityNames.PUSH_DEVICE_REGISTRATIONS_REMOVE,
                                    'push.admin.deviceRegistrations.remove', {
            'argument': device_id_argument('push.admin.device_registrations.remove', device_id_or_details),
        })

    async def remove_where(self, params: Any) -> None:
        """Removes the registered devices that match the filter parameters."""
        require_object('push.admin.device_registrations.remove_where', 'params', params, _PARAMS_REMEDIATION)
        await self.__invoker.invoke(ActivityNames.PUSH_DEVICE_REGISTRATIONS_REMOVE_WHERE,
                                    'push.admin.deviceRegistrations.removeWhere', {'argument': params})


class TemporalAblyHttpPushChannelSubscriptions:
    """Subscribes devices and clients to push notifications on channels, obtained from
    ``push.admin.channel_subscriptions``."""

    def __init__(self, invoker: ActivityInvoker):
        self.__invoker = invoker

    async def save(self, subscription: Any) -> dict[str, Any]:
        """Subscribes a device, or every device of a client, to push notifications on a channel."""
        require_object('push.admin.channel_subscriptions.save', 'subscription', subscription,
                       _SUBSCRIPTION_REMEDIATION)
        return await self.__invoker.invoke(ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_SAVE,
                                           'push.admin.channelSubscriptions.save', {'argument': subscription})

    async def list(self, params: Mapping[str, Any] | None = None) -> TemporalAblyPaginatedResult:
        """Retrieves the channel subscriptions that match the filter parameters."""
        return await self.__list(ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_LIST,
                                 'push.admin.channelSubscriptions.list', params)

    async def list_channels(self, params: Mapping[str, Any] | None = None) -> TemporalAblyPaginatedResult:
        """Retrieves the names of the channels that have at least one push subscription."""
        return await self.__list(ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_LIST_CHANNELS,
                                 'push.admin.channelSubscriptions.listChannels', params)

    async def __list(self, activity_name: str, summary: str, params: Any) -> TemporalAblyPaginatedResult:
        async def fetch(page_params: Any, relation: Any) -> Any:
            return await self.__invoker.invoke(activity_name, page_summary(summary, relation),
                                               compact({'params': page_params}))

        return await paginate(fetch, params)

    async def remove(self, subscription: Any) -> None:
        """Unsubscribes a device, or every device of a client, from push notifications on a channel."""
        require_object('push.admin.channel_subscriptions.remove', 'subscription', subscription,
                       _SUBSCRIPTION_REMEDIATION)
        await self.__invoker.invoke(ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_REMOVE,
                                    'push.admin.channelSubscriptions.remove', {'argument': subscription})

    async def remove_where(self, params: Any) -> None:
        """Removes the channel subscriptions that match the filter parameters."""
        require_object('push.admin.channel_subscriptions.remove_where', 'params', params, _PARAMS_REMEDIATION)
        await self.__invoker.invoke(ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_REMOVE_WHERE,
                                    'push.admin.channelSubscriptions.removeWhere', {'argument': params})
