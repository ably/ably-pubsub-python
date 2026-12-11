"""The names of the Ably activities (TMPA2), which are part of the cross-language activity contract."""

from enum import StrEnum


class ActivityNames(StrEnum):
    """The names under which the Ably activities are registered on a worker (TMPA1d).

    Every name starts with ``ably.``. Application activities must not use names that start with
    ``ably.``. The names cross process boundaries, so they are the same in every language's
    integration (TMP3c).
    """

    PUBLISH = 'ably.channel.publish'
    HISTORY = 'ably.channel.history'
    STATUS = 'ably.channel.status'
    GET_MESSAGE = 'ably.channel.getMessage'
    UPDATE_MESSAGE = 'ably.channel.updateMessage'
    DELETE_MESSAGE = 'ably.channel.deleteMessage'
    APPEND_MESSAGE = 'ably.channel.appendMessage'
    PATCH_MESSAGE = 'ably.channel.patchMessage'
    GET_MESSAGE_VERSIONS = 'ably.channel.getMessageVersions'
    PRESENCE_GET = 'ably.channel.presence.get'
    PRESENCE_HISTORY = 'ably.channel.presence.history'
    ANNOTATIONS_PUBLISH = 'ably.channel.annotations.publish'
    ANNOTATIONS_DELETE = 'ably.channel.annotations.delete'
    ANNOTATIONS_GET = 'ably.channel.annotations.get'
    OBJECT_GET = 'ably.channel.object.get'
    OBJECT_PUBLISH = 'ably.channel.object.publish'
    TIME = 'ably.time'
    REQUEST = 'ably.request'
    BATCH_PUBLISH = 'ably.batchPublish'
    BATCH_PRESENCE = 'ably.batchPresence'
    PUSH_PUBLISH = 'ably.push.admin.publish'
    PUSH_CREATE_APNS_BROADCAST = 'ably.push.admin.createApnsBroadcast'
    PUSH_LIVE_ACTIVITY_START = 'ably.push.admin.liveActivity.start'
    PUSH_LIVE_ACTIVITY_UPDATE = 'ably.push.admin.liveActivity.update'
    PUSH_LIVE_ACTIVITY_END = 'ably.push.admin.liveActivity.end'
    PUSH_DEVICE_REGISTRATIONS_SAVE = 'ably.push.admin.deviceRegistrations.save'
    PUSH_DEVICE_REGISTRATIONS_GET = 'ably.push.admin.deviceRegistrations.get'
    PUSH_DEVICE_REGISTRATIONS_LIST = 'ably.push.admin.deviceRegistrations.list'
    PUSH_DEVICE_REGISTRATIONS_REMOVE = 'ably.push.admin.deviceRegistrations.remove'
    PUSH_DEVICE_REGISTRATIONS_REMOVE_WHERE = 'ably.push.admin.deviceRegistrations.removeWhere'
    PUSH_CHANNEL_SUBSCRIPTIONS_SAVE = 'ably.push.admin.channelSubscriptions.save'
    PUSH_CHANNEL_SUBSCRIPTIONS_LIST = 'ably.push.admin.channelSubscriptions.list'
    PUSH_CHANNEL_SUBSCRIPTIONS_LIST_CHANNELS = 'ably.push.admin.channelSubscriptions.listChannels'
    PUSH_CHANNEL_SUBSCRIPTIONS_REMOVE = 'ably.push.admin.channelSubscriptions.remove'
    PUSH_CHANNEL_SUBSCRIPTIONS_REMOVE_WHERE = 'ably.push.admin.channelSubscriptions.removeWhere'
