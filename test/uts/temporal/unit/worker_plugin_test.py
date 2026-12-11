"""Derived from uts/temporal/unit/worker_plugin.md in ably/specification.

Spec points: TMPA1d, TMPA2, TMPW1b, TMPW1c, TMPW1d, TMPW1e, TMPRA1b, TMPRA1d

The plugins are constructed directly, and their activities are read from the worker config they
configure. The Python worker registers no activity for the operations its REST client lacks
(``UNSUPPORTED_ACTIVITIES``), which the tests take out of the expected names.
"""

import asyncio

import pytest

from ably.pubsub.server.temporal import (
    UNSUPPORTED_ACTIVITIES,
    AblyHttpPlugin,
    AblyRelayPlugin,
    ActivityNames,
    publish_per_event,
)
from test.uts.helpers.client import wall_clock_poll_until
from test.uts.temporal.helpers.activity_harness import activity_context

KEY = 'appId.keyId:keySecret'


def configured_activities(plugin):
    """The activities that `plugin` adds to a worker's config, keyed by name, as Temporal applies them."""
    config = plugin.configure_worker({'task_queue': 'test', 'activities': []})
    return {fn.__temporal_activity_definition.name: fn for fn in config['activities']}


class FakePool:
    def __init__(self):
        self.channels = {}

    def get(self, name):
        return self.channels.setdefault(name, object())


class HangingHttpServer:
    """An HTTP server on localhost that reads each request and never responds."""

    def __init__(self):
        self.requests = 0
        self.open_requests = 0
        self.server = None

    async def start(self):
        self.server = await asyncio.start_server(self.__serve, '127.0.0.1', 0)
        return self.server.sockets[0].getsockname()[1]

    async def __serve(self, reader, writer):
        self.open_requests += 1
        try:
            await reader.readuntil(b'\r\n\r\n')
            self.requests += 1
            # Waits until the client closes the connection.
            while await reader.read(1024):
                pass
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            self.open_requests -= 1
            writer.close()

    async def close(self):
        self.server.close()


# UTS: temporal/unit/TMPA2/activity-names-0
def test_tmpa2_activity_names():
    names = [str(name) for name in ActivityNames]

    assert all(name.startswith('ably.') for name in names)
    assert set(names) == {
        'ably.channel.publish', 'ably.channel.history', 'ably.channel.status', 'ably.channel.getMessage',
        'ably.channel.updateMessage', 'ably.channel.deleteMessage', 'ably.channel.appendMessage',
        'ably.channel.patchMessage', 'ably.channel.getMessageVersions', 'ably.channel.presence.get',
        'ably.channel.presence.history', 'ably.channel.annotations.publish', 'ably.channel.annotations.delete',
        'ably.channel.annotations.get', 'ably.channel.object.get', 'ably.channel.object.publish',
        'ably.time', 'ably.request', 'ably.batchPublish', 'ably.batchPresence',
        'ably.push.admin.publish', 'ably.push.admin.createApnsBroadcast',
        'ably.push.admin.liveActivity.start', 'ably.push.admin.liveActivity.update',
        'ably.push.admin.liveActivity.end',
        'ably.push.admin.deviceRegistrations.save', 'ably.push.admin.deviceRegistrations.get',
        'ably.push.admin.deviceRegistrations.list', 'ably.push.admin.deviceRegistrations.remove',
        'ably.push.admin.deviceRegistrations.removeWhere', 'ably.push.admin.channelSubscriptions.save',
        'ably.push.admin.channelSubscriptions.list', 'ably.push.admin.channelSubscriptions.listChannels',
        'ably.push.admin.channelSubscriptions.remove', 'ably.push.admin.channelSubscriptions.removeWhere',
    }


# UTS: temporal/unit/TMPW1c/registers-activities-0
def test_tmpw1c_registers_activities():
    plugin = AblyHttpPlugin(client_options={'key': KEY})
    activities = configured_activities(plugin)

    # The workflow side keeps every name, but the Python worker omits the activities its REST client lacks.
    assert set(activities) == {str(name) for name in ActivityNames} - UNSUPPORTED_ACTIVITIES
    assert plugin.name() == 'AblyHttpPlugin'


# UTS: temporal/unit/TMPW1b/invalid-client-options-0
def test_tmpw1b_invalid_client_options():
    for options in [{}, {'client_options': None}, {'client_options': 'key'}, {'client_options': []}]:
        with pytest.raises(TypeError):
            AblyHttpPlugin(**options)


# UTS: temporal/unit/TMPW1d/abandon-on-cancel-0
async def test_tmpw1d_abandon_on_cancel():
    server = HangingHttpServer()
    port = await server.start()
    try:
        # A token, since the client refuses Basic auth over the plain HTTP that the server speaks.
        plugin = AblyHttpPlugin(client_options={
            'token': 'a-token', 'endpoint': 'localhost', 'tls': False, 'port': port,
            'fallback_hosts': ['localhost'], 'http_request_timeout_seconds': 60,
        })
        activities = configured_activities(plugin)

        context = activity_context()
        pending = asyncio.ensure_future(context.run(
            activities['ably.channel.publish'], {'channel': 'chat', 'messages': [{'name': 'e'}]}))
        await wall_clock_poll_until(lambda: server.requests == 1)
        context.cancel()
        with pytest.raises(BaseException) as raised:
            await asyncio.wait_for(pending, timeout=5)

        # Temporal's Python SDK reports a cancelled activity by its raising asyncio.CancelledError.
        assert isinstance(raised.value, asyncio.CancelledError)
        await wall_clock_poll_until(lambda: server.open_requests == 0)
        assert server.requests == 1  # no fallback host was tried
        assert server.open_requests == 0  # the request was abandoned
        await plugin.client.close()
    finally:
        await server.close()


# UTS: temporal/unit/TMPRA1b/invalid-relay-options-0
def test_tmpra1b_invalid_relay_options():
    pool = FakePool()
    for options in [
        {'adapters': {'events': publish_per_event()}},
        # A dict has a get() method in Python, so a pool without one is a plain object here.
        {'pool': object(), 'adapters': {'events': publish_per_event()}},
        {'pool': pool},
        {'pool': pool, 'adapters': []},
        {'pool': pool, 'adapters': {'events': 'publishPerEvent'}},
    ]:
        with pytest.raises(TypeError):
            AblyRelayPlugin(**options)

    plugin = AblyRelayPlugin(pool=pool, adapters={'events': publish_per_event()})

    assert list(configured_activities(plugin)) == ['ably.relay.route']
    assert plugin.name() == 'AblyRelayPlugin'
