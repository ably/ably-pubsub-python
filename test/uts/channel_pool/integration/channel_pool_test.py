"""Derived from uts/channel_pool/integration/channel_pool_test.md in ably/specification.

Spec points: RCP5f, RCP8b, RCP8f, RCP9a

The tests use the public factory, `create_realtime_channel_pool`. The specification's protocol variants
apply to the two tests that publish.
"""

import asyncio

from ably.pubsub.server import create_realtime_channel_pool
from ably.pubsub.types.message import Message, MessageAction
from test.uts.channel_pool.helpers.pool_harness import expect_ably_error
from test.uts.helpers.client import sandbox_realtime_client, wall_clock_poll_until
from test.uts.helpers.sandbox import SANDBOX_ENDPOINT, extract_key_name, random_id


def sandbox_pool(key, use_binary_protocol=False, size=2):
    return create_realtime_channel_pool(
        {'key': key, 'endpoint': SANDBOX_ENDPOINT, 'use_binary_protocol': use_binary_protocol},
        size=size,
    )


# UTS: channel_pool/integration/RCP9a/ordered-transient-publish-0
async def test_rcp9a_ordered_transient_publish(realtime_sandbox, use_binary_protocol):
    channel_name = 'pool-order-' + random_id()
    pool = sandbox_pool(realtime_sandbox.key_str, use_binary_protocol)
    try:
        await pool.open()

        subscriber = sandbox_realtime_client(realtime_sandbox.key_str, use_binary_protocol=use_binary_protocol)
        sub_channel = subscriber.channels.get(channel_name)
        received = []

        def on_message(message):
            received.append(message.data)

        await sub_channel.subscribe(on_message)

        first = pool.get(channel_name)
        second = pool.get(channel_name)
        # Started in order without awaiting each, as the specification's un-awaited publishes are
        published = [asyncio.ensure_future((first if i % 2 == 0 else second).publish('chunk', f'm{i}'))
                     for i in range(10)]
        await asyncio.gather(*published)

        await wall_clock_poll_until(lambda: len(received) == 10, description='all ten messages to arrive')

        first.release()
        second.release()
    finally:
        await pool.close()

    assert received == [f'm{i}' for i in range(10)]


# UTS: channel_pool/integration/RCP8b/mutate-and-read-back-0
async def test_rcp8b_mutate_and_read_back(realtime_sandbox, use_binary_protocol):
    channel_name = 'mutable:pool-mutate-' + random_id()
    pool = sandbox_pool(realtime_sandbox.key_str, use_binary_protocol)
    try:
        await pool.open()
        channel = pool.get(channel_name)

        result = await channel.publish('reply', 'Hel')
        serial = result.serials[0]
        await channel.append_message(Message(serial=serial, data='lo'))
        update = await channel.update_message(Message(serial=serial, data='Hello world'))

        async def updated_message():
            message = await channel.get_message(serial)
            if message.version is not None and message.version.serial == update.version_serial:
                return message
            return None

        message = await wall_clock_poll_until(updated_message, description='the update to be readable')

        channel.release()
    finally:
        await pool.close()

    assert serial is not None
    assert message.serial == serial
    assert message.data == 'Hello world'
    assert message.action == MessageAction.MESSAGE_UPDATE


# UTS: channel_pool/integration/RCP5f/invalid-key-0
async def test_rcp5f_invalid_key(realtime_sandbox):
    key_name = extract_key_name(realtime_sandbox.key_str)
    pool = sandbox_pool(key_name + ':invalid-secret')

    error = await expect_ably_error(pool.open())
    publish_error = await expect_ably_error(pool.get('pool-invalid-' + random_id()).publish('e', 'd'))

    assert error.status_code == 401
    assert 40100 <= error.code < 40200
    assert publish_error.code == 80017
