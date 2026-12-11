"""The workflows of the Temporal integration tests.

They run in the workflow sandbox, as an application's would, through the plugins' workflow runner, so this
module imports only what workflow code may: ``temporalio`` and ``ably.pubsub.server.temporal.workflow``.
"""

from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.contrib.workflow_streams import WorkflowStream
from temporalio.exceptions import ActivityError, ApplicationError

from ably.pubsub.server.temporal.workflow import TemporalAblyHttpClient, get_ably_error_details, start_ably_relay

ably = TemporalAblyHttpClient()


@workflow.defn
class PublishWorkflow:
    """Publishes `messages` to `channel`, as a list, or one message named `name` if `messages` is None."""

    @workflow.run
    async def run(self, channel: str, messages: Any, name: str | None = None, data: Any = None) -> None:
        if messages is None:
            await ably.channels.get(channel).publish(name, data)
        else:
            await ably.channels.get(channel).publish(messages)


@workflow.defn
class BinaryRoundTripWorkflow:
    """Publishes binary data, and reads it back from history, which it compares inside the workflow."""

    @workflow.run
    async def run(self, channel_name: str, data_hex: str) -> dict:
        data = bytes.fromhex(data_hex)
        channel = ably.channels.get(channel_name)
        await channel.publish('bin', data)
        for _ in range(50):
            page = await channel.history()
            if len(page.items) == 1:
                received = page.items[0]['data']
                return {'is_bytes': isinstance(received, bytes), 'hex': bytes(received).hex()
                        if isinstance(received, (bytes, bytearray)) else None}
            await workflow.sleep(timedelta(milliseconds=200))
        raise ApplicationError('The message did not reach history', non_retryable=True)


@workflow.defn
class CaptureErrorWorkflow:
    """Publishes to `channel`, and returns a description of the error it fails with."""

    @workflow.run
    async def run(self, channel: str) -> dict | None:
        try:
            await ably.channels.get(channel).publish('e', 'x')
        except Exception as err:
            return {
                'is_activity_failure': isinstance(err, ActivityError),
                'details': get_ably_error_details(err),
                'non_retryable': err.cause.non_retryable if isinstance(err.cause, ApplicationError) else None,
            }
        return None


@workflow.defn
class RelaySourceWorkflow:
    """The source workflow of the relay test: it relays topic ``agent`` to a channel."""

    @workflow.init
    def __init__(self, channel_name: str) -> None:
        self.stream = WorkflowStream()

    @workflow.run
    async def run(self, channel_name: str) -> dict:
        relay = await start_ably_relay(self.stream, routes=[
            {'topics': ['agent'], 'adapter': 'events', 'channel': channel_name}])
        for i in range(3):
            self.stream.topic('agent').publish({'n': i})
        self.stream.topic('other').publish('not routed')
        return await relay.complete()
