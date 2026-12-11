"""Derived from uts/channel_pool/unit/pool_logging.md in ably/specification.

Spec points: RCP12a, RCP12c

ably-python has no `logLevel` or `logHandler` client option: its clients log through the standard `logging`
module, to the `ably.pubsub` logger and those beneath it. RCP12a is met by the pool logging there too, so the
specification's `logLevel: <most verbose>` and `logHandler` are pytest's `caplog` at DEBUG on `ably.pubsub`.

The pool clients themselves log the key and the connection key at DEBUG, which the specification foresees.
The test is therefore taken twice: on the pool's own lines, which pass, and on every line, as the
specification writes it, which is gated. See "The realtime client logs its credentials at DEBUG" in
deviations.md.
"""

import logging

from ably.pubsub.types.connectionstate import ConnectionState
from test.uts.channel_pool.helpers.pool_harness import fail_client, setup_pool
from test.uts.helpers.client import await_connection_state
from test.uts.helpers.clock import FakeClock
from test.uts.helpers.deviations import deviation

POOL_LOGGER = 'ably.pubsub.realtime.channelpool'
SECRETS = ['keySecret', 'appId.keyId:keySecret', 'connection-key-0', 'connection-key-1']


async def drive_pool_through_logged_events(caplog):
    caplog.set_level(logging.DEBUG, logger='ably.pubsub')
    clock = FakeClock()
    harness = setup_pool(size=2, failed_retry_timeout_seconds=1, clock=clock)

    await harness.pool.open()
    channel = harness.pool.get('chat')
    await channel.publish('e', '1')
    await fail_client(harness, 0)
    await fail_client(harness, 1)
    harness.reject.clear()
    await clock.advance(1000)
    await await_connection_state(harness.clients[0], ConnectionState.CONNECTED)
    await await_connection_state(harness.clients[1], ConnectionState.CONNECTED)
    await channel.publish('e', '2')
    channel.release()
    await harness.pool.close()


def assert_no_secrets(records):
    assert len(records) > 0
    for record in records:
        line = record.getMessage()
        for secret in SECRETS:
            assert secret not in line, f'{record.name} logged {secret!r}: {line}'


# UTS: channel_pool/unit/RCP12c/no-credentials-in-logs-0
async def test_rcp12c_no_credentials_in_logs(caplog):
    await drive_pool_through_logged_events(caplog)

    # RCP12a: the pool logs to the logger hierarchy its clients log to. The assertions are restricted to the
    # pool's own lines, as the specification allows where the client leaks its credentials itself
    assert_no_secrets([record for record in caplog.records if record.name == POOL_LOGGER])


# UTS: channel_pool/unit/RCP12c/no-credentials-in-logs-0
@deviation
async def test_rcp12c_no_credentials_in_any_log_line(caplog):
    await drive_pool_through_logged_events(caplog)

    assert_no_secrets(caplog.records)
