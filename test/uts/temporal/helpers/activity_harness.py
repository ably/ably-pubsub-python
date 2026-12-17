"""The activity harness of the Temporal UTS (``uts/temporal/helpers/activity_harness.md``).

The Ably activities run in a ``temporalio.testing.ActivityEnvironment``, whose info the test sets, with a
REST client whose HTTP a ``MockHttpClient`` serves.
"""

import asyncio
import dataclasses
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from temporalio import activity
from temporalio.testing import ActivityEnvironment

from test.uts.helpers.client import rest_client
from test.uts.helpers.mock_http import MockHttpClient

# The attributes every LogRecord has, which are not a log line's attributes.
_RECORD_ATTRIBUTES = set(vars(logging.makeLogRecord({}))) | {'message', 'asctime', 'temporal_activity',
                                                              'taskName'}


@dataclass
class LogLine:
    level: str
    message: str
    attributes: dict[str, Any]


def mock_ably(handler, clock=None, **options):
    """A REST client whose HTTP calls `handler` serves, and the list of requests it records.

    The client uses the JSON protocol unless the test passes ``use_binary_protocol``.
    """
    mock = MockHttpClient(on_request=handler)
    options.setdefault('use_binary_protocol', False)
    client = rest_client(mock, clock=clock, **options)
    return client, mock.captured_requests


def _json_round_trip(value):
    return json.loads(json.dumps(value))


class _LogCapture(logging.Handler):
    def __init__(self, lines):
        super().__init__(logging.DEBUG)
        self.__lines = lines

    def emit(self, record):
        level = {'WARNING': 'WARN'}.get(record.levelname, record.levelname)
        attributes = {key: value for key, value in vars(record).items() if key not in _RECORD_ATTRIBUTES}
        self.__lines.append(LogLine(level, record.getMessage(), attributes))


@dataclass
class ActivityContext:
    """The context the activity runs in, with what the test observes of it."""

    env: ActivityEnvironment
    clock: Any = None
    heartbeats: list = field(default_factory=list)
    log: list = field(default_factory=list)

    def cancel(self):
        self.env.cancel()

    async def run(self, activity_fn, input=None):
        """Runs `activity_fn` with `input`, after the JSON round trip of the payload converter, and returns
        its result after the same round trip."""
        handler = _LogCapture(self.log)
        logger = activity.logger.logger
        previous_level = logger.level
        logger.addHandler(handler)
        logger.setLevel(logging.DEBUG)
        activity.logger.activity_info_on_message = False
        try:
            result = await self.env.run(activity_fn, _json_round_trip(input))
        finally:
            logger.removeHandler(handler)
            logger.setLevel(previous_level)
            activity.logger.activity_info_on_message = True
        return _json_round_trip(result)


def activity_context(clock=None, attempt=1, is_local=False, heartbeat_timeout_ms=None,
                     start_to_close_timeout_ms=30_000, schedule_to_close_timeout_ms=None,
                     scheduled_timestamp_ms=None):
    """An activity context with the activity info of the harness. Its times are on `clock`, if given."""
    env = ActivityEnvironment()
    if scheduled_timestamp_ms is None:
        now = datetime.now(timezone.utc).timestamp() * 1000
        scheduled_timestamp_ms = clock.now_ms() if clock is not None else now
    scheduled = datetime.fromtimestamp(scheduled_timestamp_ms / 1000, timezone.utc)
    env.info = dataclasses.replace(
        env.info,
        attempt=attempt,
        is_local=is_local,
        heartbeat_timeout=timedelta(milliseconds=heartbeat_timeout_ms) if heartbeat_timeout_ms else None,
        start_to_close_timeout=timedelta(milliseconds=start_to_close_timeout_ms),
        schedule_to_close_timeout=(timedelta(milliseconds=schedule_to_close_timeout_ms)
                                   if schedule_to_close_timeout_ms else None),
        scheduled_time=scheduled,
        current_attempt_scheduled_time=scheduled,
    )
    context = ActivityContext(env, clock)
    env.on_heartbeat = lambda *details: context.heartbeats.append(
        clock.now_ms() if clock is not None else asyncio.get_running_loop().time() * 1000)
    return context


async def run_activity(activity_fn, input=None, **info):
    """Runs `activity_fn` with `input` in a new activity context, as `run_activity` in the harness."""
    return await activity_context(**info).run(activity_fn, input)
