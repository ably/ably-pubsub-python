"""Derived from uts/temporal/unit/worker_failures.md in ably/specification.

Spec points: TMPF1, TMPF2a, TMPF2b, TMPW4a, TMPW4b, TMPW4d, TMPW5, TMPW6

The activities run in an activity context with a REST client whose HTTP is mocked. The client uses Basic
auth, so that a 401 is not retried with a new token.
"""

import asyncio

import pytest
from temporalio.exceptions import ApplicationError

from ably.pubsub.server.temporal import create_activities
from test.uts.helpers.client import poll_until, rest_client
from test.uts.helpers.clock import FakeClock
from test.uts.helpers.deviations import deviation
from test.uts.helpers.mock_http import MockHttpClient
from test.uts.temporal.helpers.activity_harness import activity_context, mock_ably, run_activity


def error_response(status_code, code, message):
    return lambda req: req.respond_with(
        status_code, {'error': {'code': code, 'statusCode': status_code, 'message': message}})


async def failure_of(activity_fn, input, **info):
    with pytest.raises(BaseException) as raised:
        await run_activity(activity_fn, input, **info)
    return raised.value


# UTS: temporal/unit/TMPW4b/client-error-non-retryable-0
async def test_tmpw4b_client_error_non_retryable():
    client, _requests = mock_ably(error_response(401, 40160, 'Not permitted'))
    activities = create_activities(client)

    failure = await failure_of(activities['ably.channel.status'], {'channel': 'chat'})

    assert isinstance(failure, ApplicationError)
    assert failure.type == 'AblyError'
    assert failure.message == 'Not permitted'
    assert failure.non_retryable is True
    assert failure.details[0]['code'] == 40160
    assert failure.details[0]['statusCode'] == 401
    assert failure.details[0]['message'] == 'Not permitted'


# UTS: temporal/unit/TMPW4a/retryable-statuses-0
async def test_tmpw4a_retryable_statuses():
    for status_code, code in [[500, 50000], [503, 50003], [408, 40800], [429, 42910]]:
        # Every host, the fallbacks included, responds the same.
        client, _requests = mock_ably(error_response(status_code, code, 'x'))
        failure = await failure_of(create_activities(client)['ably.channel.status'], {'channel': 'chat'})
        assert isinstance(failure, ApplicationError)
        assert failure.type == 'AblyError'
        assert failure.non_retryable is False
        assert failure.details[0]['statusCode'] == status_code


# UTS: temporal/unit/TMPW4a/auth-callback-retryable-1
async def test_tmpw4a_auth_callback_retryable():
    async def auth_callback(_params):
        # ably-python's auth_callback raises where ably-js's calls back with an error.
        raise Exception('auth server unreachable')

    client, _requests = mock_ably(lambda req: req.respond_with(200, {}), auth_callback=auth_callback)
    activities = create_activities(client)

    failure = await failure_of(activities['ably.channel.status'], {'channel': 'chat'})

    assert isinstance(failure, ApplicationError)
    assert failure.type == 'AblyError'
    assert failure.details[0]['code'] == 40170
    assert failure.non_retryable is False


# UTS: temporal/unit/TMPF2a/null-code-0
# The Python REST client reports a response without an Ably error as code `status * 100` (50200), so the
# details have that code rather than null. See test/uts/deviations.md.
@deviation
async def test_tmpf2a_null_code():
    client, _requests = mock_ably(
        lambda req: req.respond_with(502, '<html>Bad Gateway</html>', {'Content-Type': 'text/html'}),
        fallback_hosts=[])
    activities = create_activities(client)

    failure = await failure_of(activities['ably.time'], None)

    assert isinstance(failure, ApplicationError)
    assert failure.type == 'AblyError'
    assert failure.details[0]['code'] is None
    assert failure.details[0]['statusCode'] == 502
    assert failure.non_retryable is False


# UTS: temporal/unit/TMPW4d/network-failure-0
async def test_tmpw4d_network_failure():
    mock_http = MockHttpClient(on_request=lambda req: req.respond_with(200, [1]))
    mock_http.on_connection_attempt = lambda conn: conn.respond_with_refused()
    client = rest_client(mock_http, use_binary_protocol=False)
    activities = create_activities(client)

    failure = await failure_of(activities['ably.time'], None)

    assert (not isinstance(failure, ApplicationError)
            or (failure.type == 'AblyError' and failure.non_retryable is False))


# UTS: temporal/unit/TMPW5/heartbeat-half-timeout-0
async def test_tmpw5_heartbeat_half_timeout():
    clock = FakeClock()
    held = []
    client, _requests = mock_ably(held.append, clock=clock)
    activities = create_activities(client)

    with_timeout_context = activity_context(clock=clock, heartbeat_timeout_ms=1000)
    pending = asyncio.ensure_future(with_timeout_context.run(activities['ably.time'], None))
    await poll_until(lambda: len(held) == 1)
    await clock.advance(2100)
    held[0].respond_with(200, [1])
    await pending
    with_timeout = len(with_timeout_context.heartbeats)

    without_timeout_context = activity_context(clock=clock, heartbeat_timeout_ms=None)
    pending = asyncio.ensure_future(without_timeout_context.run(activities['ably.time'], None))
    await poll_until(lambda: len(held) == 2)
    await clock.advance(2100)
    held[1].respond_with(200, [1])
    await pending

    assert with_timeout == 4  # at 500, 1000, 1500 and 2000 ms
    # Each activity has a context of its own here, so the second's heartbeats are counted apart.
    assert len(without_timeout_context.heartbeats) == 0


# UTS: temporal/unit/TMPW6/cancelled-not-ably-error-0
async def test_tmpw6_cancelled_not_ably_error():
    held = []
    fail_all = False

    def fail(req):
        req.respond_with(500, {'error': {'code': 50000, 'statusCode': 500, 'message': 'x'}})

    def handler(req):
        if fail_all:
            fail(req)
        else:
            held.append(req)

    client, _requests = mock_ably(handler)
    activities = create_activities(client)

    context = activity_context()
    pending = asyncio.ensure_future(context.run(activities['ably.channel.status'], {'channel': 'chat'}))
    await poll_until(lambda: len(held) == 1)
    context.cancel()
    fail_all = True
    fail(held[0])
    with pytest.raises(BaseException) as raised:
        await pending
    failure = raised.value

    # Temporal's Python SDK reports a cancelled activity by its raising asyncio.CancelledError.
    assert isinstance(failure, asyncio.CancelledError)
    assert getattr(failure, 'type', None) != 'AblyError'
