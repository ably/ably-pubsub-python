"""Derived from uts/temporal/unit/failures.md in ably/specification.

Spec points: TMPF1a, TMPF4, TMPF4a, TMPF4b, TMPF4c, TMPF4d, TMPF4e

Pure: constructs Temporal failures directly. Python chains errors with ``__cause__``, which is what
``ActivityError.cause`` and ``WorkflowFailureError.cause`` read, so a cause is set with ``raise ... from``
semantics by assigning ``__cause__``.
"""

from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ActivityError, ApplicationError

import ably.pubsub.server.temporal as worker_side
import ably.pubsub.server.temporal.workflow as workflow_side
from ably.pubsub.server.temporal.workflow import get_ably_error_details

DETAILS = {'code': 40160, 'statusCode': 401, 'message': 'Not permitted',
           'href': 'https://help.ably.io/error/40160'}


def ably_application_failure(details):
    return ApplicationError(details['message'], details, type='AblyError', non_retryable=True)


def activity_failure(cause, activity_type='ably.channel.publish'):
    error = ActivityError('Activity task failed', scheduled_event_id=1, started_event_id=2, identity='test',
                          activity_type=activity_type, activity_id='1', retry_state=None)
    error.__cause__ = cause
    return error


# UTS: temporal/unit/TMPF1a/ably-error-type-0
def test_tmpf1a_ably_error_type():
    assert workflow_side.ABLY_ERROR_TYPE == 'AblyError'
    assert worker_side.ABLY_ERROR_TYPE == 'AblyError'
    assert callable(workflow_side.get_ably_error_details)
    assert callable(worker_side.get_ably_error_details)


# UTS: temporal/unit/TMPF4a/activity-failure-cause-0
def test_tmpf4a_activity_failure_cause():
    error = activity_failure(ably_application_failure(DETAILS))

    assert get_ably_error_details(error) == DETAILS


# UTS: temporal/unit/TMPF4a/direct-and-nested-1
def test_tmpf4a_direct_and_nested():
    direct = get_ably_error_details(ably_application_failure(DETAILS))
    nested = get_ably_error_details(
        WorkflowFailureError(cause=activity_failure(ably_application_failure(DETAILS))))

    assert direct == DETAILS
    assert nested == DETAILS


# UTS: temporal/unit/TMPF4b/malformed-details-0
def test_tmpf4b_malformed_details():
    cases = [
        [],
        [{'code': '40160', 'message': 'x'}],
        [{'code': 40160}],
        ['not an object'],
    ]
    results = [get_ably_error_details(ApplicationError('x', *details, type='AblyError')) for details in cases]
    null_code = get_ably_error_details(
        ApplicationError('x', {'code': None, 'message': 'Bad gateway'}, type='AblyError'))

    assert all(result is None for result in results)
    assert null_code == {'code': None, 'message': 'Bad gateway'}


# UTS: temporal/unit/TMPF4c/not-ably-error-0
def test_tmpf4c_not_ably_error():
    other_type = get_ably_error_details(
        activity_failure(ApplicationError('x', DETAILS, type='OtherError')))
    plain = get_ably_error_details(Exception('boom'))
    not_error = get_ably_error_details(None)

    assert other_type is None
    assert plain is None
    assert not_error is None


# UTS: temporal/unit/TMPF4d/cyclic-chain-0
def test_tmpf4d_cyclic_chain():
    a = Exception('a')
    b = Exception('b')
    a.__cause__ = b
    b.__cause__ = a

    assert get_ably_error_details(a) is None
