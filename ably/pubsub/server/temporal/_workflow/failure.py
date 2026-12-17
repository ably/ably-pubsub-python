"""Failures raised in workflow code for errors the workflow side detects itself (TMPF3)."""

from __future__ import annotations

from temporalio.exceptions import ApplicationError

from ably.pubsub.server.temporal._common.errors import ABLY_ERROR_TYPE


def ably_failure(message: str, code: int, status_code: int, remediation: str) -> ApplicationError:
    """Creates the failure to raise for an error detected in workflow code, before any activity runs.

    It has the shape of the failure an Ably activity fails with, so ``get_ably_error_details`` finds its
    details. Raising an ``ApplicationError`` fails the workflow; any other error would fail the workflow
    task instead, which Temporal retries without end (TMPF3d).
    """
    return ApplicationError(
        message,
        {
            'code': code,
            'statusCode': status_code,
            'message': message,
            'remediation': remediation,
            'href': f'https://help.ably.io/error/{code}',
        },
        type=ABLY_ERROR_TYPE,
        non_retryable=True,
    )


def invalid_argument(message: str, remediation: str) -> ApplicationError:
    """An invalid-argument failure (TMPF3a)."""
    return ably_failure(message, 40003, 400, remediation)
