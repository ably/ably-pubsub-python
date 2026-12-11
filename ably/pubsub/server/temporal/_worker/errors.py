"""Converts the REST client's errors into the failures of the Ably activities (TMPW4)."""

from __future__ import annotations

import math
from typing import Any

from temporalio.exceptions import ApplicationError

from ably.pubsub.server.temporal._common.errors import ABLY_ERROR_TYPE, AblyErrorDetails

TOKEN_CALLBACK_ERROR_CODE = 40170
"""The code of the error the REST client reports when its ``auth_url`` or ``auth_callback`` fails."""


def _is_ably_error(err: BaseException) -> bool:
    """Whether ``err`` is an Ably error: one with a numeric ``code`` and a string ``message`` (TMPW4c).

    The check is structural, because the error may come from another copy of the SDK. An
    ``AblyException`` may also have no code at all, which it reports as ``None``.
    """
    code = getattr(err, 'code', None)
    message = getattr(err, 'message', None)
    if not isinstance(message, str):
        return False
    if code is None:
        return hasattr(err, 'status_code')
    return isinstance(code, (int, float)) and not isinstance(code, bool)


def _is_retryable(code: int | None, status_code: int | None) -> bool:
    """Whether a failed request is likely to succeed if retried (TMPW4a)."""
    return (status_code is None or status_code >= 500 or status_code in (408, 429)
            or code == TOKEN_CALLBACK_ERROR_CODE)


def to_activity_failure(err: BaseException) -> BaseException:
    """Converts an error raised by the REST client into the error that an Ably activity fails with.

    An Ably error becomes an ``ApplicationError`` of type ``AblyError``, with the error's fields as an
    ``AblyErrorDetails`` in ``details[0]``. It is non-retryable unless the error is likely to be transient.
    Any other error is returned unchanged, and Temporal retries the activity per its retry policy.

    Raise the result ``from err``, so that the original error is recorded as the failure's cause.
    """
    if not _is_ably_error(err):
        return err
    raw_code: Any = getattr(err, 'code', None)
    code = int(raw_code) if isinstance(raw_code, (int, float)) and math.isfinite(raw_code) else None
    raw_status: Any = getattr(err, 'status_code', None)
    is_status = isinstance(raw_status, int) and not isinstance(raw_status, bool) and raw_status > 0
    status_code = raw_status if is_status else None
    message: str = err.message  # type: ignore[attr-defined]
    details: AblyErrorDetails = {'code': code, 'message': message}
    if status_code is not None:
        details['statusCode'] = status_code
    for field in ('href', 'remediation'):
        value = getattr(err, field, None)
        if isinstance(value, str):
            details[field] = value  # type: ignore[literal-required]
    detail = getattr(err, 'detail', None)
    if isinstance(detail, dict):
        details['detail'] = detail
    return ApplicationError(message, details, type=ABLY_ERROR_TYPE,
                            non_retryable=not _is_retryable(code, status_code))
