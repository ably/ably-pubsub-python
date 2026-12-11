"""Ably failures: the Temporal application errors that carry an Ably error across a boundary (TMPF)."""

from __future__ import annotations

from typing import Any, TypedDict

from temporalio.exceptions import ApplicationError

ABLY_ERROR_TYPE = 'AblyError'
"""The ``type`` of the ``ApplicationError`` that an Ably activity fails with when the Ably HTTP client
returns an error (TMPF1a). It can be listed in a retry policy's ``non_retryable_error_types`` to stop
Temporal from retrying any failed Ably request."""

# A cyclic cause chain must not loop forever (TMPF4d).
_MAX_CAUSE_DEPTH = 32


class _AblyErrorDetailsRequired(TypedDict):
    code: int | None
    message: str


class AblyErrorDetails(_AblyErrorDetailsRequired, total=False):
    """The details of an Ably error, carried as the first detail of an Ably failure (TMPF2).

    The keys are the activity contract's, so they are camelCase: an Ably failure raised by a worker in
    one language is read by workflow code in another.
    """

    statusCode: int  # noqa: N815 - a field of the cross-language contract (TMP3c)
    href: str
    remediation: str
    detail: dict[str, str]


def get_ably_error_details(error: BaseException | None) -> AblyErrorDetails | None:
    """Returns the details of the Ably error that caused an operation to fail (TMPF4).

    When an Ably operation fails in workflow code, the error raised is the Temporal ``ActivityError``
    for the activity that ran it, with an ``ApplicationError`` of type :data:`ABLY_ERROR_TYPE` as its
    cause. This follows the ``__cause__`` chain of ``error`` and returns the details of the first such
    failure, or ``None`` if there is none or its details are malformed.
    """
    current: Any = error
    for _ in range(_MAX_CAUSE_DEPTH):
        if current is None:
            return None
        if isinstance(current, ApplicationError) and current.type == ABLY_ERROR_TYPE:
            details = current.details[0] if current.details else None
            return details if _is_ably_error_details(details) else None
        current = getattr(current, '__cause__', None)
    return None


def _is_ably_error_details(value: Any) -> bool:
    if not isinstance(value, dict):
        return False
    code = value.get('code', _MISSING)
    code_ok = code is None or (isinstance(code, int) and not isinstance(code, bool))
    return code_ok and isinstance(value.get('message'), str)


_MISSING = object()
