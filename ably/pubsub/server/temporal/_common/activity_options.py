"""The JSON form of activity options that the relay's workflows pass to each other (TMPR6c, TMPRW2).

``startAblyRelay`` passes its ``activityOptions`` to the relay workflow in the child workflow's input,
so the options cross a process boundary, and possibly a language boundary. They are written as the
TypeScript SDK's ``ActivityOptions`` serialise to JSON: camelCase fields, with each duration either a
number of milliseconds or a string such as ``"10 seconds"``, and the retry policy under ``retry``. A
relay workflow in any language reads that form.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import timedelta
from typing import Any

from temporalio.common import RetryPolicy

_DURATION_FIELDS = {
    'start_to_close_timeout': 'startToCloseTimeout',
    'schedule_to_close_timeout': 'scheduleToCloseTimeout',
    'schedule_to_start_timeout': 'scheduleToStartTimeout',
    'heartbeat_timeout': 'heartbeatTimeout',
}

_RETRY_DURATION_FIELDS = {'initial_interval': 'initialInterval', 'maximum_interval': 'maximumInterval'}

_UNIT_MS = {
    'ms': 1, 'msec': 1, 'msecs': 1, 'millisecond': 1, 'milliseconds': 1,
    's': 1000, 'sec': 1000, 'secs': 1000, 'second': 1000, 'seconds': 1000,
    'm': 60_000, 'min': 60_000, 'mins': 60_000, 'minute': 60_000, 'minutes': 60_000,
    'h': 3_600_000, 'hr': 3_600_000, 'hrs': 3_600_000, 'hour': 3_600_000, 'hours': 3_600_000,
    'd': 86_400_000, 'day': 86_400_000, 'days': 86_400_000,
}

_DURATION_PATTERN = re.compile(r'^\s*(-?\d+(?:\.\d+)?)\s*([a-zA-Z]*)\s*$')


def duration_ms(value: Any) -> float | None:
    """Reads a duration in the TypeScript SDK's form: a number of milliseconds, or a string such as
    ``"10 seconds"``, ``"1h"`` or ``"500"``. Returns ``None`` for anything else."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, timedelta):
        return value.total_seconds() * 1000
    if isinstance(value, str):
        match = _DURATION_PATTERN.match(value)
        if match is None:
            return None
        unit = match.group(2).lower() or 'ms'
        if unit not in _UNIT_MS:
            return None
        return float(match.group(1)) * _UNIT_MS[unit]
    return None


def _timedelta(value: Any) -> timedelta | None:
    ms = duration_ms(value)
    return None if ms is None else timedelta(milliseconds=ms)


def to_wire(config: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """Writes a Python ``ActivityConfig`` in the JSON form, with durations in milliseconds."""
    if config is None:
        return None
    wire: dict[str, Any] = {}
    for name, wire_name in _DURATION_FIELDS.items():
        value = config.get(name)
        if value is not None:
            wire[wire_name] = round(value.total_seconds() * 1000)
    if config.get('task_queue') is not None:
        wire['taskQueue'] = config['task_queue']
    retry = config.get('retry_policy')
    if retry is not None:
        wire['retry'] = _retry_to_wire(retry)
    return wire


def _retry_to_wire(retry: RetryPolicy) -> dict[str, Any]:
    wire: dict[str, Any] = {}
    for name, wire_name in _RETRY_DURATION_FIELDS.items():
        value = getattr(retry, name)
        if value is not None:
            wire[wire_name] = round(value.total_seconds() * 1000)
    wire['backoffCoefficient'] = retry.backoff_coefficient
    # Written even when 0, which means no limit, so that it replaces the relay's default.
    wire['maximumAttempts'] = retry.maximum_attempts
    if retry.non_retryable_error_types:
        wire['nonRetryableErrorTypes'] = list(retry.non_retryable_error_types)
    return wire


def retry_from_wire(wire: Mapping[str, Any]) -> RetryPolicy:
    """Reads a retry policy in the JSON form. Fields that are absent keep Temporal's defaults."""
    kwargs: dict[str, Any] = {}
    for name, wire_name in _RETRY_DURATION_FIELDS.items():
        value = _timedelta(wire.get(wire_name))
        if value is not None:
            kwargs[name] = value
    if isinstance(wire.get('backoffCoefficient'), (int, float)):
        kwargs['backoff_coefficient'] = float(wire['backoffCoefficient'])
    if isinstance(wire.get('maximumAttempts'), int):
        kwargs['maximum_attempts'] = wire['maximumAttempts']
    if isinstance(wire.get('nonRetryableErrorTypes'), list):
        kwargs['non_retryable_error_types'] = list(wire['nonRetryableErrorTypes'])
    return RetryPolicy(**kwargs)


def from_wire(wire: Mapping[str, Any] | None) -> dict[str, Any]:
    """Reads activity options in the JSON form as keyword arguments of ``workflow.execute_activity``,
    except ``retry``, which is returned as it is for the caller to merge (TMPRW2)."""
    if not wire:
        return {}
    config: dict[str, Any] = {}
    for name, wire_name in _DURATION_FIELDS.items():
        value = _timedelta(wire.get(wire_name))
        if value is not None:
            config[name] = value
    if isinstance(wire.get('taskQueue'), str):
        config['task_queue'] = wire['taskQueue']
    return config
