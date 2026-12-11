"""Argument checks made in workflow code, before an activity is scheduled (TMPF3).

An argument is checked here when passing it to the activity would make the worker's REST client raise
an error that is not an Ably error. The activity would raise that error as it is, and Temporal would
retry it without end.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ably.pubsub.server.temporal._common.wire import encode_binary_data
from ably.pubsub.server.temporal._workflow.failure import invalid_argument


def describe(value: Any) -> str:
    if value is None:
        return 'None'
    if isinstance(value, (list, tuple)):
        return 'a list'
    if isinstance(value, Mapping):
        return 'a dict'
    return f'a value of type {type(value).__name__}'


def is_object(value: Any) -> bool:
    """Whether ``value`` is a JSON object: a mapping, and not a list."""
    return isinstance(value, Mapping)


def serial_argument(method: str, serial_or_message: Any) -> Any:
    """Returns what to send for an argument that is a message serial or a message (TMPN4).

    A message with a serial is reduced to its serial, so that only the serial is recorded in the workflow
    history. A message without one is sent as it is, with binary data encoded, so that the activity fails
    with the REST client's own error.
    """
    if isinstance(serial_or_message, str):
        return serial_or_message
    if is_object(serial_or_message):
        serial = serial_or_message.get('serial')
        if isinstance(serial, str) and serial:
            return serial
        return encode_binary_data(serial_or_message)
    raise invalid_argument(
        f'{method}() expects a message serial or a message dict, but was called with '
        f'{describe(serial_or_message)}',
        'Pass the message received from history() or a subscription, which carries a serial, '
        'or its serial string.',
    )


def device_id_argument(method: str, device_id_or_details: Any) -> Any:
    """Returns what to send for an argument that is a push device ID or a device (TMPH3)."""
    if isinstance(device_id_or_details, str):
        return device_id_or_details
    if is_object(device_id_or_details):
        device_id = device_id_or_details.get('id')
        return device_id if isinstance(device_id, str) and device_id else device_id_or_details
    raise invalid_argument(
        f'{method}() expects a device ID or a device details dict, but was called with '
        f'{describe(device_id_or_details)}',
        'Pass the device ID string, or the device details returned by '
        'push.admin.device_registrations.save() or get().',
    )


def require_object(method: str, name: str, value: Any, remediation: str) -> None:
    if not is_object(value):
        raise invalid_argument(
            f'{method}() expects {name} to be a dict, but was called with {describe(value)}', remediation)


def require_string(method: str, name: str, value: Any) -> None:
    if not isinstance(value, str):
        raise invalid_argument(
            f'{method}() expects {name} to be a string, but was called with {describe(value)}',
            f'Pass {name} as a string.',
        )


def require_string_list(method: str, name: str, value: Any) -> None:
    if not isinstance(value, (list, tuple)) or not all(isinstance(item, str) for item in value):
        raise invalid_argument(
            f'{method}() expects {name} to be a list of strings, but was called with {describe(value)}',
            f'Pass {name} as a list of strings.',
        )
