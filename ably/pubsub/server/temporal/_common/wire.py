"""How values cross the activity boundary (TMPA4, TMPB).

Temporal's default payload converter is JSON-based, and JSON cannot represent binary data, so binary
data crosses the boundary as Ably's JSON protocol carries it:

- The ``data`` of a message, presence message or annotation is a base64 string, with ``base64``
  appended to its ``encoding`` (RSL4d1). The worker passes it to Ably, and the workflow decodes it back
  to ``bytes``.
- The ``bytes`` of a LiveObjects value is a base64 string.

Workflow code rejects binary data anywhere else in an activity's input, and the worker returns binary
data anywhere else in a result as a base64 string.

Every function here returns a copy, and never modifies the value passed in (TMPB8).
"""

from __future__ import annotations

import base64
from collections.abc import Callable, Mapping
from typing import Any

BINARY_TYPES = (bytes, bytearray, memoryview)

BinaryHandler = Callable[[bytes, str], Any]
"""Handles a binary value found by :func:`to_wire_value`, given its bytes and where it is, such as
``messages[0].data.image``, and returns the value to replace it with."""


def is_binary(value: Any) -> bool:
    return isinstance(value, BINARY_TYPES)


def bytes_to_base64(value: bytes | bytearray | memoryview) -> str:
    return base64.b64encode(bytes(value)).decode('ascii')


def base64_to_bytes(value: str) -> bytes:
    return base64.b64decode(value)


def to_wire_value(value: Any, on_binary: BinaryHandler, path: str = '') -> Any:
    """Returns a copy of ``value`` in which every binary value is replaced by the result of
    ``on_binary``, every mapping is copied to a dict and every list or tuple to a list."""
    if is_binary(value):
        return on_binary(bytes(value), path)
    if isinstance(value, Mapping):
        return {
            key: to_wire_value(item, on_binary, f'{path}.{key}' if path else str(key))
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [to_wire_value(item, on_binary, f'{path}[{index}]') for index, item in enumerate(value)]
    return value


def encode_binary_data(message: Any) -> Any:
    """Returns ``message`` with binary ``data`` encoded as base64, and ``base64`` appended to its
    ``encoding`` (TMPB2a). Anything else is returned as it is."""
    if not isinstance(message, Mapping) or not is_binary(message.get('data')):
        return message
    encoding = message.get('encoding')
    return {
        **message,
        'data': bytes_to_base64(message['data']),
        'encoding': f'{encoding}/base64' if isinstance(encoding, str) and encoding else 'base64',
    }


def decode_binary_data(message: Any) -> Any:
    """Reverses :func:`encode_binary_data` (TMPB5): returns ``message`` with string ``data`` whose last
    ``encoding`` is ``base64`` decoded to ``bytes``, and that encoding removed. When no encoding remains,
    ``encoding`` is ``None``. Anything else is returned as it is."""
    if not isinstance(message, Mapping):
        return message
    data = message.get('data')
    encoding = message.get('encoding')
    if not isinstance(data, str) or not isinstance(encoding, str):
        return message
    encodings = encoding.split('/')
    if encodings[-1] != 'base64':
        return message
    remaining = '/'.join(encodings[:-1])
    return {**message, 'data': base64_to_bytes(data), 'encoding': remaining or None}


def decode_page_data(page: Any) -> Any:
    """Applies :func:`decode_binary_data` to each item of a wire page."""
    if isinstance(page, Mapping) and isinstance(page.get('items'), list):
        return {**page, 'items': [decode_binary_data(item) for item in page['items']]}
    return page


def map_operation_bytes(operation: Any, convert: Callable[[Any], Any]) -> Any:
    """Returns a LiveObjects operation with ``convert`` applied to the ``bytes`` of each value it
    publishes: the ``value`` of a ``mapSet``, and the ``data`` of each entry of a ``mapCreate`` (TMPB3)."""
    if not isinstance(operation, Mapping):
        return operation
    result = dict(operation)
    map_set = operation.get('mapSet')
    if isinstance(map_set, Mapping):
        value = map_set.get('value')
        if isinstance(value, Mapping) and value.get('bytes') is not None:
            result['mapSet'] = {**map_set, 'value': {**value, 'bytes': convert(value['bytes'])}}
    map_create = operation.get('mapCreate')
    if isinstance(map_create, Mapping) and isinstance(map_create.get('entries'), Mapping):
        entries = {}
        for key, entry in map_create['entries'].items():
            data = entry.get('data') if isinstance(entry, Mapping) else None
            if isinstance(data, Mapping) and data.get('bytes') is not None:
                entry = {**entry, 'data': {**data, 'bytes': convert(data['bytes'])}}
            entries[key] = entry
        result['mapCreate'] = {**map_create, 'entries': entries}
    return result


def map_full_object_bytes(node: Any, convert: Callable[[Any], Any]) -> Any:
    """Returns a full-format LiveObjects ``get()`` result with ``convert`` applied to the ``bytes`` of
    each value in it, at any depth (TMPB6)."""
    if not isinstance(node, Mapping):
        return node
    object_map = node.get('map')
    if isinstance(object_map, Mapping):
        entries = object_map.get('entries')
        if not isinstance(entries, Mapping):
            return node
        mapped = {
            key: {**entry, 'data': map_full_object_bytes(entry.get('data'), convert)}
            if isinstance(entry, Mapping) else entry
            for key, entry in entries.items()
        }
        return {**node, 'map': {**object_map, 'entries': mapped}}
    if 'counter' in node or node.get('bytes') is None:
        return node
    return {**node, 'bytes': convert(node['bytes'])}
