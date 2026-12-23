"""A received patch operation is checked as the constructor checks one when it is sent again."""

import pytest

from ably.pubsub.types.messagepatch import MessagePatchDataOperation, MessagePatches
from ably.pubsub.util.exceptions import AblyException


def received(*ops):
    return MessagePatches.from_dict({'data': list(ops)})


@pytest.mark.parametrize('op', [
    {'op': 'move', 'path': '/a', 'data': '/b'},  # MPD3f4: kept on receipt (MPD4)
    {'op': 'append', 'path': '/count', 'data': '1', 'encoding': 'json'},  # MPD3f2: decodes to a number
    {'op': 'remove', 'path': '/a', 'data': 'x'},  # MPD3f3
    {'op': 'set', 'path': '/a', 'data': 'AQI=', 'encoding': 'base64/cipher'},  # MPD3b: not decoded
])
def test_received_operation_the_constructor_refuses_is_kept_and_not_sent(op):
    patches = received(op)

    assert len(patches.data) == 1
    assert patches.data[0].op == op['op']

    with pytest.raises(AblyException) as excinfo:
        patches.as_dict()
    assert excinfo.value.code == 40039
    assert excinfo.value.status_code == 400


def test_received_operations_the_constructor_accepts_are_sent_as_received():
    wire = [
        {'op': 'set', 'path': '/a', 'data': '{"b":1}', 'encoding': 'json'},
        {'op': 'set', 'path': '/n', 'data': 'null', 'encoding': 'json'},
        {'op': 'append', 'path': '/text', 'data': 'lo'},
        {'op': 'append', 'data': 'AQI=', 'encoding': 'base64'},
        {'op': 'remove', 'path': '/old'},
    ]

    assert received(*wire).as_dict()['data'] == wire


def test_received_operation_is_checked_as_the_constructor_checks_it():
    with pytest.raises(AblyException) as constructed:
        MessagePatchDataOperation('move', path='/a', data='/b')
    with pytest.raises(AblyException) as sent:
        received({'op': 'move', 'path': '/a', 'data': '/b'}).as_dict()

    assert sent.value.message == constructed.value.message
