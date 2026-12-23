"""Message patches: encoding them to send, decoding received ones, and applying them.

A patch changes part of a published message: data operations at JSON Pointer paths (``set``,
``append``, ``remove``), header operations, and operations Ably adds on the user claim and
privileged extras. A subscriber receives a ``message.patch`` and applies it to its own copy of the
message with :meth:`Message.apply_patch`, which gives the same result as Ably.
"""
import base64
import copy
import json
import re
from enum import Enum
from typing import Any, List, Optional, Union

from ably.pubsub.types.mixins import EncodeDataMixin
from ably.pubsub.util.exceptions import AblyException


class MessagePatchOp(str, Enum):
    """The operation of a ``MessagePatchDataOperation`` (MPD2a). A member equals its string, so
    ``MessagePatchOp.SET == 'set'``."""

    SET = 'set'
    APPEND = 'append'
    REMOVE = 'remove'

    def __str__(self):
        return self.value

    __format__ = str.__format__


SET = MessagePatchOp.SET
APPEND = MessagePatchOp.APPEND
REMOVE = MessagePatchOp.REMOVE

_KNOWN_OPS = (SET, APPEND, REMOVE)
_END_OF_ARRAY = '-'

_REMEDIATION = ('Your copy of the message differs from the version the patch applies to: fetch the latest '
                'version with get_message(serial), and apply later patches to it.')
_UNKNOWN_REMEDIATION = ('The patch uses an operation this SDK does not know: fetch the latest version of the '
                        'message with get_message(serial), or update the SDK.')
_NOT_A_CONTAINER = 'a patch operation with a path requires the message data to be a JSON object or array'
_INVALID_DATA = 'the message data is not valid JSON'


# ---- Encoding a patch to send ----

# The data of an operation constructed without one, which differs from None: a set of None is JSON null.
_ABSENT = object()


def _invalid(message: str) -> AblyException:
    # MPD3b, MPD3f: an operation that cannot be sent.
    return AblyException(message, 400, 40039)


def _to_json_text(value) -> str:
    try:
        return json.dumps(value, separators=(',', ':'), ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise AblyException(f'A patch value of type {type(value).__name__} cannot be sent as JSON: {e}',
                            400, 40013) from e


def _is_binary(data) -> bool:
    return isinstance(data, (bytes, bytearray))


def _check_sendable(path, data, encoding: str) -> None:
    # MPD3b: the encoding sent is absent or json, and only an operation without a path, and without the
    # encoding json, can carry binary.
    if encoding and encoding != 'json':
        raise _invalid(f'A patch operation cannot be sent with the encoding {encoding!r}: the encoding of a '
                       "patch operation must be absent or 'json'")
    if _is_binary(data) and (path or encoding):
        raise _invalid('A patch operation with binary data cannot have a path or an encoding: binary can only '
                       'set, or append to, the whole of binary message data')


def _validated_data(op, path, data, encoding: str):
    """Checks that an operation can be sent, whether the user built it or it was received, and returns its
    ``data`` normalised: ``None`` where there is none, and binary as ``bytes``.

    :raises AblyException: with code 40039 for an operation that cannot be sent (MPD3b, MPD3f), and with code
        40013 for a value JSON cannot hold.
    """
    if op == SET:
        # MPD3f1: a set requires data; None is a value, JSON null (MPD3c).
        if data is _ABSENT:
            raise _invalid('A set patch operation requires data: pass data=None to set JSON null')
        _check_sendable(path, data, encoding)
        if _is_binary(data):
            return bytes(data)
        if not isinstance(data, str):
            _to_json_text(data)  # fails now for a value JSON cannot hold, rather than when encoded
        return data
    if op == APPEND:
        # MPD3f2
        data = None if data is _ABSENT else data
        _check_sendable(path, data, encoding)
        if _is_binary(data):
            return bytes(data)
        if not isinstance(data, str) or encoding:
            raise _invalid('An append patch operation requires data that is a string, or binary without a '
                           'path, with no encoding')
        return data
    if op == REMOVE:
        # MPD3f3: no data, or None, and no encoding; sent without either (MPD3d).
        data = None if data is _ABSENT else data
        if data is not None or encoding:
            raise _invalid('A remove patch operation has no data or encoding')
        return None
    # MPD3f4
    raise _invalid(f"Unknown patch operation {op!r}: use 'set', 'append' or 'remove'")


def _encode_value(value, encoding: str, binary: bool) -> dict:
    # MPD3a: a string unchanged, with its encoding.
    if isinstance(value, str):
        return {'data': value, 'encoding': encoding} if encoding else {'data': value}
    # MPD3e: binary as a binary message payload is: MessagePack binary, or Base64 on the JSON protocol.
    if _is_binary(value):
        if binary:
            return {'data': bytes(value)}
        return {'data': base64.b64encode(value).decode('ascii'), 'encoding': 'base64'}
    # MPD3c: any other JSON value, of any type, as JSON text with the encoding json.
    return {'data': _to_json_text(value), 'encoding': 'json'}


def _known_op(op) -> Union[MessagePatchOp, str]:
    try:
        return MessagePatchOp(op)
    except ValueError:
        return op


class MessagePatchDataOperation:
    """An operation that changes a message's data, or a value inside it (MPD2).

    - ``op``: a :class:`MessagePatchOp`, or its string: ``'set'``, ``'append'`` or ``'remove'``. On
      receipt, an operation this SDK does not know is kept as its string.
    - ``path``: a JSON Pointer (RFC 6901) to a value inside the data, such as ``'/content/0/text'``; ``None``
      for the whole of the data.
    - ``data``: the value the operation uses, which depends on ``op``:

      - ``set``: a ``str``, or any JSON value: a dict, list, number, bool or ``None`` (JSON ``null``), which
        is sent as its JSON text with the encoding ``json`` (MPD3c). Without a ``path``, it can also be
        ``bytes``, to make the whole of the data binary. It is required.
      - ``append``: a ``str``, with no ``encoding``. Without a ``path``, it can also be ``bytes``, to
        append to binary data.
      - ``remove``: none, or ``None``.

      It can be binary only for an operation without a ``path``.
    - ``encoding``: ``'json'`` if ``data`` is a string holding JSON text to send as such, and otherwise
      empty (MPD2d). When sending, no other encoding is allowed.

    The constructor fails with an ``AblyException`` with code 40039 for an operation that cannot be sent:
    binary ``data`` with a ``path`` or an ``encoding``, an ``encoding`` other than ``'json'`` (MPD3b), a
    ``set`` without ``data``, ``data`` or an ``encoding`` that does not suit the ``op``, or an unknown
    ``op`` (MPD3f); and with code 40013 for a value JSON cannot hold.

    On receipt the value is decoded as a message's data is (MPD4), so it is the value that was published:
    a JSON value of any type, a string or binary, with an empty ``encoding``. Only a value that cannot be
    decoded keeps the encoding that remains, as a message's data does (RSL6b); such an operation cannot be
    applied, other than a ``set`` without a ``path`` (TM9f1). A received operation is kept even if the
    constructor would refuse it, such as one whose ``op`` this SDK does not know; sending it again fails
    with the same error as the constructor, with nothing sent. Any other received operation can be sent
    again as it is.

    Example::

        MessagePatchDataOperation(MessagePatchOp.APPEND, path='/text', data=' world')
        MessagePatchDataOperation('set', path='/status', data={'done': True})
        MessagePatchDataOperation('remove', path='/draft')
    """

    def __init__(self, op: Union[MessagePatchOp, str], path: Optional[str] = None, data: Any = _ABSENT,
                 encoding: Optional[str] = None):
        op = _known_op(op)
        encoding = encoding or ''
        self.__op = op
        self.__path = path
        self.__data = _validated_data(op, path, data, encoding)
        self.__encoding = encoding

    @classmethod
    def _received(cls, op, path, data, encoding) -> 'MessagePatchDataOperation':
        """A received operation, with its value decoded, kept even if this SDK does not know it or could not
        send it: ``as_dict`` checks it as the constructor does when it is sent again."""
        received = cls.__new__(cls)
        received.__op = _known_op(op)
        received.__path = path
        received.__data = data
        received.__encoding = encoding
        return received

    @property
    def op(self) -> Union[MessagePatchOp, str]:
        return self.__op

    @property
    def path(self) -> Optional[str]:
        return self.__path

    @property
    def data(self) -> Any:
        """The value: a string, which is JSON text if ``encoding`` is ``'json'``, any other JSON value, or
        binary for an operation without a path; ``None`` for a ``remove``."""
        return self.__data

    @property
    def encoding(self) -> str:
        """``'json'`` if the value is JSON text to send as such, and otherwise empty, except on a received
        operation whose value could not be decoded, which keeps the encoding that remains (MPD2d)."""
        return self.__encoding

    def as_dict(self, binary: bool = False) -> dict:
        """The operation in its wire form, with its value encoded per MPD3: binary as MessagePack binary if
        ``binary``, and otherwise as Base64.

        :raises AblyException: with code 40039 for a received operation that the constructor would refuse
            (MPD3b, MPD3f), such as one with an unknown ``op`` or an encoding that could not be decoded.
        """
        data = _validated_data(self.op, self.path, self.__data, self.encoding)
        entry = {'op': str(self.op)}
        if self.path is not None:
            entry['path'] = self.path
        # MPD3d: without data, no data or encoding; but the data of a set is a value, and None is JSON null.
        if data is not None or self.op == SET:
            entry.update(_encode_value(data, self.encoding, binary))
        return entry

    def __repr__(self):
        return (f'MessagePatchDataOperation(op={str(self.op)!r}, path={self.path!r}, data={self.__data!r}, '
                f'encoding={self.encoding!r})')


class MessagePatchHeaderOperation:
    """An operation that changes a header in a message's ``extras.headers`` (MPH2): ``op``, ``'set'`` or
    ``'remove'``; the header ``key``; and, for ``set``, its new ``value``, a string, number or bool.

    Example: ``MessagePatchHeaderOperation('set', 'status', 'complete')``.
    """

    def __init__(self, op: str, key: str, value: Any = None):
        self.op = op
        self.key = key
        self.value = value

    def as_dict(self) -> dict:
        entry = {'op': self.op, 'key': self.key}
        if self.value is not None:
            entry['value'] = self.value
        return entry


class MessagePatchUserClaimOperation:
    """A received operation on the user claim, set by Ably (MPU2): ``op`` and the claim's new ``value``."""

    def __init__(self, op: str, value: Optional[str] = None):
        self.op = op
        self.value = value

    def as_dict(self) -> dict:
        entry = {'op': self.op}
        if self.value is not None:
            entry['value'] = self.value
        return entry


class MessagePatchPrivilegedOperation:
    """A received operation on the privileged extras, set by Ably (MPP2): ``op``, always ``'remove'``."""

    def __init__(self, op: str = REMOVE):
        self.op = op

    def as_dict(self) -> dict:
        return {'op': self.op}


class MessagePatchExtras:
    """The operations of a patch on the message's extras (MPA2b): ``headers``, applied in order, and the
    ``user_claim`` and ``privileged`` operations, which only Ably sets."""

    def __init__(self, headers: Optional[List[MessagePatchHeaderOperation]] = None,
                 user_claim: Optional[MessagePatchUserClaimOperation] = None,
                 privileged: Optional[MessagePatchPrivilegedOperation] = None):
        self.headers: List[MessagePatchHeaderOperation] = list(headers or [])
        self.user_claim: Optional[MessagePatchUserClaimOperation] = user_claim
        self.privileged: Optional[MessagePatchPrivilegedOperation] = privileged

    def as_dict(self) -> dict:
        result = {}
        if self.headers:
            result['headers'] = [op.as_dict() for op in self.headers]
        if self.user_claim is not None:
            result['userClaim'] = self.user_claim.as_dict()
        if self.privileged is not None:
            result['privileged'] = self.privileged.as_dict()
        return result


class MessagePatches:
    """The changes a ``MESSAGE_PATCH`` makes to a message (MPA2): ``data``, operations on its data applied in
    order, and ``extras``, operations on its extras, or ``None`` if it changes none. Set it as a message's
    ``patches`` to send it with ``patch_message``; a received patch carries one in ``message.patches``, and
    can be sent again as it is.

    Example::

        patches = MessagePatches(
            data=[MessagePatchDataOperation('append', path='/text', data=delta)],
            extras=MessagePatchExtras(headers=[MessagePatchHeaderOperation('set', 'status', 'complete')]),
        )
        await channel.patch_message(Message(serial=serial, patches=patches))
    """

    def __init__(self, data: Optional[List[MessagePatchDataOperation]] = None,
                 extras: Optional[MessagePatchExtras] = None):
        self.data: List[MessagePatchDataOperation] = list(data or [])
        self.extras: Optional[MessagePatchExtras] = extras

    def as_dict(self, binary: bool = False) -> dict:
        """The patch in its wire form, with each operation's value encoded per MPD3, for MessagePack if
        ``binary``."""
        result = {}
        if self.data:
            result['data'] = [op.as_dict(binary) for op in self.data]
        if self.extras is not None:
            result['extras'] = self.extras.as_dict()
        return result

    @staticmethod
    def from_dict(obj, cipher=None) -> Optional['MessagePatches']:
        """Decodes the wire form of a received patch, with the ``cipher`` of the channel it arrived on."""
        if not isinstance(obj, dict):
            return None
        return MessagePatches(
            data=[_decode_data_operation(op, cipher) for op in obj.get('data') or [] if isinstance(op, dict)],
            extras=_decode_extras(obj.get('extras')),
        )

    def apply_to_data(self, data):
        """Applies the data operations to JSON ``data`` kept outside a message: text (a ``str``), or decoded
        JSON (a dict or list, copied only along each path); or to binary data, which only operations without
        a path apply to. The result has the same form. ``None`` is no data yet, which an ``append`` without a
        path turns into its string or binary (TM9f2b).

        :raises AblyException: with code 40038 if an operation cannot be applied.
        """
        result, encoding = _apply_data(data, '', self.data)
        if encoding or (data is not None and _form(result) != _form(data)):
            raise AblyException('Unable to apply the patch to the data: an operation without a path changed '
                                'what form the data has, or gave it an encoding. Apply a patch that replaces '
                                'the whole of the data to a message, with Message.apply_patch', 400, 40038)
        if isinstance(data, bytes):
            return bytes(result)
        return result


def _form(data) -> str:
    """Whether data is a string, binary, or decoded JSON."""
    if isinstance(data, str):
        return 'text'
    if isinstance(data, (bytes, bytearray)):
        return 'binary'
    return 'json'


def _decode_extras(obj) -> Optional[MessagePatchExtras]:
    if not isinstance(obj, dict):
        return None
    user_claim = obj.get('userClaim')
    privileged = obj.get('privileged')
    return MessagePatchExtras(
        headers=[MessagePatchHeaderOperation(op.get('op') or '', op.get('key') or '', op.get('value'))
                 for op in obj.get('headers') or [] if isinstance(op, dict)],
        user_claim=MessagePatchUserClaimOperation(user_claim.get('op') or '', user_claim.get('value'))
        if isinstance(user_claim, dict) else None,
        privileged=MessagePatchPrivilegedOperation(privileged.get('op') or '')
        if isinstance(privileged, dict) else None,
    )


def _decode_data_operation(op: dict, cipher) -> MessagePatchDataOperation:
    # MPD4: the value is decoded as a message's data is (RSL6a, RSL6b), but with no delta decoding context, so
    # it is neither delta-decoded nor the base payload of a delta. A value that cannot be decoded keeps the
    # encoding that remains, and the message is still decoded.
    encoding = op.get('encoding')
    decoded = EncodeDataMixin.decode(op.get('data'), encoding if isinstance(encoding, str) else '', cipher)
    return MessagePatchDataOperation._received(op.get('op') or '', op.get('path'), decoded['data'],
                                               decoded['encoding'])


# ---- Applying ----

class _PatchError(Exception):
    """An operation that cannot be applied; the caller adds which one and why."""


def _fail(message: str):
    raise _PatchError(message)


def _patch_error(message: str, remediation: str, code: int = 40038) -> AblyException:
    # TM9e: 40038 for an operation that cannot be applied, whatever the reason; TM9a and TM9b pass 40000.
    return AblyException(f'{message}. {remediation}', 400, code)


def check_patches_to_send(message) -> None:
    """Checks that ``message``, given to ``patch_message``, carries its changes as a ``MessagePatches``, which
    is the only form ``Message.as_dict`` sends: anything else would send a patch with no changes."""
    if not isinstance(message.patches, MessagePatches):
        raise AblyException(
            f'A patch requires the changes in the patches field of the message, as a MessagePatches, not '
            f'{type(message.patches).__name__}', 400, 40003)


def check_channel_not_encrypted(cipher) -> None:
    """Checks that the channel ``patch_message`` is called on has no cipher: a patch cannot be encrypted, so
    it is not sent on an encrypted channel (RSL15h, RTL32g)."""
    if cipher:
        raise AblyException('A patch cannot be sent on a channel with encryption enabled, as patches cannot be '
                            'encrypted: use update_message to change the message', 400, 40000)


def check_patch(serial, patch) -> None:
    """Checks that ``patch``, a received message, is a patch of the message ``serial``."""
    from ably.pubsub.types.message import MessageAction  # message.py imports this module

    if patch.action != MessageAction.MESSAGE_PATCH:
        # A user-built Message may hold a plain int, or a value no action has.
        try:
            action = MessageAction(patch.action).name
        except ValueError:
            action = 'unknown' if patch.action is None else str(patch.action)
        raise _patch_error(f'Unable to apply a {action} message as a patch: only a message.patch can be applied',
                           'Apply only messages whose action is MessageAction.MESSAGE_PATCH; replace your copy '
                           'with any other', 40000)
    if serial != patch.serial:
        raise _patch_error(f'Unable to apply a patch to message {serial}: the patch is for message {patch.serial}',
                           "Look up your copy of the message with the patch's serial", 40000)


def apply_to_message_fields(data, encoding: str, extras, patches: Optional[MessagePatches]):
    """The data, remaining encoding and extras of a message once ``patches`` are applied."""
    if patches is None:
        return data, encoding, extras
    data, encoding = _apply_data(data, encoding, patches.data)
    return data, encoding, _apply_extras(extras, patches)


def _apply_data(data, encoding: str, ops: List[MessagePatchDataOperation]):
    for index, op in enumerate(ops):
        try:
            if op.op not in _KNOWN_OPS:
                _unknown_operation(op)
            whole_set = op.op == SET and not op.path
            if op.encoding and not whole_set:
                # TM9f1: only a value that could not be decoded keeps an encoding (MPD4), so there is no value
                # to apply.
                _fail(f'its data could not be decoded from the encoding {op.encoding}')
            if op.path:
                data = _apply_at_path(data, op, op.path)
            elif whole_set:
                data, encoding = _set_whole(op)
            else:
                data, encoding = _apply_to_whole(data, encoding, op)
        except _PatchError as e:
            where = _quote(op.path or '')
            raise _patch_error(f'Unable to apply data patch operation {index} ({op.op} at {where}): {e}',
                               _REMEDIATION) from None
    return data, encoding


def _set_whole(op):
    # TM9f2a: the operation's data and encoding replace the message's, whatever they are.
    return _copy_value(op.data), op.encoding


def _apply_to_whole(data, encoding, op):
    value = op.data
    if op.op == APPEND:
        if op.encoding:
            _fail('an append patch operation requires a string or binary value with no encoding')
        # TM9f2b: as with message.append, appending to no data gives the value.
        if data is None and (isinstance(value, str) or _is_binary(value)):
            return _copy_value(value), ''
        # TM9f2c
        if not encoding:
            if isinstance(data, str) and isinstance(value, str):
                return data + value, ''
            if _is_binary(data) and _is_binary(value):
                return bytearray(data) + value, ''
        _fail('an append patch operation without a path requires the message data and the operation data to '
              'both be strings, or both binary')
    # TM9f2d
    _fail('a remove patch operation requires a path')


def _copy_value(value):
    # The result must not share a mutable value with the patch: binary decodes to a bytearray, and JSON to
    # dicts and lists.
    if _is_binary(value):
        return bytearray(value)
    if isinstance(value, (dict, list)):
        return copy.deepcopy(value)
    return value


def _apply_at_path(data, op, path):
    if _is_binary(op.data):
        # TM9f3i
        _fail('a patch operation with a path cannot have binary data')
    if isinstance(data, str):
        return _apply_to_json_text(data, op, path)
    if isinstance(data, (dict, list)):
        return _apply_at(data, _parse_path(path), 0, op, path)
    # TM9f3: anything else, including binary, even if it holds JSON text.
    _fail(_NOT_A_CONTAINER)


def _apply_to_json_text(text: str, op, path):
    # TM9f5: the text is parsed, the operation applied to its value as to decoded JSON (TM9f4), and the
    # result written as JSON text again. Its whitespace, member order and the form of its numbers and
    # strings need not be kept (TM9f5a), and of duplicate member names the parser keeps the last (TM9f5b).
    try:
        value = _parse_json(text)
    except ValueError:
        _fail(_INVALID_DATA)  # TM9f5c
    if not isinstance(value, (dict, list)):
        _fail(_NOT_A_CONTAINER)
    return _write_json(_apply_at(value, _parse_path(path), 0, op, path))


def _apply_at(container, tokens, index, op, path):
    # Copies each dict and list on the path, and returns the new container.
    token = tokens[index]
    if index < len(tokens) - 1:
        # Every token but the last locates the target.
        if isinstance(container, list):
            i = _parse_index(token)
            if i < 0 or i >= len(container):
                _fail(_path_not_found(path))
            copy = list(container)
            copy[i] = _apply_at(_require_container(container[i], path), tokens, index + 1, op, path)
            return copy
        if isinstance(container, dict):
            if token not in container:
                _fail(_path_not_found(path))
            copy = dict(container)
            copy[token] = _apply_at(_require_container(container[token], path), tokens, index + 1, op, path)
            return copy
        _fail(_parent_not_container(path))
    if isinstance(container, list):
        return _update_list(container, token, op, path)
    if isinstance(container, dict):
        return _update_dict(container, token, op, path)
    _fail(_parent_not_container(path))


def _require_container(value, path):
    if not isinstance(value, (dict, list)):
        _fail(_parent_not_container(path))
    return value


def _update_list(array, token, op, path):
    elements = list(array)
    if token == _END_OF_ARRAY:
        if op.op != SET:
            _fail(_end_of_array_not_set(op, path))
        elements.append(_tree_value(op))
        return elements
    i = _parse_index(token)
    if i < 0 or i >= len(elements):
        _fail(_path_not_found(path))
    if op.op == SET:
        elements[i] = _tree_value(op)
    elif op.op == APPEND:
        elements[i] = _append_string(elements[i], op, path)
    elif op.op == REMOVE:
        del elements[i]
    else:
        _unknown_operation(op)
    return elements


def _update_dict(obj, key, op, path):
    fields = dict(obj)
    if op.op == SET:
        fields[key] = _tree_value(op)
    elif op.op == APPEND:
        if key not in fields:
            _fail(_path_not_found(path))
        fields[key] = _append_string(fields[key], op, path)
    elif op.op == REMOVE:
        if key not in fields:
            _fail(_path_not_found(path))
        del fields[key]
    else:
        _unknown_operation(op)
    return fields


def _append_string(value, op, path):
    if not isinstance(value, str):
        _fail(f'unable to append at path {_quote(path)}: the value there is not a string')
    _require_string_value(op)
    return value + op.data


def _require_string_value(op):
    # TM9f3f
    if not isinstance(op.data, str) or op.encoding:
        _fail('an append patch operation with a path requires data that is a string, with no encoding')


def _tree_value(op):
    # TM9f3h: the value of an operation is its data.
    return _copy_value(op.data)


def _reject_constant(name):
    raise ValueError(f'{name} is not valid JSON')


def _parse_json(text: str):
    """The value of JSON text, rejecting the NaN and Infinity that ``json.loads`` otherwise accepts."""
    return json.loads(text, parse_constant=_reject_constant)


_LONE_SURROGATE = re.compile('[\ud800-\udfff]')


def _write_json(value) -> str:
    """JSON text of a value, writing each string as Ably and ``JSON.stringify`` do (TM9f5d): escaping only
    ``"``, ``\\`` and control characters, the latter with the short escapes or a lowercase ``\\u`` escape.
    A lone surrogate, which a Python string can hold but UTF-8 cannot, is written as its ``\\u`` escape, as
    ``JSON.stringify`` does."""
    try:
        text = json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
    except ValueError:
        # A number beyond the range of a float, which json.loads reads as infinity.
        _fail('the message data holds a number too large to write as JSON')
    return _LONE_SURROGATE.sub(lambda m: f'\\u{ord(m.group()):04x}', text)


def _apply_extras(extras, patches: MessagePatches):
    if patches.extras is None:
        return extras
    result = _apply_headers(extras, patches.extras.headers)
    result = _apply_user_claim(result, patches.extras.user_claim)
    return _apply_privileged(result, patches.extras.privileged)


def _apply_headers(extras, ops):
    if not ops:
        return extras
    headers = dict((extras or {}).get('headers') or {})
    for index, op in enumerate(ops):
        if op.op == SET:
            headers[op.key] = op.value
        elif op.op == REMOVE:
            if op.key not in headers:
                raise _patch_error(f'Unable to apply header patch operation {index} (remove of {_quote(op.key)}): '
                                   'the header does not exist', _REMEDIATION)
            del headers[op.key]
        else:
            raise _patch_error(f'Unable to apply header patch operation {index}: unknown operation '
                               f'{_quote(op.op)}', _UNKNOWN_REMEDIATION)
    result = dict(extras or {})
    result['headers'] = headers
    return result


def _apply_user_claim(extras, op):
    # Unlike a header, removing a claim the message does not have succeeds.
    if op is None:
        return extras
    rest = {k: v for k, v in (extras or {}).items() if k != 'userClaim'}
    if op.op == SET:
        rest['userClaim'] = op.value
        return rest
    if op.op == REMOVE:
        # TM9g4
        return rest or None
    raise _patch_error(f'Unable to apply the user claim patch operation: unknown operation {_quote(op.op)}',
                       _UNKNOWN_REMEDIATION)


def _apply_privileged(extras, op):
    # Removing privileged extras the message does not have succeeds.
    if op is None:
        return extras
    if op.op != REMOVE:
        raise _patch_error('Unable to apply the privileged extras patch operation: unknown operation '
                           f'{_quote(op.op)}', _UNKNOWN_REMEDIATION)
    rest = {k: v for k, v in (extras or {}).items() if k != 'privileged'}
    return rest or None


def _unknown_operation(op):
    _fail(f'unknown message patch operation {_quote(op.op)}')


def _end_of_array_not_set(op, path):
    return f'unable to {op.op} at path {_quote(path)}: "-" can only be used to set a new array element'


def _path_not_found(path):
    return f'path {_quote(path)} does not exist in the message data'


def _parent_not_container(path):
    return f'unable to apply a patch operation at path {_quote(path)}: its parent is not an object or array'


def _parse_path(path: str) -> List[str]:
    """A path's tokens, unescaped (RFC 6901)."""
    invalid = (f'invalid path {_quote(path)}: a patch operation path must be a JSON Pointer, such as '
               '/content/0/text')
    if not path or path[0] != '/':
        _fail(invalid)
    for i, c in enumerate(path):
        if c == '~' and (i + 1 >= len(path) or path[i + 1] not in '01'):
            _fail(invalid)
    return [token.replace('~1', '/').replace('~0', '~') for token in path[1:].split('/')]


def _parse_index(token: str) -> int:
    """An array index token, decimal digits without leading zeros (RFC 6901), or -1 if it is not one."""
    if not token or (len(token) > 1 and token[0] == '0') or any(c not in '0123456789' for c in token):
        return -1
    return int(token)


def _quote(s) -> str:
    """A value quoted as JSON, for an error message."""
    return _write_json(s) if isinstance(s, str) else json.dumps(s, default=str)
