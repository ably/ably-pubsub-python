import pytest

from ably.pubsub.server import ChannelOptions, Message, PresenceMessage, generate_random_key, get_default_params
from ably.pubsub.util.crypto import get_cipher

KEY = generate_random_key(256)
PARAMS = get_default_params({'key': KEY})


def _wire(data='secret text'):
    encrypted = Message(name='e', data=data)
    encrypted.encrypt(get_cipher(PARAMS))
    return encrypted.as_dict(binary=False)


def _cipher_args():
    return [
        PARAMS,
        {'key': KEY},
        ChannelOptions(cipher=PARAMS),
        get_cipher(PARAMS),
    ]


@pytest.mark.parametrize('cipher', _cipher_args())
def test_message_from_encoded_decrypts_with_public_types(cipher):
    assert Message.from_encoded(_wire(), cipher=cipher).data == 'secret text'
    assert Message.from_encoded_array([_wire()], cipher=cipher)[0].data == 'secret text'


@pytest.mark.parametrize('cipher', _cipher_args())
def test_presence_from_encoded_decrypts_with_public_types(cipher):
    wire = {**_wire(), 'action': 2, 'clientId': 'c'}
    assert PresenceMessage.from_encoded(wire, cipher=cipher).data == 'secret text'
    assert PresenceMessage.from_encoded_array([wire], cipher=cipher)[0].data == 'secret text'


@pytest.mark.parametrize('cipher', [None, ChannelOptions()])
def test_from_encoded_without_cipher_leaves_payload_encrypted(cipher):
    msg = Message.from_encoded(_wire(), cipher=cipher)
    assert 'cipher+aes-256-cbc' in msg.encoding
    assert not isinstance(msg.data, str)
