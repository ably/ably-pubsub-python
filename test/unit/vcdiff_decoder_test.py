import sys

import pytest

from ably.pubsub.server import AblyVCDiffDecoder


def test_missing_vcdiff_library_names_the_published_extra(monkeypatch, caplog):
    # A None entry in sys.modules makes the import raise ImportError
    monkeypatch.setitem(sys.modules, 'vcdiff_decoder', None)

    with pytest.raises(ImportError) as excinfo:
        AblyVCDiffDecoder()

    hint = "pip install 'ably-pubsub-server[vcdiff]'"
    assert hint in str(excinfo.value)
    assert hint in caplog.text
