"""Fixtures the channel pool integration specification uses.

The fixtures in `test/uts/realtime/integration/conftest.py` are not visible from this package, so the same
shape is defined here, as the objects tier does. The app is a separate one from the other tiers'.
"""

import os

import pytest
import pytest_asyncio

from test.uts.helpers.sandbox import delete_app, provision_app

# The integration tiers' per-test timeout; the repository default of 30 seconds suits a mock.
SUITE_TIMEOUT = 120

__package_dir = os.path.dirname(os.path.abspath(__file__))


def pytest_collection_modifyitems(items):
    for item in items:
        if os.path.abspath(str(item.fspath)).startswith(__package_dir + os.sep):
            item.add_marker(pytest.mark.timeout(SUITE_TIMEOUT))


@pytest_asyncio.fixture(scope='session')
async def realtime_sandbox():
    """The provisioned sandbox app, as the specification's `app_config`."""
    app = await provision_app()
    yield app
    await delete_app(app)


@pytest.fixture(params=[False, True], ids=['json', 'msgpack'])
def use_binary_protocol(request):
    """Runs the test once per protocol, which is the specification's `PROTOCOL`."""
    return request.param
