"""Fixtures of the Temporal integration tests, which run against the Ably sandbox and a local Temporal dev
server."""

import os

import pytest
import pytest_asyncio

from test.uts.helpers.sandbox import delete_app, provision_app

SUITE_TIMEOUT = 120

__package_dir = os.path.dirname(os.path.abspath(__file__))


def pytest_collection_modifyitems(items):
    for item in items:
        if os.path.abspath(str(item.fspath)).startswith(__package_dir + os.sep):
            item.add_marker(pytest.mark.timeout(SUITE_TIMEOUT))


@pytest_asyncio.fixture(scope='session')
async def sandbox():
    """The provisioned sandbox app, as the specifications' `app_config`."""
    app = await provision_app()
    yield app
    await delete_app(app)
