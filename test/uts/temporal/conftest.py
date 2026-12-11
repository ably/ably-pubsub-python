"""Fixtures for the tests of the Temporal integration, ``ably.pubsub.server.temporal``.

The integration needs the ``temporal`` extra, which needs Python 3.11 or later, so these tests are not
collected without it.
"""

import asyncio
import importlib.util
import threading

import pytest

if importlib.util.find_spec('temporalio') is None:
    collect_ignore_glob = ['*']


class _DevServer:
    """A local Temporal dev server, started once for the session on a thread of its own, since its
    environment belongs to the event loop that started it, and each test runs on a loop of its own."""

    def __init__(self):
        self.target = None
        self.__ready = threading.Event()
        self.__stop = None
        self.__loop = None
        self.__error = None
        self.__thread = threading.Thread(target=self.__run, name='temporal-dev-server', daemon=True)

    def start(self):
        self.__thread.start()
        self.__ready.wait(timeout=120)
        if self.__error is not None:
            raise self.__error
        if self.target is None:
            raise RuntimeError('The Temporal dev server did not start within 120 seconds')

    def stop(self):
        if self.__loop is not None and self.__stop is not None:
            self.__loop.call_soon_threadsafe(self.__stop.set)
        self.__thread.join(timeout=30)

    def __run(self):
        asyncio.run(self.__main())

    async def __main(self):
        from temporalio.testing import WorkflowEnvironment

        self.__loop = asyncio.get_running_loop()
        self.__stop = asyncio.Event()
        try:
            env = await WorkflowEnvironment.start_local(
                dev_server_extra_args=['--dynamic-config-value', 'frontend.enableUpdateWorkflowExecution=true'])
        except BaseException as err:
            self.__error = err
            self.__ready.set()
            return
        try:
            self.target = env.client.service_client.config.target_host
            self.__ready.set()
            await self.__stop.wait()
        finally:
            await env.shutdown()


@pytest.fixture(scope='session')
def temporal_dev_server():
    server = _DevServer()
    server.start()
    yield server
    server.stop()


@pytest.fixture
async def temporal_client(temporal_dev_server):
    """A Temporal client of the session's dev server, connected on the test's event loop."""
    from temporalio.client import Client

    return await Client.connect(temporal_dev_server.target, namespace='default')
