"""``AblyHttpPlugin``, the worker plugin that registers the Ably activities (TMPW1)."""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from typing import Any

from temporalio.plugin import SimplePlugin
from temporalio.worker import WorkflowRunner
from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner

from ably.pubsub.server.temporal._worker.activities import create_activities
from ably.pubsub.version import lib_version

SANDBOX_PASSTHROUGH_MODULE = 'ably'


def with_ably_passthrough(runner: WorkflowRunner | None) -> WorkflowRunner:
    """Returns the worker's workflow runner with the ``ably`` package passed through the workflow sandbox.

    The workflow side of the integration imports ``ably.pubsub``, which imports the REST client's
    dependencies. Passing the package through imports it once, outside the sandbox, rather than again for
    each workflow run, where the sandbox would reject some of what those dependencies do at import time.
    """
    if runner is None:
        runner = SandboxedWorkflowRunner()
    if isinstance(runner, SandboxedWorkflowRunner):
        restrictions = runner.restrictions.with_passthrough_modules(SANDBOX_PASSTHROUGH_MODULE)
        return dataclasses.replace(runner, restrictions=restrictions)
    return runner


class AblyHttpPlugin(SimplePlugin):
    """A Temporal worker plugin that registers the Ably activities, which perform Ably REST operations on
    behalf of workflows. Workflow code calls them through ``TemporalAblyHttpClient`` from
    ``ably.pubsub.server.temporal.workflow``.

    The plugin creates its own REST client from ``client_options``, with ``create_http_client`` from
    ``ably.pubsub.server``, which only its activities use. The activities are registered under names that
    start with ``ably.``, so do not give your own activities such names.

    It also passes the ``ably`` package through the workflow sandbox.

    :param client_options: The keyword arguments of the REST client, such as ``{"key": api_key}``.
    :raises TypeError: If ``client_options`` is not a dict.
    """

    def __init__(self, *, client_options: Mapping[str, Any]):
        if not isinstance(client_options, Mapping):
            raise TypeError(
                'AblyHttpPlugin takes the keyword arguments of the Ably REST client as a dict in '
                'client_options. Pass the options of the client that the plugin creates for its activities, '
                'for example AblyHttpPlugin(client_options={"key": os.environ["ABLY_API_KEY"]}).')
        from ably.pubsub.server import create_http_client

        self.client = create_http_client(**client_options)
        super().__init__(
            'AblyHttpPlugin',
            version=lib_version,
            activities=list(create_activities(self.client).values()),
            workflow_runner=with_ably_passthrough,
        )
