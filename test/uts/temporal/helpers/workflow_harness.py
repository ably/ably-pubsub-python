"""The workflow harness of the Temporal UTS (``uts/temporal/helpers/workflow_harness.md``).

``run_workflow(client, body)`` runs ``body``, an async function, as the body of a workflow on a worker that has
stub Ably activities, against the session's local Temporal dev server.

The worker runs workflows without the sandbox, so that a test can pass a closure as the body, and the body's
return value is handed back through memory, so that it is compared as a Python value, such as ``bytes``. One
test runs its workflows in the sandbox, through the plugin, to check that the integration loads there.
"""

import asyncio
import inspect
import re
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from temporalio import activity, workflow
from temporalio.api.enums.v1 import EventType
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowFailureError
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.worker import (
    Interceptor,
    Replayer,
    UnsandboxedWorkflowRunner,
    Worker,
    WorkflowInboundInterceptor,
    WorkflowInterceptorClassInput,
    WorkflowOutboundInterceptor,
)

from ably.pubsub.server.temporal import ActivityNames
from ably.pubsub.server.temporal.workflow import get_ably_error_details

UUID_PATTERN = re.compile(r'^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$')

HARNESS_WORKFLOW = 'ablyHarnessWorkflow'

_BODIES: dict[str, Any] = {}
_RESPONDERS: dict[str, dict[str, Any]] = {}
_CALLS: dict[str, list] = defaultdict(list)
_RESULTS: dict[str, Any] = {}
_REPLAY_INPUTS: dict[str, list] = defaultdict(list)


def split_id(message_id):
    """Splits a generated ID ``<base>:<index>`` at its last colon."""
    base, _, index = message_id.rpartition(':')
    return {'base': base, 'index': int(index)}


def ably_failure(details, non_retryable=True):
    """The error a responder raises to fail its activity with an Ably failure (TMPF1)."""
    return ApplicationError(details.get('message', ''), details, type='AblyError', non_retryable=non_retryable)


@dataclass
class ActivityCall:
    name: str
    input: Any
    is_local: bool
    start_to_close_timeout_ms: float | None


@dataclass
class ScheduledActivity:
    name: str
    input: Any
    attempts: int
    summary: str | None
    start_to_close_timeout_ms: float | None
    heartbeat_timeout_ms: float | None
    retry: Any


@dataclass
class WorkflowRun:
    workflow_id: str
    run_id: str
    client: Client
    result: Any = None
    failure: BaseException | None = None
    task_failure: str | None = None
    calls: list = field(default_factory=list)
    scheduled: list = field(default_factory=list)
    history: Any = None

    async def replay_inputs(self):
        """Replays the workflow's history on fresh workflow code, and returns the input of each activity it
        schedules, in order."""
        _REPLAY_INPUTS.pop(self.workflow_id, None)
        replayer = Replayer(workflows=[HarnessWorkflow], interceptors=[_ReplayRecorder()],
                            workflow_runner=UnsandboxedWorkflowRunner())
        await replayer.replay_workflow(self.history)
        return list(_REPLAY_INPUTS[self.workflow_id])


@workflow.defn(name=HARNESS_WORKFLOW)
class HarnessWorkflow:
    @workflow.run
    async def run(self, key: str) -> None:
        result = _BODIES[key]()
        if inspect.isawaitable(result):
            result = await result
        _RESULTS[workflow.info().workflow_id] = result


def default_result(name, input):
    """The stub's result for an activity that the test passes no responder for."""
    input = input if isinstance(input, dict) else {}
    if name == ActivityNames.PUBLISH:
        return {'serials': [message.get('id') if isinstance(message, dict) else None
                            for message in input.get('messages') or []]}
    if name in (ActivityNames.HISTORY, ActivityNames.GET_MESSAGE_VERSIONS, ActivityNames.PRESENCE_GET,
                ActivityNames.PRESENCE_HISTORY, ActivityNames.ANNOTATIONS_GET,
                ActivityNames.PUSH_DEVICE_REGISTRATIONS_LIST, ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_LIST,
                ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_LIST_CHANNELS):
        return {'items': [], 'links': {}}
    if name == ActivityNames.STATUS:
        return {'channelId': input.get('channel')}
    if name == ActivityNames.GET_MESSAGE:
        return {'serial': input.get('serialOrMessage'), 'name': 'got'}
    if name in (ActivityNames.UPDATE_MESSAGE, ActivityNames.DELETE_MESSAGE, ActivityNames.APPEND_MESSAGE,
                ActivityNames.PATCH_MESSAGE):
        return {'versionSerial': 'v1'}
    if name == ActivityNames.OBJECT_GET:
        return {}
    if name == ActivityNames.OBJECT_PUBLISH:
        return {'messageId': 'm1', 'channel': input.get('channel'), 'objectIds': []}
    if name == ActivityNames.TIME:
        return 1700000000000
    if name == ActivityNames.REQUEST:
        return {'items': [], 'links': {}, 'statusCode': 200, 'success': True, 'headers': {}}
    if name == ActivityNames.BATCH_PUBLISH:
        empty = {'successCount': 0, 'failureCount': 0, 'results': []}
        specs = input.get('specs')
        return [dict(empty) for _ in specs] if isinstance(specs, list) else empty
    if name == ActivityNames.BATCH_PRESENCE:
        return []
    if name in (ActivityNames.PUSH_DEVICE_REGISTRATIONS_SAVE, ActivityNames.PUSH_CHANNEL_SUBSCRIPTIONS_SAVE,
                ActivityNames.PUSH_CREATE_APNS_BROADCAST):
        return input.get('argument')
    if name == ActivityNames.PUSH_DEVICE_REGISTRATIONS_GET:
        return {'id': input.get('argument')}
    return None


def _stub(name):
    async def stub(input: Any = None) -> Any:
        info = activity.info()
        timeout = info.start_to_close_timeout
        _CALLS[info.workflow_id].append(ActivityCall(
            name, input, info.is_local, timeout.total_seconds() * 1000 if timeout else None))
        responder = _RESPONDERS.get(info.workflow_id, {}).get(name)
        if responder is None:
            return default_result(name, input)
        result = responder(input)
        return await result if inspect.isawaitable(result) else result

    stub.__name__ = stub.__qualname__ = 'stub_' + name.replace('.', '_')
    return activity.defn(name=name)(stub)


STUB_ACTIVITIES = {str(name): _stub(str(name)) for name in ActivityNames}


async def capture_error(call):
    """Runs `call` inside the workflow, and returns a description of the error it raises, or None."""
    try:
        result = call()
        if inspect.isawaitable(result):
            await result
    except Exception as err:
        return {
            'is_application_failure': isinstance(err, ApplicationError),
            'is_activity_failure': isinstance(err, ActivityError),
            'type': err.type if isinstance(err, ApplicationError) else None,
            'non_retryable': err.non_retryable if isinstance(err, ApplicationError) else None,
            'details': get_ably_error_details(err),
            'activity_type': err.activity_type if isinstance(err, ActivityError) else None,
            'message': getattr(err, 'message', None) or str(err),
            'error': err,
        }
    return None


def _duration_ms(duration):
    if duration is None or (duration.seconds == 0 and duration.nanos == 0):
        return None
    return duration.seconds * 1000 + duration.nanos / 1_000_000


async def _scheduled(client, history):
    converter = client.data_converter.payload_converter
    scheduled = {}
    for event in history.events:
        if event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
            attributes = event.activity_task_scheduled_event_attributes
            inputs = converter.from_payloads(attributes.input.payloads) if attributes.input.payloads else []
            summary = None
            if event.user_metadata.HasField('summary'):
                summary = converter.from_payloads([event.user_metadata.summary])[0]
            retry = attributes.retry_policy if attributes.HasField('retry_policy') else None
            scheduled[event.event_id] = ScheduledActivity(
                attributes.activity_type.name, inputs[0] if inputs else None, 0, summary,
                _duration_ms(attributes.start_to_close_timeout), _duration_ms(attributes.heartbeat_timeout),
                retry)
        elif event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED:
            attributes = event.activity_task_started_event_attributes
            scheduled[attributes.scheduled_event_id].attempts = attributes.attempt
    return list(scheduled.values())


def _task_failure(history):
    for event in history.events:
        if event.event_type == EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED:
            return event.workflow_task_failed_event_attributes.failure.message
    return None


def new_task_queue():
    return f'ably-temporal-{uuid.uuid4()}'


def worker(client, task_queue, activities=None, workflows=(), **options):
    """A worker of the harness, with the stub activities, overridden by `activities`, keyed by name."""
    all_activities = {**STUB_ACTIVITIES, **(activities or {})}
    return Worker(client, task_queue=task_queue, workflows=[HarnessWorkflow, *workflows],
                  activities=list(all_activities.values()),
                  workflow_runner=options.pop('workflow_runner', UnsandboxedWorkflowRunner()), **options)


async def wait_closed(client, workflow_id, run_id=None, timeout=20):
    """Waits for a workflow to close, or for its first workflow task to fail, which it then terminates.
    Returns the failure message of the failed task, if one failed."""
    handle = client.get_workflow_handle(workflow_id, run_id=run_id)
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        description = await handle.describe()
        if description.status != WorkflowExecutionStatus.RUNNING:
            return None
        history = await handle.fetch_history()
        task_failure = _task_failure(history)
        if task_failure is not None:
            await handle.terminate('the workflow task failed')
            return task_failure
        if asyncio.get_running_loop().time() > deadline:
            raise TimeoutError(f'The workflow {workflow_id} did not close within {timeout} seconds')
        await asyncio.sleep(0.1)


async def run_workflow(client, body, responders=None, activities=None, workflows=(), timeout=20,
                       **start_options):
    """Runs `body` as the body of a workflow, and waits for the workflow to close (`run_workflow`)."""
    key = str(uuid.uuid4())
    workflow_id = f'ably-harness-{key}'
    _BODIES[key] = body
    _RESPONDERS[workflow_id] = dict(responders or {})
    task_queue = new_task_queue()
    try:
        async with worker(client, task_queue, activities, workflows):
            handle = await client.start_workflow(HARNESS_WORKFLOW, key, id=workflow_id, task_queue=task_queue,
                                                 **start_options)
            task_failure = await wait_closed(client, workflow_id, handle.result_run_id, timeout)
            run = WorkflowRun(workflow_id, handle.result_run_id, client, task_failure=task_failure)
            if task_failure is None:
                try:
                    await handle.result()
                    run.result = _RESULTS.get(workflow_id)
                except WorkflowFailureError as err:
                    run.failure = err.cause
            run.history = await handle.fetch_history()
            run.calls = list(_CALLS.pop(workflow_id, []))
            run.scheduled = await _scheduled(client, run.history)
            return run
    finally:
        _RESPONDERS.pop(workflow_id, None)
        _RESULTS.pop(workflow_id, None)


class _ReplayRecorder(Interceptor):
    def workflow_interceptor_class(self, input: WorkflowInterceptorClassInput):
        return _ReplayInbound


class _ReplayInbound(WorkflowInboundInterceptor):
    def init(self, outbound: WorkflowOutboundInterceptor) -> None:
        super().init(_ReplayOutbound(outbound))


class _ReplayOutbound(WorkflowOutboundInterceptor):
    def start_activity(self, input):
        _REPLAY_INPUTS[workflow.info().workflow_id].append(input.args[0] if input.args else None)
        return super().start_activity(input)

    def start_local_activity(self, input):
        _REPLAY_INPUTS[workflow.info().workflow_id].append(input.args[0] if input.args else None)
        return super().start_local_activity(input)


def activity_timeout(milliseconds):
    return timedelta(milliseconds=milliseconds)
