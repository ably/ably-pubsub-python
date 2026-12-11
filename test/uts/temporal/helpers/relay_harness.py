"""The relay harness of the Temporal UTS (``uts/temporal/helpers/relay_harness.md``).

Fakes for the relay activity and adapter tests (a channel pool, a source of Workflow Stream events and a
recording adapter), and the infrastructure of the relay workflow and ``start_ably_relay`` tests (a scripted
``ably.relay.route`` stub, a signal recorder workflow standing in for the source, and a fake stream).
"""

import asyncio
import contextlib
import logging
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

from temporalio import activity, workflow
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError

from ably.pubsub.server.temporal import create_relay_activities
from ably.pubsub.server.temporal._worker.relay_activity import RelaySourceItem
from ably.pubsub.server.temporal.workflow import AblyRelayWorkflow
from test.uts.temporal.helpers import workflow_harness
from test.uts.temporal.helpers.activity_harness import LogLine

RELAY_ROUTE = 'ably.relay.route'
SIGNAL_RECORDER = 'ablySignalRecorder'

# The attributes every LogRecord has, which are not a log line's attributes.
_RECORD_ATTRIBUTES = set(vars(logging.makeLogRecord({}))) | {'message', 'asctime', 'taskName',
                                                              'temporal_workflow', 'temporal_activity'}


# Fake channel and pool


class FakeChannel:
    def __init__(self, name):
        self.name = name
        self.published = []
        self.released = 0
        self.__held = None
        self.__error = None

    async def publish(self, name, data):
        self.published.append({'name': name, 'data': data})
        if self.__held is not None:
            await self.__held.wait()
        if self.__error is not None:
            raise self.__error

    def release(self):
        self.released += 1

    def hold_publishes(self):
        self.__held = asyncio.Event()

    def release_publishes(self):
        if self.__held is not None:
            self.__held.set()

    def fail_publishes_with(self, error):
        self.__error = error


class FakePool:
    """A channel pool. It has no open or close, so a test can see that the relay calls neither."""

    def __init__(self):
        self.channels = {}
        self.calls = []

    def get(self, name):
        self.calls.append(('get', name))
        if name not in self.channels:
            self.channels[name] = FakeChannel(name)
        return self.channels[name]

    def __getattr__(self, name):
        # Records any other call, such as open() or close(), so that a test can assert there was none.
        if name.startswith('__'):
            raise AttributeError(name)

        def call(*args, **kwargs):
            self.calls.append((name, args))
        return call


# Fake source


@dataclass
class FakeSourceRun:
    run_id: str
    events: list
    open: bool = False
    next: dict | None = None
    _changed: asyncio.Event = field(default_factory=asyncio.Event, repr=False)


def run_with(run_id, offsets, open=False, next=None):
    """A source run with route events at `offsets`, whose data is ``e<offset>``."""
    events = [{'topic': 'agent', 'offset': offset, 'data': f'e{offset}'} for offset in offsets]
    return FakeSourceRun(run_id, events, open, next)


class FakeSource:
    def __init__(self):
        self.runs = {}
        self.subscriptions = []
        self.wakes = []

    def append(self, run_id, event):
        run = self.runs[run_id]
        run.events.append(event)
        run._changed.set()

    def open(self, _source_workflow_id):
        """The `open_source` that the relay activity is created with."""
        return self

    async def subscribe(self, run_id, topics, from_offset):
        self.subscriptions.append({'runId': run_id, 'topics': list(topics), 'fromOffset': from_offset})
        run = self.runs[run_id]

        async def events():
            index = 0
            while True:
                matching = [event for event in run.events
                            if event['topic'] in topics and event['offset'] >= from_offset]
                if index < len(matching):
                    event = matching[index]
                    index += 1
                    yield RelaySourceItem(event['topic'], event['offset'], event['data'])
                    continue
                if not run.open:
                    return
                run._changed.clear()
                await run._changed.wait()

        source = self

        class Subscription:
            def __init__(self):
                self.events = events()

            async def wake(self):
                source.wakes.append(run_id)

        return Subscription()

    async def next_run(self, run_id):
        return self.runs[run_id].next


# Recording adapter


@dataclass
class RecordingAdapterLog:
    created: list = field(default_factory=list)
    calls: list = field(default_factory=list)
    written: list = field(default_factory=list)


class _RecordingAdapter:
    def __init__(self, log, on_write, handoff):
        self._log = log
        self._on_write = on_write
        self._handoff = handoff

    def write(self, event):
        self._log.calls.append(f'write:{event.offset}')
        self._log.written.append(event)
        if self._on_write is not None:
            self._on_write(event)

    async def flush(self):
        self._log.calls.append('flush')
        return {'handoff': self._handoff}

    async def close(self):
        self._log.calls.append('close')
        return {'handoff': self._handoff}


class _AbortableRecordingAdapter(_RecordingAdapter):
    def abort(self):
        self._log.calls.append('abort')


def recording_adapter(log, on_write=None, handoff='h1', with_abort=False):
    adapter_class = _AbortableRecordingAdapter if with_abort else _RecordingAdapter

    def factory(channel, checkpoint_handoff):
        log.created.append({'channel': channel.name, 'handoff': checkpoint_handoff})
        return adapter_class(log, on_write, handoff)
    return factory


def relay_activity(pool, adapters, source, clock=None):
    """The relay activity, reading from the fake `source`."""
    return create_relay_activities(pool, adapters, open_source=source.open, clock=clock)[RELAY_ROUTE]


# Log capture


class _LogCapture(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.lines = []

    def emit(self, record):
        level = {'WARNING': 'WARN'}.get(record.levelname, record.levelname)
        attributes = {key: value for key, value in vars(record).items() if key not in _RECORD_ATTRIBUTES}
        self.lines.append(LogLine(level, record.getMessage(), attributes))


@contextlib.contextmanager
def capture_workflow_log():
    """Captures the lines logged through `workflow.logger` while the block runs."""
    capture = _LogCapture()
    logger = workflow.logger.logger
    previous_level = logger.level
    logger.addHandler(capture)
    logger.setLevel(logging.DEBUG)
    workflow.logger.workflow_info_on_message = False
    try:
        yield capture.lines
    finally:
        logger.removeHandler(capture)
        logger.setLevel(previous_level)
        workflow.logger.workflow_info_on_message = True


# Relay workflow tests


def route_result(status, offset, run_id, completed_run_id=None, skipped=0, handoff=None):
    result = {'status': status, 'offset': offset, 'handoff': handoff, 'runId': run_id, 'skipped': skipped}
    if completed_run_id is not None:
        result['completedRunId'] = completed_run_id
    return result


@dataclass
class Gated:
    """A scripted result that the stub returns once `condition` holds."""

    condition: Any
    result: Any


def gated(condition, result):
    return Gated(condition, result)


SIGNALLED = 'signalled'


def route_done(index):
    return ('route_done', index)


# The signals each signal recorder received, keyed by its workflow ID.
_SIGNALS: dict[str, list] = defaultdict(list)


@workflow.defn(name=SIGNAL_RECORDER)
class SignalRecorderWorkflow:
    """Stands in for the source: records each ``ably.relay.completed`` signal, and closes when told to."""

    def __init__(self):
        self.closing = False

    @workflow.run
    async def run(self) -> None:
        await workflow.wait_condition(lambda: self.closing)

    @workflow.signal(name='ably.relay.completed')
    def completed(self, signal: Any) -> None:
        _SIGNALS[workflow.info().workflow_id].append(signal)

    @workflow.signal(name='close')
    def close(self) -> None:
        self.closing = True


class _RouteScript:
    def __init__(self, results, source_workflow_id):
        self.results = {index: list(route) for index, route in enumerate(results)}
        self.done = set()
        self.calls = []
        self.source_workflow_id = source_workflow_id

    def condition(self, condition):
        if condition == SIGNALLED:
            return bool(_SIGNALS[self.source_workflow_id])
        _, index = condition
        return index in self.done

    def stub(self):
        @activity.defn(name=RELAY_ROUTE)
        async def relay_route(input: Any) -> Any:
            info = activity.info()
            self.calls.append(workflow_harness.ActivityCall(
                RELAY_ROUTE, input, info.is_local, info.start_to_close_timeout.total_seconds() * 1000))
            index = input['routeIndex']
            script = self.results.get(index, [])
            if not script:
                self.done.add(index)
                raise ApplicationError(f'Route {index} has no scripted result left', non_retryable=True)
            result = script.pop(0)
            if isinstance(result, Gated):
                while not self.condition(result.condition):
                    await asyncio.sleep(0.05)
                result = result.result
            if not script:
                self.done.add(index)
            if isinstance(result, BaseException):
                self.done.add(index)
                raise result
            return result
        return relay_route


@dataclass
class RelayRun:
    relay: Any
    signals: list
    source_run_id: str
    log: list


class RelayWorkflowEnv:
    """Runs ``ablyRelayWorkflow`` with a scripted ``ably.relay.route``, and a signal recorder as its source."""

    def __init__(self, client):
        self.client = client
        self.task_queue = workflow_harness.new_task_queue()
        self.source_workflow_id = f'ably-source-{uuid.uuid4()}'
        self.source_run_id = None

    async def start_source(self):
        handle = await self.client.start_workflow(SIGNAL_RECORDER, id=self.source_workflow_id,
                                                  task_queue=self.task_queue)
        self.source_run_id = handle.result_run_id
        return handle

    def source_input(self, routes, activity_options=None):
        relay_input = {
            'sourceWorkflowId': self.source_workflow_id,
            'sourceRunId': self.source_run_id,
            'routes': routes,
            'checkpoints': {'checkpointBudget': 10},
        }
        if activity_options is not None:
            relay_input['activityOptions'] = activity_options
        return relay_input

    async def close_source(self):
        handle = self.client.get_workflow_handle(self.source_workflow_id)
        await handle.signal('close')
        await handle.result()

    async def run_relay(self, relay_input, results, before=None):
        """Starts the source, calls `before(env)` if given, and runs the relay with `relay_input`, which may
        be a function of the env, until it closes. `results` may also be a function of the env, for results
        that name the source's run."""
        script = _RouteScript([], self.source_workflow_id)
        with capture_workflow_log() as log:
            async with workflow_harness.worker(self.client, self.task_queue,
                                               activities={RELAY_ROUTE: script.stub()},
                                               workflows=[AblyRelayWorkflow, SignalRecorderWorkflow]):
                await self.start_source()
                if callable(relay_input):
                    relay_input = relay_input(self)
                if callable(results):
                    results = results(self)
                script.results = {index: list(route) for index, route in enumerate(results)}
                if before is not None:
                    await before(self)
                relay_id = f'ably-relay-{uuid.uuid4()}'
                # The relay's activity timeouts are capped at its execution timeout, so it has none (TMPRW2).
                handle = await self.client.start_workflow('ablyRelayWorkflow', relay_input, id=relay_id,
                                                          task_queue=self.task_queue)
                task_failure = await workflow_harness.wait_closed(self.client, relay_id, handle.result_run_id)
                relay = workflow_harness.WorkflowRun(relay_id, handle.result_run_id, self.client,
                                                     task_failure=task_failure)
                if task_failure is None:
                    try:
                        await handle.result()
                    except WorkflowFailureError as err:
                        relay.failure = err
                relay.history = await handle.fetch_history()
                relay.calls = list(script.calls)
                relay.scheduled = await workflow_harness._scheduled(self.client, relay.history)
                with contextlib.suppress(Exception):
                    await self.client.get_workflow_handle(self.source_workflow_id).terminate('test over')
        return RelayRun(relay, list(_SIGNALS.pop(self.source_workflow_id, [])), self.source_run_id, list(log))


# start_ably_relay tests


class _FakeTopic:
    def __init__(self, stream, name):
        self.__stream = stream
        self.__name = name

    def publish(self, data):
        self.__stream.published.append({'topic': self.__name, 'data': data})


class FakeStream:
    """Stands in for a Workflow Stream, recording each ``topic(name).publish(data)`` call."""

    def __init__(self):
        self.published = []

    def topic(self, name):
        return _FakeTopic(self, name)
