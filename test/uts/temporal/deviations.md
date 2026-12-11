# Temporal deviations

Where the tests of the Temporal integration, `ably.pubsub.server.temporal`, depart from the Universal Test
Specifications in `uts/temporal/`, and why. They are kept apart from [../deviations.md](../deviations.md),
whose counts cover the REST, realtime and objects tiers, because the integration needs the `temporal`
extra and Python 3.11 or later, and these tests are not collected without it.

Of **129 Test IDs** (124 unit, 5 integration), each derived as one test: 126 pass and 3 are gated behind
`RUN_DEVIATIONS`. Run them with:

```
uv run --frozen --extra crypto --extra dev --extra temporal pytest test/uts/temporal -q
```

The workflow-side tests and the integration tests start one local Temporal dev server for the session
(`WorkflowEnvironment.start_local()`). The integration tests also need the Ably sandbox.

## UTS Spec Errors

### TMPR5's assertion names the wrong case

`temporal/unit/TMPR5/invalid-options-0` says the second case's failure message contains `route 1`, but the
second case is `routes: "chat"`, which has no route. The third case is the one with an invalid route 1, so
the test asserts that case's message.

### TMPW1d's setup cannot authenticate

`temporal/unit/TMPW1d/abandon-on-cancel-0` points the client at a local server with `tls: false` and a
key. Both SDKs refuse Basic auth over plain HTTP (40103), so the test uses token auth. The specification
should say so.

### TMPW7e assumes an empty device-save response parses

`temporal/unit/TMPW7e/no-warning-0` answers every request with `{}`. ably-js accepts that for
`deviceRegistrations.save`, but ably-python's `DeviceDetails.from_dict` needs an `id`, so the test
answers the save with the device.

### TMPRA1b's pool without `get` is JavaScript-specific

`temporal/unit/TMPRA1b/invalid-relay-options-0` passes `{ pool: {} }` as a pool without a `get` method. A
Python dict has `get`, so the test passes `object()`. The specification could say "an object without a
`get` method".

## Failing Tests

Each is gated with `@deviation`, and fails when enabled.

### The REST client has no LiveObjects over REST

ably-python's REST client has no `channel.object.get()` or `publish()`, so the worker registers no
`ably.channel.object.*` activities (`UNSUPPORTED_ACTIVITIES`).

- `temporal/unit/TMPB4b/other-binary-base64-0`
- `temporal/unit/TMPW2c/object-bytes-decoded-0`

### A non-Ably error response gets a code of status × 100

`temporal/unit/TMPF2a/null-code-0`: for an error response with no Ably error code, such as a 502 from a
proxy, `AblyException.raise_for_response` sets the code to `status_code * 100` (50200), so
`AblyErrorDetails.code` is 50200 rather than `null`. The integration cannot tell that code from one Ably
sent.

## Adapted Tests

### Python names (TMP3b)

Methods, attributes and keyword arguments are snake_case throughout: `get_message`, `update_message`,
`batch_publish`, `has_next()`, `status_code`, `push.admin.device_registrations`,
`live_activity.start`, `TemporalAblyHttpClient(idempotent_publishing=...)`,
`object.publish(op, idempotent_publishing=...)`, `start_ably_relay(stream, routes=...,
complete_timeout_ms=...)`. Error messages name the Python method (`get_message()` in
`temporal/unit/TMPN4d/invalid-serial-argument-0`, `update_message()` in
`temporal/unit/TMPN6a/invalid-message-0`). Names that cross the activity boundary keep their JavaScript
form (TMP3c): activity names, input and result fields, and the operation names in activity summaries,
such as `batchPublish (2 channels)`.

### Activity options are in Python's form

`activity_options` and `local_activity_options` take what `workflow.execute_activity()` takes
(`start_to_close_timeout=timedelta(...)`, `retry_policy=RetryPolicy(...)`). The relay's
`activityOptions` cross to the relay workflow in the TypeScript SDK's JSON form, with durations in
milliseconds (`temporal/unit/TMPR6/start-child-0` asserts `heartbeatTimeout: 10000` where the
specification has `"10 seconds"`), and the relay workflow reads either form
(`temporal/unit/TMPRW2/activity-options-0`).

### Language errors

- `temporal/unit/TMPC2d/both-options-task-failure-0`: setting both option sets raises `ValueError`, Python's
  standard error for an invalid argument value. The test reads the type from the `WorkflowTaskFailed` event.
- `temporal/unit/TMPRA1b/invalid-relay-options-0`, `temporal/unit/TMPW1b/invalid-client-options-0`: `TypeError`, including for
  missing keyword-only options.
- Cancellation is `asyncio.CancelledError`, as Python's Temporal SDK delivers it:
  `temporal/unit/TMPW6/cancelled-not-ably-error-0`, `temporal/unit/TMPW1d/abandon-on-cancel-0`,
  `temporal/unit/TMPRA8b/cancellation-0`, `temporal/unit/TMPRA8d/cancel-during-flush-0`.
- `temporal/unit/TMPRD4c/publish-failure-0`: the specification's `ErrorInfo` is an `AblyException`.
- `temporal/unit/TMPW4a/auth-callback-retryable-1`: the `auth_callback` raises, rather than calling back
  with an error, and the REST client wraps it as 40170.

### The Python worker omits the activities its REST client cannot perform

`patchMessage`, `object.get`, `object.publish`, `createApnsBroadcast` and `liveActivity.*` (TMPA2c allows
only the push ones to be left out). The workflow side still has them.

- `temporal/unit/TMPW1c/registers-activities-0` expects `ActivityNames` minus `UNSUPPORTED_ACTIVITIES`.
- `temporal/unit/TMPW7a/not-idempotent-warning-0` drops its `patchMessage` case, and
  `temporal/unit/TMPW7e/no-warning-0` its `object.publish` case.

### Harness differences

- Workflow-side tests run their workflows without the sandbox, so that a test's body can be a closure, and
  hand the body's result back in memory, so that it is compared as a Python value such as `bytes`. The
  integration tests run in the sandbox, through the plugins' workflow runner.
- `temporal/unit/TMPF4*`: Python chains causes through `__cause__`, so the tests build the chain that way,
  and JavaScript's `undefined` is `None`.
- `temporal/unit/TMPW5/heartbeat-half-timeout-0`: each run has its own activity context, so the second run's
  heartbeats are asserted to be 0 rather than a shared total of 4.
- `temporal/unit/TMPW3/channel-released-0`: RSN2's `exists()` is `name in client.channels`.
- `temporal/unit/TMPRA6b/idle-checkpoint-0`, `temporal/unit/TMPRA6c/deadline-checkpoint-0`: the tests let
  the activity schedule its timer before advancing the `FakeClock`.
- `temporal/unit/TMPRA5b/async-write-0`: the "resolved future" is the coroutine an `async def write()`
  returns. `temporal/unit/TMPRA4/relay-to-completion-0`: the event is a `RelayEvent` dataclass.
- `temporal/unit/TMPR8d/complete-timeout-0`: the dev server does not skip time, so the test waits the real
  timeout of 1 second.
- `temporal/integration/TMPB5/binary-round-trip-0`: the workflow compares the bytes itself, since `bytes`
  cannot be a JSON workflow result.
- `temporal/integration/TMPR8f/relay-end-to-end-0`: ably-python has no realtime channel pool, so the test
  lends the channels of one realtime client through a pool of its own.

## Mock Infrastructure Limitations

None.

## Implementation choices that the specification leaves open

These are not test deviations, but they affect whether a Python worker and a JavaScript workflow (or the
reverse) agree, and should be settled in the specification:

- **Read activities use the HTTP layer.** The REST client's read methods take fixed parameters, return
  objects with no dict form, and keep no `current` link, so the paginated activities, `status`,
  `getMessage`, `batchPresence` and `request` make the request through `client.http` and decode the data
  as the REST client does. Message and presence `action` is therefore the wire number, where ably-js
  returns its string form (`message.create`, `present`). TMPA4 names the fields but not their values.
- **`batchPresence` returns a list of one batch result**, as ably-js does, although ably-python's
  `batch_presence()` returns one `BatchResult`. The specification should fix the shape.
- **Update, delete and append decode the message data first**, because ably-python's `_send_update` sends
  `data` without its `encoding` (TMPB2c asks for both unchanged).
- **The relay's `activityOptions`** cross a process boundary with no defined form (see above).
- **The workflow sandbox** needs the `ably` package passed through, which the plugins do through their
  workflow runner. This is Python-specific, and could be a `[Python]` spec point.
