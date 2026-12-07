# Telemetry And Admission

## Contents

- [Sanitized execution telemetry](#sanitized-execution-telemetry)
- [Bounded endpoint admission](#bounded-endpoint-admission)
- [Measure admission waits and correlate launches](#measure-admission-waits-and-correlate-launches)

Both features are opt-in. Neither name is exported from the `pywhales`
package root; import them from `pywhales.telemetry` and `pywhales.admission`.
Without them, ordinary `DockerClient` calls are unchanged.

## Sanitized Execution Telemetry

```python
from pywhales import DockerClient
from pywhales.telemetry import CompletionRecord, TelemetryRecord


def observe(record: TelemetryRecord) -> None:
    if isinstance(record, CompletionRecord):
        print(record.family, record.outcome, record.duration_seconds)


client = DockerClient(telemetry_observer=observe)
```

Set `telemetry_observer` on `DockerClient` or `ClientConfig` to receive
immutable `LaunchRecord`, `CompletionRecord`, and `RefusalRecord` objects from the shared captured,
streaming, and direct archive execution paths. This isn't a guarantee that every
possible subprocess path is audited. The observer is snapshotted by reference at each
launch, alongside the rest of the execution policy; later config mutations
affect only new launches, not a stream already in progress. There's no
monitoring dependency, global observer, background worker, or network export
by default.

The vocabulary is closed and currently at `schema_version=11` for launch,
completion, refusal, and admission decision records. On execution records, `family` is
`"captured"`, `"stream"`, `"archive_load"`, or `"archive_save"`, describing
the shared execution path, never something inferred from argv; see
[Registry transfers and archives](registry-and-archives.md) for exactly
which image operations use the archive families. `outcome` on
`CompletionRecord` is `"success"`, `"failure"`, `"timeout"`, `"closed"`,
`"cancelled"` (an `ObservationCancelled`), or `"limit"` (an
`ObservationLimitError` after launch, including a `max_total_stream_bytes`
overflow, a `max_total_stdin_bytes` or shared `max_total_io_bytes` limit, a
`max_total_archive_stderr_bytes` overflow, or a post-start `native_argv` failure;
also a `StreamBufferLimitError` for a stream record or retained stderr bound).
`ObservationTimeout` and `DockerTimeout`
stay `"timeout"`; `KeyboardInterrupt` and ordinary builtin `BufferError` stay
`"failure"`. A stream reports the outcome of the error it delivers
(deadline, then scope stop, then reader error), and `close()` keeps a stop
recorded before it, such as a set cancel token; with none it reports
`"closed"`. The selected outcome and stop reason stay paired through cleanup and
close; a later close doesn't replace an already selected stop. Each launch
attempt has one opaque random `attempt_id`, shared with
at most one completion. `LaunchRecord.admission_id` is the innermost observed
admission's opaque ID, or `None` outside one; join completion to launch by
`attempt_id`. Completion records don't repeat the admission ID.

An observation cancellation, deadline or limit exception escaping launch
preflight emits exactly one `RefusalRecord` (`phase="refusal"`), then re-raises
the original exception before any spawn. Its fields are fixed `family`, opaque
`attempt_id`, optional `admission_id` and `stop_reason`, schema version, phase,
and a closed
`outcome` of `"cancelled"`, `"timeout"`, or `"limit"`. There is no matching
launch/completion, duration, byte count or return code. Earlier argument
validation and environment-resolution failures stay outside this contract;
an observation rejected at scope entry also hasn't reached launch preflight.
A depleted `max_total_launch_attempts` allowance produces a `"limit"` refusal
with no launch/completion or upload input read; the refused reservation consumes
no allowance. A saturated `max_concurrent_children` budget likewise refuses with
`"limit"` before spawn, without consuming a launch attempt or child slot. The
records include a closed `stop_reason`, never the limit value, demand, or
exception text.
A native argv failure after launch telemetry starts instead keeps its launch
and `"limit"` completion.

`CompletionRecord` and `RefusalRecord` have keyword-only
`stop_reason: StopReason | None = None`; import `StopReason` from
`pywhales.telemetry`. Runtime records distinguish a local CLI deadline as
`command_timeout`, an observation deadline as `scope_timeout`, and cancellation
as `cancelled`. Observation limit reasons are `nul`, `argv`, `environment`, `native_argv`,
`native_environment`, `native_limit_unknown`, `native_string`, `native_total`,
`response`, `total_response`, `total_stream`, `total_stdin`, `total_io`,
`total_references`, `total_launch_attempts`, and `concurrent_children`.
`StreamBufferLimitError` categories `output_record` and `stderr_history` map to
`buffer_output_record` and `buffer_stderr_history`, both with outcome `limit`.
Unknown observation limit reasons map to `other_limit`, so arbitrary reason text
never reaches records or counter keys. Success, ordinary failure (including builtin `BufferError`),
and a close without a selected stop have `None`. Launch and admission decision
records have no stop-reason field. This adds attribution without changing the
existing outcome categories or launch/refusal correlation.

A client-level `max_captured_output_bytes` overflow, in a captured launch outside
an observation scope, while non-streamed `logs()` collect text, while
`image.load()` reads its output or while a failed `image.save()` reads its
stderr, raises `ObservationLimitError` with reason `response` and records one
`limit` completion with stop reason `response`; a failed save's `stderr_bytes` is
the limit plus the one detection byte. It adds no stop reason or schema field.
See [Cap captured output](client-and-errors.md#cap-captured-output).

Archive diagnostic overflow raises `ObservationLimitError` with reason
`total_archive_stderr`, but records and exporter counters use existing
`other_limit`. The allowance adds no telemetry reason or schema field. It counts
actual direct-archive stderr reads, including after reap; see
[Bound archive diagnostics](registry-and-archives.md#bound-archive-diagnostics)
for concurrent output draining, error precedence and cleanup.

A post-exit drain that `post_exit_drain_idle_timeout` ends isn't a stop. The
launch completes with the CLI's own result, `"success"` or `"failure"`, and
`stop_reason` `None`; the idle expiry itself never reports `"timeout"` or
`"limit"` (a client output cap that the drained stderr overflows still does, as
above). See
[Bound post-exit draining](client-and-errors.md#bound-post-exit-draining). With
`stream_stderr_retention_bytes` set, an owned stream keeps only the newest
stderr bytes, so its stderr history can't hit the buffer limit: no
`stderr_history` limit stop occurs and `buffer_stderr_history` isn't reported
for it. `output_record` limits behave as before, and records still never carry
stderr text.

This covers captured execution, process streams, byte/iterator image load, and
lazy archive save. A lazy save emits its archive refusal only at first iteration
with that launch's snapshotted observer; eager image inspection can independently
emit captured records. Filename-based transfers retain their regular families.
With no execution observer, refusal handling adds no telemetry IDs, clocks or
callbacks. Ordinary callback exceptions cannot replace the refused exception.

Records never include commands, arguments, endpoint addresses, environment
keys or values, endpoint aliases, pressure-class names, callables,
stdin/stdout/stderr payloads, or exception text, even with
`raw_diagnostics=True`. `CompletionRecord` adds `duration_seconds` (monotonic,
including stream consumer pauses until exhaustion/failure/close),
`stdout_bytes`/`stderr_bytes`/`stdin_bytes` (raw byte counts, `None` when
unobserved, never a fabricated zero), and `return_code` (the reaped local
process status, `None` on spawn failure). Execution duration isn't admission queue
wait, Docker daemon task duration, or application readiness; admission decisions
measure their own wait separately below. A callback's own
printed/logged output is the application's responsibility, not sanitized by
this contract.

`stdin_bytes` counts bytes actually accepted by successful writes to the local
CLI's stdin pipe, including partial acceptance before a failure. It doesn't count
bytes merely yielded by an input iterator and doesn't prove consumption by the
CLI or Docker daemon. An observed empty pipe is `0`; an unobserved channel is
`None`. The same accepted-write measurement charges nested observation stdin
and shared IO budgets; reaching the exact budget at EOF succeeds, while further
nonempty input reports `"limit"` without writing past it. See
[Bound archive uploads](registry-and-archives.md#bound-archive-uploads).

A stream completes only when its consumer exhausts it, observes a terminal
error, or closes it, or after garbage collection of a dropped stream, which a
background thread closes; a bare loop `break` doesn't promise a completion record.
Observers run synchronously on the launching/consuming/closing thread, must
be quick, thread-safe, and non-reentrant, and must not mutate execution state. An ordinary
`Exception` raised by the observer is contained without being logged and
can't replace a command result.

```python
from pywhales import DockerClient
from pywhales.telemetry import BoundedExporter, TelemetryRecord


def sink(record: TelemetryRecord) -> None:
    print(record)


exporter = BoundedExporter(sink, capacity=256, drop_policy="drop_newest")
client = DockerClient(telemetry_observer=exporter)
try:
    client.ps()
    exporter.flush()
finally:
    exporter.shutdown(flush=True)
```

`BoundedExporter` is an optional thread-safe buffer, not a worker or
transport. It requires a positive integer `capacity` and the explicit
`drop_policy="drop_newest"`; when full, the newest record is dropped and
`dropped` increments. `flush()` exports one finite snapshot and blocks on the
sink; `shutdown(flush=True)` exports the final snapshot and stops admitting
new records, while `shutdown(flush=False)` discards pending records as
dropped. A sink must not recursively call `flush()` or `shutdown()`. Close or
exhaust owned streams before shutdown if their completion records still
matter.

`queued` and `export_errors` expose buffer/sink status. Launch, completion,
refusal, and admission decision records can be dropped independently: don't assume every
exported launch has an exported completion or decision. The application owns
flushing, sink privacy, and shutdown.

`exporter.stop_reason_counts` returns a detached immutable mapping with every
`StopReason` key present, including zero counts. It counts each offered
completion or refusal with a non-`None` reason before deciding whether to queue
or drop it, including overflow and offers after shutdown. Offering the same
record again increments again: these aren't unique-attempt or successful-export
counts. `flush()`, sink failure, and shutdown discard don't recount offers or
erase totals. Launch, admission decision and reasonless records don't increment
them. Each snapshot stays unchanged as later offers arrive. With telemetry
disabled there are no execution/admission IDs, telemetry clock reads, callbacks,
or exporter counter updates; normal admission snapshots still work. See the
[no-engine probes](validation.md) before assuming these APIs are installed.

## Bounded Endpoint Admission

```python
from pywhales import DockerClient
from pywhales.admission import (
    AdmissionOwner,
    ClassLimit,
    EndpointIdentity,
    PressureClass,
    SaturationPolicy,
)

client = DockerClient()
control = PressureClass("control")
owner = AdmissionOwner(
    EndpointIdentity("primary"),
    {control: ClassLimit(active=2, pending=4, policy=SaturationPolicy.WAIT)},
    owner_pending_demand_capacity=8,
    owner_demand_capacity=4,
)

containers = owner.request(control, queue_timeout=5.0).call(client.ps)
```

`pywhales.admission` is an application-owned layer for limiting work routed
through it. It doesn't hook into `DockerClient` automatically; only
operations explicitly wrapped with `owner.request(...)` count toward a
class's limits. Choose pressure classes and `ClassLimit(active=..., pending=...)`
yourself; PyWhales doesn't classify operations for you. Endpoint and class
identifiers are safe ASCII tokens (at most 64 characters); don't put
credentials in them. Use the same `AdmissionOwner` instance for every call
that must share one budget: equal identity strings on separate owner objects
don't combine their counts.

Each reservation carries an application-defined `demand`, defaulting to `1`.
`ClassLimit(..., demand_capacity=50)` optionally caps a class's total active
demand separately from its active-slot count; the default `None` leaves it
unbounded. `owner.request(control, demand=3)` reserves 3 units up front.
When active capacity is unavailable, `SaturationPolicy.WAIT` waits in a
bounded FIFO pending queue (an optional `queue_timeout` bounds that wait
separately from any local CLI deadline); `SaturationPolicy.REJECT` rejects
immediately instead. A full WAIT pending queue rejects new requests; there's
no overflow queue.

`AdmissionOwner(..., owner_demand_capacity=4)` adds an optional cap on active
declared demand summed across all classes on that exact owner. `None` is
unbounded; a supplied value must be a positive exact integer, never a boolean,
float or zero. Fast grants, queued head grants and resize growth must fit both
the class limits and this owner cap under the same owner lock; exact fits
succeed. Initial demand above either configured active-demand cap raises
`ValueError` from `request()` before activation, so impossible work never queues.

Under `REJECT`, when the class is otherwise ready but owner active capacity is
insufficient, `AdmissionRejected.reason` is
`RejectionReason.OWNER_DEMAND_FULL` (`"owner_demand_full"`). Class occupancy,
class demand or a class queue still take precedence as `BUSY`. Under `WAIT`,
work queues under the separate pending-count and class/owner pending-demand
bounds and can proceed when owner capacity frees. There is no cross-class FIFO
or scheduler; head-only FIFO remains within each class.

`AdmissionOwner(..., fair_owner_demand=True)` is a keyword-only option, off by
default, and it does nothing unless `owner_demand_capacity` is set. Without it,
a class that keeps arriving can take owner capacity ahead of another class's
queue head that's waiting only for that capacity. With it, a request is refused
owner demand when its demand, the active owner demand and the demand of every
head of another class that arrived earlier and waits only for owner capacity (its
own class limits would admit it) don't fit together. For example, if a `bulk`
head needing 3 units waits while `control` holds 3 of 4, a new `control`
request for 1 unit is refused instead of overtaking it. This covers immediate
grants and queued heads. A head blocked on its own class limits reserves
nothing. A refused request follows its class policy: `REJECT` raises
`AdmissionRejected` with `RejectionReason.OWNER_DEMAND_FULL`
(`"owner_demand_full"`, counted by `rejected_owner_demand_full`), and `WAIT`
queues it. The option adds no outcome, counter or telemetry value, and no
cross-class queue; grants within a class stay head-only FIFO.

```python
bulk = PressureClass("bulk")
fair_owner = AdmissionOwner(
    EndpointIdentity("primary"),
    {
        control: ClassLimit(active=2, pending=0, policy=SaturationPolicy.REJECT),
        bulk: ClassLimit(active=2, pending=4, policy=SaturationPolicy.WAIT),
    },
    owner_demand_capacity=4,
    fair_owner_demand=True,
)
```

`ClassLimit(..., pending_demand_capacity=20)` separately caps the sum of declared
demand waiting in that queue, not active demand or pending request count. It
accepts nonnegative integers excluding booleans; `None` is unbounded. An exact
fit queues, and zero still allows immediate admission when the active slot and
demand limits allow it. When queueing is needed, busy rejection and pending-count
fullness take precedence over the distinct
`AdmissionRejected.reason is RejectionReason.PENDING_DEMAND_FULL` (import both
names from `pywhales.admission`; the enum value is `"pending_demand_full"`). A refused callable or stream
factory never runs. Queue cancellation, timeout, closure and grants remove pending
demand; active resizing does not consume this queue-only allowance. FIFO head
blocking remains unchanged.

`AdmissionOwner(..., owner_pending_demand_capacity=8)` optionally caps the sum of
queued declared demand across all classes on that exact owner. It accepts only
nonnegative exact integers (no booleans); `None` is unbounded. Exact fits queue;
immediate grants bypass it, even at zero. It doesn't cap active demand, active
slots, or resizing. Admission checks closure/reentry and the immediate-grant path
first, then REJECT-policy busy/owner-active rejection, class pending-count
fullness, class pending-demand fullness, and finally owner pending-demand
fullness. The last rejects with
`RejectionReason.OWNER_PENDING_DEMAND_FULL` (`"owner_pending_demand_full"`) without
running the callable or stream factory. Grants, cancellation, timeouts, and
closure return queued capacity. FIFO remains local to each class, with no
cross-class FIFO or scheduler; equal endpoint aliases on different owners don't
share this budget.

`owner.request(...)` returns an inert, single-use handle. Calling `call()` or
`stream()` on it attempts admission and only then runs the supplied callable.
`request.cancel()` can stop a still-pending wait from another thread;
successful cancellation guarantees the callable never starts, but once admitted,
`cancel()` returns `False` and can't undo the operation.

```python
with owner.request(control).stream(
    lambda: client.image.pull(["alpine:3.22", "busybox:latest"], stream_logs=True)
) as records:
    for image, chunk in records:
        print(image, chunk)
```

`stream()` requires a factory returning a context manager yielding an
iterator; the permit stays held until exhaustion, an observed failure, or an
explicit close completes source cleanup and any in-flight read unwinds. A bare
`break`, local child exit, or unobserved source failure doesn't release it.
Dropping the stream releases it only after garbage collection, when a
background thread closes the stream the same way.
If building the admitted stream fails after the factory's source was entered (for
example, the background thread that closes dropped streams can't start),
PyWhales exits that source with the failure, releases the permit once as failed,
and raises the original error; a source cleanup failure joins it in a
`BaseExceptionGroup`. A factory that raises, or a source whose entry fails,
still releases the permit, and a source that never finished entering isn't
exited.
A plain generator needs wrapping in `contextlib.closing` inside the factory.
Use `stream()`, not `call()`, when returning an owned stream: `call()` releases
its permit as soon as the callable returns. One stream permit covers all direct
children of a composite source, not one permit per transfer worker.
`image.pull([], stream_logs=True)` is already context-managed and closeable,
even though it launches nothing; no wrapper is needed for that result.

An active reservation from `call()` or an open `stream()` can resize its
demand in place with `try_resize(new_total)`, available on both the original
request handle and the returned stream handle, since they share one
reservation. For an active reservation, shrinking or equal demand succeeds;
growth returns `False`, unchanged, if any request is pending in that class or
the class or owner active demand would exceed capacity. When
`owner_demand_capacity` is set, growth also yields to pending work in any other
class, even if the new total would fit; unset, other classes' queues don't
block growth. Invalid totals (including booleans, nonintegers, nonpositive
values, or a total above class or owner capacity) raise `ValueError`.
Before admission, after release, or once stream cleanup
begins, valid resize attempts raise `RuntimeError` through either handle.
`try_resize` never waits and never releases/reacquires the active slot.

`owner.snapshot()` returns immutable, payload-free endpoint/class snapshots:
active/pending request counts, outcome counts, and request high-water marks;
the separate `demand` snapshot tracks active/pending demand and independent
demand high-water marks. These are local logical reservations, not daemon CPU,
memory, subprocess counts, or a cross-process quota.
The class outcome snapshot's `rejected_pending_demand_full` counts that rejection
separately with the existing saturating-counter behavior, as does
`rejected_owner_pending_demand_full` on the class whose request was rejected.
`rejected_owner_demand_full` separately counts owner active-demand refusals with
the same saturation behavior; observed admission decisions use
`outcome="owner_demand_full"`.

`owner.close()` permanently rejects new work and wakes pending callers, but
doesn't cancel active calls or close their streams. After closing owned streams,
`owner.wait_drained(timeout=5.0)` returns whether all active permits drained.
Stream cleanup failures propagate; an independent body and cleanup failure are
preserved together in a `BaseExceptionGroup`.
Active owner demand remains reserved through source exit and any in-flight read,
including failing cleanup, and releases with the permit only after cleanup
finishes. Local child exit, pending cancellation/timeout and owner closure don't
free active demand. Queue-only demand allowances and the local observation
child-slot budget have separate lifetimes.

Each queued request waits on its own wakeup, and nothing broadcasts to the whole
queue. A release, shrink, grant, cancel, timeout or `close()` wakes only what
can act on it: class heads that can now be granted, the request a cancel,
timeout or `close()` ended, and, on release, `wait_drained()` callers. A request
behind its class head isn't woken just to wait again. With
`owner_demand_capacity` set, the classes share one pool, so only the oldest
grantable head across classes wakes, and its grant or departure wakes the next.
Without it, every grantable head wakes. Grants stay head-only FIFO within a
class: a head that doesn't fit still blocks smaller followers behind it.

For sequential work, `owner.iter_calls(control, operations)` consumes an iterable
of callables lazily, admitting one at a time; it isn't a parallel scheduler.
Reentering the same owner from an operation it already admitted fails in the
calling context: treat a composite operation as one admission, not nested
ones.

## Measure Admission Waits And Correlate Launches

Configure both observers to receive decisions and the launches or preflight refusals they admit. They
can use the same callable or `BoundedExporter`:

```python
from pywhales import DockerClient
from pywhales.admission import (
    AdmissionOwner,
    ClassLimit,
    EndpointIdentity,
    PressureClass,
    SaturationPolicy,
)
from pywhales.telemetry import (
    AdmissionDecisionRecord,
    LaunchRecord,
    RefusalRecord,
    TelemetryRecord,
)

records: list[TelemetryRecord] = []
client = DockerClient(telemetry_observer=records.append)
control = PressureClass("control")
owner = AdmissionOwner(
    EndpointIdentity("primary"),
    {control: ClassLimit(active=2, pending=4, policy=SaturationPolicy.WAIT)},
    telemetry_observer=records.append,
)
containers = owner.request(control, queue_timeout=5).call(client.ps)
decisions = {
    record.admission_id: record
    for record in records
    if isinstance(record, AdmissionDecisionRecord)
}
for record in records:
    if (
        isinstance(record, (LaunchRecord, RefusalRecord))
        and record.admission_id is not None
        and record.admission_id in decisions
    ):
        decision = decisions[record.admission_id]
        print(record.attempt_id, decision.outcome, decision.duration_seconds)
```

The owner's `telemetry_observer` is keyword-only and defaults to `None`, separately
from the client's launch observer. Each activated request produces one immutable
`AdmissionDecisionRecord` (`phase="admission"`): opaque `admission_id`, closed
`outcome`, and nonnegative monotonic `duration_seconds` from activation to the
decision, including lock/queue wait. Schema-11 outcomes are `granted`, `busy`,
`queue_full`, `pending_demand_full`, `owner_pending_demand_full`, `owner_demand_full`, `closed`,
`queue_timeout`, `cancelled`, and `failed` (including reentry failure).
`granted` records admission, not successful execution of the callable. Cancelling
an inert request before activation emits nothing. With no owner observer, no
admission IDs, callbacks, or extra clock reads are added; snapshot counters keep
their existing meanings.

Decisions are committed under the owner lock but observers run outside all owner
and stream locks, on the deciding thread (which may be the cancelling/closing
thread). Ordinary observer exceptions don't change admission results or interfere
with permit release. Keep callbacks quick and thread-safe as for execution telemetry.

Launches and preflight refusals during the admitted call, stream factory, source entry, every `next()`,
and source exit carry its ID. Nested different owners use the innermost ID and
restore the outer ID on exit; an inner owner without an observer uses `None`.
Outside admission the ID resets to `None`. Returning an unconsumed stream from
`call()` doesn't extend admission: use `stream()` for lifecycle correlation and
permit ownership. IDs correlate local records, not endpoints or daemon work;
decision records contain no endpoint alias, pressure-class name, or exception
text. With an exporter, drain owned streams before shutdown and tolerate missing
joins when individual records are dropped.
