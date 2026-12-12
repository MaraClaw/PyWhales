# Registry Transfers and Archives

`docker.pull`, `docker.push`, `docker.save`, and `docker.load` are aliases of
`docker.image.pull`, `docker.image.push`, `docker.image.save`, and
`docker.image.load`. They move images between the daemon, a registry, and
local tar archives.

## Pull And Push

```python
from pywhales import docker

image = docker.pull("alpine:3.22")
images = docker.pull(["alpine:3.22", "busybox:latest"])
docker.push("example.registry/app:release")
```

Iterable references are deduplicated in first-seen order before transfer.
Blocking calls run eagerly: one reference pulls or pushes during the call;
several unique references use up to four concurrent workers. `pull([])`
returns `[]` without starting a CLI. `push([])` returns `None`, even with
streaming; this is a deliberate asymmetry between the two methods, not a bug
to normalize away.

`pull([], stream_logs=True)` instead returns an empty context-managed, closeable
stream without executable lookup or a CLI launch. Its `close()` is idempotent;
it no longer needs a `contextlib.closing` wrapper. This doesn't change blocking
`pull([]) == []` or `push([]) is None`, even with push streaming enabled.

```python
with docker.pull([], stream_logs=True) as progress:
    assert list(progress) == []
progress.close()  # safe after context exit too
```

Inside `observation()`, multiple-reference pull and push size their fanout to
the tightest remaining enclosing `max_concurrent_children` allowance, capped at
four; one remaining slot serializes transfers. Unobserved or child-unbounded
scopes still use four workers. Blocking calls size in the caller's context.
Lazy multi-image streams read the allowance at first consumption in their
snapshotted creation context, even after that scope exits. Sizing reserves no
slots: a sibling can still consume capacity before launch and cause immediate
`ObservationLimitError("concurrent_children")`. With zero slots the first launch
is refused normally, without waiting or consuming a launch attempt.

`push` batch-inspects every deduplicated reference before starting any
transfer, including streamed ones, so a missing local image raises
`NoSuchImage` before a registry connection is attempted.

| Call | Blocking result | `stream_logs=True` result |
| --- | --- | --- |
| `docker.pull("x")` | `Image` | Owned `(image_reference, bytes)` stream |
| `docker.pull(["x", "y"])` | `list[Image]`, even for one unique reference | Owned stream across up to four workers |
| `docker.push("x")` | `None` | Owned `(image_reference, bytes)` stream |
| `docker.push(["x", "y"])` | `None` | Owned stream, or `None` for `[]` |

A blocking `pull` of several unique references resolves its returned handles
after the transfers finish, with one batch `image.inspect` for all of them.
Every snapshot is checked against its requested reference (image ID, normalized
tag, or digest alias), and the handles come back in request order. If a
snapshot can't be matched, the call raises `ParsingError`; the transfers have
already completed by then. A single string or one unique reference keeps its own
inspect, so that handle is keyed by the image ID, never the tag. The batch
inspection sits outside the `timeout` budget, as described below.

Streaming starts eagerly for one unique reference; for several, workers start
on first consumption of the stream, not at construction or context entry, and
at most four concurrent transfers run at once. A bare loop `break` doesn't
close the stream; exhaust it, use its context manager, or call `close()`.
A dropped stream is closed only after garbage collection; an unclosed
multi-reference stream doesn't delay interpreter exit, but its local CLIs
aren't reaped then.
For a multi-reference stream, the first worker's error stops sibling and
queued transfers without waiting for further consumption; that error is
delivered once through iteration, including after an explicit `close()`.
Closing cancels only local CLI processes, not registry pushes or daemon-side
transfers already in progress.

`pull` and `push` both accept a keyword-only `timeout` in positive finite
seconds, timed from each transfer subprocess's own launch and replacing
`default_timeout` for that call. `None` inherits the client default rather than
disabling it. Both validate it before anything else, so a boolean, zero,
negative, or nonfinite value raises `ValueError` before references are consumed
or inspected, even for `[]`; a valid value with `[]` keeps the empty results
above. Every blocking pool task gets a fresh deadline, and so does every lazy or
queued stream child once its worker launches it, never measured from queueing
or stream creation. Once a child CLI has launched, its deadline keeps advancing
while nobody iterates. `quiet=True` can't be combined with `stream_logs=True`
on either call.

`push`'s batch inspection, any image inspection around a pull, and executor
queueing sit outside the explicit budget; a configured client default still
governs those inspections as their own launches. Expiry kills and reaps only the
local transfer CLI and raises `DockerTimeout` with retained partial output, not
a replay of progress already delivered. It doesn't undo a registry or daemon-side
change. A child's
`DockerTimeout` in a multi-reference stream is that stream's first worker error,
so the delivery rules above apply and the stream stays closeable.

Inside `observation()`, blocking pull/push calls need `quiet=True` so both output
pipes are captured; `stream_logs=True` instead works with `quiet=False`. Pool
tasks and stream workers inherit the creating observation, including when a
multi-image stream is consumed after the scope exits. See
[Observation budgets and convergence](observation-and-convergence.md).

`docker.manifest.push(..., timeout=30)` and
`docker.plugin.push(..., timeout=30)` also accept keyword-only local CLI
deadlines; a `Plugin` resource's `push(timeout=30)` forwards the same override.
Manifest preflight inspection is outside the selected push budget. These
blocking operations return `None`. Plugin `enable(timeout=...)` is a different,
daemon-side option, not this per-launch deadline.

`image_stream_buffer_bytes` on `DockerClient`/`ClientConfig` is an
independent override for pull/push progress-stream budgets; when it's `None`
(the default), the general `stream_buffer_bytes` applies instead. This progress
budget is selected when the public pull/push operation starts. Direct archive
bytes aren't progress records and aren't limited by these budgets; path-based
`load` still uses the general budget for its progress output.

## Save And Load

```python
from contextlib import closing

from pywhales import docker

docker.save("alpine:3.22", output="alpine.tar")
docker.load("alpine.tar")

with closing(docker.save("alpine:3.22")) as chunks:
    with open("alpine-streamed.tar", "wb") as output:
        for chunk in chunks:
            output.write(chunk)
```

`save(images, output=None, *, timeout=None, platform=None)` validates the deadline and rejects
empty input, then inspects every requested image eagerly, raising
`NoSuchImage` for a missing one before starting the save CLI. An
explicit `output` path blocks and returns `None`. Omitted `output` returns a
lazy generator of raw archive-byte chunks, not `(source, bytes)` progress
records. With no observation scope and no deadline (neither `timeout` nor a
client `default_timeout`) the chunks are 64 KiB each, except the last, rather
than newline-split pieces; their concatenation is byte-identical to the archive.
The generator waits for the CLI to exit without a short timeout, so a slow exit
can't surface as `subprocess.TimeoutExpired`. Its save subprocess starts on
first iteration, not on the call itself. Exhaust or explicitly close that generator to leave its subprocess
context; if it's discarded unconsumed, no save subprocess or archive-save
telemetry starts. The eager inspection can still emit its own telemetry.
Closing a started generator kills a still-running local save CLI, reaps it, and
joins its accounting thread. It doesn't undo daemon-side work.

`load(input, quiet=False, *, timeout=None, platform=None)` accepts a path, complete bytes, or
an iterator of byte chunks. Path input runs an eager, process-backed progress stream,
printing decoded lines unless `quiet=True`. Byte or iterator input is written
to a local CLI's own stdin and fully consumed during the call; these archive
bytes aren't progress-log records, so the selected deadline still reaps the
local CLI even if the input iterator stalls, though the iterator's own Python
code can't be interrupted. Both forms return `list[str]` of the image tags/IDs
parsed from `Loaded image` output lines, in output order.

`save` and `load` also accept a keyword-only `timeout`, replacing the client
default for that call (`None` inherits it) and validated before images are
inspected or input is read. `save` gives its eager inspection and its save CLI
separate deadlines; for the lazy generator the save clock starts at first
iteration, using the default as configured at that moment when `timeout` is
omitted. Expiry kills and reaps the local CLI only.

If the CLI exits but a helper it started keeps the archive pipes open, a byte
or iterator `load()` and a lazy `save()` keep waiting for those pipes by
default. Set `DockerClient(post_exit_drain_idle_timeout=30)` to bound the wait.
Once the CLI has exited on its own and no output arrives for that many seconds,
PyWhales stops draining, kills the launch, and finishes with the CLI's own exit
status: the tags or bytes read so far on success, or the usual exception. The
bound never raises a timeout exception, and it doesn't shorten the wait for the
CLI itself to exit. Only time spent waiting for output counts, so a consumer
that pauses a lazy `save()` isn't idle, and the generator still yields 64 KiB
blocks. See
[Bound post-exit draining](client-and-errors.md#bound-post-exit-draining).

## Bound Archive Uploads

To cap bytes sent by byte/iterator `load()`, set
`InspectionPolicy(max_total_stdin_bytes=...)` inside `observation()`, alongside
the three required per-command limits. This is an aggregate scope budget, not
a `load()` keyword or a progress-buffer setting:

```python
from pywhales import InspectionPolicy, docker, observation

policy = InspectionPolicy(
    max_references=1,
    max_argv_bytes=1_048_576,
    max_response_bytes=1_048_576,
    max_total_stdin_bytes=64 * 1024 * 1024,
    max_total_io_bytes=80 * 1024 * 1024,
    max_total_archive_stderr_bytes=64 * 1024,
)
with open("alpine.tar", "rb") as archive, observation(policy):
    tags = docker.load(iter(lambda: archive.read(65_536), b""), timeout=60)
```

Only bytes actually accepted by local stdin-pipe writes count, including partial
writes; every enclosing stdin account is charged. Exact-budget EOF succeeds.
The optional stdin total must be a positive integer, never a boolean; `None`
leaves archive uploads unbounded unless an enclosing scope supplies a limit.
Further nonempty input raises `ObservationLimitError` with `reason="total_stdin"`
after local CLI cleanup, without sending bytes beyond the budget. Uploads retain
their launch-time accounts after scope exit. Output is accounted separately:
direct archive stdout reads use `max_total_stream_bytes`, not the captured-response
total. A client `max_captured_output_bytes` also bounds the output a load reads,
stdout for byte input and stdout plus stderr for a path, and the stderr of a
failed lazy save, never its archive bytes. Overflow raises
`ObservationLimitError` with `reason="response"` (see
[Cap captured output](client-and-errors.md#cap-captured-output)). Path-based
`load("alpine.tar")` lets the CLI read the file itself, so it doesn't charge an
upload stdin budget.

The example also sets `max_total_io_bytes`, an optional positive exact integer
shared by upload writes, archive stdout reads, and other captured/stream reads
or managed stdin writes in the same observation. Every
enclosing account is charged atomically, including across copied contexts, and
launched transfers retain it after scope exit. It adds to the separate stdin,
stream, and response caps. Exact-budget EOF succeeds; an output read may take one
detection byte before `ObservationLimitError(reason="total_io")`, after which no
further spending is allowed. Writes never send beyond either allowance, and
source-specific limits win ties. With the diagnostic allowance enabled, load
stdout is read during upload and still spends stream and IO budgets; stderr
spends its separate diagnostic budget below. Legacy cleanup/watchdog drains and
post-exit stderr used for Docker-error classification don't spend IO.
Filename-based archive contents and direct/inherited stream stdin are excluded, while their managed
progress output still counts. IO alone does not enable captured input: that
still needs `max_total_stdin_bytes`. See
[Sharing one IO budget](observation-and-convergence.md#sharing-one-io-budget).

Use cooperative chunk producers: deadlines and cancellation can reap the local
CLI but cannot interrupt arbitrary Python code inside the input iterator. For
nested limits and observation exceptions, see
[Observation budgets and convergence](observation-and-convergence.md).

## Bound Archive Diagnostics

The example's `max_total_archive_stderr_bytes` separately bounds actual stderr
read by direct byte/iterator `load()` and lazy byte `save()`, including reads
after the local child is reaped. It is `None` by default or a positive exact
integer, never a bool. `None` keeps legacy behavior unless an enclosing
observation supplies a bound. This is an `InspectionPolicy` field, not a client
or `load`/`save` keyword and not the `raw_diagnostics` rendering switch.

Opting in captures load stderr and drains both load output pipes concurrently
with upload, so noisy output doesn't block stdin progress. Save drains stderr
independently while the caller pauses archive stdout consumption. Every enclosing
diagnostic account is checked and charged atomically; nested scopes and copied
contexts share outer consumption. A lazy save binds at first iteration, and
started transfers keep their accounts after scope exit. Filename-based transfers
keep their ordinary captured/stream budgets and aren't direct archives.

Exact-limit stderr EOF succeeds. At most one shared detection byte beyond the
tightest allowance is read, then `ObservationLimitError` with
`reason="total_archive_stderr"` stops the transfer. No later diagnostic read
spends that overflowed account, and retained stderr excludes the detection byte.
The local CLI is killed/reaped as needed, pipes close, and owned workers join
before the error is delivered. This doesn't interrupt arbitrary caller iterator
code or roll back daemon work. Resume or close a paused save generator to
receive a recorded error, and keep upload producers cooperative.

When stderr fits, failed load retains raw stderr on `DockerException`; save
preserves its existing `NoSuchImage` classification and raw stderr. Overflow wins
before truncated stderr can select a Docker exception. Direct-archive stderr
uses this separate allowance, including post-reap diagnostics, rather than
stream or aggregate IO budgets. Unset allowances keep legacy inherited load
stderr and post-exit save classification outside those totals, though a client
`max_captured_output_bytes` still bounds that save stderr. Archive payloads
need their own limits. This allowance doesn't bound load stdout, which spends the
stream and IO budgets above and, when set, the client's
`max_captured_output_bytes`; it isn't a total-memory cap.
Telemetry reports outcome `limit` and existing reason `other_limit`, without
adding a schema field or a `total_archive_stderr` counter key.

The [idle bound](#save-and-load) is separate from this allowance: it limits how
long a post-exit read waits, not how many stderr bytes it may read. With it set,
a failed lazy `save()` reads its stderr without blocking past the bound, so a
silent helper holding stderr open delays the `NoSuchImage` or `DockerException`
the save raises by at most the bound.

## Telemetry Families

With `telemetry_observer` set, the byte-based `save()` generator reports under
`archive_save`, and the byte/iterator `load()` path under `archive_load`.
Path-based `--input`/`--output` transfers and ordinary
pull/push progress streams report under the regular `captured`/`stream`
families instead. See
[Telemetry and admission](telemetry-and-admission.md) for the full schema.

Schema-11 observation preflight refusals use those same families, emit no
launch/completion pair, and preserve the original exception without starting a
child or reading upload input. A lazy save checks and can emit its refusal at
first iteration, not construction; eager inspection is a separate captured
operation. Earlier argument validation is not a refusal event.
`InspectionPolicy.max_total_launch_attempts` also bounds archive launch
reservations across enclosing shared observation accounts. A lazy save reserves
at first iteration, separately from its eager inspect preflight. Exhaustion
raises `ObservationLimitError` with reason `total_launch_attempts` before child
creation or upload input reads; accepted reservations are not refunded after
later failure. See [Observation budgets](observation-and-convergence.md#bounding-batch-inspection).
`max_concurrent_children` separately limits owned local children until reap.
Saturation consumes no launch attempt; failed spawn returns its child slot but
not its accepted attempt. Lazy save charges its eager inspection separately and
reserves the save slot only on first iteration. Reaped output may remain buffered
after that slot is released; exhaust or close the generator to finish cleanup.

## Other Operations

`docker.tag(...)` and `docker.images()` (`image.list()`) cover local tagging
and discovery. `image.remove(...)` and `image.prune(...)` delete images;
`prune` suppresses Docker's confirmation prompt, so require explicit deletion
authorization. An `Image` context manager removes the image on exit: never use
it as automatic cleanup for a borrowed image. `Image.copy_from()`/`Image.copy_to()` use a
temporary container, removed on exit, to move files between the local
filesystem and an image; both forward `pull`, defaulting to `"missing"`, to
container creation. `docker.import_(source, tag=...)` imports a tarball's
contents as a new filesystem image; it is unrelated to `load`, which restores
images previously produced by `save`/`docker save`. A relative local `source`
starting with `-` goes out as `./<path>`; `-` (standard input) and `http(s)://`
URLs pass unchanged. It returns an `Image` keyed
by the image ID Docker printed, without looking it up, so a lookup failure
surfaces at the first property read or `reload()` instead of at the call. See
[Create commands return lazy handles](client-and-errors.md#create-commands-return-lazy-handles).

`image.prune(..., timeout=10)` returns CLI text and accepts a keyword-only local
deadline, validated before filters or lookup. `None` inherits the client default;
expiry doesn't undo daemon-side deletion and must not trigger an automatic retry.
For all five prune result/filter contracts, see
[Bound prune CLI launches](containers-and-output.md#bound-prune-cli-launches).

Image `copy_from` and `copy_to` also accept keyword-only `timeout=None`: an
explicit value gives each helper launch its own deadline, including inspection,
pull, temporary-container creation, copy, commit when needed, and cleanup. It
isn't one total operation budget. `copy_from` returns `None`; `copy_to` commits
and returns a new `Image`, leaving the original image unchanged.

## History, Search, And Platform Selection

```python
from pywhales import DockerClient

docker = DockerClient()
for layer in docker.history("alpine:3.22"):
    print(layer.created_by, layer.size)
for result in docker.search("alpine", limit=5):
    print(result.name, result.star_count)
```

`image.history(image, *, platform=None, timeout=None)` returns
`list[ImageHistoryLayer]`, newest layer first. `Image.history()` and the root
alias `docker.history` mirror it. A layer has `id` (`None` when Docker reports
`<missing>`), `created_at`, `created_by`, `size` in bytes, and `comment`. A
missing image raises `NoSuchImage`.

`image.search(term, *, filters=None, limit=None, timeout=None)` and the root
alias `docker.search` return `list[ImageSearchResult]` with `name`,
`description`, `is_official`, and `star_count`. The call needs registry access.
`filters` is a mapping or string pairs, and the typed keys are `is-official` and
`stars`. Both methods take a local CLI `timeout`. Records are split at LF only,
so a Dockerfile step or description holding U+0085 or U+2028 parses instead of
raising `ParsingError`.

`image.list(tree=True)` returns the CLI's tree text as an unparsed `str`, not
`Image` handles, and rejects `hydrate=True`. See
[raw-text option results](client-and-errors.md#raw-text-option-results).

`pull` and `push` accept keyword-only `all_tags=True` to transfer every tag of
one repository. `x` must be a single string with no tag or digest, or the call
raises `ValueError` before any lookup. It's one transfer with no fanout: the
blocking call returns `None` instead of handles, and `stream_logs=True` returns
the stream. `push(..., all_tags=True)` skips the local-image preflight described
above, so the CLI reports a missing repository.

`platform` selects a platform manifest. `push` and `inspect` take one string;
`load`, `save`, and `remove` take a string or an iterable of strings, sent as
repeated `--platform` options. `pull` already took one string.
`inspect(..., platform=...)` returns `ImageInspectResult` snapshots (one for a
string, a list for an iterable), not `Image` handles, because a platform
manifest's own ID can't be reloaded. An image-ID reference can't match its
platform snapshot and raises `ParsingError`.
