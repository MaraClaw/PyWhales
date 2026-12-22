# Fleet Harness Guide

Fake-only simulation and non-authorizing transport decisions; no README here. Read `../fleet_contract/`'s guide and README before changing declarations.

## Editing Map

| File | Change here |
| --- | --- |
| `models.py` | Resolved manifest, `Step` with arrival/queue-lease/fixed or exponential retry settings and its worst-case `queue_records`, `QueueRetryExponential`, `Plan` bounded by samples and the optional `maximum_queue_records`, `authorize` preflight, schedule version and deadline helpers |
| `runner.py` | Sequential loop, dispatch of scheduled plans, the load-time reading, and cleanup orchestration |
| `scheduler.py` | Opt-in overlapping load: event heap, insertion-ordered FIFO queue keyed by submission number under global and per-action limits, tie ordering, early-stop drain |
| `slots.py` | Slot-to-identity resolution (latest live identity from the driver's `Inventory`) and the asset cap, shared by the sequential and scheduled paths |
| `fake.py` | In-memory clock, operation phases (`begin`/`advance_phase`/`finish`/`lapse`), and exact-identity cleanup |
| `inventory.py` | The `Inventory` of live identities, its replay from a report's receipts, and the cleanup-receipt check |
| `records.py` | Simulation reports, versioned binding evidence and canonical fingerprints, `operation_digest` and `summarize` (shared by runs and imports), frozen schedule receipts and peaks, population/call accounting, status reasons, withheld connections |
| `timeline.py` | Pure receipt arithmetic: settled peaks, FIFO order, the fixed `schedule_*` reconciliation codes, and `elapsed` for load, cleanup and total times |
| `export.py` | `export_result` and `ExportRefused`: synthetic, non-authorizing contract evidence from a run report |
| `experiment.py` | Prerecorded comparison and the permanently non-authorizing `Decision` |
| `__main__.py` | Subcommands, shared contract loaders/errors, and JSON/exit boundaries |
| `fixtures/` | Fictional manifest, plan, and no-baseline experiment inputs |

## Execution Contracts

- `RunnableManifest` reruns the contract's Python validators, including cross-group checks. `runner.run` calls `models.authorize`
  before `FakeDriver`: rejection leaves calls, submissions and ownership empty. `opt_in` is required; `provider="real"` rejects.
- Preflight checks selected endpoint aliases and effective targets, declared positive-share actions,
  fault allowlists, and created/ephemeral/remove-owned asset slots. `cleanup` isn't a scripted step. A repeated asset ID fails manifest
  validation; `authorize` reads the same `Ownership.unambiguous` (`asset_ambiguous`), so an unvalidated copy never reaches slot lookup.
- `Plan.maximum_samples` bounds accumulated observations. Keep per-operation timeouts and the minimum
  of workload duration, authorization duration/expiry, and early-stop duration, all on the fake clock.
- Work cut by a deadline ends exactly on it (`fake.reach`) and times out: `now + (deadline - now)` can round to either side. Samples start and end
  at clock readings; never derive one from a duration, whose rounding far from zero exceeds the `schedule_times` tolerance.
- Preserve failure/unknown, unavailable-resource, resource-threshold, and asset-cap stops. Duration
  completion differs from operation-count completion; cleanup time can't complete an exhausted load.
- Cleanup runs in `finally`, removes only exact acquired live identities within one cleanup budget,
  and reports residuals. `load_elapsed_seconds` is the clock reading just before it, after any drain; never derive it from the total,
  which rounds at the scale of the cleanup. Never delete borrowed/persistent assets or infer ownership from a name prefix.
- Overlap is opt-in: all steps need finite nonnegative nondecreasing `arrival_seconds`, one repetition, and no scripted `queue_seconds`.
  Partial offsets reject. No offsets retain sequential execution and digest; scheduled digests also bind offsets.
  Both paths use the same `authorize`; concurrency grants no permission. Old sequential JSON without `schedule` or `arrival_seconds` imports.
- `scheduler.Simulation` admits FIFO under global `workload.concurrent_submissions` and per-action `operation_mix.concurrency`.
  A capped head blocks later actions; `wake` schedules one admission pass only when both head limits allow it, a waiter exists, and no stop/pass is pending.
  Phases, command counts, asset identities, and removals change at fake event time; never shift sequential timestamps to imitate overlap.
- A logical deadline is `min(load deadline, original arrival + operation timeout)`, including every queue attempt; retries never extend it. Arrivals at/beyond the load deadline are excluded; `operation_count` termination slices the steps.
- Scheduled steps alone accept positive finite `queue_lease_seconds` and strict integer `max_queue_attempts >= 1` (includes the first attempt; omitted means one). More than one attempt requires a lease. Unset fields are omitted from reports and operation digests, preserving legacy plans; set fields bind the digest.
- An unlaunched attempt expires at `min(enqueue + lease, logical deadline)`, or at the deadline without a lease. If expiry precedes the deadline and attempts remain, rejoin the FIFO tail immediately unless fixed or exponential backoff is declared; otherwise produce one unlaunched `timed_out` receipt with no command or asset. Launched work never retries.
- Precision boundary: a positive lease can round away, `enqueue + lease == enqueue`, once the enqueue time is large (16.0 + 1e-15). The clock can't represent that expiry, so the attempt ends empty at its enqueue time and is final: one unlaunched `timed_out` receipt, on the first or any later attempt, whatever `max_queue_attempts` or backoff allows. Nothing extends the lease or caps attempts globally, and a lease that moves the clock by even one float step retries as declared. Compatibility decision: plans stay valid and schedule versions don't move, because the receipt format is unchanged; `timeline.lineage` holds imports to the same rule, so an older report that recorded same-instant retries no longer imports and must be rerun.
- Optional `queue_retry_backoff_seconds` is strictly positive and finite. `queue_retry_exponential` instead supplies strictly positive finite `initial_seconds` and `max_seconds`, with max >= initial; after expired attempt `n` its delay is `min(max_seconds, initial_seconds * 2**(n - 1))`. The delay is computed in constant time from the bounds' binary exponents, exactly as doubling would give it, without overflow and with subnormal values preserved; jitter applies after the cap. Both policies require a scheduled lease and `max_queue_attempts > 1`; they are exclusive on one step but may mix across steps. Supplied policies bind the operation digest; unset fields stay omitted.
- Eligibility is lease expiry plus the selected delay. Pending backoff occupies neither queued nor active capacity; eligibility at/beyond the original logical deadline terminates there without another attempt. Exhausting attempts terminates at the final lease expiry, without another backoff. Early stop closes every pending interval immediately, including zero-length intervals when expiry itself triggers the stop.
- Tie order per instant, then submission: phase ends (final frees slot), queue expiries, plan-order original arrivals, retries, admissions. Preserve the `scheduler.py` docstring order; retry FIFO uses attempt enqueue time, not original arrival.
- A terminal event that stops the load (failure/unknown/resource limit, or the asset cap at admission) cancels queued
  and pending-retry work, drops later arrivals, and lets active operations drain through their own deadlines before the `finally` cleanup.
- Same-slot work resolves the latest live identity at admission. A removal commits at its phase end only if that is
  before its deadline and the identity is still live; later starts then fail instead of using a stale resource.
- Queue departures and live-inventory operations are constant time, so a run scales linearly in submissions. `Simulation.queue` maps
  submission number to its waiting attempt in enqueue order with no tombstones: expiry, admission and cancellation delete by identity,
  its length is the queued count behind `peaks.queued`, its first entry is the admission head, and a retry re-enters at the tail by attempt
  enqueue time. `FakeDriver.live` is an `Inventory`: live identities in acquisition order (compared by value; each is unique per launch)
  plus that order per slot and *effective* endpoint, so aliases of one endpoint share identities and removing the newest falls back to the next newest.
  Cleanup walks a newest-first snapshot and reports `residual` in acquisition order; `AssetLimit` still counts the whole `ledger`.
  Keep whole-queue and whole-inventory scans out of expiry, lookup, removal and cleanup; tests count comparisons, hashes and reads, never time.
- Optional plan-level `maximum_queue_records` (strict integer from 1 to `QUEUE_RECORD_CEILING`, 1,000,000: about 550 MiB of retained records at a
  measured 550 bytes each) caps retained `QueueAttempt` and `QueueBackoff` records as `repetitions` times the sum of each step's `queue_records`.
  A step without `queue_lease_seconds` retains none (its receipt has no `attempts`); a leased one retains at most `max_queue_attempts` (default 1)
  attempts plus, if a backoff is declared, one fewer backoffs, because only an expired non-final attempt waits. The count is a static upper
  bound over every step: it ignores termination slicing and early stops, and cap equal to the bound passes. Above it, `Plan` validation fails
  after the sample, metric and arrival checks with the fixed payload-free type `queue_record_cap` (the CLI shows `invalid` at `$`).
  Unset omits the field from serialization. It never reaches reports or operation digests, so legacy plans validate and report unchanged; the
  shared `PositiveCount` is not tightened.
- `Schedule` is frozen: receipts bind actions; `peaks.per_action` is canonical, sorted by action, and includes launched actions only.
  Recount active `[admission, terminal)` and every queued attempt's `[enqueued_seconds, ended_seconds)` span, settled per timestamp; legacy receipts without `attempts` retain `[arrival, admission or unlaunched terminal)`.
- Schedule version follows the whole plan, including rejected plans: implicit v1 without serialized `version` for no backoff, v2 for fixed-only, v3 if any step declares exponential backoff. The separate `Binding.version` stays 1. Delayed receipts include `backoffs` (empty when no lease expired), with half-open `started_seconds`/`ended_seconds` intervals joining consecutive attempts or a pending terminal outcome; other receipts omit them. Legacy v1/v2 serialization and operation digests stay unchanged.
- Leased receipts retain contiguous, non-overlapping attempt lineage, or explicit intervening backoffs, within the lease/deadline/attempt budget, with at most one admission. `Schedule.coherent` and `timeline.lineage`/`is_ordered`/`peak_counts`/`reconcile` independently validate imported alternating histories, fixed or capped exponential delays, original deadlines, terminal events and FIFO order without scheduler replay; unexplained gaps reject. Backoff spans never contribute to queue peaks. Each logical submission still has one terminal outcome and one queue-wait sample measured from original arrival, including backoff time; exported `all_submissions` counts submissions, not retries.
- Pending cancellations establish one stop timestamp: imported unlaunched histories cannot terminate after it, even if relabeled as deadline timeouts. Admitted work may drain afterward; terminal events exactly at stop retain event-order semantics.
- Pydantic validation types are fixed and payload-free; `queue_record_cap` is the plan-level code above, the four report codes are listed with `RunReport` below, and the rest are schedule codes: `schedule_order` (numbering/FIFO), `schedule_peaks` (receipt recount,
  including per-action peaks), `schedule_binding` (actions, offsets, repetitions, status, sequential/scheduled),
  `schedule_concurrency` (global/per-action cap), `schedule_times` (sample order/times, window, deadline).
- `RunReport` counts outcomes once per submission, retains failure/unavailable timings, and enforces `provider_calls == command_count + len(cleanup.attempted)` plus status/reason consistency.
  Import compares the claimed `submitted` with the queue-wait samples and checks their numbers by position, so work is bounded by the samples supplied: never expand `submitted` into a range or list.
- After those checks `RunReport` compares derived values with what it retains, for new and imported reports alike, without replaying operations:
  - `operation_digest`: recomputed from `steps` by the function the runner uses. The projection and its `json.dumps(..., sort_keys=True)` encoding are frozen, since any change breaks saved reports. Scripted outcomes and timings stay outside it. It shows consistency, not authenticity, and is separate from `Binding`.
  - `distribution_samples`: `distributions` must equal `summarize(samples)` for all four boundaries, empty ones included.
  - `elapsed_times`: total is load plus cleanup; each sample's interval matches its seconds and lies in the load; within a submission (`placed`) readiness counts from the arrival, the CLI and a measured recovery from the launch, and an unavailable sample ends with the phases before it; sequential submissions follow each other; the load ends with its last sample, or at the duration if it waited for an arrival beyond it; a rejected run is all zeros. Durations of overlapping operations are never added up, and a stopped load may be short. The reasons must fit too: without a load reason the declared duration or operation count was reached, and `plan_exhausted` stands alone and means that it wasn't. `rounding` scales with the time checked; only a load that equals total minus cleanup, as older reports derived it, gets the rounding of the total.
  - `cleanup_receipts`: `inventory.live_after_load` rebuilds the live generations from launches and succeeded removals and matches the ledger. `attempted` is a newest-first prefix of them, partial only on timeout; `removed` is a subset in that order; `residual` is the rest in acquisition order, with `cleanup_residual` in the reasons. Entries compare by complete identity. A removal commits before the admissions that follow it at the same instant.
- Reports stay simulated/unqualified with zero connections; connection references are withheld even in imported comparisons. Declarations prove no target identity, permission, or isolation.
- New reports carry version 1 binding fingerprints of the complete normalized manifest and the retained sanitized environment. Each hashes UTF-8 stdlib JSON with sorted keys, compact separators, ASCII escaping, finite numbers, included defaults and preserved array order. The manifest hash includes connection references; the environment hash uses `withheld` references. Import verifies the latter; legacy reports without binding remain readable but cannot export or match. Hashes establish content consistency, not authenticity or authorization.
- Bind rejected runs too. Import rejects explicit null, partial/malformed or unknown-version bindings; never manufacture binding while loading legacy reports. Export recomputes the complete manifest fingerprint, so identical revision/workload strings cannot rebind changed policy, budgets, ownership, topology, artifacts, support rows or connection references. It also refuses a ledger whose namespace, marker or kinds aren't the manifest's; import and `decide` have no manifest to compare them with. Keep the fixed payload-free refusal boundary.
- Comparison requires both reports bound in both domains. A supplied baseline must match the CLI report's workload digest and binding environment digest; an unrelated environment cannot satisfy it. Binding changes neither operation digests nor schedule compatibility, and never enables transport execution.
- `experiment.decide` always selects `no_go` and route `cli`, with zero candidate launches/connections. A real baseline or matched simulation
  can't enable an adapter; Compose/Buildx stay unchanged. Don't introduce Docker, network, or real-backend execution paths.

## CLI Surface

Run from the repository root with `uv run --offline --locked python -m scripts.fleet_harness`:

- `run --manifest M --input PLAN` emits a simulation report.
- `export --manifest M --input REPORT` converts a fake report to a synthetic contract result; rejected reports/non-synthetic manifests are refused.
  Authorization/receipt references stay absent. Feed the result to
  `python -m scripts.fleet_contract report --manifest M --support S --input RESULT`.
- `decide --input EXPERIMENT` emits a no-go decision over prerecorded inputs.
- `schema --kind {manifest,plan,experiment}` exports the selected input schema.

Exit 0 means JSON was produced (including stopped runs/no-go decisions), not qualification; exit 2 means invalid arguments/input or rejection, retaining zero-call counts.
The CLI sanitizes all of these types to `invalid` plus a schema-known path (for example `$.schedule`), never the internal type, values, unknown keys, file paths, or validator context.

## Focused Checks

Tests under `tests/pywhales/`: `test_fleet_harness.py` covers preflight, stops, retention, cleanup/residuals, accounting, compatibility,
and overlap (simultaneous arrivals, lease retries/exhaustion, original deadlines, no retries after launch, pending-retry cancellation, legacy digests, same-slot lifecycle, drain, injected-failure cleanup, lineage tampering, and probe-counted deep-queue expiry, inventory growth, alias fallback and a list-scan oracle for `Inventory`), plus load time against long cleanups, times far from zero and cut by a deadline, one report per load ending (`timing_reports`), and single-value tampering of summaries, times and cleanup receipts; its `overlap_manifest`,
`overlap_plan` and `at` helpers are reused. `test_fleet_harness_cli.py`, `test_fleet_harness_cli_errors.py` and `test_fleet_harness_cli_scheduled.py` (shared `invoke` in `fleet_cli_fakes.py`) cover exits/sanitized errors with Docker absent from `PATH`, including oversized `submitted` claims, renumbered samples, an overflowing stability count, a repeated asset ID, and contradictory reports refused by `export` and `decide`;
`test_transport_experiment.py` and `test_transport_experiment_imports.py` cover comparisons and both-route population rejection (their `malformed` helper lives in `transport_fakes.py`, which the CLI tests reuse), `test_fleet_report.py` overlapping exports, `test_json_tooling.py` digests/SDK independence.
`test_fleet_binding.py` covers canonicalization, same-revision declaration changes, environment tampering, malformed and legacy imports, export rebinding, baseline mismatches and operation digests that the retained steps don't give. Preserve process/socket/DNS denial boundaries and Docker-absent CLI checks.
`test_fleet_backoff.py` covers fixed/exponential delays, caps, overflow/subnormal values, mixed policies, rejected-plan versions, ties, capacity exclusion, deadline clipping, exhaustion, stop/drain, independent histories, tampered imports, legacy digests, exact parity of the constant-time delay with bounded doubling, leases below the clock's resolution (event counts, never time), and the queue-record cap below, at and above its bound, its schema bounds and unchanged reports. `test_fleet_binding.py` also checks changed exponential-policy digest comparisons with binding v1; backoff export and CLI imports live beside immediate-retry regressions.
To check just the fleet contract and harness packages from the repository root:

```bash
uv run --offline --locked ty check scripts/fleet_contract scripts/fleet_harness
```
