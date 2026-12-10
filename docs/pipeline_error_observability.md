# Scalper pipeline error observability v1

Review candidate based on production HEAD
`9c83cdd10f080aac319f835fb9f88948bf546690`, branch
`fix/scalper-pipeline-error-observability`. Not deployed; no restart, LIVE,
production journal/config change, backfill, retry or subscription policy change.

## Problem and resulting behavior

The async consumer discards `process_event` results. A caught isolated processing
failure or unsupported symbol increments `errors` without necessarily creating a
background failure or exposing its reason. RUNNING plus last_error=null is thus
compatible with a growing error counter. This code mechanism is reproduced, but
it does not identify the historical cause of production's 126882 errors.

Each original increment now records one of seven fixed reasons:
`target_refresh_failure`, `enqueue_before_start`, `market_queue_full`,
`unsupported_symbol`, `persistence_failure`, `isolated_processing_failure`,
`background_task_failure`. Retired-symbol events and cancelled/graceful tasks
remain excluded exactly as before. Original aggregate increments, returns,
exceptions, background-error handling, queue/task_done and timestamp calculations
are preserved. Added bounded CPU work is not a latency guarantee.

`LiveShadowPipelineMetrics` adds immutable `error_reason_counts` tuples and
`last_error_reason` / `last_error_exception`. Counts are cumulative for the
pipeline object, do not reset on ordinary reconnect, and vanish when the object
is replaced. They are not durable sample/accounting truth; use PID/InvocationID
and runtime provenance to interpret separate processes. Counts must not be
backfilled or attributed to a previous process. Metrics created by older/custom
callers use an empty default tuple; CLI labels reasons UNAVAILABLE, not zero.

The existing periodic CLI report prints `Pipeline error telemetry v1
(process-local)`, total, all seven reason counts and last reason/exception bucket.
Cost-Aware active/quotes/records/queue/drops/errors remain a separate block with
unchanged meaning. Publisher queue metrics remain distinct. No Control Plane,
market journal, attribution or persisted schema changes are made. This adds CLI
text, not Telegram transport, a new service or a new journal.

## Bounds and disclosure

Exactly seven dictionary entries and two last-value fields are retained; no
exception object, traceback, message, symbol, event payload or history is stored
by the new diagnostics. Exception buckets are QueueFull, OSError, KeyError,
TypeError, ValueError, RuntimeError, OTHER and NONE. Custom exception class names
are never emitted. Existing legacy warning/health output is unchanged and is not
claimed to be newly sanitized by this patch. The event path adds only fixed-size
in-memory updates, no I/O, await, logger, clock read or retry. Python counter
integer width grows logarithmically with update count.

The sample resource proof performed 1010000 error updates: seven reasons, 768-byte
post-warmup tracemalloc growth, 1330-byte traced peak, 35560 KiB process max RSS.
This is a recorder workload, not a full pipeline SLA or production soak.

## Validation

- Failing-before reproduction: unsupported-symbol result consumed and discarded;
  baseline has no reason counts, candidate retains unsupported_symbol count.
- Existing test files remain byte-for-byte unchanged; a dedicated new test module
  contains 18 regression cases covering all seven sites, aggregate equality, original
  return/raise semantics, retired symbols, cancellation/graceful tasks, immutable
  snapshots, arbitrary exception-name sanitization and separate CLI counters.
- Focused pipeline/CLI/Cost-Aware tests: 79 passed.
- Scalper tests: 911 passed. Full suite: 1413 passed.
- Ruff check/format: PASS on changed files. Strict mypy src: PASS, 104 files.
- Compile and git diff check: PASS.
- Normalized AST of the whole pipeline equals baseline after removing diagnostics
  and restoring original counter increments. The new helper itself is covered by
  failure-path tests. No scoring, entry/exit, risk, guards or lifecycle changes.
- Deterministic baseline/candidate replay: seven full result dataclasses, all
  legacy metrics and two durable journal payloads identical. Replay hash:
  `167d70e9f805da18510eda6ff52b820ee602fcc0b788ffe4931ad45311a938fc`.
  This is offline fixture equivalence, not a replay of the full historical dataset.

Tests run in a separate Linux clone under /tmp, without reading producer data.
Test dependencies came from existing virtualenvs without changing those envs.
A first mypy attempt injecting runtime site-packages saw two pre-existing unused
optional-import ignores in collector.py; the isolated tool environment matching
baseline optional-dependency assumptions passes strict checking of all src.
No unrelated source or mypy rules were changed to suppress those findings.

## Targeted self-review, 2026-12-10

One P2 isolation defect was reproduced and fixed before commit. The classifier's
`isinstance(exception, kind)` could execute a custom exception object's
`__class__` property. A previously caught ValueError subclass could then escape
as a RuntimeError, changing worker behavior. The classifier now uses
`issubclass(type(exception), kind)`, inspecting the actual type without accessing
that object property. A regression fails on the previous candidate and passes
on the corrected code. Existing result/error/background behavior remains intact.
No raw exception messages or custom class names enter the new diagnostic fields.
The normalized AST proof remains applicable; the classifier helper is excluded
from that normalization and checked separately by regressions. Replay was rerun
without changing source files and produced the same baseline/candidate hash.
This was a targeted self-review by the implementing agent, not an external
independent review. No such external approval or production readiness is claimed.

## Release boundary

Changes are prepared for independent review, uncommitted. No push, merge,
deployment or restart. Production continues on its existing code/process.
Forward attribution of error causes is unavailable until an independently
reviewed deployment; this patch cannot explain old errors retroactively.
