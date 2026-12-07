# Cost-Aware Execution Shadow V1

Initial acceptance snapshot: READY FOR REVIEW, isolated candidate only (2026-12-06 UTC).
Current three-finding fix validation is recorded in the appended fix review below.
Baseline source `/opt/qtr/scalper-shadow`, branch
`deploy/scalper-shadow-bounded-memory-oom-e149`, clean HEAD
`e10b347269808c8f2fa9c3816a8e8ad3f8701199` inspected before changes.
New worktree `/opt/qtr/scalper-cost-aware-execution-shadow-v1`, new branch
`feature/scalper-cost-aware-execution-shadow-v1`.
Exact implementation SHA and validation commands are in
`reports/scalper_cost_aware_execution_shadow_v1.json`. A separate report commit
records the actual implementation SHA without self-referential commit metadata.

## Purpose and scope

Champion OHLC lifecycle uses completed one-second PublicTradeEvent bars; its
gross signal result does not establish executable profitability. The supplied
historical context (1,949 closed trades, gross +9.62R, TIME_EXIT-only terminals,
fee scenarios negative) was not repriced or independently recomputed here.
This task collects forward-only executable L1 reference evidence, not an alpha
claim, a retrospective fill reconstruction, or permission to trade.

Scoring/weights/thresholds, direction, signal generation, warnings, setup,
entry/lifecycle/TIME_EXIT/SL/TP/risk, V3-H1 70–75 preregistration, risk penalties,
symbol eligibility, Telegram and Champion journal schema are unchanged.
There is no order client, private API, new WebSocket or new market-data source.
No deployment, service restart, production configuration/data modification,
Demo/Live enablement, push or merge was performed.

## Optional architecture and accepted-book boundary

`LiveShadowPipeline` and `with_live_collectors` accept
`cost_aware_execution: CostAwareExecutionShadowRuntime | None = None`.
No environment flag, automatic service initialization, unit or network connector
was added. Explicit constructor injection is required; existing services remain
disabled by default. Configuration is an immutable CostAwareExecutionConfig.

Pipeline hooks make bounded, non-waiting offers to a dedicated daemon worker.
They do not read/write journals, query SQLite, wait for a quote, join a queue or
wait for worker completion. A read-only atomic `OrderBookState.top_of_book()`
accessor snapshots identity, readiness, bid/ask and quantities under the existing
book lock. This does not mutate book state. Normal short CPU/book-lock/queue
critical sections and OS/GIL scheduling are not a hard real-time latency SLA;
there is no dependency on shadow I/O completing before a Champion decision.

The existing live collector applies a book **before** its generic event sink
queues pipeline processing. Therefore worker-time current-book lookup would be
unsafe: the mutable book may already represent a later update. A new OPTIONAL
`OrderBookCollector.book_observer(event, process_result)` callback runs just
after application. Pipeline's observer ignores IGNORED_STALE, captures APPLIED
frames with exact update_id/cross_sequence/exchange_at binding, and records
invalid/desynchronized-book markers instead of fabricated prices. Existing
collector generic-sink calls, accepted-count return, processing, parsing and
network behavior are unchanged. Expected observer OSError/RuntimeError/ValueError
are caught by pipeline, increment dedicated errors and expose a warning.

For direct pipeline events not already applied, capture occurs immediately after
the existing `_apply`; for factory live events, the apply-status callback captures
before queue delay. The `already_applied` pipeline worker never reads current
book for execution attribution. Custom already-applied sources must provide the
accepted observer hook; without evidence, attribution stays unpriced.

Champion lifecycle and analysis sequencing stay as before. New plans are offered
after successful Champion trade creation/lifecycle activation. Immutable lifecycle
results are offered after Champion processing; observer return values are never
used by score, entry, risk, execution or result handling. Public prints support
maker telemetry only. All expensive retention, lookup, JSON and durable journal
operations run on the independent worker.

## Forward activation and quote PIT

Only active/pending known trades retain quote timelines. Books arriving before
registration are ignored. Each state has collector_known_at and a worker command
sequence; quotes have received_at, observed_at and observation_sequence. A quote
must have been captured after that trade's registration in FIFO ingestion order,
including when timestamps tie. Pre-activation received events cannot be replayed
later to backfill a new trade. A restarted runtime does not reconstruct old books.

For lifecycle ENTRY/terminal at T, select the newest eligible accepted frame by
exchange timestamp (arrival order breaks equal-time ties), requiring:

```
quote.exchange_at <= T <= attribution_observed_at
collector_known_at <= quote.received_at <= attribution_observed_at
collector_known_at <= quote.observed_at <= attribution_observed_at
quote.observation_sequence > collector_known_sequence
quote_age_ms = (T - quote.exchange_at) * 1000 >= 0
```

This is exchange-time PIT at the lifecycle timestamp, with receipt/observation
validation at attribution time. Completed bars can be processed after T; receipt
is not falsely claimed to precede T when only preceding attribution was proved.
All timestamps are retained. Nothing is substituted with wall clock or file mtime;
wall clock only supplies genuine observer metadata. No interpolation, midpoint,
PublicTradeEvent executable price, future/nearest quote or latest-book fallback.

Default maximum_quote_age_ms=1000.0, inclusive. No prior quote yields
UNPRICED_NO_PRIOR_QUOTE; too old yields UNPRICED_STALE_QUOTE. A newer invalid
book marker or insufficient retained-history coverage fails DATA_INCOMPLETE,
not fallback to an older healthy book. Eviction floors prevent selecting a quote
when a newer eligible frame may have been discarded. ENTRY attribution is frozen
at its first lifecycle observation; later late quotes never backfill it.

Valid L1 requires ready state, matching symbol/update/timestamp/sequence,
0 < bid < ask, positive known L1 quantities, no future exchange/receipt relative
to observed_at. Missing numbers stay NULL, never zero. Each matched quote stores
exchange_at, received_at, observed_at, observation sequence, update_id,
cross_sequence, source event type, bid/ask/quantities, spread_bps and quote_age_ms.
Spread uses midpoint solely as its denominator, never as an execution price.

## Taker reference model and fees

Primary model: immediate TAKER/TAKER for one unit of base quantity, held from
Champion ENTRY to its terminal event. LONG entry ask / exit bid; SHORT entry bid /
exit ask. All conversions use the Champion's ORIGINAL risk_per_unit, not current
stop or modified sizing.

```
LONG gross_pnl_per_unit  = exit_bid - entry_ask
SHORT gross_pnl_per_unit = entry_bid - exit_ask
fees_per_unit = (taker_entry_price + taker_exit_price) * taker_fee_rate
gross_executable_r = gross_pnl_per_unit / original_risk_per_unit
fees_r = fees_per_unit / original_risk_per_unit
net_r_taker_taker = gross_executable_r - fees_r
```

maker_fee_rate=0.00020 and taker_fee_rate=0.00055 are configurable research
scenarios, recorded on every terminal along with fee_rate_source=RESEARCH_SCENARIO
and immutable config_hash. They are not account fee claims. If either side is
unpriced, gross/fee/net metrics requiring both are NULL. No model-price fallback.

Depth model is explicitly TOP_OF_BOOK_ONLY. Actual position size is unknown;
one-unit execution is not assumed to fit if either relevant L1 quantity <1:
UNPRICED_INSUFFICIENT_L1, NULL round-trip metrics. Even when one unit fits displayed
L1, this is a reference model, not proof of actual position execution, latency,
market impact, hidden liquidity or realized PnL. No slippage model is claimed.

TIME_EXIT/STOP/TP2 are supported; any future terminal event with a matching close
timestamp can be attributed without a hardcoded terminal-type pricing map.
Expired/unentered plans remain unpriced. Champion/model prices and timestamps
are retained separately. The one-unit ENTRY-to-terminal model intentionally does
not reproduce Champion partial TP1 sizing; champion_partial_exits_ignored flags
that limitation, and quantity_model names the complete reference round trip.

## Maker feasibility, never a fill

The candidate post-only research level is established on the first usable
post-activation quote within the original entry window: LONG bid, SHORT ask.
maker_placed_at is that real observation time, not backdated to planned_at.
Subsequent public prints must be after placement and within entry_expires_at.
LONG matching-side sell prints at/below level and SHORT buy prints at/above level
classify touch or trade-through; queue priority cannot be proved. Evidence after
the terminal timestamp cannot affect that terminal's maker classification.

Finite labels: NOT_EVALUATED, NOT_TOUCHED, TOUCHED_QUEUE_UNKNOWN,
TRADED_THROUGH_QUEUE_UNKNOWN, DATA_INCOMPLETE. NOT_TOUCHED describes the observed
public prints only, not a proof of complete feed coverage. Incomplete windows,
known book/data gaps and queue overflow remain explicit. Maker first-touch,
trade-through, placement, expiry/window coverage and observed print count are
recorded. maker_fill_proven=False, maker_queue_position_known=False,
maker_data_coverage=OBSERVED_PUBLIC_PRINTS_ONLY, maker_net_r=NULL always.
No FILLED label, maker PnL, maker profitability metric or post-only order exists.

## Bounded memory and failure isolation

Defaults:
- maximum_active_trades=256 (hard max 1,024).
- maximum_quotes_per_symbol=2,048 (hard max 8,192).
- maximum_total_quotes=16,384 (hard max 131,072), independently of symbol count.
- quote_retention_seconds=900, at least configured freshness horizon.
- queue_capacity=2,048 (hard max 8,192), only bounded immutable commands/L1.
- recent_terminal_capacity=1,024 (hard max 10,000); durable IDs live on disk.
- terminal JSONL line <=16,384 bytes; SQLite cache 2 MiB/value limit 32 KiB.
- trade identity <=256, symbol <=32, lifecycle command history <=32 events,
  each reason <=4,096 characters. Queued trade views retain only ENTRY/terminal
  events with a fixed small telemetry reason; original history is not queued.
  Public print commands omit raw IDs/full frames.

No lifetime Python map of historical events/trades and no retained raw books.
Count/TTL/global pressure can reduce coverage; missing data is never invented.
Quotes and symbol floors are removed when the last relevant Champion trade ends.
Closed state is released even after a journal failure, preventing permanent
telemetry-only symbol protection. Metrics expose active trades, retained quotes,
queue depth, dropped commands, dedicated errors/warning. Queue offers never wait;
overflow increments an epoch/counter and marks affected accepted work incomplete
when the gap is observed. No blocking retry or Champion suppression occurs.

Observer protection is intersected with existing Champion lifecycle symbols.
It can preserve telemetry for an already-created active plan, but cannot add a
new trading symbol or retain a subscription solely because its worker lags after
Champion completion. Existing dynamic eligibility/strategy decisions are unchanged.

## Durable terminal journal and restart

Default separate journal:
`data/qtr_micro_scalper_cost_aware_execution_shadow.jsonl`.
Own sidecars: `<journal>.sqlite3` and `<journal>.lock`. Schema_version=1,
experiment=COST_AWARE_EXECUTION_SHADOW_V1, attribution_mode=FORWARD; existing
Champion journal schema/path and events are untouched.

A single worker holds an advisory writer lock and owns SQLite. Configuration is
immutable for an owned journal. SQLite stores only a unique trade_id/hash index,
config owner and dev/inode/offset/head/tail checkpoint; user_version=1. Historical
bootstrap streams bounded readline(16385) into disk indexes without materializing
JSONL or an ID set in RAM. Normal append reads checkpoint/EOF only; it does not
reparse full history at each trade/market event. Linux flock is required for
activation; its lazy worker import does not add a disabled-runtime platform
import dependency.

Terminal append fsyncs JSONL, then atomically commits dedup/checkpoint. A complete
line surviving an interrupted acknowledgement is adopted on recovery, not
appended again. At most one physical terminal per trade_id survives duplicate
callbacks and restarts, including after the bounded recent cache evicts it.
Replacement, truncation, torn/oversized/malformed tail, config/schema mismatch,
corrupt SQLite or duplicate physical record fail closed; no repair/truncate/rename.
Checkpoint anchors are not an audit of every past middle byte; journal ownership
and append-only discipline are required.

Quote timelines/active research state are intentionally volatile. Restarted old
trades produce DATA_INCOMPLETE with NULL executable metrics; no past book or
missing ENTRY is invented. Original terminal attributions remain immutable.
At-most-once does NOT promise every terminal is durably captured during queue
loss/disk failure. Such failures are observable as errors/drops/warnings; improving
availability must not introduce a blocking dependency on Champion.

## Validation

Initial implementation validation (before independent review): focused tests: 44 passed. Scalper regression: 752 passed. Full repository:
1,254 passed. Changed-file Ruff/format PASS; strict mypy src + audit utility PASS
(102 files); compileall PASS. Test counts overlap, not additive.

Focused coverage includes LONG/SHORT positive/negative R, custom fees, exact/prior/
future/stale/missing quotes, out-of-order newest selection, invalid/crossed books,
no backfill/pre-activation/equal-timestamp inheritance, insufficient L1, maker
touch/trade-through and terminal cutoff, expiry, TIME_EXIT/STOP/TP2, duplicate and
restart terminal dedup, orphan-after-fsync, torn/replaced/truncated journals,
config mismatch, startup-health publication without market activity, disk failure
cleanup, streaming read guards, per-symbol/global
caps, stalled-worker nonblocking offers, enabled/disabled/faulted pipeline
Champion result/journal equality, real collector apply-status capture and stale
rejection, and no observer-only universe expansion. Tests are offline; no new
network connection is made by this runtime or the resource proof.

Resource proof (`scripts/audit/scalper_cost_aware_resource_proof.py`):
100,000 synthetic accepted books, retained <=64 in its reduced-cap fixture,
zero drops; RSS growth after warm-up 0.0 MiB. Streaming startup recovered 20,000
synthetic terminal rows from 41,828,890 bytes; overall peak RSS 36.125 MiB, recovery
RSS 33.625 ->36.125 MiB. Bounds asserted (<160 MiB peak, <32 MiB growth). Fixtures stay
inside candidate reports and are removed after the proof. This proves measured
workload stability plus explicit count bounds, not a platform-independent RSS SLA.

Semantic audit: after removing only named observer additions, original pipeline,
collector and book AST compare equal to baseline. All other 96 original source
files are unchanged by Git object hash. Source deployment checkout remains clean
at the original SHA. Exact commands/results, scope hashes and resource evidence
are in the machine-readable report.

## Files and review status

- src/market_signal_assistant/qtr_micro_scalper/cost_aware_execution.py (new)
- src/market_signal_assistant/qtr_micro_scalper/cost_aware_journal.py (new)
- src/market_signal_assistant/qtr_micro_scalper/data/orderbook.py (readonly accessor)
- src/market_signal_assistant/qtr_micro_scalper/live/orderbook_ws.py (optional callback)
- src/market_signal_assistant/qtr_micro_scalper/pipeline.py (optional isolated hooks)
- tests/qtr_micro_scalper/test_cost_aware_execution.py (new)
- tests/qtr_micro_scalper/test_cost_aware_pipeline.py (new)
- scripts/audit/scalper_cost_aware_resource_proof.py (new)
- docs/scalper_cost_aware_execution_shadow_v1.md (new)
- reports/scalper_cost_aware_execution_shadow_v1.json (new, report commit)

No implementation blocker remains. Real forward execution coverage and executable
profitability are UNKNOWN because no production collector/sample was launched.
This feature cannot trade. Any deployment, account fee calibration, actual sizing,
latency/impact or maker-queue model requires separate scope and authorization.


## Three-finding fix review (2026-12-07 UTC)

Parent: `fa59e4e61cbeb8fa7f0ae0e27827fb3da117a84b`. Scope is only the
independent review P1 and two P2 findings. This section supersedes the initial
validation for these paths; the earlier report fields retain historical facts.
No V3-H1 preregistration, Champion book, pipeline, collector, scoring, lifecycle,
risk, holding, fees, taker or maker formulas were changed in this fix.

### P1: inherited-level time provenance

Root cause: a reconstructed L1 inherited prices/quantities from prior accepted
deltas but received only the newest event timestamp, which can move backwards.
Telemetry now captures `bid_known_at` and `ask_known_at` at accepted apply, before
the lossy worker queue. Unchanged best levels retain their time; an explicit
quantity update cannot lower that time. A changed best level uses the maximum
exchange timestamp of all accepted updates since the snapshot. This conservative
upper bound covers a deeper level becoming best and deletion of better levels,
without retaining another full book. A snapshot provides complete new evidence.
The cache holds at most `maximum_active_trades` symbols, two L1 values and one
watermark each, with weak book identity references. A changed book identity,
evicted provenance or unknown inherited history fails closed until a snapshot.

After selecting the newest eligible frame, pricing additionally requires both
provenance timestamps known and `max(bid_known_at, ask_known_at) <= lifecycle T`.
A violation produces DATA_INCOMPLETE, not an older-quote fallback. Existing
receipt, observation, ingest sequence, quote freshness and coverage checks stay.
In the review case, ask=105 first appears at T+0.9 and survives the deep delta
at T+0.8. The latter frame keeps ask_known_at=T+0.9. ENTRY at T+0.85 is incomplete
with NULL net; ENTRY at T+0.95 can use valid evidence. Regressions cover both bid
and ask, newly revealed deeper levels, eviction and book immutability.

### P2: terminal-evidence-only active-state reclamation (current fix)

The af92986509a9c8c924537f684ec608a7e9f64776 TTL fix was unsafe: a quote-only
queue gap made a live OPEN state incomplete; retention/entry expiry then removed
it without evidence that holding had ended. Entry expiry limits entry, not holding.

Current invariant: active state is removed only by a received actual terminal or
an explicit terminal-known signal captured from an actual Champion lifecycle
terminal whose observer queue offer failed. Neither telemetry gaps, monotonic TTL,
observed wall-clock time nor entry_expires_at authorizes active-state reclamation.
This deliberately also protects WAITING_ENTRY after expiry: a missed ENTRY could
have opened it. A never-entered trade releases on actual EXPIRED evidence, including
when that terminal queue command is lost. No Champion semantics are changed.

Each admitted/pending observer identity shares a small evidence token between the
single lifecycle producer and worker. Queue overflow sets its lost-terminal Event
only for an actual terminal view. Worker reclaims on idle polls and before command
processing/admission, without inventing terminal events or journal records.
Pending pre-terminal commands carrying terminal-known or retired tokens cannot
resurrect state. Normal delivered terminal attribution remains unchanged; a late
actual terminal after reclamation is incomplete and uses existing durable dedup.

The producer registry has a hard maximum of maximum_active_trades + queue_capacity
+ 1 (default 2305; hard config maximum 9217), including one in-flight command.
Retired tokens are swept on the next lifecycle offer; tokens are never evicted to
infer inactivity. Admission failures retire their tokens. Registry exhaustion
raises an isolated RuntimeError rather than discarding live evidence. Registry
scans are bounded and do no disk/network work or worker waits. This uses the
existing single lifecycle producer contract; worker only sets token Events.

Capacity release requires worker progress, as all observer processing does. If
terminal truth never reaches the observer at all, state remains protected and can
cause capacity rejection: there is no safe inference of inactivity from silence.
No automatic reconciliation or worker restart is added.

The containing atomic commit is this fix's SHA (resolve with git log -1 -- this
file); its parent is af92986509a9c8c924537f684ec608a7e9f64776. A commit cannot
contain its own hash; the final handoff report records the resolved new HEAD.

### P2: malformed recovery and worker health

Root cause: decoded JSON was assumed to be a dict, so [] raised AttributeError
outside the expected exception handler. Recovery checks object type before .get;
non-object/malformed rows fail closed through the existing unavailable-journal
policy. No line is skipped, repaired, truncated or appended to a corrupt journal.
Regressions cover [], null, number, string, boolean and malformed JSON.

An outer worker boundary observes unexpected startup/task/close exceptions and
unexpected early return, increments errors and publishes a warning with the cause.
Failed workers reject subsequent offers with RuntimeError, handled by the existing
pipeline failure isolation. Flush detects a failed worker; successful barriers
acknowledge published metrics. Tests inject AttributeError at startup, in a task
and on close, plus an unexpected return. Champion enabled/disabled/faulted result
and journal equivalence now also covers an actually terminated worker.

### Previous fix validation and resource evidence (historical af929865)

- Focused: 63 passed (44 initial + 19 new parametrized cases).
- Entire qtr_micro_scalper: 771 passed; full repository: 1,273 passed.
- Changed Python files Ruff and format: PASS. Strict mypy src plus audit utility:
  PASS, 102 files. Compileall src/tests/audit utility and git diff --check: PASS.
- Resource proof: 100,000 accepted synthetic books, <=64 retained quotes,
  provenance cache=1 <=256, zero drops; peak RSS 36.0 MiB, post-warmup growth
  0.0 MiB. Streaming 20,000 rows from 43,828,890 bytes: RSS 33.625 ->36.0 MiB.
- Existing caps, queue size, 16,384-byte row bound, SQLite cache and disk dedup
  remain unchanged. Two additive provenance fields increase the measured fixture
  by 100 bytes per row. Journal/index disk growth remains unbounded by design.
  Provenance eviction can conservatively reduce coverage until the next snapshot.
- All tracked source outside the two telemetry/journal modules is byte-identical
  to the fix parent. Production checkout is clean on e10b347269808c8f2fa9c3816a8e8ad3f8701199
  by read-only verification. No service/config/data write, production deployment,
  restart, network feed, private API, push or merge was performed.

The runtime remains optional None by default. Offline regressions prove these
cases; production quote coverage/profitability and a new independent review are
not established. The active-state TTL claim above was superseded by the terminal-evidence fix.
Detailed new facts, commands and full resource payload are under `fix_review`
in reports/scalper_cost_aware_execution_shadow_v1.json.

### Current blocking P2 validation

- Focused: 70 passed; qtr_micro_scalper: 778 passed; full repository: 1280 passed.
- Ruff check/format on both changed Python files: PASS. Strict mypy src plus audit
  utility: PASS (102 files). Compileall src/tests/audit utility and diff check: PASS.
- cap=1 actual quote-only overflow with PRICED OPEN remains protected at T+1000
  and far past the former idle monotonic deadline; new ETH plan rejected. Healthy
  long OPEN and both healthy/gapped WAITING_ENTRY remain protected too.
- Actual dropped terminal releases OPEN or waiting capacity, including EXPIRED
  after its entry window. No journal row until late actual terminal; duplicates
  produce exactly one incomplete/null-net row. Pending activation cannot resurrect.
- Evidence registry churn: 1000 capacity rejections with one protected OPEN gives
  <=2 registry identities; 100 completed lifecycles gives <=1 after each terminal.
- Existing P1 provenance, malformed recovery, worker health and enabled/disabled/
  hook-faulted/dead-worker Champion equivalence regressions remain PASS.
- Repeated offline resource proof: 100000 synthetic quote observations, <=64 retained
  quotes, zero drops, 0.0 MiB growth after warmup, peak RSS 36.0 MiB. Streaming
  recovery: 20000 rows / 43828890 bytes, RSS 33.625 -> 36.0 MiB. Fixture-specific.
- Only observer runtime, its regression file, this document and the existing JSON
  report change. Runtime remains None by default; no formula/PIT/Champion strategy,
  universe/V3-H1, journal schema or worker observability change.
- No production checkout write, deployment, restart, push, merge, configuration
  change, feed connection, private API/order call or forward sample.
