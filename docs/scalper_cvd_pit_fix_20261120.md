# QTR Scalper CVD PIT contract fix — 2026-11-20

Acceptance: **PASS for the scoped correctness fix**, with an explicitly documented pre-existing repository-wide formatting failure. No strategy redesign or operational change.

## Provenance and scope

Worktree: `/opt/qtr/scalper-cvd-pit-fix`.
Branch: `fix/scalper-cvd-pit-contract-v1`.
Pinned baseline / intended commit parent: `5fce4c9b35b1e288342a4b0fdf2998e02ee72272`.
The single fix commit is created after acceptance; its exact SHA is available with `git log -1 --format=%H` and in the final acceptance response. No push, merge or deployment.

Read the complete Root Cause Audit (including all 162 cohort rows) and supporting JSON before source edits. Required inputs were read-only:

- `/opt/qtr/scalper-root-cause-audit/docs/scalper_root_cause_audit_20261120.md` — SHA256 `4dc86d093375a9e5e62d154aa8b59254fc317131fe6f376c7b4bec653bd763ef`
- `/opt/qtr/scalper-root-cause-audit/reports/scalper_root_cause_audit_20261120.json` — SHA256 `c5f8b3db72eb39b6a00c3e083c5e4b871a18f1d80185324706855ab804ea58ac`

The previous audit's F1 is confirmed at the actual baseline source, not inferred from the task text. Original task file is preserved untracked and excluded from the commit. All writes, venv/tool installation and test artifacts stayed inside this fix worktree. Production data/config/services were not modified; LIVE was not enabled; no sample started. A final read-only check confirmed production HEAD still equals the baseline and both corresponding production source files have baseline SHA256 and different inodes from this worktree.

## Confirmed root cause and failing-before evidence

Baseline `src/market_signal_assistant/qtr_micro_scalper/data/trades.py`:

- `TradeFlowAccumulator.ingest`, lines 91–117, updated symbol-local `_cvd_process`, `_cvd_by_day` and `_cvd_episode` immediately for every accepted primary event.
- `metrics`, lines 119–179, filtered rolling events by `exchange_at <= as_of` but returned latest cumulative caches at lines 158–163 without equivalent filtering.
- `start_episode`, lines 181–193, also initialized episode CVD from already-received events after a historical request boundary.
- `live/trades_ws.py:46–52` ingests before event_sink, and `pipeline.py:327–341` queues an already-applied event using the shared accumulator. Multiple later arrivals can therefore mutate cumulative caches before an earlier queued analysis calls `metrics(as_of=T)`.

This is reuse of symbol-local latest mutable state in a historical snapshot; it is not cross-symbol mixing, a timestamp comparison sign error, or LONG/SHORT normalization.

Before modifying runtime source, a deterministic test ingested E1 at T−2 (+150), E2 at T−1 (−50), E3 at T+1 (−1000), then queried T. Rolling delta was +100, but process CVD was −900 instead of +100. Pytest produced **1 intended assertion failure**, not an import/collection failure; the exact failure tail and log SHA are embedded in the JSON report.

The permanent baseline-compatible reproducer is `tests/qtr_micro_scalper/test_cvd_pit_regression.py`. It imports only interfaces that existed on the baseline, so it can fail for the intended reason when used with unpatched code. The proof script executes the pinned baseline source in an isolated in-memory module, runs this same test, asserts the expected future-leak failure, then runs it with the corrected implementation and asserts PASS. It does not checkout/change baseline files or touch production.

## Corrected contract and implementation

For every returned snapshot, **every contributing event has `exchange_at <= as_of`**. Exact equality is included. Trade timestamps and query timestamps remain normalized UTC; `exchange_at`, not arrival sequence or wall clock, decides contribution.

`data/trades.py` current functions:

- `_cvd_total:68–74` preserves baseline ordered floating additions; it never computes PIT by subtracting a large future total from latest CVD. Non-finite arithmetic fails closed.
- `__init__:86–115` retains the existing 75-second retention default and adds explicit operational record/symbol capacities.
- `ingest:121–148` preserves identity, late admission, ordinary/RPI/block semantics; future events are retained within bounds, not added to latest CVD caches for arbitrary historical reuse.
- `metrics:150–218` checks health/watermark, filters retained events by query time, and combines only an eligible past prefix with those eligible retained events.
- `start_episode:220–237` and `_episode_cvd_locked:263–296` filter both the initial episode seed and later arrivals. An episode boundary at/before compacted history is explicitly unavailable instead of silently starting from an incomplete subset.
- `_prune_locked:310–394` compacts only an arrival-order prefix of expired records. The watermark is the maximum primary event timestamp in the compacted prefix. A snapshot before that watermark raises `CvdPITUnavailable`; no fallback to latest totals occurs.
- `_check_capacity_state:298–300` / `_check_symbol_capacity:302–305` latch capacity exhaustion. Later feature/ingest/episode requests fail, even if records are subsequently removed; memory removal does not repair an event that could not be admitted.

Corrected causal path:

`public event -> bounded retained arrival sequence -> safe compacted past prefix + as_of-filtered retained events -> immutable TradeFlowMetrics -> existing snapshot timestamp validation -> unchanged score -> guarded entry-feature serializer`.

For process CVD, every compacted prefix event is at/before watermark <= as_of; every remaining contribution is individually filtered <= as_of. UTC-day CVD additionally selects the requested UTC date. Episode CVD additionally selects timestamps >= episode start; before episode start it remains None. No future contribution exists in any returned branch.

Wall clock is used only for retention maintenance. Querying a far-future `as_of` does not advance compaction or destroy an otherwise-supported historical query. If advancing real time/ingestion makes that historical answer no longer recoverable, it fails explicitly. Stability is guaranteed for supported history; indefinite history is not invented.

### Arithmetic and compaction parity

Prefix compaction preserves original arrival-order addition. It does not regroup the process/day additions into event-time sorted sums or introduce new CVD magnitude normalization. Baseline episode initialization used `sum(seed)` before adding later arrivals; an integer seed-count preserves exactly that split. A seed batch compacts together only when all of it is expired. This avoids rounding-driven strategy drift and requires no extra event archive.

The controlled baseline comparison verified **6,000 exact full TradeFlowMetrics matches** without future events, including accepted out-of-order arrivals, compaction, three UTC-day crossings and two episode initializations. The tests also cover cancellation-sensitive float inputs and very large future deltas that must not round away a small eligible past CVD.

### Downstream timestamp guard

`entry_telemetry.py:321–427`, `build_entry_feature_snapshot`, now rejects `flow.as_of > trade.planned_at` at lines 332–333. Its remaining AST is identical to the baseline function after removing that guard. There is one formatter-only line-layout change in the same function; no feature formula changed.

The live orchestrator already validates snapshot component timestamps before scoring/admission (`orchestrator.py:411–420`; `snapshot.py:268–298`). The new guard additionally protects standalone telemetry serialization. The integration test checks exact +10000 process/day/episode values, exactly 30 flow-score points, matching decision timestamp, durable feature JSON, rejection of future-dated serialization and pre-admission rejection by the orchestrator.

Feature schema remains **1**, with unchanged fields. TradeFlowMetrics fields/interfaces are unchanged. New optional constructor capacities and a ValueError subtype express unavailable state; there is no strategy/config/schema migration.

## Downstream consumer audit

All paths below are under `/opt/qtr/scalper-cvd-pit-fix/src/market_signal_assistant/qtr_micro_scalper/`. Package-wide searches covered `cvd_day`, `cvd_process`, `cvd_utc_day`, `cvd_episode`, `start_episode`, accumulator internals and `as_of`. No live consumer reads the private cumulative dictionaries or recreates CVD from a latest-state cache.

| Consumer | Exact location | Verified behavior |
|---|---|---|
| PublicTradeCollector.handle_payload | `live/trades_ws.py:46-52` | Ingests shared accumulator before event_sink; original race reaches one corrected metrics API; no CVD private-state reads. |
| with_live_collectors / _process_locked / _prepare_analysis | `pipeline.py:327-341,836,1089-1130` | Same accumulator instance; as_of=max(exchange_at,received_at), then metrics(symbol,as_of). No alternate cumulative state. |
| _combine_metrics / _validate_inputs | `data/market_state.py:297-329,418-435` | Copies corrected immutable process/day/episode fields; rejects source as_of after assessed_at; no latest-state reconstruction. |
| MicrostructureSnapshotBuilder / _validate_timestamps | `snapshot.py:108-173,268-298` | Rejects future component timestamps and >1second inter-component skew before admission. |
| _trade_flow_raw | `scoring.py:294-308` | Reads only supplied TradeFlowMetrics CVD fields; weights/sign interpretation unchanged. |
| _analyze_locked | `orchestrator.py:397-469,495-504` | Builds/validates snapshot before scoring; decision journal receives corrected derived score; telemetry gets same analysis. |
| _process_snapshot_locked | `shadow_runtime.py:208-278` | Re-scores the supplied validated bundle; no accumulator/latest-cache bypass. |
| capture / build_entry_feature_snapshot | `entry_telemetry.py:310-318,321-427 (guard332-333; fields366-368)` | Copies corrected flow fields; added source as_of<=planned_at guard also protects standalone serializer; feature schema remains1. |
| Normalized snapshot optional CVD fields | `data/models.py:199-201,323-325` | Value container/finite validation only; no separate mutable cumulative implementation in live path. |
| simulate_trade_flow | `data/trades.py:397-433` | Uses same accumulator API. Existing offline helper sorts its supplied iterable; not a live journal reader, unchanged, never used for large-history validation here. |
| Indirect analysis/analytics consumers | `data/liquidity.py / protected_runner_experiment.py / micro_profit_experiment.py / operator_events.py / control_plane.py:package-wide CVD symbol search` | No private CVD caches or cumulative reconstitution. Existing event/score observations only; algorithms unchanged. |

Historical journal analytics read already-persisted observations; this fix does not rewrite or authenticate old CVD values. Caller-fabricated metrics are not a substitute for the corrected API. The live producer uses the corrected accumulator and existing coherent snapshot guards.

## No strategy semantic change

Only two runtime source files change: the accumulator and the entry-feature timestamp guard. The other **94 of 96 source files** are hash-identical to baseline. The JSON report contains per-file baseline/current SHA256.

The AST of `TradeFlowMetrics`, status/result dataclasses, `simulate_trade_flow`, `_window`, `_delta`, `_signed_notional` and timestamp/symbol normalization is unchanged. The entry-feature function differs semantically only by its future timestamp guard. The strategy modules and configuration files have no diff.

Unchanged: score weights/thresholds, entry gates/thresholds, warning thresholds, liquidity/trade-flow thresholds, risk penalties/model, setup states, direction logic, holding period, TIME_EXIT, TP/SL, lifecycle timing, protected-runner and micro-profit logic, Telegram/Control Plane, dedup/late/block/RPI policy and symbol-removal subscription scope. No strategy parameter is tuned.

For valid non-leaking snapshots, parity is exact in the controlled replay. Observable differences are removal of future CVD contributions or explicit failure for state that cannot be represented safely (compacted history, capacity exhaustion, invalid source timestamp, non-finite arithmetic). These failures are operational correctness boundaries, not new alpha/eligibility thresholds. Existing pipeline worker failure callbacks expose a ValueError as unhealthy background state; no catch-and-use-latest fallback or automatic recovery was added.

## Regression and validation results

| Validation | Final result |
|---|---:|
| Failing-before regression on baseline | 1 intended failure; replay confirmed |
| New PIT / consumer regressions | 28 passed |
| Existing tests for trades + entry telemetry | 29 passed |
| Full Scalper suite | 645 passed |
| Full repository suite | 1147 passed |
| Project-wide mypy | PASS, 96 source files |
| Project-wide Ruff check | PASS |
| Ruff format check of changed Python files | PASS, 6 files |
| Syntax/bytecode compile without imports | PASS, 180 Python files |
| Diff / protected-AST / source-hash checks | PASS |
| No-future baseline parity | 6000 exact full snapshots |

Coverage includes future-event exclusion, inclusive exact boundary and microsecond exclusion, multiple future events, repeated supported historical queries, monotonic later queries, out-of-order arrival, multi-symbol isolation, both trade signs, UTC day boundaries, block/RPI behavior, episode seed timing, random reference invariants before/after compaction, unavailable history/clock rollback, resource exhaustion/latching, pinned future-head memory bounds and downstream score/journal propagation.

The primary randomized invariant uses seed 20261120 with 400 events, two symbols and 61 as_of values per symbol. The compacted out-of-order reference uses seed 173153 with 1000 events. These bounded diagnostics are in-memory/unit-test inputs, never synthetic production observations or journal rewrites.

Known baseline/tooling deviations are reported rather than hidden:

- Full-repository `ruff format --check .` reports 81 pre-existing unformatted files. All 81 are byte-identical to baseline and none overlaps a changed file. They were not reformatted. Scoped formatting and full Ruff lint pass.
- Pytest emits an existing pytest-asyncio unset-loop-scope deprecation. No runtime/pytest config was changed.
- Initial project-wide mypy could not resolve `telegram.ext` in the empty isolated venv. Installing the repository-declared optional `python-telegram-bot>=22.8,<23` only there resolved it; final mypy passes. Production dependencies were not touched.

Tool versions:

- python: `3.12.3 (main, Aug 31 2026, 10:18:26) [GCC 13.3.0]`
- ruff: `ruff 0.17.6`
- mypy: `mypy 2.4.1 (compiled: yes)`
- pytest: `pytest 9.2.0`

## Resource / bounded-memory proof

Default hard capacities: **100000 retained event records total**, **128 symbol states**. Each symbol has at most one process prefix scalar, one compacted-day scalar and one episode prefix scalar, plus timestamp/seed-count metadata. The dedup registry has at most one timestamp entry per retained identity and is bounded by retained records; it is not an all-time ID set. Prefixes do not retain individual lifetime observations.

Ordinary in-order records expire after the unchanged retention default75seconds. An unexpired/future arrival-order head or initial episode seed may delay compaction of records behind it, because changing their arithmetic grouping could alter baseline CVD. The hard record cap still applies. Dedup validity separately uses the original retention cutoff, so held raw records do not extend duplicate suppression or prevent a legitimate ID reuse after expiry.

Capacity exhaustion raises and **latches instance invalidity**, preventing partial CVD from being reused after an event could not be admitted. `remove_symbol` frees memory but does not clear that failure. No automatic retry/reset/fallback was introduced. A fresh accumulator is necessary to leave that invalid instance; no operational recovery was performed here. Requests older than the compacted watermark fail individually without poisoning otherwise-valid newer snapshots.

The bounded proof uses 6000 baseline-control snapshots followed by100000 generated in-memory events. It never opens a market history journal and does not create production observations. Resource measurements are offline process high-water RSS (`ru_maxrss`), not a systemd MemoryMax or a claimed production runtime limit.

| Processed events | Retained raw events | Process/day/episode prefixes | Peak RSS MiB |
|---:|---:|---|---:|
| 10000 | 76 | 1/1/1 | 33.4727 |
| 50000 | 76 | 1/1/1 | 33.4727 |
| 100000 | 76 | 1/1/1 | 33.4727 |

At100000 events the process/episode CVD is100000, while only76 raw records remain. Prefix accumulation therefore preserves legitimate past instead of turning cumulative CVD into a75-second sum. Total proof elapsed1.8336s; peak RSS33.4727MiB. The plateau and fixed state cardinality are corroborating measurements; hard capacities provide the actual record bound. RSS depends on object/string sizes and allocator, so this is not a universal byte ceiling.

No full-history materialization was introduced. Required audit JSON was a bounded supporting artifact; no production JSONL was loaded. Existing `simulate_trade_flow` still sorts its caller-provided offline iterable; that unchanged helper is not a live journal reader and must not be used as a full-history loader. The resource proof generates events incrementally and never uses that sorting helper for a large history.

## Remaining limitations and historical impact

Historical impact: **UNKNOWN** for the audited153-trade cohort. Aggregated entry features do not retain complete tick arrival order, queued as_of times, previous subscription seeds/resets or latest-ingested state. Neither affected-trade count nor corrected historical PnL can be reconstructed authoritatively. No old evidence was repaired, deleted, regenerated or relabeled, and no PnL improvement is claimed.

This is event-time PIT under the existing exchange_at convention, not a newly imposed receive-time/knowledge-time model. A newly received eligible past event can legitimately update a historical calculation; only events with exchange_at>as_of are excluded. Supported repeated queries remain stable after later **future-timestamp** ingestion. Older-than-watermark queries fail explicitly rather than returning a changed/latest cumulative estimate.

CVD scope remains accepted process/subscription-local history. UTC-day CVD is that process's accepted flow on a UTC date, not all exchange trades for the day; `remove_symbol` preserves the existing reset scope. Episode initialization before unavailable compacted history cannot be reconstructed and fails. Rolling-delta retention remains the original bounded-window feature contract; this patch is not a complete historical book/flow replay engine. Normal IEEE floating arithmetic remains baseline-compatible rather than introducing arbitrary precision or new normalization.

Future-dated source timestamps are rejected by existing pre-score snapshot guards and by the additional standalone telemetry guard. Externally fabricated metrics claiming a false timestamp cannot be authenticated from aggregate values alone; no live consumer reconstructs CVD that way. Old serialized values remain historical evidence, not newly corrected observations.

## Reproduction commands

All commands run only in the authorized worktree. They use test fixtures/synthetic in-memory diagnostics, never production market/order operations.

```sh
cd /opt/qtr/scalper-cvd-pit-fix
export PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src
.venv/bin/python -m pytest tests/qtr_micro_scalper/test_cvd_pit_regression.py -q
.venv/bin/python -m pytest tests/qtr_micro_scalper/test_cvd_pit.py tests/qtr_micro_scalper/test_cvd_pit_regression.py tests/qtr_micro_scalper/test_cvd_pit_consumers.py -q
.venv/bin/python -m pytest tests/qtr_micro_scalper/test_trades.py tests/qtr_micro_scalper/test_entry_telemetry.py -q
nice -n 19 .venv/bin/python -m pytest tests/qtr_micro_scalper -q
nice -n 19 .venv/bin/python -m pytest tests -q
nice -n 19 .venv/bin/python scripts/audit/cvd_pit_resource_proof.py
.venv/bin/mypy src
.venv/bin/ruff check .
.venv/bin/ruff format --check src/market_signal_assistant/qtr_micro_scalper/data/trades.py src/market_signal_assistant/qtr_micro_scalper/entry_telemetry.py tests/qtr_micro_scalper/test_cvd_pit.py tests/qtr_micro_scalper/test_cvd_pit_regression.py tests/qtr_micro_scalper/test_cvd_pit_consumers.py scripts/audit/cvd_pit_resource_proof.py
git diff --check
```

Syntax compile used Python `compile(text,path,"exec")` for every `.py` under src/,tests/ and scripts/audit/, without importing/running runtime code. All180 files passed. The JSON report embeds exact test log tails and SHA256 plus baseline/current source hashes. Isolated .venv and generated logs/test temp files are ignored; only the required JSON report is explicitly included despite the existing reports/ ignore rule.

## Intended commit files

- `/opt/qtr/scalper-cvd-pit-fix/src/market_signal_assistant/qtr_micro_scalper/data/trades.py`
- `/opt/qtr/scalper-cvd-pit-fix/src/market_signal_assistant/qtr_micro_scalper/entry_telemetry.py`
- `/opt/qtr/scalper-cvd-pit-fix/tests/qtr_micro_scalper/test_cvd_pit_regression.py`
- `/opt/qtr/scalper-cvd-pit-fix/tests/qtr_micro_scalper/test_cvd_pit.py`
- `/opt/qtr/scalper-cvd-pit-fix/tests/qtr_micro_scalper/test_cvd_pit_consumers.py`
- `/opt/qtr/scalper-cvd-pit-fix/scripts/audit/cvd_pit_resource_proof.py`
- `/opt/qtr/scalper-cvd-pit-fix/docs/scalper_cvd_pit_fix_20261120.md`
- `/opt/qtr/scalper-cvd-pit-fix/reports/scalper_cvd_pit_fix_20261120.json`

Commit message: `fix(scalper): enforce PIT-safe CVD snapshots`.

## Acceptance gate

- Confirmed original defect reproduced before source edits; permanent reproducer also fails against pinned baseline for the same assertion.
- Future events excluded from process/day/episode CVD; exact boundary, supported historical stability, out-of-order, symbols and randomized references covered.
- Downstream producers/consumers traced; corrected CVD reaches score and entry journal, with no mutable latest-state bypass.
- Strategy semantics unchanged;94 other source files unchanged; controlled no-future parity exact.
- Hard record/symbol bounds, fixed prefix metadata, pinned-head exhaustion and latched fail-closed behavior verified; no large JSONL materialization.
- Required test scopes/type/lint/compile checks pass. Scoped Ruff formatting passes;81 unrelated pre-existing global format deviations explicitly preserved.
- Production, LIVE, env/config, services, journals and prior samples untouched. No push, merge, deployment, restart or new sample.

READY_FOR_REVIEW
