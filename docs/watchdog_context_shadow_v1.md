# Watchdog Context Shadow Consumer V1 — amended acceptance

MICRO WATCHDOG SHADOW INTEGRATION: READY

Candidate only, evaluated 2026-11-23 UTC. Includes the mandatory P0 SOURCE / PIT
AMENDMENT dated 2026-11-21. Baseline:
`37a6baef92227c63f9084db55ac649381cf36552`; branch:
`feature/scalper-watchdog-context-shadow-v1`.
No deployment, push, merge, service restart, LIVE enablement, production-config
change or prospective sample was performed.

## Integration and independence

This is a separate post-decision telemetry process. None of the 96 original
source files changed (Git object hash comparison); no existing runtime imports
or invokes the new modules. The CLI reads existing Micro EntryFeature schema 1
JSONL after independent decisions have been produced. It maps the original
`decision_timestamp` to `MicroDecision.decision_at`; it never substitutes now.
The explicit API can accept a durable decision_id instead of a trade_id.
Blocked decisions absent from EntryFeature telemetry are not invented.

Micro never waits for this process, its SQLite, source reader, lookup or output.
No order client, quote client, network adapter, Telegram transport, control
snapshot, producer SQLite index, score update or production-state writer is
imported. Failure can stop attribution or record UNAVAILABLE, but cannot change
an independently completed Micro decision. No unit or automatic scheduler was
installed. READY authorizes review of this candidate, not a production launch.

## Actual sources and independently established schemas

STANDARD unit: `qtr-watchdog-unified-observer-v1.service`.
WorkingDirectory: `/opt/qtr/watchdog-unified-release-v1-66cb0ff`.
Tracked-clean commit: `66cb0ff72ba0de73d32ca38806d8272c9e858bde`.
ExecStart: `/opt/qtr/watchdog-shadow/.venv/bin/python -m
market_signal_assistant.watchdog.runtime.observer --data-root
/opt/qtr/watchdog-shadow-data/watchdog-unified-live-v1-20261120T0921Z
--adapter-state-db /opt/qtr/watchdog-shadow-data/ops/watchdog-unified-telegram-v1-20261120T0921Z/delivery.sqlite3
--adapter-unit qtr-watchdog-telegram-unified-v1.service --symbols-per-loop 8
--api-calls-per-minute 60 --detection-only`.
PYTHONPATH is the checkout's src. These adapter flags belong to the existing
producer; none of their Telegram state is used by the consumer.

Journal:
`/opt/qtr/watchdog-shadow-data/watchdog-unified-live-v1-20261120T0921Z/events/events.jsonl`.
Manifest: the same data root's `provenance.json`, SHA-256:
`be0d8339252dfd20dbe442941733a844896e79b98d621be7433115a7e0845152`.
Manifest commit_sha, data_root, event_journal, mode DETECTION_ONLY and version 1
are pinned; `state/runtime-mode.json` must independently be exactly schema 1 /
DETECTION_ONLY. Dataset_id is `watchdog-unified-live-v1-20261120T0921Z`.

Source schema 1 has aware UTC ISO8601 event_time, available_at, detected_at,
feature observed_at/available_at, anomaly_types/score, state, tier and price.
The amendment identifies STANDARD-tier 15m candles / approximately 10m checks,
and detections 15m43s–15m48s after decline examples. This heterogeneous journal
also has CORE/ACTIVE/COLD_START rows. Its manifest source_intervals is a list
(1m/5m/15m), not a per-event binding. **source_interval remains UNKNOWN**;
STANDARD context is never represented as a guaranteed early signal.

FAST unit: `qtr-watchdog-fast-watch-v2-retry-20261121.service`.
WorkingDirectory: `/opt/qtr/watchdog-fast-watch-v2-shadow-retry-20261121T104333Z`.
Actual branch `watchdog-fast-watch-v2-parser-recovery`, tracked-clean commit:
`155411e0bee81e227a014532951b3aa548c10fa8`.
ExecStart: the same Python executable, `-m
market_signal_assistant.watchdog.runtime.fast_watch_v2 --checkout
/opt/qtr/watchdog-fast-watch-v2-shadow-retry-20261121T104333Z --data-root
/opt/qtr/watchdog-shadow-data/watchdog-fast-watch-v2-retry-20261121T104333Z
--expected-commit 155411e0bee81e227a014532951b3aa548c10fa8
--symbols DOTUSDT FARTCOINUSDT GRAMUSDT`.
PYTHONPATH is this checkout's src.

Journal:
`/opt/qtr/watchdog-shadow-data/watchdog-fast-watch-v2-retry-20261121T104333Z/events/events.jsonl`.
Manifest: the same root's `provenance.json`, SHA-256:
`9f20c962786a07206baa14ce6402e07f5e9248139c7f652cf83069be47dd5073`.
It explicitly binds commit, FAST_WATCH_V2_SHADOW mode,
bybit-public-linear-ws-kline.1-confirmed source, interval 1m and pilot symbols.
No mode file is invented for this producer. Release/dataset fields absent from
the manifest remain UNKNOWN; exact root/path/hash retain dataset identity.
FAST is always **EXPERIMENTAL_CONTEXT_ONLY**, independent of STANDARD.

FAST schema was not presumed compatible. Its actual JSONL was read separately;
its deployed events/models.py, events/journal.py, models.py, features.py,
baselines.py, aggregation.py, state_machine.py, journal.py and jsonl_io.py were
independently hashed and found identical to the pinned Unified implementation.
The machine report contains each hash. FAST producer start binds its own
WatchdogEventJournal path; its parser accepts closed 1m frames with chronology,
continuity and receipt-time checks. Consumer additionally requires FAST wire
tier FAST_WATCH_SHADOW; Unified accepts CORE/ACTIVE/STANDARD/COLD_START.
FAST lacks OI/funding in this pilot; validity does not imply feed completeness,
24h stability, early detection, alpha or superiority over STANDARD.

Producer review covers frozen event/feature models, explicit serializer,
completed-candle features, as_of-filtered baselines, sequence aggregation and
same-symbol state-machine chronology. No producer object was instantiated.
Journal append writes JSON/newline, flushes/fsyncs; its index rejects replacement
or truncation, rather than promising transparent rotation. Partial tails can
occur. Producer line cap is 1 MiB; consumer conservatively rejects above 64 KiB.
Timestamps alone are SOURCE PIT evidence, not proof of consumer possession.

## Forward PIT, durable first-seen and replay

SQLite `dedup.consumer_first_seen_at` is **not producer time, file mtime or a
historical timestamp inferred during replay**. Admission is two-phase:
1. Validate/provenance-check a bounded batch and atomically commit event/hash,
   context and byte cursor, with first-seen NULL.
2. After that admission is durable, read the consumer's UTC clock and durably
   seal NULL first-seen values. Only then can forward lookup use those rows.

If interrupted between phases, pending rows remain unavailable. After restart,
sealing uses the new actual clock, conservatively later than original admission;
no historical first-seen is fabricated. Once non-NULL it never changes on replay
or restart. An SQLite trigger rejects moving it in either direction or clearing
it. Duplicate hash replay cannot promote or recreate an evicted event. A durable
clock floor rejects backwards consumer-clock movement. Source detection after
the actual ingest clock is invalid evidence, not silently backdated.

Default `lookup(symbol, as_of=T, source_key=...)` is FORWARD and only queries
already ingested, durable, bounded state. It does not refresh, poll or wait for
new evidence. Conditions are inclusive at integer-microsecond precision:

```
event_time <= available_at <= detected_at
feature.observed_at <= feature.available_at <= detected_at
detected_at <= consumer_first_seen_at <= T
```

All raw features are validated, even those not projected, since the anomaly
score may depend on them. Sequence steps must be ordered and <= detected_at.
No latest-state fallback exists. Lack of pre-decision evidence returns
UNAVAILABLE / NOT_INGESTED_BEFORE_DECISION, NOT_AVAILABLE, zero forward matches.

Explicit `attribution_mode=REPLAY_ONLY` enables exploratory source-time joins
without claiming consumer possession at T. Those results have pit_status
REPLAY_ONLY, source_pit_status VALID when source constraints pass, actual durable
first-seen values, and NOT_AVAILABLE when first-seen > T. A replay request is
never promoted to FORWARD, even if its timing could otherwise qualify.
Replay data is not causal performance, champion/challenger or future-gate proof.

Each output schema 2 row records requested_attribution_mode, attribution_mode,
availability_to_micro, consumer_first_seen_at, consumed_at and
attribution_written_at separately. consumed_at means lookup/attribution creation;
written_at is stamped at the first journal-persistence attempt, not represented
as an exact post-fsync hardware timestamp. Every matched event also carries its
own first-seen; top-level first-seen is their maximum, or NULL for no matches.
Only nonempty eligible FORWARD context is labelled AVAILABLE_BEFORE_DECISION.
Unavailable/empty rows are excluded from forward evidence by REPLAY_ONLY mode
and UNKNOWN/NOT_AVAILABLE availability. Output ownership binds the requested
mode; an existing replay journal cannot be reopened as a forward dataset.

## Durable state, dedup and recovery

Own database: `<state-root>/qtr_micro_watchdog_context_cursor.sqlite3`.
SQLite user_version 2; source schema 1; attribution schema 2; Micro input schema 1.
SQL fingerprint, complete source registry and limits hash are bound in meta.
Incompatible/corrupt state is not recreated or migrated. Registry/limit/mode
changes require an explicitly separate state root, never a silent reset.

Tables:
- meta: schema/registry/limits fingerprints, clock floor, attribution request mode.
- sources: source identity, dev/inode, byte cursor, first/last 4 KiB anchors,
  status/reason, updated_at.
- dedup: source/event_id primary key, canonical payload hash, immutable nullable
  consumer_first_seen_at, symbol, eligibility, VALID/CONFLICT status.
- contexts / symbols: bounded projection and per-symbol max_seen/eviction floor.
- quarantine: source offset, rejected payload hash and reason.
- outbox / written: immutable attribution, Micro payload hash and durable ack.
- output_state / input_state: separate path/inode/offset/anchor checkpoints.

Indexes cover source/symbol/eligibility/conflicts and pending first-seen, avoiding
repeated full-history scans to seal a batch. SQLite WAL, synchronous FULL,
2 MiB page cache, FILE temporary storage, 50ms busy/lock budgets, 256 KiB value
limit, 64 KiB SQL limit and five-million-op VM budget bound database work.
Filesystem latency is not a real-time guarantee; it can only delay this separate
telemetry process, never the independent Micro decision.

Hash: SHA-256 over the entire decoded source payload, sorted JSON keys, compact
separators, UTF-8, ensure_ascii=False, allow_nan=False. Duplicate JSON keys and
nonfinite values are rejected. Whitespace/key order are irrelevant; 1 vs 1.0 or
lexically different timestamps are not deliberately collapsed. Unknown fields
remain hashed. Same source + event_id + hash is a duplicate; different hash
permanently quarantines the event and removes usable context. No overwrite.
Conflicts are scoped to source/symbol/event time, so an unrelated/future event
cannot contaminate an earlier symbol query. Families never dedup across sources.

Partial source/input line does not advance its cursor and is never repaired.
Replacement, truncation, anchor mutation, malformed schema/PIT/provenance or
capacity overflow fail closed for that source. Missing initial source is
unavailable. Lookup checks caught-up cursor/identity/provenance before selection
and rechecks them before returning. Concurrent append may make it unavailable;
lookup never waits for catchup. Anchors are not a cryptographic audit of every
old middle byte: the independently established immutable-source contract remains
required. Corruption/mutation does not trigger a rename or repair path.

Output: `<state-root>/qtr_micro_watchdog_context_shadow.jsonl`, never the trade
journal. One immutable record per Micro identity x source; requested mode is
bound to the owned dataset. Output ownership is committed before append.
Flush/fsync precedes SQLite acknowledgement. A complete orphan line after crash
is validated/reconciled on restart without a duplicate. Torn, conflicting,
replaced, duplicate physical or unowned nonempty output fails closed, no repair.
Micro input cursor advances only after all source outputs are durable. Existing
attribution, including an unavailable result, is never rewritten with later data.
Disk-full/lookup/consumer exceptions become telemetry errors, not trading errors.
Durable dedup/outbox grow on disk intentionally; bounded RAM is not constant disk.

## Retention, freshness and projection

Query contract: latest up to eight eligible events within a one-hour research
lookback, separately per source. Sort eligible DESC/event_id DESC. Retention
advances with max source eligibility, not wall time or query time. Durable
per-symbol eviction floors prevent pretending that a partial cache is complete:
if exact top-N coverage cannot be proved, return HISTORY_NOT_RETAINED. Future
capacity eviction may make historical context unavailable, never substitute
latest state. Cache scope is not a trading freshness gate.

Freshness defaults UNKNOWN for both families. Context age = T-event_time;
detection latency = detected_at-available_at. Optional separate research limits
standard_fresh_seconds/fast_fresh_seconds can classify FRESH/STALE, without
changing any trade. STALE may retain source-PIT-valid research rows, explicitly.
Source interval UNKNOWN stays UNKNOWN; FAST 1m is explicit manifest evidence.

Raw feature cap 32, allowlist: normalized_range_5, range_width_10,
range_touch_density_10, relative_volume_20, volume_acceleration_3, price_change_1,
price_acceleration, absolute_price_acceleration, realized_volatility_5,
open_interest_change, funding_rate. Retain name/value/unit/observed_at/available_at.
Score is only watchdog_anomaly_score. Detector membership, state, tier and price
are bounded. No arbitrary source bodies, sequence bodies, missing/stale-data
arrays, contributors or reasons are copied into attribution. VALID means source
schema/provenance/PIT, not full market-data coverage or a trading recommendation.
No native or derived episode is invented.

## Bounds/configuration

Defaults / hard caps:
- Sources <=4, no path aliases.
- Batch 256 rows / 1 MiB; hard caps 1,024 rows / 4 MiB.
- Source and Micro input line <=65,536 bytes; metadata/config <=65,536 bytes.
- Per source 256 symbols / 128 contexts each; hard caps 1,024 / 512.
- Match count <=8; SQL limit N+1; retention 172,800s >= lookback 3,600s.
- Raw features <=32, sequence <=256, projected event <=16 KiB, output <=128 KiB.
- All journal reads bounded; no full-file materialization or lifetime event map.
- CLI one Micro batch, 1..128 refresh batches/source; default one. No new daemon.

Python API accepts immutable ContextLimits. CLI source JSON has `sources` array
with key, family, journal, provenance, provenance_sha256, commit, optional
mode_file. Explicit `--attribution-mode FORWARD|REPLAY_ONLY` defaults FORWARD.
State must be outside Watchdog roots and the Micro source directory. Example:

```sh
PYTHONPATH=src .venv/bin/python -m market_signal_assistant.qtr_micro_scalper.watchdog_context_shadow \
  --sources <reviewed-registry.json> --state-root <isolated-owned-directory> \
  --micro-journal <read-only-entry-feature-journal> --refresh-batches 32 \
  --attribution-mode FORWARD
```

No actual production registry/config or launch command was installed.

## Acceptance evidence and limitations

Exact commands, counts, measured values, source/implementation hashes and bounded
examples are in `reports/watchdog_context_shadow_v1.json`.
- Targeted: 63 passed; Scalper: 708 passed; full suite: 1,210 passed.
- Ruff PASS; format PASS after style-only correction with AST equality proof.
- Strict mypy source + utility: 100 files PASS; compileall PASS.
- Equivalence: eight LONG/SHORT x lookup success/failure x FORWARD/REPLAY cases;
  score and full trade (direction/entry/stop/targets) identical; 34 identical
  lifecycle inputs/results per case. All 96 original source hashes unchanged.
- PIT/exact boundary/future features/sequence, first-seen durability/immutability,
  duplicate replay, unavailable past decision, permitted later decision,
  admission-crash sealing, clock regression, source-family contract, dedup,
  cursor, partial tails, rotation/truncation, capacity/floor, bounded-read spy,
  crash-after-fsync, torn output, disk-full and faulty-forward-claim tests pass.
- Memory: 50,000 generated/streamed rows (19,300,000 bytes), 50,000 durable dedup,
  16 retained contexts; peak RSS 35.68359375 MiB, growth 2.125 MiB, plateau from
  10,496 through 50,000 rows; elapsed 4.86s. Assertions: peak <128 MiB, growth
  <32 MiB, retained <=16 each batch. No whole source loaded into Python memory.
- Actual STANDARD: independently audited 8,000-row / 38,195,496-byte prefix;
  consumer caught up 26,309 events, all valid, duplicates/conflicts 0.
- Actual FAST: all 3,190 rows / 19,688,967 bytes audited and ingested, all valid,
  duplicates/conflicts 0. Maximum lines STANDARD 7,363 / FAST 7,136 bytes.
- Prefix SHA-256 unchanged after reads for both; overall real peak RSS 35.875 MiB.
  Replay examples for both are explicitly REPLAY_ONLY/NOT_AVAILABLE; the same
  historical queries through default FORWARD return no events. These are
  diagnostic timestamps, not live Micro trades or causal forward performance.

STANDARD remained active/running, NRestarts=0, InvocationID
0f7b54747d9a48b5940bc132f50126d1. New FAST retry unit was already failed/failed,
NRestarts=0, InvocationID 408b6a19f2814e1ab6c7ef0096dce4ab; its durable historical
journal is readable. No claim of FAST current liveness, early detection,
profitability or continuous consumer deployment is made. No clock-accuracy
certificate is claimed; malformed/future/regressing clocks fail closed as tested.
Retention and disk limitations above remain explicit. No acceptance blocker
remains for this local shadow-only consumer.

## Intended files

1. src/market_signal_assistant/qtr_micro_scalper/watchdog_context_models.py
2. src/market_signal_assistant/qtr_micro_scalper/watchdog_context.py
3. src/market_signal_assistant/qtr_micro_scalper/watchdog_context_shadow.py
4. tests/qtr_micro_scalper/test_watchdog_context.py
5. tests/qtr_micro_scalper/test_watchdog_context_shadow.py
6. scripts/audit/watchdog_context_validation.py
7. docs/watchdog_context_shadow_v1.md
8. reports/watchdog_context_shadow_v1.json

Supplied CODEX task file (including amendment) remains unchanged by this task and
uncommitted. Generated logs, SQLite, virtualenv, fixtures and bytecode are excluded.
No secrets or full production evidence journals are included. No deploy/restart,
production change, LIVE, push or merge occurred.
