# Read-only Scanner / Micro / Watchdog trade attribution

This separate CLI imports no service, trading pipeline, order client, network
client or producer database. It changes no Champion, H1 or preregistration logic.
It reads JSONL with `rb`; its only database writes are to an analyzer-owned SQLite
file outside every producer directory. No service restart or scheduler is needed.
Summary `live_enabled=false` / `shadow_only=true` describes analyzer policy, not
an independent assertion about a running service's configuration.

Run from the analysis checkout (use the existing production Python environment,
with this checkout's `src` on `PYTHONPATH`):

```bash
PYTHONPATH=src /opt/qtr/scalper-shadow/.venv/bin/python \
  -m market_signal_assistant.qtr_micro_scalper.trade_attribution \
  /opt/qtr/scalper-shadow/data/qtr_micro_scalper_cost_aware_execution_shadow.jsonl \
  --features /opt/qtr/scalper-shadow/data/qtr_micro_scalper_entry_features.jsonl \
  --state reports/trade-attribution-v1.sqlite3 \
  --watchdog-sources reports/watchdog-sources.json \
  --since 2026-12-08T17:29:15.879639+00:00 \
  > reports/trade-attribution.jsonl 2> reports/trade-attribution-summary.json
```

Create the analysis `reports/` directory first. Stdout has one JSON object per
trade; stderr has one summary object. Shell redirection should target analysis
reports, never any input/producer path. Exit 1 means at least one source could
not be scanned; diagnostic records are still emitted with explicit source status.
Malformed source counters invalidate that source's joins even when exit is 0.
Consumers must inspect statuses and integrity, not just exit codes. A bad registry,
foreign state or invalid CLI configuration fails before producing a normal report.

## Trade universe and exact joins

The universe is the union of entry features and Cost-Aware terminal trade IDs.
`--since` applies to normalized UTC plan time, inclusively; it limits output, not
the initial indexing scan. Without it all indexed plans are reported. This makes
missing Cost-Aware records visible instead of hiding them through an inner join.
`cost:MISSING` means no indexed terminal record for that plan, not a proven
missing terminal callback, completed trade, loss, zero return or failed quote.
Pending/open and completed-but-unobserved cannot be distinguished without separate
lifecycle evidence. Blocked Scanner/Micro decisions without a trade ID are outside
this universe and are never invented.

Micro snapshot matches require exact `trade_id`, symbol, direction and normalized
decision timestamp against the cost record when one exists. A feature-only plan
is identified by its feature trade ID and timestamp. `MATCHED` describes identity,
not completeness of every optional component. Output carries SHA-256 of the full
accepted entry and cost records, plus source paths, offsets and integrity counters
in the summary. Conflicting snapshots invalidate the entire snapshot, even if
the total score is unchanged; conflicting cost records suppress their metrics.
Identical duplicates are counted and not multiplied. No nearest-time trade join
or result-based selection is used.

Micro fields are the stored score components, market bias/state, trigger progress,
book/trade ages and spread. Scanner fields are the **embedded entry snapshot** of
the VerifiedPriceContextAdapter's Setup Pilot context. Freshness is recomputed
from `source_observed_at` at the original decision, never the current time. Future,
missing and naive timestamps are rejected explicitly. `--scanner-max-age` defaults
to 900 seconds, an analytical annotation matching the adapter's default age limit,
not a new entry filter. Upstream Scanner record ID and independent receipt time
remain UNKNOWN: these fields were not persisted in the original snapshot. This
is evidence of the input snapshot used by Micro, not a fabricated end-to-end
Scanner event-ID linkage or independently reconstructed Scanner decision stream.

Cost outcome evidence is kept separate from all pre-decision fields. Only valid
producer PRICED gross executable R, research fees R and net taker/taker R are
shown as metrics, using the existing analyzer's validation. UNPRICED and no-entry
records retain null metrics. Timing includes entry delay and holding seconds,
with explicit NO_ENTRY/MISSING/INVALID statuses. INVALID chronology suppresses
all derived R (`metrics: null`), sets `cost.status: INVALID_TIMING`, clears indexed
gross/fees/net and fee-scenario inputs, and excludes the row from every performance
aggregate, score band, day/direction breakdown and sample gate. Raw timestamps,
prices and quotes remain outcome evidence under the explicit invalid status; raw
R values are not exported. Valid PRICED metrics are unchanged. Existing version-1
attribution indexes are revalidated once, one stored row at a time, in a single
transaction before upgrading to version 2; producer files and source cursors are
untouched. Interrupted upgrades roll back and retry on reopening. Entry/terminal timestamps and
quote evidence remain outcome information; they must never be treated as
pre-decision predictors. Account fees, maker fills, actual size, depth and market
impact remain unproven. This is diagnostic attribution, not a causal explanation
of PnL or a profitability verdict.

## Watchdog provenance and PIT

`--watchdog-sources` is optional. Its bounded JSON registry uses the same source
contract as `watchdog_context_shadow`:

```json
{"sources":[{
  "key":"standard",
  "family":"STANDARD",
  "journal":"/absolute/dataset/events/events.jsonl",
  "provenance":"/absolute/dataset/provenance.json",
  "provenance_sha256":"<64 lowercase hex characters>",
  "commit":"<40 lowercase hex characters>",
  "mode_file":"/absolute/dataset/state/runtime-mode.json"
}]}
```

Use the actual independently inspected manifest hash and manifest commit. STANDARD
requires DETECTION_ONLY provenance and a separately verified runtime-mode file.
FAST uses its own FAST_WATCH_V2_SHADOW provenance, no invented mode file, and is
always EXPERIMENTAL_CONTEXT_ONLY. Source family, dataset identity, manifest hash,
commit and source identity remain attached to each context. A manifest's commit
identifies declared dataset origin; it does not prove the current producer's
executable matches that commit. Check the actual service separately. STANDARD
interval stays UNKNOWN when the manifest lists heterogeneous intervals.

Events are validated with the existing strict family-specific wire parser:
event time <= available_at <= detected_at; all feature observation/availability
times and sequence times must be causal. A disk index chooses the latest valid
same-symbol event with detected_at <= the Micro decision. It does not claim that
the event generated the trade or provides directional agreement. The selected
event includes detectors, anomaly score, tier, state and bounded feature evidence.
Event-time age is checked against `--watchdog-max-age` (default 900 seconds).
STALE is retained visibly, never promoted to fresh; absence is MISSING_AS_OF.
There is no historical lookback cutoff that silently turns stale into missing.
Missing source, unavailable source, invalid provenance, malformed input and
conflicting selected event have separate statuses. Families are never merged.

Every Watchdog association is **REPLAY_ONLY** and availability_to_micro is UNKNOWN.
The analyzer records its own durable first_seen timestamp, but does not infer
historical Micro possession from producer timestamps or backdate ingestion.
Source PIT chronology is distinct from forward availability. Cost producer rows
can remain FORWARD observations while this later cross-system analysis is
RETROSPECTIVE_ANALYSIS. No historical replay becomes a forward sample.

## Streaming and recovery

Use a new dedicated attribution state, not the existing cost-quality index.
Foreign or legacy databases are refused before schema writes. Source registry
identities and file path/device/inode are bound to cursors. Each scan freezes EOF,
reads at most 64 KiB + 1 per operation, drains oversized lines with bounded reads,
and leaves unterminated tails pending. Rows, malformed/oversized/duplicate/conflict
counters and byte offsets commit in one transaction per source; individual row
savepoints prevent partial inserts. A failed scan rolls back all that source's
new rows and offsets. Cached data from an unavailable source is not presented as
available by that invocation. Different sources have separate scan snapshots;
late append data is consumed on the next invocation and joins are recomputed.

First/last 4 KiB checkpoint hashes reject truncation, replacement and checkpoint
mutation. Arbitrary interior rewrite is outside the append-only contract; this
is not a whole-file audit or transparent rotation handler. Use a fresh state after
an investigated rotation. One analyzer process per state file is supported.

Python holds one input line, one output trade and at most one Watchdog event per
source. SQLite page cache is bounded and sorting uses disk temporary storage.
Disk scales with unique trades and events (no retention that silently drops
historical attribution). Repeat runs read only appended bytes; unchanged sources
read zero new payload bytes, with small checkpoint validation reads. Summary
append timestamps/ages describe file activity, not an assertion of feed health.
An idle file can be legitimate; a missing terminal record alone proves no cause.

No profit conclusion follows from this report. Existing sample gates 30 / 100 /
300, fee evidence, integrity and stability requirements remain unchanged.
