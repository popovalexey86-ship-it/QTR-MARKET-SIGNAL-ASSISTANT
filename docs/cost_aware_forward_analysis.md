# Cost-Aware forward research analyzer

This standalone, offline module reads the producer JSONL in binary read-only mode.
It is not imported by the service and changes no trading logic, journal schema,
preregistration, or H1 threshold. It never opens the producer SQLite or lock files.

From `/opt/qtr/scalper-shadow`:

```bash
.venv/bin/python -m market_signal_assistant.qtr_micro_scalper.cost_aware_analysis \
  data/qtr_micro_scalper_cost_aware_execution_shadow.jsonl \
  --features data/qtr_micro_scalper_entry_features.jsonl \
  --state reports/cost_aware_forward_analysis.sqlite3 \
  > reports/cost_aware_forward_sample.json
```

Create the reports directory if absent. Reports and analyzer state are already
ignored by Git. Run one analyzer per state file; sources are append-only, and
the state is a disposable analyzer-owned cache. Use a fresh state to rebuild.
State must remain outside the journal's data directory. Never pass a producer
database as state: existing foreign databases are refused before schema writes.

Each scan freezes the source size at open, reads bounded lines and leaves the
last unterminated line pending. Oversized complete lines are drained with bounded
reads and counted, not loaded. New appends are consumed next time. Device/inode,
offset and first/last 4 KiB checkpoint hashes reject replacement, truncation and
checkpoint mutation. Arbitrary interior modification is outside the append-only
contract; this is not a full-file integrity audit. Each source's inserts, counters
and offset commit together, so failed scans roll back. Cost and feature snapshots
are separate; late features update joins on the next invocation.

Disk usage scales with unique trades/features; Python retains no full-file rows or
net-R list. SQLite uses a bounded page cache and disk temporary storage for exact
median sorting. Initial feature indexing scans historical features; later runs
read only appended bytes. Reports retain day/config/status group summaries.

The writer contract is one terminal row per trade_id. The analyzer counts an
identical duplicate or conflicting duplicate, retains the first accepted row once,
and marks integrity false. Malformed/oversized rows and invalid PRICED metrics
also invalidate integrity. Such outputs are diagnostic only until the anomaly is
investigated. Unsupported schemas and non-FORWARD attribution count as malformed.
No input is repaired, rewritten or supplemented with synthetic records.

PRICED metrics require finite gross/fee/net, nonnegative fees, consistent
gross-minus-fees arithmetic, entry presence and terminal/entry/exit pricing status.
Null/invalid PRICED metrics are excluded with reasons; UNPRICED and EXPIRED/no-entry
are reported separately and never converted to zero-return trades. PF is summed
positive net R divided by absolute summed negative net R. Zero returns count in
the positive-share denominator. Empty/no-loss PF is JSON null with an explicit
status, not a division-by-zero or invented finite value.

Only executable gross R, research fees R and taker/taker net R are aggregated.
Champion result_r is never joined. Quote age is milliseconds; spread is bps;
coverage counts/mean/min/max are split into all terminals and eligible PRICED.
Maker public-print touch/trade-through and window-completeness counts do not
prove fills. Top-of-book, one-base-unit pricing does not establish actual size,
depth, market impact or account fees. Partial exits ignored by the runtime are
explicitly counted. Config hashes are listed to expose mixed scenarios.

Feature score joins require identical trade_id, symbol, direction and normalized
planned_at/decision_timestamp. Missing, mismatched or conflicting features yield
UNKNOWN; no approximate or positional join is attempted. Features are not used
to infer missing cost metrics. UTC terminal-day buckets and fixed score bands
`<70`, `70<=score<75` (frozen H1 annotation), `75<=score<80`, `>=80` are descriptive.
This does not alter H1 preregistration or optimize a threshold.

Checkpoint flags use eligible unique PRICED counts only: 30 telemetry sanity,
100 exploratory, 300 first decision-grade sample checkpoint. They are reporting
annotations, never production filters. Below 300 no profitability conclusion is
allowed. At/above 300, integrity, net PF>1, total net R>0, mean net R>0 and independent
time/direction stability review remain necessary before any Demo discussion.
Daily/direction summaries provide evidence for that review; a single day or one
direction cannot establish stability. No automatic Demo recommendation is emitted.
