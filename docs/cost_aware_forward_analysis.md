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

## Explicit fee scenarios and quality dashboard

The default CLI fee source is `RESEARCH_SCENARIO` (maker 0.00020 / taker 0.00055,
decimal fractions: 0.020% / 0.055%). `priced` and the existing day/direction/score
summaries remain the unchanged producer metrics. Analytical recomputations are
under `fee_scenarios`; `quality_dashboard.selected_net_tt` uses `--fee-source`.
Fees are `(taker_entry_price + taker_exit_price) * taker_rate / risk_per_unit`;
net TT is executable gross minus these fees. Maker rates are provenance only:
this analyzer never assumes a maker fill. Decimal arithmetic precedes SQLite
float aggregation. Raw records and the frozen research defaults are never edited.

Optional `--fee-source ACCOUNT_OBSERVED --account-fees reports/account-fees.json`
selects an explicitly supplied credential-free observation. It is not a switch
to a public fee tier or an inferred account rate. Without valid evidence the
account scenario is `UNKNOWN`, never silently replaced by research fees.
The observation must contain exactly these fields (rates are decimal strings):

```json
{
  "fee_source": "ACCOUNT_OBSERVED",
  "source": "https://api.bybit.com/v5/account/fee-rate",
  "category": "linear",
  "observed_at_utc": "2026-12-08T18:00:00+00:00",
  "symbols": ["BTCUSDT"],
  "maker_rate": "0.00020",
  "taker_rate": "0.00055"
}
```

This example is a format illustration, not observed account evidence. Supply only
symbols for which the private read-only GET response actually confirms the same
rates; uncovered symbols are excluded from that scenario with incomplete coverage.
For accounts with different symbol rates use separately scoped reports, not a
single rate extrapolated to all symbols. The file hash, source, UTC observation
time, scope and both rates are emitted as provenance. A current observation applied
to older trades is a retrospective constant-rate scenario, not reconstructed
historical billing. Archive the observation with the report to reproduce it.
Credentials/API response dumps are rejected; the analyzer has no network client
and reads no credential environment. Its observation file is user-supplied
evidence, not cryptographic proof of a server response.

Bybit documents private read-only `GET /v5/account/fee-rate?category=linear`:
https://bybit-exchange.github.io/docs/v5/account/fee-rate . No order, leverage,
position or account-setting endpoint is needed. During this bounded step no
Bybit credential names were present in the running process, no checkout `.env`
was present, and `/etc/qtr/scanner-telegram.env` was unreadable; noninteractive
sudo also required a password. No authenticated request was made. Actual maker
and taker rates therefore remain UNKNOWN; they have not been compared numerically
with the research defaults or substituted into history.

Use a **new analyzer state path** when upgrading from the initial analyzer: old
indexes lack fee inputs for already consumed rows. Such rows remain raw metrics
but scenario coverage is explicitly incomplete. The optional `fee_inputs` table
is analyzer-owned and never written in the producer directory. All new basis
inserts share the existing source transaction; incremental offsets, bounded reads,
partial-tail handling and producer journal format are unchanged.

Dashboard coverage distinguishes PRICED/all unique terminals from entry/exit
pricing coverage among PRICED. EXPIRED/no-entry is not an executable loss or a
missing quote on an entered trade. Integrity counters aggregate both indexed
sources; inspect per-source counters as well (identical feature repeats are
allowed by the original join contract). Quote p50/p95 use nearest rank over
non-null eligible PRICED values separately for entry/exit ages (ms) and spreads
(bps); missing values are visible in existing `quote_quality` counts.

The checkpoint command uses the same streaming scan and always exits zero for
completed diagnostic checks, including unreadable journal/state (`UNKNOWN`).
Invalid command arguments still fail normally. Consumers must read the one-line
status, not use exit code as an assertion of sample readiness:

```bash
.venv/bin/python -m market_signal_assistant.qtr_micro_scalper.cost_aware_analysis \
  data/qtr_micro_scalper_cost_aware_execution_shadow.jsonl \
  --features data/qtr_micro_scalper_entry_features.jsonl \
  --state reports/cost_aware_quality_v2.sqlite3 --checkpoint
```

Stages are `<30 INSUFFICIENT_SAMPLE`, `30..99 TELEMETRY_CHECKPOINT`,
`100..299 EXPLORATORY_CHECKPOINT`, `>=300 DECISION_REVIEW_REQUIRED`, independent
of result sign. `decision_criteria_evaluable` means the numeric economic criteria
can be evaluated at >=300 with complete selected fee coverage and clean integrity.
It does not mean they pass or temporal/directional stability is established.
Stability is always `NOT_ASSESSED`, and Demo readiness remains false. Missing
scenario inputs cannot make this flag true. No scheduling or service modification
is part of this command.

Checkpoint flags use eligible unique PRICED counts only: 30 telemetry sanity,
100 exploratory, 300 first decision-grade sample checkpoint. They are reporting
annotations, never production filters. Below 300 no profitability conclusion is
allowed. At/above 300, integrity, net PF>1, total net R>0, mean net R>0 and independent
time/direction stability review remain necessary before any Demo discussion.
Daily/direction summaries provide evidence for that review; a single day or one
direction cannot establish stability. No automatic Demo recommendation is emitted.
