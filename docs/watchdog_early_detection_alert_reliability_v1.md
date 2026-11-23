# Watchdog Early Detection & Alert Reliability V1

Scope: isolated implementation and offline replay. No production change, no
FAST Telegram consumer, no change to detectors, scores, state machine, polling,
or immutable historical data.

## Root-cause matrix

| Finding | Evidence | Classification | Repair in this candidate |
| --- | --- | --- | --- |
| Historical catch-up can give an event a logical bucket timestamp as `detected_at` | Unified runtime evaluated historical boundaries using the boundary as logical `now`; ADA-like alert was sent roughly five minutes after its recorded detection time | Confirmed code path; exact historical evaluation instant unavailable | Version 2 event evidence records actual evaluation/detection while retaining logical PIT time for engine and event ID |
| Historical Telegram decision reason cannot be proved per event | Existing SQLite stored aggregate `alert_policy_stats` and outbox status, without per-event reason | Confirmed evidence gap | Future policy decisions store `policy_reason` and `policy_decided_at` in the same outbox transaction; historical nulls stay null |
| 22 November correlated market episode produced suppressed strong events | Read-only replay of 149 events across priority symbols: 13 actual sent, 136 actual suppressed; reconstructed selection matched every status, including 12 `SYMBOL_COOLDOWN` cases | Confirmed selection; exact historical reason is inferred | Preserve full journal; expose reason codes for future decisions |
| FAST generated many repeated events | 3,190 immutable FAST events from three symbols; prior uniform impulse proxy yielded 33 per-symbol episodes | Confirmed event volume; proxy is retrospective | Separate offline causal episode policy; no FAST delivery enabled |
| Prior 24-hour FAST unit ended as systemd timeout | Runner remained under `RuntimeMaxSec=24h`; systemd labeled an otherwise clean 24h execution `timeout` | Confirmed lifecycle mismatch | Optional monotonic clean stop at 86,400 seconds; 25h systemd hard cap remains backup |

## Timestamp contract V2

The detection engine still receives the scheduled logical boundary. This is
necessary for the existing PIT, deterministic event ID, detector and state
contracts. Detection-only evidence has `schema_version=2` and separates:

- `event_time`: source market event time in existing event semantics.
- `market_boundary`: scheduled closed market bucket being evaluated.
- `available_at`: existing source feature availability time, preserved.
- `evaluation_as_of`: logical PIT evaluation time used by the engine and
  deterministic event ID.
- `evaluated_at`: actual UTC clock sampled immediately before evaluation.
- `detected_at`: actual UTC clock sampled after evaluation yields an event.
- `journal_written_at`: actual clock sampled after the event JSONL append
  returns, stored in the separate append-only
  `events/event-write-timing.jsonl`.

Chronology and PIT must be monotonic. The write confirmation is not atomic with
the source journal; a crash between writes leaves the source event intact and
stops recovery for review. It does not invent a historical write timestamp.
Version 1 journals remain unchanged and readable by the new parser. An old
deployed Telegram adapter is **not** compatible with V2 event fields, so an
Observer using V2 requires a coordinated adapter upgrade and a fresh dataset.
Alert freshness uses `market_boundary` for V2, preventing delayed evaluation
from making stale market information look current.

Telegram delivery needs a separate future contract: append a durable
`send_attempt_started_at` before each API call, then `api_accepted_at`,
Telegram `message_id`, and response/error metadata after an accepted response.
Timeouts are ambiguous and must retain the possibility of duplicate delivery.
API acknowledgment proves neither device delivery nor human reading. The
current candidate designs this contract; it does not migrate historical
attempts or claim receipt timestamps.

## 22 November alert decision audit

The read-only CSV `alert_decisions_20261122.csv` contains every priority-symbol
event observed from 12:00 to 12:59 UTC, event ID, actual SQLite status, and a
reconstructed reason. It is an analysis artifact outside the repository and
does not alter source journals or SQLite. The 149-event window has 124
`SECONDARY`, 12 `SYMBOL_COOLDOWN`, three `MATERIAL_ESCALATION`, five
`NEW_EPISODE`, and five `COOLDOWN_EXPIRED` reconstructed decisions. The 13
selected statuses and 136 suppressed statuses all agree with SQLite. **Every
historical per-event reason remains `INSUFFICIENT EVIDENCE` for exact proof**:
the replay substitutes `enqueued_at` for the unrecorded decision clock and
rebuilds prior state from journal order. The exact send-attempt and API-ack
times were not durable in this contract.

For future decisions, the outbox transaction records both `policy_reason` and
`policy_decided_at`. In the offline FAST policy, `FIRST_EPISODE` starts a new
candidate; `UPDATE` suppresses another qualifying event in that episode;
`REVERSAL` is an opposite-direction candidate after five minutes;
`MATERIAL_ESCALATION` uses the existing 15-point/30-minute criterion and keeps
the episode ID. The legacy Unified policy keeps its existing reason names and
notification limits; this candidate does not change live selection.

## FAST episode policy replay

The variants are deterministic and use only event data already available at
each decision. They do not use future candles or outcome labels for selection.
The offline comparison uses the frozen 3,190-event FAST dataset. A separate
retrospective **proxy**, never an input to policy selection, defines 33
per-symbol impulses from confirmed 1m candles: absolute close return at least
`max(0.2%, 4 × median prior-60 absolute 1m returns)` and volume at least
`2 × median prior-20 volume`, then 65-minute per-symbol de-clustering. A match
requires an alert from one minute before to three minutes after the first
qualifying close. This proxy does not establish ground-truth quality or
profitability.

| Variant | Alerts | Matched / 33 | Missed proxy episodes | Alerts without nearby proxy |
| --- | ---: | ---: | ---: | ---: |
| State entry | 13 | 4 | 29 | 9 |
| Causal pulse | 33 | 16 | 17 | 17 |
| Causal pulse plus reversal/escalation | 35 | 16 | 17 | 19 |

The last variant emits 32 first episodes, two reversals, and one material
escalation. Thus the additional reversal/escalation alerts did not increase
coverage of this specific proxy. An alert without a nearby proxy is a
**false-positive proxy**, not proof that an event was false. The dataset was
already inspected to formulate these variants; no independent validation or
threshold optimization claim follows from this replay.

All 3,190 events remain immutable and available even when a candidate alert is
suppressed. Exact event-ID duplicates are suppressed; conflicting duplicate
IDs, malformed lines, nonfinite features, per-symbol reversed chronology, and
missing required pulse features fail closed or produce no alert.

## Resource and rollout gates

The current FAST runner permits at most eight symbols. It **cannot** be used
for 20, 50, or 102 symbols by configuration alone. A synthetic Linux probe
measured only parsing and JSONL append for ten simultaneous minute-close
bursts, excluding the full detection engine, network, fsync and scheduler:

| Symbols | Median burst | Max burst | Probe peak RSS |
| ---: | ---: | ---: | ---: |
| 20 | 0.262 ms | 0.441 ms | 30,504 KiB |
| 50 | 0.858 ms | 0.928 ms | 30,504 KiB |
| 102 | 1.693 ms | 1.981 ms | 30,504 KiB |

The prior three-symbol live Shadow used about 25.8 MB/day of dataset,
31.7 MB peak memory and 79.65 CPU seconds/24h. Naive linear disk projections
are about 0.17/0.43/0.88 GB/day at 20/50/102 symbols; these are planning
figures, not capacity validation. Fourteen days at 102 symbols plus 2× safety
headroom would require roughly 25 GB, above the previously observed 15 GB
free. There is no new deletion or retention policy in this candidate.

Before any controlled Shadow test, measure current disk free, RAM, cgroup
events, WebSocket throughput, queue occupancy, reconnects, confirmed-candle
gaps, event write latency, and resource impact on existing services. Keep
`Restart=no`, MemoryHigh=256M, MemoryMax=512M, OOMPolicy=kill for the
three-symbol candidate; verify actual headroom. No full-universe live test is
authorized. A larger universe needs separate batching/sharding and a fresh
preflight, including API connection limits and backpressure under synchronized
closes. `--duration-seconds 86400` asks the normal stream to stop cleanly;
`RuntimeMaxSec=25h` is a fail-safe, not the primary stop. An external SIGTERM
uses the same normal close path.

The next test must use a new isolated checkout and dataset. Keep current
Unified Observer, Telegram consumer, and historical evidence untouched. If
V2 event evidence is tested with Telegram in a later separately approved
phase, upgrade the adapter in a coordinated cutover; do not point the old
consumer at V2 JSONL. Do not enable FAST alerts from this candidate.

## Open questions

- True first usable evidence and actual user receipt remain unmeasured in old
  logs; historical timestamps cannot be repaired retroactively.
- The retrospective impulse proxy omits market context and has no independent
  sample. It is unsuitable as a production selection target.
- Full-engine burst, prolonged backpressure, disk retention and 102-symbol
  operation are untested; the current eight-symbol bound remains in force.
- The two-write timing confirmation intentionally fails closed after an
  interrupted append and requires an operator recovery procedure before
  using it in production.
