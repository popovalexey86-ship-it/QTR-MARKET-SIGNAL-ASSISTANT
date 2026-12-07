# Watchdog Scalp Radar V3: Phase 0 reliability candidate

This document records the read-only 2026-12-07 VPS audit and the isolated
repair. It does not authorize deployment, service restarts, or a FAST pilot.

## Observed failure chain

- The Unified Observer and Telegram adapter run from production commit
  `66cb0ff72ba0de73d32ca38806d8272c9e858bde`. The VPS did not reboot
  between 2026-11-27 and 2026-12-06 (host boot: 2026-08-07 19:23:51 UTC).
- On 2026-11-27 at 06:46:18 UTC, systemd stopped and restarted the Telegram
  adapter. At 06:46:27 it began stopping the Observer; its runtime journal has
  `RUNTIME_STOP` with `status=clean`. The adapter was started again at
  06:46:29.619 UTC; the Observer was started at 06:46:29.630 UTC.
- At 06:46:30.385 UTC, Observer preflight logged `Telegram SQLite unreadable`.
  The process exited with status 78; systemd recorded `Failed with result
  'exit-code'`. The old code hid the underlying SQLite error category. The
  adapter was declared active by `Type=exec` before application-level SQLite
  readiness was proven. A startup race is plausible; the exact SQLite error
  remains unknown. The archive has not established who issued the restart.
- Both units use `Restart=no` and are disabled. The failed Observer stayed down
  until the next start on 2026-12-06 18:10:02 UTC, a 227.39-hour gap. A
  successful prior stop, zero recorded Observer cgroup OOM events in the
  current cgroup, and no host reboot do not support OOM/reboot as the cause.
- The 2026-12-07 read-only Telegram SQLite `quick_check` returned `ok` and its
  cursor/outbox tables were readable. This does not prove the database's
  condition at 06:46 on 2026-11-27.

## Repair contract

- Observer startup waits up to 15 seconds for the already specified Telegram
  adapter and its SQLite state. Only adapter inactivity, missing state, and a
  database read error are retried. Corrupt `quick_check`, missing source,
  identity/cursor mismatch, blocked or oversized outbox, and other integrity
  failures remain immediate fail-closed errors. If the startup deadline is
  exhausted, the original error still prevents a worker from starting. New
  logs include only a safe SQLite error category, never database contents or
  credentials.
- A separate read-only heartbeat probe checks systemd state, supervisor
  checkpoint freshness, runtime loop freshness, market progress and cadence
  deadline. Zero anomaly events can still be healthy. Missing/stale market
  progress cannot be reported as a quiet market. Its one-shot service and timer
  are templates only; they are not installed or enabled on the VPS.
- Telegram alert and manual-command outboxes now persist `send_attempt_at`
  before a network call and `api_acked_at` after a successful Telegram API
  response. Both are UTC Unix seconds. Existing historical rows remain NULL;
  they are not backfilled. A crash between an API acknowledgment and the
  SQLite commit remains an ambiguous at-least-once delivery window, and the
  timestamp does not imply user receipt or reading.
- A failed transient Observer checkpoint can be resumed only with the explicit
  `--resume-reviewed-transient` operator flag, after reviewing the failure and
  source evidence. Its timestamp, reason and child PID must be complete.
  Integrity failures remain blocked even with that flag. This is a manual
  recovery path, not an unattended restart policy.

## Current recovery and deployment gate

The existing pilot units are disabled and `Restart=no`; a reboot or process
failure does not recover automatically. `Restart=on-failure` must **not** be
enabled on the old unit: it would also retry status 78 unless paired with
`RestartPreventExitStatus=78`, and a transient checkpoint requires explicit
review. The heartbeat timer needs an operator-owned alert destination and
deployment review before it is enabled. No unit, secret or dataset was changed
by this candidate.

On 2026-12-07 around 04:04 UTC the Observer was running with fresh market
progress, 73 eligible symbols, 70 baseline-ready symbols, and 2,851 events
recorded after the 2026-12-06 restart. The append-only event journal had
64,632 valid JSONL records at that snapshot. Gap evidence records 123
`inactive_reentry` and 51 `catchup_cap_exceeded` records, including the long
downtime; these are not silently backfilled as timely detections. The dataset
therefore has an explicit historical observation gap. Current VPS headroom was
about 6.0 GiB MemAvailable and 9.4 GiB disk free; this is a point-in-time
measurement, not a long-term capacity guarantee.

Review before deployment: exact STOP/START initiator from privileged auth
logs, failure reason category on any future SQLite startup error, test results
from an exact candidate checkout, and a controlled rollback that preserves
the current data root and Telegram SQLite. Do not start FAST or change
Scanner/Micro/Scalper as part of this Phase 0 repair.
