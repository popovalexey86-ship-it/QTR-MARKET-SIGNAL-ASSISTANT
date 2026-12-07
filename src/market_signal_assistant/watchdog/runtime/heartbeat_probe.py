"""Read-only external liveness probe for the detection-only Observer.

Run from a separate systemd timer. It never starts or restarts the Observer.
Event count is deliberately absent: no anomaly is different from no market data.
"""

from __future__ import annotations

import argparse
import json
import subprocess
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any


@dataclass(frozen=True, slots=True)
class ProbeResult:
    status: str
    reason: str

    @property
    def exit_code(self) -> int:
        return 0 if self.status in {"OBSERVING", "WARM_UP"} else 2


def _read_json(path: Path, limit: int) -> dict[str, Any]:
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError(f"{path.name} exceeds size limit")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError(f"{path.name} is not an object")
    return value


def _instant(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("missing timestamp")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timezone-naive timestamp")
    return parsed.astimezone(UTC)


def _unit_started(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("missing unit start")
    parsed = datetime.strptime(value, "%a %Y-%m-%d %H:%M:%S %Z")
    return parsed.replace(tzinfo=UTC)


def evaluate(
    unit: dict[str, str],
    checkpoint: dict[str, Any],
    health: dict[str, Any],
    *,
    now: datetime,
    max_stale_seconds: int = 300,
    startup_grace_seconds: int = 900,
) -> ProbeResult:
    """Classify process and market progress without using anomaly/event counts."""
    now = now.astimezone(UTC)
    if unit.get("ActiveState") != "active" or unit.get("SubState") != "running":
        return ProbeResult("OFFLINE", "observer unit is not running")
    try:
        if int(unit.get("MainPID", "0")) <= 0:
            raise ValueError("invalid MainPID")
        started = _unit_started(unit.get("ActiveEnterTimestamp"))
        saved = _instant(checkpoint.get("checkpointed_at"))
        loop = _instant(health.get("last_loop_at"))
        runtime_started = _instant(health.get("started_at"))
    except (ValueError, TypeError) as error:
        return ProbeResult("INVALID_EVIDENCE", str(error))
    if checkpoint.get("status") not in {"starting", "running"}:
        return ProbeResult("INVALID_EVIDENCE", "observer checkpoint is not active")
    if runtime_started < started - timedelta(seconds=5):
        return ProbeResult("INVALID_EVIDENCE", "health belongs to an earlier run")
    if any(value > now + timedelta(seconds=5) for value in (started, saved, loop)):
        return ProbeResult("INVALID_EVIDENCE", "timestamp is in the future")
    if now - saved > timedelta(seconds=max_stale_seconds):
        return ProbeResult("NO_OBSERVATION", "observer heartbeat is stale")
    if now - loop > timedelta(seconds=max_stale_seconds):
        return ProbeResult("NO_OBSERVATION", "runtime loop is stale")
    if health.get("degraded") or health.get("acceptance_blocked"):
        return ProbeResult("NO_OBSERVATION", "runtime is degraded")
    market_raw = health.get("last_successful_market_update")
    if market_raw is None:
        if now - started <= timedelta(seconds=startup_grace_seconds):
            return ProbeResult("WARM_UP", "market observation not initialized")
        return ProbeResult("NO_OBSERVATION", "no successful market observation")
    try:
        market = _instant(market_raw)
        due_raw = health.get("next_market_update_due_at")
        due = _instant(due_raw) if due_raw is not None else None
    except ValueError as error:
        return ProbeResult("INVALID_EVIDENCE", str(error))
    if market > now + timedelta(seconds=5):
        return ProbeResult("INVALID_EVIDENCE", "market timestamp is in future")
    if now - market > timedelta(seconds=max_stale_seconds) and (
        due is None or now > due + timedelta(seconds=max_stale_seconds)
    ):
        return ProbeResult("NO_OBSERVATION", "market progress is overdue")
    return ProbeResult("OBSERVING", "market data and heartbeat are fresh")


def _unit_state(name: str) -> dict[str, str]:
    result = subprocess.run(
        [
            "systemctl", "show", name,
            "-p", "ActiveState", "-p", "SubState", "-p", "MainPID",
            "-p", "ActiveEnterTimestamp", "--no-pager",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    )
    if result.returncode:
        raise RuntimeError("systemctl show failed")
    return dict(
        line.split("=", 1) for line in result.stdout.splitlines() if "=" in line
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--observer-unit", required=True)
    args = parser.parse_args(argv)
    try:
        unit = _unit_state(args.observer_unit)
        checkpoint = _read_json(args.data_root / "state/observer.json", 65536)
        health = _read_json(args.data_root / "state/health.json", 1048576)
        result = evaluate(unit, checkpoint, health, now=datetime.now(UTC))
    except (OSError, ValueError, RuntimeError, json.JSONDecodeError) as error:
        result = ProbeResult("INVALID_EVIDENCE", type(error).__name__)
    print(json.dumps({"status": result.status, "reason": result.reason}))
    return result.exit_code


if __name__ == "__main__":
    raise SystemExit(main())
