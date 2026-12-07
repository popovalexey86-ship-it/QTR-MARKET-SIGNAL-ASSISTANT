"""Independent Watchdog liveness check with durable operator notification.

This process reads Observer evidence and writes only its own small state file.
It never starts services, consumes Telegram updates, or touches market journals.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import tempfile
import time
import urllib.request
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from market_signal_assistant.watchdog.runtime.heartbeat_probe import (
    ProbeResult,
    _read_json,
    _unit_state,
    evaluate,
)
from market_signal_assistant.watchdog.runtime.lock import SingleInstanceLock

MAX_STATE_BYTES = 4096
RETRY_SECONDS = 60.0


def probe(data_root: Path, unit_name: str, now: datetime) -> ProbeResult:
    try:
        unit = _unit_state(unit_name)
        if unit.get("ActiveState") != "active":
            return ProbeResult("OFFLINE", "observer unit is not running")
        checkpoint = _read_json(data_root / "state/observer.json", 65536)
        health = _read_json(data_root / "state/health.json", 1048576)
        return evaluate(unit, checkpoint, health, now=now)
    except (OSError, ValueError, RuntimeError, json.JSONDecodeError) as error:
        return ProbeResult("INVALID_EVIDENCE", type(error).__name__)


def send_operator_message(token: str, chat_id: str, message: str) -> None:
    payload = json.dumps({"chat_id": chat_id, "text": message}).encode()
    request = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=8) as response:
        raw = response.read(65537)
    if len(raw) > 65536 or json.loads(raw).get("ok") is not True:
        raise ValueError("Telegram API did not acknowledge operator message")


def _read_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"version": 1, "phase": "healthy", "first_bad_at": None,
                "last_bad_status": None, "next_attempt_at": 0.0,
                "last_api_acked_at": None}
    value = _read_json(path, MAX_STATE_BYTES)
    if value.get("version") != 1 or value.get("phase") not in {
        "healthy", "bad_unacked", "bad_acked", "recovered_unacked"
    }:
        raise ValueError("operator notification state is invalid")
    first_bad_at = value.get("first_bad_at")
    next_attempt_at = value.get("next_attempt_at")
    if (
        value["phase"] != "healthy"
        and (isinstance(first_bad_at, bool)
             or not isinstance(first_bad_at, (int, float))
             or not math.isfinite(first_bad_at))
    ) or (
        isinstance(next_attempt_at, bool)
        or not isinstance(next_attempt_at, (int, float))
        or not math.isfinite(next_attempt_at)
    ):
        raise ValueError("operator notification state is incomplete")
    return value


def _write_state(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    encoded = json.dumps(state, sort_keys=True).encode()
    if len(encoded) > MAX_STATE_BYTES:
        raise ValueError("operator notification state exceeds size limit")
    temporary: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb", dir=path.parent, prefix=".state-", delete=False
        ) as stream:
            temporary = stream.name
            os.fchmod(stream.fileno(), 0o600)
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        temporary = None
        directory_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def tick(
    result: ProbeResult,
    state_path: Path,
    *,
    now: float,
    send: Callable[[str], None],
) -> str:
    """Send one alert per outage and one recovery notice, retrying after errors."""
    state = _read_state(state_path)
    phase = state["phase"]
    if result.status == "WARM_UP":
        return "WARM_UP" if phase == "healthy" else "RECOVERY_UNCONFIRMED"
    healthy = result.status == "OBSERVING"
    if not healthy and phase in {"healthy", "recovered_unacked"}:
        state.update(phase="bad_unacked", first_bad_at=now,
                     last_bad_status=result.status, next_attempt_at=0.0)
        _write_state(state_path, state)
        phase = "bad_unacked"
    elif healthy and phase in {"bad_unacked", "bad_acked"}:
        state.update(phase="recovered_unacked", next_attempt_at=0.0)
        _write_state(state_path, state)
        phase = "recovered_unacked"
    if phase not in {"bad_unacked", "recovered_unacked"}:
        return "HEALTHY" if healthy else "OUTAGE_ALREADY_REPORTED"
    if now < float(state["next_attempt_at"]):
        return "OPERATOR_NOTICE_WAITING_RETRY"
    since = datetime.fromtimestamp(float(state["first_bad_at"]), UTC).strftime(
        "%Y-%m-%d %H:%M UTC"
    )
    if phase == "bad_unacked":
        message = (
            "⚠️ QTR Watchdog: рыночное наблюдение нарушено\n"
            f"Состояние: {result.status}\nПричина: {result.reason}\nС: {since}"
        )
    else:
        message = (
            "✅ QTR Watchdog: рыночное наблюдение восстановлено\n"
            f"Предыдущий сбой с: {since}\n"
            f"Состояние: {result.status}"
        )
    try:
        send(message)
    except Exception:  # noqa: BLE001 - token, URL and response never enter logs
        state["next_attempt_at"] = now + RETRY_SECONDS
        _write_state(state_path, state)
        return "OPERATOR_NOTICE_PENDING"
    state["last_api_acked_at"] = now
    state["next_attempt_at"] = 0.0
    if phase == "bad_unacked":
        state["phase"] = "bad_acked"
    else:
        state.update(phase="healthy", first_bad_at=None, last_bad_status=None)
    _write_state(state_path, state)
    return "OPERATOR_NOTICE_API_ACKED"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--observer-unit", required=True)
    parser.add_argument("--state-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    token = os.environ.get("QTR_WATCHDOG_TELEGRAM_BOT_TOKEN", "")
    chat_id = os.environ.get("QTR_WATCHDOG_TELEGRAM_CHAT_ID", "")
    if not token or not chat_id:
        print("operator monitor configuration missing")
        return 78
    args.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        with SingleInstanceLock(args.state_dir / "monitor.lock"):
            result = probe(args.data_root, args.observer_unit, datetime.now(UTC))
            outcome = tick(
                result, args.state_dir / "state.json", now=time.time(),
                send=lambda message: send_operator_message(token, chat_id, message),
            )
    except (OSError, ValueError, TypeError) as error:
        print(json.dumps({"status": "MONITOR_FAILED", "reason": type(error).__name__}))
        return 78
    print(json.dumps({"status": result.status, "reason": result.reason,
                      "notification": outcome}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
