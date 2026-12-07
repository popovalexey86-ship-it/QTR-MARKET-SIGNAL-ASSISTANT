"""External Observer heartbeat checks never treat no anomalies as no data."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from market_signal_assistant.watchdog.runtime.heartbeat_probe import evaluate

NOW = datetime(2026, 12, 7, 4, tzinfo=UTC)


def _snapshots() -> tuple[dict[str, str], dict[str, object], dict[str, object]]:
    unit = {
        "ActiveState": "active",
        "SubState": "running",
        "MainPID": "123",
        "ActiveEnterTimestamp": "Mon 2026-12-07 03:00:00 UTC",
    }
    checkpoint: dict[str, object] = {
        "status": "running",
        "checkpointed_at": (NOW - timedelta(seconds=20)).isoformat(),
    }
    health: dict[str, object] = {
        "started_at": "2026-12-07T03:00:01+00:00",
        "last_loop_at": (NOW - timedelta(seconds=10)).isoformat(),
        "last_successful_market_update": (NOW - timedelta(seconds=40)).isoformat(),
        "next_market_update_due_at": (NOW + timedelta(minutes=10)).isoformat(),
        "degraded": False,
        "acceptance_blocked": False,
        "events_today": 0,
    }
    return unit, checkpoint, health


def test_observation_is_healthy_even_with_zero_anomalies() -> None:
    unit, checkpoint, health = _snapshots()
    result = evaluate(unit, checkpoint, health, now=NOW)
    assert (result.status, result.exit_code) == ("OBSERVING", 0)


def test_offline_and_stale_heartbeat_are_detected() -> None:
    unit, checkpoint, health = _snapshots()
    unit["ActiveState"] = "inactive"
    assert evaluate(unit, checkpoint, health, now=NOW).status == "OFFLINE"
    unit["ActiveState"] = "active"
    checkpoint["checkpointed_at"] = (NOW - timedelta(minutes=6)).isoformat()
    assert evaluate(unit, checkpoint, health, now=NOW).status == "NO_OBSERVATION"


def test_market_due_time_distinguishes_cadence_from_stall() -> None:
    unit, checkpoint, health = _snapshots()
    health["last_successful_market_update"] = (
        NOW - timedelta(minutes=13)
    ).isoformat()
    assert evaluate(unit, checkpoint, health, now=NOW).status == "OBSERVING"
    health["next_market_update_due_at"] = (
        NOW - timedelta(minutes=6)
    ).isoformat()
    assert evaluate(unit, checkpoint, health, now=NOW).status == "NO_OBSERVATION"


def test_warmup_and_missing_market_observation() -> None:
    unit, checkpoint, health = _snapshots()
    unit["ActiveEnterTimestamp"] = "Mon 2026-12-07 03:55:00 UTC"
    health["started_at"] = "2026-12-07T03:55:01+00:00"
    health["last_successful_market_update"] = None
    assert evaluate(unit, checkpoint, health, now=NOW).status == "WARM_UP"
    unit["ActiveEnterTimestamp"] = "Mon 2026-12-07 03:00:00 UTC"
    health["started_at"] = "2026-12-07T03:00:01+00:00"
    assert evaluate(unit, checkpoint, health, now=NOW).status == "NO_OBSERVATION"


def test_old_health_and_corrupt_timestamp_fail_closed() -> None:
    unit, checkpoint, health = _snapshots()
    health["started_at"] = "2026-12-06T03:00:01+00:00"
    assert evaluate(unit, checkpoint, health, now=NOW).status == "INVALID_EVIDENCE"
    health["started_at"] = "2026-12-07T03:00:01+00:00"
    health["last_loop_at"] = "not-a-date"
    assert evaluate(unit, checkpoint, health, now=NOW).status == "INVALID_EVIDENCE"
