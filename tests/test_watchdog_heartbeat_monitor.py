"""Offline operator-monitor tests; no Telegram API or market services are used."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from market_signal_assistant.watchdog.runtime.heartbeat_monitor import tick
from market_signal_assistant.watchdog.runtime.heartbeat_probe import ProbeResult


def _state(path: Path) -> dict[str, object]:
    return json.loads(path.read_text())


def test_one_outage_alert_and_one_recovery_with_api_ack(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    sent: list[str] = []
    send = sent.append
    good = ProbeResult("OBSERVING", "market data and heartbeat are fresh")
    bad = ProbeResult("NO_OBSERVATION", "market progress is overdue")
    assert tick(good, state, now=1000, send=send) == "HEALTHY"
    assert tick(bad, state, now=1010, send=send) == "OPERATOR_NOTICE_API_ACKED"
    assert tick(bad, state, now=1070, send=send) == "OUTAGE_ALREADY_REPORTED"
    assert len(sent) == 1 and "нарушено" in sent[0]
    assert _state(state)["last_api_acked_at"] == 1010
    assert tick(good, state, now=1100, send=send) == "OPERATOR_NOTICE_API_ACKED"
    assert len(sent) == 2 and "восстановлено" in sent[1]
    assert _state(state)["phase"] == "healthy"


def test_api_failure_retries_without_losing_outage(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    sent: list[str] = []

    def unavailable(_message: str) -> None:
        raise TimeoutError("secret-url")

    bad = ProbeResult("OFFLINE", "observer unit is not running")
    good = ProbeResult("OBSERVING", "market data and heartbeat are fresh")
    assert tick(bad, state, now=1000, send=unavailable) == "OPERATOR_NOTICE_PENDING"
    assert tick(bad, state, now=1030, send=sent.append) == (
        "OPERATOR_NOTICE_WAITING_RETRY"
    )
    assert tick(bad, state, now=1060, send=sent.append) == (
        "OPERATOR_NOTICE_API_ACKED"
    )
    assert len(sent) == 1
    assert tick(good, state, now=1070, send=sent.append) == (
        "OPERATOR_NOTICE_API_ACKED"
    )
    assert len(sent) == 2


def test_recovery_after_api_outage_reports_historical_gap(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    sent: list[str] = []
    bad = ProbeResult("OFFLINE", "observer unit is not running")
    good = ProbeResult("OBSERVING", "market data and heartbeat are fresh")
    tick(bad, state, now=1000, send=lambda _message: (_ for _ in ()).throw(
        TimeoutError()
    ))
    assert tick(good, state, now=1020, send=sent.append) == (
        "OPERATOR_NOTICE_API_ACKED"
    )
    assert len(sent) == 1 and "восстановлено" in sent[0]
    assert "1970-01-01 00:16 UTC" in sent[0]


def test_corrupt_state_fails_closed_without_sending(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    state.write_text('{"version":1,"phase":"bad_unacked"}')
    sent: list[str] = []
    with pytest.raises(ValueError, match="incomplete"):
        tick(ProbeResult("OFFLINE", "down"), state, now=1000, send=sent.append)
    assert not sent


def test_offline_transition_does_not_read_event_counts(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    sent: list[str] = []
    assert tick(
        ProbeResult("WARM_UP", "market observation not initialized"),
        state, now=1000, send=sent.append,
    ) == "WARM_UP"
    assert not sent


def test_reboot_warmup_does_not_claim_market_recovery(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    sent: list[str] = []
    tick(ProbeResult("OFFLINE", "unit stopped"), state, now=1000,
         send=sent.append)
    assert tick(
        ProbeResult("WARM_UP", "market observation not initialized"),
        state, now=1060, send=sent.append,
    ) == "RECOVERY_UNCONFIRMED"
    assert len(sent) == 1
    assert tick(
        ProbeResult("OBSERVING", "market data and heartbeat are fresh"),
        state, now=1120, send=sent.append,
    ) == "OPERATOR_NOTICE_API_ACKED"
    assert len(sent) == 2
