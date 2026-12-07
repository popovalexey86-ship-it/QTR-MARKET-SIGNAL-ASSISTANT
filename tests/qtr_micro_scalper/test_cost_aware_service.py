from __future__ import annotations

from pathlib import Path

import pytest

from market_signal_assistant.qtr_micro_scalper.service import (
    build_shadow_service_from_environment,
)


@pytest.fixture
def environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    for key, value in {
        "ENABLED": "true",
        "SHADOW_MODE": "true",
        "LIVE_ENABLED": "false",
        "DYNAMIC_TARGETS_ENABLED": "false",
        "JOURNAL_PATH": str(tmp_path / "champion.jsonl"),
        "DECISION_JOURNAL_PATH": str(tmp_path / "decisions.jsonl"),
        "COST_AWARE_JOURNAL_PATH": str(tmp_path / "cost.jsonl"),
    }.items():
        monkeypatch.setenv("QTR_SCALPER_V2_" + key, value)
    monkeypatch.delenv("QTR_SCALPER_V2_COST_AWARE_ENABLED", raising=False)
    return tmp_path


def test_default_off_creates_no_cost_journal(environment: Path) -> None:
    service = build_shadow_service_from_environment()
    assert not service.metrics_snapshot().pipeline.cost_aware_enabled
    assert not (environment / "cost.jsonl.lock").exists()


def test_enabled_offline_construction_and_shutdown(
    environment: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("QTR_SCALPER_V2_COST_AWARE_ENABLED", "true")
    service = build_shadow_service_from_environment()
    observer = service._pipeline._cost_aware_execution
    assert observer is not None
    try:
        observer.flush()
        metrics = service.metrics_snapshot().pipeline
        assert metrics.cost_aware_enabled
        assert metrics.cost_aware_errors == 0
        assert metrics.cost_aware_active_trades == 0
        assert (environment / "cost.jsonl.sqlite3").exists()
        assert not (environment / "champion.jsonl").exists()
        assert not (environment / "decisions.jsonl").exists()
    finally:
        observer.close()
    assert not observer._worker.is_alive()


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("ENABLED", "false"),
        ("SHADOW_MODE", "false"),
        ("LIVE_ENABLED", "true"),
        ("LIVE_ENABLED", "invalid"),
        ("COST_AWARE_ENABLED", "invalid"),
    ],
)
def test_unsafe_configuration_rejected_before_io(
    environment: Path, monkeypatch: pytest.MonkeyPatch, key: str, value: str
) -> None:
    monkeypatch.setenv("QTR_SCALPER_V2_COST_AWARE_ENABLED", "true")
    monkeypatch.setenv("QTR_SCALPER_V2_" + key, value)
    with pytest.raises(ValueError):
        build_shadow_service_from_environment()
    assert list(environment.iterdir()) == []


def test_journal_failure_isolated_and_visible(
    environment: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cost = environment / "cost.jsonl"
    cost.write_text("[]\n")
    monkeypatch.setenv("QTR_SCALPER_V2_COST_AWARE_ENABLED", "true")
    service = build_shadow_service_from_environment()
    observer = service._pipeline._cost_aware_execution
    assert observer is not None
    observer._worker.join(5)
    try:
        metrics = service.metrics_snapshot().pipeline
        assert metrics.cost_aware_enabled
        assert metrics.cost_aware_errors > 0
        assert metrics.cost_aware_warning
        assert cost.read_text() == "[]\n"
    finally:
        observer.close()
