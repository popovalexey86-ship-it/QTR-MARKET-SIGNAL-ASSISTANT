from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from test_pipeline import NOW, price_context, ready_result, target, trade

from market_signal_assistant.qtr_micro_scalper.cli import (
    build_cli_runner_from_environment,
    format_cli_report,
)
from market_signal_assistant.qtr_micro_scalper.service import (
    build_shadow_service_from_environment,
)
from market_signal_assistant.qtr_micro_scalper.shadow_decision import (
    ShadowTradeStage,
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


@pytest.mark.asyncio
@pytest.mark.parametrize("expires", [False, True])
async def test_cli_factory_lifecycle_records_and_champion_equivalence(
    environment: Path, monkeypatch: pytest.MonkeyPatch, expires: bool
) -> None:
    """Use the production CLI/service composition; no direct observer offers."""
    import json
    import socket

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("Network forbidden")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    outputs = []
    for mode in ("disabled", "enabled", "faulted"):
        root = environment / mode
        root.mkdir()
        for key, name in (
            ("JOURNAL_PATH", "champion.jsonl"),
            ("DECISION_JOURNAL_PATH", "decisions.jsonl"),
            ("COST_AWARE_JOURNAL_PATH", "cost.jsonl"),
        ):
            monkeypatch.setenv("QTR_SCALPER_V2_" + key, str(root / name))
        monkeypatch.setenv(
            "QTR_SCALPER_V2_COST_AWARE_ENABLED",
            "false" if mode == "disabled" else "true",
        )
        runner = build_cli_runner_from_environment(refresh_seconds=30)
        service = runner._service
        p = service._pipeline
        observer = p._cost_aware_execution
        # Supply deterministic market context in place of scanner-file input.
        p._price_context = price_context
        p._target_provider = None
        clock = [NOW + timedelta(seconds=0.2)]
        p._clock = lambda clock=clock: clock[0]
        p._trade_flow._clock = lambda clock=clock: clock[0]
        if observer is not None:
            observer.started_at = NOW
        if mode == "faulted":
            assert observer is not None
            observer.close()
        try:
            assert p.register_target(target(), observed_at=NOW)
            created = await ready_result(p)
            assert created.trade is not None
            identity = created.trade.trade_id
            if mode == "enabled":
                observer.flush()
                assert service.metrics_snapshot().pipeline.cost_aware_active_trades == 1
                assert (
                    service.metrics_snapshot().pipeline.cost_aware_records_written == 0
                )
            results = [created]
            stages = []
            for i in range(1, 66):
                clock[0] = NOW + timedelta(seconds=i + 0.3)
                result = await p.process_event(
                    trade(
                        trade_id=f"life-{i}",
                        at=clock[0],
                        price=90.0 if expires else created.trade.entry_price,
                    )
                )
                results.append(result)
                if result.trade is not None and result.trade.trade_id == identity:
                    stages.append(result.trade.stage)
                    if result.trade.terminal:
                        break
            assert stages[-1] is (
                ShadowTradeStage.EXPIRED if expires else ShadowTradeStage.CLOSED
            )
            if not expires:
                assert ShadowTradeStage.OPEN in stages
            if mode == "enabled":
                observer.flush()
                metrics = service.metrics_snapshot().pipeline
                assert metrics.cost_aware_records_written == 1
                assert metrics.cost_aware_active_trades == 0
                assert metrics.cost_aware_errors == 0
                rendered = format_cli_report(
                    service.health(),
                    service.metrics_snapshot(),
                    runner._observations.observe(generated_at=clock[0]),
                )
                assert "records=1" in rendered
                rows = [
                    json.loads(line)
                    for line in (root / "cost.jsonl").read_text().splitlines()
                ]
                assert len(rows) == 1 and rows[0]["trade_id"] == identity
                assert rows[0]["attribution_mode"] == "FORWARD"
                assert rows[0]["terminal_event_type"] == (
                    "EXPIRED" if expires else "TIME_EXIT"
                )
                assert (rows[0]["entry_event_at"] is None) is expires
            if mode == "faulted":
                assert service.metrics_snapshot().pipeline.cost_aware_errors > 0
            outputs.append(
                (
                    results,
                    (root / "champion.jsonl").read_bytes(),
                    (root / "decisions.jsonl").read_bytes(),
                )
            )
        finally:
            if observer is not None:
                observer.close()
    assert outputs[0] == outputs[1] == outputs[2]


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
