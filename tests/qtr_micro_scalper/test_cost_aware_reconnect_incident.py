from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest
from test_cost_aware_execution import T, book, closed, entered, plan, records
from test_pipeline import pipeline

from market_signal_assistant.qtr_micro_scalper.cost_aware_execution import (
    CostAwareExecutionShadowRuntime,
)
from market_signal_assistant.qtr_micro_scalper.service import (
    ShadowService,
    ShadowServiceConfig,
)
from market_signal_assistant.qtr_micro_scalper.shadow_journal import ShadowTradeJournal
from market_signal_assistant.settings import QtrScalperV2LiveSettings


@pytest.mark.asyncio
@pytest.mark.parametrize("open_before_gap", [False, True])
async def test_cost_aware_accepts_terminal_after_pipeline_reconnect(
    tmp_path: Path, open_before_gap: bool
) -> None:
    """No collector/network: reproduce the service's stop/start retry sequence."""
    p = pipeline(tmp_path)
    observer = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)
    p._cost_aware_execution = observer
    original = plan()
    try:
        await p.start()
        observer.sync_trade(original, observed_at=T)
        if open_before_gap:
            observer.observe_lifecycle(
                entered(original), observed_at=T + timedelta(seconds=1)
            )
        observer.flush()
        assert observer.metrics().active_trades == 1
        old_worker = observer._worker
        await p.stop()
        assert not old_worker.is_alive()
        await p.start()
        assert observer._worker is not old_worker
        observer.observe_lifecycle(
            closed(entered(original)), observed_at=T + timedelta(seconds=2)
        )
        observer.flush()
        row = records(tmp_path / "cost.jsonl")[0]
        assert row["pricing_status"] == "DATA_INCOMPLETE"
        assert row["net_r_taker_taker"] is None
        assert row["maker_feasibility"] == "DATA_INCOMPLETE"
        # Repeated reconnects retain durable at-most-once and emit no gap rows.
        await p.stop()
        before = (tmp_path / "cost.jsonl").read_bytes()
        observer._recent.clear()  # Exercise SQLite dedup, not the memory cache.
        await p.start()
        observer.flush()
        assert (tmp_path / "cost.jsonl").read_bytes() == before
        observer.observe_lifecycle(
            closed(entered(original)), observed_at=T + timedelta(seconds=3)
        )
        observer.flush()
        assert (tmp_path / "cost.jsonl").read_bytes() == before
        fresh = replace(
            plan(identity="fresh-after-gap"), planned_at=T + timedelta(seconds=4)
        )
        observer.sync_trade(fresh, observed_at=T + timedelta(seconds=4))
        book(observer, 5, 100, 101)
        observer.observe_lifecycle(
            entered(fresh, 5), observed_at=T + timedelta(seconds=5)
        )
        book(observer, 6, 103, 104)
        observer.observe_lifecycle(
            closed(entered(fresh, 5), 6), observed_at=T + timedelta(seconds=6)
        )
        observer.flush()
        rows = records(tmp_path / "cost.jsonl")
        assert len(rows) == 2
        assert rows[1]["pricing_status"] == "PRICED"
        assert observer.metrics().active_trades == 0
        assert observer.metrics().errors == 0
    finally:
        await p.stop()
        observer.close()
    assert not observer._worker.is_alive()


@pytest.mark.asyncio
async def test_real_supervisor_retry_resumes_telemetry(tmp_path: Path) -> None:
    p = pipeline(tmp_path)
    observer = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)
    p._cost_aware_execution = observer
    service = ShadowService(
        p,
        ShadowTradeJournal(tmp_path / "service.jsonl"),
        QtrScalperV2LiveSettings(enabled=True, shadow_mode=True),
        config=ShadowServiceConfig(
            reconnect_delay_seconds=0.001, health_check_seconds=0.001
        ),
    )
    try:
        await service.start()
        observer.sync_trade(plan(), observed_at=T)
        observer.flush()
        old_worker = observer._worker
        p._background_error = "Injected collector failure"
        for _ in range(500):
            if service.metrics_snapshot().reconnect_attempts and service.health().ready:
                break
            await asyncio.sleep(0.002)
        assert service.health().ready
        assert service.metrics_snapshot().reconnect_attempts == 1
        assert not old_worker.is_alive()
        observer.observe_lifecycle(
            closed(entered(plan())), observed_at=T + timedelta(seconds=2)
        )
        observer.flush()
        assert len(records(tmp_path / "cost.jsonl")) == 1
        assert service.metrics_snapshot().pipeline.cost_aware_errors == 0
    finally:
        await service.stop()
        observer.close()
    assert not observer._worker.is_alive()


def test_resume_refuses_a_second_writer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    observer = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)
    observer.flush()
    observer.close()
    monkeypatch.setattr(observer._worker, "is_alive", lambda: True)
    with pytest.raises(RuntimeError, match="previous worker still running"):
        observer.start()


def test_resume_does_not_revive_failed_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(self: CostAwareExecutionShadowRuntime) -> None:
        raise KeyError("Injected worker fault")

    monkeypatch.setattr(CostAwareExecutionShadowRuntime, "_run_worker", fail)
    observer = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)
    observer._worker.join(5)
    observer.close()
    with pytest.raises(RuntimeError, match="explicit recovery"):
        observer.start()
    assert not (tmp_path / "cost.jsonl").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("error_type", [OSError, RuntimeError, ValueError])
async def test_resume_failure_is_isolated_from_champion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error_type: type[Exception]
) -> None:
    p = pipeline(tmp_path)
    observer = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)
    p._cost_aware_execution = observer

    def fail() -> None:
        raise error_type("Injected resume failure")

    monkeypatch.setattr(observer, "start", fail)
    try:
        await p.start()
        assert p._worker is not None and not p._worker.done()
        assert p.background_error() is None
        assert p.metrics().cost_aware_errors == 1
        assert "Injected resume failure" in (p.metrics().cost_aware_warning or "")
    finally:
        await p.stop()
        observer.close()
