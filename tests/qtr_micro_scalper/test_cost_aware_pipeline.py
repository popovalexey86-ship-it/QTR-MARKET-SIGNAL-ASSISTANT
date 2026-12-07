from __future__ import annotations

import asyncio
import threading
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from test_cost_aware_execution import T, book, closed, entered, plan, records
from test_pipeline import (
    NOW,
    price_context,
    ready_result,
    target,
    trade,
)
from test_pipeline import (
    book as pipeline_book,
)

from market_signal_assistant.qtr_micro_scalper.cost_aware_execution import (
    CostAwareExecutionConfig,
    CostAwareExecutionShadowRuntime,
)
from market_signal_assistant.qtr_micro_scalper.cost_aware_journal import (
    CostAwareJournal,
)
from market_signal_assistant.qtr_micro_scalper.data.models import OrderBookEventType
from market_signal_assistant.qtr_micro_scalper.orchestrator import ShadowOrchestrator
from market_signal_assistant.qtr_micro_scalper.pipeline import LiveShadowPipeline
from market_signal_assistant.qtr_micro_scalper.shadow_journal import ShadowTradeJournal


def pipeline(
    root: Path, cost: CostAwareExecutionShadowRuntime | None = None
) -> tuple[LiveShadowPipeline, Path]:
    root.mkdir()
    path = root / "champion.jsonl"
    p = LiveShadowPipeline(
        symbols=("BTCUSDT",),
        price_context_provider=price_context,
        orchestrator=ShadowOrchestrator(journal=ShadowTradeJournal(path)),
        cost_aware_execution=cost,
        clock=lambda: NOW + timedelta(seconds=5),
    )
    assert p.register_target(target(), observed_at=NOW)
    return p, path


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["none", "hooks", "worker"])
async def test_pipeline_champion_equivalence_enabled_disabled_and_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    cost = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=NOW)
    try:
        if failure == "hooks":

            def failed(*args: Any, **kwargs: Any) -> None:
                raise OSError("forced shadow-only failure")

            for method in [
                "observe_book",
                "observe_public_trade",
                "observe_lifecycle",
                "sync_trade",
            ]:
                monkeypatch.setattr(cost, method, failed)
        if failure == "worker":

            def failed_task(*args: Any, **kwargs: Any) -> None:
                raise AttributeError("injected worker task failure")

            monkeypatch.setattr(cost, "_trade", failed_task)
            cost.sync_trade(plan(), observed_at=NOW)
            cost._worker.join(5)
            assert not cost._worker.is_alive() and cost.metrics().errors == 1
        off, off_path = pipeline(tmp_path / "off")
        on, on_path = pipeline(tmp_path / "on", cost)
        left = await ready_result(off)
        right = await ready_result(on)
        assert left == right and left.trade is not None
        assert off_path.read_bytes() == on_path.read_bytes()
        for i in range(1, 36):
            e = trade(
                trade_id=f"life-{i}", at=NOW + timedelta(seconds=i + 0.3), price=100.0
            )
            assert await off.process_event(e) == await on.process_event(e)
        assert off_path.read_bytes() == on_path.read_bytes()
        a, b = off.metrics(), on.metrics()
        assert (
            a.shadow_decisions == b.shadow_decisions
            and a.journal_updates == b.journal_updates
        )
        assert a.errors == b.errors
        if failure != "none":
            assert b.cost_aware_errors > 0 and b.cost_aware_warning
    finally:
        cost.close()


@pytest.mark.asyncio
async def test_live_sink_captures_identity_before_mutable_book_advances(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [T]
    r = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)

    def no_socket(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("No network")

    p = LiveShadowPipeline.with_live_collectors(
        symbols=("BTCUSDT",),
        price_context_provider=price_context,
        websocket_factory=no_socket,
        cost_aware_execution=r,
        clock=lambda: clock[0],
    )
    try:
        r.sync_trade(plan(), observed_at=T)
        # Simulate the existing collector: apply, enqueue; do not run the pipeline
        # consumer until both accepted book states have advanced.
        p._queue = asyncio.Queue()
        first = pipeline_book(
            OrderBookEventType.SNAPSHOT, 1, at=T + timedelta(seconds=0.9)
        )
        second = replace(
            first,
            update_id=2,
            cross_sequence=2,
            exchange_at=T + timedelta(seconds=1.1),
            received_at=T + timedelta(seconds=1.1),
        )
        state = p._book_provider(first.symbol)
        from market_signal_assistant.qtr_micro_scalper.live.orderbook_ws import (
            OrderBookCollector,
        )

        collector = next(
            item
            for item in p._market_collector._streams
            if isinstance(item, OrderBookCollector)
        )
        import market_signal_assistant.qtr_micro_scalper.live.orderbook_ws as wire

        clock[0] = first.received_at
        monkeypatch.setattr(wire, "parse_orderbook_message", lambda _: first)
        collector.handle_payload({})
        clock[0] = second.received_at
        monkeypatch.setattr(wire, "parse_orderbook_message", lambda _: second)
        collector.handle_payload({})
        assert state.top_of_book().exchange_at == second.exchange_at
        r.observe_lifecycle(entered(plan()), observed_at=T + timedelta(seconds=1.2))
        book(r, 1.9)
        r.observe_lifecycle(
            closed(entered(plan())), observed_at=T + timedelta(seconds=2.1)
        )
        r.flush()
        row = records(tmp_path / "cost.jsonl")[0]
        assert row["entry_quote"]["update_id"] == 1
        assert row["entry_quote"]["exchange_at"] == first.exchange_at.isoformat()
    finally:
        r.close()


def test_worker_io_stall_never_blocks_offers_overflow_is_visible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered_io = threading.Event()
    release = threading.Event()
    original = CostAwareJournal.append

    def stalled(self: CostAwareJournal, value: dict[str, Any]) -> bool:
        entered_io.set()
        assert release.wait(5)
        return original(self, value)

    monkeypatch.setattr(CostAwareJournal, "append", stalled)
    r = CostAwareExecutionShadowRuntime(
        tmp_path / "cost.jsonl",
        CostAwareExecutionConfig(queue_capacity=4),
        started_at=T,
    )
    try:
        r.sync_trade(plan(), observed_at=T)
        r.flush()
        r.observe_lifecycle(
            closed(entered(plan())), observed_at=T + timedelta(seconds=3)
        )
        assert entered_io.wait(2)
        # This runs while the worker is blocked in disk I/O. All offers finish;
        # an accidental synchronous disk dependency would deadlock this test.
        for i in range(100):
            r.sync_trade(plan(identity=f"new-{i}"), observed_at=T)
        assert r.metrics().dropped_commands > 0 and r.metrics().errors > 0
        assert r.metrics().last_warning and r.metrics().queue_depth <= 4
    finally:
        release.set()
        r.close()


@pytest.mark.asyncio
async def test_cost_symbols_protect_telemetry_only_and_protection_failure_isolated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    r = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)

    class Manager:
        protected: set[str] = set()

        def refresh(self, *, at: Any, protected_symbols: set[str]) -> Any:
            self.protected = protected_symbols

            class Snapshot:
                active_symbols = ("BTCUSDT",)

            return Snapshot()

    manager = Manager()
    p, _ = pipeline(tmp_path / "pipeline", r)
    p._dynamic_targets = manager  # type: ignore[assignment]
    try:
        p._lifecycle.activate(plan())
        r.sync_trade(plan(), observed_at=T)
        r.flush()
        await p.refresh_targets()
        assert manager.protected == {"BTCUSDT"}
        p._lifecycle.stop()
        await p.refresh_targets()
        assert manager.protected == set()  # No observer-only expansion of universe.

        def failed() -> tuple[str, ...]:
            raise ValueError("protection unavailable")

        monkeypatch.setattr(r, "protected_symbols", failed)
        await p.refresh_targets()
        assert p._cost_aware_errors == 1
    finally:
        r.close()


@pytest.mark.asyncio
async def test_live_stale_rejected_update_cannot_supply_forward_quote(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import market_signal_assistant.qtr_micro_scalper.live.orderbook_ws as wire
    from market_signal_assistant.qtr_micro_scalper.live.orderbook_ws import (
        OrderBookCollector,
    )

    clock = [T + timedelta(seconds=0.4)]
    r = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)

    def no_socket(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("No network")

    p = LiveShadowPipeline.with_live_collectors(
        symbols=("BTCUSDT",),
        price_context_provider=price_context,
        websocket_factory=no_socket,
        cost_aware_execution=r,
        clock=lambda: clock[0],
    )
    try:
        p._queue = asyncio.Queue()
        collector = next(
            item
            for item in p._market_collector._streams
            if isinstance(item, OrderBookCollector)
        )
        original = pipeline_book(OrderBookEventType.SNAPSHOT, 1, at=clock[0])
        monkeypatch.setattr(wire, "parse_orderbook_message", lambda _: original)
        collector.handle_payload({})
        r.sync_trade(plan(), observed_at=T + timedelta(seconds=0.5))
        stale = replace(
            original,
            event_type=OrderBookEventType.DELTA,
            received_at=T + timedelta(seconds=0.9),
        )
        clock[0] = stale.received_at
        monkeypatch.setattr(wire, "parse_orderbook_message", lambda _: stale)
        collector.handle_payload({})
        r.observe_lifecycle(entered(plan()), observed_at=T + timedelta(seconds=1.1))
        r.observe_lifecycle(
            closed(entered(plan())), observed_at=T + timedelta(seconds=2.1)
        )
        r.flush()
        assert records(tmp_path / "cost.jsonl")[0]["entry_quote"] is None
    finally:
        r.close()
