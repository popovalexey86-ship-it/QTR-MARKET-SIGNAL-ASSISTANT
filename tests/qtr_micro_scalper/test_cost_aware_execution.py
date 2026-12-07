from __future__ import annotations

import json
import socket
import threading
import time
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from market_signal_assistant.qtr_micro_scalper.cost_aware_execution import (
    CostAwareExecutionConfig,
    CostAwareExecutionShadowRuntime,
)
from market_signal_assistant.qtr_micro_scalper.cost_aware_journal import (
    CostAwareJournal,
)
from market_signal_assistant.qtr_micro_scalper.data.models import (
    OrderBookEvent,
    OrderBookEventType,
    OrderBookLevel,
    PublicTradeEvent,
    TradeSide,
)
from market_signal_assistant.qtr_micro_scalper.data.orderbook import OrderBookState
from market_signal_assistant.qtr_micro_scalper.setup_context import ShadowDirection
from market_signal_assistant.qtr_micro_scalper.shadow_decision import (
    ShadowTrade,
    ShadowTradeEvent,
    ShadowTradeEventType,
    ShadowTradeStage,
)

T = datetime(2026, 12, 6, tzinfo=UTC)


@pytest.fixture(autouse=True)
def no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("Network forbidden in cost-aware tests")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)


def plan(
    direction: ShadowDirection = ShadowDirection.LONG,
    identity: str = "cost-1",
    *,
    symbol: str = "BTCUSDT",
) -> ShadowTrade:
    return ShadowTrade(
        identity,
        symbol,
        direction,
        T,
        T + timedelta(seconds=60),
        80.0,
        80.0,
        ShadowTradeStage.WAITING_ENTRY,
        100.0,
        98.0,
        98.0,
        102.0,
        104.0,
        2.0,
    )


def entered(trade: ShadowTrade, seconds: float = 1) -> ShadowTrade:
    at = T + timedelta(seconds=seconds)
    e = ShadowTradeEvent(
        ShadowTradeEventType.ENTRY, at, trade.entry_price, 1.0, 0.0, "entry"
    )
    return replace(trade, stage=ShadowTradeStage.OPEN, entry_at=at, events=(e,))


def closed(
    trade: ShadowTrade,
    seconds: float = 2,
    terminal: ShadowTradeEventType = ShadowTradeEventType.TIME_EXIT,
) -> ShadowTrade:
    at = T + timedelta(seconds=seconds)
    e = ShadowTradeEvent(
        terminal, at, 500.0, 1.0, 0.5, "terminal model price deliberately unlike book"
    )
    return replace(
        trade,
        stage=ShadowTradeStage.CLOSED,
        closed_at=at,
        remaining_fraction=0.0,
        events=trade.events + (e,),
    )


def book(
    runtime: CostAwareExecutionShadowRuntime,
    seconds: float,
    bid: float = 100.0,
    ask: float = 101.0,
    *,
    observed: float | None = None,
    qty: float = 10.0,
    symbol: str = "BTCUSDT",
    identity: int | None = None,
) -> OrderBookEvent:
    event = OrderBookEvent(
        symbol,
        OrderBookEventType.SNAPSHOT,
        T + timedelta(seconds=seconds),
        T + timedelta(seconds=observed if observed is not None else seconds),
        identity if identity is not None else int((seconds + 100) * 1000000),
        (OrderBookLevel(bid, qty),),
        (OrderBookLevel(ask, qty),),
        cross_sequence=identity,
    )
    state = OrderBookState(symbol)
    state.process(event)
    runtime.observe_book(event, state, observed_at=event.received_at)
    return event


def records(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text().splitlines()]


@pytest.fixture
def runtime(tmp_path: Path) -> Any:
    r = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)
    yield r
    r.close()


@pytest.mark.parametrize(
    "direction,entry_bid,entry_ask,exit_bid,exit_ask,entry_price,exit_price",
    [
        (ShadowDirection.LONG, 100.0, 101.0, 103.0, 104.0, 101.0, 103.0),
        (ShadowDirection.SHORT, 100.0, 101.0, 97.0, 98.0, 100.0, 98.0),
    ],
)
def test_taker_prices_fees_original_risk_and_sign(
    runtime: CostAwareExecutionShadowRuntime,
    tmp_path: Path,
    direction: ShadowDirection,
    entry_bid: float,
    entry_ask: float,
    exit_bid: float,
    exit_ask: float,
    entry_price: float,
    exit_price: float,
) -> None:
    p = plan(direction)
    runtime.sync_trade(p, observed_at=T)
    book(runtime, 0.9, entry_bid, entry_ask)
    opened = entered(p)
    runtime.observe_lifecycle(opened, observed_at=T + timedelta(seconds=1.1))
    book(runtime, 1.9, exit_bid, exit_ask)
    runtime.observe_lifecycle(closed(opened), observed_at=T + timedelta(seconds=2.1))
    runtime.flush()
    r = records(tmp_path / "cost.jsonl")[0]
    assert r["pricing_status"] == "PRICED"
    assert r["taker_entry_price"] == entry_price and r["taker_exit_price"] == exit_price
    assert r["gross_executable_r"] == 1.0
    fees = (entry_price + exit_price) * 0.00055 / 2.0
    assert r["fees_r"] == pytest.approx(fees) and r[
        "net_r_taker_taker"
    ] == pytest.approx(1 - fees)
    assert r["champion_model_exit_price"] == 500.0 and r["risk_per_unit"] == 2.0
    assert (
        r["fee_rate_source"] == "RESEARCH_SCENARIO"
        and r["depth_model"] == "TOP_OF_BOOK_ONLY"
    )
    assert (
        r["entry_quote"]["ask_qty"] == 10.0
        and r["entry_quote"]["quote_age_ms"] == 100.0
    )
    assert not r["actual_position_size_known"] and r["maker_net_r"] is None


@pytest.mark.parametrize(
    "seconds,status",
    [
        (1.0, "PRICED"),
        (0.999, "PRICED"),
        (1.001, "UNPRICED_NO_PRIOR_QUOTE"),
        (0.0, "PRICED"),
        (-0.000001, "UNPRICED_STALE_QUOTE"),
    ],
)
def test_quote_exact_before_future_and_stale(
    runtime: CostAwareExecutionShadowRuntime,
    tmp_path: Path,
    seconds: float,
    status: str,
) -> None:
    p = plan()
    runtime.sync_trade(p, observed_at=T)
    book(runtime, seconds, observed=max(0.0, seconds))
    runtime.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.1))
    book(runtime, 1.9, 103.0, 104.0)
    runtime.observe_lifecycle(
        closed(entered(p)), observed_at=T + timedelta(seconds=2.1)
    )
    runtime.flush()
    r = records(tmp_path / "cost.jsonl")[0]
    assert r["entry_pricing_status"] == status
    if status != "PRICED":
        assert r["net_r_taker_taker"] is None and r["fees_r"] is None
    if r["entry_quote"]:
        assert r["entry_quote"]["quote_age_ms"] >= 0


def test_newest_eligible_out_of_order_never_current_future(
    runtime: CostAwareExecutionShadowRuntime, tmp_path: Path
) -> None:
    p = plan()
    runtime.sync_trade(p, observed_at=T)
    book(runtime, 0.5, 100.0, 101.0)
    book(runtime, 0.9, 104.0, 105.0)
    book(runtime, 0.8, 102.0, 103.0, observed=0.95)
    book(runtime, 1.1, 900.0, 901.0)
    runtime.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.2))
    book(runtime, 1.9, 106.0, 107.0)
    runtime.observe_lifecycle(
        closed(entered(p)), observed_at=T + timedelta(seconds=2.1)
    )
    runtime.flush()
    assert records(tmp_path / "cost.jsonl")[0]["taker_entry_price"] == 105.0


def test_missing_and_late_quote_never_backfilled(
    runtime: CostAwareExecutionShadowRuntime, tmp_path: Path
) -> None:
    p = plan()
    runtime.sync_trade(p, observed_at=T)
    runtime.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.1))
    book(runtime, 0.9, observed=1.2)
    book(runtime, 1.9, 103.0, 104.0)
    runtime.observe_lifecycle(
        closed(entered(p)), observed_at=T + timedelta(seconds=2.1)
    )
    runtime.flush()
    r = records(tmp_path / "cost.jsonl")[0]
    assert r["entry_quote"] is None and r["taker_entry_price"] is None
    assert (
        r["pricing_status"] == "UNPRICED_NO_PRIOR_QUOTE"
        and r["net_r_taker_taker"] is None
    )


@pytest.mark.parametrize("bid,ask", [(101.0, 100.0), (100.0, 100.0)])
def test_invalid_crossed_book_does_not_fall_back(
    runtime: CostAwareExecutionShadowRuntime, tmp_path: Path, bid: float, ask: float
) -> None:
    p = plan()
    runtime.sync_trade(p, observed_at=T)
    book(runtime, 0.5)
    book(runtime, 0.9, bid, ask)
    runtime.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.1))
    runtime.observe_lifecycle(
        closed(entered(p)), observed_at=T + timedelta(seconds=2.1)
    )
    runtime.flush()
    r = records(tmp_path / "cost.jsonl")[0]
    assert (
        r["entry_pricing_status"] == "DATA_INCOMPLETE"
        and r["net_r_taker_taker"] is None
    )


@pytest.mark.parametrize(
    "direction,price,status",
    [
        (ShadowDirection.LONG, 100.0, "TOUCHED_QUEUE_UNKNOWN"),
        (ShadowDirection.LONG, 99.0, "TRADED_THROUGH_QUEUE_UNKNOWN"),
        (ShadowDirection.SHORT, 101.0, "TOUCHED_QUEUE_UNKNOWN"),
        (ShadowDirection.SHORT, 102.0, "TRADED_THROUGH_QUEUE_UNKNOWN"),
    ],
)
def test_maker_feasibility_not_fill(
    runtime: CostAwareExecutionShadowRuntime,
    tmp_path: Path,
    direction: ShadowDirection,
    price: float,
    status: str,
) -> None:
    p = plan(direction)
    runtime.sync_trade(p, observed_at=T)
    book(runtime, 0.5)
    side = TradeSide.SELL if direction is ShadowDirection.LONG else TradeSide.BUY
    e = PublicTradeEvent(
        p.symbol,
        "touch",
        T + timedelta(seconds=0.7),
        T + timedelta(seconds=0.7),
        side,
        price,
        10.0,
        price * 10,
    )
    runtime.observe_public_trade(e, observed_at=e.received_at)
    runtime.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.1))
    book(runtime, 1.9)
    runtime.observe_lifecycle(
        closed(entered(p)), observed_at=T + timedelta(seconds=2.1)
    )
    runtime.flush()
    r = records(tmp_path / "cost.jsonl")[0]
    assert (
        r["maker_feasibility"] == status
        and not r["maker_fill_proven"]
        and r["maker_net_r"] is None
    )
    assert "FILLED" not in r["maker_feasibility"]


@pytest.mark.parametrize(
    "terminal",
    [
        ShadowTradeEventType.TIME_EXIT,
        ShadowTradeEventType.STOP,
        ShadowTradeEventType.TP2,
    ],
)
def test_terminal_types_exactly_once_and_restart(
    tmp_path: Path, terminal: ShadowTradeEventType
) -> None:
    path = tmp_path / "cost.jsonl"
    p = plan()
    r = CostAwareExecutionShadowRuntime(path, started_at=T)
    r.sync_trade(p, observed_at=T)
    book(r, 0.9)
    r.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.1))
    book(r, 1.9)
    ended = closed(entered(p), terminal=terminal)
    r.observe_lifecycle(ended, observed_at=T + timedelta(seconds=2.1))
    r.observe_lifecycle(ended, observed_at=T + timedelta(seconds=2.1))
    r.flush()
    r.close()
    original = path.read_bytes()
    r = CostAwareExecutionShadowRuntime(path, started_at=T + timedelta(seconds=3))
    r.observe_lifecycle(ended, observed_at=T + timedelta(seconds=3))
    r.flush()
    r.close()
    assert path.read_bytes() == original and len(records(path)) == 1
    assert records(path)[0]["terminal_event_type"] == terminal.value


def test_restart_does_not_reconstruct_old_entry(tmp_path: Path) -> None:
    r = CostAwareExecutionShadowRuntime(
        tmp_path / "cost.jsonl", started_at=T + timedelta(seconds=1.2)
    )
    p = plan()
    r.sync_trade(entered(p), observed_at=T + timedelta(seconds=1.2))
    book(r, 1.9)
    r.observe_lifecycle(closed(entered(p)), observed_at=T + timedelta(seconds=2.1))
    r.flush()
    r.close()
    result = records(tmp_path / "cost.jsonl")[0]
    assert (
        result["pricing_status"] == "DATA_INCOMPLETE"
        and result["entry_quote"] is None
        and result["net_r_taker_taker"] is None
    )


def test_quotes_before_activation_and_other_symbol_ignored(
    runtime: CostAwareExecutionShadowRuntime, tmp_path: Path
) -> None:
    book(runtime, 0.1)
    runtime.sync_trade(plan(), observed_at=T + timedelta(seconds=0.2))
    book(runtime, 0.9, symbol="ETHUSDT")
    runtime.observe_lifecycle(entered(plan()), observed_at=T + timedelta(seconds=1.1))
    runtime.observe_lifecycle(
        closed(entered(plan())), observed_at=T + timedelta(seconds=2.1)
    )
    runtime.flush()
    assert records(tmp_path / "cost.jsonl")[0]["entry_quote"] is None


def test_insufficient_one_unit_l1_is_unpriced(
    runtime: CostAwareExecutionShadowRuntime, tmp_path: Path
) -> None:
    p = plan()
    runtime.sync_trade(p, observed_at=T)
    book(runtime, 0.9, qty=0.1)
    runtime.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.1))
    book(runtime, 1.9)
    runtime.observe_lifecycle(
        closed(entered(p)), observed_at=T + timedelta(seconds=2.1)
    )
    runtime.flush()
    r = records(tmp_path / "cost.jsonl")[0]
    assert (
        r["pricing_status"] == "UNPRICED_INSUFFICIENT_L1"
        and r["net_r_taker_taker"] is None
    )


def test_bounded_long_stream_and_active_capacity(tmp_path: Path) -> None:
    r = CostAwareExecutionShadowRuntime(
        tmp_path / "cost.jsonl",
        CostAwareExecutionConfig(maximum_quotes_per_symbol=8, maximum_active_trades=1),
        started_at=T,
    )
    r.sync_trade(plan(), observed_at=T)
    r.sync_trade(plan(identity="second", symbol="ETHUSDT"), observed_at=T)
    for batch in range(50):
        for i in range(100):
            book(r, (batch * 100 + i) / 10000)
        r.flush()
        assert r.metrics().retained_quotes <= 8
    assert r.metrics().active_trades == 1 and r.metrics().capacity_rejections == 1
    assert r.protected_symbols() == ("BTCUSDT",)
    r.close()


def test_config_provenance_change_and_torn_tail_fail_closed(tmp_path: Path) -> None:
    path = tmp_path / "cost.jsonl"
    p = plan()
    r = CostAwareExecutionShadowRuntime(path, started_at=T)
    r.sync_trade(p, observed_at=T)
    r.observe_lifecycle(closed(entered(p)), observed_at=T + timedelta(seconds=3))
    r.flush()
    r.close()
    raw = path.read_bytes()
    r = CostAwareExecutionShadowRuntime(
        path, CostAwareExecutionConfig(taker_fee_rate=0.001), started_at=T
    )
    r.flush()
    assert r.metrics().errors >= 1
    r.close()
    assert path.read_bytes() == raw
    with path.open("ab") as stream:
        stream.write(b'{"partial":')
    raw = path.read_bytes()
    r = CostAwareExecutionShadowRuntime(path, started_at=T)
    r.flush()
    assert r.metrics().errors >= 1
    r.close()
    assert path.read_bytes() == raw


def test_append_crash_before_ack_recovers_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "cost.jsonl"
    config = CostAwareExecutionConfig()
    journal = CostAwareJournal(path, config.identity)
    original = journal._recover
    calls = 0

    def fail() -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("crash after fsync")
        original()

    monkeypatch.setattr(journal, "_recover", fail)
    value = {
        "schema_version": 1,
        "experiment": "COST_AWARE_EXECUTION_SHADOW_V1",
        "trade_id": "id",
        "config_hash": config.identity,
    }
    with pytest.raises(OSError):
        journal.append(value)
    journal.close()
    raw = path.read_bytes()
    journal = CostAwareJournal(path, config.identity)
    assert not journal.append(value)
    journal.close()
    assert path.read_bytes() == raw and len(records(path)) == 1


@pytest.mark.parametrize(
    "direction,bid,ask",
    [(ShadowDirection.LONG, 99.0, 100.0), (ShadowDirection.SHORT, 101.0, 102.0)],
)
def test_negative_executable_r_sign(
    runtime: CostAwareExecutionShadowRuntime,
    tmp_path: Path,
    direction: ShadowDirection,
    bid: float,
    ask: float,
) -> None:
    p = plan(direction)
    runtime.sync_trade(p, observed_at=T)
    book(runtime, 0.9)
    runtime.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.1))
    book(runtime, 1.9, bid, ask)
    runtime.observe_lifecycle(
        closed(entered(p)), observed_at=T + timedelta(seconds=2.1)
    )
    runtime.flush()
    r = records(tmp_path / "cost.jsonl")[0]
    assert (
        r["gross_executable_r"] == -1.0
        and r["fees_r"] > 0
        and r["net_r_taker_taker"] < -1.0
    )


def test_custom_fees_are_explicit_research_provenance(tmp_path: Path) -> None:
    r = CostAwareExecutionShadowRuntime(
        tmp_path / "cost.jsonl",
        CostAwareExecutionConfig(taker_fee_rate=0.001, maker_fee_rate=0.0004),
        started_at=T,
    )
    try:
        p = plan()
        r.sync_trade(p, observed_at=T)
        book(r, 0.9)
        r.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.1))
        book(r, 1.9, 103.0, 104.0)
        r.observe_lifecycle(closed(entered(p)), observed_at=T + timedelta(seconds=2.1))
        r.flush()
        row = records(tmp_path / "cost.jsonl")[0]
        assert row["fees_r"] == pytest.approx(0.102) and row[
            "net_r_taker_taker"
        ] == pytest.approx(0.898)
        assert row["maker_fee_rate"] == 0.0004 and row["taker_fee_rate"] == 0.001
    finally:
        r.close()


def test_maker_future_print_past_terminal_does_not_count(
    runtime: CostAwareExecutionShadowRuntime, tmp_path: Path
) -> None:
    p = plan()
    runtime.sync_trade(p, observed_at=T)
    book(runtime, 0.5)
    runtime.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.1))
    book(runtime, 1.9)
    at = T + timedelta(seconds=2.1)
    event = PublicTradeEvent(
        p.symbol, "after-terminal", at, at, TradeSide.SELL, 99.0, 10.0, 990.0
    )
    runtime.observe_public_trade(event, observed_at=at)
    runtime.observe_lifecycle(closed(entered(p)), observed_at=at)
    runtime.flush()
    row = records(tmp_path / "cost.jsonl")[0]
    assert (
        row["maker_feasibility"] == "DATA_INCOMPLETE"
        and row["maker_first_touch_at"] is None
    )


def test_expired_without_entry_is_not_executable(
    runtime: CostAwareExecutionShadowRuntime, tmp_path: Path
) -> None:
    p = plan()
    runtime.sync_trade(p, observed_at=T)
    at = T + timedelta(seconds=61)
    e = ShadowTradeEvent(ShadowTradeEventType.EXPIRED, at, None, 0.0, 0.0, "expired")
    ended = replace(p, stage=ShadowTradeStage.EXPIRED, closed_at=at, events=(e,))
    runtime.observe_lifecycle(ended, observed_at=at)
    runtime.flush()
    row = records(tmp_path / "cost.jsonl")[0]
    assert row["pricing_status"] == "UNPRICED_MISSING_ENTRY"
    assert row["gross_executable_r"] is None and row["net_r_taker_taker"] is None


def test_background_disk_failure_cleans_terminal_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def failure(*args: Any, **kwargs: Any) -> bool:
        raise OSError("disk full")

    monkeypatch.setattr(CostAwareJournal, "append", failure)
    r = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)
    try:
        p = plan()
        r.sync_trade(p, observed_at=T)
        book(r, 0.9)
        r.observe_lifecycle(closed(entered(p)), observed_at=T + timedelta(seconds=3))
        r.flush()
        assert r.metrics().errors == 1 and "disk full" in (
            r.metrics().last_warning or ""
        )
        assert (
            r.metrics().active_trades == 0
            and r.protected_symbols() == ()
            and r.metrics().retained_quotes == 0
        )
    finally:
        r.close()


def test_history_recovery_never_performs_unbounded_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "cost.jsonl"
    config = CostAwareExecutionConfig()
    with path.open("w") as stream:
        for i in range(1000):
            stream.write(
                json.dumps(
                    {
                        "schema_version": 1,
                        "experiment": "COST_AWARE_EXECUTION_SHADOW_V1",
                        "trade_id": f"history-{i}",
                        "config_hash": config.identity,
                    }
                )
                + "\n"
            )
    original = Path.open
    calls = []

    class Guard:
        def __init__(self, wrapped: Any) -> None:
            self.wrapped = wrapped

        def __getattr__(self, name: str) -> Any:
            return getattr(self.wrapped, name)

        def __enter__(self) -> Any:
            return self

        def __exit__(self, *args: Any) -> None:
            self.wrapped.close()

        def read(self, size: int = -1) -> bytes:
            assert 0 < size <= 4096
            calls.append(size)
            return self.wrapped.read(size)

        def readline(self, size: int = -1) -> bytes:
            assert 0 < size <= 16385
            calls.append(size)
            return self.wrapped.readline(size)

    def guarded(target: Path, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
        result = original(target, mode, *args, **kwargs)
        return Guard(result) if target == path and mode == "rb" else result

    monkeypatch.setattr(Path, "open", guarded)
    journal = CostAwareJournal(path, config.identity)
    assert (
        journal.db.execute("SELECT count(*) FROM terminals").fetchone()[0] == 1000
        and calls
    )
    journal.close()


@pytest.mark.parametrize("mutation", ["replace", "truncate"])
def test_journal_replacement_or_truncation_not_repaired(
    tmp_path: Path, mutation: str
) -> None:
    path = tmp_path / "cost.jsonl"
    config = CostAwareExecutionConfig()
    j = CostAwareJournal(path, config.identity)
    j.append(
        {
            "schema_version": 1,
            "experiment": "COST_AWARE_EXECUTION_SHADOW_V1",
            "trade_id": "id",
            "config_hash": config.identity,
        }
    )
    j.close()
    if mutation == "replace":
        path.rename(path.with_suffix(".old"))
        path.write_bytes(b"")
    else:
        path.write_bytes(b"")
    with pytest.raises(OSError):
        CostAwareJournal(path, config.identity)
    assert path.read_bytes() == b""


def test_read_only_top_of_book_accessor_preserves_book_state() -> None:
    from test_pipeline import book as existing_book

    event = existing_book(OrderBookEventType.SNAPSHOT, 1, at=T)
    state = OrderBookState(event.symbol)
    state.process(event)
    before = state.metrics(as_of=T)
    levels = state.levels()
    top = state.top_of_book()
    assert top.update_id == 1 and top.bid == levels[0][0] and top.ask == levels[1][0]
    assert state.metrics(as_of=T) == before and state.levels() == levels


def test_global_quote_cap_across_many_symbols(tmp_path: Path) -> None:
    r = CostAwareExecutionShadowRuntime(
        tmp_path / "cost.jsonl",
        CostAwareExecutionConfig(maximum_total_quotes=5),
        started_at=T,
    )
    try:
        for i in range(10):
            symbol = f"S{i}USDT"
            r.sync_trade(plan(identity=f"id-{i}", symbol=symbol), observed_at=T)
            book(r, 0.5, symbol=symbol)
        r.flush()
        assert r.metrics().active_trades == 10 and r.metrics().retained_quotes <= 5
    finally:
        r.close()


def test_equal_timestamp_old_trade_quote_not_inherited_by_new_trade(
    tmp_path: Path,
) -> None:
    r = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)
    try:
        r.sync_trade(plan(identity="old"), observed_at=T)
        book(r, 0.5)
        p = plan(identity="new")
        r.sync_trade(p, observed_at=T + timedelta(seconds=0.5))
        r.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.1))
        r.observe_lifecycle(closed(entered(p)), observed_at=T + timedelta(seconds=2.1))
        r.flush()
        row = records(tmp_path / "cost.jsonl")[0]
        assert row["entry_quote"] is None and row["net_r_taker_taker"] is None
    finally:
        r.close()


def test_delayed_processing_of_pre_activation_received_event_cannot_backfill(
    tmp_path: Path,
) -> None:
    r = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)
    try:
        p = plan()
        r.sync_trade(p, observed_at=T + timedelta(seconds=0.5))
        event = OrderBookEvent(
            p.symbol,
            OrderBookEventType.SNAPSHOT,
            T + timedelta(seconds=0.4),
            T + timedelta(seconds=0.4),
            1,
            (OrderBookLevel(100.0, 10.0),),
            (OrderBookLevel(101.0, 10.0),),
        )
        state = OrderBookState(p.symbol)
        state.process(event)
        r.observe_book(event, state, observed_at=T + timedelta(seconds=0.6))
        r.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1.1))
        r.observe_lifecycle(closed(entered(p)), observed_at=T + timedelta(seconds=2.1))
        r.flush()
        row = records(tmp_path / "cost.jsonl")[0]
        assert row["entry_quote"] is None and row["net_r_taker_taker"] is None
    finally:
        r.close()


def test_startup_error_is_visible_without_market_activity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import time

    def failed(*args: Any, **kwargs: Any) -> None:
        raise OSError("startup I/O failure")

    monkeypatch.setattr(CostAwareJournal, "__init__", failed)
    r = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)
    try:
        for _ in range(100):
            if r.metrics().errors:
                break
            time.sleep(0.005)
        assert r.metrics().errors == 1 and "startup I/O failure" in (
            r.metrics().last_warning or ""
        )
        assert r.metrics().active_trades == 0 and r.metrics().records_written == 0
    finally:
        r.close()


@pytest.mark.parametrize("side", ["bid", "ask"])
@pytest.mark.parametrize("entry_seconds", [0.85, 0.95])
def test_inherited_level_keeps_future_provenance(
    runtime: CostAwareExecutionShadowRuntime,
    tmp_path: Path,
    side: str,
    entry_seconds: float,
) -> None:
    p = plan()
    runtime.sync_trade(p, observed_at=T)
    state = OrderBookState(p.symbol)
    events = [
        OrderBookEvent(
            p.symbol,
            OrderBookEventType.SNAPSHOT,
            T,
            T,
            1,
            (OrderBookLevel(100.0, 10.0),),
            (OrderBookLevel(106.0, 10.0),),
        ),
        OrderBookEvent(
            p.symbol,
            OrderBookEventType.DELTA,
            T + timedelta(seconds=0.9),
            T + timedelta(seconds=0.9),
            2,
            (OrderBookLevel(101.0, 10.0),) if side == "bid" else (),
            (OrderBookLevel(105.0, 10.0),) if side == "ask" else (),
        ),
        OrderBookEvent(
            p.symbol,
            OrderBookEventType.DELTA,
            T + timedelta(seconds=0.8),
            T + timedelta(seconds=0.95),
            3,
            (OrderBookLevel(90.0, 10.0),),
            (OrderBookLevel(110.0, 10.0),),
        ),
    ]
    for event in events:
        state.process(event)
        before = state.top_of_book(), state.levels()
        runtime.observe_book(event, state, observed_at=event.received_at)
        assert (state.top_of_book(), state.levels()) == before
    runtime.flush()
    inherited = runtime._quotes[p.symbol][-1]
    assert inherited.exchange_at == T + timedelta(seconds=0.8)
    assert getattr(inherited, f"{side}_known_at") == T + timedelta(seconds=0.9)
    opened = entered(p, entry_seconds)
    runtime.observe_lifecycle(opened, observed_at=T + timedelta(seconds=1.1))
    book(runtime, 1.9)
    runtime.observe_lifecycle(closed(opened), observed_at=T + timedelta(seconds=2.1))
    runtime.flush()
    row = records(tmp_path / "cost.jsonl")[0]
    if entry_seconds < 0.9:
        assert row["entry_pricing_status"] == "DATA_INCOMPLETE"
        assert row["entry_quote"] is None and row["net_r_taker_taker"] is None
    else:
        assert row["entry_pricing_status"] == "PRICED"
        assert (
            row["entry_quote"][f"{side}_known_at"]
            == (T + timedelta(seconds=0.9)).isoformat()
        )


def test_newly_revealed_deep_level_uses_book_watermark(
    runtime: CostAwareExecutionShadowRuntime,
) -> None:
    p = plan()
    runtime.sync_trade(p, observed_at=T)
    state = OrderBookState(p.symbol)
    for identity, seconds, asks in [
        (1, 0.0, (OrderBookLevel(101.0, 10.0),)),
        (2, 0.9, (OrderBookLevel(105.0, 10.0),)),
        (3, 0.8, (OrderBookLevel(101.0, 0.0),)),
    ]:
        event = OrderBookEvent(
            p.symbol,
            OrderBookEventType.SNAPSHOT if identity == 1 else OrderBookEventType.DELTA,
            T + timedelta(seconds=seconds),
            T + timedelta(seconds=identity),
            identity,
            (OrderBookLevel(100.0, 10.0),) if identity == 1 else (),
            asks,
        )
        state.process(event)
        runtime.observe_book(event, state, observed_at=event.received_at)
    runtime.flush()
    quote = runtime._quotes[p.symbol][-1]
    assert quote.ask == 105.0 and quote.ask_known_at == T + timedelta(seconds=0.9)


def test_missing_provenance_after_cache_eviction_fails_closed(tmp_path: Path) -> None:
    r = CostAwareExecutionShadowRuntime(
        tmp_path / "cost.jsonl",
        CostAwareExecutionConfig(maximum_active_trades=1),
        started_at=T,
    )
    try:
        r.sync_trade(plan(), observed_at=T)
        event = book(r, 0.5)
        state = OrderBookState(event.symbol)
        state.process(event)
        r.observe_book(event, state, observed_at=event.received_at)
        for i in range(10):
            book(r, 0.6, symbol=f"OTHER{i}")
        assert len(r._provenance) == 1
        delta = replace(
            event,
            event_type=OrderBookEventType.DELTA,
            exchange_at=T + timedelta(seconds=0.8),
            received_at=T + timedelta(seconds=0.8),
            update_id=event.update_id + 1,
            bids=(),
            asks=(),
        )
        state.process(delta)
        r.observe_book(delta, state, observed_at=delta.received_at)
        r.observe_lifecycle(
            closed(entered(plan())), observed_at=T + timedelta(seconds=2)
        )
        r.flush()
        assert (
            records(tmp_path / "cost.jsonl")[0]["entry_pricing_status"]
            == "DATA_INCOMPLETE"
        )
    finally:
        r.close()


@pytest.mark.parametrize("stage", ["waiting", "open", "expired"])
def test_lost_terminal_reclaimed_at_cap_one_and_late_terminal_dedup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
) -> None:
    r = CostAwareExecutionShadowRuntime(
        tmp_path / "cost.jsonl",
        CostAwareExecutionConfig(maximum_active_trades=1, queue_capacity=1),
        started_at=T,
    )
    blocked, release = threading.Event(), threading.Event()
    original = r._book

    def paused(quote: Any) -> None:
        blocked.set()
        assert release.wait(5)
        original(quote)

    try:
        p = plan()
        r.sync_trade(p, observed_at=T)
        r._queue.join()
        r.flush()
        if stage == "open":
            book(r, 0.9)
            r._queue.join()
            r.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1))
            r._queue.join()
            r.flush()
            assert r._active[p.trade_id].entry_status == "PRICED"
        monkeypatch.setattr(r, "_book", paused)
        book(r, 0.5)
        assert blocked.wait(5)
        book(r, 0.6)  # Occupy the sole queue slot.
        terminal = closed(entered(p))
        if stage == "expired":
            at_expiry = p.entry_expires_at + timedelta(seconds=1)
            terminal = replace(
                p,
                stage=ShadowTradeStage.EXPIRED,
                closed_at=at_expiry,
                events=(
                    ShadowTradeEvent(
                        ShadowTradeEventType.EXPIRED,
                        at_expiry,
                        None,
                        0.0,
                        0.0,
                        "entry window expired",
                    ),
                ),
            )
        r.observe_lifecycle(terminal, observed_at=terminal.closed_at or T)
        assert r.metrics().dropped_commands == 1
        release.set()
        r._queue.join()
        r.flush()  # Explicitly observe the evidence gap.
        assert r.metrics().active_trades == 0
        assert records(tmp_path / "cost.jsonl") == []
        at = T + timedelta(seconds=1000)
        new = replace(
            plan(identity="new"),
            planned_at=at,
            entry_expires_at=at + timedelta(seconds=60),
        )
        r.sync_trade(new, observed_at=at)
        r._queue.join()
        r.flush()
        assert set(r._active) == {"new"} and r.metrics().capacity_rejections == 0
        assert r.metrics().retained_quotes == 0
        assert records(tmp_path / "cost.jsonl") == []  # No fabricated terminal.
        for _ in range(2):
            r.observe_lifecycle(terminal, observed_at=at)
            r._queue.join()
        r.flush()
        row = records(tmp_path / "cost.jsonl")
        assert len(row) == 1 and row[0]["pricing_status"] == "DATA_INCOMPLETE"
        assert row[0]["net_r_taker_taker"] is None
    finally:
        release.set()
        r.close()


@pytest.mark.parametrize("open_trade", [False, True])
@pytest.mark.parametrize("gap", [False, True])
def test_live_state_protected_beyond_retention_and_entry_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, open_trade: bool, gap: bool
) -> None:
    r = CostAwareExecutionShadowRuntime(
        tmp_path / "cost.jsonl",
        CostAwareExecutionConfig(maximum_active_trades=1, queue_capacity=1),
        started_at=T,
    )
    blocked, release = threading.Event(), threading.Event()
    original = r._book

    def paused(quote: Any) -> None:
        blocked.set()
        assert release.wait(5)
        original(quote)

    try:
        p = plan()
        r.sync_trade(p, observed_at=T)
        r._queue.join()
        if open_trade:
            book(r, 0.9)
            r._queue.join()
            r.observe_lifecycle(entered(p), observed_at=T + timedelta(seconds=1))
            r._queue.join()
            assert r._active[p.trade_id].entry_status == "PRICED"
        if gap:
            monkeypatch.setattr(r, "_book", paused)
            book(r, 1.1)
            assert blocked.wait(5)
            book(r, 1.2)
            book(r, 1.3)  # Only a quote is actually lost. No terminal exists.
            assert r.metrics().dropped_commands == 1
            release.set()
            r._queue.join()
            r.flush()
            assert r._active[p.trade_id].incomplete
        at = T + timedelta(seconds=1000)
        r.sync_trade(
            replace(
                plan(identity="new", symbol="ETHUSDT"),
                planned_at=at,
                entry_expires_at=at + timedelta(seconds=60),
            ),
            observed_at=at,
        )
        r._queue.join()
        r.flush()
        # Also exercise idle polling far past the former monotonic TTL.
        original_clock = time.monotonic
        monkeypatch.setattr(time, "monotonic", lambda: original_clock() + 10000)
        time.sleep(0.06)
        assert set(r._active) == {p.trade_id}
        assert r.metrics().capacity_rejections == 1
        assert r.protected_symbols() == (p.symbol,)
        assert records(tmp_path / "cost.jsonl") == []
    finally:
        release.set()
        r.close()


def test_pending_activation_lost_terminal_cannot_resurrect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    r = CostAwareExecutionShadowRuntime(
        tmp_path / "cost.jsonl",
        CostAwareExecutionConfig(queue_capacity=1),
        started_at=T,
    )
    blocked, release = threading.Event(), threading.Event()
    original = r._book

    def paused(quote: Any) -> None:
        blocked.set()
        assert release.wait(5)
        original(quote)

    try:
        monkeypatch.setattr(r, "_book", paused)
        book(r, 0.1)
        assert blocked.wait(5)
        r.sync_trade(plan(), observed_at=T)
        r.observe_lifecycle(
            closed(entered(plan())), observed_at=T + timedelta(seconds=2)
        )
        assert r.metrics().dropped_commands == 1
        release.set()
        r._queue.join()
        r.flush()
        assert r.metrics().active_trades == 0
        assert records(tmp_path / "cost.jsonl") == []
    finally:
        release.set()
        r.close()


def test_lifecycle_evidence_registry_bounded_under_rejected_and_completed_churn(
    tmp_path: Path,
) -> None:
    r = CostAwareExecutionShadowRuntime(
        tmp_path / "cost.jsonl",
        CostAwareExecutionConfig(maximum_active_trades=1, queue_capacity=2),
        started_at=T,
    )
    peak = 0
    try:
        r.sync_trade(entered(plan()), observed_at=T + timedelta(seconds=1))
        r.flush()
        for i in range(1000):
            p = plan(identity=f"rejected-{i}")
            r.sync_trade(p, observed_at=T)
            r.flush()
            peak = max(peak, len(r._lifecycle_evidence))
            assert r.metrics().active_trades == 1
        assert peak <= 2 and r.metrics().capacity_rejections == 1000
        r.observe_lifecycle(
            closed(entered(plan())), observed_at=T + timedelta(seconds=2)
        )
        r.flush()
        for i in range(100):
            p = plan(identity=f"completed-{i}")
            r.sync_trade(p, observed_at=T)
            r.flush()
            r.observe_lifecycle(
                closed(entered(p)), observed_at=T + timedelta(seconds=2)
            )
            r.flush()
            assert r.metrics().active_trades == 0
            assert len(r._lifecycle_evidence) <= 1
    finally:
        r.close()


@pytest.mark.parametrize(
    "raw", [b"[]\n", b"null\n", b"1\n", b'"text"\n', b"true\n", b"{bad}\n"]
)
def test_non_object_and_malformed_recovery_rows_fail_closed(
    tmp_path: Path, raw: bytes
) -> None:
    path = tmp_path / "cost.jsonl"
    path.write_bytes(raw)
    with pytest.raises(OSError):
        CostAwareJournal(path, CostAwareExecutionConfig().identity)
    r = CostAwareExecutionShadowRuntime(path, started_at=T)
    try:
        r.flush()
        assert r._worker.is_alive() and r.metrics().errors == 1
        assert r.metrics().last_warning
        r.observe_lifecycle(
            closed(entered(plan())), observed_at=T + timedelta(seconds=3)
        )
        r.flush()
        assert r.metrics().records_written == 0 and path.read_bytes() == raw
    finally:
        r.close()


@pytest.mark.parametrize("where", ["startup", "task", "close", "return"])
def test_unexpected_worker_failure_is_observable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    where: str,
) -> None:
    def failure(*args: Any, **kwargs: Any) -> Any:
        raise AttributeError("injected unexpected failure")

    if where == "startup":
        monkeypatch.setattr(CostAwareJournal, "__init__", failure)
    elif where == "task":
        monkeypatch.setattr(CostAwareExecutionShadowRuntime, "_trade", failure)
    elif where == "close":
        original = CostAwareJournal.close

        def close_failure(self: CostAwareJournal) -> None:
            original(self)
            failure()

        monkeypatch.setattr(CostAwareJournal, "close", close_failure)
    else:
        monkeypatch.setattr(
            CostAwareExecutionShadowRuntime, "_run_worker", lambda self: None
        )
    r = CostAwareExecutionShadowRuntime(tmp_path / "cost.jsonl", started_at=T)
    try:
        if where == "task":
            r.sync_trade(plan(), observed_at=T)
        if where == "close":
            r.close()
        r._worker.join(5)
        assert not r._worker.is_alive()
        assert r.metrics().errors == 1 and "failed" in (r.metrics().last_warning or "")
        with pytest.raises(RuntimeError):
            r.sync_trade(plan(), observed_at=T)
    finally:
        r.close()
