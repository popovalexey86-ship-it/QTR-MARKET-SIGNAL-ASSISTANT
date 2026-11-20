"""Baseline-compatible reproducer: imports only interfaces present before the fix."""

from datetime import UTC, datetime, timedelta

from market_signal_assistant.qtr_micro_scalper.data.models import (
    PublicTradeEvent,
    TradeSide,
)
from market_signal_assistant.qtr_micro_scalper.data.trades import TradeFlowAccumulator


def test_cvd_pit_regression_excludes_e3_after_asof() -> None:
    at = datetime(2026, 11, 19, 15, tzinfo=UTC)
    flow = TradeFlowAccumulator(clock=lambda: at + timedelta(seconds=2))
    flow.start_episode("BTCUSDT", at=at - timedelta(seconds=3))
    for identity, seconds, delta in [
        ("E1", -2, 150.0),
        ("E2", -1, -50.0),
        ("E3", 1, -1000.0),
    ]:
        timestamp = at + timedelta(seconds=seconds)
        flow.ingest(
            PublicTradeEvent(
                "BTCUSDT",
                identity,
                timestamp,
                timestamp,
                TradeSide.BUY if delta > 0 else TradeSide.SELL,
                1.0,
                abs(delta),
                abs(delta),
            )
        )
    snapshot = flow.metrics("BTCUSDT", as_of=at)
    assert snapshot.delta_5s == 100.0
    assert snapshot.cvd_process == 100.0, "E3 future state leaked into process CVD"
    assert snapshot.cvd_utc_day == 100.0
    assert snapshot.cvd_episode == 100.0
