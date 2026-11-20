import math
import random
from datetime import UTC, datetime, timedelta

import pytest

from market_signal_assistant.qtr_micro_scalper.data.models import (
    PublicTradeEvent,
    TradeSide,
)
from market_signal_assistant.qtr_micro_scalper.data.trades import (
    CvdPITUnavailable,
    IngestStatus,
    TradeFlowAccumulator,
)

T = datetime(2026, 11, 19, 15, tzinfo=UTC)


def trade(
    identity: str,
    seconds: float,
    delta: float,
    symbol: str = "BTCUSDT",
    *,
    block: bool = False,
    rpi: bool = False,
) -> PublicTradeEvent:
    at = T + timedelta(seconds=seconds)
    return PublicTradeEvent(
        symbol,
        identity,
        at,
        at,
        TradeSide.BUY if delta > 0 else TradeSide.SELL,
        1.0,
        abs(delta),
        abs(delta),
        is_block_trade=block,
        is_rpi_trade=rpi,
    )


def cvds(
    flow: TradeFlowAccumulator, at: datetime = T, symbol: str = "BTCUSDT"
) -> tuple[float, float, float | None]:
    m = flow.metrics(symbol, as_of=at)
    return m.cvd_process, m.cvd_utc_day, m.cvd_episode


def test_exact_boundary_included_microsecond_future_excluded() -> None:
    flow = TradeFlowAccumulator(clock=lambda: T)
    flow.start_episode("BTCUSDT", at=T)
    flow.ingest(trade("at", 0, 7.0))
    flow.ingest(trade("future", 0.000001, 999.0))
    assert cvds(flow) == (7.0, 7.0, 7.0)


@pytest.mark.parametrize("sign", [-1.0, 1.0])
def test_many_future_events_and_repeated_history_are_direction_independent(
    sign: float,
) -> None:
    flow = TradeFlowAccumulator(clock=lambda: T)
    flow.start_episode("BTCUSDT", at=T - timedelta(seconds=3))
    flow.ingest(trade("past", -1, sign * 9.0))
    before = flow.metrics("BTCUSDT", as_of=T)
    for i in range(1, 20):
        flow.ingest(trade(f"future-{i}", i, -sign * 1000.0))
    assert flow.metrics("BTCUSDT", as_of=T) == before
    assert cvds(flow, T + timedelta(seconds=2)) == (sign * (9 - 2000),) * 3
    assert flow.metrics("BTCUSDT", as_of=T) == before


def test_future_query_does_not_prune_historical_state() -> None:
    flow = TradeFlowAccumulator(clock=lambda: T)
    flow.ingest(trade("past", -2, 4.0))
    before = cvds(flow)
    assert cvds(flow, T + timedelta(days=100))[0] == 4.0
    assert cvds(flow) == before


def test_out_of_order_and_duplicate_future_events() -> None:
    flow = TradeFlowAccumulator(clock=lambda: T)
    for item in [
        trade("future", 2, -99.0),
        trade("older", -2, 8.0),
        trade("later", -1, -3.0),
    ]:
        assert flow.ingest(item).accepted
    assert flow.ingest(trade("future", 2, -99.0)).status is IngestStatus.DUPLICATE
    assert cvds(flow)[:2] == (5.0, 5.0)
    assert cvds(flow, T + timedelta(seconds=2))[:2] == (-94.0, -94.0)


def test_symbols_and_episode_starts_isolated() -> None:
    flow = TradeFlowAccumulator(clock=lambda: T)
    flow.start_episode("BTCUSDT", at=T - timedelta(seconds=2))
    flow.start_episode("ETHUSDT", at=T - timedelta(seconds=1))
    flow.ingest(trade("same", -1, 5.0))
    flow.ingest(trade("same", -1, -7.0, "ETHUSDT"))
    flow.ingest(trade("future", 1, -999.0))
    assert cvds(flow) == (5.0, 5.0, 5.0)
    assert cvds(flow, symbol="ETHUSDT") == (-7.0, -7.0, -7.0)
    assert cvds(flow, T - timedelta(seconds=3)) == (0.0, 0.0, None)


def test_day_boundary_uses_event_utc_day_not_arrival_day() -> None:
    midnight = T.replace(hour=0)
    flow = TradeFlowAccumulator(clock=lambda: midnight + timedelta(seconds=2))
    for ident, offset, value in [
        ("before", -1, 5.0),
        ("boundary", 0, 7.0),
        ("future", 1, -99.0),
    ]:
        e = trade(ident, 0, value)
        at = midnight + timedelta(seconds=offset)
        flow.ingest(
            PublicTradeEvent(
                e.symbol,
                e.trade_id,
                at,
                at,
                e.side,
                e.price,
                e.quantity,
                e.quote_notional,
            )
        )
    assert cvds(flow, midnight)[:2] == (12.0, 7.0)
    assert cvds(flow, midnight - timedelta(microseconds=1))[:2] == (5.0, 5.0)


def test_block_excluded_rpi_included_and_future_excluded() -> None:
    flow = TradeFlowAccumulator(clock=lambda: T)
    flow.start_episode("BTCUSDT", at=T - timedelta(seconds=3))
    for e in [
        trade("normal", -1, 8.0),
        trade("rpi", 0, -2.0, rpi=True),
        trade("block", 0, 900.0, block=True),
        trade("future", 1, 999.0, rpi=True),
    ]:
        flow.ingest(e)
    assert cvds(flow) == (6.0, 6.0, 6.0)
    snapshot = flow.metrics("BTCUSDT", as_of=T)
    assert snapshot.rpi_delta_60s == -2.0 and snapshot.block_delta_60s == 900.0


def test_compaction_preserves_past_and_fails_closed_before_watermark() -> None:
    now = [T]
    flow = TradeFlowAccumulator(clock=lambda: now[0])
    flow.start_episode("BTCUSDT", at=T - timedelta(seconds=10))
    flow.ingest(trade("old", -2, 10.0))
    flow.ingest(trade("new", 0, -3.0))
    before = cvds(flow)
    now[0] = T + timedelta(seconds=74)
    flow.ingest(trade("future", 74, -999.0))
    assert cvds(flow) == before
    # First compacted timestamp is T-2, inclusive at its own boundary.
    assert cvds(flow, T - timedelta(seconds=2)) == (10.0, 10.0, 10.0)
    with pytest.raises(CvdPITUnavailable, match="compacted"):
        cvds(flow, T - timedelta(seconds=3))
    now[0] = T + timedelta(seconds=200)
    assert cvds(flow, now[0]) == (-992.0, -992.0, -992.0)
    with pytest.raises(CvdPITUnavailable):
        cvds(flow)


def test_new_episode_before_compacted_history_fails_without_mutation() -> None:
    now = [T]
    flow = TradeFlowAccumulator(clock=lambda: now[0])
    flow.start_episode("BTCUSDT", at=T - timedelta(seconds=5))
    flow.ingest(trade("old", 0, 5.0))
    now[0] = T + timedelta(seconds=100)
    before = cvds(flow, now[0])
    with pytest.raises(CvdPITUnavailable, match="Episode boundary"):
        flow.start_episode("BTCUSDT", at=T)
    assert cvds(flow, now[0]) == before
    flow.start_episode("BTCUSDT", at=T + timedelta(seconds=1))
    assert cvds(flow, now[0]) == (5.0, 5.0, 0.0)


def test_future_magnitude_cannot_round_away_past() -> None:
    flow = TradeFlowAccumulator(clock=lambda: T)
    flow.ingest(trade("past", 0, 1.0))
    before = cvds(flow)
    flow.ingest(trade("future", 1, 1e16))
    assert cvds(flow) == before == (1.0, 1.0, None)


def test_checkpoint_compaction_preserves_baseline_float_addition() -> None:
    now = [T]
    flow = TradeFlowAccumulator(clock=lambda: now[0])
    for e in [trade("a", -2, 1e16), trade("b", -2, 1.0), trade("c", 0, -1e16)]:
        flow.ingest(e)
    assert cvds(flow)[0] == 0.0
    now[0] = T + timedelta(seconds=74)
    flow.ingest(trade("future", 74, 100.0))
    assert cvds(flow)[0] == 0.0


def test_resource_caps_latch_fail_closed_and_remove_releases_memory() -> None:
    flow = TradeFlowAccumulator(clock=lambda: T, max_events=2, max_symbols=1)
    flow.ingest(trade("a", 0, 4.0))
    flow.ingest(trade("future", 1, 99.0))
    assert cvds(flow)[:2] == (4.0, 4.0)
    with pytest.raises(CvdPITUnavailable, match="event capacity"):
        flow.ingest(trade("overflow", 2, 99.0))
    with pytest.raises(CvdPITUnavailable):
        cvds(flow)
    flow.remove_symbol("BTCUSDT")
    assert flow._retained_events == 0
    # Dropping stored events cannot repair an unadmitted known event.
    with pytest.raises(CvdPITUnavailable):
        cvds(flow)
    with pytest.raises(CvdPITUnavailable):
        flow.ingest(trade("later", 0, 5.0))
    replacement = TradeFlowAccumulator(clock=lambda: T, max_events=2, max_symbols=1)
    assert replacement.ingest(trade("new", 0, 7.0, "ETHUSDT")).accepted
    assert cvds(replacement, symbol="ETHUSDT")[:2] == (7.0, 7.0)


def test_symbol_capacity_failure_cannot_return_partial_snapshots() -> None:
    flow = TradeFlowAccumulator(clock=lambda: T, max_symbols=1)
    flow.ingest(trade("a", 0, 4.0))
    with pytest.raises(CvdPITUnavailable, match="symbol capacity"):
        flow.ingest(trade("b", 0, 5.0, "ETHUSDT"))
    for symbol in ["BTCUSDT", "ETHUSDT"]:
        with pytest.raises(CvdPITUnavailable):
            cvds(flow, symbol=symbol)
    with pytest.raises(CvdPITUnavailable):
        flow.start_episode("BTCUSDT", at=T)


@pytest.mark.parametrize("value", [0, -1, True, 1.5])
def test_invalid_capacities_rejected(value: int) -> None:
    with pytest.raises(ValueError, match="positive integers"):
        TradeFlowAccumulator(max_events=value)


def test_randomized_event_time_reference_invariant() -> None:
    rng = random.Random(20261120)
    flow = TradeFlowAccumulator(clock=lambda: T + timedelta(seconds=5))
    events = []
    for i in range(400):
        e = trade(
            str(i),
            rng.randint(-40, 10),
            rng.choice([-1, 1]) * rng.randint(1, 1000),
            rng.choice(["BTCUSDT", "ETHUSDT"]),
            block=i % 13 == 0,
            rpi=i % 7 == 0,
        )
        events.append(e)
    rng.shuffle(events)
    for symbol in ["BTCUSDT", "ETHUSDT"]:
        flow.start_episode(symbol, at=T - timedelta(seconds=20))
    for e in events:
        assert flow.ingest(e).accepted
    for seconds in rng.sample(list(range(-45, 16)), 61):
        at = T + timedelta(seconds=seconds)
        for symbol in ["BTCUSDT", "ETHUSDT"]:
            eligible = [
                e
                for e in events
                if e.symbol == symbol and not e.is_block_trade and e.exchange_at <= at
            ]

            def signed(e: PublicTradeEvent) -> float:
                return e.quote_notional * (1 if e.side is TradeSide.BUY else -1)

            expected = math.fsum(map(signed, eligible))
            episode = (
                None
                if seconds < -20
                else math.fsum(
                    signed(e)
                    for e in eligible
                    if e.exchange_at >= T - timedelta(seconds=20)
                )
            )
            assert cvds(flow, at, symbol) == (expected, expected, episode)


def test_long_running_state_is_bounded_and_totals_do_not_decay() -> None:
    now = [T]
    flow = TradeFlowAccumulator(clock=lambda: now[0], max_events=100, max_symbols=2)
    flow.start_episode("BTCUSDT", at=T)
    for i in range(5000):
        now[0] = T + timedelta(seconds=i)
        flow.ingest(trade(str(i), i, 1.0))
        if i % 100 == 0:
            assert cvds(flow, now[0]) == (float(i + 1),) * 3
            assert flow.event_count("BTCUSDT") <= 76
            assert len(flow._cvd_by_day) <= 1
    assert flow._retained_events <= 76
    assert cvds(flow, now[0]) == (5000.0, 5000.0, 5000.0)


def test_randomized_compacted_out_of_order_reference() -> None:
    rng = random.Random(173153)
    now = [T]
    flow = TradeFlowAccumulator(clock=lambda: now[0])
    flow.start_episode("BTCUSDT", at=T - timedelta(seconds=30))
    events = []
    for i in range(1000):
        now[0] = T + timedelta(seconds=i)
        e = trade(
            str(i), i + rng.randint(-20, 5), rng.choice([-1, 1]) * rng.randint(1, 999)
        )
        events.append(e)
        assert flow.ingest(e).accepted
        if i % 13 == 0:
            for lag in [0, 10]:
                at = now[0] - timedelta(seconds=lag)
                expected = math.fsum(
                    e.quote_notional * (1 if e.side is TradeSide.BUY else -1)
                    for e in events
                    if e.exchange_at <= at
                )
                assert cvds(flow, at) == (expected, expected, expected)


def test_compacted_day_prefix_does_not_grow_across_days() -> None:
    now = [T]
    flow = TradeFlowAccumulator(clock=lambda: now[0])
    flow.start_episode("BTCUSDT", at=T)
    for day in range(12):
        now[0] = T + timedelta(days=day)
        flow.ingest(trade(str(day), day * 86400, float(day + 1)))
        m = flow.metrics("BTCUSDT", as_of=now[0])
        assert m.cvd_process == m.cvd_episode == sum(range(1, day + 2))
        assert m.cvd_utc_day == day + 1
        assert len(flow._cvd_by_day) <= 1
    with pytest.raises(CvdPITUnavailable):
        cvds(flow)
    now[0] = T  # Wall clock rollback must not revive unavailable history.
    with pytest.raises(CvdPITUnavailable):
        cvds(flow)


def test_future_head_cannot_force_unbounded_history_or_silent_eviction() -> None:
    now = [T]
    flow = TradeFlowAccumulator(clock=lambda: now[0], max_events=32)
    flow.ingest(trade("future-head", 1_000_000, 999.0))
    flow.ingest(trade("past", 0, 5.0))
    for i in range(1, 31):
        now[0] = T + timedelta(seconds=i * 100)
        flow.ingest(trade(str(i), i * 100, 1.0))
    assert flow.event_count("BTCUSDT") == 32
    assert cvds(flow, now[0])[:2] == (35.0, 35.0)
    with pytest.raises(CvdPITUnavailable, match="event capacity"):
        flow.ingest(trade("overflow", 3000, 99.0))
    assert flow.event_count("BTCUSDT") == 32
    with pytest.raises(CvdPITUnavailable):
        cvds(flow, now[0])


def test_episode_started_after_future_arrival_filters_seed_and_preserves_sum() -> None:
    now = [T]
    flow = TradeFlowAccumulator(clock=lambda: now[0])
    for e in [
        trade("a", -1, 1e16),
        trade("b", -1, 1.0),
        trade("c", 0, -1e16),
        trade("future", 1, 999.0),
    ]:
        flow.ingest(e)
    flow.start_episode("BTCUSDT", at=T - timedelta(seconds=2))
    # Preserve baseline episode initialization sum of eligible seed events.
    expected = sum([1e16, 1.0, -1e16])
    assert cvds(flow)[2] == expected
    flow.ingest(trade("future-tail", 2, -500.0))
    assert cvds(flow)[2] == expected
    now[0] = T + timedelta(seconds=100)
    assert cvds(flow, now[0])[2] == expected + 999.0 - 500.0


def test_block_only_episode_seed_can_be_compacted() -> None:
    now = [T]
    flow = TradeFlowAccumulator(clock=lambda: now[0])
    flow.ingest(trade("block", 0, 500.0, block=True))
    flow.start_episode("BTCUSDT", at=T)
    now[0] = T + timedelta(seconds=100)
    assert cvds(flow, now[0]) == (0.0, 0.0, 0.0)
    flow.ingest(trade("later", 100, 3.0))
    assert cvds(flow, now[0]) == (3.0, 3.0, 3.0)


def test_retained_prefix_does_not_extend_baseline_dedup_window() -> None:
    now = [T]
    flow = TradeFlowAccumulator(clock=lambda: now[0])
    flow.ingest(trade("future-head", 1000, 999.0))
    flow.ingest(trade("reused", 0, 5.0))
    now[0] = T + timedelta(seconds=100)
    assert flow.ingest(trade("reused", 0, 5.0)).status is IngestStatus.LATE
    assert flow.ingest(trade("reused", 100, 7.0)).accepted
    assert cvds(flow, now[0])[:2] == (12.0, 12.0)
    assert flow.ingest(trade("reused", 100, 7.0)).status is IngestStatus.DUPLICATE
    assert flow.event_count("BTCUSDT") == 3
