from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest
from test_entry_telemetry import _long_analysis_with_verified_source
from test_orchestrator import activate

from market_signal_assistant.qtr_micro_scalper.data.models import (
    PublicTradeEvent,
    TradeSide,
)
from market_signal_assistant.qtr_micro_scalper.data.trades import TradeFlowAccumulator
from market_signal_assistant.qtr_micro_scalper.entry_telemetry import (
    EntryFeatureJournal,
    EntryFeatureTelemetry,
    build_entry_feature_snapshot,
)
from market_signal_assistant.qtr_micro_scalper.orchestrator import ShadowOrchestrator
from market_signal_assistant.qtr_micro_scalper.shadow_journal import ShadowTradeJournal


def test_pit_cvd_reaches_score_market_and_durable_entry_features(
    tmp_path: Path,
) -> None:
    analysis = _long_analysis_with_verified_source()
    at = analysis.generated_at
    flow = TradeFlowAccumulator(clock=lambda: at)
    flow.start_episode(analysis.symbol, at=at - timedelta(seconds=5))
    for ident, seconds, side, quantity in [
        ("past", -1, TradeSide.BUY, 10000.0),
        ("future", 1, TradeSide.SELL, 1000000.0),
    ]:
        time = at + timedelta(seconds=seconds)
        flow.ingest(
            PublicTradeEvent(
                analysis.symbol, ident, time, time, side, 1.0, quantity, quantity
            )
        )
    metrics = flow.metrics(analysis.symbol, as_of=at)
    # Mirror the production market-state field copy; no mutable totals are read.
    combined = replace(
        analysis.market_state.metrics,
        cvd_process=metrics.cvd_process,
        cvd_utc_day=metrics.cvd_utc_day,
        cvd_episode=metrics.cvd_episode,
    )
    market = replace(analysis.market_state, metrics=combined)
    analysis = replace(analysis, trade_flow=metrics, market_state=market)
    feature_path = tmp_path / "entry.jsonl"
    coordinator = ShadowOrchestrator(
        journal=ShadowTradeJournal(tmp_path / "shadow.jsonl"),
        entry_telemetry=EntryFeatureTelemetry(EntryFeatureJournal(feature_path)),
    )
    activate(coordinator)
    result = coordinator.analyze(analysis)
    assert result.score is not None and result.trade is not None
    snapshot = build_entry_feature_snapshot(analysis, result.score, result.trade)
    assert snapshot.decision_timestamp == metrics.as_of == at
    assert snapshot.cvd_process == snapshot.cvd_day == snapshot.cvd_episode == 10000.0
    assert combined.cvd_process == 10000.0
    assert result.score.component_scores.trade_flow_score == 30.0
    import json

    payload = json.loads(feature_path.read_text())
    assert (
        payload["cvd_process"]
        == payload["cvd_day"]
        == payload["cvd_episode"]
        == 10000.0
    )
    assert payload["decision_timestamp"] == at.isoformat()
    future = replace(
        analysis, trade_flow=replace(metrics, as_of=at + timedelta(microseconds=1))
    )
    with pytest.raises(ValueError, match="newer than decision_timestamp"):
        build_entry_feature_snapshot(future, result.score, result.trade)
    rejected = coordinator.analyze(future)
    assert rejected.trade is None
    assert rejected.error is not None and "future" in rejected.error.lower()
    assert len(feature_path.read_text().splitlines()) == 1
