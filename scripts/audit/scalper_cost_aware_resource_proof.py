"""Offline resource proof; synthetic fixtures stay in candidate reports."""

from __future__ import annotations

import json
import resource
import tempfile
import time
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

from market_signal_assistant.qtr_micro_scalper.cost_aware_execution import (
    CostAwareExecutionConfig,
    CostAwareExecutionShadowRuntime,
)
from market_signal_assistant.qtr_micro_scalper.cost_aware_journal import (
    MAX_RECORD_BYTES,
    CostAwareJournal,
)
from market_signal_assistant.qtr_micro_scalper.data.models import (
    OrderBookEvent,
    OrderBookEventType,
    OrderBookLevel,
)
from market_signal_assistant.qtr_micro_scalper.data.orderbook import OrderBookState
from market_signal_assistant.qtr_micro_scalper.setup_context import ShadowDirection
from market_signal_assistant.qtr_micro_scalper.shadow_decision import (
    ShadowTrade,
    ShadowTradeEvent,
    ShadowTradeEventType,
    ShadowTradeStage,
)

ROOT = Path("/opt/qtr/scalper-cost-aware-execution-shadow-v1")


def rss() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024


def main() -> None:
    if Path.cwd().resolve() != ROOT:
        raise ValueError("Run only in authorized candidate worktree")
    start = time.monotonic()
    t = datetime(2026, 12, 6, tzinfo=UTC)
    config = CostAwareExecutionConfig(
        maximum_quotes_per_symbol=64, maximum_total_quotes=256, queue_capacity=512
    )
    samples = []
    with tempfile.TemporaryDirectory(
        prefix="cost-aware-resource-", dir=ROOT / "reports"
    ) as temporary:
        path = Path(temporary) / "live.jsonl"
        runtime = CostAwareExecutionShadowRuntime(path, config, started_at=t)
        plan = ShadowTrade(
            "synthetic-live",
            "BTCUSDT",
            ShadowDirection.LONG,
            t,
            t + timedelta(seconds=60),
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
        runtime.sync_trade(plan, observed_at=t)
        state = OrderBookState(plan.symbol)
        try:
            for i in range(100000):
                stamp = t + timedelta(milliseconds=i)
                event = OrderBookEvent(
                    plan.symbol,
                    OrderBookEventType.SNAPSHOT,
                    stamp,
                    stamp,
                    i,
                    (OrderBookLevel(100.0, 10.0),),
                    (OrderBookLevel(101.0, 10.0),),
                    i,
                )
                state.process(event)
                runtime.observe_book(event, state, observed_at=stamp)
                if (i + 1) % 64 == 0:
                    runtime.flush()
                if (i + 1) % 10000 == 0:
                    runtime.flush()
                    metrics = runtime.metrics()
                    assert (
                        metrics.retained_quotes <= 64
                        and metrics.dropped_commands == 0
                        and len(runtime._provenance) <= config.maximum_active_trades
                    )
                    samples.append(
                        {
                            "observations": i + 1,
                            "rss_mib": rss(),
                            "retained_quotes": metrics.retained_quotes,
                            "queue_depth": metrics.queue_depth,
                            "provenance_symbols": len(runtime._provenance),
                        }
                    )
            at = t + timedelta(seconds=100)
            events = (
                ShadowTradeEvent(
                    ShadowTradeEventType.ENTRY,
                    t + timedelta(seconds=1),
                    100.0,
                    1.0,
                    0.0,
                    "synthetic",
                ),
                ShadowTradeEvent(
                    ShadowTradeEventType.TIME_EXIT, at, 100.0, 1.0, 0.0, "synthetic"
                ),
            )
            runtime.observe_lifecycle(
                replace(
                    plan,
                    stage=ShadowTradeStage.CLOSED,
                    entry_at=t + timedelta(seconds=1),
                    closed_at=at,
                    remaining_fraction=0.0,
                    events=events,
                ),
                observed_at=at,
            )
            runtime.flush()
            assert (
                runtime.metrics().active_trades == 0
                and runtime.metrics().retained_quotes == 0
            )
        finally:
            runtime.close()
        with path.open("rb") as stream:
            template = json.loads(stream.readline(MAX_RECORD_BYTES + 1))
        template["synthetic_resource_fixture"] = True
        history = Path(temporary) / "history.jsonl"
        with history.open("w") as stream:
            for i in range(20000):
                template["trade_id"] = f"synthetic-history-{i}"
                stream.write(json.dumps(template, separators=(",", ":")) + "\n")
        before = rss()
        began = time.monotonic()
        journal = CostAwareJournal(history, config.identity)
        count = journal.db.execute("SELECT count(*) FROM terminals").fetchone()[0]
        journal.close()
        recovery = {
            "terminal_rows": count,
            "bytes": history.stat().st_size,
            "rss_mib_before": before,
            "rss_mib_after": rss(),
            "elapsed_seconds": time.monotonic() - began,
        }
        assert count == 20000 and rss() - before < 32
    growth = samples[-1]["rss_mib"] - samples[0]["rss_mib"]
    assert growth < 32 and rss() < 160
    result = {
        "pass": True,
        "quote_observations": 100000,
        "samples": samples,
        "growth_mib_after_warmup": growth,
        "max_rss_mib": rss(),
        "streaming_history_recovery": recovery,
        "config": asdict(config),
        "elapsed_seconds": time.monotonic() - start,
        "provenance_cache": {
            "symbol_cap": config.maximum_active_trades,
            "levels_per_symbol": 2,
            "retains_book_ownership": False,
            "eviction_policy": "Unknown until next snapshot; fail closed",
        },
        "production_data_read": False,
        "network_connections": 0,
    }
    (ROOT / "reports/cost-aware-resource-proof.json").write_text(
        json.dumps(result, indent=2) + "\n"
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
