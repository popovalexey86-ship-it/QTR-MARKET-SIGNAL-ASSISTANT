"""Bounded in-memory CVD parity/resource proof; never reads market journals."""

from __future__ import annotations

import json
import random
import resource
import subprocess
import sys
import time
import types
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

from market_signal_assistant.qtr_micro_scalper.data.models import (
    PublicTradeEvent,
    TradeSide,
)
from market_signal_assistant.qtr_micro_scalper.data.trades import TradeFlowAccumulator

BASE = "5fce4c9b35b1e288342a4b0fdf2998e02ee72272"
SOURCE = "src/market_signal_assistant/qtr_micro_scalper/data/trades.py"
T = datetime(2026, 11, 19, 15, tzinfo=UTC)


def event(i: int, at: datetime, delta: float) -> PublicTradeEvent:
    return PublicTradeEvent(
        "BTCUSDT",
        str(i),
        at,
        at,
        TradeSide.BUY if delta > 0 else TradeSide.SELL,
        1.0,
        abs(delta),
        abs(delta),
    )


def main() -> None:
    if Path.cwd().resolve() != Path("/opt/qtr/scalper-cvd-pit-fix"):
        raise RuntimeError("Use authorized fix worktree")
    started = time.monotonic()
    baseline = types.ModuleType("cvd_pit_baseline_control")
    sys.modules[baseline.__name__] = baseline
    exec(
        compile(
            subprocess.check_output(["git", "show", BASE + ":" + SOURCE], text=True),
            "<pinned baseline>",
            "exec",
        ),
        baseline.__dict__,
    )
    regression_namespace: dict[str, object] = {}
    regression_path = Path("tests/qtr_micro_scalper/test_cvd_pit_regression.py")
    exec(
        compile(regression_path.read_text(), str(regression_path), "exec"),
        regression_namespace,
    )
    regression_namespace["TradeFlowAccumulator"] = baseline.TradeFlowAccumulator
    regression = regression_namespace["test_cvd_pit_regression_excludes_e3_after_asof"]
    assert callable(regression)
    try:
        regression()
    except AssertionError as exc:
        assert "E3 future state leaked" in str(exc)
        regression_failure = str(exc)
    else:
        raise AssertionError("Pinned baseline must fail for future CVD leakage")
    regression_namespace["TradeFlowAccumulator"] = TradeFlowAccumulator
    regression()
    now = [T]
    before = baseline.TradeFlowAccumulator(clock=lambda: now[0])
    after = TradeFlowAccumulator(clock=lambda: now[0])
    rng = random.Random(20261120)
    parity = 0
    for i in range(6000):
        # All event timestamps <= query; include out-of-order accepted events.
        now[0] = T + timedelta(seconds=i if i < 10 else 10 + (i - 10) * 37)
        e = event(
            i,
            now[0] - timedelta(seconds=rng.randint(0, 15)),
            rng.choice([-1, 1]) * rng.uniform(0.001, 10000.0),
        )
        before.ingest(e)
        after.ingest(e)
        if i in [9, 3000]:
            boundary = now[0] - timedelta(seconds=5)
            before.start_episode("BTCUSDT", at=boundary)
            after.start_episode("BTCUSDT", at=boundary)
        left = before.metrics("BTCUSDT", as_of=now[0])
        right = after.metrics("BTCUSDT", as_of=now[0])
        assert asdict(left) == asdict(right), (i, left, right)
        parity += 1
    parity_result = {
        "snapshots": parity,
        "fields_compared": "all TradeFlowMetrics fields, exact equality",
        "future_events": 0,
        "out_of_order": True,
        "compaction": True,
        "utc_days_crossed": (now[0].date() - T.date()).days,
        "episode_reinitializations": 2,
        "seed": 20261120,
        "baseline": BASE,
    }
    del before, after, baseline
    now[0] = T
    flow = TradeFlowAccumulator(clock=lambda: now[0])
    flow.start_episode("BTCUSDT", at=T)
    checkpoints = []
    for i in range(100000):
        now[0] = T + timedelta(seconds=i)
        flow.ingest(event(i, now[0], 1.0))
        if i in [9999, 49999, 99999]:
            m = flow.metrics("BTCUSDT", as_of=now[0])
            assert m.cvd_process == m.cvd_episode == i + 1
            assert flow._retained_events <= 76
            assert len(flow._cvd_by_day) <= 1
            assert (
                sum(len(ids) for ids in flow._record_ids.values())
                <= flow._retained_events
            )
            checkpoints.append(
                {
                    "events_processed": i + 1,
                    "retained_events": flow._retained_events,
                    "dedup_identity_entries": sum(
                        len(ids) for ids in flow._record_ids.values()
                    ),
                    "process_prefixes": len(flow._cvd_process),
                    "day_prefixes": len(flow._cvd_by_day),
                    "episode_prefixes": len(flow._cvd_episode),
                    "rss_max_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                    / 1024,
                    "process_cvd": m.cvd_process,
                }
            )
    result = {
        "baseline_regression": {
            "unpatched": "EXPECTED_ASSERTION_FAILURE",
            "failure": regression_failure,
            "patched": "PASS",
            "test_file": str(regression_path),
        },
        "baseline_no_future_parity": parity_result,
        "checkpoints": checkpoints,
        "bounds": {
            "max_events": flow._max_events,
            "max_symbols": flow._max_symbols,
            "max_dedup_identity_entries": flow._max_events,
            "prefix_scalars_per_symbol": 3,
            "extra_episode_seed_count_per_symbol": 1,
            "retention_seconds": flow.retention.total_seconds(),
        },
        "elapsed_seconds": time.monotonic() - started,
        "peak_rss_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024,
        "history_journals_opened": 0,
    }
    Path("reports/cvd-pit-resource.json").write_text(
        json.dumps(result, indent=2) + "\n"
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
