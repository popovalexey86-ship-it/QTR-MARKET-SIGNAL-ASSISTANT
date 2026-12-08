"""Offline analysis of bounded, append-only source snapshots."""

import json
from pathlib import Path
from typing import Any

import pytest

from market_signal_assistant.qtr_micro_scalper.cost_aware_analysis import (
    MAX_LINE,
    Analyzer,
)


def trade(identity: str = "a", net: float = 1.0, **extra: Any) -> dict[str, Any]:
    return (
        dict(
            schema_version=1,
            experiment="COST_AWARE_EXECUTION_SHADOW_V1",
            attribution_mode="FORWARD",
            trade_id=identity,
            symbol="BTCUSDT",
            direction="LONG",
            planned_at="2026-12-08T10:00:00+00:00",
            terminal_event_at="2026-12-08T11:00:00+00:00",
            entry_event_at="2026-12-08T10:01:00+00:00",
            terminal_event_type="TIME_EXIT",
            pricing_status="PRICED",
            gross_executable_r=net + 0.1,
            fees_r=0.1,
            net_r_taker_taker=net,
            entry_pricing_status="PRICED",
            exit_pricing_status="PRICED",
        )
        | extra
    )


def write(path: Path, rows: list[dict[str, Any]]) -> None:
    with path.open("ab") as stream:
        for row in rows:
            stream.write(json.dumps(row).encode() + b"\n")


@pytest.fixture
def analyzer(tmp_path: Path) -> Any:
    a = Analyzer(tmp_path / "analysis.sqlite3")
    yield a
    a.close()


def test_incremental_partial_tail_reopen(tmp_path: Path) -> None:
    source = tmp_path / "input.jsonl"
    write(source, [trade()])
    tail = json.dumps(trade("b")).encode()
    with source.open("ab") as stream:
        stream.write(tail[:100])
    a = Analyzer(tmp_path / "state")
    first = a.ingest(source, "cost")
    assert first["pending_bytes"] == 100
    assert a.report()["priced"]["count"] == 1
    a.close()
    with source.open("ab") as stream:
        stream.write(tail[100:] + b"\n")
    a = Analyzer(tmp_path / "state")
    assert a.ingest(source, "cost")["bytes_consumed"] == len(tail) + 1
    assert a.report()["priced"]["count"] == 2
    assert a.ingest(source, "cost")["bytes_consumed"] == 0
    a.close()


def test_streaming_bounded_reads(
    tmp_path: Path, analyzer: Analyzer, monkeypatch: Any
) -> None:
    source = tmp_path / "input"
    write(source, [trade(str(i)) for i in range(1200)])
    original = Path.open

    class Guard:
        def __init__(self, stream: Any) -> None:
            self.stream = stream

        def __enter__(self) -> Any:
            return self

        def __exit__(self, *args: Any) -> None:
            self.stream.close()

        def __getattr__(self, name: str) -> Any:
            return getattr(self.stream, name)

        def read(self, size: int = -1) -> bytes:
            assert 0 <= size <= MAX_LINE + 1
            return self.stream.read(size)

        def readline(self, size: int = -1) -> bytes:
            assert 0 < size <= MAX_LINE + 1
            return self.stream.readline(size)

        def readlines(self, *args: Any) -> Any:
            pytest.fail("whole-file read")

    def guarded(path: Path, *args: Any, **kwargs: Any) -> Any:
        result = original(path, *args, **kwargs)
        return Guard(result) if path == source else result

    monkeypatch.setattr(Path, "open", guarded)
    analyzer.ingest(source, "cost")
    assert analyzer.report()["priced"]["count"] == 1200


def test_malformed_oversized_and_null(tmp_path: Path, analyzer: Analyzer) -> None:
    source = tmp_path / "input"
    source.write_bytes(b"not json\n[]\n" + b"x" * (MAX_LINE * 3) + b"\n")
    write(
        source,
        [
            trade("bad", net_r_taker_taker=None),
            trade("good"),
            trade(
                "expired",
                pricing_status="UNPRICED_MISSING_ENTRY",
                entry_event_at=None,
                terminal_event_type="EXPIRED",
                gross_executable_r=None,
                fees_r=None,
                net_r_taker_taker=None,
            ),
        ],
    )
    before = source.read_bytes()
    scan = analyzer.ingest(source, "cost")
    assert scan["malformed"] == 2 and scan["oversized"] == 1
    report = analyzer.report()
    assert report["priced"]["count"] == 1
    assert report["expired_no_entry"] == 1
    assert report["unpriced_reasons"] == {"UNPRICED_MISSING_ENTRY": 1}
    assert report["excluded_priced_reasons"] == {"INVALID_PRICED_METRICS": 1}
    assert report["gates"]["integrity_ok"] is False
    assert source.read_bytes() == before


def test_duplicates_conflicts_at_most_once(tmp_path: Path, analyzer: Analyzer) -> None:
    source = tmp_path / "input"
    write(source, [trade(), trade(), trade(net=2)])
    scan = analyzer.ingest(source, "cost")
    assert scan["duplicates"] == scan["conflicts"] == 1
    assert analyzer.report()["priced"]["count"] == 1
    assert analyzer.report()["gates"]["integrity_ok"] is False
    assert analyzer.ingest(source, "cost")["duplicates"] == 0


def test_direction_pf_median_and_day(tmp_path: Path, analyzer: Analyzer) -> None:
    source = tmp_path / "input"
    write(
        source,
        [
            trade("a", 2),
            trade("b", -1, direction="SHORT"),
            trade("c", 0),
            trade(
                "d", 3, direction="SHORT", terminal_event_at="2026-12-09T01:00:00+03:00"
            ),
        ],
    )
    analyzer.ingest(source, "cost")
    r = analyzer.report()
    s = r["priced"]
    assert s["count"] == 4
    assert s["net_pf"] == 5
    assert s["total_net_r"] == 4
    assert s["mean_net_r"] == s["median_net_r"] == 1
    assert s["positive_net_share"] == 0.5
    assert s["fees_r"] == pytest.approx(0.4)
    assert s["gross_executable_r"] == pytest.approx(4.4)
    assert r["by_direction"]["SHORT"]["net_pf"] == 3
    assert r["by_direction"]["LONG"]["net_pf"] is None
    assert r["by_direction"]["LONG"]["net_pf_status"] == "NO_LOSSES"
    assert list(r["by_terminal_day_utc"]) == ["2026-12-08"]


@pytest.mark.parametrize("count", [0, 29, 30, 99, 100, 299, 300])
def test_gates(count: int, tmp_path: Path, analyzer: Analyzer) -> None:
    source = tmp_path / "input"
    source.touch()
    write(source, [trade(str(i)) for i in range(count)])
    analyzer.ingest(source, "cost")
    g = analyzer.report()["gates"]
    assert g["telemetry_sanity_30"] == (count >= 30)
    assert g["exploratory_100"] == (count >= 100)
    assert g["first_decision_grade_300"] == (count >= 300)
    assert not g["demo_discussion_ready"]


def test_join_score_boundaries_and_conflict(tmp_path: Path, analyzer: Analyzer) -> None:
    source, features = tmp_path / "cost", tmp_path / "features"
    write(source, [trade(str(i)) for i in range(5)])
    rows = [
        dict(
            trade_id=str(i),
            symbol="BTCUSDT",
            direction="LONG",
            decision_timestamp="2026-12-08T10:00:00+00:00",
            total_score=s,
        )
        for i, s in enumerate([69, 70, 75, 80, 74])
    ]
    write(features, rows + [rows[4] | {"total_score": 72}])
    analyzer.ingest(source, "cost")
    analyzer.ingest(features, "features")
    r = analyzer.report()
    assert r["score_join"]["matched"] == 4
    assert r["score_bands"]["70<=score<75 H1 annotation"]["count"] == 1
    assert r["score_bands"]["UNKNOWN"]["count"] == 1


@pytest.mark.parametrize("change", ["truncate", "replace", "mutate"])
def test_source_change_fails_closed(
    change: str, tmp_path: Path, analyzer: Analyzer
) -> None:
    source = tmp_path / "cost"
    write(source, [trade()])
    analyzer.ingest(source, "cost")
    if change == "truncate":
        source.write_bytes(b"")
    elif change == "replace":
        source.rename(tmp_path / "old")
        write(source, [trade()])
    else:
        source.write_bytes(source.read_bytes().replace(b"BTCUSDT", b"ETHUSDT"))
    with pytest.raises(ValueError):
        analyzer.ingest(source, "cost")


def test_foreign_database_is_not_modified(tmp_path: Path) -> None:
    import sqlite3

    state = tmp_path / "foreign"
    with sqlite3.connect(state) as db:
        db.execute("CREATE TABLE producer (id INTEGER)")
    before = state.read_bytes()
    with pytest.raises(ValueError, match="not an analyzer"):
        Analyzer(state)
    assert state.read_bytes() == before


def test_growth_during_scan_is_deferred(
    tmp_path: Path, analyzer: Analyzer, monkeypatch: Any
) -> None:
    source = tmp_path / "cost"
    write(source, [trade()])
    original = analyzer._cost

    def append_while_reading(value: dict[str, Any]) -> str:
        write(source, [trade("next")])
        return original(value)

    monkeypatch.setattr(analyzer, "_cost", append_while_reading)
    analyzer.ingest(source, "cost")
    assert analyzer.report()["priced"]["count"] == 1
    monkeypatch.setattr(analyzer, "_cost", original)
    analyzer.ingest(source, "cost")
    assert analyzer.report()["priced"]["count"] == 2


def test_quote_quality_and_invalid_math(tmp_path: Path, analyzer: Analyzer) -> None:
    source = tmp_path / "cost"
    write(
        source,
        [
            trade(
                entry_quote={"quote_age_ms": 4, "spread_bps": 2},
                exit_quote={"quote_age_ms": 8, "spread_bps": 3},
                maker_feasibility="TOUCHED_QUEUE_UNKNOWN",
            ),
            trade("bad", net_r_taker_taker=99),
        ],
    )
    analyzer.ingest(source, "cost")
    r = analyzer.report()
    assert r["quote_quality"]["entry_age"]["priced"]["mean"] == 4
    assert r["quote_quality"]["exit_spread"]["priced"]["max"] == 3
    assert r["excluded_priced_reasons"] == {"NET_ARITHMETIC_MISMATCH": 1}
    assert r["maker_feasibility"]["TOUCHED_QUEUE_UNKNOWN"] == 1


def test_late_features_and_metadata_mismatch(
    tmp_path: Path, analyzer: Analyzer
) -> None:
    source, features = tmp_path / "cost", tmp_path / "features"
    write(source, [trade(), trade("b")])
    analyzer.ingest(source, "cost")
    assert analyzer.report()["score_join"]["reasons"] == {"MISSING_FEATURES": 2}
    base = dict(
        symbol="BTCUSDT",
        direction="LONG",
        total_score=74,
        decision_timestamp="2026-12-08T10:00:00+00:00",
    )
    write(
        features,
        [base | {"trade_id": "a"}, base | {"trade_id": "b", "direction": "SHORT"}],
    )
    analyzer.ingest(features, "features")
    assert analyzer.report()["score_join"]["reasons"] == {
        "MATCHED": 1,
        "METADATA_MISMATCH": 1,
    }


def test_all_loss_pf_and_empty_metrics(tmp_path: Path, analyzer: Analyzer) -> None:
    assert analyzer.report()["priced"]["mean_net_r"] is None
    source = tmp_path / "cost"
    write(source, [trade(net=-2)])
    analyzer.ingest(source, "cost")
    r = analyzer.report()["priced"]
    assert r["net_pf"] == 0
    assert r["median_net_r"] == -2


def test_failed_scan_rolls_back_rows_and_cursor(
    tmp_path: Path, analyzer: Analyzer, monkeypatch: Any
) -> None:
    source = tmp_path / "cost"
    write(source, [trade()])
    original = analyzer._cost

    def failed(value: dict[str, Any]) -> str:
        original(value)
        raise RuntimeError("interrupted")

    monkeypatch.setattr(analyzer, "_cost", failed)
    with pytest.raises(RuntimeError):
        analyzer.ingest(source, "cost")
    assert analyzer.report()["total_unique_terminals"] == 0
    assert analyzer.report()["sources"] == {}
    monkeypatch.setattr(analyzer, "_cost", original)
    analyzer.ingest(source, "cost")
    assert analyzer.report()["priced"]["count"] == 1


def test_oversized_partial_is_pending(tmp_path: Path, analyzer: Analyzer) -> None:
    source = tmp_path / "cost"
    source.write_bytes(b"x" * (MAX_LINE * 2))
    scan = analyzer.ingest(source, "cost")
    assert scan["bytes_consumed"] == scan["oversized"] == 0
    with source.open("ab") as stream:
        stream.write(b"\n")
    write(source, [trade()])
    scan = analyzer.ingest(source, "cost")
    assert scan["oversized"] == 1
    assert analyzer.report()["priced"]["count"] == 1
