"""Trade identity, PIT exclusion, streaming recovery and read-only boundaries."""

from __future__ import annotations

import json
import sqlite3
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from test_cost_aware_analysis import trade, write
from test_watchdog_context import T, append, event, spec

from market_signal_assistant.qtr_micro_scalper.cost_aware_analysis import MAX_LINE
from market_signal_assistant.qtr_micro_scalper.trade_attribution import (
    AttributionIndex,
    load_sources,
    main,
)
from market_signal_assistant.qtr_micro_scalper.watchdog_context_models import canonical


def feature(**extra: Any) -> dict[str, Any]:
    return (
        dict(
            schema_version=1,
            trade_id="a",
            symbol="BTCUSDT",
            direction="LONG",
            decision_timestamp=T.isoformat(),
            total_score=75,
            source_observed_at=(T - timedelta(seconds=60)).isoformat(),
            source_age_seconds=60,
            verified_setup_state="CONFIRMING",
        )
        | extra
    )


@pytest.fixture
def indexed(tmp_path: Path) -> Any:
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    owned = tmp_path / "owned"
    owned.mkdir()
    index = AttributionIndex(owned / "index.sqlite3")
    yield index, inputs
    index.close()


def seed(index: AttributionIndex, inputs: Path, **extra: Any) -> None:
    write(inputs / "features", [feature(**extra)])
    write(inputs / "cost", [trade(planned_at=T.isoformat())])
    index.scan(inputs / "features", "features")
    index.scan(inputs / "cost", "cost")


def test_exact_join_and_metrics(indexed: Any) -> None:
    index, inputs = indexed
    seed(index, inputs)
    r = next(index.records())
    assert r["trade_id"] == "a"
    assert r["micro"]["status"] == "MATCHED"
    assert r["scanner"]["status"] == "FRESH"
    assert r["scanner"]["upstream_record_id"] == "UNKNOWN"
    assert r["cost"]["metrics"]["net_r_taker_taker"] == 1
    assert r["watchdog"] == [{"status": "MISSING_SOURCE"}]


@pytest.mark.parametrize(
    "extra,status",
    [
        ({"symbol": "ETHUSDT"}, "IDENTITY_MISMATCH"),
        ({"direction": "SHORT"}, "IDENTITY_MISMATCH"),
        (
            {"decision_timestamp": (T + timedelta(seconds=1)).isoformat()},
            "IDENTITY_MISMATCH",
        ),
    ],
)
def test_identity_mismatch(indexed: Any, extra: dict[str, Any], status: str) -> None:
    index, inputs = indexed
    seed(index, inputs, **extra)
    r = next(index.records())
    assert r["micro"]["status"] == status
    assert r["micro"]["fields"] is None
    assert r["scanner"]["fields"] is None


@pytest.mark.parametrize(
    "seconds,status",
    [(-901, "STALE"), (-900, "FRESH"), (0, "FRESH"), (1, "FUTURE_SOURCE")],
)
def test_scanner_as_of_and_age(indexed: Any, seconds: int, status: str) -> None:
    index, inputs = indexed
    seed(index, inputs, source_observed_at=(T + timedelta(seconds=seconds)).isoformat())
    scanner = next(index.records())["scanner"]
    assert scanner["status"] == status
    if seconds > 0:
        assert scanner["fields"] is None


@pytest.mark.parametrize("observed", [None, "2026-11-21T05:00:00", "bad"])
def test_missing_or_naive_scanner_time(indexed: Any, observed: Any) -> None:
    index, inputs = indexed
    seed(index, inputs, source_observed_at=observed)
    assert next(index.records())["scanner"]["status"] == "MISSING_TIMESTAMP"


def test_full_snapshot_conflict_not_only_score(indexed: Any) -> None:
    index, inputs = indexed
    seed(index, inputs)
    write(inputs / "features", [feature(verified_setup_state="REJECTED")])
    assert index.scan(inputs / "features", "features")["conflicts"] == 1
    assert next(index.records())["micro"]["status"] == "CONFLICT"


def test_missing_cost_and_features_are_not_zero_returns(indexed: Any) -> None:
    index, inputs = indexed
    seed(index, inputs, trade_id="feature-only")
    rows = {r["trade_id"]: r for r in index.records()}
    assert rows["a"]["micro"]["status"] == "MISSING"
    assert rows["feature-only"]["cost"]["status"] == "MISSING"
    assert rows["feature-only"]["cost"]["metrics"] is None


def test_conflicting_cost_suppresses_metrics(indexed: Any) -> None:
    index, inputs = indexed
    seed(index, inputs)
    write(inputs / "cost", [trade(planned_at=T.isoformat(), net=2)])
    index.scan(inputs / "cost", "cost")
    r = next(index.records())["cost"]
    assert r["status"] == "CONFLICT"
    assert r["metrics"] is None


def test_invalid_priced_metrics_suppressed(indexed: Any) -> None:
    index, inputs = indexed
    write(inputs / "cost", [trade(net_r_taker_taker=None)])
    index.scan(inputs / "cost", "cost")
    assert next(index.records())["cost"]["status"] == "INVALID_METRICS"
    assert next(index.records())["cost"]["metrics"] is None


def test_incremental_tail_reopen_and_immutable_inputs(indexed: Any) -> None:
    index, inputs = indexed
    path = inputs / "features"
    raw = canonical(feature()).encode()
    path.write_bytes(raw[:80])
    assert index.scan(path, "features")["pending_bytes"] == 80
    assert list(index.records()) == []
    path.write_bytes(raw + b"\n")
    assert index.scan(path, "features")["bytes_consumed"] == len(raw) + 1
    before = path.read_bytes()
    reopened = AttributionIndex(index.state)
    assert reopened.scan(path, "features")["bytes_consumed"] == 0
    assert path.read_bytes() == before
    reopened.close()


@pytest.mark.parametrize("mutation", ["truncate", "replace", "rewrite"])
def test_source_mutation_refused(indexed: Any, mutation: str) -> None:
    index, inputs = indexed
    seed(index, inputs)
    path = inputs / "features"
    raw = path.read_bytes()
    if mutation == "replace":
        other = inputs / "new"
        other.write_bytes(raw)
        other.replace(path)
    else:
        path.write_bytes(b"" if mutation == "truncate" else raw.replace(b"BTC", b"ETH"))
    with pytest.raises(ValueError):
        index.scan(path, "features")


def test_malformed_oversized_and_row_rollback(indexed: Any) -> None:
    index, inputs = indexed
    path = inputs / "features"
    path.write_bytes(
        b'bad\n{"schema_version":1,"schema_version":1}\n'
        + b"x" * (MAX_LINE * 2)
        + b"\n"
    )
    # Parent inserts a feature before the full snapshot digest rejects NaN.
    write(path, [feature(total_score=76, book_age_ms=float("nan")), feature()])
    result = index.scan(path, "features")
    assert result["malformed"] == 3
    assert result["oversized"] == 1
    assert index.db.execute("SELECT score FROM features").fetchall() == [(75,)]
    assert next(index.records())["micro"]["status"] == "INVALID_SOURCE"


def test_transaction_rolls_back_cursor_and_rows(indexed: Any, monkeypatch: Any) -> None:
    index, inputs = indexed
    path = inputs / "features"
    write(path, [feature()])
    original = index._feature

    def fail(value: Any) -> str:
        original(value)
        raise RuntimeError("crash before checkpoint")

    monkeypatch.setattr(index, "_feature", fail)
    with pytest.raises(RuntimeError):
        index.scan(path, "features")
    assert index.db.execute("SELECT count(*) FROM features").fetchone()[0] == 0
    assert index.db.execute("SELECT count(*) FROM sources").fetchone()[0] == 0
    monkeypatch.setattr(index, "_feature", original)
    assert index.scan(path, "features")["bytes_consumed"] == path.stat().st_size


def test_foreign_state_refused_without_writes(tmp_path: Path) -> None:
    path = tmp_path / "foreign"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE producer(x)")
    before = path.read_bytes()
    with pytest.raises(ValueError):
        AttributionIndex(path)
    assert path.read_bytes() == before


def test_state_inside_producer_directory_refused(indexed: Any) -> None:
    index, _ = indexed
    path = index.state.parent / "features"
    write(path, [feature()])
    with pytest.raises(ValueError):
        index.scan(path, "features")


@pytest.mark.parametrize(
    "seconds,status", [(-1, "FRESH"), (-1000, "STALE"), (1, "MISSING_AS_OF")]
)
def test_watchdog_no_future_and_no_false_forward(
    indexed: Any,
    tmp_path: Path,
    seconds: int,
    status: str,
) -> None:
    index, inputs = indexed
    seed(index, inputs)
    source = spec(tmp_path)
    append(source, event(seconds))
    index.scan(source.journal, "watchdog:" + source.key, source)
    r = next(index.records((source,)))["watchdog"][0]
    assert r["status"] == status
    assert r["attribution_mode"] == "REPLAY_ONLY"
    assert r["availability_to_micro"] == "UNKNOWN"
    assert r["association"] == "SAME_SYMBOL_AS_OF_CONTEXT_ONLY"
    if r["event"]:
        assert r["event"]["detected_at"] <= T.isoformat()


def test_watchdog_late_availability_rejected(indexed: Any, tmp_path: Path) -> None:
    index, _ = indexed
    source = spec(tmp_path)
    append(source, event(-1, available=1))
    assert (
        index.scan(source.journal, "watchdog:" + source.key, source)["malformed"] == 1
    )
    assert (
        index.watchdog_context(source, "BTCUSDT", T.isoformat(), 900)["status"]
        == "INVALID_SOURCE"
    )


def test_watchdog_conflict_provenance_and_incremental(
    indexed: Any, tmp_path: Path
) -> None:
    index, _ = indexed
    source = spec(tmp_path)
    append(source, event())
    kind = "watchdog:" + source.key
    index.scan(source.journal, kind, source)
    first = index.db.execute("SELECT first_seen FROM watchdog").fetchone()[0]
    assert index.scan(source.journal, kind, source)["bytes_consumed"] == 0
    append(source, event() | {"anomaly_score": 50})
    assert index.scan(source.journal, kind, source)["conflicts"] == 1
    assert (
        index.watchdog_context(source, "BTCUSDT", T.isoformat(), 900)["status"]
        == "CONFLICT"
    )
    assert index.db.execute("SELECT first_seen FROM watchdog").fetchone()[0] == first
    source.provenance.write_text("{}")
    with pytest.raises(ValueError):
        index.scan(source.journal, kind, source)
    assert (
        index.watchdog_context(source, "BTCUSDT", T.isoformat(), 900)["status"]
        == "INVALID_PROVENANCE"
    )


def test_cli_missing_source_never_uses_cached_metrics(
    indexed: Any,
    capsys: Any,
) -> None:
    index, inputs = indexed
    seed(index, inputs)
    (inputs / "cost").unlink()
    code = main(
        [
            str(inputs / "cost"),
            "--features",
            str(inputs / "features"),
            "--state",
            str(index.state),
        ]
    )
    output = capsys.readouterr()
    assert code == 1
    assert json.loads(output.out)["cost"]["status"] == "MISSING_SOURCE"
    assert json.loads(output.out)["cost"]["metrics"] is None
    assert json.loads(output.err)["scan"]["cost"]["status"] == "MISSING_SOURCE"


def test_since_and_registry_validation(indexed: Any, tmp_path: Path) -> None:
    index, inputs = indexed
    seed(index, inputs)
    assert list(index.records(since=(T + timedelta(seconds=1)).isoformat())) == []
    assert load_sources(None) == ()
    path = tmp_path / "registry"
    path.write_text('{"sources":[]}')
    with pytest.raises(ValueError):
        load_sources(path)


def test_second_row_crash_rolls_back_first_row(indexed: Any, monkeypatch: Any) -> None:
    index, inputs = indexed
    path = inputs / "features"
    write(path, [feature(), feature(trade_id="b")])
    original = index._feature

    def fail(value: Any) -> str:
        if value["trade_id"] == "b":
            raise RuntimeError("crash after first row")
        return original(value)

    monkeypatch.setattr(index, "_feature", fail)
    with pytest.raises(RuntimeError):
        index.scan(path, "features")
    assert index.db.execute("SELECT count(*) FROM features").fetchone()[0] == 0
    assert index.db.execute("SELECT count(*) FROM sources").fetchone()[0] == 0


def test_bounded_reads_and_oversized_partial_tail(
    indexed: Any,
    monkeypatch: Any,
) -> None:
    index, inputs = indexed
    path = inputs / "features"
    write(path, [feature(trade_id=str(i)) for i in range(500)])
    with path.open("ab") as stream:
        stream.write(b"x" * (MAX_LINE * 3))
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

    def guarded(target: Path, *args: Any, **kwargs: Any) -> Any:
        stream = original(target, *args, **kwargs)
        return Guard(stream) if target == path and args == ("rb",) else stream

    monkeypatch.setattr(Path, "open", guarded)
    scan = index.scan(path, "features")
    assert scan["pending_bytes"] == MAX_LINE * 3
    assert scan["oversized"] == 0
    assert sum(1 for _ in index.records()) == 500
    with path.open("ab") as stream:
        stream.write(b"\n")
    assert index.scan(path, "features")["oversized"] == 1


def test_watchdog_families_never_merged(indexed: Any, tmp_path: Path) -> None:
    index, inputs = indexed
    seed(index, inputs)
    standard = spec(tmp_path, name="standard")
    fast = spec(tmp_path, family="FAST", name="fast")
    append(standard, event())
    append(fast, event() | {"universe_tier": "FAST_WATCH_SHADOW"})
    for source in (standard, fast):
        index.scan(source.journal, "watchdog:" + source.key, source)
    contexts = next(index.records((standard, fast)))["watchdog"]
    assert [c["source_family"] for c in contexts] == ["STANDARD", "FAST"]
    assert contexts[1]["context_use"] == "EXPERIMENTAL_CONTEXT_ONLY"


def test_equivalent_timezone_normalized_join(indexed: Any) -> None:
    index, inputs = indexed
    seed(index, inputs, decision_timestamp="2026-11-21T08:00:00+03:00")
    assert next(index.records())["micro"]["status"] == "MATCHED"


@pytest.mark.parametrize(
    "entry",
    [
        "2026-11-21T04:59:59+00:00",
        "2026-12-08T11:00:01+00:00",
        "bad",
        "2026-12-08T10:01:00",
    ],
)
def test_invalid_timing_suppresses_returns_and_all_aggregates(
    indexed: Any,
    entry: str,
) -> None:
    index, inputs = indexed
    write(inputs / "features", [feature(), feature(trade_id="valid")])
    write(
        inputs / "cost",
        [
            trade(
                planned_at=T.isoformat(),
                entry_event_at=entry,
                net=999,
                taker_entry_price=100,
                taker_exit_price=101,
                risk_per_unit=1,
            ),
            trade(
                "valid",
                planned_at=T.isoformat(),
                net=-2,
                taker_entry_price=100,
                taker_exit_price=101,
                risk_per_unit=1,
            ),
        ],
    )
    index.scan(inputs / "features", "features")
    index.scan(inputs / "cost", "cost")
    rows = {r["trade_id"]: r for r in index.records()}
    assert rows["a"]["cost"]["timing"]["status"] == "INVALID"
    assert rows["a"]["cost"]["metrics"] is None
    assert rows["valid"]["cost"]["metrics"]["net_r_taker_taker"] == -2
    report = index.report()
    for stats in [
        report["priced"],
        report["by_direction"]["LONG"],
        report["by_terminal_day_utc"]["2026-12-08"],
        report["score_bands"]["75<=score<80"],
    ]:
        assert stats["count"] == 1
        assert stats["total_net_r"] == -2
        assert stats["mean_net_r"] == stats["median_net_r"] == -2
        assert stats["net_pf"] == 0
    assert report["gates"]["integrity_ok"] is False
    assert report["excluded_priced_reasons"] == {"INVALID_TIMING": 1}
    assert index.db.execute(
        "SELECT gross,fee,net,eligible FROM costs WHERE id='a'"
    ).fetchone() == (None, None, None, 0)


def test_existing_state_invalid_timing_revalidated(indexed: Any) -> None:
    index, inputs = indexed
    seed(index, inputs)
    payload = index.db.execute(
        "SELECT payload FROM cost_context WHERE id='a'"
    ).fetchone()[0]
    detail = json.loads(payload)
    detail["entry_event_at"] = "2026-11-21T04:59:59+00:00"
    index.db.execute(
        "UPDATE cost_context SET payload=? WHERE id='a'", (canonical(detail),)
    )
    index.db.execute("UPDATE attribution_meta SET version=1")
    index.db.commit()
    reopened = AttributionIndex(index.state)
    try:
        assert reopened.scan(inputs / "cost", "cost")["bytes_consumed"] == 0
        assert next(reopened.records())["cost"]["metrics"] is None
        assert reopened.report()["priced"]["count"] == 0
    finally:
        reopened.close()


@pytest.mark.parametrize("entry", [T.isoformat(), "2026-12-08T11:00:00+00:00"])
def test_valid_timing_boundaries_keep_metrics(indexed: Any, entry: str) -> None:
    index, inputs = indexed
    write(inputs / "cost", [trade(planned_at=T.isoformat(), entry_event_at=entry)])
    index.scan(inputs / "cost", "cost")
    row = next(index.records())["cost"]
    assert row["timing"]["status"] == "VALID"
    assert row["metrics"] == dict(
        gross_executable_r=1.1, fees_r=0.1, net_r_taker_taker=1
    )
    assert index.report()["priced"]["count"] == 1


def test_invalid_timing_fee_scenarios_excluded(indexed: Any) -> None:
    from decimal import Decimal

    from market_signal_assistant.qtr_micro_scalper.cost_aware_quality import (
        FeeScenario,
        scenario_stats,
    )

    index, inputs = indexed
    write(
        inputs / "cost",
        [
            trade(
                planned_at=T.isoformat(),
                entry_event_at="bad",
                taker_entry_price=100,
                taker_exit_price=101,
                risk_per_unit=1,
            )
        ],
    )
    index.scan(inputs / "cost", "cost")
    assert index.db.execute("SELECT count(*) FROM fee_inputs").fetchone()[0] == 0
    for source in ("RESEARCH_SCENARIO", "ACCOUNT_OBSERVED"):
        report = scenario_stats(
            index,
            FeeScenario(
                source, Decimal("0.0002"), Decimal("0.00055"), symbols=("BTCUSDT",)
            ),
        )
        assert report["priced"]["count"] == 0
        assert report["priced"]["total_net_r"] is None
        assert report["by_direction"]["LONG"]["count"] == 0
        assert report["by_terminal_day_utc"]["2026-12-08"]["count"] == 0


def test_upgrade_failure_rolls_back_metrics_and_version(
    indexed: Any,
    monkeypatch: Any,
) -> None:
    index, inputs = indexed
    write(inputs / "cost", [trade("a"), trade("b")])
    index.scan(inputs / "cost", "cost")
    for identity, payload in index.db.execute("SELECT id,payload FROM cost_context"):
        detail = json.loads(payload)
        detail["entry_event_at"] = "bad"
        index.db.execute(
            "UPDATE cost_context SET payload=? WHERE id=?",
            (canonical(detail), identity),
        )
    index.db.execute("UPDATE attribution_meta SET version=1")
    index.db.commit()
    cursors = index.db.execute("SELECT * FROM sources").fetchall()
    original = AttributionIndex._exclude_invalid_timing
    calls = 0

    def fail(self: Any, identity: str, decision: str, detail: Any) -> None:
        nonlocal calls
        original(self, identity, decision, detail)
        calls += 1
        if calls == 2:
            raise RuntimeError("interrupted upgrade")

    monkeypatch.setattr(AttributionIndex, "_exclude_invalid_timing", fail)
    with pytest.raises(RuntimeError, match="interrupted upgrade"):
        AttributionIndex(index.state)
    assert index.db.execute("SELECT version FROM attribution_meta").fetchone() == (1,)
    assert index.report()["priced"]["count"] == 2
    monkeypatch.setattr(AttributionIndex, "_exclude_invalid_timing", original)
    reopened = AttributionIndex(index.state)
    try:
        assert reopened.db.execute(
            "SELECT version FROM attribution_meta"
        ).fetchone() == (2,)
        assert reopened.report()["priced"]["count"] == 0
        assert reopened.db.execute("SELECT * FROM sources").fetchall() == cursors
        assert reopened.scan(inputs / "cost", "cost")["bytes_consumed"] == 0
    finally:
        reopened.close()
