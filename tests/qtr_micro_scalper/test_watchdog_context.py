from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from market_signal_assistant.qtr_micro_scalper.watchdog_context import (
    ContextLimits,
    WatchdogContextConsumer,
)
from market_signal_assistant.qtr_micro_scalper.watchdog_context_models import (
    SourceSpec,
    canonical,
)
from market_signal_assistant.qtr_micro_scalper.watchdog_context_shadow import (
    MicroDecision,
    WatchdogShadowAttributor,
)

T = datetime(2026, 11, 21, 5, tzinfo=UTC)
COMMIT = "a" * 40


def spec(root: Path, family: str = "STANDARD", name: str = "standard") -> SourceSpec:
    source = root / "sources" / name
    source.mkdir(parents=True)
    journal = source / "events" / "events.jsonl"
    journal.parent.mkdir()
    journal.touch()
    mode = source / "state" / "runtime-mode.json"
    mode.parent.mkdir()
    mode.write_text(canonical({"version": 1, "mode": "DETECTION_ONLY"}))
    if family == "FAST":
        manifest = {
            "version": 1,
            "mode": "FAST_WATCH_V2_SHADOW",
            "commit": COMMIT,
            "source": "bybit-public-linear-ws-kline.1-confirmed",
            "interval": "1m",
        }
    else:
        manifest = {
            "version": 1,
            "mode": "DETECTION_ONLY",
            "commit_sha": COMMIT,
            "branch": "test-release",
            "data_root": str(source),
            "dataset_id": name,
            "event_journal": "events/events.jsonl",
            "source_intervals": ["1m", "5m", "15m"],
        }
    provenance = source / "provenance.json"
    provenance.write_text(canonical(manifest))
    return SourceSpec(
        name,
        family,
        journal,
        provenance,
        hashlib.sha256(provenance.read_bytes()).hexdigest(),
        COMMIT,
        mode if family == "STANDARD" else None,
    )


def event(
    seconds: float = -1, symbol: str = "BTCUSDT", *, available: float | None = None
) -> dict[str, Any]:
    d = T + timedelta(seconds=seconds)
    a = T + timedelta(seconds=available) if available is not None else d
    o = min(a, d) - timedelta(seconds=10)
    return {
        "schema_version": 1,
        "event_id": f"watchdog:{symbol}:{d.strftime('%Y%m%dT%H%M%S.%fZ')}",
        "symbol": symbol,
        "event_time": o.isoformat(),
        "available_at": a.isoformat(),
        "detected_at": d.isoformat(),
        "anomaly_score": 80.0,
        "anomaly_types": ["COMPRESSION"],
        "state_before": "NORMAL",
        "state_after": "WATCH",
        "universe_tier": "STANDARD",
        "price_at_detection": 10.0,
        "features": [
            {
                "name": "price_change_1",
                "value": 0.01,
                "unit": "ratio",
                "observed_at": o.isoformat(),
                "available_at": a.isoformat(),
            }
        ],
    }


def append(source: SourceSpec, payload: dict[str, Any]) -> None:
    with source.journal.open("ab") as f:
        f.write(canonical(payload).encode() + b"\n")


def consumer(
    root: Path, source: SourceSpec, limits: ContextLimits | None = None
) -> WatchdogContextConsumer:
    result = WatchdogContextConsumer(root / "owned", (source,), limits=limits)
    assert result.error is None
    return result


def test_event_before_and_exact_boundary_visible_future_invisible(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path)
    c = consumer(tmp_path, source)
    for seconds in [-1, 0, 0.000001]:
        append(source, event(seconds))
    assert c.refresh(source.key)["status"] == "OK"
    value = c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)
    assert (
        value["watchdog_context_status"] == "VALID"
        and value["matched_event_count"] == 2
    )
    assert all(datetime.fromisoformat(e["detected_at"]) <= T for e in value["events"])
    assert (
        value["source_interval"] == "UNKNOWN" and value["freshness_status"] == "UNKNOWN"
    )


@pytest.mark.parametrize(
    "changes",
    [
        {
            "available_at": (T + timedelta(seconds=1)).isoformat(),
            "detected_at": (T + timedelta(seconds=2)).isoformat(),
        },
        {"detected_at": (T + timedelta(seconds=1)).isoformat()},
    ],
)
def test_available_or_detected_future_is_not_historical_context(
    tmp_path: Path, changes: dict[str, Any]
) -> None:
    source = spec(tmp_path)
    payload = event(-1)
    payload.update(changes)
    d = datetime.fromisoformat(payload["detected_at"])
    payload["event_id"] = f"watchdog:BTCUSDT:{d.strftime('%Y%m%dT%H%M%S.%fZ')}"
    append(source, payload)
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)[
            "matched_event_count"
        ]
        == 0
    )


def test_future_feature_rejects_whole_derived_score_not_just_feature(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path)
    payload = event()
    payload["features"][0]["available_at"] = (T + timedelta(seconds=1)).isoformat()
    append(source, payload)
    c = consumer(tmp_path, source)
    assert c.refresh(source.key)["status"] == "INVALID"
    assert c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["events"] == []


def test_historical_lookup_stable_after_future_and_out_of_order_arrivals(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path)
    append(source, event(-2))
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    before = c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)
    append(source, event(2))
    append(source, event(1))
    c.refresh(source.key)
    assert c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T) == before
    assert (
        c.lookup("ETHUSDT", attribution_mode="REPLAY_ONLY", as_of=T)[
            "matched_event_count"
        ]
        == 0
    )


def test_durable_canonical_dedup_and_restart(tmp_path: Path) -> None:
    source = spec(tmp_path)
    payload = event()
    append(source, payload)
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    offset = source.journal.stat().st_size
    c.close()
    with source.journal.open("ab") as f:
        f.write(json.dumps(dict(reversed(list(payload.items())))).encode() + b"\n")
    c = consumer(tmp_path, source)
    value = c.refresh(source.key)
    assert (
        value["duplicates"] == 1
        and value["processed"] == 1
        and value["offset"] > offset
    )
    with c.connection() as con:
        assert con.execute("SELECT COUNT(*) FROM dedup").fetchone()[0] == 1
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)[
            "matched_event_count"
        ]
        == 1
    )


def test_payload_conflict_quarantines_never_overwrites(tmp_path: Path) -> None:
    source = spec(tmp_path)
    payload = event()
    append(source, payload)
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    payload["anomaly_score"] = 99.0
    append(source, payload)
    assert c.refresh(source.key)["status"] == "CONFLICT"
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)[
            "watchdog_context_status"
        ]
        == "CONFLICT"
    )
    assert c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["events"] == []
    with c.connection() as con:
        assert con.execute("SELECT status FROM dedup").fetchone()[0] == "CONFLICT"
        assert con.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0] == 1
    c.close()
    c = consumer(tmp_path, source)
    assert c.refresh(source.key)["status"] == "OK"
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)[
            "watchdog_context_status"
        ]
        == "CONFLICT"
    )


def test_batch_cursor_resume_and_append_exactly_once(tmp_path: Path) -> None:
    source = spec(tmp_path)
    append(source, event(-2))
    append(source, event(-1))
    limits = ContextLimits(batch_rows=1)
    c = consumer(tmp_path, source, limits)
    first = c.refresh(source.key)
    assert first["processed"] == 1 and first["status"] == "UNAVAILABLE"
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["reason"]
        == "SOURCE_NOT_CAUGHT_UP"
    )
    c.close()
    c = consumer(tmp_path, source, limits)
    assert c.refresh(source.key)["processed"] == 1
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)[
            "matched_event_count"
        ]
        == 2
    )
    assert c.refresh(source.key)["processed"] == 0
    append(source, event(0))
    assert c.refresh(source.key)["valid"] == 1
    assert c.refresh(source.key)["processed"] == 0


def test_partial_tail_does_not_advance_cursor_or_repair_source(tmp_path: Path) -> None:
    source = spec(tmp_path)
    raw = canonical(event()).encode()
    source.journal.write_bytes(raw)
    c = consumer(tmp_path, source)
    before = source.journal.read_bytes()
    assert c.refresh(source.key)["reason"] == "PARTIAL_TAIL"
    assert source.journal.read_bytes() == before
    with c.connection() as con:
        assert con.execute("SELECT offset FROM sources").fetchone()[0] == 0
    with source.journal.open("ab") as f:
        f.write(b"\n")
    assert c.refresh(source.key)["valid"] == 1
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)[
            "matched_event_count"
        ]
        == 1
    )


@pytest.mark.parametrize("operation", ["replace", "truncate", "rewrite"])
def test_rotation_and_checkpoint_mutation_fail_closed(
    tmp_path: Path, operation: str
) -> None:
    source = spec(tmp_path)
    append(source, event())
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    raw = source.journal.read_bytes()
    if operation == "replace":
        source.journal.rename(source.journal.with_suffix(".old"))
        source.journal.write_bytes(raw)
    elif operation == "truncate":
        source.journal.write_bytes(b"")
    else:
        source.journal.write_bytes(raw.replace(b"80.0", b"81.0"))
    assert c.refresh(source.key)["status"] == "UNSUPPORTED"
    assert c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["events"] == []


@pytest.mark.parametrize(
    "mutation", ["schema", "timestamp", "observed", "duplicate_key", "oversized"]
)
def test_bad_evidence_never_claimed_valid(tmp_path: Path, mutation: str) -> None:
    source = spec(tmp_path)
    payload = event()
    if mutation == "schema":
        payload["schema_version"] = 999
    elif mutation == "timestamp":
        del payload["available_at"]
    elif mutation == "observed":
        payload["features"][0]["observed_at"] = (T + timedelta(days=1)).isoformat()
    if mutation == "duplicate_key":
        source.journal.write_bytes(b'{"schema_version":1,"schema_version":1}\n')
    elif mutation == "oversized":
        source.journal.write_bytes(b"x" * 65537 + b"\n")
    else:
        append(source, payload)
    c = consumer(tmp_path, source)
    assert c.refresh(source.key)["status"] == "INVALID"
    assert c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["events"] == []


def test_fast_and_standard_separate_even_same_event_id(tmp_path: Path) -> None:
    standard = spec(tmp_path)
    fast = spec(tmp_path, "FAST", "fast")
    for s in [standard, fast]:
        payload = event()
        if s.family == "FAST":
            payload["universe_tier"] = "FAST_WATCH_SHADOW"
        append(s, payload)
    c = WatchdogContextConsumer(tmp_path / "owned", (standard, fast))
    for s in [standard, fast]:
        assert c.refresh(s.key)["status"] == "OK"
    a = c.lookup(
        "BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T, source_key=standard.key
    )
    b = c.lookup(
        "BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T, source_key=fast.key
    )
    assert a["source_family"] == "STANDARD" and a["source_interval"] == "UNKNOWN"
    assert b["source_family"] == "FAST" and b["source_interval"] == "1m"
    assert b["context_use"] == "EXPERIMENTAL_CONTEXT_ONLY"
    assert a["source_identity"] != b["source_identity"]
    assert c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["events"] == []
    records = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY").attribute(
        MicroDecision("BTCUSDT", "LONG", T, "trade-1")
    )
    assert len(records) == 2 and all(r["written"] for r in records)
    assert {r["record"]["source_family"] for r in records} == {"STANDARD", "FAST"}


def test_missing_fast_is_unavailable_and_still_experimental(tmp_path: Path) -> None:
    source = spec(tmp_path, "FAST", "fast")
    source.journal.unlink()
    c = consumer(tmp_path, source)
    assert c.refresh(source.key)["status"] == "UNAVAILABLE"
    value = c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)
    assert value["context_use"] == "EXPERIMENTAL_CONTEXT_ONLY" and value["events"] == []


def test_provenance_mutation_and_wrong_mode_fail_closed(tmp_path: Path) -> None:
    source = spec(tmp_path)
    append(source, event())
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    source.provenance.write_text(source.provenance.read_text() + " ")
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)[
            "provenance_status"
        ]
        == "INVALID"
    )
    assert c.refresh(source.key)["status"] == "UNSUPPORTED"


def test_sqlite_corruption_and_version_never_recreated(tmp_path: Path) -> None:
    source = spec(tmp_path)
    c = consumer(tmp_path, source)
    path = c.state_root / "qtr_micro_watchdog_context_cursor.sqlite3"
    c.close()
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA user_version=999")
    before = path.read_bytes()
    broken = WatchdogContextConsumer(tmp_path / "owned", (source,))
    assert (
        broken.error is not None
        and broken.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["events"]
        == []
    )
    assert path.read_bytes() == before


def test_source_state_never_created_inside_watchdog_root(tmp_path: Path) -> None:
    source = spec(tmp_path)
    c = WatchdogContextConsumer(source.provenance.parent / "bad-state", (source,))
    assert c.error is not None and not (source.provenance.parent / "bad-state").exists()


def test_source_registry_and_limits_are_bound_on_restart(tmp_path: Path) -> None:
    source = spec(tmp_path)
    c = consumer(tmp_path, source)
    c.close()
    assert WatchdogContextConsumer(
        tmp_path / "owned", (source,), limits=ContextLimits(matched_events=4)
    ).error
    assert WatchdogContextConsumer(
        tmp_path / "owned", (replace(source, key="alias"),)
    ).error


def test_freshness_observes_age_and_does_not_fake_interval(tmp_path: Path) -> None:
    source = spec(tmp_path)
    append(source, event(-10))
    c = consumer(tmp_path, source, ContextLimits(standard_fresh_seconds=5))
    c.refresh(source.key)
    value = c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)
    assert (
        value["watchdog_context_status"] == "STALE"
        and value["source_pit_status"] == "VALID"
    )
    assert (
        value["source_interval"] == "UNKNOWN"
        and value["events"][0]["context_age_ms"] == 20000
    )


def test_bounded_sql_context_and_historical_floor(tmp_path: Path) -> None:
    source = spec(tmp_path)
    limits = ContextLimits(
        batch_rows=32,
        batch_bytes=65536,
        events_per_symbol=16,
        matched_events=4,
        retention_seconds=60,
        lookback_seconds=30,
    )
    with source.journal.open("ab") as f:
        for i in range(1200):
            f.write(canonical(event(i)).encode() + b"\n")
    c = consumer(tmp_path, source, limits)
    processed = 0
    for _ in range(100):
        batch = c.refresh(source.key)
        processed += batch["processed"]
        assert batch["processed"] <= 32
        if batch["status"] == "OK":
            break
    assert processed == 1200
    with c.connection() as con:
        assert con.execute("SELECT COUNT(*) FROM contexts").fetchone()[0] == 16
        assert con.execute("SELECT COUNT(*) FROM dedup").fetchone()[0] == 1200
    assert (
        c.lookup(
            "BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T + timedelta(seconds=1200)
        )["matched_event_count"]
        == 4
    )
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["reason"]
        == "HISTORY_NOT_RETAINED"
    )


def test_source_symbol_cap_fails_closed_without_unbounded_maps(tmp_path: Path) -> None:
    source = spec(tmp_path)
    append(source, event(-2, "AAAUSDT"))
    append(source, event(-1, "BBBUSDT"))
    c = consumer(tmp_path, source, ContextLimits(symbols_per_source=1))
    assert c.refresh(source.key)["status"] == "CAPACITY"
    assert c.lookup("AAAUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["events"] == []


def test_future_or_other_symbol_conflict_does_not_contaminate_historical_context(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path)
    append(source, event(-2))
    append(source, event(-1, "ETHUSDT"))
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    before = c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)
    future = event(2)
    append(source, future)
    future["anomaly_score"] = 99.0
    append(source, future)
    assert c.refresh(source.key)["status"] == "CONFLICT"
    assert c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T) == before
    assert (
        c.lookup(
            "BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T + timedelta(seconds=3)
        )["watchdog_context_status"]
        == "CONFLICT"
    )
    assert (
        c.lookup("ETHUSDT", attribution_mode="REPLAY_ONLY", as_of=T)[
            "watchdog_context_status"
        ]
        == "VALID"
    )


def test_future_sequence_cannot_hide_in_anomaly_score(tmp_path: Path) -> None:
    source = spec(tmp_path)
    payload = event()
    payload["sequence_context"] = [
        {
            "anomaly_type": "COMPRESSION",
            "detected_at": (T + timedelta(seconds=1)).isoformat(),
        }
    ]
    append(source, payload)
    c = consumer(tmp_path, source)
    assert c.refresh(source.key)["status"] == "INVALID"
    assert c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["events"] == []


def test_negative_cursor_fails_closed_without_source_reads(tmp_path: Path) -> None:
    source = spec(tmp_path)
    append(source, event())
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    with c.connection() as con:
        con.execute("UPDATE sources SET offset=-1")
    assert c.refresh(source.key)["status"] == "UNSUPPORTED"
    assert c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["events"] == []


def test_metadata_cannot_redirect_fast_context_to_another_journal(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path, "FAST", "fast")
    foreign = tmp_path / "foreign.jsonl"
    foreign.write_text("")
    with pytest.raises(ValueError, match="journal binding"):
        replace(source, journal=foreign).metadata()


def test_no_unbounded_source_read_calls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = spec(tmp_path)
    append(source, event())
    original = Path.open
    calls = []

    class Bounded:
        def __init__(self, wrapped: Any) -> None:
            self.wrapped = wrapped

        def __getattr__(self, name: str) -> Any:
            return getattr(self.wrapped, name)

        def __enter__(self) -> Any:
            return self

        def __exit__(self, *args: Any) -> None:
            self.wrapped.close()

        def read(self, size: int = -1) -> bytes:
            assert 0 < size <= 65537
            calls.append(size)
            return self.wrapped.read(size)

        def readline(self, size: int = -1) -> bytes:
            assert 0 < size <= 65537
            calls.append(size)
            return self.wrapped.readline(size)

    def guarded(path: Path, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
        stream = original(path, mode, *args, **kwargs)
        return (
            Bounded(stream)
            if mode == "rb" and source.provenance.parent in path.parents
            else stream
        )

    monkeypatch.setattr(Path, "open", guarded)
    c = consumer(tmp_path, source)
    assert c.refresh(source.key)["status"] == "OK"
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)[
            "matched_event_count"
        ]
        == 1
        and calls
    )


def test_lookup_rechecks_source_after_selecting_context(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = spec(tmp_path)
    append(source, event(-2))
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    original = SourceSpec.metadata
    calls = 0

    def changed(self: SourceSpec) -> dict[str, Any]:
        nonlocal calls
        result = original(self)
        calls += 1
        if calls == 2:
            append(source, event(-1))
        return result

    monkeypatch.setattr(SourceSpec, "metadata", changed)
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)["reason"]
        == "SOURCE_CHANGED_DURING_LOOKUP"
    )
    c.refresh(source.key)
    assert (
        c.lookup("BTCUSDT", attribution_mode="REPLAY_ONLY", as_of=T)[
            "matched_event_count"
        ]
        == 2
    )


def test_first_seen_durable_restart_and_replay_never_relabels_past(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path)
    append(source, event(-1))
    seen = T + timedelta(seconds=1)
    c = WatchdogContextConsumer(tmp_path / "owned", (source,), clock=lambda: seen)
    assert c.refresh(source.key)["status"] == "OK"
    before = c.lookup("BTCUSDT", as_of=T)
    assert before["events"] == [] and before["availability_to_micro"] == "NOT_AVAILABLE"
    assert before["attribution_mode"] == "REPLAY_ONLY"
    forward = c.lookup("BTCUSDT", as_of=seen)
    assert forward["attribution_mode"] == "FORWARD"
    assert forward["consumer_first_seen_at"] == seen.isoformat()
    assert forward["availability_to_micro"] == "AVAILABLE_BEFORE_DECISION"
    c.close()
    later = seen + timedelta(seconds=2)
    c = WatchdogContextConsumer(tmp_path / "owned", (source,), clock=lambda: later)
    append(source, event(-1))
    assert c.refresh(source.key)["duplicates"] == 1
    assert c.lookup("BTCUSDT", as_of=seen) == forward
    assert c.lookup("BTCUSDT", as_of=T) == before
    replay = c.lookup("BTCUSDT", as_of=T, attribution_mode="REPLAY_ONLY")
    assert replay["matched_event_count"] == 1
    assert (
        replay["attribution_mode"] == "REPLAY_ONLY"
        and replay["pit_status"] == "REPLAY_ONLY"
    )
    assert replay["availability_to_micro"] == "NOT_AVAILABLE"
    assert replay["events"][0]["consumer_first_seen_at"] == seen.isoformat()


def test_first_seen_exact_boundary_and_one_microsecond_before(tmp_path: Path) -> None:
    source = spec(tmp_path)
    append(source, event(-1))
    c = WatchdogContextConsumer(tmp_path / "owned", (source,), clock=lambda: T)
    c.refresh(source.key)
    assert c.lookup("BTCUSDT", as_of=T)["matched_event_count"] == 1
    assert c.lookup("BTCUSDT", as_of=T - timedelta(microseconds=1))["events"] == []


def test_future_decision_uses_only_previously_ingested_evidence(tmp_path: Path) -> None:
    source = spec(tmp_path)
    append(source, event(-2))
    clock = [T]
    c = WatchdogContextConsumer(tmp_path / "owned", (source,), clock=lambda: clock[0])
    c.refresh(source.key)
    at = T + timedelta(seconds=1)
    before = c.lookup("BTCUSDT", as_of=at)
    clock[0] = T + timedelta(seconds=2)
    append(source, event(-1))
    c.refresh(source.key)
    assert c.lookup("BTCUSDT", as_of=at) == before
    assert c.lookup("BTCUSDT", as_of=clock[0])["matched_event_count"] == 2


def test_unsealed_admission_crash_is_unavailable_not_backdated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = spec(tmp_path)
    append(source, event(-1))
    c = WatchdogContextConsumer(tmp_path / "owned", (source,), clock=lambda: T)

    def crashed(*args: Any) -> None:
        raise RuntimeError("crash after durable admission")

    monkeypatch.setattr(c, "_seal_pending", crashed)
    assert c.refresh(source.key)["status"] == "UNAVAILABLE"
    assert c.lookup("BTCUSDT", as_of=T)["reason"] == "FIRST_SEEN_NOT_DURABLE"
    c.close()
    later = T + timedelta(seconds=10)
    c = WatchdogContextConsumer(tmp_path / "owned", (source,), clock=lambda: later)
    assert c.refresh(source.key)["status"] == "OK"
    assert c.lookup("BTCUSDT", as_of=T)["events"] == []
    assert (
        c.lookup("BTCUSDT", as_of=later)["consumer_first_seen_at"] == later.isoformat()
    )


@pytest.mark.parametrize("delta", [-1, 1])
def test_existing_first_seen_cannot_be_mutated(tmp_path: Path, delta: int) -> None:
    source = spec(tmp_path)
    append(source, event(-1))
    c = WatchdogContextConsumer(tmp_path / "owned", (source,), clock=lambda: T)
    c.refresh(source.key)
    with c.connection() as db, pytest.raises(sqlite3.IntegrityError, match="immutable"):
        db.execute(
            "UPDATE dedup SET consumer_first_seen_at=?",
            ((T + timedelta(seconds=delta)).isoformat(),),
        )
    assert c.lookup("BTCUSDT", as_of=T)["consumer_first_seen_at"] == T.isoformat()


def test_consumer_clock_regression_fails_closed(tmp_path: Path) -> None:
    source = spec(tmp_path)
    append(source, event(-2))
    clock = [T]
    c = WatchdogContextConsumer(tmp_path / "owned", (source,), clock=lambda: clock[0])
    c.refresh(source.key)
    clock[0] = T - timedelta(microseconds=1)
    append(source, event(-1))
    assert c.refresh(source.key)["status"] == "UNSUPPORTED"
    assert c.lookup("BTCUSDT", as_of=T)["events"] == []


def test_source_detection_after_consumer_clock_is_invalid(tmp_path: Path) -> None:
    source = spec(tmp_path)
    append(source, event(1))
    c = WatchdogContextConsumer(tmp_path / "owned", (source,), clock=lambda: T)
    assert c.refresh(source.key)["status"] == "INVALID"
    assert c.lookup("BTCUSDT", as_of=T + timedelta(seconds=2))["events"] == []


def test_fast_wire_validated_independently_not_inferred_from_unified(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path, "FAST", "fast")
    payload = event()
    payload["universe_tier"] = "FAST_WATCH_SHADOW"
    payload["missing_data"] = ["open_interest", "funding"]
    payload["sequence_context"] = [
        {"anomaly_type": "COMPRESSION", "detected_at": payload["detected_at"]}
    ]
    append(source, payload)
    c = consumer(tmp_path, source)
    assert c.refresh(source.key)["status"] == "OK"
    value = c.lookup("BTCUSDT", as_of=T, attribution_mode="REPLAY_ONLY")
    assert value["events"][0]["tier"] == "FAST_WATCH_SHADOW"
    assert (
        value["context_use"] == "EXPERIMENTAL_CONTEXT_ONLY"
        and value["source_interval"] == "1m"
    )
    # Same version number is insufficient if the family contract differs.
    append(source, event(0))
    assert c.refresh(source.key)["status"] == "INVALID"
