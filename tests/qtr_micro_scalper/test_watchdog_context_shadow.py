from __future__ import annotations

import json
from dataclasses import asdict, replace
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from test_entry_telemetry import _long_analysis_with_verified_source, _short_analysis
from test_orchestrator import activate
from test_shadow_runtime import bar
from test_watchdog_context import T, append, consumer, event, spec

from market_signal_assistant.qtr_micro_scalper.orchestrator import ShadowOrchestrator
from market_signal_assistant.qtr_micro_scalper.shadow_journal import ShadowTradeJournal
from market_signal_assistant.qtr_micro_scalper.watchdog_context import (
    WatchdogContextConsumer,
)
from market_signal_assistant.qtr_micro_scalper.watchdog_context_models import canonical
from market_signal_assistant.qtr_micro_scalper.watchdog_context_shadow import (
    MicroDecision,
    WatchdogShadowAttributor,
)


def decision(identity: str = "micro-1") -> MicroDecision:
    return MicroDecision("BTCUSDT", "LONG", T, identity)


def test_immutable_journal_restart_and_duplicate_micro_idempotent(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path)
    append(source, event())
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    writer = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY")
    before = asdict(decision())
    first = writer.attribute(decision())
    assert first[0]["written"]
    raw = writer.path.read_bytes()
    assert json.loads(raw)["events"][0]["watchdog_anomaly_score"] == 80.0
    assert "total_score" not in json.loads(raw) and asdict(decision()) == before
    assert (
        writer.attribute(decision())[0]["written"] and writer.path.read_bytes() == raw
    )
    c.close()
    c = consumer(tmp_path, source)
    writer = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY")
    assert (
        writer.attribute(decision())[0]["written"] and writer.path.read_bytes() == raw
    )
    changed = replace(decision(), direction="SHORT")
    assert (
        not writer.attribute(changed)[0]["written"] and writer.path.read_bytes() == raw
    )


def test_crash_after_append_before_sql_commit_recovers_without_duplicate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = spec(tmp_path)
    append(source, event())
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    writer = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY")
    original = writer._recover
    calls = 0

    def fail_second(con: Any) -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated crash after append")
        original(con)

    monkeypatch.setattr(writer, "_recover", fail_second)
    assert not writer.attribute(decision())[0]["written"]
    raw = writer.path.read_bytes()
    assert len(raw.splitlines()) == 1
    c.close()
    c = consumer(tmp_path, source)
    writer = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY")
    assert writer.attribute(decision())[0]["written"]
    assert writer.path.read_bytes() == raw


def test_torn_output_never_repaired_or_appended(tmp_path: Path) -> None:
    source = spec(tmp_path)
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    writer = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY")
    assert writer.attribute(decision())[0]["written"]
    with writer.path.open("ab") as f:
        f.write(b'{"partial":')
    raw = writer.path.read_bytes()
    assert not writer.attribute(decision("micro-2"))[0]["written"]
    assert writer.path.read_bytes() == raw


def test_lookup_exception_records_unavailable_without_raising(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = spec(tmp_path)
    c = consumer(tmp_path, source)

    def broken(*args: Any, **kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("observer failed")

    monkeypatch.setattr(c, "lookup", broken)
    value = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY").attribute(
        decision()
    )
    assert (
        value[0]["written"]
        and value[0]["record"]["watchdog_context_status"] == "UNAVAILABLE"
    )
    assert value[0]["record"]["events"] == []


def test_consumer_cannot_overwrite_micro_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = spec(tmp_path)
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    original = c.lookup

    def injected(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return {
            **original(*args, **kwargs),
            "total_score": 999.0,
            "micro_direction": "SHORT",
            "micro_decision_at": "bad",
        }

    monkeypatch.setattr(c, "lookup", injected)
    result = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY").attribute(
        decision()
    )[0]["record"]
    assert (
        result["micro_direction"] == "LONG"
        and result["micro_decision_at"] == T.isoformat()
    )
    assert "total_score" not in result


def test_future_context_from_faulty_consumer_is_not_journalled_as_valid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = spec(tmp_path)
    c = consumer(tmp_path, source)

    def future(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return {
            "source_family": "STANDARD",
            "matched_event_count": 1,
            "events": [event(1)],
        }

    monkeypatch.setattr(c, "lookup", future)
    record = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY").attribute(
        decision()
    )[0]["record"]
    assert record["watchdog_context_status"] == "UNAVAILABLE" and record["events"] == []


def test_micro_cursor_partial_tail_resume_and_no_writes_to_input(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path)
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    micro = tmp_path / "micro" / "entry.jsonl"
    micro.parent.mkdir()
    payload = {
        "schema_version": 1,
        "trade_id": "micro-1",
        "symbol": "BTCUSDT",
        "direction": "LONG",
        "decision_timestamp": T.isoformat(),
    }
    raw = canonical(payload).encode()
    micro.write_bytes(raw)
    writer = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY")
    assert writer.run_batch(micro)["processed"] == 0 and micro.read_bytes() == raw
    with micro.open("ab") as f:
        f.write(b"\n")
    original = micro.read_bytes()
    assert writer.run_batch(micro)["processed"] == 1
    assert writer.run_batch(micro)["processed"] == 0 and micro.read_bytes() == original
    assert len(writer.path.read_bytes().splitlines()) == 1
    payload["trade_id"] = "micro-2"
    with micro.open("ab") as f:
        f.write(canonical(payload).encode() + b"\n")
    assert (
        writer.run_batch(micro)["processed"] == 1
        and len(writer.path.read_bytes().splitlines()) == 2
    )


@pytest.mark.parametrize("mode", ["FORWARD", "REPLAY_ONLY"])
@pytest.mark.parametrize("direction", ["LONG", "SHORT"])
@pytest.mark.parametrize("failure", [False, True])
def test_strategy_equivalence_full_trade_and_lifecycle(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    direction: str,
    failure: bool,
    mode: str,
) -> None:
    analysis = (
        _long_analysis_with_verified_source()
        if direction == "LONG"
        else _short_analysis()
    )
    off = ShadowOrchestrator(journal=ShadowTradeJournal(tmp_path / "off.jsonl"))
    on = ShadowOrchestrator(journal=ShadowTradeJournal(tmp_path / "on.jsonl"))
    for coordinator in [off, on]:
        activate(coordinator)
    baseline = off.analyze(analysis)
    observed = on.analyze(analysis)
    assert baseline.trade is not None and observed.trade is not None
    assert baseline.score == observed.score and asdict(baseline.trade) == asdict(
        observed.trade
    )
    source = spec(tmp_path)
    payload = event(-1, analysis.symbol)
    shift = analysis.generated_at - T
    for key in ["event_time", "available_at", "detected_at"]:
        payload[key] = (datetime.fromisoformat(payload[key]) + shift).isoformat()
    for feature in payload["features"]:
        for key in ["observed_at", "available_at"]:
            feature[key] = (datetime.fromisoformat(feature[key]) + shift).isoformat()
    detected = datetime.fromisoformat(payload["detected_at"])
    payload["event_id"] = (
        f"watchdog:{analysis.symbol}:{detected.strftime('%Y%m%dT%H%M%S.%fZ')}"
    )
    append(source, payload)
    c = WatchdogContextConsumer(
        tmp_path / "owned", (source,), clock=lambda: analysis.generated_at
    )
    c.refresh(source.key)
    if failure:

        def broken(*args: Any, **kwargs: Any) -> dict[str, Any]:
            raise RuntimeError("sidecar unavailable")

        monkeypatch.setattr(c, "lookup", broken)
    writer = WatchdogShadowAttributor(c, attribution_mode=mode)
    attributed = writer.attribute(
        MicroDecision(
            observed.trade.symbol,
            observed.trade.direction.value,
            observed.trade.planned_at,
            observed.trade.trade_id,
        )
    )
    assert attributed[0]["written"]
    assert attributed[0]["record"]["watchdog_context_status"] == (
        "UNAVAILABLE" if failure else "VALID"
    )
    assert asdict(baseline.trade) == asdict(observed.trade)
    # Identical inputs to the existing lifecycle remain identical with sidecar on/off.
    for i in range(1, 35):
        candle = bar(i, low=99.0, high=101.0, close=100.0)
        left = off.process_bars((candle,))
        right = on.process_bars((candle,))
        assert left == right


def test_corrupt_micro_cursor_does_not_request_an_unbounded_read(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path)
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    path = tmp_path / "micro" / "entry.jsonl"
    path.parent.mkdir()
    path.write_text("")
    writer = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY")
    assert writer.run_batch(path)["status"] == "OK"
    with c.connection() as con:
        con.execute("UPDATE input_state SET offset=-1")
    result = writer.run_batch(path)
    assert result["status"] == "UNAVAILABLE" and "cursor offset" in result["reason"]


def test_standalone_cli_end_to_end_after_micro_decision(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from market_signal_assistant.qtr_micro_scalper.watchdog_context_shadow import main

    source = spec(tmp_path)
    append(source, event())
    config = tmp_path / "sources.json"
    config.write_text(
        canonical(
            {
                "sources": [
                    {
                        "key": source.key,
                        "family": source.family,
                        "journal": str(source.journal),
                        "provenance": str(source.provenance),
                        "provenance_sha256": source.provenance_sha256,
                        "commit": source.commit,
                        "mode_file": str(source.mode_file),
                    }
                ]
            }
        )
    )
    micro = tmp_path / "micro" / "entry.jsonl"
    micro.parent.mkdir()
    micro.write_text(
        canonical(
            {
                "schema_version": 1,
                "trade_id": "cli-1",
                "symbol": "BTCUSDT",
                "direction": "LONG",
                "decision_timestamp": T.isoformat(),
                "total_score": 99.0,
            }
        )
        + "\n"
    )
    before = micro.read_bytes()
    assert (
        main(
            [
                "--attribution-mode",
                "REPLAY_ONLY",
                "--sources",
                str(config),
                "--state-root",
                str(tmp_path / "owned"),
                "--micro-journal",
                str(micro),
            ]
        )
        == 0
    )
    output = json.loads(capsys.readouterr().out)
    assert output["attribution"]["processed"] == 1 and micro.read_bytes() == before
    shadow = json.loads(
        (tmp_path / "owned" / "qtr_micro_watchdog_context_shadow.jsonl").read_text()
    )
    assert shadow["watchdog_context_status"] == "VALID" and "total_score" not in shadow


def test_output_write_failure_is_telemetry_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = spec(tmp_path)
    append(source, event())
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    original = Path.open

    def failed(path: Path, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
        if path.name == "qtr_micro_watchdog_context_shadow.jsonl" and mode == "ab":
            raise OSError("simulated disk full")
        return original(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", failed)
    before = asdict(decision())
    value = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY").attribute(
        decision()
    )[0]
    assert not value["written"] and "disk full" in value["reason"]
    assert before == asdict(decision())


def test_consumer_unavailable_does_not_become_runtime_dependency(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path)
    c = consumer(tmp_path, source)
    c.close()
    result = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY").attribute(
        decision()
    )
    assert (
        not result[0]["written"]
        and result[0]["watchdog_context_status"] == "UNAVAILABLE"
    )


def test_attribution_has_distinct_seen_written_and_replay_semantics(
    tmp_path: Path,
) -> None:
    source = spec(tmp_path)
    append(source, event(-1))
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    result = WatchdogShadowAttributor(c).attribute(decision())[0]
    assert result["written"]
    record = result["record"]
    assert (
        record["attribution_mode"] == "REPLAY_ONLY"
        and record["availability_to_micro"] == "NOT_AVAILABLE"
    )
    assert record["events"] == [] and record["schema_version"] == 2
    assert (
        "attribution_written_at" in record and record["consumer_first_seen_at"] is None
    )
    assert "consumed_at" in record


def test_replay_journal_cannot_be_reopened_as_forward(tmp_path: Path) -> None:
    source = spec(tmp_path)
    append(source, event(-1))
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    replay = WatchdogShadowAttributor(c, attribution_mode="REPLAY_ONLY")
    assert replay.attribute(decision())[0]["written"]
    before = replay.path.read_bytes()
    assert not WatchdogShadowAttributor(c).attribute(decision())[0]["written"]
    assert replay.path.read_bytes() == before


def test_faulty_forward_claim_after_first_seen_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = spec(tmp_path)
    append(source, event(-1))
    c = consumer(tmp_path, source)
    c.refresh(source.key)
    replay = c.lookup("BTCUSDT", as_of=T, attribution_mode="REPLAY_ONLY")
    replay.update(
        attribution_mode="FORWARD", availability_to_micro="AVAILABLE_BEFORE_DECISION"
    )
    monkeypatch.setattr(c, "lookup", lambda *args, **kwargs: replay)
    record = WatchdogShadowAttributor(c).attribute(decision())[0]["record"]
    assert record["attribution_mode"] == "REPLAY_ONLY" and record["events"] == []
    assert record["watchdog_context_status"] == "UNAVAILABLE"
