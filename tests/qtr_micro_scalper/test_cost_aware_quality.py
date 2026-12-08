"""Fee provenance, mathematical scenarios and diagnostic checkpoint boundaries."""

import json
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from market_signal_assistant.qtr_micro_scalper.cost_aware_analysis import Analyzer, main
from market_signal_assistant.qtr_micro_scalper.cost_aware_quality import (
    ENDPOINT,
    FeeScenario,
    account_scenario,
    checkpoint_line,
    quality_report,
)


def observation(path: Path, **extra: Any) -> Path:
    path.write_text(
        json.dumps(
            dict(
                fee_source="ACCOUNT_OBSERVED",
                source=ENDPOINT,
                category="linear",
                observed_at_utc="2026-12-01T00:00:00+00:00",
                symbols=["BTCUSDT"],
                maker_rate="0.0001",
                taker_rate="0.0004",
            )
            | extra
        )
    )
    return path


def row(i: int, sign: int = 1) -> dict[str, Any]:
    return dict(
        schema_version=1,
        experiment="COST_AWARE_EXECUTION_SHADOW_V1",
        attribution_mode="FORWARD",
        trade_id=str(i),
        symbol="BTCUSDT",
        direction="LONG" if sign == 1 else "SHORT",
        planned_at="2026-12-01T00:00:00+00:00",
        terminal_event_at="2026-12-01T01:00:00+00:00",
        entry_event_at="2026-12-01T00:01:00+00:00",
        terminal_event_type="TIME_EXIT",
        pricing_status="PRICED",
        entry_pricing_status="PRICED",
        exit_pricing_status="PRICED",
        taker_entry_price=100,
        taker_exit_price=102,
        risk_per_unit=2,
        gross_executable_r=sign,
        fees_r=0.05555,
        net_r_taker_taker=sign - 0.05555,
        entry_quote=dict(quote_age_ms=i + 1, spread_bps=(i + 1) / 10),
        exit_quote=dict(quote_age_ms=2 * (i + 1), spread_bps=(i + 1) / 5),
    )


def ingest(tmp_path: Path, rows: list[dict[str, Any]]) -> tuple[Analyzer, Path]:
    source = tmp_path / "cost.jsonl"
    source.write_text("".join(json.dumps(r) + "\n" for r in rows))
    a = Analyzer(tmp_path / "state.sqlite3")
    a.ingest(source, "cost")
    return a, source


def test_exact_fee_math_both_sources_and_provenance(tmp_path: Path) -> None:
    a, source = ingest(tmp_path, [row(0), row(1, -1)])
    raw = source.read_bytes()
    obs = observation(tmp_path / "fees.json")
    try:
        r = quality_report(a, "ACCOUNT_OBSERVED", obs)
        research = r["fee_scenarios"]["RESEARCH_SCENARIO"]
        actual = r["fee_scenarios"]["ACCOUNT_OBSERVED"]
        for scenario, fee in ((research, 0.1111), (actual, 0.0808)):
            assert scenario["priced"]["fees_r"] == fee
            assert scenario["priced"]["total_net_r"] == pytest.approx(-fee)
            per_trade = fee / 2
            assert scenario["priced"]["net_pf"] == pytest.approx(
                (1 - per_trade) / (1 + per_trade)
            )
        p = actual["provenance"]
        assert p["source"] == ENDPOINT and p["observed_at_utc"]
        assert len(p["evidence_sha256"]) == 64
        assert p["symbols"] == ("BTCUSDT",)
        assert research["provenance"]["observed_at_utc"] is None
        assert actual["comparison_to_research"] == dict(
            maker_equal=False,
            taker_equal=False,
            maker_delta_rate="-0.00010",
            taker_delta_rate="-0.00015",
        )
        assert r["quality_dashboard"]["selected_net_tt"] == actual["priced"]
        assert a.ingest(source, "cost")["bytes_consumed"] == 0
        assert quality_report(a, "RESEARCH_SCENARIO", obs)["priced"] == r["priced"]
        assert source.read_bytes() == raw
    finally:
        a.close()


def test_decimal_fee_exact() -> None:
    scenario = FeeScenario("RESEARCH_SCENARIO", Decimal(".0002"), Decimal(".00055"))
    assert scenario.fee("100", "102", "2", "BTCUSDT") == 0.05555


@pytest.mark.parametrize("count", [0, 3, 29, 30, 99, 100, 299, 300, 301])
@pytest.mark.parametrize("sign", [1, -1])
def test_boundaries_never_promote_profit(count: int, sign: int, tmp_path: Path) -> None:
    a, _ = ingest(tmp_path, [row(i, sign) for i in range(count)])
    try:
        r = quality_report(a)
        q = r["quality_dashboard"]
        expected = (
            "INSUFFICIENT_SAMPLE"
            if count < 30
            else "TELEMETRY_CHECKPOINT"
            if count < 100
            else "EXPLORATORY_CHECKPOINT"
            if count < 300
            else "DECISION_REVIEW_REQUIRED"
        )
        assert q["status"] == expected
        for t in (30, 100, 300):
            assert q["checkpoints"][str(t)] == dict(
                reached=count >= t, remaining=max(0, t - count)
            )
        assert q["decision_criteria_evaluable"] == (count >= 300)
        assert not q["demo_discussion_ready"]
        assert checkpoint_line(r).startswith(expected)
    finally:
        a.close()


def test_percentiles_coverage_and_integrity(tmp_path: Path) -> None:
    rows = [row(i) for i in range(20)]
    rows += [
        row(20)
        | dict(
            pricing_status="UNPRICED_MISSING_ENTRY",
            entry_event_at=None,
            terminal_event_type="EXPIRED",
        )
    ]
    a, source = ingest(tmp_path, rows + [rows[0], row(0, -1)])
    try:
        with source.open("a") as stream:
            stream.write("bad\n")
        a.ingest(source, "cost")
        q = quality_report(a)["quality_dashboard"]
        assert q["quote_percentiles"]["entry_age"] == dict(p50=10, p95=19)
        assert q["quote_percentiles"]["exit_spread"] == dict(p50=2, p95=3.8)
        assert q["priced_terminal_coverage_pct"] == pytest.approx(2000 / 21)
        assert q["quote_coverage_pct"] == dict(entry=100, exit=100)
        assert q["integrity_counts"] == dict(
            duplicates=1, conflicts=1, malformed=1, oversized=0
        )
        assert not q["decision_criteria_evaluable"]
    finally:
        a.close()


@pytest.mark.parametrize(
    "extra",
    [
        dict(api_key="SENTINEL_SECRET", api_secret="SENTINEL_SECRET"),
        dict(taker_rate="SENTINEL_SECRET"),
        dict(source="https://evil.invalid"),
        dict(observed_at_utc="2099-01-01T00:00:00+00:00"),
        dict(taker_rate="NaN"),
        dict(category="spot"),
        dict(symbols=[]),
    ],
)
def test_invalid_observation_never_leaks(extra: dict[str, Any], tmp_path: Path) -> None:
    obs = observation(tmp_path / "fees.json", **extra)
    with pytest.raises(ValueError) as error:
        account_scenario(obs)
    assert "SENTINEL_SECRET" not in str(error.value)
    a, _ = ingest(tmp_path, [row(0)])
    try:
        r = quality_report(a, "ACCOUNT_OBSERVED", obs)
        assert r["fee_scenarios"]["ACCOUNT_OBSERVED"]["status"] == "UNKNOWN"
        assert "SENTINEL_SECRET" not in json.dumps(r)
        assert r["quality_dashboard"]["selected_fee_status"] == "UNKNOWN_OR_INCOMPLETE"
    finally:
        a.close()


def test_account_unknown_and_symbol_coverage(tmp_path: Path) -> None:
    a, _ = ingest(tmp_path, [row(0) | dict(symbol="ETHUSDT")])
    try:
        assert (
            quality_report(a, "ACCOUNT_OBSERVED")["fee_scenarios"]["ACCOUNT_OBSERVED"][
                "status"
            ]
            == "UNKNOWN"
        )
        r = quality_report(a, "ACCOUNT_OBSERVED", observation(tmp_path / "fees.json"))
        assert r["quality_dashboard"]["selected_fee_priced_count"] == 0
        assert not r["quality_dashboard"]["decision_criteria_evaluable"]
    finally:
        a.close()


def test_old_index_or_missing_basis_is_explicitly_incomplete(tmp_path: Path) -> None:
    value = row(0)
    del value["risk_per_unit"]
    a, _ = ingest(tmp_path, [value])
    try:
        r = quality_report(a)
        assert r["priced"]["count"] == 1
        assert r["quality_dashboard"]["selected_fee_status"] == "UNKNOWN_OR_INCOMPLETE"
        assert r["quality_dashboard"]["selected_net_tt"]["total_net_r"] is None
    finally:
        a.close()


def test_checkpoint_cli_and_error_exit_zero(
    tmp_path: Path, monkeypatch: Any, capsys: Any
) -> None:
    a, source = ingest(tmp_path, [row(0)])
    a.close()
    args = [
        "analyzer",
        str(source),
        "--state",
        str(tmp_path / "other" / "state"),
        "--checkpoint",
    ]
    monkeypatch.setattr(sys, "argv", args)
    main()
    assert (
        capsys.readouterr().out == "UNKNOWN analyzer_error decision_evaluable=false\n"
    )
    (tmp_path / "other").mkdir()
    main()
    output = capsys.readouterr().out
    assert output.startswith("INSUFFICIENT_SAMPLE priced=1 next=30")
    assert output.count("\n") == 1
