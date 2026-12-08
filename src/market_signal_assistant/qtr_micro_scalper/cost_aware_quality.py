"""Offline fee scenarios and sample checkpoints; no credentials or network access."""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from .cost_aware_analysis import Analyzer, timestamp

ENDPOINT = "https://api.bybit.com/v5/account/fee-rate"
RESEARCH_MAKER = Decimal("0.00020")
RESEARCH_TAKER = Decimal("0.00055")


@dataclass(frozen=True)
class FeeScenario:
    source: str
    maker: Decimal
    taker: Decimal
    observed_at: str | None = None
    symbols: tuple[str, ...] = ()
    evidence_sha256: str | None = None

    def provenance(self) -> dict[str, Any]:
        return dict(
            fee_source=self.source,
            maker_rate=str(self.maker),
            taker_rate=str(self.taker),
            observed_at_utc=self.observed_at,
            source=ENDPOINT
            if self.source == "ACCOUNT_OBSERVED"
            else "COST_AWARE_EXECUTION_SHADOW_V1 research defaults",
            category="linear",
            symbols=self.symbols,
            evidence_sha256=self.evidence_sha256,
            application="retrospective constant-fee scenario; not historical billing",
        )

    def fee(self, entry: str, exit_price: str, risk: str, symbol: str) -> float | None:
        if self.source == "ACCOUNT_OBSERVED" and symbol not in self.symbols:
            return None
        # Decimal arithmetic on persisted decimal representations, one base unit.
        return float(
            (Decimal(entry) + Decimal(exit_price)) * self.taker / Decimal(risk)
        )


def account_scenario(path: Path) -> FeeScenario:
    """Accept only a small, credential-free observation, never arbitrary API dumps."""
    try:
        with path.open("rb") as stream:
            raw = stream.read(16385)
        if len(raw) > 16384:
            raise ValueError
        value = json.loads(raw)
        if not isinstance(value, dict) or set(value) != {
            "fee_source",
            "source",
            "category",
            "observed_at_utc",
            "symbols",
            "maker_rate",
            "taker_rate",
        }:
            raise ValueError
        if (
            value["fee_source"] != "ACCOUNT_OBSERVED"
            or value["source"] != ENDPOINT
            or value["category"] != "linear"
        ):
            raise ValueError
        observed = timestamp(value["observed_at_utc"])
        if datetime.fromisoformat(observed) > datetime.now(UTC):
            raise ValueError
        symbols = value["symbols"]
        if (
            not isinstance(symbols, list)
            or not symbols
            or len(symbols) > 100
            or any(
                not isinstance(s, str)
                or not s.isascii()
                or not s.isalnum()
                or not s.isupper()
                or len(s) > 30
                for s in symbols
            )
        ):
            raise ValueError
        if any(
            not isinstance(value[k], str) or len(value[k]) > 64
            for k in ("maker_rate", "taker_rate")
        ):
            raise ValueError
        rates = [Decimal(value[k]) for k in ("maker_rate", "taker_rate")]
        if any(not r.is_finite() or not -1 < r < 1 for r in rates):
            raise ValueError
        return FeeScenario(
            "ACCOUNT_OBSERVED",
            rates[0],
            rates[1],
            observed,
            tuple(symbols),
            hashlib.sha256(raw).hexdigest(),
        )
    except (OSError, ValueError, TypeError, ArithmeticError, KeyError):
        raise ValueError("invalid or unavailable account fee observation") from None


def scenario_stats(analyzer: Analyzer, scenario: FeeScenario) -> dict[str, Any]:
    db = analyzer.db
    db.create_function("scenario_fee", 4, scenario.fee, deterministic=True)
    db.execute("DROP VIEW IF EXISTS temp.scenario_costs")
    db.execute("""
        CREATE TEMP VIEW scenario_costs AS
        SELECT *, gross-fee AS net FROM (
            SELECT c.id,c.direction,c.day,c.gross,
                   scenario_fee(f.entry,f.exit,f.risk,c.symbol) AS fee,
                   c.eligible
            FROM costs c JOIN fee_inputs f ON c.id=f.id WHERE c.eligible=1
        ) WHERE fee IS NOT NULL
    """)
    return dict(
        status="AVAILABLE",
        provenance=scenario.provenance(),
        priced=analyzer._stats(table="scenario_costs"),
        by_direction={
            d: analyzer._stats(
                "eligible=1 AND direction=?", (d,), table="scenario_costs"
            )
            for d in ("LONG", "SHORT")
        },
        by_terminal_day_utc={
            d: analyzer._stats("eligible=1 AND day=?", (d,), table="scenario_costs")
            for (d,) in db.execute("SELECT DISTINCT day FROM costs ORDER BY day")
        },
    )


def percentile(analyzer: Analyzer, field: str, p: float) -> float | None:
    # Nearest rank, bounded Python memory; SQLite sorts on disk.
    n = analyzer.db.execute(
        f"SELECT count({field}) FROM costs WHERE eligible=1"
    ).fetchone()[0]
    if not n:
        return None
    return float(
        analyzer.db.execute(
            f"SELECT {field} FROM costs WHERE eligible=1 AND {field} IS NOT NULL "
            f"ORDER BY {field} LIMIT 1 OFFSET ?",
            (max(0, math.ceil(p * n) - 1),),
        ).fetchone()[0]
    )


def quality_report(
    analyzer: Analyzer,
    fee_source: str = "RESEARCH_SCENARIO",
    account_fees: Path | None = None,
) -> dict[str, Any]:
    if fee_source not in ("RESEARCH_SCENARIO", "ACCOUNT_OBSERVED"):
        raise ValueError("unsupported fee source")
    report = analyzer.report()
    n = report["priced"]["count"]
    research = FeeScenario("RESEARCH_SCENARIO", RESEARCH_MAKER, RESEARCH_TAKER)
    scenarios = {"RESEARCH_SCENARIO": scenario_stats(analyzer, research)}
    account: dict[str, Any] = dict(status="UNKNOWN", reason="NO_ACCOUNT_OBSERVATION")
    if account_fees:
        try:
            observed = account_scenario(account_fees)
            account = scenario_stats(analyzer, observed)
            account["comparison_to_research"] = dict(
                maker_equal=observed.maker == RESEARCH_MAKER,
                taker_equal=observed.taker == RESEARCH_TAKER,
                maker_delta_rate=str(observed.maker - RESEARCH_MAKER),
                taker_delta_rate=str(observed.taker - RESEARCH_TAKER),
            )
        except ValueError:
            account = dict(
                status="UNKNOWN", reason="INVALID_OR_UNAVAILABLE_OBSERVATION"
            )
    scenarios["ACCOUNT_OBSERVED"] = account
    selected = scenarios[fee_source]
    covered = selected.get("priced", {}).get("count", 0)
    selected_ok = selected["status"] == "AVAILABLE" and covered == n
    stage = (
        "INSUFFICIENT_SAMPLE"
        if n < 30
        else "TELEMETRY_CHECKPOINT"
        if n < 100
        else "EXPLORATORY_CHECKPOINT"
        if n < 300
        else "DECISION_REVIEW_REQUIRED"
    )
    total = report["total_unique_terminals"]
    report["fee_source"] = fee_source
    report["fee_scenarios"] = scenarios
    report["raw_priced_metrics_source"] = "UNCHANGED_PRODUCER_RECORDS"
    report["quality_dashboard"] = dict(
        status=stage,
        priced_count=n,
        checkpoints={
            str(t): dict(reached=n >= t, remaining=max(0, t - n))
            for t in (30, 100, 300)
        },
        priced_terminal_coverage_pct=100 * n / total if total else None,
        quote_coverage_pct={
            side: 100
            * analyzer.db.execute(
                "SELECT count(*) FROM costs WHERE eligible=1 "
                f"AND {side}_status='PRICED'"
            ).fetchone()[0]
            / n
            if n
            else None
            for side in ("entry", "exit")
        },
        integrity_counts={
            key: sum(v[key] for v in report["sources"].values())
            for key in ("duplicates", "malformed", "oversized", "conflicts")
        },
        excluded_priced_count=sum(report["excluded_priced_reasons"].values()),
        quote_percentile_method="nearest rank, eligible PRICED, separate entry/exit",
        quote_percentiles={
            field: dict(
                p50=percentile(analyzer, field, 0.5),
                p95=percentile(analyzer, field, 0.95),
            )
            for field in ("entry_age", "exit_age", "entry_spread", "exit_spread")
        },
        long_short_counts={d: s["count"] for d, s in report["by_direction"].items()},
        selected_fee_status="COMPLETE" if selected_ok else "UNKNOWN_OR_INCOMPLETE",
        selected_fee_priced_count=covered,
        selected_net_tt=selected.get("priced"),
        decision_criteria_evaluable=bool(
            n >= 300 and selected_ok and report["gates"]["integrity_ok"]
        ),
        time_direction_stability="NOT_ASSESSED",
        demo_discussion_ready=False,
    )
    # Historical raw economic booleans remain diagnostics; scenario is explicit.
    report["gates"]["profitability_conclusion"] = "NOT_ASSESSED"
    return report


def checkpoint_line(report: dict[str, Any]) -> str:
    q = report["quality_dashboard"]
    return (
        f"{q['status']} priced={q['priced_count']} "
        f"next={next((t for t in (30, 100, 300) if q['priced_count'] < t), 'REVIEW')} "
        f"fee_source={report['fee_source']} fee_status={q['selected_fee_status']} "
        f"integrity_ok={str(report['gates']['integrity_ok']).lower()} "
        f"decision_evaluable={str(q['decision_criteria_evaluable']).lower()}"
    )
