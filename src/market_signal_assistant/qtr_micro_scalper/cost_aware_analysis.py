"""Offline incremental forward analysis. Never import or open the runtime writer."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sqlite3
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, BinaryIO, TypeGuard

MAX_LINE = 65536
METRICS = ("gross_executable_r", "fees_r", "net_r_taker_taker")


def number(value: Any) -> TypeGuard[float]:
    return type(value) in (int, float) and math.isfinite(value)


def timestamp(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("missing timestamp")
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError("naive timestamp")
    return dt.astimezone(UTC).isoformat()


def anchors(stream: BinaryIO, offset: int) -> tuple[str, str]:
    stream.seek(0)
    head = hashlib.sha256(stream.read(min(offset, 4096))).hexdigest()
    stream.seek(max(0, offset - 4096))
    tail = hashlib.sha256(stream.read(min(offset, 4096))).hexdigest()
    return head, tail


class Analyzer:
    """Disk-backed exact dedup/median; RAM does not scale with journal rows.

    State is disposable and must be separate from every producer-owned file.
    Source identity, size and checkpoint anchors enforce append-only recovery.
    Interior rewrites outside anchors are outside that append-only contract.
    """

    def __init__(self, state: Path) -> None:
        self.state = state.resolve()
        self.db = sqlite3.connect(state)
        application = self.db.execute("PRAGMA application_id").fetchone()[0]
        tables = self.db.execute("SELECT count(*) FROM sqlite_master").fetchone()[0]
        if tables and application != 1363235393:
            self.db.close()
            raise ValueError("not an analyzer database; refusing to modify it")
        self.db.execute("PRAGMA cache_size=-2048")
        self.db.execute("PRAGMA temp_store=FILE")
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        if version not in (0, 1):
            raise ValueError("unsupported analyzer state; use a new state file")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS fee_inputs (
                id TEXT PRIMARY KEY, entry TEXT, exit TEXT, risk TEXT);
            CREATE TABLE IF NOT EXISTS sources (
                kind TEXT PRIMARY KEY, path TEXT, device INTEGER, inode INTEGER,
                offset INTEGER, head TEXT, tail TEXT, malformed INTEGER,
                oversized INTEGER, duplicates INTEGER, conflicts INTEGER);
            CREATE TABLE IF NOT EXISTS costs (
                id TEXT PRIMARY KEY, digest TEXT, symbol TEXT, direction TEXT,
                planned TEXT, day TEXT, status TEXT, terminal TEXT, no_entry INTEGER,
                eligible INTEGER, invalid TEXT, gross REAL, fee REAL, net REAL,
                entry_status TEXT, exit_status TEXT,
                entry_age REAL, exit_age REAL, entry_spread REAL, exit_spread REAL,
                maker TEXT, maker_complete INTEGER, l1 INTEGER, partial INTEGER,
                config TEXT);
            CREATE TABLE IF NOT EXISTS features (
                id TEXT PRIMARY KEY, symbol TEXT, direction TEXT, planned TEXT,
                score REAL, ambiguous INTEGER DEFAULT 0);
            PRAGMA user_version=1;
            PRAGMA application_id=1363235393;
        """)

    def close(self) -> None:
        self.db.close()

    def ingest(self, path: Path, kind: str) -> dict[str, int]:
        if kind not in ("cost", "features"):
            raise ValueError("unknown source kind")
        path = path.resolve()
        if path == self.state or os.path.samefile(path, self.state):
            raise ValueError("state must not alias an input")
        handler: Callable[[dict[str, Any]], str] = (
            self._cost if kind == "cost" else self._feature
        )
        counters = dict(malformed=0, oversized=0, duplicates=0, conflicts=0)
        with path.open("rb") as stream, self.db:
            st = os.fstat(stream.fileno())
            row = self.db.execute(
                "SELECT path,device,inode,offset,head,tail FROM sources WHERE kind=?",
                (kind,),
            ).fetchone()
            offset = 0
            if row:
                if (str(path), st.st_dev, st.st_ino) != row[:3]:
                    raise ValueError("source replaced or path changed")
                offset = row[3]
                if st.st_size < offset or anchors(stream, offset) != row[4:]:
                    raise ValueError("source truncated or checkpoint mutated")
            start = offset
            stream.seek(offset)
            # Freeze EOF: concurrent appends are left for the next invocation.
            while stream.tell() < st.st_size:
                begin = stream.tell()
                raw = stream.readline(min(MAX_LINE + 1, st.st_size - begin))
                oversized = len(raw) > MAX_LINE
                while oversized and not raw.endswith(b"\n"):
                    remaining = st.st_size - stream.tell()
                    if not remaining:
                        break
                    raw = stream.readline(min(MAX_LINE + 1, remaining))
                if not raw.endswith(b"\n"):
                    break  # Keep the entire partial row pending, even if oversized.
                offset = stream.tell()
                if oversized:
                    counters["oversized"] += 1
                    continue
                try:
                    value = json.loads(raw)
                    if not isinstance(value, dict):
                        raise ValueError("row is not an object")
                    result = handler(value)
                    if result:
                        counters[result] += 1
                except (ValueError, TypeError, OverflowError):
                    counters["malformed"] += 1
            head, tail = anchors(stream, offset)
            self.db.execute(
                "INSERT INTO sources VALUES (?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(kind) DO UPDATE SET offset=excluded.offset,"
                "head=excluded.head,tail=excluded.tail,"
                "malformed=malformed+excluded.malformed,"
                "oversized=oversized+excluded.oversized,"
                "duplicates=duplicates+excluded.duplicates,"
                "conflicts=conflicts+excluded.conflicts",
                (
                    kind,
                    str(path),
                    st.st_dev,
                    st.st_ino,
                    offset,
                    head,
                    tail,
                    *counters.values(),
                ),
            )
        return {
            "bytes_consumed": offset - start,
            "pending_bytes": st.st_size - offset,
            "snapshot_bytes": st.st_size,
            **counters,
        }

    @staticmethod
    def _identity(v: dict[str, Any]) -> str:
        identity = v.get("trade_id")
        if not isinstance(identity, str) or not 1 <= len(identity) <= 256:
            raise ValueError("invalid trade_id")
        return identity

    def _feature(self, v: dict[str, Any]) -> str:
        identity = self._identity(v)
        score = v.get("total_score")
        if not number(score):
            raise ValueError("invalid score")
        fields = (
            v.get("symbol"),
            v.get("direction"),
            timestamp(v.get("decision_timestamp")),
            score,
        )
        old = self.db.execute(
            "SELECT symbol,direction,planned,score FROM features WHERE id=?",
            (identity,),
        ).fetchone()
        if old is not None:
            if old != fields:
                self.db.execute(
                    "UPDATE features SET ambiguous=1 WHERE id=?", (identity,)
                )
                return "conflicts"
            return "duplicates"
        self.db.execute(
            "INSERT INTO features VALUES (?,?,?,?,?,0)", (identity, *fields)
        )
        return ""

    def _cost(self, v: dict[str, Any]) -> str:
        identity = self._identity(v)
        if (
            v.get("schema_version") != 1
            or v.get("experiment") != "COST_AWARE_EXECUTION_SHADOW_V1"
            or v.get("attribution_mode") != "FORWARD"
        ):
            raise ValueError("unsupported schema or non-forward record")
        digest = hashlib.sha256(
            json.dumps(
                v, sort_keys=True, allow_nan=False, separators=(",", ":")
            ).encode()
        ).hexdigest()
        old = self.db.execute(
            "SELECT digest FROM costs WHERE id=?", (identity,)
        ).fetchone()
        if old:
            return "duplicates" if old[0] == digest else "conflicts"
        direction = v.get("direction")
        if direction not in ("LONG", "SHORT"):
            raise ValueError("invalid direction")
        planned = timestamp(v.get("planned_at"))
        day = timestamp(v.get("terminal_event_at"))[:10]
        status = str(v.get("pricing_status", "MISSING"))
        terminal = str(v.get("terminal_event_type", "MISSING"))
        no_entry = v.get("entry_event_at") is None
        metrics: list[Any] = [v.get(key) for key in METRICS]
        valid = all(number(x) for x in metrics)
        invalid = ""
        eligible = status == "PRICED"
        if eligible and (not valid or metrics[1] < 0):
            invalid = "INVALID_PRICED_METRICS"
        elif eligible and not math.isclose(
            metrics[0] - metrics[1], metrics[2], rel_tol=1e-8, abs_tol=1e-10
        ):
            invalid = "NET_ARITHMETIC_MISMATCH"
        elif eligible and (
            no_entry
            or terminal
            not in ("TIME_EXIT", "STOPPED", "TP2_REACHED", "INVALIDATED", "STOP", "TP2")
            or v.get("entry_pricing_status") != "PRICED"
            or v.get("exit_pricing_status") != "PRICED"
        ):
            invalid = "INVALID_PRICED_TERMINAL_OR_COVERAGE"
        eligible = eligible and not invalid
        quotes: list[float | None] = []
        for field in ("quote_age_ms", "spread_bps"):
            for side in ("entry", "exit"):
                quote = v.get(side + "_quote")
                value = quote.get(field) if isinstance(quote, dict) else None
                quotes.append(value if number(value) and value >= 0 else None)
        values = (
            identity,
            digest,
            v.get("symbol"),
            direction,
            planned,
            day,
            status,
            terminal,
            no_entry,
            eligible,
            invalid,
            *(metrics if eligible else [None] * 3),
            str(v.get("entry_pricing_status", "MISSING")),
            str(v.get("exit_pricing_status", "MISSING")),
            *quotes,
            str(v.get("maker_feasibility", "MISSING")),
            v.get("maker_window_complete") is True,
            v.get("one_unit_supported_by_l1") is True,
            v.get("champion_partial_exits_ignored") is True,
            str(v.get("config_hash", "MISSING")),
        )
        self.db.execute(
            "INSERT INTO costs VALUES (" + ",".join("?" for _ in values) + ")", values
        )
        basis = [
            v.get(k) for k in ("taker_entry_price", "taker_exit_price", "risk_per_unit")
        ]
        if eligible and all(number(x) and x > 0 for x in basis):
            self.db.execute(
                "INSERT INTO fee_inputs VALUES (?,?,?,?)",
                (identity, *(str(x) for x in basis)),
            )
        return ""

    def _counts(self, expression: str, where: str = "1") -> dict[str, int]:
        return {
            str(k): n
            for k, n in self.db.execute(
                f"SELECT {expression},count(*) FROM costs WHERE {where} GROUP BY 1"
            )
        }

    def _stats(
        self,
        where: str = "eligible=1",
        params: tuple[Any, ...] = (),
        table: str = "costs",
    ) -> dict[str, Any]:
        n, gross, fee, net, wins, loss, positive = self.db.execute(
            "SELECT count(*),sum(gross),sum(fee),sum(net),"
            "sum(max(net,0)),sum(max(-net,0)),sum(net>0) FROM "
            + table
            + " WHERE "
            + where,
            params,
        ).fetchone()
        median = None
        if n:
            median = self.db.execute(
                "SELECT avg(net) FROM (SELECT net FROM "
                + table
                + " WHERE "
                + where
                + " ORDER BY net LIMIT ? OFFSET ?)",
                (*params, 2 if n % 2 == 0 else 1, (n - 1) // 2),
            ).fetchone()[0]
        return dict(
            count=n,
            gross_executable_r=gross,
            fees_r=fee,
            total_net_r=net,
            mean_net_r=net / n if n else None,
            median_net_r=median,
            net_pf=wins / loss if loss else None,
            net_pf_status="FINITE" if loss else "NO_LOSSES" if n else "EMPTY",
            positive_net_share=positive / n if n else None,
        )

    def report(self) -> dict[str, Any]:
        stats = self._stats()
        n = stats["count"]
        source = {
            r[0]: dict(
                zip(
                    (
                        "path",
                        "offset",
                        "malformed",
                        "oversized",
                        "duplicates",
                        "conflicts",
                    ),
                    r[1:],
                    strict=True,
                )
            )
            for r in self.db.execute(
                "SELECT kind,path,offset,malformed,oversized,duplicates,conflicts "
                "FROM sources"
            )
        }
        integrity = all(
            not (
                r["malformed"]
                or r["oversized"]
                or r["conflicts"]
                or (k == "cost" and r["duplicates"])
            )
            for k, r in source.items()
        )
        integrity = (
            integrity
            and not self.db.execute(
                "SELECT count(*) FROM costs WHERE invalid!=''"
            ).fetchone()[0]
        )
        by_direction = {
            d: self._stats("eligible=1 AND direction=?", (d,))
            for d in ("LONG", "SHORT")
        }
        by_day = {
            d: self._stats("eligible=1 AND day=?", (d,))
            for (d,) in self.db.execute("SELECT DISTINCT day FROM costs ORDER BY day")
        }
        join = """ FROM costs c LEFT JOIN features f ON c.id=f.id """
        matched = (
            "f.id IS NOT NULL AND f.ambiguous=0 AND c.symbol=f.symbol "
            "AND c.direction=f.direction AND c.planned=f.planned"
        )
        bands = (
            f"CASE WHEN NOT coalesce(({matched}),0) THEN 'UNKNOWN' "
            "WHEN f.score<70 THEN '<70' "
            "WHEN f.score<75 THEN '70<=score<75 H1 annotation' "
            "WHEN f.score<80 THEN '75<=score<80' ELSE '>=80' END"
        )
        score_bands: dict[str, Any] = {}
        band_counts = dict(
            self.db.execute("SELECT " + bands + ",count(*)" + join + "GROUP BY 1")
        )
        for band in (
            "<70",
            "70<=score<75 H1 annotation",
            "75<=score<80",
            ">=80",
            "UNKNOWN",
        ):
            # Filter in SQL; no Python list of trades or net R values.
            where = (
                "eligible=1 AND id IN (SELECT c.id" + join + "WHERE " + bands + "=?)"
            )
            score_bands[band] = {
                "total": band_counts.get(band, 0),
                **self._stats(where, (band,)),
            }
        quality: dict[str, Any] = {}
        for field in ("entry_age", "exit_age", "entry_spread", "exit_spread"):
            quality[field] = {}
            for scope, condition in (("all", "1"), ("priced", "eligible=1")):
                row = self.db.execute(
                    f"SELECT count({field}),avg({field}),min({field}),max({field}) "
                    f"FROM costs WHERE {condition}"
                ).fetchone()
                quality[field][scope] = dict(
                    zip(("count", "mean", "min", "max"), row, strict=True)
                )
        return dict(
            generated_at_utc=datetime.now(UTC).isoformat(),
            sources=source,
            total_unique_terminals=self.db.execute(
                "SELECT count(*) FROM costs"
            ).fetchone()[0],
            priced=stats,
            by_direction=by_direction,
            by_terminal_day_utc=by_day,
            score_bands=score_bands,
            score_join=dict(
                matched=self.db.execute(
                    "SELECT count(*)" + join + "WHERE " + matched
                ).fetchone()[0],
                reasons={
                    str(k): n
                    for k, n in self.db.execute(
                        "SELECT CASE WHEN f.id IS NULL THEN 'MISSING_FEATURES' "
                        "WHEN f.ambiguous=1 THEN 'CONFLICTING_FEATURES' "
                        "WHEN "
                        + matched
                        + " THEN 'MATCHED' ELSE 'METADATA_MISMATCH' END,"
                        "count(*)" + join + "GROUP BY 1"
                    )
                },
                rule="trade_id + symbol + direction + planned timestamp; "
                "conflicting features UNKNOWN",
            ),
            pricing_status=self._counts("status"),
            unpriced_reasons=self._counts("status", "status!='PRICED'"),
            excluded_priced_reasons=self._counts("invalid", "invalid!=''"),
            expired_no_entry=self.db.execute(
                "SELECT count(*) FROM costs WHERE terminal='EXPIRED' AND no_entry=1"
            ).fetchone()[0],
            entry_status=self._counts("entry_status"),
            exit_status=self._counts("exit_status"),
            quote_quality=quality,
            maker_feasibility=self._counts("maker"),
            maker_window_complete=self._counts("maker_complete"),
            one_unit_supported_by_l1=self._counts("l1"),
            champion_partial_exits_ignored=self._counts("partial"),
            config_hashes=self._counts("config"),
            gates=dict(
                telemetry_sanity_30=n >= 30,
                exploratory_100=n >= 100,
                first_decision_grade_300=n >= 300,
                integrity_ok=bool(integrity),
                profitability_conclusion="NOT_ASSESSED",
                demo_discussion_ready=False,
                economic_conditions=dict(
                    net_pf_gt_1=stats["net_pf"] is not None and stats["net_pf"] > 1,
                    total_net_r_gt_0=stats["total_net_r"] is not None
                    and stats["total_net_r"] > 0,
                    mean_net_r_gt_0=stats["mean_net_r"] is not None
                    and stats["mean_net_r"] > 0,
                    time_direction_stability="NOT_ASSESSED",
                ),
                required="300 PRICED, integrity, PF>1, total net R>0, mean net R>0; "
                "independent time/direction stability review still required",
            ),
            limitations=[
                "Research fees; top of book, one base unit; no actual sizing/slippage.",
                "Maker feasibility is public-print telemetry, never a proven fill.",
                "Executable gross/fees/net only; Champion result_r is never used.",
                "UTC terminal days and fixed score bands are annotations, not filters.",
                "Append-only inputs; checkpoint anchors are not a full-file checksum.",
                "No profitability conclusion before 300 PRICED; 300 is insufficient.",
            ],
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("journal", type=Path)
    parser.add_argument("--features", type=Path)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument(
        "--fee-source",
        choices=("RESEARCH_SCENARIO", "ACCOUNT_OBSERVED"),
        default="RESEARCH_SCENARIO",
    )
    parser.add_argument("--account-fees", type=Path)
    parser.add_argument(
        "--checkpoint",
        action="store_true",
        help="print a one-line diagnostic status and exit zero",
    )
    args = parser.parse_args()
    # Refuse producer state/lock names before opening SQLite, including symlinks.
    inputs = [p.resolve() for p in (args.journal, args.features) if p is not None]
    state = args.state.resolve()
    if any(str(state).startswith(str(p)) or state == p for p in inputs):
        parser.error("state must be a separate analyzer file, never producer sidecars")
    if state.parent == args.journal.resolve().parent:
        parser.error("keep analyzer state outside the production data directory")
    analyzer: Analyzer | None = None
    try:
        analyzer = Analyzer(state)
        scan = {"cost": analyzer.ingest(args.journal, "cost")}
        if args.features:
            scan["features"] = analyzer.ingest(args.features, "features")
        from .cost_aware_quality import checkpoint_line, quality_report

        report = quality_report(analyzer, args.fee_source, args.account_fees)
        report["scan"] = scan
        print(
            checkpoint_line(report)
            if args.checkpoint
            else json.dumps(report, indent=2, allow_nan=False)
        )
    except (OSError, ValueError, sqlite3.Error):
        if not args.checkpoint:
            raise
        # Never echo exception text: paths/configuration can contain secrets.
        print("UNKNOWN analyzer_error decision_evaluable=false")
    finally:
        if analyzer is not None:
            analyzer.close()


if __name__ == "__main__":
    main()
