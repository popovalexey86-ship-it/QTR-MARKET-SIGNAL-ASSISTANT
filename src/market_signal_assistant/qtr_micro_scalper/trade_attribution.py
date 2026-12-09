"""Offline Scanner/Micro/Watchdog attribution. No runtime or order imports."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .cost_aware_analysis import MAX_LINE, Analyzer, anchors, timestamp
from .watchdog_context_models import (
    SourceSpec,
    bounded_file,
    canonical,
    decode,
    digest,
    instant,
    micros,
    parse_event,
    text,
)

MICRO_FIELDS = (
    "total_score",
    "score_confidence",
    "trade_flow_component",
    "liquidity_component",
    "order_book_component",
    "market_state_component",
    "setup_context_component",
    "risk_penalty",
    "market_state",
    "market_bias",
    "trigger_progress_atr",
    "book_age_ms",
    "trade_age_ms",
    "spread_bps",
)
SCANNER_FIELDS = (
    "verified_setup_state",
    "verified_setup_confidence",
    "volume_confirmation",
    "volatility_confirmation",
    "liquidity_confirmation",
    "trigger_price",
    "structural_invalidation",
    "source_observed_at",
    "source_age_seconds",
)


class AttributionIndex(Analyzer):
    """Dedicated disposable index; never reuse an existing cost analyzer state."""

    def __init__(self, state: Path) -> None:
        # Inspect without writes before the parent can create/upgrade any tables.
        if state.exists() and state.stat().st_size:
            with sqlite3.connect(state.resolve().as_uri() + "?mode=ro", uri=True) as db:
                if db.execute(
                    "SELECT count(*) FROM sqlite_master WHERE name='attribution_meta'"
                ).fetchone()[0] != 1 or db.execute(
                    "SELECT version FROM attribution_meta"
                ).fetchall() not in ([(1,)], [(2,)]):
                    raise ValueError("use a dedicated attribution state")
        super().__init__(state)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS attribution_meta(version INTEGER);
            INSERT INTO attribution_meta SELECT 1
                WHERE NOT EXISTS (SELECT 1 FROM attribution_meta);
            CREATE TABLE IF NOT EXISTS snapshots(
                id TEXT PRIMARY KEY, hash TEXT, payload TEXT,
                ambiguous INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS cost_conflicts(id TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS cost_context(id TEXT PRIMARY KEY,payload TEXT);
            CREATE TABLE IF NOT EXISTS watchdog(
                source TEXT, id TEXT, symbol TEXT, eligible INTEGER,
                hash TEXT, payload TEXT, first_seen TEXT, conflict INTEGER DEFAULT 0,
                PRIMARY KEY(source,id));
            CREATE INDEX IF NOT EXISTS watchdog_lookup
                ON watchdog(source,symbol,eligible DESC,id DESC);
            CREATE TABLE IF NOT EXISTS bindings(source TEXT PRIMARY KEY, identity TEXT);
        """)
        # Upgrade only our disposable index, streaming one stored row at a time.
        if self.db.execute("SELECT version FROM attribution_meta").fetchone()[0] == 1:
            with self.db:
                for identity, planned, payload in self.db.execute(
                    "SELECT c.id,c.planned,ct.payload FROM costs c "
                    "JOIN cost_context ct ON ct.id=c.id WHERE c.eligible=1"
                ):
                    self._exclude_invalid_timing(identity, planned, json.loads(payload))
                self.db.execute("UPDATE attribution_meta SET version=2")
        self.source_errors: dict[str, str] = {}

    @staticmethod
    def _timing(detail: dict[str, Any], decision: str) -> dict[str, Any]:
        result: dict[str, Any] = dict(
            status="MISSING", entry_delay_seconds=None, holding_seconds=None
        )
        if not detail:
            return result
        try:
            end = instant(detail.get("terminal_event_at"))
            if detail.get("entry_event_at") is None:
                result["status"] = "NO_ENTRY"
            else:
                entry = instant(detail["entry_event_at"])
                if not instant(decision) <= entry <= end:
                    raise ValueError("cost timing chronology")
                result = dict(
                    status="VALID",
                    entry_delay_seconds=(entry - instant(decision)).total_seconds(),
                    holding_seconds=(end - entry).total_seconds(),
                )
        except (ValueError, TypeError):
            result["status"] = "INVALID"
        return result

    def _exclude_invalid_timing(
        self, identity: str, decision: str, detail: dict[str, Any]
    ) -> None:
        if self._timing(detail, decision)["status"] == "INVALID":
            self.db.execute(
                "UPDATE costs SET eligible=0,invalid=CASE WHEN invalid='' "
                "THEN 'INVALID_TIMING' ELSE invalid END,gross=NULL,fee=NULL,net=NULL "
                "WHERE id=?",
                (identity,),
            )
            self.db.execute("DELETE FROM fee_inputs WHERE id=?", (identity,))

    def _cost(self, v: dict[str, Any]) -> str:
        result = super()._cost(v)
        if result == "conflicts":
            self.db.execute(
                "INSERT OR IGNORE INTO cost_conflicts VALUES (?)", (v["trade_id"],)
            )
        if not result:
            fields = (
                "entry_event_at",
                "terminal_event_at",
                "collector_known_at",
                "attribution_observed_at",
                "taker_entry_price",
                "taker_exit_price",
                "risk_per_unit",
                "entry_quote",
                "exit_quote",
                "fee_rate_source",
            )
            self.db.execute(
                "INSERT INTO cost_context VALUES (?,?)",
                (v["trade_id"], canonical({k: v.get(k) for k in fields})),
            )
            self._exclude_invalid_timing(v["trade_id"], timestamp(v["planned_at"]), v)
        return result

    def _feature(self, v: dict[str, Any]) -> str:
        if type(v.get("schema_version")) is not int or v["schema_version"] != 1:
            raise ValueError("entry feature schema")
        text(v.get("symbol"), 32)
        if v.get("direction") not in {"LONG", "SHORT"}:
            raise ValueError("entry direction")
        result = super()._feature(v)
        identity, hashed = v["trade_id"], digest(v)
        old = self.db.execute(
            "SELECT hash FROM snapshots WHERE id=?", (identity,)
        ).fetchone()
        if old:
            if old[0] != hashed:
                self.db.execute(
                    "UPDATE snapshots SET ambiguous=1 WHERE id=?", (identity,)
                )
                return "conflicts"
            return result
        fields = (*MICRO_FIELDS, *SCANNER_FIELDS, "decision_timestamp")
        self.db.execute(
            "INSERT INTO snapshots VALUES (?,?,?,0)",
            (identity, hashed, canonical({k: v.get(k) for k in fields})),
        )
        return result

    def _watchdog(self, raw: bytes, source: SourceSpec) -> str:
        value, hashed, eligible = parse_event(raw, family=source.family)
        identity = value["event_id"]
        old = self.db.execute(
            "SELECT hash FROM watchdog WHERE source=? AND id=?",
            (source.key, identity),
        ).fetchone()
        if old:
            if old[0] == hashed:
                return "duplicates"
            self.db.execute(
                "UPDATE watchdog SET conflict=1 WHERE source=? AND id=?",
                (source.key, identity),
            )
            return "conflicts"
        self.db.execute(
            "INSERT INTO watchdog VALUES (?,?,?,?,?,?,?,0)",
            (
                source.key,
                identity,
                value["symbol"],
                eligible,
                hashed,
                canonical(value),
                datetime.now(UTC).isoformat(),
            ),
        )
        return ""

    def scan(
        self, path: Path, kind: str, source: SourceSpec | None = None
    ) -> dict[str, Any]:
        """Frozen EOF, bounded reads, transactional data/counters/cursor."""
        if kind not in {"cost", "features"} and source is None:
            raise ValueError("unknown source")
        path = path.resolve()
        if path.parent == self.state.parent or self.state.is_relative_to(path.parent):
            raise ValueError("state inside producer directory")
        if str(self.state).startswith(str(path)) or os.path.samefile(path, self.state):
            raise ValueError("state aliases producer")
        counters = dict(malformed=0, oversized=0, duplicates=0, conflicts=0)
        with path.open("rb") as stream, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if source:
                source.metadata()
                old = self.db.execute(
                    "SELECT identity FROM bindings WHERE source=?", (kind,)
                ).fetchone()
                if old and old[0] != source.identity:
                    raise ValueError("source provenance binding changed")
                self.db.execute(
                    "INSERT OR IGNORE INTO bindings VALUES (?,?)",
                    (kind, source.identity),
                )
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
                    break
                offset = stream.tell()
                if oversized:
                    counters["oversized"] += 1
                    continue
                self.db.execute("SAVEPOINT row_parse")
                try:
                    # Strict JSON: duplicate keys and NaN are never accepted.
                    value = decode(raw)
                    # A row handler can write more than one table; malformed rows
                    # must not leave a half-inserted feature or cost behind.
                    result = (
                        self._watchdog(raw, source)
                        if source
                        else self._cost(value)
                        if kind == "cost"
                        else self._feature(value)
                    )
                except (ValueError, TypeError, OverflowError):
                    self.db.execute("ROLLBACK TO row_parse")
                    counters["malformed"] += 1
                else:
                    if result:
                        counters[result] += 1
                self.db.execute("RELEASE row_parse")
            if source:
                source.metadata()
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
        self.source_errors.pop(kind, None)
        return dict(
            status="OK",
            bytes_consumed=offset - start,
            pending_bytes=st.st_size - offset,
            snapshot_bytes=st.st_size,
            last_append_at_utc=datetime.fromtimestamp(st.st_mtime, UTC).isoformat(),
            append_age_seconds=max(0, datetime.now(UTC).timestamp() - st.st_mtime),
            **counters,
        )

    def source_status(self, kind: str) -> str:
        if kind in self.source_errors:
            return self.source_errors[kind]
        row = self.db.execute(
            "SELECT malformed,oversized FROM sources WHERE kind=?", (kind,)
        ).fetchone()
        if row is None:
            return "MISSING_SOURCE"
        return "INVALID_SOURCE" if any(row) else "OK"

    def watchdog_context(
        self, source: SourceSpec, symbol: str, decision: str, maximum_age: int
    ) -> dict[str, Any]:
        base: dict[str, Any] = dict(
            source_key=source.key,
            source_family=source.family,
            source_identity=source.identity,
            source_commit=source.commit,
            attribution_mode="REPLAY_ONLY",
            availability_to_micro="UNKNOWN",
            association="SAME_SYMBOL_AS_OF_CONTEXT_ONLY",
            event=None,
        )
        try:
            base.update(source.metadata())
        except (ValueError, OSError):
            return dict(base, status="INVALID_PROVENANCE")
        status = self.source_status("watchdog:" + source.key)
        if status != "OK":
            return dict(base, status=status)
        at = micros(instant(decision))
        row = self.db.execute(
            "SELECT payload,first_seen,conflict FROM watchdog "
            "WHERE source=? AND symbol=? AND eligible<=? "
            "ORDER BY eligible DESC,id DESC LIMIT 1",
            (source.key, symbol, at),
        ).fetchone()
        if row is None:
            return dict(base, status="MISSING_AS_OF", source_pit_status="UNKNOWN")
        value = json.loads(row[0])
        age = (instant(decision) - instant(value["event_time"])).total_seconds()
        if row[2]:
            return dict(base, status="CONFLICT")
        return dict(
            base,
            status="STALE" if age > maximum_age else "FRESH",
            source_pit_status="VALID",
            consumer_first_seen_at=row[1],
            event_age_seconds=age,
            maximum_age_seconds=maximum_age,
            event=value,
        )

    def records(
        self,
        sources: tuple[SourceSpec, ...] = (),
        *,
        since: str | None = None,
        scanner_max_age: int = 900,
        watchdog_max_age: int = 900,
    ) -> Iterator[dict[str, Any]]:
        # SQLite performs the union/sort on disk; Python holds one trade at a time.
        query = """
            WITH ids AS (SELECT id FROM costs UNION SELECT id FROM features)
            SELECT ids.id,c.symbol,c.direction,c.planned,c.status,c.eligible,
              c.gross,c.fee,c.net,c.invalid,c.terminal,
              f.symbol,f.direction,f.planned,s.payload,s.ambiguous,
              cc.id IS NOT NULL,c.digest,s.hash,ct.payload
            FROM ids LEFT JOIN costs c ON c.id=ids.id
            LEFT JOIN features f ON f.id=ids.id
            LEFT JOIN snapshots s ON s.id=ids.id
            LEFT JOIN cost_conflicts cc ON cc.id=ids.id
            LEFT JOIN cost_context ct ON ct.id=ids.id
            WHERE (? IS NULL OR COALESCE(c.planned,f.planned)>=?) ORDER BY ids.id
        """
        for r in self.db.execute(query, (since, since)):
            (
                identity,
                cs,
                cd,
                cp,
                pricing,
                eligible,
                gross,
                fee,
                net,
                invalid,
                terminal,
            ) = r[:11]
            fs, fd, fp, raw, ambiguous, cost_conflict = r[11:17]
            cost_hash, snapshot_hash, cost_raw = r[17:]
            symbol, direction, decision = cs or fs, cd or fd, cp or fp
            feature_status = self.source_status("features")
            if feature_status == "OK":
                feature_status = (
                    "MISSING"
                    if raw is None
                    else "CONFLICT"
                    if ambiguous
                    else "IDENTITY_MISMATCH"
                    if cp and (cs, cd, cp) != (fs, fd, fp)
                    else "MATCHED"
                )
            snapshot = json.loads(raw) if feature_status == "MATCHED" else {}
            scanner: dict[str, Any] = dict(
                status=feature_status,
                evidence="EMBEDDED_ENTRY_SNAPSHOT",
                upstream_record_id="UNKNOWN",
                independent_receipt_time="UNKNOWN",
                fields=None,
            )
            if feature_status == "MATCHED":
                try:
                    observed = instant(snapshot.get("source_observed_at"))
                    age = (instant(decision) - observed).total_seconds()
                    scanner["status"] = (
                        "FUTURE_SOURCE"
                        if age < 0
                        else "STALE"
                        if age > scanner_max_age
                        else "FRESH"
                    )
                    scanner.update(age_seconds=age, maximum_age_seconds=scanner_max_age)
                    if age >= 0:
                        scanner["fields"] = {k: snapshot[k] for k in SCANNER_FIELDS}
                except (ValueError, TypeError):
                    scanner["status"] = "MISSING_TIMESTAMP"
            cost_status = self.source_status("cost")
            if cost_status == "OK":
                cost_status = (
                    "MISSING"
                    if cp is None
                    else "CONFLICT"
                    if cost_conflict
                    else "INVALID_TIMING"
                    if invalid == "INVALID_TIMING"
                    else "INVALID_METRICS"
                    if invalid
                    else "AVAILABLE"
                )
            cost_detail = (
                json.loads(cost_raw)
                if cost_raw and cost_status in {"AVAILABLE", "INVALID_TIMING"}
                else None
            )
            timing = self._timing(cost_detail or {}, decision)
            yield dict(
                schema_version=1,
                trade_id=identity,
                symbol=symbol,
                direction=direction,
                decision_at=decision,
                attribution_mode="RETROSPECTIVE_ANALYSIS",
                provenance=dict(
                    cost_record_sha256=cost_hash, entry_snapshot_sha256=snapshot_hash
                ),
                micro=dict(
                    status=feature_status,
                    fields={k: snapshot[k] for k in MICRO_FIELDS} if snapshot else None,
                ),
                scanner=scanner,
                cost=dict(
                    status=cost_status,
                    pricing_status=pricing,
                    terminal_event_type=terminal,
                    fee_source="RESEARCH_SCENARIO",
                    timing=timing,
                    evidence=cost_detail,
                    metrics=dict(
                        gross_executable_r=gross, fees_r=fee, net_r_taker_taker=net
                    )
                    if cost_status == "AVAILABLE" and eligible
                    else None,
                ),
                watchdog=[
                    self.watchdog_context(s, symbol, decision, watchdog_max_age)
                    for s in sources
                ]
                or [dict(status="MISSING_SOURCE")],
            )


def load_sources(path: Path | None) -> tuple[SourceSpec, ...]:
    if path is None:
        return ()
    values = decode(bounded_file(path, 65536)).get("sources")
    if not isinstance(values, list) or not 1 <= len(values) <= 4:
        raise ValueError("source registry")
    result = tuple(
        SourceSpec(
            text(v["key"], 64),
            text(v["family"], 16),
            Path(v["journal"]),
            Path(v["provenance"]),
            text(v["provenance_sha256"], 64),
            text(v["commit"], 40),
            Path(v["mode_file"]) if v.get("mode_file") else None,
        )
        for v in values
    )
    if len({s.key for s in result}) != len(result) or len(
        {s.journal for s in result}
    ) != len(result):
        raise ValueError("duplicate source key or journal")
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("journal", type=Path)
    parser.add_argument("--features", type=Path, required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--watchdog-sources", type=Path)
    parser.add_argument("--since", type=timestamp)
    parser.add_argument("--scanner-max-age", type=int, default=900)
    parser.add_argument("--watchdog-max-age", type=int, default=900)
    args = parser.parse_args(argv)
    if min(args.scanner_max_age, args.watchdog_max_age) < 0:
        parser.error("nonnegative analytical freshness limits required")
    sources = load_sources(args.watchdog_sources)
    inputs = [args.journal, args.features]
    for source in sources:
        inputs.extend(
            p for p in (source.journal, source.provenance, source.mode_file) if p
        )
    state = args.state.resolve()
    for path in inputs:
        path = path.resolve()
        if (
            state.is_relative_to(path.parent)
            or str(state).startswith(str(path))
            or (state.exists() and path.exists() and os.path.samefile(state, path))
        ):
            parser.error("state must be outside all producer directories/sidecars")
    index = AttributionIndex(state)
    scans: dict[str, Any] = {}
    counts: Counter[str] = Counter()
    try:
        registry: list[tuple[str, Path, SourceSpec | None]] = [
            ("cost", args.journal, None),
            ("features", args.features, None),
        ]
        registry += [("watchdog:" + s.key, s.journal, s) for s in sources]
        for kind, path, scan_source in registry:
            try:
                scans[kind] = index.scan(path, kind, scan_source)
            except (OSError, ValueError, sqlite3.Error) as exc:
                status = (
                    "MISSING_SOURCE"
                    if isinstance(exc, FileNotFoundError)
                    else "UNAVAILABLE"
                )
                index.source_errors[kind] = status
                scans[kind] = dict(status=status, reason=type(exc).__name__)
        for record in index.records(
            sources,
            since=args.since,
            scanner_max_age=args.scanner_max_age,
            watchdog_max_age=args.watchdog_max_age,
        ):
            counts["trades"] += 1
            for name in ("micro", "scanner", "cost"):
                counts[name + ":" + record[name]["status"]] += 1
            for context in record["watchdog"]:
                counts[
                    "watchdog:"
                    + context.get("source_key", "NONE")
                    + ":"
                    + context["status"]
                ] += 1
            print(canonical(record))
        print(
            canonical(
                dict(
                    generated_at_utc=datetime.now(UTC).isoformat(),
                    scan=scans,
                    counts=dict(counts),
                    source_integrity=index.report()["sources"],
                    scope_since=args.since,
                    live_enabled=False,
                    shadow_only=True,
                    profitability_conclusion="NOT_ASSESSED",
                )
            ),
            file=sys.stderr,
        )
        return 0 if all(s["status"] == "OK" for s in scans.values()) else 1
    finally:
        index.close()


if __name__ == "__main__":
    raise SystemExit(main())
