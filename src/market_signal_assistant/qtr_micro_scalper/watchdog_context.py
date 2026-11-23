"""Read-only bounded Watchdog ingestion and durable PIT context lookup.

Independent telemetry component: never imported by the trading runtime.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import stat
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, BinaryIO

from market_signal_assistant.qtr_micro_scalper.watchdog_context_models import (
    MAX_LINE,
    SourceSpec,
    canonical,
    digest,
    instant,
    micros,
    parse_event,
    text,
)

SCHEMA = """
CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE sources(key TEXT PRIMARY KEY,identity TEXT NOT NULL,device
INTEGER,inode INTEGER,
 offset INTEGER NOT NULL DEFAULT 0,head TEXT NOT NULL DEFAULT '',tail TEXT NOT NULL
DEFAULT '',
 status TEXT NOT NULL DEFAULT 'UNAVAILABLE',reason TEXT NOT NULL DEFAULT
'NOT_SCANNED',updated_at TEXT);
CREATE TABLE dedup(source TEXT,event_id TEXT,hash TEXT NOT NULL,
 consumer_first_seen_at TEXT,
 symbol TEXT NOT NULL,eligible INTEGER NOT NULL,status TEXT NOT NULL,
 PRIMARY KEY(source,event_id));
CREATE TRIGGER immutable_first_seen BEFORE UPDATE OF consumer_first_seen_at ON dedup
WHEN OLD.consumer_first_seen_at IS NOT NULL
AND NEW.consumer_first_seen_at IS NOT OLD.consumer_first_seen_at
BEGIN SELECT RAISE(ABORT,'first seen is immutable'); END;
CREATE INDEX conflict_lookup ON dedup(source,symbol,status,eligible);
CREATE INDEX pending_seen ON dedup(source,eligible)
 WHERE consumer_first_seen_at IS NULL;
CREATE INDEX dedup_eligibility ON dedup(source,symbol,eligible,consumer_first_seen_at);
CREATE TABLE contexts(source TEXT,event_id TEXT,symbol TEXT,eligible INTEGER,payload
 TEXT NOT NULL,
 PRIMARY KEY(source,event_id));
CREATE INDEX context_lookup ON contexts(source,symbol,eligible DESC,event_id DESC);
CREATE TABLE symbols(source TEXT,symbol TEXT,floor INTEGER,max_seen INTEGER NOT
NULL,
 PRIMARY KEY(source,symbol));
CREATE TABLE quarantine(source TEXT,offset INTEGER,hash TEXT,reason TEXT,PRIMARY
KEY(source,offset));
CREATE TABLE outbox(id TEXT PRIMARY KEY,micro_hash TEXT NOT NULL,payload TEXT NOT
NULL,hash TEXT NOT NULL);
CREATE TABLE written(id TEXT PRIMARY KEY,hash TEXT NOT NULL);
CREATE TABLE output_state(id INTEGER PRIMARY KEY,path TEXT,device INTEGER,inode
INTEGER,
 offset INTEGER,head TEXT,tail TEXT);
CREATE TABLE input_state(key TEXT PRIMARY KEY,path TEXT,device INTEGER,inode
INTEGER,
 offset INTEGER,head TEXT,tail TEXT);"""
DELETE_EVENT_SQL = "DELETE FROM contexts WHERE source=? AND event_id=?"
SCHEMA_HASH = hashlib.sha256(SCHEMA.encode()).hexdigest()
STICKY = {"INVALID", "CONFLICT", "UNSUPPORTED", "CAPACITY"}


@dataclass(frozen=True, slots=True)
class ContextLimits:
    batch_rows: int = 256
    batch_bytes: int = 1024 * 1024
    symbols_per_source: int = 256
    events_per_symbol: int = 128
    matched_events: int = 8
    retention_seconds: int = 172800
    lookback_seconds: int = 3600
    standard_fresh_seconds: int | None = None
    fast_fresh_seconds: int | None = None

    def __post_init__(self) -> None:
        for name in [
            "batch_rows",
            "batch_bytes",
            "symbols_per_source",
            "events_per_symbol",
            "matched_events",
            "retention_seconds",
            "lookback_seconds",
        ]:
            if type(getattr(self, name)) is not int or getattr(self, name) < 1:
                raise ValueError("positive limits required")
        if (
            self.batch_rows > 1024
            or self.batch_bytes < MAX_LINE
            or self.batch_bytes > 4 * 1024 * 1024
            or self.symbols_per_source > 1024
        ):
            raise ValueError("resource limit")
        if (
            self.events_per_symbol > 512
            or self.matched_events > 8
            or self.events_per_symbol < self.matched_events
        ):
            raise ValueError("context count limit")
        if self.retention_seconds < self.lookback_seconds:
            raise ValueError("retention shorter than lookup")
        for value in [self.standard_fresh_seconds, self.fast_fresh_seconds]:
            if value is not None and (type(value) is not int or value < 0):
                raise ValueError("freshness limit")


def anchors(stream: BinaryIO, offset: int) -> tuple[str, str]:
    if type(offset) is not int or offset < 0:
        raise ValueError("cursor offset invalid")
    if offset == 0:
        return "", ""
    stream.seek(0)
    head = hashlib.sha256(stream.read(min(offset, 4096))).hexdigest()
    stream.seek(max(0, offset - 4096))
    tail = hashlib.sha256(stream.read(min(offset, 4096))).hexdigest()
    return head, tail


def verify_file(path: Path, row: sqlite3.Row) -> BinaryIO:
    if type(row["offset"]) is not int or row["offset"] < 0:
        raise ValueError("cursor offset invalid")
    stream = path.open("rb")
    try:
        s = os.fstat(stream.fileno())
        if not stat.S_ISREG(s.st_mode):
            raise ValueError("not a regular journal")
        if row["inode"] is not None and (s.st_dev, s.st_ino) != (
            row["device"],
            row["inode"],
        ):
            raise ValueError("journal replaced")
        if s.st_size < row["offset"]:
            raise ValueError("journal truncated")
        if row["offset"] and anchors(stream, row["offset"]) != (
            row["head"],
            row["tail"],
        ):
            raise ValueError("journal checkpoint changed")
        stream.seek(row["offset"])
        return stream
    except Exception:
        stream.close()
        raise


class WatchdogContextConsumer:
    def __init__(
        self,
        state_root: Path,
        sources: tuple[SourceSpec, ...],
        *,
        limits: ContextLimits | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.sources = sources
        self._clock = clock
        self.limits = limits or ContextLimits()
        self.error: str | None = None
        self.state_root = state_root.resolve()
        self._lock = threading.RLock()
        self._db: sqlite3.Connection | None = None
        try:
            if (
                not 1 <= len(sources) <= 4
                or len({s.key for s in sources}) != len(sources)
                or len({s.journal for s in sources}) != len(sources)
            ):
                raise ValueError("source registry limit/alias")
            for source in sources:
                if (
                    self.state_root == source.provenance.parent
                    or source.provenance.parent in self.state_root.parents
                ):
                    raise ValueError("state inside Watchdog root")
                if (
                    self.state_root == source.journal.parent
                    or source.journal.parent in self.state_root.parents
                ):
                    raise ValueError("state inside source journal directory")
            self.state_root.mkdir(parents=True, exist_ok=True)
            if (
                self.state_root / "qtr_micro_watchdog_context_cursor.sqlite3"
            ).resolve().parent != self.state_root:
                raise ValueError("cursor symlink escapes owned root")
            db = sqlite3.connect(
                self.state_root / "qtr_micro_watchdog_context_cursor.sqlite3",
                timeout=0.05,
                check_same_thread=False,
                isolation_level=None,
            )
            self._db = db
            db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 262144)
            db.setlimit(sqlite3.SQLITE_LIMIT_SQL_LENGTH, 65536)
            db.row_factory = sqlite3.Row
            version = db.execute("PRAGMA user_version").fetchone()[0]
            tables = db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchmany(32)
            if version == 0 and not tables:
                db.executescript(
                    "BEGIN IMMEDIATE;"
                    + SCHEMA
                    + "INSERT INTO meta VALUES ('schema_hash','"
                    + SCHEMA_HASH
                    + "');"
                    + "INSERT INTO meta VALUES ('limits_hash','"
                    + digest(asdict(self.limits))
                    + "');"
                    + "INSERT INTO meta VALUES ('registry_hash','"
                    + digest(sorted(s.identity for s in sources))
                    + "');"
                    + "PRAGMA user_version=2;COMMIT;"
                )
            elif (
                version != 2
                or db.execute(
                    "SELECT value FROM meta WHERE key='schema_hash'"
                ).fetchone()[0]
                != SCHEMA_HASH
            ):
                raise ValueError("unsupported cursor schema")
            registry_row = db.execute(
                "SELECT value FROM meta WHERE key='registry_hash'"
            ).fetchone()
            if registry_row is None or registry_row[0] != digest(
                sorted(s.identity for s in sources)
            ):
                raise ValueError("cursor registry changed")
            limit_row = db.execute(
                "SELECT value FROM meta WHERE key='limits_hash'"
            ).fetchone()
            if limit_row is None or limit_row[0] != digest(asdict(self.limits)):
                raise ValueError("cursor limits changed")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA cache_size=-2048")
            db.execute("PRAGMA temp_store=FILE")
            db.execute("PRAGMA busy_timeout=50")
            with self.connection() as con:
                con.execute("BEGIN IMMEDIATE")
                for source in sources:
                    row = con.execute(
                        "SELECT identity FROM sources WHERE key=?", (source.key,)
                    ).fetchone()
                    if row and row[0] != source.identity:
                        raise ValueError("source identity changed")
                    if not row:
                        if (
                            con.execute("SELECT COUNT(*) FROM sources").fetchone()[0]
                            >= 4
                        ):
                            raise ValueError("durable source registry full")
                        con.execute(
                            "INSERT INTO sources(key,identity) VALUES (?,?)",
                            (source.key, source.identity),
                        )
                con.commit()
        except Exception as exc:
            self.error = type(exc).__name__ + ":" + str(exc)[:180]
            if self._db is not None:
                self._db.close()
                self._db = None

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        if self._db is None:
            raise sqlite3.DatabaseError(self.error or "cursor unavailable")
        if not self._lock.acquire(timeout=0.05):
            raise TimeoutError("context lock budget")
        try:
            count = 0

            def progress() -> int:
                nonlocal count
                count += 1000
                return int(count > 5000000)

            self._db.set_progress_handler(progress, 1000)
            try:
                yield self._db
            except Exception:
                self._db.rollback()
                raise
            finally:
                self._db.set_progress_handler(None, 0)
                if self._db.in_transaction:
                    self._db.rollback()
        finally:
            self._lock.release()

    def close(self) -> None:
        with self._lock:
            if self._db is not None:
                self._db.close()
                self._db = None

    def _status(
        self, con: sqlite3.Connection, key: str, status: str, reason: str
    ) -> None:
        con.execute(
            "UPDATE sources SET status=?,reason=?,updated_at=? WHERE key=?",
            (status, reason[:200], datetime.now(UTC).isoformat(), key),
        )

    def refresh(self, key: str) -> dict[str, Any]:
        result: dict[str, Any] = {
            "status": "UNAVAILABLE",
            "processed": 0,
            "valid": 0,
            "duplicates": 0,
            "conflicts": 0,
            "malformed": 0,
            "max_line_bytes": 0,
        }
        try:
            source = next(s for s in self.sources if s.key == key)
            source.metadata()
            with self.connection() as con:
                con.execute("BEGIN IMMEDIATE")
                row = con.execute(
                    "SELECT * FROM sources WHERE key=?", (key,)
                ).fetchone()
                if row is None:
                    raise ValueError("cursor missing")
                if row["status"] in STICKY:
                    return {**result, "status": row["status"], "reason": row["reason"]}
                if type(row["offset"]) is not int or row["offset"] < 0:
                    raise ValueError("cursor offset")
                try:
                    stream = verify_file(source.journal, row)
                except FileNotFoundError:
                    status = (
                        "UNSUPPORTED" if row["inode"] is not None else "UNAVAILABLE"
                    )
                    self._status(con, key, status, "SOURCE_MISSING")
                    con.commit()
                    return {**result, "status": status, "reason": "SOURCE_MISSING"}
                with stream:
                    before = os.fstat(stream.fileno())
                    offset = row["offset"]
                    used = 0
                    status = "OK"
                    reason = "CAUGHT_UP"
                    for _ in range(self.limits.batch_rows):
                        if used >= self.limits.batch_bytes:
                            status = "UNAVAILABLE"
                            reason = "BACKLOG"
                            break
                        stream.seek(offset)
                        raw = stream.readline(MAX_LINE + 1)
                        if not raw:
                            break
                        result["max_line_bytes"] = max(
                            result["max_line_bytes"], len(raw)
                        )
                        if len(raw) > MAX_LINE:
                            status = "INVALID"
                            reason = "LINE_LIMIT"
                            result["malformed"] += 1
                            break
                        if not raw.endswith(b"\n"):
                            status = "UNAVAILABLE"
                            reason = "PARTIAL_TAIL"
                            break
                        if used and used + len(raw) > self.limits.batch_bytes:
                            status = "UNAVAILABLE"
                            reason = "BACKLOG"
                            break
                        used += len(raw)
                        begin = offset
                        offset += len(raw)
                        result["processed"] += 1
                        try:
                            event, hash_value, eligible = parse_event(
                                raw, family=source.family
                            )
                            if eligible > micros(self._clock()):
                                raise ValueError("detection after ingest clock")
                        except Exception as exc:
                            status = "INVALID"
                            reason = "EVENT_INVALID:" + type(exc).__name__
                            result["malformed"] += 1
                            con.execute(
                                "INSERT OR IGNORE INTO quarantine VALUES (?,?,?,?)",
                                (key, begin, hashlib.sha256(raw).hexdigest(), reason),
                            )
                            break
                        existing = con.execute(
                            "SELECT hash FROM dedup WHERE source=? AND event_id=?",
                            (key, event["event_id"]),
                        ).fetchone()
                        if existing:
                            if existing[0] != hash_value:
                                con.execute(
                                    (
                                        "UPDATE dedup SET status='CONFLICT' WHERE"
                                        " source=? AND event_id=?"
                                    ),
                                    (key, event["event_id"]),
                                )
                                con.execute(
                                    DELETE_EVENT_SQL,
                                    (key, event["event_id"]),
                                )
                                con.execute(
                                    "INSERT OR IGNORE INTO quarantine VALUES (?,?,?,?)",
                                    (key, begin, hash_value, "PAYLOAD_CONFLICT"),
                                )
                                result["conflicts"] += 1
                                continue
                            result["duplicates"] += 1
                            continue
                        con.execute(
                            "INSERT INTO dedup VALUES (?,?,?,?,?,?, 'VALID')",
                            (
                                key,
                                event["event_id"],
                                hash_value,
                                None,
                                event["symbol"],
                                eligible,
                            ),
                        )
                        symbol = event["symbol"]
                        info = con.execute(
                            "SELECT * FROM symbols WHERE source=? AND symbol=?",
                            (key, symbol),
                        ).fetchone()
                        if info is None:
                            if (
                                con.execute(
                                    "SELECT COUNT(*) FROM symbols WHERE source=?",
                                    (key,),
                                ).fetchone()[0]
                                >= self.limits.symbols_per_source
                            ):
                                status = "CAPACITY"
                                reason = "SYMBOL_LIMIT"
                                break
                            con.execute(
                                "INSERT INTO symbols VALUES (?,?,NULL,?)",
                                (key, symbol, eligible),
                            )
                        con.execute(
                            "INSERT INTO contexts VALUES (?,?,?,?,?)",
                            (
                                key,
                                event["event_id"],
                                symbol,
                                eligible,
                                canonical(event),
                            ),
                        )
                        self._retain(con, key, symbol, eligible)
                        result["valid"] += 1
                    after = os.fstat(stream.fileno())
                    live = source.journal.stat()
                    if (after.st_dev, after.st_ino) != (
                        live.st_dev,
                        live.st_ino,
                    ) or after.st_size < offset:
                        raise ValueError("source replaced/truncated during batch")
                    if status == "OK" and offset < after.st_size:
                        status = "UNAVAILABLE"
                        reason = "BACKLOG"
                    head, tail = anchors(stream, offset)
                    con.execute(
                        (
                            "UPDATE sources SET "
                            "device=?,inode=?,offset=?,head=?,tail=? WHERE "
                            "key=?"
                        ),
                        (before.st_dev, before.st_ino, offset, head, tail, key),
                    )
                    self._status(con, key, status, reason)
                    con.commit()
                    # Rows and cursor are already durable. Never backdate a replay to
                    # producer time or stamp before durable admission. A crash here
                    # leaves NULL seen times, which cannot enter forward lookup.
                    self._seal_pending(con, key)
                    return {
                        **result,
                        "status": "CONFLICT"
                        if result["conflicts"] and status == "OK"
                        else status,
                        "reason": "PAYLOAD_CONFLICT_QUARANTINED"
                        if result["conflicts"] and status == "OK"
                        else reason,
                        "offset": offset,
                    }
        except Exception as exc:
            result["reason"] = type(exc).__name__ + ":" + str(exc)[:160]
            if isinstance(exc, ValueError):
                result["status"] = "UNSUPPORTED"
                try:
                    with self.connection() as con:
                        self._status(con, key, "UNSUPPORTED", result["reason"])
                except Exception:
                    pass
            return result

    def _seal_pending(self, con: sqlite3.Connection, key: str) -> None:
        con.execute("BEGIN IMMEDIATE")
        seen = self._clock()
        seen_us = micros(seen)
        prior = con.execute("SELECT value FROM meta WHERE key='clock_floor'").fetchone()
        if prior is not None and seen_us < int(prior[0]):
            raise ValueError("consumer clock regressed")
        future = con.execute(
            "SELECT 1 FROM dedup WHERE source=? AND consumer_first_seen_at IS NULL "
            "AND eligible>? LIMIT 1",
            (key, seen_us),
        ).fetchone()
        if future:
            raise ValueError("detection after first-seen clock")
        con.execute(
            "UPDATE dedup SET consumer_first_seen_at=? WHERE source=? "
            "AND consumer_first_seen_at IS NULL",
            (seen.astimezone(UTC).isoformat(), key),
        )
        con.execute(
            "INSERT INTO meta VALUES ('clock_floor',?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (str(seen_us),),
        )
        con.commit()

    def _retain(
        self, con: sqlite3.Connection, key: str, symbol: str, eligible: int
    ) -> None:
        con.execute(
            "UPDATE symbols SET max_seen=MAX(max_seen,?) WHERE source=? AND symbol=?",
            (eligible, key, symbol),
        )
        maximum = con.execute(
            "SELECT max_seen FROM symbols WHERE source=? AND symbol=?", (key, symbol)
        ).fetchone()[0]
        cutoff = maximum - self.limits.retention_seconds * 1000000
        removed = con.execute(
            (
                "SELECT MAX(eligible) FROM contexts WHERE source=? AND "
                "symbol=? AND eligible<?"
            ),
            (key, symbol, cutoff),
        ).fetchone()[0]
        con.execute(
            "DELETE FROM contexts WHERE source=? AND symbol=? AND eligible<?",
            (key, symbol, cutoff),
        )
        excess = con.execute(
            (
                "SELECT event_id,eligible FROM contexts WHERE source=? AND "
                "symbol=? ORDER BY eligible DESC,event_id DESC LIMIT -1 "
                "OFFSET ?"
            ),
            (key, symbol, self.limits.events_per_symbol),
        ).fetchmany(2)
        for row in excess:
            removed = max(removed if removed is not None else row[1], row[1])
            con.execute(DELETE_EVENT_SQL, (key, row[0]))
        if removed is not None:
            con.execute(
                (
                    "UPDATE symbols SET floor=MAX(COALESCE(floor,?),?) WHERE "
                    "source=? AND symbol=?"
                ),
                (removed, removed, key, symbol),
            )

    def lookup(
        self,
        symbol: str,
        *,
        as_of: datetime,
        source_key: str | None = None,
        attribution_mode: str = "FORWARD",
    ) -> dict[str, Any]:
        """Latest bounded PIT events in lookback; never scans source in lookup."""
        result: dict[str, Any] = {
            "watchdog_context_status": "UNAVAILABLE",
            "pit_status": "UNAVAILABLE",
            "freshness_status": "UNKNOWN",
            "provenance_status": "UNAVAILABLE",
            "source_family": "UNKNOWN",
            "source_schema_version": None,
            "source_interval": "UNKNOWN",
            "matched_event_count": 0,
            "events": [],
            "attribution_mode": "REPLAY_ONLY",
            "availability_to_micro": "UNKNOWN",
            "consumer_first_seen_at": None,
            "source_pit_status": "UNAVAILABLE",
        }
        try:
            if attribution_mode not in {"FORWARD", "REPLAY_ONLY"}:
                raise ValueError("attribution mode")
            symbol = text(symbol, 32)
            at = micros(as_of)
            if source_key is None:
                if len(self.sources) != 1:
                    raise ValueError("source_key required; families never merged")
                source = self.sources[0]
            else:
                source = next(s for s in self.sources if s.key == source_key)
            result.update(
                {
                    "source_key": source.key,
                    "source_family": source.family,
                    "source_commit": source.commit,
                    "source_identity": source.identity,
                    "source_release": "UNKNOWN",
                    "source_mode": "UNKNOWN",
                    "context_use": "EXPERIMENTAL_CONTEXT_ONLY"
                    if source.family == "FAST"
                    else "CONTEXT_ONLY",
                }
            )
            try:
                metadata = source.metadata()
            except Exception as exc:
                return {
                    **result,
                    "watchdog_context_status": "INVALID",
                    "provenance_status": "INVALID",
                    "reason": "PROVENANCE:" + type(exc).__name__,
                }
            result.update(metadata)
            result["provenance_status"] = "VALID"
            with self.connection() as con:
                row = con.execute(
                    "SELECT * FROM sources WHERE key=?", (source.key,)
                ).fetchone()
                if row is None:
                    raise ValueError("source cursor missing")
                if row["status"] in STICKY:
                    return {
                        **result,
                        "watchdog_context_status": row["status"],
                        "reason": row["reason"],
                    }
                if type(row["offset"]) is not int or row["offset"] < 0:
                    raise ValueError("cursor offset")
                try:
                    stream = verify_file(source.journal, row)
                except FileNotFoundError:
                    return {**result, "reason": "SOURCE_MISSING"}
                with stream:
                    size = os.fstat(stream.fileno()).st_size
                    if size != row["offset"] or row["status"] != "OK":
                        return {**result, "reason": "SOURCE_NOT_CAUGHT_UP"}
                beginning = at - self.limits.lookback_seconds * 1000000
                conflict = con.execute(
                    "SELECT event_id FROM dedup WHERE source=? AND symbol=? "
                    "AND status='CONFLICT' AND eligible>=? AND eligible<=? LIMIT 1",
                    (source.key, symbol, beginning, at),
                ).fetchone()
                if conflict is not None:
                    return {
                        **result,
                        "watchdog_context_status": "CONFLICT",
                        "reason": "PAYLOAD_CONFLICT",
                    }
                info = con.execute(
                    "SELECT floor FROM symbols WHERE source=? AND symbol=?",
                    (source.key, symbol),
                ).fetchone()
                floor = None if info is None else info[0]
                pending = con.execute(
                    "SELECT 1 FROM dedup WHERE source=? AND symbol=? "
                    "AND eligible>=? AND eligible<=? "
                    "AND consumer_first_seen_at IS NULL LIMIT 1",
                    (source.key, symbol, beginning, at),
                ).fetchone()
                if pending:
                    return {**result, "reason": "FIRST_SEEN_NOT_DURABLE"}
                forward_filter = (
                    " AND d.consumer_first_seen_at<=?"
                    if attribution_mode == "FORWARD"
                    else ""
                )
                params: tuple[Any, ...] = (source.key, symbol, beginning, at)
                if attribution_mode == "FORWARD":
                    params += (as_of.astimezone(UTC).isoformat(),)
                params += (self.limits.matched_events + 1,)
                rows = con.execute(
                    "SELECT c.eligible,c.payload,d.consumer_first_seen_at "
                    "FROM contexts c "
                    "JOIN dedup d ON c.source=d.source AND c.event_id=d.event_id "
                    "WHERE c.source=? AND c.symbol=? "
                    "AND c.eligible>=? AND c.eligible<=? "
                    "AND d.consumer_first_seen_at IS NOT NULL"
                    + forward_filter
                    + " ORDER BY c.eligible DESC,c.event_id DESC LIMIT ?",
                    params,
                ).fetchmany(self.limits.matched_events + 1)
                if not rows and attribution_mode == "FORWARD":
                    late = con.execute(
                        "SELECT 1 FROM dedup WHERE source=? AND symbol=? "
                        "AND eligible>=? "
                        "AND eligible<=? AND consumer_first_seen_at>? LIMIT 1",
                        (
                            source.key,
                            symbol,
                            beginning,
                            at,
                            as_of.astimezone(UTC).isoformat(),
                        ),
                    ).fetchone()
                    if late:
                        return {
                            **result,
                            "availability_to_micro": "NOT_AVAILABLE",
                            "reason": "NOT_INGESTED_BEFORE_DECISION",
                        }
                chosen = rows[: self.limits.matched_events]
                if (
                    floor is not None
                    and beginning <= floor
                    and (
                        len(chosen) < self.limits.matched_events
                        or chosen[-1]["eligible"] <= floor
                    )
                ):
                    return {**result, "reason": "HISTORY_NOT_RETAINED"}
                events = []
                stale = False
                fresh = (
                    self.limits.fast_fresh_seconds
                    if source.family == "FAST"
                    else self.limits.standard_fresh_seconds
                )
                for row_event in chosen:
                    payload = row_event["payload"]
                    if len(payload.encode()) > 16384:
                        raise ValueError("stored projection bound")
                    event = json.loads(payload)
                    seen = instant(row_event["consumer_first_seen_at"])
                    if instant(event["detected_at"]) > seen:
                        raise ValueError("first-seen chronology")
                    if attribution_mode == "FORWARD" and micros(seen) > at:
                        raise ValueError("first-seen after decision")
                    event["consumer_first_seen_at"] = seen.isoformat()
                    if event["symbol"] != symbol:
                        raise ValueError("stored symbol mismatch")
                    if any(
                        micros(instant(event[k])) > at
                        for k in ["event_time", "available_at", "detected_at"]
                    ):
                        raise ValueError("stored PIT violation")
                    for feature in event["features"]:
                        fo, fa = (
                            instant(feature["observed_at"]),
                            instant(feature["available_at"]),
                        )
                        if fo > fa or micros(fa) > at:
                            raise ValueError("stored feature PIT violation")
                    age = (at - micros(instant(event["event_time"]))) / 1000
                    latency = (
                        micros(instant(event["detected_at"]))
                        - micros(instant(event["available_at"]))
                    ) / 1000
                    classification = (
                        "UNKNOWN"
                        if fresh is None
                        else "FRESH"
                        if age <= fresh * 1000
                        else "STALE"
                    )
                    stale = stale or classification == "STALE"
                    events.append(
                        {
                            **event,
                            "context_age_ms": age,
                            "detection_latency_ms": latency,
                            "freshness_status": classification,
                        }
                    )
                try:
                    source.metadata()
                except Exception:
                    return {
                        **result,
                        "watchdog_context_status": "INVALID",
                        "provenance_status": "INVALID",
                        "reason": "PROVENANCE_CHANGED_DURING_LOOKUP",
                    }
                with verify_file(source.journal, row) as final_stream:
                    if os.fstat(final_stream.fileno()).st_size != row["offset"]:
                        return {**result, "reason": "SOURCE_CHANGED_DURING_LOOKUP"}
                return {
                    **result,
                    "watchdog_context_status": "STALE"
                    if stale
                    else "VALID"
                    if events
                    else "NO_MATCH",
                    "pit_status": "VALID"
                    if attribution_mode == "FORWARD" and events
                    else "REPLAY_ONLY",
                    "source_pit_status": "VALID",
                    "attribution_mode": "FORWARD"
                    if attribution_mode == "FORWARD" and events
                    else "REPLAY_ONLY",
                    "availability_to_micro": "AVAILABLE_BEFORE_DECISION"
                    if events
                    and all(
                        instant(e["consumer_first_seen_at"]) <= as_of for e in events
                    )
                    else "NOT_AVAILABLE"
                    if events
                    else "UNKNOWN",
                    "consumer_first_seen_at": max(
                        e["consumer_first_seen_at"] for e in events
                    )
                    if events
                    else None,
                    "freshness_status": "STALE"
                    if stale
                    else "UNKNOWN"
                    if fresh is None
                    else "FRESH",
                    "source_schema_version": 1,
                    "matched_event_count": len(events),
                    "events": events,
                    "selection_truncated": len(rows) > len(chosen)
                    or (floor is not None and beginning <= floor),
                    "selection_policy": "LATEST_BY_ELIGIBILITY_WITHIN_LOOKBACK",
                    "reason": "PIT_CONTEXT" if events else "NO_MATCH_IN_LOOKBACK",
                }
        except Exception as exc:
            return {
                **result,
                "events": [],
                "matched_event_count": 0,
                "watchdog_context_status": "UNAVAILABLE",
                "pit_status": "UNAVAILABLE",
                "reason": type(exc).__name__ + ":" + str(exc)[:160],
            }
