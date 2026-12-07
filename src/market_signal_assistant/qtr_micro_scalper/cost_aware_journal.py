"""Single-worker immutable JSONL with durable, disk-only terminal dedup.

All filesystem/SQLite operations run off the Champion thread. Partial/mutated
journals fail closed; there is no truncate, rename or automatic repair path.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from pathlib import Path
from typing import Any

MAX_RECORD_BYTES = 16384


def encoded(value: dict[str, Any]) -> bytes:
    raw = json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()
    if len(raw) + 1 > MAX_RECORD_BYTES:
        raise ValueError("Cost-aware record exceeds line bound")
    return raw + b"\n"


class CostAwareJournal:
    """Writer-owned index; stream bootstrap once, bounded checkpoint recovery."""

    def __init__(self, path: Path, config_hash: str) -> None:
        self.path = path.resolve()
        self._config_hash = config_hash
        self._db: sqlite3.Connection | None = None
        self._lock_fd: int | None = None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            import fcntl

            fd = os.open(str(self.path) + ".lock", os.O_CREAT | os.O_RDWR, 0o600)
            self._lock_fd = fd
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            db = sqlite3.connect(
                str(self.path) + ".sqlite3", isolation_level=None, timeout=0.05
            )
            self._db = db
            db.execute("PRAGMA cache_size=-2048")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA journal_mode=WAL")
            db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 2 * MAX_RECORD_BYTES)
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if (
                version == 0
                and not db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table'"
                ).fetchone()
            ):
                db.executescript(
                    "BEGIN; CREATE TABLE owner(config TEXT NOT NULL);"
                    "CREATE TABLE checkpoint(id INTEGER PRIMARY KEY,device INTEGER,"
                    "inode INTEGER,offset INTEGER,head TEXT,tail TEXT);"
                    "CREATE TABLE terminals(trade_id TEXT PRIMARY KEY,"
                    "hash TEXT NOT NULL);"
                    "PRAGMA user_version=1; COMMIT;"
                )
                db.execute("INSERT INTO owner VALUES (?)", (config_hash,))
            if db.execute("PRAGMA user_version").fetchone()[0] != 1:
                raise ValueError("Unsupported cost-aware journal index schema")
            row = db.execute("SELECT config FROM owner").fetchone()
            if row is None or row[0] != config_hash:
                raise ValueError("Cost-aware immutable config mismatch")
            if not self.path.exists():
                if db.execute("SELECT 1 FROM checkpoint").fetchone():
                    raise ValueError("Cost-aware journal disappeared")
                with self.path.open("xb") as stream:
                    stream.flush()
                    os.fsync(stream.fileno())
                directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            self._recover()
        except (ImportError, OSError, sqlite3.Error, ValueError) as exc:
            self.close()
            raise OSError("Cost-aware journal unavailable: " + str(exc)) from exc

    @property
    def db(self) -> sqlite3.Connection:
        if self._db is None:
            raise RuntimeError("Cost-aware journal closed")
        return self._db

    @staticmethod
    def _anchors(stream: Any, offset: int) -> tuple[str, str]:
        if type(offset) is not int or offset < 0:
            raise ValueError("Cost-aware cursor invalid")
        if not offset:
            return "", ""
        stream.seek(0)
        head = hashlib.sha256(stream.read(min(offset, 4096))).hexdigest()
        stream.seek(max(0, offset - 4096))
        return head, hashlib.sha256(stream.read(min(offset, 4096))).hexdigest()

    def _recover(self) -> None:
        db = self.db
        row = db.execute(
            "SELECT device,inode,offset,head,tail FROM checkpoint WHERE id=1"
        ).fetchone()
        with self.path.open("rb") as stream:
            st = os.fstat(stream.fileno())
            if row:
                if (st.st_dev, st.st_ino) != row[:2] or st.st_size < row[2]:
                    raise ValueError("Cost-aware journal replaced/truncated")
                if self._anchors(stream, row[2]) != row[3:]:
                    raise ValueError("Cost-aware journal checkpoint changed")
                offset = row[2]
            else:
                offset = 0
            stream.seek(offset)
            while True:
                raw = stream.readline(MAX_RECORD_BYTES + 1)
                if not raw:
                    break
                if len(raw) > MAX_RECORD_BYTES or not raw.endswith(b"\n"):
                    raise ValueError("Cost-aware journal torn/oversized; no repair")
                value = json.loads(raw)
                if not isinstance(value, dict):
                    raise ValueError(
                        "Cost-aware journal row must be an object; no repair"
                    )
                if (
                    value.get("schema_version") != 1
                    or value.get("experiment") != "COST_AWARE_EXECUTION_SHADOW_V1"
                ):
                    raise ValueError("Unknown cost-aware record schema")
                if value.get("config_hash") != self._config_hash:
                    raise ValueError("Cost-aware record config mismatch")
                identity = value.get("trade_id")
                if not isinstance(identity, str) or not 1 <= len(identity) <= 256:
                    raise ValueError("Invalid cost-aware trade identity")
                hash_value = hashlib.sha256(raw).hexdigest()
                if db.execute(
                    "SELECT 1 FROM terminals WHERE trade_id=?", (identity,)
                ).fetchone():
                    raise ValueError("Duplicate physical terminal record")
                db.execute("BEGIN IMMEDIATE")
                try:
                    db.execute(
                        "INSERT INTO terminals VALUES (?,?)", (identity, hash_value)
                    )
                    offset += len(raw)
                    here = stream.tell()
                    head, tail = self._anchors(stream, offset)
                    stream.seek(here)
                    db.execute(
                        "INSERT OR REPLACE INTO checkpoint VALUES (1,?,?,?,?,?)",
                        (st.st_dev, st.st_ino, offset, head, tail),
                    )
                    db.commit()
                except Exception:
                    db.rollback()
                    raise
            if row is None and offset == 0:
                db.execute(
                    "INSERT INTO checkpoint VALUES (1,?,?,0,'','')",
                    (st.st_dev, st.st_ino),
                )

    def append(self, value: dict[str, Any]) -> bool:
        try:
            # Normally reads EOF; adopts a durable orphan after failed ack.
            self._recover()
            identity = value["trade_id"]
            if self.db.execute(
                "SELECT 1 FROM terminals WHERE trade_id=?", (identity,)
            ).fetchone():
                return False
            raw = encoded(value)
            with self.path.open("ab") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            self._recover()
            return True
        except (sqlite3.Error, json.JSONDecodeError) as exc:
            raise OSError("Cost-aware persistence failed: " + str(exc)) from exc

    def close(self) -> None:
        if self._db is not None:
            self._db.close()
            self._db = None
        if self._lock_fd is not None:
            os.close(self._lock_fd)
            self._lock_fd = None
