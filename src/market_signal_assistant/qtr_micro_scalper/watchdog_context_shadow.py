"Standalone post-decision sidecar. Never called/imported by trading code."

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from market_signal_assistant.qtr_micro_scalper.watchdog_context import (
    WatchdogContextConsumer,
    anchors,
    verify_file,
)
from market_signal_assistant.qtr_micro_scalper.watchdog_context_models import (
    MAX_LINE,
    SourceSpec,
    bounded_file,
    canonical,
    decode,
    digest,
    instant,
    text,
)

MAX_OUTPUT = 131072
CONTEXT_FIELDS = frozenset(
    {
        "watchdog_context_status",
        "pit_status",
        "freshness_status",
        "provenance_status",
        "source_family",
        "source_schema_version",
        "source_interval",
        "source_key",
        "source_identity",
        "source_release",
        "source_commit",
        "dataset_identity",
        "provenance_sha256",
        "source_mode",
        "context_use",
        "matched_event_count",
        "events",
        "selection_truncated",
        "selection_policy",
        "attribution_mode",
        "availability_to_micro",
        "consumer_first_seen_at",
        "source_pit_status",
        "reason",
    }
)


def checked_context(
    value: dict[str, Any], source: SourceSpec, decision_at: datetime
) -> dict[str, Any]:
    result = {k: v for k, v in value.items() if k in CONTEXT_FIELDS}
    if value.get("source_family") != source.family:
        raise ValueError("context source family")
    events = result.get("events", [])
    if not isinstance(events, list) or len(events) > 8:
        raise ValueError("matched events bound")
    if result.get("matched_event_count") != len(events):
        raise ValueError("matched count")
    if result.get("attribution_mode") not in {"FORWARD", "REPLAY_ONLY"}:
        raise ValueError("missing attribution mode")
    if events and result.get("source_identity") != source.identity:
        raise ValueError("context source identity")
    if result["attribution_mode"] == "FORWARD" and (
        not events or result.get("availability_to_micro") != "AVAILABLE_BEFORE_DECISION"
    ):
        raise ValueError("empty or unavailable forward attribution")
    for event in events:
        if not isinstance(event, dict):
            raise ValueError("matched event object")
        for key in ["event_time", "available_at", "detected_at"]:
            if instant(event.get(key)) > decision_at:
                raise ValueError("attribution future event")
        seen = instant(event.get("consumer_first_seen_at"))
        if instant(event["detected_at"]) > seen:
            raise ValueError("first-seen before detection")
        if result["attribution_mode"] == "FORWARD" and seen > decision_at:
            raise ValueError("forward evidence first-seen after decision")
        features = event.get("features", [])
        if not isinstance(features, list) or len(features) > 32:
            raise ValueError("attribution feature bound")
        for f in features:
            if (
                instant(f["observed_at"]) > instant(f["available_at"])
                or instant(f["available_at"]) > decision_at
            ):
                raise ValueError("attribution future feature")
    return result


@dataclass(frozen=True, slots=True)
class MicroDecision:
    symbol: str
    direction: str
    decision_at: datetime
    trade_id: str | None = None
    decision_id: str | None = None

    def __post_init__(self) -> None:
        text(self.symbol, 32)
        if self.direction not in {"LONG", "SHORT", "NONE"}:
            raise ValueError("micro direction")
        if self.trade_id is None and self.decision_id is None:
            raise ValueError("micro identity required")
        if self.trade_id is not None:
            text(self.trade_id, 128)
        if self.decision_id is not None:
            text(self.decision_id, 128)
        if self.decision_at.tzinfo is None or self.decision_at.utcoffset() is None:
            raise ValueError("micro timestamp naive")
        object.__setattr__(self, "decision_at", self.decision_at.astimezone(UTC))

    @property
    def payload(self) -> dict[str, Any]:
        return {
            "micro_trade_id": self.trade_id,
            "micro_decision_id": self.decision_id,
            "symbol": self.symbol,
            "micro_direction": self.direction,
            "micro_decision_at": self.decision_at.isoformat(),
        }

    @property
    def identity(self) -> str:
        return digest(
            {
                "kind": "decision" if self.decision_id else "trade",
                "id": self.decision_id or self.trade_id,
            }
        )

    @classmethod
    def from_entry_feature(cls, value: dict[str, Any]) -> MicroDecision:
        if type(value.get("schema_version")) is not int or value["schema_version"] != 1:
            raise ValueError("entry feature schema")
        return cls(
            text(value.get("symbol"), 32),
            text(value.get("direction"), 8),
            instant(value.get("decision_timestamp")),
            text(value.get("trade_id"), 128),
        )


class WatchdogShadowAttributor:
    def __init__(
        self, consumer: WatchdogContextConsumer, *, attribution_mode: str = "FORWARD"
    ) -> None:
        if attribution_mode not in {"FORWARD", "REPLAY_ONLY"}:
            raise ValueError("attribution mode")
        self.attribution_mode = attribution_mode
        self.consumer = consumer
        self.path = consumer.state_root / "qtr_micro_watchdog_context_shadow.jsonl"

    def attribute(self, decision: MicroDecision) -> list[dict[str, Any]]:
        """Safe post-decision telemetry; returns errors, never trading decisions."""
        results = []
        for source in self.consumer.sources:
            identity = digest(
                {
                    "micro_identity": decision.identity,
                    "source_identity": source.identity,
                }
            )
            try:
                try:
                    context = checked_context(
                        self.consumer.lookup(
                            decision.symbol,
                            as_of=decision.decision_at,
                            source_key=source.key,
                            attribution_mode=self.attribution_mode,
                        ),
                        source,
                        decision.decision_at,
                    )
                except Exception as exc:
                    context = {
                        "watchdog_context_status": "UNAVAILABLE",
                        "pit_status": "UNAVAILABLE",
                        "freshness_status": "UNKNOWN",
                        "provenance_status": "UNAVAILABLE",
                        "source_family": source.family,
                        "source_key": source.key,
                        "source_identity": source.identity,
                        "source_schema_version": None,
                        "source_release": "UNKNOWN",
                        "source_commit": source.commit,
                        "source_interval": "UNKNOWN",
                        "matched_event_count": 0,
                        "events": [],
                        "attribution_mode": "REPLAY_ONLY",
                        "availability_to_micro": "UNKNOWN",
                        "consumer_first_seen_at": None,
                        "source_pit_status": "UNAVAILABLE",
                        "context_use": "EXPERIMENTAL_CONTEXT_ONLY"
                        if source.family == "FAST"
                        else "CONTEXT_ONLY",
                        "reason": "LOOKUP_EXCEPTION:" + type(exc).__name__,
                    }
                payload = {
                    "schema_version": 2,
                    "requested_attribution_mode": self.attribution_mode,
                    "attribution_id": identity,
                    **decision.payload,
                    "consumed_at": datetime.now(UTC).isoformat(),
                    **context,
                }
                stored = self._persist(identity, digest(decision.payload), payload)
                results.append({"written": True, "record": stored})
            except Exception as exc:
                results.append(
                    {
                        "written": False,
                        "attribution_id": identity,
                        "watchdog_context_status": "UNAVAILABLE",
                        "reason": type(exc).__name__ + ":" + str(exc)[:160],
                    }
                )
        return results

    def _bind_output(self, con: Any) -> None:
        if self.path.resolve().parent != self.consumer.state_root:
            raise ValueError("output symlink escapes root")
        con.execute("BEGIN IMMEDIATE")
        mode = con.execute(
            "SELECT value FROM meta WHERE key='attribution_request_mode'"
        ).fetchone()
        if mode is not None and mode[0] != self.attribution_mode:
            raise ValueError("attribution mode changed for owned journal")
        if mode is None:
            con.execute(
                "INSERT INTO meta VALUES ('attribution_request_mode',?)",
                (self.attribution_mode,),
            )
        row = con.execute("SELECT * FROM output_state WHERE id=1").fetchone()
        if row is None:
            if self.path.exists() and self.path.stat().st_size:
                raise ValueError("output exists without cursor ownership")
            with self.path.open("ab") as stream:
                stream.flush()
                os.fsync(stream.fileno())
            directory = os.open(self.consumer.state_root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            st = self.path.stat()
            con.execute(
                "INSERT INTO output_state VALUES (1,?,?,?,?,?,?)",
                (str(self.path), st.st_dev, st.st_ino, 0, "", ""),
            )
        con.commit()

    def _recover(self, con: Any) -> None:
        if self.path.resolve().parent != self.consumer.state_root:
            raise ValueError("output symlink escapes root")
        row = con.execute("SELECT * FROM output_state WHERE id=1").fetchone()
        if row is None:
            raise ValueError("output ownership missing")
        if row["path"] != str(self.path):
            raise ValueError("output path changed")
        offset = row["offset"]
        if type(offset) is not int or offset < 0:
            raise ValueError("output cursor invalid")
        with verify_file(self.path, row) as stream:
            for _ in range(self.consumer.limits.batch_rows):
                raw = stream.readline(MAX_OUTPUT + 1)
                if not raw:
                    break
                if len(raw) > MAX_OUTPUT or not raw.endswith(b"\n"):
                    raise ValueError("output torn/oversized tail; no repair")
                value = decode(raw, maximum_bytes=MAX_OUTPUT)
                key = text(value.get("attribution_id"), 64)
                hash_value = digest(value)
                if (
                    type(value.get("schema_version")) is not int
                    or value["schema_version"] != 2
                ):
                    raise ValueError("output schema")
                if value.get("requested_attribution_mode") != self.attribution_mode:
                    raise ValueError("output attribution mode binding")
                micro_decision = MicroDecision(
                    value["symbol"],
                    value["micro_direction"],
                    instant(value["micro_decision_at"]),
                    value["micro_trade_id"],
                    value["micro_decision_id"],
                )
                source = next(
                    s
                    for s in self.consumer.sources
                    if s.identity == value.get("source_identity")
                )
                if (
                    key
                    != digest(
                        {
                            "micro_identity": micro_decision.identity,
                            "source_identity": source.identity,
                        }
                    )
                    or value.get("source_family") != source.family
                ):
                    raise ValueError("output identity binding")
                checked_context(value, source, micro_decision.decision_at)
                if instant(value.get("consumed_at")) > instant(
                    value.get("attribution_written_at")
                ):
                    raise ValueError("attribution write chronology")
                expected = con.execute(
                    "SELECT hash FROM outbox WHERE id=?", (key,)
                ).fetchone()
                # A complete line can survive a crash before its SQLite transaction.
                # Its immutable content establishes the same outbox on recovery.
                if expected is None:
                    micro = {
                        k: value[k]
                        for k in [
                            "micro_trade_id",
                            "micro_decision_id",
                            "symbol",
                            "micro_direction",
                            "micro_decision_at",
                        ]
                    }
                    con.execute(
                        "INSERT INTO outbox VALUES (?,?,?,?)",
                        (key, digest(micro), canonical(value), hash_value),
                    )
                elif expected[0] != hash_value:
                    raise ValueError("output/outbox conflict")
                written = con.execute(
                    "SELECT hash FROM written WHERE id=?", (key,)
                ).fetchone()
                if written and written[0] != hash_value:
                    raise ValueError("output identity conflict")
                if written:
                    raise ValueError("duplicate physical output record")
                con.execute("INSERT INTO written VALUES (?,?)", (key, hash_value))
                offset += len(raw)
            if stream.read(1):
                raise ValueError("output recovery batch exhausted")
            head, tail = anchors(stream, offset)
            con.execute(
                "UPDATE output_state SET offset=?,head=?,tail=? WHERE id=1",
                (offset, head, tail),
            )

    def _persist(
        self, identity: str, micro_hash: str, payload: dict[str, Any]
    ) -> dict[str, Any]:
        with self.consumer.connection() as con:
            self._bind_output(con)
            con.execute("BEGIN IMMEDIATE")
            self._recover(con)
            prior = con.execute(
                "SELECT * FROM outbox WHERE id=?", (identity,)
            ).fetchone()
            if prior:
                if prior["micro_hash"] != micro_hash:
                    raise ValueError("Micro identity payload conflict")
                payload = decode(prior["payload"].encode(), maximum_bytes=MAX_OUTPUT)
                encoded = prior["payload"]
            else:
                payload = {
                    **payload,
                    "attribution_written_at": datetime.now(UTC).isoformat(),
                }
                encoded = canonical(payload)
                if len(encoded.encode()) + 1 > MAX_OUTPUT:
                    raise ValueError("attribution record bound")
                con.execute(
                    "INSERT INTO outbox VALUES (?,?,?,?)",
                    (identity, micro_hash, encoded, digest(payload)),
                )
            already = con.execute(
                "SELECT hash FROM written WHERE id=?", (identity,)
            ).fetchone()
            if not already:
                with self.path.open("ab") as stream:
                    stream.write(encoded.encode() + b"\n")
                    stream.flush()
                    os.fsync(stream.fileno())
                # Reconcile the physically durable line before committing cursor.
                self._recover(con)
            con.commit()
            return payload

    def run_batch(self, micro_journal: Path) -> dict[str, Any]:
        """Read known EntryFeature schema1 only, after producer decisions exist."""
        result: dict[str, Any] = {
            "status": "UNAVAILABLE",
            "processed": 0,
            "records_written": 0,
        }
        try:
            path = micro_journal.resolve()
            if (
                path.parent == self.consumer.state_root
                or path.parent in self.consumer.state_root.parents
            ):
                raise ValueError("state shares Micro source directory")
            with self.consumer.connection() as con:
                row = con.execute(
                    "SELECT * FROM input_state WHERE key='ENTRY_FEATURES'"
                ).fetchone()
                if row is None:
                    st = path.stat()
                    con.execute(
                        "INSERT INTO input_state VALUES ('ENTRY_FEATURES',?,?,?,?,?,?)",
                        (str(path), st.st_dev, st.st_ino, 0, "", ""),
                    )
                    row = con.execute(
                        "SELECT * FROM input_state WHERE key='ENTRY_FEATURES'"
                    ).fetchone()
                if row["path"] != str(path):
                    raise ValueError("Micro input identity changed")
            with verify_file(path, row) as stream:
                offset = row["offset"]
                used = 0
                for _ in range(self.consumer.limits.batch_rows):
                    stream.seek(offset)
                    raw = stream.readline(MAX_LINE + 1)
                    if not raw:
                        return {**result, "status": "OK", "reason": "CAUGHT_UP"}
                    if len(raw) > MAX_LINE:
                        raise ValueError("Micro line limit")
                    if not raw.endswith(b"\n"):
                        return {**result, "reason": "PARTIAL_MICRO_TAIL"}
                    if used and used + len(raw) > self.consumer.limits.batch_bytes:
                        break
                    used += len(raw)
                    decision = MicroDecision.from_entry_feature(decode(raw))
                    outputs = self.attribute(decision)
                    if not all(item["written"] for item in outputs):
                        return {**result, "reason": "ATTRIBUTION_WRITE_UNAVAILABLE"}
                    end = offset + len(raw)
                    head, tail = anchors(stream, end)
                    with self.consumer.connection() as con:
                        changed = con.execute(
                            (
                                "UPDATE input_state SET offset=?,head=?,tail=? WHERE "
                                "key='ENTRY_FEATURES' AND offset=?"
                            ),
                            (end, head, tail, offset),
                        ).rowcount
                        if changed != 1:
                            raise ValueError("concurrent Micro cursor advanced")
                    offset = end
                    result["processed"] += 1
                    result["records_written"] += len(outputs)
            return {**result, "status": "OK", "reason": "BATCH_LIMIT"}
        except Exception as exc:
            return {**result, "reason": type(exc).__name__ + ":" + str(exc)[:160]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sources", type=Path, required=True)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--micro-journal", type=Path, required=True)
    parser.add_argument("--refresh-batches", type=int, default=1)
    parser.add_argument(
        "--attribution-mode", choices=["FORWARD", "REPLAY_ONLY"], default="FORWARD"
    )
    args = parser.parse_args(argv)
    if not 1 <= args.refresh_batches <= 128:
        parser.error("bounded refresh batches required")
    config = decode(bounded_file(args.sources, 65536))
    raw_sources = config.get("sources")
    if not isinstance(raw_sources, list) or not 1 <= len(raw_sources) <= 4:
        parser.error("source registry")
    sources = tuple(
        SourceSpec(
            text(v["key"], 64),
            text(v["family"], 16),
            Path(v["journal"]),
            Path(v["provenance"]),
            text(v["provenance_sha256"], 64),
            text(v["commit"], 40),
            Path(v["mode_file"]) if v.get("mode_file") else None,
        )
        for v in raw_sources
    )
    owned = args.state_root.resolve()
    micro_parent = args.micro_journal.resolve().parent
    if owned == micro_parent or micro_parent in owned.parents:
        parser.error("state root must be separate from Micro source directory")
    consumer = WatchdogContextConsumer(args.state_root, sources)
    stats = []
    for source in sources:
        for _ in range(args.refresh_batches):
            value = consumer.refresh(source.key)
            if value["status"] == "OK" or value.get("reason") != "BACKLOG":
                break
        stats.append({"source_key": source.key, **value})
    output = WatchdogShadowAttributor(
        consumer, attribution_mode=args.attribution_mode
    ).run_batch(args.micro_journal)
    consumer.close()
    print(canonical({"watchdog": stats, "attribution": output}))
    return 0 if output["status"] == "OK" else 1


if __name__ == "__main__":
    raise SystemExit(main())
