"""Bounded candidate-only resource and read-only production-source validation.

Run from the authorized worktree; all generated state stays under reports/.
Never instantiate a producer journal or open its SQLite index.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import resource
import tempfile
import time
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from market_signal_assistant.qtr_micro_scalper.watchdog_context import (
    ContextLimits,
    WatchdogContextConsumer,
)
from market_signal_assistant.qtr_micro_scalper.watchdog_context_models import (
    SourceSpec,
    canonical,
    parse_event,
)

ROOT = Path("/opt/qtr/scalper-watchdog-context-shadow-v1")
STANDARD = Path("/opt/qtr/watchdog-shadow-data/watchdog-unified-live-v1-20261120T0921Z")
FAST = Path(
    "/opt/qtr/watchdog-shadow-data/watchdog-fast-watch-v2-retry-20261121T104333Z"
)


def rss() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024


def pin(root: Path, family: str, commit: str) -> SourceSpec:
    provenance = root / "provenance.json"
    with provenance.open("rb") as stream:
        raw = stream.read(65537)
    if len(raw) > 65536:
        raise ValueError("oversized provenance")
    return SourceSpec(
        family.lower(),
        family,
        root / "events/events.jsonl",
        provenance,
        hashlib.sha256(raw).hexdigest(),
        commit,
        root / "state/runtime-mode.json" if family == "STANDARD" else None,
    )


def prefix_hash(path: Path, size: int) -> str:
    result = hashlib.sha256()
    with path.open("rb") as stream:
        remaining = size
        while remaining:
            chunk = stream.read(min(65536, remaining))
            if not chunk:
                raise ValueError("source truncated")
            result.update(chunk)
            remaining -= len(chunk)
    return result.hexdigest()


def synthetic(root: Path) -> dict[str, Any]:
    source = root / "fixture"
    (source / "events").mkdir(parents=True)
    (source / "state").mkdir()
    (source / "state/runtime-mode.json").write_text(
        canonical({"version": 1, "mode": "DETECTION_ONLY"})
    )
    (source / "provenance.json").write_text(
        canonical(
            {
                "version": 1,
                "mode": "DETECTION_ONLY",
                "commit_sha": "a" * 40,
                "data_root": str(source),
                "event_journal": "events/events.jsonl",
            }
        )
    )
    spec = pin(source, "STANDARD", "a" * 40)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    count = 50000
    with spec.journal.open("wb") as stream:
        for i in range(count):
            stamp = start + timedelta(seconds=i)
            raw = {
                "schema_version": 1,
                "symbol": "BTCUSDT",
                "event_id": "watchdog:BTCUSDT:" + stamp.strftime("%Y%m%dT%H%M%S.%fZ"),
                "event_time": stamp.isoformat(),
                "available_at": stamp.isoformat(),
                "detected_at": stamp.isoformat(),
                "anomaly_score": 80.0,
                "anomaly_types": ["COMPRESSION"],
                "state_before": "NORMAL",
                "state_after": "WATCH",
                "universe_tier": "STANDARD",
                "price_at_detection": 10.0,
                "features": [],
            }
            stream.write(canonical(raw).encode() + b"\n")
    limits = ContextLimits(
        events_per_symbol=16,
        matched_events=4,
        retention_seconds=60,
        lookback_seconds=30,
    )
    c = WatchdogContextConsumer(root / "owned", (spec,), limits=limits)
    if c.error:
        raise ValueError(c.error)
    total = 0
    checkpoints: list[dict[str, Any]] = []
    began = time.monotonic()
    for _ in range(300):
        batch = c.refresh(spec.key)
        total += batch["processed"]
        assert batch["processed"] <= limits.batch_rows
        with c.connection() as db:
            retained = db.execute("SELECT count(*) FROM contexts").fetchone()[0]
            symbols = db.execute("SELECT count(*) FROM symbols").fetchone()[0]
        assert retained <= 16 and symbols <= 1
        if not checkpoints or total - checkpoints[-1]["processed"] >= 10000:
            checkpoints.append(
                {"processed": total, "rss_mib": rss(), "retained": retained}
            )
        if batch["status"] == "OK":
            break
        if batch["status"] != "UNAVAILABLE":
            raise ValueError(batch)
    assert total == count
    with c.connection() as db:
        durable = db.execute("SELECT count(*) FROM dedup").fetchone()[0]
    assert durable == count
    assert (
        c.lookup(
            "BTCUSDT",
            attribution_mode="REPLAY_ONLY",
            as_of=start + timedelta(seconds=count),
        )["matched_event_count"]
        == 4
    )
    checkpoints.append({"processed": total, "rss_mib": rss(), "retained": retained})
    growth = checkpoints[-1]["rss_mib"] - checkpoints[0]["rss_mib"]
    assert growth < 32 and rss() < 128
    c.close()
    return {
        "rows": total,
        "source_bytes": spec.journal.stat().st_size,
        "dedup_rows_on_disk": durable,
        "retained_contexts": retained,
        "checkpoints": checkpoints,
        "growth_mib": growth,
        "max_rss_mib": rss(),
        "elapsed_seconds": time.monotonic() - began,
        "limits": asdict(limits),
        "pass": True,
    }


def real(root: Path) -> dict[str, Any]:
    specs = (
        pin(STANDARD, "STANDARD", "66cb0ff72ba0de73d32ca38806d8272c9e858bde"),
        pin(FAST, "FAST", "155411e0bee81e227a014532951b3aa548c10fa8"),
    )
    c = WatchdogContextConsumer(root / "owned", specs)
    if c.error:
        raise ValueError(c.error)
    results = {}
    for source in specs:
        before = source.journal.stat()
        scanned = valid = malformed = maximum = prefix_bytes = 0
        schemas: dict[str, int] = {}
        # Exact bounded prefix, ending only after a complete physical line.
        with source.journal.open("rb") as stream:
            while scanned < 8000 and stream.tell() < min(before.st_size, 64 * 1024**2):
                raw = stream.readline(65537)
                if not raw.endswith(b"\n") or len(raw) > 65536:
                    raise ValueError("partial or oversized frozen prefix")
                maximum = max(maximum, len(raw))
                prefix_bytes += len(raw)
                scanned += 1
                try:
                    parsed, _, _ = parse_event(raw, family=source.family)
                    schema = str(parsed["source_schema_version"])
                    schemas[schema] = schemas.get(schema, 0) + 1
                    valid += 1
                except (ValueError, TypeError, KeyError):
                    malformed += 1
        frozen_hash = prefix_hash(source.journal, prefix_bytes)
        totals = {"processed": 0, "valid": 0, "duplicates": 0, "conflicts": 0}
        for _ in range(128):
            batch = c.refresh(source.key)
            for key in totals:
                totals[key] += batch[key]
            if batch["status"] == "OK":
                break
            if batch["status"] != "UNAVAILABLE" or batch.get("reason") != "BACKLOG":
                raise ValueError(batch)
        else:
            raise ValueError("bounded catchup exhausted")
        with c.connection() as db:
            row = db.execute(
                "SELECT symbol,payload FROM contexts WHERE source=? "
                "ORDER BY eligible DESC LIMIT 1",
                (source.key,),
            ).fetchone()
            unsealed = db.execute(
                "SELECT count(*) FROM dedup WHERE source=? "
                "AND consumer_first_seen_at IS NULL",
                (source.key,),
            ).fetchone()[0]
        assert row is not None and unsealed == 0
        event = json.loads(row["payload"])
        as_of = datetime.fromisoformat(event["detected_at"])
        replay = c.lookup(
            row["symbol"],
            as_of=as_of,
            source_key=source.key,
            attribution_mode="REPLAY_ONLY",
        )
        forward_past = c.lookup(row["symbol"], as_of=as_of, source_key=source.key)
        assert replay["watchdog_context_status"] == "VALID", replay
        assert replay["attribution_mode"] == "REPLAY_ONLY"
        assert replay["availability_to_micro"] == "NOT_AVAILABLE"
        assert forward_past["events"] == [], forward_past
        assert forward_past["availability_to_micro"] == "NOT_AVAILABLE"
        after = source.journal.stat()
        assert (before.st_dev, before.st_ino) == (after.st_dev, after.st_ino)
        assert prefix_hash(source.journal, prefix_bytes) == frozen_hash
        assert malformed == 0 and valid == scanned
        results[source.family] = {
            "source_path": str(source.journal),
            "provenance_path": str(source.provenance),
            "source_bytes_before": before.st_size,
            "source_bytes_after": after.st_size,
            "frozen_prefix_bytes": prefix_bytes,
            "prefix_sha256": frozen_hash,
            "source_device": before.st_dev,
            "source_inode": before.st_ino,
            "prefix_unchanged": True,
            "scanned": scanned,
            "valid": valid,
            "malformed": malformed,
            "maximum_line_bytes": maximum,
            "schema_versions": schemas,
            "consumer_totals": totals,
            "unsealed_dedup_rows": unsealed,
            "provenance": source.metadata(),
            "replay_lookup_example": replay,
            "forward_past_lookup": forward_past,
            "diagnostic_as_of_only": True,
            "max_rss_mib": rss(),
            "pass": True,
        }
    c.close()
    return {"sources": results, "pass": True, "max_rss_mib": rss()}


def main() -> None:
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("mode", choices=["synthetic", "real"])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if Path.cwd().resolve() != ROOT:
        raise ValueError("run only in authorized worktree")
    output = args.output.resolve()
    if ROOT / "reports" not in output.parents:
        raise ValueError("output must remain in candidate reports")
    with tempfile.TemporaryDirectory(
        prefix="watchdog-proof-", dir=ROOT / "reports"
    ) as temporary:
        result = (
            synthetic(Path(temporary))
            if args.mode == "synthetic"
            else real(Path(temporary))
        )
    output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({"pass": result["pass"], "max_rss_mib": result["max_rss_mib"]}))


if __name__ == "__main__":
    main()
