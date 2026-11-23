"Independent Watchdog wire contract. No producer/runtime imports or decisions."

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

MAX_LINE = 65536
MAX_PROVENANCE = 65536
MAX_FEATURES = 32
FEATURES = frozenset(
    {
        "normalized_range_5",
        "range_width_10",
        "range_touch_density_10",
        "relative_volume_20",
        "volume_acceleration_3",
        "price_change_1",
        "price_acceleration",
        "absolute_price_acceleration",
        "realized_volatility_5",
        "open_interest_change",
        "funding_rate",
    }
)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def instant(value: object) -> datetime:
    if not isinstance(value, str) or len(value) > 64:
        raise ValueError("timestamp missing")
    result = datetime.fromisoformat(value)
    if result.tzinfo is None or result.utcoffset() is None:
        raise ValueError("naive timestamp")
    return result.astimezone(UTC)


def micros(value: datetime) -> int:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("naive as_of")
    delta = value.astimezone(UTC) - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds


def text(value: object, maximum: int = 128) -> str:
    if not isinstance(value, str) or not value or len(value) > maximum:
        raise ValueError("invalid bounded text")
    return value


def number(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (float, int)):
        raise ValueError("invalid number")
    result = float(value)
    if not math.isfinite(result):
        raise ValueError("nonfinite number")
    return result


def canonical(value: object) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def digest(value: object) -> str:
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def _pairs(values: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in values:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _constant(value: str) -> None:
    raise ValueError("nonfinite JSON constant: " + value)


def decode(raw: bytes, *, maximum_bytes: int = MAX_LINE) -> dict[str, Any]:
    if len(raw) > maximum_bytes:
        raise ValueError("line limit")
    value = json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant)
    if not isinstance(value, dict):
        raise ValueError("object required")
    return cast(dict[str, Any], value)


def bounded_file(path: Path, limit: int) -> bytes:
    if type(limit) is not int or not 1 <= limit <= MAX_PROVENANCE:
        raise ValueError("invalid bounded metadata read")
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("metadata limit")
    return raw


@dataclass(frozen=True, slots=True)
class SourceSpec:
    key: str
    family: str
    journal: Path
    provenance: Path
    provenance_sha256: str
    commit: str
    mode_file: Path | None = None

    def __post_init__(self) -> None:
        text(self.key, 64)
        if self.family not in {"STANDARD", "FAST", "UNKNOWN"}:
            raise ValueError("source family")
        if not re.fullmatch("[0-9a-f]{40}", self.commit):
            raise ValueError("commit")
        if not re.fullmatch("[0-9a-f]{64}", self.provenance_sha256):
            raise ValueError("provenance pin")
        object.__setattr__(self, "journal", self.journal.resolve())
        object.__setattr__(self, "provenance", self.provenance.resolve())
        if self.mode_file:
            object.__setattr__(self, "mode_file", self.mode_file.resolve())

    @property
    def identity(self) -> str:
        return digest(
            {
                "key": self.key,
                "family": self.family,
                "journal": str(self.journal),
                "provenance": str(self.provenance),
                "provenance_sha256": self.provenance_sha256,
                "commit": self.commit,
                "mode_file": str(self.mode_file) if self.mode_file else None,
            }
        )

    def metadata(self) -> dict[str, Any]:
        raw = bounded_file(self.provenance, MAX_PROVENANCE)
        if hashlib.sha256(raw).hexdigest() != self.provenance_sha256:
            raise ValueError("provenance mutation")
        value = decode(raw)
        if type(value.get("version")) is not int or value["version"] != 1:
            raise ValueError("provenance version")
        if self.family == "STANDARD":
            if (
                value.get("mode") != "DETECTION_ONLY"
                or value.get("commit_sha") != self.commit
            ):
                raise ValueError("STANDARD provenance")
            if (
                Path(text(value.get("data_root"), 1024)).resolve()
                != self.provenance.parent
            ):
                raise ValueError("dataset root")
            if (
                self.provenance.parent / text(value.get("event_journal"), 256)
            ).resolve() != self.journal:
                raise ValueError("journal binding")
            if self.mode_file != self.provenance.parent / "state" / "runtime-mode.json":
                raise ValueError("runtime mode binding")
            if self.provenance.parent not in self.journal.parents:
                raise ValueError("journal escapes dataset")
            if self.mode_file is None:
                raise ValueError("runtime mode missing")
            mode = decode(bounded_file(self.mode_file, 4096))
            if type(mode.get("version")) is not int or mode != {
                "version": 1,
                "mode": "DETECTION_ONLY",
            }:
                raise ValueError("runtime mode mismatch")
        elif self.family == "FAST":
            if self.journal != self.provenance.parent / "events" / "events.jsonl":
                raise ValueError("FAST journal binding")
            if (
                value.get("mode") != "FAST_WATCH_V2_SHADOW"
                or value.get("commit") != self.commit
            ):
                raise ValueError("FAST provenance")
            if (
                value.get("source") != "bybit-public-linear-ws-kline.1-confirmed"
                or value.get("interval") != "1m"
            ):
                raise ValueError("unsupported FAST source")
        else:
            raise ValueError("unsupported source family")
        interval = value.get("interval")
        return {
            "source_identity": self.identity,
            "source_family": self.family,
            "source_release": text(value.get("branch", "UNKNOWN"), 128),
            "source_commit": self.commit,
            "dataset_identity": text(value.get("dataset_id", "UNKNOWN"), 128),
            "provenance_sha256": self.provenance_sha256,
            "source_mode": value["mode"],
            "source_interval": text(interval, 32)
            if interval is not None
            else "UNKNOWN",
            "context_use": "EXPERIMENTAL_CONTEXT_ONLY"
            if self.family == "FAST"
            else "CONTEXT_ONLY",
        }


def parse_event(
    raw: bytes, *, family: str = "STANDARD"
) -> tuple[dict[str, Any], str, int]:
    value = decode(raw)
    if type(value.get("schema_version")) is not int or value["schema_version"] != 1:
        raise ValueError("unsupported event schema")
    symbol = text(value.get("symbol"), 32)
    if not re.fullmatch("[A-Z0-9_-]+", symbol):
        raise ValueError("symbol")
    observed, available, detected = (
        instant(value.get(k)) for k in ["event_time", "available_at", "detected_at"]
    )
    if not observed <= available <= detected:
        raise ValueError("event PIT chronology")
    identity = text(value.get("event_id"), 128)
    if identity != f"watchdog:{symbol}:{detected.strftime('%Y%m%dT%H%M%S.%fZ')}":
        raise ValueError("event identity")
    score = number(value.get("anomaly_score"))
    price = number(value.get("price_at_detection"))
    if not 0 <= score <= 100 or price <= 0:
        raise ValueError("event numeric range")
    detectors = value.get("anomaly_types")
    if not isinstance(detectors, list) or not 1 <= len(detectors) <= 16:
        raise ValueError("detectors bound")
    detector_names = [text(x, 64) for x in detectors]
    features = value.get("features")
    if not isinstance(features, list) or len(features) > MAX_FEATURES:
        raise ValueError("features bound")
    projected = []
    names = set()
    for f in features:
        if not isinstance(f, dict):
            raise ValueError("feature object")
        name = text(f.get("name"), 64)
        if name in names:
            raise ValueError("duplicate feature")
        names.add(name)
        fo, fa = instant(f.get("observed_at")), instant(f.get("available_at"))
        if not fo <= fa <= detected:
            raise ValueError("feature PIT chronology")
        numeric = number(f.get("value"))
        unit = text(f.get("unit"), 32)
        for key in ["baseline_value", "normalized_value"]:
            if f.get(key) is not None:
                number(f[key])
        if name in FEATURES:
            projected.append(
                {
                    "name": name,
                    "value": numeric,
                    "unit": unit,
                    "observed_at": fo.isoformat(),
                    "available_at": fa.isoformat(),
                }
            )
    sequence = value.get("sequence_context", [])
    if not isinstance(sequence, list) or len(sequence) > 256:
        raise ValueError("sequence bound")
    previous = None
    for step in sequence:
        if not isinstance(step, dict):
            raise ValueError("sequence object")
        step_at = instant(step.get("detected_at"))
        if step_at > detected or (previous is not None and step_at < previous):
            raise ValueError("sequence PIT chronology")
        previous = step_at
    tier = text(value.get("universe_tier"), 64)
    if family == "FAST":
        if tier != "FAST_WATCH_SHADOW":
            raise ValueError("FAST wire tier")
    elif family == "STANDARD":
        if tier not in {"CORE", "ACTIVE", "STANDARD", "COLD_START"}:
            raise ValueError("Unified wire tier")
    else:
        raise ValueError("unknown wire family")
    result = {
        "event_id": identity,
        "symbol": symbol,
        "event_time": observed.isoformat(),
        "available_at": available.isoformat(),
        "detected_at": detected.isoformat(),
        "detector_membership": detector_names,
        "watchdog_anomaly_score": score,
        "state_before": text(value.get("state_before"), 64),
        "state_after": text(value.get("state_after"), 64),
        "tier": tier,
        "price_at_detection": price,
        "features": projected,
        "source_schema_version": 1,
    }
    payload_hash = digest(value)
    result["payload_hash"] = payload_hash
    if len(canonical(result).encode()) > 16384:
        raise ValueError("projected payload bound")
    return result, payload_hash, micros(detected)
