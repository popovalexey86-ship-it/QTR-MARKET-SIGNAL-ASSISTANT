"""Offline, online-causal FAST WATCH alert-policy replay.

This module reads existing events only. It never changes detection, state,
scores, source journals, Telegram state, or trading behavior.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from market_signal_assistant.watchdog.jsonl_io import (
    JsonlLineTooLong,
    read_bounded_line,
)


class FastPolicyEvidenceError(ValueError):
    """Incomplete or conflicting event evidence cannot select an alert."""


@dataclass(frozen=True, slots=True)
class FastPolicyEvent:
    event_id: str
    symbol: str
    event_time: datetime
    available_at: datetime
    detected_at: datetime
    score: float
    types: frozenset[str]
    state_before: str
    state_after: str
    price_change: float | None
    relative_volume: float | None

    @classmethod
    def from_payload(cls, raw: Mapping[str, object]) -> FastPolicyEvent:
        try:
            event_id = raw["event_id"]
            symbol = raw["symbol"]
            event_time = datetime.fromisoformat(str(raw["event_time"]))
            available_at = datetime.fromisoformat(str(raw["available_at"]))
            detected_at = datetime.fromisoformat(str(raw["detected_at"]))
            score_value = raw["anomaly_score"]
            if isinstance(score_value, bool) or not isinstance(
                score_value, (int, float)
            ):
                raise TypeError("score must be numeric")
            score = float(score_value)
            type_values = raw["anomaly_types"]
            if not isinstance(type_values, list) or any(
                not isinstance(item, str) for item in type_values
            ):
                raise TypeError("anomaly types must be strings")
            types = frozenset(type_values)
            features = raw["features"]
            if not isinstance(features, list):
                raise TypeError("features must be a list")
            values = {
                str(item["name"]): float(item["value"])
                for item in features
                if isinstance(item, dict) and item.get("value") is not None
            }
            before = raw["state_before"]
            after = raw["state_after"]
        except (KeyError, TypeError, ValueError, OverflowError) as error:
            raise FastPolicyEvidenceError("Malformed FAST event.") from error
        if not isinstance(event_id, str) or not isinstance(symbol, str):
            raise FastPolicyEvidenceError("Event identity is invalid.")
        if not isinstance(before, str) or not isinstance(after, str):
            raise FastPolicyEvidenceError("Event state is invalid.")
        if not event_id or not symbol or not types or not 0 <= score <= 100:
            raise FastPolicyEvidenceError("Event identity or score is invalid.")
        if any(
            value.tzinfo is None or value.utcoffset() is None
            for value in (event_time, available_at, detected_at)
        ) or not event_time <= available_at <= detected_at:
            raise FastPolicyEvidenceError("Event chronology is invalid.")
        if any(not math.isfinite(value) for value in values.values()):
            raise FastPolicyEvidenceError("Event feature is nonfinite.")
        return cls(
            event_id,
            symbol.upper(),
            event_time.astimezone(UTC),
            available_at.astimezone(UTC),
            detected_at.astimezone(UTC),
            score,
            types,
            before,
            after,
            values.get("price_change_1"),
            values.get("relative_volume_20"),
        )


@dataclass(frozen=True, slots=True)
class FastPolicyDecision:
    event_id: str
    send: bool
    reason: str
    episode_id: str | None


def iter_event_jsonl(path: Path) -> Iterator[FastPolicyEvent]:
    """Read the immutable journal line by line; reject a damaged final line."""
    with path.open("rb") as stream:
        while True:
            try:
                line = read_bounded_line(stream)
            except JsonlLineTooLong as error:
                raise FastPolicyEvidenceError("Oversized event line.") from error
            if not line:
                break
            if not line.endswith(b"\n"):
                raise FastPolicyEvidenceError("Incomplete or oversized event line.")
            try:
                raw = json.loads(line)
            except (UnicodeDecodeError, ValueError) as error:
                raise FastPolicyEvidenceError("Malformed event JSONL.") from error
            if not isinstance(raw, dict):
                raise FastPolicyEvidenceError("Event JSONL row is not an object.")
            yield FastPolicyEvent.from_payload(raw)


def replay_fast_policy(
    events: Iterable[FastPolicyEvent], *, variant: str
) -> Iterator[FastPolicyDecision]:
    """Replay arrivals only; no outcomes or future candles enter selection.

    ``state_entry`` is a diagnostic comparator. ``pulse`` is a deliberately
    simple candidate, and ``pulse_reversal`` additionally separates opposite
    direction from material escalation. Its escalation rule mirrors the
    existing 15-point/30-minute alert contract. These are research variants,
    not a production notification policy.
    """
    if variant not in {"state_entry", "pulse", "pulse_reversal"}:
        raise ValueError("Unknown FAST policy variant.")
    seen: dict[str, FastPolicyEvent] = {}
    last_event: dict[str, datetime] = {}
    last_sent: dict[str, tuple[datetime, float, int, str]] = {}
    for event in events:
        old = seen.get(event.event_id)
        if old is not None:
            if old != event:
                raise FastPolicyEvidenceError("Conflicting duplicate event_id.")
            yield FastPolicyDecision(event.event_id, False, "DUPLICATE", None)
            continue
        seen[event.event_id] = event
        previous_event = last_event.get(event.symbol)
        if previous_event is not None and event.detected_at < previous_event:
            raise FastPolicyEvidenceError("Per-symbol chronology reversed.")
        last_event[event.symbol] = event.detected_at
        previous = last_sent.get(event.symbol)
        sign = (
            1
            if event.price_change is not None and event.price_change > 0
            else -1 if event.price_change is not None and event.price_change < 0 else 0
        )
        if variant == "state_entry":
            eligible = (
                event.state_after == "WATCH"
                and event.state_before in {"NORMAL", "COOLDOWN"}
                and event.score >= 50
            )
            missing = False
        else:
            missing = event.price_change is None or event.relative_volume is None
            eligible = (
                not missing
                and event.score >= 30
                and {"VOLUME_SHOCK", "PRICE_ACCELERATION"} <= event.types
                and abs(event.price_change or 0) >= 0.002
                and (event.relative_volume or 0) >= 2
            )
        if missing:
            reason = "INCOMPLETE_EVIDENCE"
        elif not eligible:
            reason = "SECONDARY"
        elif previous is not None and event.detected_at - previous[0] < timedelta(
            minutes=65
        ):
            reversal = (
                variant == "pulse_reversal"
                and sign != 0
                and sign != previous[2]
                and event.score >= 50
                and event.detected_at - previous[0] >= timedelta(minutes=5)
            )
            escalation = (
                variant == "pulse_reversal"
                and event.score >= 60
                and event.score >= previous[1] + 15
                and event.detected_at - previous[0] >= timedelta(minutes=30)
            )
            reason = (
                "REVERSAL"
                if reversal
                else "MATERIAL_ESCALATION" if escalation else "UPDATE"
            )
        else:
            reason = "FIRST_EPISODE"
        send = reason in {"FIRST_EPISODE", "REVERSAL", "MATERIAL_ESCALATION"}
        episode_id = (
            event.event_id
            if reason in {"FIRST_EPISODE", "REVERSAL"}
            else previous[3] if previous else None
        )
        if send:
            last_sent[event.symbol] = (
                event.detected_at,
                event.score,
                sign,
                episode_id or event.event_id,
            )
        yield FastPolicyDecision(event.event_id, send, reason, episode_id)
