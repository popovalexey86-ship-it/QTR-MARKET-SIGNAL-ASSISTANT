"""Offline FAST policy variants select only information known at each event."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from market_signal_assistant.watchdog.fast_episode_policy import (
    FastPolicyEvent,
    FastPolicyEvidenceError,
    iter_event_jsonl,
    replay_fast_policy,
)

AT = datetime(2026, 11, 21, 12, tzinfo=UTC)


def _event(
    minute: int,
    *,
    change: float = 0.003,
    score: float = 40,
    event_id: str | None = None,
) -> FastPolicyEvent:
    at = AT + timedelta(minutes=minute)
    return FastPolicyEvent(
        event_id or f"watchdog:DOTUSDT:{minute}",
        "DOTUSDT",
        at - timedelta(minutes=1),
        at,
        at + timedelta(seconds=1),
        score,
        frozenset({"VOLUME_SHOCK", "PRICE_ACCELERATION"}),
        "NORMAL",
        "NORMAL",
        change,
        3.0,
    )


def test_pulse_replay_deduplicates_and_limits_same_episode() -> None:
    first = _event(0)
    repeated = _event(1)
    later = _event(66)
    result = list(replay_fast_policy([first, first, repeated, later], variant="pulse"))
    assert [item.reason for item in result] == [
        "FIRST_EPISODE",
        "DUPLICATE",
        "UPDATE",
        "FIRST_EPISODE",
    ]
    assert [item.send for item in result] == [True, False, False, True]
    assert list(replay_fast_policy([first, repeated, later], variant="pulse")) == (
        list(replay_fast_policy([first, repeated, later], variant="pulse"))
    )


def test_opposite_move_can_escape_cooldown_only_after_five_minutes() -> None:
    events = [
        _event(0),
        _event(4, change=-0.004, score=60),
        _event(5, change=-0.004, score=60),
    ]
    decisions = list(replay_fast_policy(events, variant="pulse_reversal"))
    assert [item.reason for item in decisions] == [
        "FIRST_EPISODE",
        "UPDATE",
        "REVERSAL",
    ]
    assert [item.send for item in replay_fast_policy(events, variant="pulse")] == [
        True,
        False,
        False,
    ]


def test_material_escalation_keeps_episode_identity() -> None:
    events = [_event(0), _event(29, score=60), _event(30, score=60)]
    decisions = list(replay_fast_policy(events, variant="pulse_reversal"))
    assert [item.reason for item in decisions] == [
        "FIRST_EPISODE",
        "UPDATE",
        "MATERIAL_ESCALATION",
    ]
    assert decisions[-1].send
    assert decisions[-1].episode_id == decisions[0].episode_id


def test_missing_features_fail_closed_and_conflicting_id_rejected() -> None:
    first = _event(0)
    incomplete = replace(_event(1), relative_volume=None)
    decisions = list(
        replay_fast_policy([first, incomplete], variant="pulse_reversal")
    )
    assert decisions[-1].reason == "INCOMPLETE_EVIDENCE"
    assert not decisions[-1].send
    with pytest.raises(FastPolicyEvidenceError, match="Conflicting duplicate"):
        list(
            replay_fast_policy(
                [first, _event(1, event_id=first.event_id)], variant="pulse"
            )
        )


def test_malformed_and_partial_jsonl_rejected(tmp_path: Path) -> None:
    path = tmp_path / "events.jsonl"
    path.write_bytes(b'{"event_id":"x"}')
    with pytest.raises(FastPolicyEvidenceError, match="Incomplete"):
        list(iter_event_jsonl(path))
    path.write_bytes(b'{"event_id":"x"}\n')
    with pytest.raises(FastPolicyEvidenceError, match="Malformed"):
        list(iter_event_jsonl(path))
