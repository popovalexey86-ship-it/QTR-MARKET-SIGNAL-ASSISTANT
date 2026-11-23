"""Measured detection chronology without changing logical PIT evaluation."""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest
from watchdog_evidence_helpers import NOW, evidence

from market_signal_assistant.watchdog.events.journal import WatchdogEventJournal
from market_signal_assistant.watchdog.events.timing import (
    EventTimingIntegrityError,
    EventWriteTimingJournal,
)
from market_signal_assistant.watchdog.telegram_alert_policy import decide_alert


def _delayed(*, minutes: int = 5):
    logical = evidence()
    actual = NOW + timedelta(minutes=minutes)
    return replace(
        logical,
        schema_version=2,
        market_boundary=NOW,
        evaluation_as_of=NOW,
        evaluated_at=actual,
        detected_at=actual,
    )


def test_delayed_catchup_keeps_stable_id_and_measures_real_detection(
    tmp_path: Path,
) -> None:
    event = _delayed()
    assert event.event_id == evidence().event_id
    assert event.market_boundary == event.evaluation_as_of == NOW
    assert event.detected_at == NOW + timedelta(minutes=5)
    journal = WatchdogEventJournal(tmp_path / "events/events.jsonl")
    timing = EventWriteTimingJournal(tmp_path / "events/write.jsonl")
    assert journal.append(event)
    timing.append(event, written_at=event.detected_at + timedelta(seconds=1))
    timing.assert_complete(journal)
    assert WatchdogEventJournal(journal.path).records() == (event,)
    EventWriteTimingJournal(tmp_path / "events/write.jsonl").assert_complete(
        journal
    )
    assert not journal.append(event)  # restart/replay preserves event ID


def test_crash_between_event_and_write_confirmation_fails_closed(
    tmp_path: Path,
) -> None:
    journal = WatchdogEventJournal(tmp_path / "events/events.jsonl")
    journal.append(_delayed())
    timing = EventWriteTimingJournal(tmp_path / "events/write.jsonl")
    with pytest.raises(EventTimingIntegrityError, match="lacks write confirmation"):
        timing.assert_complete(journal)
    assert len(journal.records()) == 1  # immutable source remains intact


def test_v2_rejects_future_feature_and_retroactive_detection() -> None:
    event = _delayed()
    with pytest.raises(ValueError, match="PIT chronology"):
        replace(event, evaluation_as_of=NOW - timedelta(seconds=1))
    with pytest.raises(ValueError, match="PIT chronology"):
        replace(event, detected_at=NOW)


def test_old_market_boundary_expires_even_if_evaluated_now() -> None:
    event = _delayed(minutes=11)
    decision = decide_alert(
        event, now=event.detected_at.timestamp(), previous=None, sent_last_day=0
    )
    assert decision.reason == "EXPIRED_OR_FUTURE"


def test_v1_legacy_event_remains_compatible_without_timing_row(
    tmp_path: Path,
) -> None:
    journal = WatchdogEventJournal(tmp_path / "events/events.jsonl")
    legacy = evidence()
    journal.append(legacy)
    EventWriteTimingJournal(tmp_path / "events/write.jsonl").assert_complete(
        journal
    )
    assert journal.records() == (legacy,)
