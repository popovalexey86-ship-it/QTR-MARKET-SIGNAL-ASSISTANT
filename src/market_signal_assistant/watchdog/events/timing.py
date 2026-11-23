"""Append-only write confirmation for V2 event chronology.

The event JSONL is committed first. A missing timing row after a crash is
ambiguous and must stop recovery rather than invent a historical write time.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from market_signal_assistant.watchdog.events.journal import WatchdogEventJournal
from market_signal_assistant.watchdog.events.models import WatchdogEventEvidence
from market_signal_assistant.watchdog.journal import ImmutableJsonlJournal


class EventTimingIntegrityError(ValueError):
    """V2 event and write-confirmation evidence are inconsistent."""


class EventWriteTimingJournal:
    def __init__(self, path: Path) -> None:
        self._journal = ImmutableJsonlJournal(path, id_field="event_id")

    def append(self, event: WatchdogEventEvidence, *, written_at: datetime) -> None:
        if event.schema_version != 2:
            raise EventTimingIntegrityError("Only V2 events have write timing.")
        if written_at.tzinfo is None or written_at.utcoffset() is None:
            raise EventTimingIntegrityError("Write time must be timezone-aware.")
        confirmed = written_at.astimezone(UTC)
        if confirmed < event.detected_at:
            raise EventTimingIntegrityError("Write confirmation precedes detection.")
        self._journal.append(
            event.event_id,
            {
                "schema_version": 1,
                "event_id": event.event_id,
                "journal_written_at": confirmed.isoformat(),
                "detected_at": event.detected_at.isoformat(),
            },
        )

    def assert_complete(self, events: WatchdogEventJournal) -> None:
        self._journal.assert_complete()
        for event in events.iter_records():
            row = self._journal.get(event.event_id)
            if event.schema_version == 1:
                if row is not None:
                    raise EventTimingIntegrityError("V1 event has V2 timing evidence.")
                continue
            if row is None:
                raise EventTimingIntegrityError(
                    f"V2 event lacks write confirmation: {event.event_id}"
                )
            if row.get("schema_version") != 1 or row.get("detected_at") != (
                event.detected_at.isoformat()
            ):
                raise EventTimingIntegrityError("Event timing contract conflicts.")
            written = row.get("journal_written_at")
            if not isinstance(written, str):
                raise EventTimingIntegrityError("Write confirmation is invalid.")
            try:
                timestamp = datetime.fromisoformat(written)
            except ValueError as error:
                raise EventTimingIntegrityError(
                    "Write confirmation is invalid."
                ) from error
            if timestamp.tzinfo is None or timestamp < event.detected_at:
                raise EventTimingIntegrityError("Write chronology is invalid.")
        for row in self._journal.iter_records():
            event_id = row.get("event_id")
            if not isinstance(event_id, str) or events.get(event_id) is None:
                raise EventTimingIntegrityError("Orphan write confirmation.")
