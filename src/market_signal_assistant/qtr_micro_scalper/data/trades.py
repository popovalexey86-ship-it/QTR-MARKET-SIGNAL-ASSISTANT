from __future__ import annotations

import math
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from itertools import islice
from threading import Lock

from market_signal_assistant.qtr_micro_scalper.data.models import (
    PublicTradeEvent,
    TradeSide,
)

Clock = Callable[[], datetime]
TradeIdentity = tuple[str, str]


class IngestStatus(StrEnum):
    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"
    LATE = "late"


@dataclass(frozen=True, slots=True)
class IngestResult:
    status: IngestStatus
    identity: TradeIdentity

    @property
    def accepted(self) -> bool:
        return self.status is IngestStatus.ACCEPTED


@dataclass(frozen=True, slots=True)
class TradeFlowMetrics:
    symbol: str
    as_of: datetime
    buy_notional_1s: float
    sell_notional_1s: float
    delta_1s: float
    delta_5s: float
    delta_15s: float
    delta_60s: float
    cvd_process: float
    cvd_utc_day: float
    cvd_episode: float | None
    trade_count_5s: int
    largest_trade_5s: float
    block_delta_60s: float
    rpi_delta_60s: float
    last_trade_at: datetime | None


@dataclass(frozen=True, slots=True)
class TradeFlowSimulation:
    metrics: TradeFlowMetrics
    accepted_events: int
    duplicate_events: int
    late_events: int


class CvdPITUnavailable(ValueError):
    """Exact PIT state is unavailable; no latest-state fallback is permitted."""


def _cvd_total(prefix: float, values: Iterable[float]) -> float:
    # Preserve baseline arrival-order addition; never subtract future totals.
    for value in values:
        prefix += value
    if not math.isfinite(prefix):
        raise CvdPITUnavailable("CVD arithmetic unavailable.")
    return prefix


class TradeFlowAccumulator:
    """Bounded rolling trades plus PIT-safe cumulative prefixes.

    Event time is exchange_at. Prefixes contain only compacted events; each
    snapshot adds retained primary events <= as_of. Requests before a symbol's
    compacted-through timestamp fail closed. Queries never prune by as_of.
    Process/day/episode scope, block exclusion and RPI inclusion are unchanged.
    """

    def __init__(
        self,
        *,
        retention: timedelta = timedelta(seconds=75),
        clock: Clock | None = None,
        max_events: int = 100_000,
        max_symbols: int = 128,
    ) -> None:
        if retention < timedelta(seconds=60):
            raise ValueError("Trade retention must be at least 60 seconds.")
        if any(
            type(value) is not int or value < 1 for value in (max_events, max_symbols)
        ):
            raise ValueError("Trade state capacities must be positive integers.")
        self._retention = retention
        self._clock = clock or (lambda: datetime.now(UTC))
        self._max_events = max_events
        self._max_symbols = max_symbols
        self._retained_events = 0
        self._capacity_error: str | None = None
        self._symbols: set[str] = set()
        self._events: dict[str, dict[tuple[str, datetime], PublicTradeEvent]] = {}
        self._record_ids: dict[str, dict[str, datetime]] = {}
        self._cvd_process: dict[str, float] = {}
        self._cvd_by_day: dict[tuple[str, date], float] = {}
        self._episode_started_at: dict[str, datetime] = {}
        self._episode_seed_count: dict[str, int] = {}
        self._cvd_episode: dict[str, float] = {}
        self._compacted_through: dict[str, datetime] = {}
        self._lock = Lock()

    @property
    def retention(self) -> timedelta:
        return self._retention

    def ingest(self, event: PublicTradeEvent) -> IngestResult:
        if not isinstance(event, PublicTradeEvent):
            raise TypeError("TradeFlowAccumulator accepts PublicTradeEvent only.")
        identity = (event.symbol, event.trade_id)
        now = self._now()
        with self._lock:
            self._check_capacity_state()
            self._prune_locked(now)
            seen_at = self._record_ids.get(event.symbol, {}).get(event.trade_id)
            if seen_at is not None and seen_at >= now - self._retention:
                return IngestResult(IngestStatus.DUPLICATE, identity)
            if event.exchange_at < now - self._retention:
                return IngestResult(IngestStatus.LATE, identity)
            self._check_symbol_capacity(event.symbol)
            if self._retained_events >= self._max_events:
                self._capacity_error = (
                    "Trade event capacity exceeded; CVD state invalid."
                )
                raise CvdPITUnavailable(self._capacity_error)
            self._symbols.add(event.symbol)
            self._events.setdefault(event.symbol, {})[
                (event.trade_id, event.exchange_at)
            ] = event
            self._record_ids.setdefault(event.symbol, {})[event.trade_id] = (
                event.exchange_at
            )
            self._retained_events += 1
            return IngestResult(IngestStatus.ACCEPTED, identity)

    def metrics(self, symbol: str, *, as_of: datetime) -> TradeFlowMetrics:
        normalized_symbol = _normalize_symbol(symbol)
        normalized_as_of = _normalize_timestamp("Trade metrics as_of", as_of)
        with self._lock:
            self._check_capacity_state()
            self._prune_locked(self._now())
            floor = self._compacted_through.get(normalized_symbol)
            if floor is not None and normalized_as_of < floor:
                raise CvdPITUnavailable("as_of precedes compacted CVD history.")
            events = tuple(
                event
                for event in self._events.get(normalized_symbol, {}).values()
                if event.exchange_at <= normalized_as_of
            )
            primary = tuple(event for event in events if not event.is_block_trade)
            primary_1s = _window(primary, normalized_as_of, seconds=1)
            primary_5s = _window(primary, normalized_as_of, seconds=5)
            primary_15s = _window(primary, normalized_as_of, seconds=15)
            primary_60s = _window(primary, normalized_as_of, seconds=60)
            all_60s = _window(events, normalized_as_of, seconds=60)
            episode_cvd = self._episode_cvd_locked(
                normalized_symbol, normalized_as_of, primary
            )
            return TradeFlowMetrics(
                symbol=normalized_symbol,
                as_of=normalized_as_of,
                buy_notional_1s=sum(
                    event.quote_notional
                    for event in primary_1s
                    if event.side is TradeSide.BUY
                ),
                sell_notional_1s=sum(
                    event.quote_notional
                    for event in primary_1s
                    if event.side is TradeSide.SELL
                ),
                delta_1s=_delta(primary_1s),
                delta_5s=_delta(primary_5s),
                delta_15s=_delta(primary_15s),
                delta_60s=_delta(primary_60s),
                cvd_process=_cvd_total(
                    self._cvd_process.get(normalized_symbol, 0.0),
                    (_signed_notional(event) for event in primary),
                ),
                cvd_utc_day=_cvd_total(
                    self._cvd_by_day.get(
                        (normalized_symbol, normalized_as_of.date()), 0.0
                    ),
                    (
                        _signed_notional(event)
                        for event in primary
                        if event.exchange_at.date() == normalized_as_of.date()
                    ),
                ),
                cvd_episode=episode_cvd,
                trade_count_5s=len(primary_5s),
                largest_trade_5s=max(
                    (event.quote_notional for event in primary_5s), default=0.0
                ),
                block_delta_60s=_delta(
                    tuple(event for event in all_60s if event.is_block_trade)
                ),
                rpi_delta_60s=_delta(
                    tuple(event for event in all_60s if event.is_rpi_trade)
                ),
                last_trade_at=max(
                    (event.exchange_at for event in primary), default=None
                ),
            )

    def start_episode(self, symbol: str, *, at: datetime) -> None:
        normalized_symbol = _normalize_symbol(symbol)
        normalized_at = _normalize_timestamp("Episode start", at)
        with self._lock:
            self._check_capacity_state()
            self._prune_locked(self._now())
            floor = self._compacted_through.get(normalized_symbol)
            if floor is not None and normalized_at <= floor:
                raise CvdPITUnavailable(
                    "Episode boundary crosses compacted CVD history."
                )
            self._check_symbol_capacity(normalized_symbol)
            self._symbols.add(normalized_symbol)
            self._episode_started_at[normalized_symbol] = normalized_at
            self._cvd_episode[normalized_symbol] = 0.0
            self._episode_seed_count[normalized_symbol] = len(
                self._events.get(normalized_symbol, {})
            )

    def event_count(self, symbol: str) -> int:
        normalized_symbol = _normalize_symbol(symbol)
        with self._lock:
            self._prune_locked(self._now())
            return len(self._events.get(normalized_symbol, {}))

    def remove_symbol(self, symbol: str) -> None:
        """Release the symbol's subscription-local rolling and cumulative state."""
        normalized_symbol = _normalize_symbol(symbol)
        with self._lock:
            self._retained_events -= len(self._events.pop(normalized_symbol, {}))
            self._record_ids.pop(normalized_symbol, None)
            self._symbols.discard(normalized_symbol)
            self._cvd_process.pop(normalized_symbol, None)
            self._episode_started_at.pop(normalized_symbol, None)
            self._episode_seed_count.pop(normalized_symbol, None)
            self._cvd_episode.pop(normalized_symbol, None)
            self._compacted_through.pop(normalized_symbol, None)
            self._cvd_by_day = {
                key: value
                for key, value in self._cvd_by_day.items()
                if key[0] != normalized_symbol
            }

    def _episode_cvd_locked(
        self, symbol: str, as_of: datetime, primary: tuple[PublicTradeEvent, ...]
    ) -> float | None:
        started = self._episode_started_at.get(symbol)
        if started is None or started > as_of:
            return None
        seed_count = self._episode_seed_count.get(symbol, 0)
        if not seed_count:
            return _cvd_total(
                self._cvd_episode.get(symbol, 0.0),
                (
                    _signed_notional(event)
                    for event in primary
                    if event.exchange_at >= started
                ),
            )
        records = self._events.get(symbol, {})
        # Baseline initializes an episode with sum(), then adds later arrivals.
        # Keep that exact arithmetic order while filtering BOTH groups by as_of.
        seed = _delta(
            tuple(
                event
                for event in islice(records.values(), seed_count)
                if not event.is_block_trade and started <= event.exchange_at <= as_of
            )
        )
        return _cvd_total(
            seed,
            (
                _signed_notional(event)
                for event in islice(records.values(), seed_count, None)
                if not event.is_block_trade and started <= event.exchange_at <= as_of
            ),
        )

    def _check_capacity_state(self) -> None:
        if self._capacity_error is not None:
            raise CvdPITUnavailable(self._capacity_error)

    def _check_symbol_capacity(self, symbol: str) -> None:
        if symbol not in self._symbols and len(self._symbols) >= self._max_symbols:
            self._capacity_error = "Trade symbol capacity exceeded; CVD state invalid."
            raise CvdPITUnavailable(self._capacity_error)

    def _now(self) -> datetime:
        return _normalize_timestamp("Trade collector clock", self._clock())

    def _prune_locked(self, now: datetime) -> None:
        cutoff = now - self._retention
        for symbol, events in tuple(self._events.items()):
            seed_count = self._episode_seed_count.get(symbol, 0)
            seed = tuple(islice(events.values(), seed_count))
            if any(event.exchange_at >= cutoff for event in seed):
                # An episode seed must compact as one initialization batch;
                # do not regroup baseline floating-point addition.
                continue
            # Compact only an arrival-order prefix. An unexpired/future head
            # may retain older events behind it, bounded by max_events. This
            # preserves baseline floating addition and historical stability.
            expired_list = []
            for event in events.values():
                if event.exchange_at >= cutoff:
                    break
                expired_list.append(event)
            expired = tuple(expired_list)
            if not expired:
                continue
            primary = tuple(event for event in expired if not event.is_block_trade)
            if primary:
                floor = max(
                    self._compacted_through.get(symbol, primary[0].exchange_at),
                    *(event.exchange_at for event in primary),
                )
                process = _cvd_total(
                    self._cvd_process.get(symbol, 0.0),
                    (_signed_notional(event) for event in primary),
                )
                day_key = (symbol, floor.date())
                day = _cvd_total(
                    self._cvd_by_day.get(day_key, 0.0),
                    (
                        _signed_notional(event)
                        for event in primary
                        if event.exchange_at.date() == floor.date()
                    ),
                )
                episode_at = self._episode_started_at.get(symbol)
                episode_prefix = self._cvd_episode.get(symbol, 0.0)
                episode_tail = expired
                if seed_count:
                    episode_prefix = _delta(
                        tuple(
                            event
                            for event in seed
                            if not event.is_block_trade
                            and episode_at is not None
                            and event.exchange_at >= episode_at
                        )
                    )
                    episode_tail = expired[seed_count:]
                episode = _cvd_total(
                    episode_prefix,
                    (
                        _signed_notional(event)
                        for event in episode_tail
                        if not event.is_block_trade
                        and episode_at is not None
                        and event.exchange_at >= episode_at
                    ),
                )
                # Commit only after all compacted prefixes have been built safely.
                self._cvd_process[symbol] = process
                self._cvd_by_day = {
                    key: value
                    for key, value in self._cvd_by_day.items()
                    if key[0] != symbol or key == day_key
                }
                self._cvd_by_day[day_key] = day
                if episode_at is not None:
                    self._cvd_episode[symbol] = episode
                self._compacted_through[symbol] = floor
            if seed_count:
                self._episode_seed_count[symbol] = 0
            identities = self._record_ids.get(symbol, {})
            for event in expired:
                del events[(event.trade_id, event.exchange_at)]
                if identities.get(event.trade_id) == event.exchange_at:
                    del identities[event.trade_id]
            self._retained_events -= len(expired)
            if not events:
                del self._events[symbol]
                self._record_ids.pop(symbol, None)


def simulate_trade_flow(
    events: Iterable[PublicTradeEvent],
    *,
    symbol: str,
    as_of: datetime,
    retention: timedelta = timedelta(seconds=75),
    episode_started_at: datetime | None = None,
) -> TradeFlowSimulation:
    """Replay normalized events offline through the production accumulator math."""

    normalized_as_of = _normalize_timestamp("Simulation as_of", as_of)
    accumulator = TradeFlowAccumulator(
        retention=retention,
        clock=lambda: normalized_as_of,
    )
    if episode_started_at is not None:
        accumulator.start_episode(symbol, at=episode_started_at)

    counts = {
        IngestStatus.ACCEPTED: 0,
        IngestStatus.DUPLICATE: 0,
        IngestStatus.LATE: 0,
    }
    ordered_events = sorted(
        events,
        key=lambda event: (event.exchange_at, event.symbol, event.trade_id),
    )
    for event in ordered_events:
        result = accumulator.ingest(event)
        counts[result.status] += 1

    return TradeFlowSimulation(
        metrics=accumulator.metrics(symbol, as_of=normalized_as_of),
        accepted_events=counts[IngestStatus.ACCEPTED],
        duplicate_events=counts[IngestStatus.DUPLICATE],
        late_events=counts[IngestStatus.LATE],
    )


def _window(
    events: tuple[PublicTradeEvent, ...],
    as_of: datetime,
    *,
    seconds: int,
) -> tuple[PublicTradeEvent, ...]:
    cutoff = as_of - timedelta(seconds=seconds)
    return tuple(event for event in events if cutoff <= event.exchange_at <= as_of)


def _delta(events: tuple[PublicTradeEvent, ...]) -> float:
    return sum(_signed_notional(event) for event in events)


def _signed_notional(event: PublicTradeEvent) -> float:
    if event.side is TradeSide.BUY:
        return event.quote_notional
    return -event.quote_notional


def _normalize_symbol(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Trade symbol cannot be empty.")
    return value.strip().upper()


def _normalize_timestamp(name: str, value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError(f"{name} must be timezone-aware.")
    if value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware.")
    return value.astimezone(UTC)
