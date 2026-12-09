"""Forward-only top-of-book research observer. No order/network authority.

The pipeline only captures immutable L1 and offers bounded commands without
waiting. A single daemon worker owns quote timelines, attribution and disk I/O.
"""

from __future__ import annotations

import hashlib
import math
import queue
import threading
import weakref
from collections import OrderedDict, deque
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from market_signal_assistant.qtr_micro_scalper.cost_aware_journal import (
    CostAwareJournal,
)
from market_signal_assistant.qtr_micro_scalper.data.models import (
    OrderBookEvent,
    OrderBookEventType,
    PublicTradeEvent,
    TradeSide,
)
from market_signal_assistant.qtr_micro_scalper.data.orderbook import OrderBookState
from market_signal_assistant.qtr_micro_scalper.setup_context import ShadowDirection
from market_signal_assistant.qtr_micro_scalper.shadow_decision import (
    ShadowTrade,
    ShadowTradeEvent,
    ShadowTradeEventType,
    ShadowTradeStage,
)

DEFAULT_COST_AWARE_JOURNAL_PATH = (
    Path(__file__).resolve().parents[3]
    / "data"
    / "qtr_micro_scalper_cost_aware_execution_shadow.jsonl"
)


def utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Cost-aware timestamps must be aware")
    return value.astimezone(UTC)


@dataclass(frozen=True, slots=True)
class CostAwareExecutionConfig:
    maximum_quote_age_ms: float = 1000.0
    maker_fee_rate: float = 0.00020
    taker_fee_rate: float = 0.00055
    maximum_active_trades: int = 256
    maximum_quotes_per_symbol: int = 2048
    maximum_total_quotes: int = 16384
    quote_retention_seconds: float = 900.0
    queue_capacity: int = 2048
    recent_terminal_capacity: int = 1024

    def __post_init__(self) -> None:
        for name in [
            "maximum_quote_age_ms",
            "maker_fee_rate",
            "taker_fee_rate",
            "quote_retention_seconds",
        ]:
            value = getattr(self, name)
            if isinstance(value, bool) or not math.isfinite(value) or value < 0:
                raise ValueError("Invalid cost-aware numeric config")
        if self.maker_fee_rate >= 1 or self.taker_fee_rate >= 1:
            raise ValueError("Fee rates must be fractions")
        if self.quote_retention_seconds * 1000 < self.maximum_quote_age_ms:
            raise ValueError("Quote retention shorter than freshness policy")
        for name, cap in [
            ("maximum_active_trades", 1024),
            ("maximum_quotes_per_symbol", 8192),
            ("maximum_total_quotes", 131072),
            ("queue_capacity", 8192),
            ("recent_terminal_capacity", 10000),
        ]:
            value = getattr(self, name)
            if type(value) is not int or not 1 <= value <= cap:
                raise ValueError("Invalid cost-aware memory cap")

    @property
    def identity(self) -> str:
        import json

        return hashlib.sha256(
            json.dumps(asdict(self), sort_keys=True).encode()
        ).hexdigest()


@dataclass(frozen=True, slots=True)
class TopQuote:
    symbol: str
    exchange_at: datetime
    received_at: datetime
    observed_at: datetime
    update_id: int
    cross_sequence: int | None
    source_event_type: str
    bid: float | None
    ask: float | None
    bid_qty: float | None
    ask_qty: float | None
    valid: bool
    observation_sequence: int = 0
    bid_known_at: datetime | None = None
    ask_known_at: datetime | None = None

    def record(self, at: datetime) -> dict[str, Any]:
        mid = (
            (self.bid + self.ask) / 2
            if self.bid is not None and self.ask is not None
            else None
        )
        return {
            "exchange_at": self.exchange_at.isoformat(),
            "received_at": self.received_at.isoformat(),
            "observed_at": self.observed_at.isoformat(),
            "observation_sequence": self.observation_sequence,
            "bid_known_at": self.bid_known_at.isoformat()
            if self.bid_known_at
            else None,
            "ask_known_at": self.ask_known_at.isoformat()
            if self.ask_known_at
            else None,
            "update_id": self.update_id,
            "cross_sequence": self.cross_sequence,
            "source_event_type": self.source_event_type,
            "bid": self.bid,
            "ask": self.ask,
            "bid_qty": self.bid_qty,
            "ask_qty": self.ask_qty,
            "spread_bps": (self.ask - self.bid) / mid * 10000
            if mid and self.ask is not None and self.bid is not None
            else None,
            "quote_age_ms": (at - self.exchange_at).total_seconds() * 1000,
        }


@dataclass(frozen=True, slots=True)
class CostAwareMetrics:
    active_trades: int = 0
    retained_quotes: int = 0
    protected_symbols: tuple[str, ...] = ()
    capacity_rejections: int = 0
    records_written: int = 0
    duplicate_terminals: int = 0
    errors: int = 0
    dropped_commands: int = 0
    queue_depth: int = 0
    last_warning: str | None = None


@dataclass(slots=True)
class _LifecycleEvidence:
    # Shared signals only; the producer owns the bounded identity registry.
    # A dropped terminal remains evidence even when its queue command is lost.
    admitted: bool = False
    lost_terminal: threading.Event = field(default_factory=threading.Event)
    retired: threading.Event = field(default_factory=threading.Event)


@dataclass(frozen=True, slots=True)
class _TradeCommand:
    trade: ShadowTrade
    observed_at: datetime
    activation: bool
    evidence: _LifecycleEvidence


@dataclass(frozen=True, slots=True)
class _Print:
    symbol: str
    exchange_at: datetime
    received_at: datetime
    side: TradeSide
    price: float
    observed_at: datetime


@dataclass(slots=True)
class _State:
    trade_id: str
    symbol: str
    direction: ShadowDirection
    planned_at: datetime
    known_at: datetime
    expires_at: datetime
    risk: float
    model_entry: float
    known_sequence: int = 0
    incomplete: bool = False
    entry: ShadowTradeEvent | None = None
    entry_quote: dict[str, Any] | None = None
    entry_status: str = "UNPRICED_MISSING_ENTRY"
    maker_level: float | None = None
    maker_placed_at: datetime | None = None
    maker_touch: bool = False
    maker_touch_at: datetime | None = None
    maker_incomplete: bool = False
    maker_through: bool = False
    maker_prints: int = 0
    maker_through_at: datetime | None = None
    observed_through: datetime | None = None
    evidence: _LifecycleEvidence = field(default_factory=_LifecycleEvidence)


@dataclass(frozen=True, slots=True)
class _BookProvenance:
    # Constant space per retained symbol. The watermark also covers deletions
    # and deeper levels newly revealed at L1; it is a conservative upper bound.
    book: weakref.ReferenceType[OrderBookState]
    quote: TopQuote
    watermark: datetime


class CostAwareExecutionShadowRuntime:
    def __init__(
        self,
        path: Path = DEFAULT_COST_AWARE_JOURNAL_PATH,
        config: CostAwareExecutionConfig | None = None,
        *,
        started_at: datetime | None = None,
    ) -> None:
        self.config = config or CostAwareExecutionConfig()
        self.started_at = utc(started_at or datetime.now(UTC))
        self._path = path
        self._queue: queue.Queue[tuple[int, object]] = queue.Queue(
            self.config.queue_capacity
        )
        self._stop = threading.Event()
        self._closed = False
        self._failed = threading.Event()
        # Accepted-apply callback owned, independent of the lossy worker queue.
        self._provenance: OrderedDict[str, _BookProvenance] = OrderedDict()
        self._lifecycle_evidence: dict[str, _LifecycleEvidence] = {}
        self._gap = 0
        self._front_errors = 0
        self._front_warning: str | None = None
        self._snapshot = CostAwareMetrics()
        self._command_sequence = 0
        # Worker-owned objects: never iterated/read by the pipeline thread.
        self._active: dict[str, _State] = {}
        self._quotes: dict[str, deque[TopQuote]] = {}
        self._floors: dict[str, datetime] = {}
        self._recent: dict[str, None] = {}
        self._errors = self._rejections = self._written = self._duplicates = 0
        self._warning: str | None = None
        self._journal: CostAwareJournal | None = None
        self._worker = threading.Thread(
            target=self._run, name="cost-aware-shadow", daemon=True
        )
        self._worker.start()

    def _offer(self, value: object) -> bool:
        if self._closed or self._failed.is_set():
            raise RuntimeError("Cost-aware observer closed")
        try:
            self._queue.put_nowait((self._gap, value))
            return True
        except queue.Full:
            self._gap += 1
            self._front_errors += 1
            self._front_warning = (
                "Cost-aware queue full; evidence gap, Champion unaffected"
            )
            return False

    @staticmethod
    def _check_trade_bounds(trade: ShadowTrade) -> None:
        if (
            len(trade.trade_id) > 256
            or len(trade.symbol) > 32
            or len(trade.events) > 32
        ):
            raise ValueError("Cost-aware trade command bound")
        if any(len(event.reason) > 4096 for event in trade.events):
            raise ValueError("Cost-aware lifecycle reason bound")

    @staticmethod
    def _trade_view(trade: ShadowTrade) -> ShadowTrade:
        # Queue only the required lifecycle identity, not Champion history/reasons.
        entry = next(
            (e for e in trade.events if e.event_type is ShadowTradeEventType.ENTRY),
            None,
        )
        terminal = next(
            (
                e
                for e in reversed(trade.events)
                if e.occurred_at == trade.closed_at
                and e.event_type
                not in {ShadowTradeEventType.ENTRY, ShadowTradeEventType.TP1}
            ),
            None,
        )
        events = tuple(
            replace(e, reason="Cost-aware lifecycle timing")
            for e in (entry, terminal)
            if e is not None
        )
        return replace(trade, events=events)

    def _offer_trade(
        self, trade: ShadowTrade, observed_at: datetime, activation: bool
    ) -> None:
        self._check_trade_bounds(trade)
        observed = utc(observed_at)
        if self._closed or self._failed.is_set():
            raise RuntimeError("Cost-aware observer closed")
        # Single pipeline producer, as for _gap/_provenance. Worker only sets
        # token events, never mutates this dictionary. Sweep is strictly bounded.
        for identity, retired_token in tuple(self._lifecycle_evidence.items()):
            if retired_token.retired.is_set():
                del self._lifecycle_evidence[identity]
        token = self._lifecycle_evidence.get(trade.trade_id)
        if token is None:
            cap = self.config.maximum_active_trades + self.config.queue_capacity + 1
            if len(self._lifecycle_evidence) >= cap:
                raise RuntimeError("Cost-aware lifecycle evidence capacity")
            token = _LifecycleEvidence()
            self._lifecycle_evidence[trade.trade_id] = token
        accepted = self._offer(
            _TradeCommand(self._trade_view(trade), observed, activation, token)
        )
        if not accepted:
            if trade.terminal:
                # Explicit Champion terminal truth, independent of queue delivery.
                # No price/event is reconstructed and no journal row is emitted.
                token.lost_terminal.set()
            # A dropped nonterminal may still share an admitted/pending token.
            # Retire only tokens without any admitted command below.
            if not token.admitted:
                token.retired.set()
        else:
            token.admitted = True

    def sync_trade(self, trade: ShadowTrade, *, observed_at: datetime) -> None:
        self._offer_trade(trade, observed_at, True)

    def observe_lifecycle(self, trade: ShadowTrade, *, observed_at: datetime) -> None:
        self._offer_trade(trade, observed_at, False)

    def observe_public_trade(
        self, event: PublicTradeEvent, *, observed_at: datetime
    ) -> None:
        if len(event.symbol) > 32:
            raise ValueError("Cost-aware symbol bound")
        self._offer(
            _Print(
                event.symbol,
                event.exchange_at,
                event.received_at,
                event.side,
                event.price,
                utc(observed_at),
            )
        )

    def observe_book(
        self, event: OrderBookEvent, state: OrderBookState, *, observed_at: datetime
    ) -> None:
        at = utc(observed_at)
        if len(event.symbol) > 32:
            raise ValueError("Cost-aware symbol bound")
        top = state.top_of_book()
        if top.symbol != event.symbol:
            raise ValueError("Cost-aware book symbol mismatch")
        if top.ready and (
            top.update_id != event.update_id
            or top.exchange_at != event.exchange_at
            or top.cross_sequence != event.cross_sequence
        ):
            return  # Stale event or caller's mutable book already advanced.
        valid = (
            top.ready
            and top.bid is not None
            and top.ask is not None
            and 0 < top.bid.price < top.ask.price
            and top.bid.quantity > 0
            and top.ask.quantity > 0
            and event.received_at <= at
            and event.exchange_at <= at
        )
        previous = self._provenance.pop(event.symbol, None)
        if previous is not None and previous.book() is not state:
            previous = None
        snapshot = event.event_type is OrderBookEventType.SNAPSHOT
        watermark = max(
            event.exchange_at,
            previous.watermark if previous and not snapshot else event.exchange_at,
        )

        def known(is_bid: bool) -> datetime | None:
            level = top.bid if is_bid else top.ask
            if not valid or level is None:
                return None
            if snapshot:
                return event.exchange_at
            if previous is None:
                return None  # Unknown inherited history until a full snapshot.
            prior = previous.quote
            prior_at = prior.bid_known_at if is_bid else prior.ask_known_at
            prior_price = prior.bid if is_bid else prior.ask
            if prior_at is None:
                return None
            updates = event.bids if is_bid else event.asks
            if prior_price == level.price:
                # Quantity changes are evidence too; never move them backwards.
                return (
                    max(prior_at, event.exchange_at)
                    if any(update.price == level.price for update in updates)
                    else prior_at
                )
            return watermark

        bid_known_at, ask_known_at = known(True), known(False)
        self._offer(
            quote := TopQuote(
                event.symbol,
                event.exchange_at,
                event.received_at,
                at,
                event.update_id,
                event.cross_sequence,
                event.event_type.value,
                top.bid.price if valid and top.bid else None,
                top.ask.price if valid and top.ask else None,
                top.bid.quantity if valid and top.bid else None,
                top.ask.quantity if valid and top.ask else None,
                bool(valid),
                bid_known_at=bid_known_at,
                ask_known_at=ask_known_at,
            )
        )
        self._provenance[event.symbol] = _BookProvenance(
            weakref.ref(state), quote, watermark
        )
        while len(self._provenance) > self.config.maximum_active_trades:
            self._provenance.popitem(last=False)

    def metrics(self) -> CostAwareMetrics:
        return replace(
            self._snapshot,
            errors=self._snapshot.errors + self._front_errors,
            dropped_commands=self._gap,
            queue_depth=self._queue.qsize(),
            last_warning=(
                self._snapshot.last_warning
                if self._failed.is_set()
                else self._front_warning or self._snapshot.last_warning
            ),
        )

    def protected_symbols(self) -> tuple[str, ...]:
        return self._snapshot.protected_symbols

    def start(self) -> None:
        """Resume a cleanly stopped observer at the pipeline lifecycle boundary."""
        if not self._closed:
            return
        if self._worker.is_alive():
            raise RuntimeError("Cost-aware previous worker still running")
        if self._failed.is_set():
            raise RuntimeError("Cost-aware failed worker requires explicit recovery")
        # The old worker has released its writer lock. Retain lifecycle identity
        # and durable dedup, but never price across the collector downtime.
        self._invalidate()
        self._quotes.clear()
        self._floors.clear()
        self._provenance.clear()
        self._journal = None
        self._stop.clear()
        self._closed = False
        self._worker = threading.Thread(
            target=self._run, name="cost-aware-shadow", daemon=True
        )
        self._worker.start()

    def flush(self, timeout: float = 5.0) -> None:
        """Explicit testing/shutdown barrier; never invoked by a decision hook."""
        if self._failed.is_set():
            raise RuntimeError("Cost-aware worker failed")
        done = threading.Event()
        try:
            self._queue.put_nowait((self._gap, done))
        except queue.Full as exc:
            raise RuntimeError("Cost-aware flush queue full") from exc
        if not done.wait(timeout):
            raise RuntimeError("Cost-aware flush timeout")

    def close(self, timeout: float = 2.0) -> None:
        self._closed = True
        self._stop.set()
        self._worker.join(timeout)
        if self._worker.is_alive():
            raise RuntimeError(
                "Cost-aware shutdown timeout; no Champion wait in decision path"
            )

    def _publish(self) -> None:
        self._snapshot = CostAwareMetrics(
            len(self._active),
            sum(map(len, self._quotes.values())),
            tuple(sorted({s.symbol for s in self._active.values()})),
            self._rejections,
            self._written,
            self._duplicates,
            self._errors,
            last_warning=self._warning,
        )

    def _run(self) -> None:
        try:
            self._run_worker()
            if not self._stop.is_set():
                raise RuntimeError("Unexpected cost-aware worker return")
        except BaseException as exc:
            # Last-resort thread boundary: failures must never disappear silently.
            self._failed.set()
            self._errors += 1
            self._warning = f"Cost-aware worker failed: {type(exc).__name__}: {exc}"[
                :240
            ]
        finally:
            try:
                if self._journal is not None:
                    self._journal.close()
            except BaseException as exc:
                self._failed.set()
                self._errors += 1
                self._warning = f"Cost-aware worker close failed: {exc}"[:240]
            self._publish()

    def _invalidate(self) -> None:
        for state in self._active.values():
            state.incomplete = True

    def _reclaim(self) -> None:
        for identity, state in tuple(self._active.items()):
            if state.evidence.lost_terminal.is_set():
                # Only actual terminal truth can release an undelivered terminal.
                # Gaps/TTL/entry expiry never establish that a holding is inactive.
                del self._active[identity]
                state.evidence.retired.set()
                if not any(s.symbol == state.symbol for s in self._active.values()):
                    self._quotes.pop(state.symbol, None)
                    self._floors.pop(state.symbol, None)

    def _run_worker(self) -> None:
        try:
            self._journal = CostAwareJournal(self._path, self.config.identity)
        except (OSError, RuntimeError, ValueError) as exc:
            self._errors += 1
            self._warning = str(exc)[:240]
        self._publish()  # Startup failures must be visible even on a quiet market.
        epoch = 0
        while not self._stop.is_set() or not self._queue.empty():
            try:
                current, command = self._queue.get(timeout=0.02)
            except queue.Empty:
                if epoch != self._gap:
                    self._invalidate()
                    self._quotes.clear()
                    self._floors.clear()
                    epoch = self._gap
                self._reclaim()
                self._publish()
                continue
            try:
                self._command_sequence += 1
                if current != epoch:
                    self._invalidate()
                    self._quotes.clear()
                    self._floors.clear()
                    epoch = current
                self._reclaim()
                if isinstance(command, TopQuote):
                    self._book(command)
                elif isinstance(command, _Print):
                    self._print(command)
                elif isinstance(command, _TradeCommand):
                    self._trade(command)
            except (OSError, RuntimeError, ValueError) as exc:
                self._errors += 1
                self._warning = str(exc)[:240]
                self._invalidate()
            finally:
                self._publish()
                self._queue.task_done()
                if isinstance(command, threading.Event):
                    command.set()

    def _book(self, quote: TopQuote) -> None:
        quote = replace(quote, observation_sequence=self._command_sequence)
        states = [
            s
            for s in self._active.values()
            if s.symbol == quote.symbol
            and quote.observed_at >= s.known_at
            and quote.received_at >= s.known_at
        ]
        if not states:
            return
        timeline = self._quotes.setdefault(quote.symbol, deque())
        if timeline and timeline[-1] == quote:
            return
        timeline.append(quote)
        maximum = max(q.exchange_at for q in timeline)
        cutoff = maximum.timestamp() - self.config.quote_retention_seconds
        retained = deque(q for q in timeline if q.exchange_at.timestamp() >= cutoff)
        removed = [
            q.exchange_at for q in timeline if q.exchange_at.timestamp() < cutoff
        ]
        while len(retained) > self.config.maximum_quotes_per_symbol:
            removed.append(retained.popleft().exchange_at)
        if removed:
            self._floors[quote.symbol] = max(
                max(removed), self._floors.get(quote.symbol, max(removed))
            )
        self._quotes[quote.symbol] = retained
        # Independent global cap prevents a many-symbol configuration multiplying
        # per-symbol retention into an unsafe resident footprint.
        while sum(map(len, self._quotes.values())) > self.config.maximum_total_quotes:
            victim = min(self._quotes, key=lambda key: self._quotes[key][0].exchange_at)
            evicted = self._quotes[victim].popleft()
            self._floors[victim] = max(
                evicted.exchange_at, self._floors.get(victim, evicted.exchange_at)
            )
            if not self._quotes[victim]:
                del self._quotes[victim]
        for state in states:
            state.observed_through = max(
                quote.exchange_at, state.observed_through or quote.exchange_at
            )
            if not quote.valid:
                state.maker_incomplete = True
            age = (quote.observed_at - quote.exchange_at).total_seconds() * 1000
            if (
                state.maker_level is None
                and quote.valid
                and quote.observed_at <= state.expires_at
                and age <= self.config.maximum_quote_age_ms
            ):
                state.maker_level = (
                    quote.bid if state.direction is ShadowDirection.LONG else quote.ask
                )
                state.maker_placed_at = quote.observed_at

    def _print(self, item: _Print) -> None:
        e = item
        for state in self._active.values():
            if state.symbol != e.symbol or item.observed_at < state.known_at:
                continue
            state.observed_through = max(
                e.exchange_at, state.observed_through or e.exchange_at
            )
            if e.received_at > item.observed_at:
                state.incomplete = True
                continue
            placed = state.maker_placed_at
            level = state.maker_level
            if (
                placed is None
                or level is None
                or not placed < e.exchange_at <= state.expires_at
            ):
                continue
            state.maker_prints += 1
            side = (
                TradeSide.SELL
                if state.direction is ShadowDirection.LONG
                else TradeSide.BUY
            )
            if e.side is not side:
                continue
            touched = (
                e.price <= level
                if state.direction is ShadowDirection.LONG
                else e.price >= level
            )
            through = (
                e.price < level
                if state.direction is ShadowDirection.LONG
                else e.price > level
            )
            state.maker_touch |= touched
            state.maker_through |= through
            if touched:
                state.maker_touch_at = min(
                    e.exchange_at, state.maker_touch_at or e.exchange_at
                )
            if through:
                state.maker_through_at = min(
                    e.exchange_at, state.maker_through_at or e.exchange_at
                )

    def _quote(
        self, state: _State, at: datetime, observed: datetime
    ) -> tuple[str, dict[str, Any] | None]:
        if state.incomplete or at > observed or at < state.planned_at:
            return "DATA_INCOMPLETE", None
        candidates = [
            q
            for q in self._quotes.get(state.symbol, ())
            if q.exchange_at <= at
            and (q.received_at <= observed or not q.valid)
            and state.known_at <= q.observed_at <= observed
            and q.received_at >= state.known_at
            and q.observation_sequence > state.known_sequence
        ]
        if not candidates:
            return "UNPRICED_NO_PRIOR_QUOTE", None
        quote = max(
            enumerate(candidates), key=lambda pair: (pair[1].exchange_at, pair[0])
        )[1]
        floor = self._floors.get(state.symbol)
        if floor is not None and quote.exchange_at <= floor:
            return "DATA_INCOMPLETE", None
        if not quote.valid:
            return "DATA_INCOMPLETE", None
        if (
            quote.bid_known_at is None
            or quote.ask_known_at is None
            or max(quote.bid_known_at, quote.ask_known_at) > at
        ):
            return "DATA_INCOMPLETE", None
        if (
            at - quote.exchange_at
        ).total_seconds() * 1000 > self.config.maximum_quote_age_ms:
            return "UNPRICED_STALE_QUOTE", quote.record(at)
        return "PRICED", quote.record(at)

    def _trade(self, item: _TradeCommand) -> None:
        trade, observed = item.trade, item.observed_at
        if not trade.terminal and (
            item.evidence.lost_terminal.is_set() or item.evidence.retired.is_set()
        ):
            item.evidence.retired.set()
            return  # Queued pre-terminal views cannot resurrect a known terminal.
        if trade.trade_id in self._recent:
            item.evidence.retired.set()
            if trade.terminal:
                self._duplicates += 1
            return
        state = self._active.get(trade.trade_id)
        if state is None:
            if (
                not trade.terminal
                and len(self._active) >= self.config.maximum_active_trades
            ):
                item.evidence.retired.set()
                self._rejections += 1
                self._warning = "Cost-aware active capacity; Champion unaffected"
                return
            fresh = (
                item.activation
                and trade.stage is ShadowTradeStage.WAITING_ENTRY
                and trade.planned_at >= self.started_at
                and observed >= trade.planned_at
                and observed <= trade.entry_expires_at
            )
            state = _State(
                trade.trade_id,
                trade.symbol,
                trade.direction,
                trade.planned_at,
                observed,
                trade.entry_expires_at,
                trade.risk_per_unit,
                trade.entry_price,
                known_sequence=self._command_sequence,
                incomplete=not fresh,
                evidence=item.evidence,
            )
            if not trade.terminal:
                self._active[trade.trade_id] = state
        if (
            trade.risk_per_unit != state.risk
            or trade.symbol != state.symbol
            or trade.direction != state.direction
        ):
            state.incomplete = True
        if state.entry is None:
            entry = next(
                (e for e in trade.events if e.event_type is ShadowTradeEventType.ENTRY),
                None,
            )
            if entry is not None:
                state.entry = entry
                state.entry_status, state.entry_quote = self._quote(
                    state, entry.occurred_at, observed
                )
        if not trade.terminal:
            return
        terminal = next(
            (
                e
                for e in reversed(trade.events)
                if e.occurred_at == trade.closed_at
                and e.event_type
                not in {ShadowTradeEventType.ENTRY, ShadowTradeEventType.TP1}
            ),
            None,
        )
        exit_status, exit_quote = (
            self._quote(state, terminal.occurred_at, observed)
            if terminal
            else ("DATA_INCOMPLETE", None)
        )
        value = self._record(state, trade, terminal, exit_status, exit_quote, observed)
        try:
            if self._journal is None:
                raise RuntimeError("Cost-aware journal not available")
            if self._journal.append(value):
                self._written += 1
            else:
                self._duplicates += 1
        finally:
            state.evidence.retired.set()
            item.evidence.retired.set()
            self._active.pop(trade.trade_id, None)
            if not any(s.symbol == trade.symbol for s in self._active.values()):
                self._quotes.pop(trade.symbol, None)
                self._floors.pop(trade.symbol, None)
        self._recent[trade.trade_id] = None
        while len(self._recent) > self.config.recent_terminal_capacity:
            self._recent.pop(next(iter(self._recent)))

    def _record(
        self,
        state: _State,
        trade: ShadowTrade,
        terminal: ShadowTradeEvent | None,
        exit_status: str,
        exit_quote: dict[str, Any] | None,
        observed: datetime,
    ) -> dict[str, Any]:
        entry = state.entry_quote
        status = (
            "DATA_INCOMPLETE"
            if state.incomplete
            else state.entry_status
            if state.entry_status != "PRICED"
            else exit_status
        )
        taker_entry = (
            entry["ask" if state.direction is ShadowDirection.LONG else "bid"]
            if state.entry_status == "PRICED" and entry
            else None
        )
        taker_exit = (
            exit_quote["bid" if state.direction is ShadowDirection.LONG else "ask"]
            if exit_status == "PRICED" and exit_quote
            else None
        )
        quantity_entry = (
            entry["ask_qty" if state.direction is ShadowDirection.LONG else "bid_qty"]
            if entry
            else None
        )
        quantity_exit = (
            exit_quote[
                "bid_qty" if state.direction is ShadowDirection.LONG else "ask_qty"
            ]
            if exit_quote
            else None
        )
        fits = (
            quantity_entry is not None
            and quantity_exit is not None
            and min(quantity_entry, quantity_exit) >= 1
        )
        if status == "PRICED" and not fits:
            status = "UNPRICED_INSUFFICIENT_L1"
        gross = fees = net = None
        if status == "PRICED" and taker_entry is not None and taker_exit is not None:
            sign = 1 if state.direction is ShadowDirection.LONG else -1
            gross = (taker_exit - taker_entry) * sign / state.risk
            fees = (taker_entry + taker_exit) * self.config.taker_fee_rate / state.risk
            net = gross - fees
        cutoff = min(trade.closed_at or observed, state.expires_at)
        touched = state.maker_touch_at is not None and state.maker_touch_at <= cutoff
        through = (
            state.maker_through_at is not None and state.maker_through_at <= cutoff
        )
        window_complete = cutoff >= state.expires_at and (
            state.observed_through is not None
            and state.observed_through >= state.expires_at
        )
        maker = (
            "DATA_INCOMPLETE"
            if state.incomplete or state.maker_incomplete
            else "NOT_EVALUATED"
            if state.maker_level is None
            else "TRADED_THROUGH_QUEUE_UNKNOWN"
            if through
            else "TOUCHED_QUEUE_UNKNOWN"
            if touched
            else "NOT_TOUCHED"
            if window_complete and state.maker_prints
            else "DATA_INCOMPLETE"
        )
        return {
            "schema_version": 1,
            "experiment": "COST_AWARE_EXECUTION_SHADOW_V1",
            "attribution_mode": "FORWARD",
            "trade_id": state.trade_id,
            "symbol": state.symbol,
            "direction": state.direction.value,
            "planned_at": state.planned_at.isoformat(),
            "collector_known_at": state.known_at.isoformat(),
            "collector_known_sequence": state.known_sequence,
            "attribution_observed_at": observed.isoformat(),
            "entry_event_at": state.entry.occurred_at.isoformat()
            if state.entry
            else trade.entry_at.isoformat()
            if trade.entry_at
            else None,
            "terminal_event_at": trade.closed_at.isoformat()
            if trade.closed_at
            else None,
            "terminal_event_type": terminal.event_type.value
            if terminal
            else "UNKNOWN_TERMINAL",
            "champion_model_entry_price": state.entry.price
            if state.entry
            else state.model_entry,
            "champion_model_exit_price": terminal.price if terminal else None,
            "risk_per_unit": state.risk,
            "entry_quote": entry,
            "exit_quote": exit_quote,
            "entry_pricing_status": state.entry_status,
            "exit_pricing_status": exit_status,
            "pricing_status": status,
            "taker_entry_price": taker_entry,
            "taker_exit_price": taker_exit,
            "gross_executable_r": gross,
            "fees_r": fees,
            "net_r_taker_taker": net,
            "maximum_quote_age_ms": self.config.maximum_quote_age_ms,
            "maker_fee_rate": self.config.maker_fee_rate,
            "taker_fee_rate": self.config.taker_fee_rate,
            "fee_rate_source": "RESEARCH_SCENARIO",
            "depth_model": "TOP_OF_BOOK_ONLY",
            "quantity_model": "ONE_BASE_UNIT_ENTRY_TERMINAL_ROUND_TRIP",
            "actual_position_size_known": False,
            "one_unit_supported_by_l1": fits,
            "champion_partial_exits_ignored": trade.tp1_hit,
            "maker_feasibility": maker,
            "maker_level": state.maker_level,
            "maker_placed_at": state.maker_placed_at.isoformat()
            if state.maker_placed_at
            else None,
            "maker_window_expires_at": state.expires_at.isoformat(),
            "maker_window_observed_through": state.observed_through.isoformat()
            if state.observed_through
            else None,
            "maker_window_complete": window_complete,
            "maker_observed_prints": state.maker_prints,
            "maker_first_touch_at": state.maker_touch_at.isoformat()
            if touched and state.maker_touch_at
            else None,
            "maker_first_trade_through_at": state.maker_through_at.isoformat()
            if through and state.maker_through_at
            else None,
            "maker_data_coverage": "OBSERVED_PUBLIC_PRINTS_ONLY",
            "maker_queue_position_known": False,
            "maker_fill_proven": False,
            "maker_net_r": None,
            "config_hash": self.config.identity,
        }
