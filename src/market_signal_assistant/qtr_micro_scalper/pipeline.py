from __future__ import annotations

import asyncio
import hashlib
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import TypeAlias

from market_signal_assistant.qtr_micro_scalper.control_models import (
    MAX_SYMBOLS,
    MAX_TEXT,
    RuntimeDetails,
)
from market_signal_assistant.qtr_micro_scalper.cost_aware_execution import (
    CostAwareExecutionShadowRuntime,
    CostAwareMetrics,
)
from market_signal_assistant.qtr_micro_scalper.data.liquidity import (
    LiquidityBookFrame,
    LiquidityIntelligenceLayer,
)
from market_signal_assistant.qtr_micro_scalper.data.market_state import (
    MarketStateEngine,
)
from market_signal_assistant.qtr_micro_scalper.data.models import (
    LiquidationEvent,
    OrderBookEvent,
    PublicTradeEvent,
)
from market_signal_assistant.qtr_micro_scalper.data.orderbook import (
    OrderBookProcessResult,
    OrderBookProcessStatus,
    OrderBookState,
)
from market_signal_assistant.qtr_micro_scalper.data.trades import (
    IngestStatus,
    TradeFlowAccumulator,
)
from market_signal_assistant.qtr_micro_scalper.dynamic_targets import (
    DynamicUniverseSnapshot,
    DynamicVerifiedTargetManager,
)
from market_signal_assistant.qtr_micro_scalper.holding_experiment import (
    HoldingExperimentRuntime,
)
from market_signal_assistant.qtr_micro_scalper.inplay_bridge import ScalperTarget
from market_signal_assistant.qtr_micro_scalper.lifecycle_bridge import (
    LiveShadowLifecycleBridge,
)
from market_signal_assistant.qtr_micro_scalper.live.collector import (
    ManagedMarketStream,
    UnifiedMarketDataCollector,
    UnifiedSubscriptionMetrics,
    WebSocketFactory,
    default_websocket_factory,
)
from market_signal_assistant.qtr_micro_scalper.live.liquidations_ws import (
    LiquidationCollector,
)
from market_signal_assistant.qtr_micro_scalper.live.orderbook_ws import (
    OrderBookCollector,
)
from market_signal_assistant.qtr_micro_scalper.live.trades_ws import (
    PublicTradeCollector,
)
from market_signal_assistant.qtr_micro_scalper.micro_profit_experiment import (
    ContinuationEvidence,
    MicroProfitExperimentRuntime,
    MicroProfitRecord,
)
from market_signal_assistant.qtr_micro_scalper.orchestrator import (
    ShadowAnalysisInput,
    ShadowOrchestrator,
)
from market_signal_assistant.qtr_micro_scalper.protected_runner_experiment import (
    ProtectedRunnerRuntime,
)
from market_signal_assistant.qtr_micro_scalper.scoring import (
    ScalperScore,
    ScalperScoringEngine,
)
from market_signal_assistant.qtr_micro_scalper.setup_context import (
    PriceContext,
    SetupContextEngine,
)
from market_signal_assistant.qtr_micro_scalper.shadow_decision import ShadowTrade
from market_signal_assistant.qtr_micro_scalper.snapshot import (
    MicrostructureSnapshotBuilder,
    MicrostructureSnapshotBundle,
    SnapshotReadiness,
)

MarketDataEvent: TypeAlias = PublicTradeEvent | OrderBookEvent | LiquidationEvent
PriceContextProvider: TypeAlias = Callable[[str, datetime, float], PriceContext | None]
TargetProvider: TypeAlias = Callable[[str, datetime], ScalperTarget | None]
OrderBookStateProvider: TypeAlias = Callable[[str], OrderBookState]


class PipelineErrorReason(StrEnum):
    TARGET_REFRESH_FAILURE = "target_refresh_failure"
    ENQUEUE_BEFORE_START = "enqueue_before_start"
    MARKET_QUEUE_FULL = "market_queue_full"
    UNSUPPORTED_SYMBOL = "unsupported_symbol"
    PERSISTENCE_FAILURE = "persistence_failure"
    ISOLATED_PROCESSING_FAILURE = "isolated_processing_failure"
    BACKGROUND_TASK_FAILURE = "background_task_failure"


class PipelineEventType(StrEnum):
    MARKET_DATA_RECEIVED = "MARKET_DATA_RECEIVED"
    SNAPSHOT_READY = "SNAPSHOT_READY"
    SCORE_CREATED = "SCORE_CREATED"
    SHADOW_DECISION = "SHADOW_DECISION"
    JOURNAL_UPDATED = "JOURNAL_UPDATED"


@dataclass(frozen=True, slots=True)
class LiveShadowPipelineConfig:
    aggressive_notional_baseline: float = 1_000.0
    maximum_book_age_ms: float = 1_000.0
    maximum_trade_age_ms: float = 750.0
    liquidation_retention_count: int = 500
    event_deduplication_capacity: int = 100_000
    event_retention_capacity: int = 10_000
    queue_capacity: int = 10_000
    retired_symbol_capacity: int = 1_000

    def __post_init__(self) -> None:
        for name, value in (
            ("aggressive notional baseline", self.aggressive_notional_baseline),
            ("maximum book age", self.maximum_book_age_ms),
            ("maximum trade age", self.maximum_trade_age_ms),
        ):
            if value <= 0:
                raise ValueError(f"Pipeline {name} must be positive.")
        for name, value in (
            ("liquidation retention", self.liquidation_retention_count),
            ("event deduplication capacity", self.event_deduplication_capacity),
            ("event retention capacity", self.event_retention_capacity),
            ("queue capacity", self.queue_capacity),
            ("retired symbol capacity", self.retired_symbol_capacity),
        ):
            if isinstance(value, bool) or value < 1:
                raise ValueError(f"Pipeline {name} must be positive.")


@dataclass(frozen=True, slots=True)
class LiveShadowPipelineEvent:
    event_id: str
    sequence: int
    event_type: PipelineEventType
    occurred_at: datetime
    symbol: str
    message: str


@dataclass(frozen=True, slots=True)
class PipelineProcessResult:
    symbol: str
    accepted: bool
    snapshot: MicrostructureSnapshotBundle | None
    score: ScalperScore | None
    trade: ShadowTrade | None
    events: tuple[LiveShadowPipelineEvent, ...]
    reason: str
    error: str | None = None


@dataclass(frozen=True, slots=True)
class LiveShadowPipelineMetrics:
    market_events_received: int
    duplicate_events_suppressed: int
    snapshots_ready: int
    scores_created: int
    shadow_decisions: int
    journal_updates: int
    stale_data_suppressed: int
    errors: int
    active_symbols: int

    target_refreshes: int = 0
    eligible_verified_symbols: int = 0
    desired_symbols: int = 0
    protected_trade_symbols: int = 0
    symbols_added: int = 0
    symbols_removed: int = 0
    subscribe_operations: int = 0
    unsubscribe_operations: int = 0
    subscription_errors: int = 0
    active_topics: int = 0
    last_target_refresh_at: datetime | None = None
    retired_symbol_tombstones: int = 0
    queue_depth: int = 0
    retained_events: int = 0
    background_error: str | None = None
    holding_experiment_active_groups: int = 0
    holding_experiment_active_variants: int = 0
    holding_experiment_protected_symbols: int = 0
    holding_experiment_capacity_rejections: int = 0
    holding_experiment_errors: int = 0
    holding_experiment_warning: str | None = None
    micro_profit_active_groups: int = 0
    micro_profit_active_variants: int = 0
    micro_profit_protected_symbols: int = 0
    micro_profit_capacity_rejections: int = 0
    micro_profit_errors: int = 0
    micro_profit_warning: str | None = None
    protected_runner_active_branches: int = 0
    protected_runner_protected_symbols: int = 0
    protected_runner_capacity_rejections: int = 0
    protected_runner_errors: int = 0
    protected_runner_warning: str | None = None
    cost_aware_enabled: bool = False
    cost_aware_active_trades: int = 0
    cost_aware_retained_quotes: int = 0
    cost_aware_records_written: int = 0
    cost_aware_queue_depth: int = 0
    cost_aware_dropped_commands: int = 0
    cost_aware_errors: int = 0
    cost_aware_warning: str | None = None
    # Process-local diagnostics v1; fixed cardinality, no event/exception payloads.
    error_reason_counts: tuple[tuple[PipelineErrorReason, int], ...] = ()
    last_error_reason: PipelineErrorReason | None = None
    last_error_exception: str = "NONE"


@dataclass(frozen=True, slots=True)
class _QueuedEvent:
    event: MarketDataEvent
    already_applied: bool


class LiveShadowPipeline:
    """Async, public-data-only bridge into the V2 shadow orchestrator."""

    def __init__(
        self,
        *,
        symbols: Iterable[str],
        price_context_provider: PriceContextProvider,
        target_provider: TargetProvider | None = None,
        config: LiveShadowPipelineConfig | None = None,
        trade_flow: TradeFlowAccumulator | None = None,
        orderbook_state_provider: OrderBookStateProvider | None = None,
        liquidity_layer: LiquidityIntelligenceLayer | None = None,
        market_state_engine: MarketStateEngine | None = None,
        setup_context_engine: SetupContextEngine | None = None,
        snapshot_builder: MicrostructureSnapshotBuilder | None = None,
        scoring_engine: ScalperScoringEngine | None = None,
        orchestrator: ShadowOrchestrator | None = None,
        lifecycle_bridge: LiveShadowLifecycleBridge | None = None,
        market_collector: ManagedMarketStream | None = None,
        dynamic_target_manager: DynamicVerifiedTargetManager | None = None,
        subscription_controller: UnifiedMarketDataCollector | None = None,
        holding_experiment: HoldingExperimentRuntime | None = None,
        micro_profit_experiment: MicroProfitExperimentRuntime | None = None,
        protected_runner: ProtectedRunnerRuntime | None = None,
        cost_aware_execution: CostAwareExecutionShadowRuntime | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        normalized = tuple(
            dict.fromkeys(
                symbol.strip().upper() for symbol in symbols if symbol.strip()
            )
        )
        if not normalized and dynamic_target_manager is None:
            raise ValueError("Live shadow pipeline requires at least one symbol.")
        self._symbols = set(normalized)
        self._price_context = price_context_provider
        self._target_provider = target_provider
        self._config = config or LiveShadowPipelineConfig()
        self._clock = clock or (lambda: datetime.now(UTC))
        self._trade_flow = trade_flow or TradeFlowAccumulator(clock=self._clock)
        self._owned_books = {
            symbol: OrderBookState(
                symbol,
                depth=50,
                require_contiguous_update_ids=False,
            )
            for symbol in normalized
        }
        self._book_provider = orderbook_state_provider or self._owned_books.__getitem__
        self._liquidity = liquidity_layer or LiquidityIntelligenceLayer()
        self._market_state = market_state_engine or MarketStateEngine()
        self._setup_context = setup_context_engine or SetupContextEngine()
        self._snapshots = snapshot_builder or MicrostructureSnapshotBuilder()
        self._scoring = scoring_engine or ScalperScoringEngine()
        self._orchestrator = orchestrator or ShadowOrchestrator()
        self._lifecycle = lifecycle_bridge or LiveShadowLifecycleBridge(
            self._orchestrator
        )
        self._market_collector = market_collector
        self._dynamic_targets = dynamic_target_manager
        self._subscription_controller = subscription_controller
        self._holding_experiment = holding_experiment
        self._micro_profit_experiment = micro_profit_experiment
        self._protected_runner = protected_runner
        self._cost_aware_execution = cost_aware_execution
        self._cost_aware_errors = 0
        self._cost_aware_warning: str | None = None
        self._micro_evidence: dict[str, ContinuationEvidence] = {}
        self._previous_frames: dict[str, LiquidityBookFrame] = {}
        self._current_frames: dict[str, LiquidityBookFrame] = {}
        self._liquidations: dict[str, list[LiquidationEvent]] = {}
        self._seen_events: dict[str, None] = {}
        self._registered_provider_targets: set[str] = set()
        self._symbol_locks = {symbol: asyncio.Lock() for symbol in normalized}
        self._retired_symbols: dict[str, None] = {}
        self._events: deque[LiveShadowPipelineEvent] = deque(
            maxlen=self._config.event_retention_capacity
        )
        self._sequence = 0
        self._received = 0
        self._duplicates = 0
        self._snapshots_ready = 0
        self._scores_created = 0
        self._shadow_decisions = 0
        self._journal_updates = 0
        self._stale = 0
        self._errors = 0
        self._error_reason_counts = dict.fromkeys(PipelineErrorReason, 0)
        self._last_error_reason: PipelineErrorReason | None = None
        self._last_error_exception = "NONE"
        self._queue: asyncio.Queue[_QueuedEvent] | None = None
        self._worker: asyncio.Task[None] | None = None
        self._target_refresh_task: asyncio.Task[None] | None = None
        self._target_refresh_stop = asyncio.Event()
        self._universe_lock = asyncio.Lock()
        self._background_error: str | None = None
        self._holding_experiment_errors = 0
        self._holding_experiment_warning: str | None = None
        self._micro_profit_errors = 0
        self._micro_profit_warning: str | None = None
        self._protected_runner_errors = 0
        self._protected_runner_warning: str | None = None

    @classmethod
    def with_live_collectors(
        cls,
        *,
        symbols: Iterable[str],
        price_context_provider: PriceContextProvider,
        target_provider: TargetProvider | None = None,
        websocket_factory: WebSocketFactory = default_websocket_factory,
        orchestrator: ShadowOrchestrator | None = None,
        config: LiveShadowPipelineConfig | None = None,
        clock: Callable[[], datetime] | None = None,
        dynamic_target_manager: DynamicVerifiedTargetManager | None = None,
        holding_experiment: HoldingExperimentRuntime | None = None,
        micro_profit_experiment: MicroProfitExperimentRuntime | None = None,
        protected_runner: ProtectedRunnerRuntime | None = None,
        cost_aware_execution: CostAwareExecutionShadowRuntime | None = None,
    ) -> LiveShadowPipeline:
        """Compose lazy Bybit public streams without opening a connection."""

        normalized = tuple(
            dict.fromkeys(
                symbol.strip().upper() for symbol in symbols if symbol.strip()
            )
        )
        selected_clock = clock or (lambda: datetime.now(UTC))
        accumulator = TradeFlowAccumulator(clock=selected_clock)
        holder: list[LiveShadowPipeline] = []

        def applied_sink(event: MarketDataEvent) -> None:
            holder[0].enqueue_event(event, already_applied=True)

        def cost_book_sink(
            event: OrderBookEvent, result: OrderBookProcessResult
        ) -> None:
            # Preserve the existing generic sink/Champion acceptance behavior;
            # only execution telemetry consumes the explicit book apply status.
            if result.status is not OrderBookProcessStatus.IGNORED_STALE:
                holder[0]._cost_observe_book(event)

        def liquidation_sink(event: LiquidationEvent) -> None:
            holder[0].enqueue_event(event)

        trades = PublicTradeCollector(
            normalized,
            accumulator,
            websocket_factory=websocket_factory,
            event_sink=applied_sink,
        )
        books = OrderBookCollector(
            normalized,
            websocket_factory=websocket_factory,
            event_sink=applied_sink,
            book_observer=cost_book_sink if cost_aware_execution is not None else None,
        )
        liquidations = LiquidationCollector(
            normalized,
            liquidation_sink,
            websocket_factory=websocket_factory,
        )
        unified = UnifiedMarketDataCollector(
            (trades, books, liquidations),
            dynamic_streams=(trades, books, liquidations),
        )
        pipeline = cls(
            symbols=normalized,
            price_context_provider=price_context_provider,
            target_provider=target_provider,
            config=config,
            trade_flow=accumulator,
            orderbook_state_provider=books.state,
            orchestrator=orchestrator,
            market_collector=unified,
            clock=selected_clock,
            dynamic_target_manager=dynamic_target_manager,
            subscription_controller=unified,
            holding_experiment=holding_experiment,
            micro_profit_experiment=micro_profit_experiment,
            protected_runner=protected_runner,
            cost_aware_execution=cost_aware_execution,
        )
        holder.append(pipeline)
        return pipeline

    def register_target(self, target: ScalperTarget, *, observed_at: datetime) -> bool:
        discovered = self._orchestrator.discover_target(
            target,
            observed_at=observed_at,
        )
        if not discovered.accepted:
            return False
        return self._orchestrator.activate_target(
            target.symbol,
            activated_at=observed_at,
        ).accepted

    async def refresh_targets(self) -> DynamicUniverseSnapshot | None:
        manager = self._dynamic_targets
        if manager is None:
            return None
        protected = set(self._lifecycle.tracked_symbols())
        if self._holding_experiment is not None:
            protected.update(self._holding_experiment.protected_symbols())
        if self._micro_profit_experiment is not None:
            protected.update(self._micro_profit_experiment.protected_symbols())
        if self._protected_runner is not None:
            protected.update(self._protected_runner.protected_symbols())
        if self._cost_aware_execution is not None:
            try:
                # This observer has no independent holding horizon. Worker lag
                # must never retain a symbol after Champion lifecycle completion.
                protected.update(
                    set(self._cost_aware_execution.protected_symbols())
                    & set(self._lifecycle.tracked_symbols())
                )
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_cost_aware_error(exc)
        snapshot = manager.refresh(
            at=self._clock(),
            protected_symbols=protected,
        )
        await self.update_symbols(snapshot.active_symbols)
        return snapshot

    async def update_symbols(self, symbols: Iterable[str]) -> None:
        normalized = set(item.strip().upper() for item in symbols if item.strip())
        async with self._universe_lock:
            current = set(self._symbols)
            added = tuple(sorted(normalized - current))
            removed = tuple(sorted(current - normalized))
            if not added and not removed:
                return
            for symbol in added:
                self._owned_books[symbol] = OrderBookState(
                    symbol,
                    depth=50,
                    require_contiguous_update_ids=False,
                )
                self._symbol_locks[symbol] = asyncio.Lock()
                self._retired_symbols.pop(symbol, None)
            try:
                if self._subscription_controller is not None:
                    await self._subscription_controller.update_symbols(
                        tuple(sorted(normalized))
                    )
            except Exception:
                for symbol in added:
                    self._owned_books.pop(symbol, None)
                    self._symbol_locks.pop(symbol, None)
                raise
            for symbol in removed:
                lock = self._symbol_locks.get(symbol)
                if lock is not None:
                    async with lock:
                        self._cleanup_symbol(symbol)
                else:
                    self._cleanup_symbol(symbol)
            self._symbols = normalized

    def control_details(self) -> RuntimeDetails:
        count, trades = self._orchestrator.control_active_trades()
        recent, failures = self._orchestrator.control_recent_events()
        return RuntimeDetails(
            recent_events=recent,
            recent_event_failures=failures,
            active_count=count,
            active=trades,
            symbols=tuple(
                symbol[:MAX_TEXT] for symbol in sorted(self._symbols)[:MAX_SYMBOLS]
            ),
            holding_enabled=(
                self._holding_experiment.enabled if self._holding_experiment else False
            ),
            micro_profit_enabled=(
                self._micro_profit_experiment.enabled
                if self._micro_profit_experiment
                else False
            ),
            protected_runner_enabled=(
                self._protected_runner.enabled if self._protected_runner else False
            ),
        )

    def active_symbols(self) -> tuple[str, ...]:
        return tuple(sorted(self._symbols))

    def dynamic_universe_snapshot(self) -> DynamicUniverseSnapshot | None:
        manager = self._dynamic_targets
        return manager.snapshot() if manager is not None else None

    def _cleanup_symbol(self, symbol: str) -> None:
        self._symbol_locks.pop(symbol, None)
        self._owned_books.pop(symbol, None)
        self._previous_frames.pop(symbol, None)
        self._current_frames.pop(symbol, None)
        self._liquidations.pop(symbol, None)
        self._registered_provider_targets.discard(symbol)
        self._micro_evidence.pop(symbol, None)
        self._trade_flow.remove_symbol(symbol)
        self._retired_symbols.pop(symbol, None)
        self._retired_symbols[symbol] = None
        while len(self._retired_symbols) > self._config.retired_symbol_capacity:
            self._retired_symbols.pop(next(iter(self._retired_symbols)))

    async def _target_refresh_loop(self) -> None:
        manager = self._dynamic_targets
        if manager is None:
            return
        while not self._target_refresh_stop.is_set():
            try:
                await asyncio.wait_for(
                    self._target_refresh_stop.wait(),
                    timeout=manager.settings.refresh_seconds,
                )
            except TimeoutError:
                try:
                    await self.refresh_targets()
                except (OSError, RuntimeError, TypeError, ValueError) as exc:
                    self._record_pipeline_error(
                        PipelineErrorReason.TARGET_REFRESH_FAILURE, exc
                    )
            else:
                return

    async def start(self) -> None:
        if self._worker is not None and not self._worker.done():
            return
        self._background_error = None
        self._queue = asyncio.Queue(maxsize=self._config.queue_capacity)
        if self._cost_aware_execution is not None:
            try:
                self._cost_aware_execution.start()
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_cost_aware_error(exc)
        if self._dynamic_targets is not None:
            self._target_refresh_stop.clear()
            await self.refresh_targets()
        if self._holding_experiment is not None:
            try:
                self._holding_experiment.start(at=self._clock())
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_holding_experiment_error(exc)
        if self._micro_profit_experiment is not None:
            try:
                self._micro_profit_experiment.start(at=self._clock())
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_micro_profit_error(exc)
        if self._protected_runner is not None:
            try:
                self._protected_runner.start(at=self._clock())
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_protected_runner_error(exc)
        self._worker = asyncio.create_task(self._consume())
        self._worker.add_done_callback(
            lambda task: self._capture_task_failure("pipeline worker", task)
        )
        if self._market_collector is not None:
            await self._market_collector.start()
        if self._dynamic_targets is not None:
            self._target_refresh_task = asyncio.create_task(self._target_refresh_loop())
            self._target_refresh_task.add_done_callback(
                lambda task: self._capture_task_failure("target refresh", task)
            )

    async def stop(self) -> None:
        self._target_refresh_stop.set()
        refresh_task = self._target_refresh_task
        self._target_refresh_task = None
        if refresh_task is not None:
            refresh_task.cancel()
            await asyncio.gather(refresh_task, return_exceptions=True)
        if self._market_collector is not None:
            await self._market_collector.stop()
        queue = self._queue
        worker = self._worker
        if queue is not None and worker is not None:
            if worker.done():
                self._discard_queued_events(queue)
            else:
                joined = asyncio.create_task(queue.join())
                done, _ = await asyncio.wait(
                    (joined, worker), return_when=asyncio.FIRST_COMPLETED
                )
                if worker in done and not joined.done():
                    joined.cancel()
                    await asyncio.gather(joined, return_exceptions=True)
                    self._discard_queued_events(queue)
        worker = self._worker
        self._worker = None
        self._queue = None
        if worker is not None:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
        self._lifecycle.stop()
        if self._holding_experiment is not None:
            try:
                self._holding_experiment.stop(at=self._clock())
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_holding_experiment_error(exc)
        if self._micro_profit_experiment is not None:
            try:
                self._micro_profit_experiment.stop(at=self._clock())
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_micro_profit_error(exc)
        if self._protected_runner is not None:
            try:
                self._protected_runner.stop(at=self._clock())
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_protected_runner_error(exc)

        if self._cost_aware_execution is not None:
            try:
                await asyncio.to_thread(self._cost_aware_execution.close)
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_cost_aware_error(exc)

    def enqueue_event(
        self,
        event: MarketDataEvent,
        *,
        already_applied: bool = False,
    ) -> None:
        queue = self._queue
        if queue is None:
            self._record_pipeline_error(PipelineErrorReason.ENQUEUE_BEFORE_START)
            return
        if self._background_error is not None:
            raise RuntimeError(self._background_error)
        try:
            queue.put_nowait(_QueuedEvent(event, already_applied))
        except asyncio.QueueFull as exc:
            self._record_pipeline_error(PipelineErrorReason.MARKET_QUEUE_FULL, exc)
            self._background_error = "Live shadow market-data queue is full."
            raise RuntimeError(self._background_error) from exc

    async def process_event(
        self,
        event: MarketDataEvent,
        *,
        already_applied: bool = False,
    ) -> PipelineProcessResult:
        symbol = event.symbol
        async with self._universe_lock:
            symbol_lock = self._symbol_locks.get(symbol)
            if symbol_lock is None:
                retired = symbol in self._retired_symbols
                if not retired:
                    self._record_pipeline_error(PipelineErrorReason.UNSUPPORTED_SYMBOL)
                return PipelineProcessResult(
                    symbol=symbol,
                    accepted=False,
                    snapshot=None,
                    score=None,
                    trade=None,
                    events=(),
                    reason=(
                        "Late event ignored after unsubscribe."
                        if retired
                        else "Symbol is not subscribed by the pipeline."
                    ),
                    error=None if retired else "unsupported_symbol",
                )
            await symbol_lock.acquire()
        try:
            try:
                return self._process_locked(event, already_applied=already_applied)
            except OSError as exc:
                self._record_pipeline_error(
                    PipelineErrorReason.PERSISTENCE_FAILURE, exc
                )
                self._background_error = (
                    f"Critical shadow persistence failure: {type(exc).__name__}: {exc}"
                )
                return PipelineProcessResult(
                    symbol=symbol,
                    accepted=False,
                    snapshot=None,
                    score=None,
                    trade=None,
                    events=(),
                    reason="Critical shadow persistence failed closed.",
                    error=str(exc),
                )
            except (KeyError, RuntimeError, TypeError, ValueError) as exc:
                self._record_pipeline_error(
                    PipelineErrorReason.ISOLATED_PROCESSING_FAILURE, exc
                )
                return PipelineProcessResult(
                    symbol=symbol,
                    accepted=False,
                    snapshot=None,
                    score=None,
                    trade=None,
                    events=(),
                    reason="Market-data event failed in isolated symbol processing.",
                    error=str(exc),
                )
        finally:
            symbol_lock.release()

    def metrics(self) -> LiveShadowPipelineMetrics:
        subscriptions = (
            self._subscription_controller.subscription_metrics
            if self._subscription_controller is not None
            else UnifiedSubscriptionMetrics(0, 0, 0, 0)
        )
        targets = (
            self._dynamic_targets.metrics()
            if self._dynamic_targets is not None
            else None
        )
        experiment = (
            self._holding_experiment.metrics()
            if self._holding_experiment is not None
            else None
        )
        micro_profit = (
            self._micro_profit_experiment.metrics()
            if self._micro_profit_experiment is not None
            else None
        )
        protected_runner = (
            self._protected_runner.metrics()
            if self._protected_runner is not None
            else None
        )
        cost: CostAwareMetrics | None = None
        if self._cost_aware_execution is not None:
            try:
                cost = self._cost_aware_execution.metrics()
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_cost_aware_error(exc)
        return LiveShadowPipelineMetrics(
            market_events_received=self._received,
            duplicate_events_suppressed=self._duplicates,
            snapshots_ready=self._snapshots_ready,
            scores_created=self._scores_created,
            shadow_decisions=self._shadow_decisions,
            journal_updates=self._journal_updates,
            stale_data_suppressed=self._stale,
            errors=self._errors,
            error_reason_counts=tuple(self._error_reason_counts.items()),
            last_error_reason=self._last_error_reason,
            last_error_exception=self._last_error_exception,
            active_symbols=len(self._symbols),
            target_refreshes=targets.target_refreshes if targets else 0,
            eligible_verified_symbols=(
                targets.eligible_verified_symbols if targets else 0
            ),
            desired_symbols=targets.desired_symbols if targets else len(self._symbols),
            protected_trade_symbols=(targets.protected_trade_symbols if targets else 0),
            symbols_added=targets.symbols_added if targets else 0,
            symbols_removed=targets.symbols_removed if targets else 0,
            subscribe_operations=subscriptions.subscribe_operations,
            unsubscribe_operations=subscriptions.unsubscribe_operations,
            subscription_errors=subscriptions.subscription_errors,
            retired_symbol_tombstones=len(self._retired_symbols),
            active_topics=subscriptions.active_topics,
            last_target_refresh_at=(
                targets.last_target_refresh_at if targets else None
            ),
            queue_depth=self._queue.qsize() if self._queue is not None else 0,
            retained_events=len(self._events),
            background_error=self._background_error,
            holding_experiment_active_groups=(
                experiment.active_groups if experiment else 0
            ),
            holding_experiment_active_variants=(
                experiment.active_variants if experiment else 0
            ),
            holding_experiment_protected_symbols=(
                experiment.protected_symbols if experiment else 0
            ),
            holding_experiment_capacity_rejections=(
                experiment.capacity_rejections if experiment else 0
            ),
            holding_experiment_errors=self._holding_experiment_errors,
            holding_experiment_warning=(
                self._holding_experiment_warning
                or (experiment.last_warning if experiment else None)
            ),
            micro_profit_active_groups=(
                micro_profit.active_groups if micro_profit else 0
            ),
            micro_profit_active_variants=(
                micro_profit.active_variants if micro_profit else 0
            ),
            micro_profit_protected_symbols=(
                micro_profit.protected_symbols if micro_profit else 0
            ),
            micro_profit_capacity_rejections=(
                micro_profit.capacity_rejections if micro_profit else 0
            ),
            micro_profit_errors=self._micro_profit_errors,
            micro_profit_warning=(
                self._micro_profit_warning
                or (micro_profit.last_warning if micro_profit else None)
            ),
            protected_runner_active_branches=(
                protected_runner.active_branches if protected_runner else 0
            ),
            protected_runner_protected_symbols=(
                protected_runner.protected_symbols if protected_runner else 0
            ),
            protected_runner_capacity_rejections=(
                protected_runner.capacity_rejections if protected_runner else 0
            ),
            cost_aware_enabled=self._cost_aware_execution is not None,
            cost_aware_active_trades=cost.active_trades if cost else 0,
            cost_aware_retained_quotes=cost.retained_quotes if cost else 0,
            cost_aware_records_written=cost.records_written if cost else 0,
            cost_aware_queue_depth=cost.queue_depth if cost else 0,
            cost_aware_dropped_commands=cost.dropped_commands if cost else 0,
            cost_aware_errors=self._cost_aware_errors + (cost.errors if cost else 0),
            cost_aware_warning=self._cost_aware_warning
            or (cost.last_warning if cost else None),
            protected_runner_errors=self._protected_runner_errors,
            protected_runner_warning=(
                self._protected_runner_warning
                or (protected_runner.last_warning if protected_runner else None)
            ),
        )

    def events(self) -> tuple[LiveShadowPipelineEvent, ...]:
        return tuple(self._events)

    async def _consume(self) -> None:
        queue = self._queue
        if queue is None:
            return
        while True:
            queued = await queue.get()
            try:
                await self.process_event(
                    queued.event,
                    already_applied=queued.already_applied,
                )
            finally:
                queue.task_done()

    def _record_pipeline_error(
        self, reason: PipelineErrorReason, exception: BaseException | None = None
    ) -> None:
        # Never retain exception objects, messages, symbols, or traceback frames.
        self._errors += 1
        self._error_reason_counts[reason] += 1
        self._last_error_reason = reason
        self._last_error_exception = "NONE" if exception is None else "OTHER"
        for kind in (
            asyncio.QueueFull,
            OSError,
            KeyError,
            TypeError,
            ValueError,
            RuntimeError,
        ):
            if issubclass(type(exception), kind):
                self._last_error_exception = kind.__name__
                break

    def background_error(self) -> str | None:
        return self._background_error

    def _capture_task_failure(
        self,
        name: str,
        task: asyncio.Task[None],
    ) -> None:
        if task.cancelled():
            return
        exception = task.exception()
        if exception is None:
            if name == "target refresh" and self._target_refresh_stop.is_set():
                return
            message = f"Critical {name} stopped unexpectedly."
        else:
            message = f"Critical {name} failed: {type(exception).__name__}: {exception}"
        self._record_pipeline_error(
            PipelineErrorReason.BACKGROUND_TASK_FAILURE, exception
        )
        self._background_error = message

    @staticmethod
    def _discard_queued_events(queue: asyncio.Queue[_QueuedEvent]) -> None:
        while True:
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            queue.task_done()

    def _process_locked(
        self,
        event: MarketDataEvent,
        *,
        already_applied: bool,
    ) -> PipelineProcessResult:
        fingerprint = _event_fingerprint(event)
        if fingerprint in self._seen_events:
            self._duplicates += 1
            return PipelineProcessResult(
                symbol=event.symbol,
                accepted=False,
                snapshot=None,
                score=None,
                trade=None,
                events=(),
                reason="Duplicate market-data event suppressed.",
            )
        self._seen_events[fingerprint] = None
        if len(self._seen_events) > self._config.event_deduplication_capacity:
            del self._seen_events[next(iter(self._seen_events))]
        as_of = max(event.exchange_at, event.received_at)
        if not already_applied and not self._apply(event, as_of=as_of):
            self._duplicates += 1
            return PipelineProcessResult(
                symbol=event.symbol,
                accepted=False,
                snapshot=None,
                score=None,
                trade=None,
                events=(),
                reason="Underlying collector rejected a duplicate or stale event.",
            )
        if already_applied and isinstance(event, OrderBookEvent):
            self._capture_book_frame(event.symbol, as_of=as_of)

        if isinstance(event, OrderBookEvent) and not already_applied:
            self._cost_observe_book(event)
        if (
            isinstance(event, PublicTradeEvent)
            and self._cost_aware_execution is not None
        ):
            try:
                self._cost_aware_execution.observe_public_trade(
                    event, observed_at=self._clock()
                )
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_cost_aware_error(exc)
        self._received += 1
        journal_before = self._orchestrator.metrics().journal_records
        lifecycle_results = self._lifecycle.process_event(event)
        if self._holding_experiment is not None:
            try:
                self._holding_experiment.process_event(event)
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_holding_experiment_error(exc)
        lifecycle_error = next(
            (item.error for item in lifecycle_results if item.error is not None),
            None,
        )
        if lifecycle_error is not None:
            raise RuntimeError(lifecycle_error)
        lifecycle_trade = next(
            (
                item.trade
                for item in reversed(lifecycle_results)
                if item.trade is not None
            ),
            None,
        )
        for lifecycle_result in lifecycle_results:
            if lifecycle_result.trade is not None:
                self._cost_sync_trade(lifecycle_result.trade, activation=False)
        micro_records: list[MicroProfitRecord] = []
        if self._micro_profit_experiment is not None:
            try:
                if lifecycle_trade is not None:
                    micro_records.extend(
                        self._micro_profit_experiment.sync_baseline(lifecycle_trade)
                    )
                if isinstance(event, PublicTradeEvent):
                    micro_records.extend(
                        self._micro_profit_experiment.process_event(event)
                    )
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_micro_profit_error(exc)
        if self._protected_runner is not None and isinstance(event, PublicTradeEvent):
            try:
                self._protected_runner.observe_micro_records(
                    micro_records,
                    evidence=self._micro_evidence.get(event.symbol),
                    event=event,
                )
                self._protected_runner.process_event(event)
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_protected_runner_error(exc)
        emitted = [
            self._emit(
                PipelineEventType.MARKET_DATA_RECEIVED,
                occurred_at=as_of,
                symbol=event.symbol,
                semantic_key=fingerprint,
                message="📡 MARKET_DATA_RECEIVED: normalized public event accepted.",
            )
        ]
        prepared = self._prepare_analysis(event.symbol, as_of=as_of)
        if prepared is None:
            self._append_journal_update(
                emitted,
                journal_before=journal_before,
                occurred_at=as_of,
                symbol=event.symbol,
                semantic_key=fingerprint,
            )
            return PipelineProcessResult(
                symbol=event.symbol,
                accepted=True,
                snapshot=None,
                score=None,
                trade=lifecycle_trade,
                events=tuple(emitted),
                reason="Market data accepted; analysis inputs are not ready.",
            )
        analysis, snapshot, score = prepared
        continuation_evidence: ContinuationEvidence | None = None
        continuation_records: tuple[MicroProfitRecord, ...] = ()
        if self._micro_profit_experiment is not None:
            try:
                continuation_evidence = ContinuationEvidence.from_analysis(analysis)
                self._micro_evidence[event.symbol] = continuation_evidence
                continuation_records = self._micro_profit_experiment.update_evidence(
                    continuation_evidence
                )
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_micro_profit_error(exc)
        if self._protected_runner is not None and continuation_evidence is not None:
            try:
                self._protected_runner.update_evidence(continuation_evidence)
                self._protected_runner.observe_micro_records(
                    continuation_records,
                    evidence=continuation_evidence,
                    event=None,
                )
            except (OSError, RuntimeError, ValueError) as exc:
                self._record_protected_runner_error(exc)
        emitted.extend(
            (
                self._emit(
                    PipelineEventType.SNAPSHOT_READY,
                    occurred_at=as_of,
                    symbol=event.symbol,
                    semantic_key=fingerprint,
                    message="💎 SNAPSHOT_READY: all shadow components are fresh.",
                ),
                self._emit(
                    PipelineEventType.SCORE_CREATED,
                    occurred_at=as_of,
                    symbol=event.symbol,
                    semantic_key=f"{fingerprint}|{score.total_score:.12g}",
                    message="🎯 SCORE_CREATED: explainable shadow score created.",
                ),
            )
        )
        decision = self._orchestrator.analyze(analysis)
        if decision.error is not None:
            raise RuntimeError(decision.error)
        self._shadow_decisions += 1
        decision_trade_id = (
            decision.trade.trade_id if decision.trade is not None else "NO_TRADE"
        )
        emitted.append(
            self._emit(
                PipelineEventType.SHADOW_DECISION,
                occurred_at=as_of,
                symbol=event.symbol,
                semantic_key=f"{fingerprint}|{decision_trade_id}",
                message="⚔️ SHADOW_DECISION: no real order authority is present.",
            )
        )
        after_journal = self._orchestrator.metrics().journal_records
        if decision.trade is not None:
            self._lifecycle.activate(decision.trade)
            self._cost_sync_trade(decision.trade, activation=True)
            if self._holding_experiment is not None:
                try:
                    holding_activation = self._holding_experiment.activate(
                        decision.trade,
                        score=(decision.score or score).total_score,
                        market_state=analysis.market_state.state.value,
                        setup_context=analysis.setup_context.decision.value,
                    )
                    if (
                        not holding_activation.accepted
                        and "capacity" in holding_activation.reason.casefold()
                    ):
                        self._holding_experiment_warning = holding_activation.reason
                except (OSError, RuntimeError, ValueError) as exc:
                    self._record_holding_experiment_error(exc)
            if (
                self._micro_profit_experiment is not None
                and continuation_evidence is not None
            ):
                try:
                    micro_activation = self._micro_profit_experiment.activate(
                        decision.trade,
                        continuation_evidence,
                        score=(decision.score or score).total_score,
                    )
                    if (
                        not micro_activation.accepted
                        and "capacity" in micro_activation.reason.casefold()
                    ):
                        self._micro_profit_warning = micro_activation.reason
                except (OSError, RuntimeError, ValueError) as exc:
                    self._record_micro_profit_error(exc)
        self._append_journal_update(
            emitted,
            journal_before=journal_before,
            occurred_at=as_of,
            symbol=event.symbol,
            semantic_key=fingerprint,
            journal_after=after_journal,
        )
        return PipelineProcessResult(
            symbol=event.symbol,
            accepted=True,
            snapshot=snapshot,
            score=decision.score or score,
            trade=decision.trade or lifecycle_trade,
            events=tuple(emitted),
            reason="Fresh market snapshot processed by the shadow orchestrator.",
        )

    def _record_cost_aware_error(self, exc: Exception) -> None:
        self._cost_aware_errors += 1
        self._cost_aware_warning = f"Cost-aware observer: {type(exc).__name__}: {exc}"[
            :240
        ]

    def _cost_observe_book(self, event: OrderBookEvent) -> None:
        observer = self._cost_aware_execution
        if observer is None:
            return
        try:
            observer.observe_book(
                event, self._book_provider(event.symbol), observed_at=self._clock()
            )
        except (OSError, RuntimeError, ValueError) as exc:
            self._record_cost_aware_error(exc)

    def _cost_sync_trade(self, trade: ShadowTrade, *, activation: bool) -> None:
        observer = self._cost_aware_execution
        if observer is None:
            return
        try:
            if activation:
                observer.sync_trade(trade, observed_at=self._clock())
            else:
                observer.observe_lifecycle(trade, observed_at=self._clock())
        except (OSError, RuntimeError, ValueError) as exc:
            self._record_cost_aware_error(exc)

    def _append_journal_update(
        self,
        emitted: list[LiveShadowPipelineEvent],
        *,
        journal_before: int,
        occurred_at: datetime,
        symbol: str,
        semantic_key: str,
        journal_after: int | None = None,
    ) -> None:
        resolved_after = (
            self._orchestrator.metrics().journal_records
            if journal_after is None
            else journal_after
        )
        if resolved_after <= journal_before:
            return
        self._journal_updates += 1
        emitted.append(
            self._emit(
                PipelineEventType.JOURNAL_UPDATED,
                occurred_at=occurred_at,
                symbol=symbol,
                semantic_key=f"{semantic_key}|{resolved_after}",
                message="📝 JOURNAL_UPDATED: shadow lifecycle persisted.",
            )
        )

    def _apply(self, event: MarketDataEvent, *, as_of: datetime) -> bool:
        if isinstance(event, PublicTradeEvent):
            return self._trade_flow.ingest(event).status is IngestStatus.ACCEPTED
        if isinstance(event, OrderBookEvent):
            result = self._book_provider(event.symbol).process(event)
            if result.status.value.startswith("ignored"):
                return False
            self._capture_book_frame(event.symbol, as_of=as_of)
            return True
        retained = self._liquidations.setdefault(event.symbol, [])
        retained.append(event)
        del retained[: -self._config.liquidation_retention_count]
        return True

    def _capture_book_frame(self, symbol: str, *, as_of: datetime) -> None:
        state = self._book_provider(symbol)
        if not state.ready:
            return
        frame = LiquidityBookFrame.from_state(state, as_of=as_of)
        current = self._current_frames.get(symbol)
        if current is not None:
            self._previous_frames[symbol] = current
        self._current_frames[symbol] = frame

    def _prepare_analysis(
        self,
        symbol: str,
        *,
        as_of: datetime,
    ) -> (
        tuple[
            ShadowAnalysisInput,
            MicrostructureSnapshotBundle,
            ScalperScore,
        ]
        | None
    ):
        previous = self._previous_frames.get(symbol)
        current = self._current_frames.get(symbol)
        if previous is None or current is None:
            return None
        trade_flow = self._trade_flow.metrics(symbol, as_of=as_of)
        current = LiquidityBookFrame.from_state(
            self._book_provider(symbol),
            as_of=as_of,
        )
        if _stale(
            current,
            trade_flow.last_trade_at,
            as_of,
            self._config.maximum_book_age_ms,
            self._config.maximum_trade_age_ms,
        ):
            self._stale += 1
            return None
        liquidity = self._liquidity.analyze(
            previous,
            current,
            trade_flow,
            aggressive_notional_baseline=self._config.aggressive_notional_baseline,
        )
        market_state = self._market_state.assess(
            current,
            trade_flow,
            liquidity,
            assessed_at=as_of,
        )
        if not market_state.ready or current.metrics.mid_price is None:
            return None
        price_context = self._price_context(
            symbol,
            as_of,
            current.metrics.mid_price,
        )
        if price_context is None or not price_context.ready:
            return None
        if (
            self._target_provider is not None
            and symbol not in self._registered_provider_targets
        ):
            target = self._target_provider(symbol, as_of)
            if target is None or not self.register_target(target, observed_at=as_of):
                return None
            self._registered_provider_targets.add(symbol)
        setup_context = self._setup_context.analyze(market_state, price_context)
        score = self._scoring.score(
            market_state,
            liquidity,
            trade_flow,
            current.metrics,
            setup_context,
            setup_context.risk,
        )
        snapshot = self._snapshots.build(
            symbol=symbol,
            generated_at=as_of,
            trade_flow=trade_flow,
            orderbook=current.metrics,
            liquidity=liquidity,
            market_state=market_state,
            setup_context=setup_context,
            scalper_score=score,
        )
        if snapshot.readiness is not SnapshotReadiness.READY:
            return None
        self._snapshots_ready += 1
        self._scores_created += 1
        return (
            ShadowAnalysisInput(
                symbol=symbol,
                generated_at=as_of,
                trade_flow=trade_flow,
                orderbook=current.metrics,
                liquidity=liquidity,
                market_state=market_state,
                setup_context=setup_context,
            ),
            snapshot,
            score,
        )

    def _emit(
        self,
        event_type: PipelineEventType,
        *,
        occurred_at: datetime,
        symbol: str,
        semantic_key: str,
        message: str,
    ) -> LiveShadowPipelineEvent:
        self._sequence += 1
        identity = f"{event_type.value}|{symbol}|{semantic_key}"
        digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:20]
        event = LiveShadowPipelineEvent(
            event_id=f"live-shadow-{digest}",
            sequence=self._sequence,
            event_type=event_type,
            occurred_at=_utc(occurred_at),
            symbol=symbol,
            message=message,
        )
        self._events.append(event)
        return event

    def _record_holding_experiment_error(self, exc: Exception) -> None:
        self._holding_experiment_errors += 1
        self._holding_experiment_warning = (
            f"Holding experiment isolated failure: {type(exc).__name__}: {exc}"
        )

    def _record_micro_profit_error(self, exc: Exception) -> None:
        self._micro_profit_errors += 1
        self._micro_profit_warning = (
            f"Micro profit experiment isolated failure: {type(exc).__name__}: {exc}"
        )

    def _record_protected_runner_error(self, exc: Exception) -> None:
        self._protected_runner_errors += 1
        self._protected_runner_warning = (
            f"Protected runner experiment isolated failure: {type(exc).__name__}: {exc}"
        )


def _event_fingerprint(event: MarketDataEvent) -> str:
    if isinstance(event, PublicTradeEvent):
        identity = f"trade|{event.symbol}|{event.trade_id}"
    elif isinstance(event, OrderBookEvent):
        identity = (
            f"book|{event.symbol}|{event.event_type.value}|{event.update_id}|"
            f"{event.cross_sequence}"
        )
    else:
        identity = (
            f"liquidation|{event.symbol}|{event.exchange_at.isoformat()}|"
            f"{event.side.value}|{event.bankruptcy_price:.12g}|{event.quantity:.12g}"
        )
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def _stale(
    book: LiquidityBookFrame,
    trade_at: datetime | None,
    as_of: datetime,
    maximum_book_age_ms: float,
    maximum_trade_age_ms: float,
) -> bool:
    book_at = book.metrics.book_exchange_at
    if book_at is None or trade_at is None:
        return True
    book_age = (as_of - book_at).total_seconds() * 1_000
    trade_age = (as_of - trade_at).total_seconds() * 1_000
    return (
        book_age < 0
        or trade_age < 0
        or book_age > maximum_book_age_ms
        or trade_age > maximum_trade_age_ms
    )


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Pipeline timestamps must be timezone-aware.")
    return value.astimezone(UTC)
