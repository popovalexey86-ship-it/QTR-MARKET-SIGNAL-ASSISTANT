from __future__ import annotations

import asyncio
from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest
from test_pipeline import pipeline, trade
from test_scalper_cli import health, observation, service_metrics

from market_signal_assistant.qtr_micro_scalper.cli import format_cli_report
from market_signal_assistant.qtr_micro_scalper.pipeline import (
    LiveShadowPipeline,
    PipelineProcessResult,
)


def assert_error_reason(service: LiveShadowPipeline, reason: str) -> None:
    metrics = service.metrics()
    counts = dict(metrics.error_reason_counts)
    assert len(counts) == 7
    assert sum(counts.values()) == metrics.errors == 1
    assert counts[reason] == 1
    assert metrics.last_error_reason == reason


def test_error_reasons_survive_discarded_consumer_result(tmp_path: Path) -> None:
    async def scenario() -> None:
        service = pipeline(tmp_path)
        await service.start()
        try:
            service.enqueue_event(trade("ETHUSDT"))
            assert service._queue is not None
            await asyncio.wait_for(service._queue.join(), timeout=1)
            metrics = service.metrics()
            assert metrics.errors == 1
            assert service.background_error() is None
            counts = getattr(metrics, "error_reason_counts", None)
            assert counts is not None, (
                "discarded result has no durable-in-process reason"
            )
            assert dict(counts)["unsupported_symbol"] == 1
        finally:
            await service.stop()

    asyncio.run(scenario())


def test_error_reason_enqueue_before_start(tmp_path: Path) -> None:
    service = pipeline(tmp_path)
    service.enqueue_event(trade())
    assert_error_reason(service, "enqueue_before_start")
    assert service.background_error() is None


def test_error_reason_queue_full_preserves_raise(tmp_path: Path) -> None:
    async def scenario() -> None:
        service = pipeline(tmp_path)
        service._queue = asyncio.Queue(maxsize=1)
        service.enqueue_event(trade())
        with pytest.raises(RuntimeError, match="market-data queue is full"):
            service.enqueue_event(trade(trade_id="second"))
        assert_error_reason(service, "market_queue_full")
        assert service.metrics().last_error_exception == "QueueFull"
        assert service._queue.qsize() == 1

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "error", [OSError, KeyError, TypeError, ValueError, RuntimeError]
)
def test_error_reason_processing_preserves_behavior(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: type[Exception]
) -> None:
    async def scenario() -> None:
        service = pipeline(tmp_path)

        def fail(*args: object, **kwargs: object) -> PipelineProcessResult:
            raise error("PRIVATE_PAYLOAD")

        monkeypatch.setattr(service, "_process_locked", fail)
        result = await service.process_event(trade())
        assert not result.accepted and "PRIVATE_PAYLOAD" in (result.error or "")
        assert_error_reason(
            service,
            "persistence_failure"
            if error is OSError
            else "isolated_processing_failure",
        )
        assert (service.background_error() is not None) is (error is OSError)
        metrics = service.metrics()
        assert metrics.last_error_exception == error.__name__
        assert "PRIVATE_PAYLOAD" not in repr(metrics.error_reason_counts)

    asyncio.run(scenario())


def test_error_reason_target_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    async def scenario() -> None:
        service = pipeline(tmp_path)
        service._dynamic_targets = SimpleNamespace(  # type: ignore[assignment]
            settings=SimpleNamespace(refresh_seconds=0.001)
        )

        async def fail() -> None:
            service._target_refresh_stop.set()
            raise ValueError("PRIVATE_PAYLOAD")

        monkeypatch.setattr(service, "refresh_targets", fail)
        await asyncio.wait_for(service._target_refresh_loop(), 1)
        service._dynamic_targets = None
        assert_error_reason(service, "target_refresh_failure")
        assert service.background_error() is None

    asyncio.run(scenario())


@pytest.mark.parametrize("raises", [False, True])
def test_error_reason_background_task(tmp_path: Path, raises: bool) -> None:
    async def scenario() -> None:
        service = pipeline(tmp_path)

        async def worker() -> None:
            if raises:
                raise RuntimeError("PRIVATE_PAYLOAD")

        task = asyncio.create_task(worker())
        if raises:
            with pytest.raises(RuntimeError):
                await task
        else:
            await task
        service._capture_task_failure("worker", task)
        assert_error_reason(service, "background_task_failure")
        assert service.background_error() is not None
        assert service.metrics().last_error_exception == (
            "RuntimeError" if raises else "NONE"
        )

    asyncio.run(scenario())


def test_retired_events_do_not_create_error_reasons(tmp_path: Path) -> None:
    async def scenario() -> None:
        service = pipeline(tmp_path)
        await service.update_symbols(())
        result = await service.process_event(trade())
        assert result.error is None
        assert sum(dict(service.metrics().error_reason_counts).values()) == 0
        assert service.metrics().errors == 0

    asyncio.run(scenario())


def test_error_diagnostics_fixed_cardinality_and_immutable(tmp_path: Path) -> None:
    async def scenario() -> None:
        service = pipeline(tmp_path)
        old = service.metrics()
        for i in range(10000):
            await service.process_event(trade(f"UNKNOWN{i}USDT"))
        metrics = service.metrics()
        assert len(metrics.error_reason_counts) == 7
        assert (
            sum(dict(metrics.error_reason_counts).values()) == metrics.errors == 10000
        )
        assert sum(dict(old.error_reason_counts).values()) == 0
        assert service.metrics().retained_events == 0
        with pytest.raises(FrozenInstanceError):
            metrics.last_error_reason = None  # type: ignore[misc]

    asyncio.run(scenario())


def test_cancelled_and_graceful_tasks_do_not_increment_error_reasons(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        service = pipeline(tmp_path)

        async def pending() -> None:
            await asyncio.sleep(10)

        task = asyncio.create_task(pending())
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        service._capture_task_failure("worker", task)

        async def done() -> None:
            pass

        task = asyncio.create_task(done())
        await task
        service._target_refresh_stop.set()
        service._capture_task_failure("target refresh", task)
        assert service.metrics().errors == 0
        assert sum(dict(service.metrics().error_reason_counts).values()) == 0

    asyncio.run(scenario())


def test_custom_exception_names_are_not_retained(tmp_path: Path) -> None:
    from market_signal_assistant.qtr_micro_scalper.pipeline import PipelineErrorReason

    class SECRET_EXCEPTION_NAME(ValueError):
        pass

    service = pipeline(tmp_path)
    service._record_pipeline_error(
        PipelineErrorReason.ISOLATED_PROCESSING_FAILURE,
        SECRET_EXCEPTION_NAME("PRIVATE_PAYLOAD"),
    )
    metrics = service.metrics()
    assert metrics.last_error_exception == "ValueError"
    assert "SECRET" not in repr(metrics.error_reason_counts)
    assert not any(isinstance(v, BaseException) for v in vars(service).values())


def test_pipeline_reason_report_separates_cost_aware_counters() -> None:
    from dataclasses import replace

    from market_signal_assistant.qtr_micro_scalper.pipeline import PipelineErrorReason

    value = service_metrics()
    counts = tuple(
        (reason, 3 if reason is PipelineErrorReason.UNSUPPORTED_SYMBOL else 0)
        for reason in PipelineErrorReason
    )
    value = replace(
        value,
        pipeline=replace(
            value.pipeline,
            errors=3,
            error_reason_counts=counts,
            last_error_reason=PipelineErrorReason.UNSUPPORTED_SYMBOL,
            last_error_exception="NONE",
            cost_aware_enabled=True,
            cost_aware_errors=0,
        ),
    )
    report = format_cli_report(health(), value, observation())
    assert "Pipeline error telemetry v1 (process-local):" in report
    assert "total=3" in report and "unsupported_symbol=3" in report
    assert "last_reason=unsupported_symbol exception_class=NONE" in report
    assert "queue=0 drops=0 errors=0" in report
    assert "reason_counts=UNAVAILABLE" not in report


def test_legacy_metrics_report_unavailable_reason_counts() -> None:
    report = format_cli_report(health(), service_metrics(), observation())
    assert "reason_counts=UNAVAILABLE" in report


def test_exception_class_property_cannot_break_diagnostics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class InspectionSensitiveError(ValueError):
        @property
        def __class__(self) -> type:
            raise RuntimeError("diagnostics executed exception object code")

    async def scenario() -> None:
        service = pipeline(tmp_path)

        def fail(*args: object, **kwargs: object) -> PipelineProcessResult:
            raise InspectionSensitiveError("handled processing failure")

        monkeypatch.setattr(service, "_process_locked", fail)
        escaped = False
        result = None
        try:
            result = await service.process_event(trade())
        except RuntimeError:
            escaped = True
        assert not escaped, "diagnostic classifier changed processing behavior"
        assert result is not None and not result.accepted
        assert result.error == "handled processing failure"
        assert service.background_error() is None
        assert_error_reason(service, "isolated_processing_failure")
        assert service.metrics().last_error_exception == "ValueError"

    asyncio.run(scenario())
