from dataclasses import dataclass, field
import threading
import math


@dataclass
class _LatencyStats:
    count: int = 0
    total_ms: float = 0.0
    max_ms: float = 0.0
    invalid_samples: int = 0

    def record(self, duration_ms: float) -> bool:
        if isinstance(duration_ms, bool) or not isinstance(duration_ms, (int, float)):
            self.invalid_samples += 1
            return False

        value = float(duration_ms)
        if not math.isfinite(value) or value < 0.0:
            self.invalid_samples += 1
            return False

        self.count += 1
        self.total_ms += value
        if value > self.max_ms:
            self.max_ms = value
        return True

    @property
    def avg_ms(self) -> float:
        return round(self.total_ms / self.count, 3) if self.count else 0.0

    def to_dict(self) -> dict[str, float | int]:
        return {
            "count": self.count,
            "avg_ms": self.avg_ms,
            "max_ms": round(self.max_ms, 3),
            "invalid_samples": self.invalid_samples,
        }


@dataclass
class PipelineTelemetry:
    """Thread-safe metrics collector shared between asyncio workers and FastAPI."""

    _cpp_processing: _LatencyStats = field(default_factory=_LatencyStats)
    _db_commit: _LatencyStats = field(default_factory=_LatencyStats)
    _total_packets_processed: int = 0
    _failed_batches: int = 0
    _queue_depth: int = field(default=0, repr=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record_cpp_batch(self, batch_size: int, duration_ms: float) -> None:
        if not isinstance(batch_size, int) or batch_size <= 0:
            return
        with self._lock:
            self._cpp_processing.record(duration_ms)
            self._total_packets_processed += batch_size

    def record_db_commit(self, duration_ms: float) -> None:
        if not isinstance(duration_ms, (int, float)) or duration_ms < 0:
            return
        with self._lock:
            self._db_commit.record(duration_ms)

    def record_db_error(self) -> None:
        with self._lock:
            self._failed_batches += 1

    def set_queue_depth(self, depth: int) -> None:
        if not isinstance(depth, int) or depth < 0:
            return
        with self._lock:
            self._queue_depth = depth

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            data: dict[str, object] = {
                "total_packets_processed": self._total_packets_processed,
                "failed_batches": self._failed_batches,
                "cpp_processing_ms": self._cpp_processing.to_dict(),
                "db_commit_ms": self._db_commit.to_dict(),
                "queue_depth": self._queue_depth,
            }
        return data