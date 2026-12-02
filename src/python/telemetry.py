from dataclasses import dataclass, field
import threading


@dataclass
class LatencyStats:
    count: int = 0
    total_ms: float = 0.0
    max_ms: float = 0.0

    def record(self, duration_ms: float) -> None:
        self.count += 1
        self.total_ms += duration_ms
        if duration_ms > self.max_ms:
            self.max_ms = duration_ms

    @property
    def avg_ms(self) -> float:
        return round(self.total_ms / self.count, 3) if self.count else 0.0

    def to_dict(self) -> dict[str, float | int]:
        return {
            "count": self.count,
            "avg_ms": self.avg_ms,
            "max_ms": round(self.max_ms, 3),
        }


@dataclass
class PipelineTelemetry:
    """Thread-safe metrics collector shared between asyncio workers and FastAPI."""

    cpp_processing: LatencyStats = field(default_factory=LatencyStats)
    db_commit: LatencyStats = field(default_factory=LatencyStats)
    total_packets_processed: int = 0
    failed_batches: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record_cpp_batch(self, batch_size: int, duration_ms: float) -> None:
        with self._lock:
            self.cpp_processing.record(duration_ms)
            self.total_packets_processed += batch_size

    def record_db_commit(self, duration_ms: float) -> None:
        with self._lock:
            self.db_commit.record(duration_ms)

    def record_db_error(self) -> None:
        with self._lock:
            self.failed_batches += 1

    def snapshot(self, queue_depth: int | None = None) -> dict[str, object]:
        with self._lock:
            data: dict[str, object] = {
                "total_packets_processed": self.total_packets_processed,
                "failed_batches": self.failed_batches,
                "cpp_processing_ms": self.cpp_processing.to_dict(),
                "db_commit_ms": self.db_commit.to_dict(),
            }
        if queue_depth is not None:
            data["queue_depth"] = queue_depth
        return data