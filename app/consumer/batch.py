"""In-memory batches keyed by (topic, partition, schema version); Kafka remains the durable buffer."""

import time
from dataclasses import dataclass, field

from app.consumer.events import TableRoute

BatchKey = tuple[str, int, int]


@dataclass
class Batch:
    route: TableRoute
    rows: list[tuple] = field(default_factory=list)
    offsets: list[int] = field(default_factory=list)
    started: float = field(default_factory=time.monotonic)
    last_source_ts_ms: int | None = None


class BatchBuffer:
    def __init__(self, max_buffered_rows: int) -> None:
        self.max_buffered_rows = max_buffered_rows
        self.batches: dict[BatchKey, Batch] = {}

    def add(self, route: TableRoute, topic: str, partition: int, offset: int, rows: list[tuple], ts_ms: int | None) -> None:
        batch = self.batches.setdefault((topic, partition, route.version), Batch(route))
        batch.rows.extend(rows)
        batch.offsets.append(offset)
        if ts_ms is not None:
            batch.last_source_ts_ms = max(ts_ms, batch.last_source_ts_ms or 0)

    def due(self) -> list[BatchKey]:
        now = time.monotonic()
        total = sum(len(b.rows) for b in self.batches.values())
        if total >= self.max_buffered_rows:  # bound memory across many tables
            return list(self.batches)
        return [k for k, b in self.batches.items()
                if len(b.rows) >= b.route.batch_size or now - b.started >= b.route.flush_interval]

    def keys_for(self, topic: str, partition: int) -> list[BatchKey]:
        return [k for k in self.batches if k[0] == topic and k[1] == partition]

    def drop_partition(self, topic: str, partition: int) -> int | None:
        """Discard all buffered events of a partition; returns the lowest discarded offset."""
        offsets = [o for k in self.keys_for(topic, partition) for o in self.batches.pop(k).offsets]
        return min(offsets) if offsets else None

    def pop(self, key: BatchKey) -> Batch:
        return self.batches.pop(key)
