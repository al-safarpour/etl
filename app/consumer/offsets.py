"""Per-partition commit positions: never commit past an offset that is not yet applied."""

TopicPartitionKey = tuple[str, int]


class OffsetTracker:
    def __init__(self) -> None:
        self._pending: dict[TopicPartitionKey, set[int]] = {}
        self._next: dict[TopicPartitionKey, int] = {}
        self._committed: dict[TopicPartitionKey, int] = {}

    def seen(self, tp: TopicPartitionKey, offset: int, pending: bool) -> None:
        """Record a consumed offset; `pending` means it is buffered but not yet written."""
        self._next[tp] = offset + 1
        if pending:
            self._pending.setdefault(tp, set()).add(offset)

    def done(self, tp: TopicPartitionKey, offsets: list[int]) -> None:
        self._pending.get(tp, set()).difference_update(offsets)

    def rewind(self, tp: TopicPartitionKey, offset: int) -> None:
        """The event at `offset` will be re-consumed; nothing from it onwards is processed."""
        pending = self._pending.get(tp, set())
        pending.difference_update({o for o in pending if o >= offset})
        self._next[tp] = offset

    def position(self, tp: TopicPartitionKey) -> int | None:
        """Kafka commit position: the lowest unapplied offset, else the next offset to consume."""
        pending = self._pending.get(tp)
        if pending:
            return min(pending)
        return self._next.get(tp)

    def to_commit(self) -> dict[TopicPartitionKey, int]:
        """Positions that advanced since the last commit."""
        result = {}
        for tp in self._next:
            pos = self.position(tp)
            if pos is not None and pos > self._committed.get(tp, -1):
                result[tp] = pos
        return result

    def committed(self, positions: dict[TopicPartitionKey, int]) -> None:
        self._committed.update(positions)

    def forget(self, tp: TopicPartitionKey) -> None:
        for d in (self._pending, self._next, self._committed):
            d.pop(tp, None)
