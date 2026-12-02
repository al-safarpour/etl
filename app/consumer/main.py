"""Generic replication consumer: all pipelines, all tables, one shared consumer group.

At-least-once delivery with idempotent logical results:
  * offsets are committed manually, only up to the lowest event not yet written to ClickHouse;
  * every row carries _cdc_version = Oracle SCN << 32 | Kafka offset (low 32 bits), so
    replays produce the same versions and ReplacingMergeTree keeps the latest one;
  * events that cannot be applied yet (schema pending, ClickHouse down, blocked table) pause their
    partition and are re-read from Kafka later; nothing is skipped.
"""

import json
import logging
import signal
import socket
import time
import uuid

from confluent_kafka import Consumer, KafkaException, Message, TopicPartition
from sqlalchemy import select

from app.config import get_settings
from app.connectors import clickhouse
from app.consumer.batch import Batch, BatchBuffer
from app.consumer.events import ConversionFailed, EventBlocked, SchemaPending, TableRoute, build_rows, parse_event, parse_schema_change, route_from_mapping
from app.consumer.offsets import OffsetTracker, TopicPartitionKey
from app.database import new_session
from app.logging_config import configure_logging
from app.models import Pipeline, SchemaVersion, TableMapping
from app.schema_management.evolution import apply_schema_change
from app.schema_management.type_mapping import TableSchema
from app.services import metrics
from app.services.pipelines import CONSUMER_REFRESH_SECONDS, consumer_writes_allowed, settings_batch

logger = logging.getLogger(__name__)

MAX_RETRY_DELAY = 60.0
# How long an event may wait for its schema change event (data and schema topics are not ordered
# relative to each other) before the table is blocked with a visible reason.
SCHEMA_WAIT_SECONDS = 120.0
INSERT_ATTEMPTS = 4
ROUTED_STATUSES = ("active", "blocked", "source_dropped")


class ReplicationWorker:
    def __init__(self) -> None:
        settings = get_settings()
        self.consumer = Consumer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.kafka_consumer_group,
            "client.id": f"consumer-{socket.gethostname()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
            "max.poll.interval.ms": 300_000,
            "topic.metadata.refresh.interval.ms": 10_000,
        })
        self.ch = clickhouse.new_client()
        self.database = clickhouse.database()
        self.buffer = BatchBuffer(max_buffered_rows=settings.consumer_batch_size * 5)
        self.tracker = OffsetTracker()
        self.routes: dict[str, TableRoute] = {}
        self.schema_topics: dict[str, uuid.UUID] = {}
        self.start_offsets: dict[str, int] = {}
        self.subscribed: set[str] = set()
        self.paused: dict[TopicPartitionKey, float] = {}
        self.retry_delay: dict[TopicPartitionKey, float] = {}
        self.first_failure: dict[tuple[TopicPartitionKey, int], float] = {}
        self.running = True
        self.last_refresh = 0.0

    # ------------------------------------------------------------ metadata

    def refresh(self) -> None:
        """Rebuild routes and the subscription from PostgreSQL metadata (no restart needed for new pipelines)."""
        routes, schema_topics, starts = {}, {}, {}
        with new_session() as db:
            for pipeline in db.scalars(select(Pipeline).where(Pipeline.deleted_at.is_(None))):
                if not consumer_writes_allowed(pipeline):
                    continue
                schema_topics[pipeline.namespace] = pipeline.id
                starts.update(pipeline.connector_state.get("topic_start_offsets") or {})
                size, interval = settings_batch(pipeline)
                rows = db.execute(
                    select(TableMapping, SchemaVersion)
                    .join(SchemaVersion, (SchemaVersion.table_mapping_id == TableMapping.id) & (SchemaVersion.version == TableMapping.schema_version))
                    .where(TableMapping.pipeline_id == pipeline.id, TableMapping.status.in_(ROUTED_STATUSES))
                ).all()
                for mapping, version in rows:
                    route = route_from_mapping(pipeline.id, mapping, self.database, TableSchema.from_dict(version.source_schema))
                    route.batch_size, route.flush_interval = size, interval
                    routes[mapping.topic] = route
        self.routes, self.schema_topics, self.start_offsets = routes, schema_topics, starts
        self.last_refresh = time.monotonic()
        topics = set(routes) | set(schema_topics)
        if topics != self.subscribed:
            if topics:
                self.consumer.subscribe(sorted(topics), on_assign=self.on_assign, on_revoke=self.on_revoke)
            else:
                self.consumer.unsubscribe()
            logger.info("Subscription updated: %d data topics, %d schema topics", len(routes), len(schema_topics))
            self.subscribed = topics

    def on_assign(self, _consumer: Consumer, partitions: list[TopicPartition]) -> None:
        for p in partitions:
            self.tracker.forget((p.topic, p.partition))
        logger.info("Assigned %d partitions", len(partitions))

    def on_revoke(self, _consumer: Consumer, partitions: list[TopicPartition]) -> None:
        """Flush and commit what belongs to revoked partitions; anything unflushed is re-read by the new owner."""
        for p in partitions:
            tp = (p.topic, p.partition)
            for key in self.buffer.keys_for(*tp):
                self.flush(key)
        self.commit()
        # librdkafka keeps a partition's pause flag across revoke/re-assign; clear ours before forgetting it.
        paused = [p for p in partitions if (p.topic, p.partition) in self.paused]
        if paused:
            self.consumer.resume(paused)
        for p in partitions:
            tp = (p.topic, p.partition)
            self.buffer.drop_partition(*tp)
            self.tracker.forget(tp)
            self.paused.pop(tp, None)
        logger.info("Revoked %d partitions", len(partitions))

    # ------------------------------------------------------------ processing

    def defer(self, tp: TopicPartitionKey, offset: int, delay: float | None = None) -> None:
        """Stop the partition at `offset` and re-read it later from Kafka (the durable buffer)."""
        delay = delay if delay is not None else self.retry_delay.get(tp, 1.0)
        self.retry_delay[tp] = min(delay * 2, MAX_RETRY_DELAY)
        self.tracker.rewind(tp, offset)
        kafka_tp = TopicPartition(tp[0], tp[1], offset)
        self.consumer.pause([kafka_tp])
        self.consumer.seek(kafka_tp)
        self.paused[tp] = time.monotonic() + delay

    def resume_due(self) -> None:
        now = time.monotonic()
        due = [tp for tp, deadline in self.paused.items() if deadline <= now]
        if not due:
            return
        self.refresh()  # pick up schema versions or unblocked tables before retrying
        for tp in due:
            del self.paused[tp]
            self.consumer.resume([TopicPartition(*tp)])

    def handle(self, msg: Message) -> None:
        topic, partition, offset = msg.topic(), msg.partition(), msg.offset()
        tp = (topic, partition)
        if tp in self.paused:
            return  # already-fetched message after a pause; it will be re-read
        if offset < self.start_offsets.get(topic, 0):
            self.tracker.seen(tp, offset, pending=False)  # previous generation, superseded by a resync
            return
        if topic in self.schema_topics:
            self.handle_schema(msg, tp)
            return
        route = self.routes.get(topic)
        if route is None or route.status == "blocked":
            self.defer(tp, offset, MAX_RETRY_DELAY if route else 5.0)
            return
        event = parse_event(topic, partition, offset, msg.key(), msg.value())
        if event is None:
            self.tracker.seen(tp, offset, pending=False)  # Kafka tombstone; delete markers come from 'd' events
            return
        try:
            rows = build_rows(event, route)
        except (SchemaPending, ConversionFailed) as exc:
            if time.monotonic() - self.first_failure.setdefault((tp, offset), time.monotonic()) >= SCHEMA_WAIT_SECONDS:
                self.block(route, f"{exc} (no compatible schema change arrived within {SCHEMA_WAIT_SECONDS:.0f}s)", tp, offset)
                return
            logger.info("Deferring %s@%d: %s", topic, offset, exc)
            self._record(route, "schema_pending", str(exc), tp, offset)
            self.defer(tp, offset)
            return
        except EventBlocked as exc:
            self.block(route, str(exc), tp, offset)
            return
        self.buffer.add(route, topic, partition, offset, rows, event.ts_ms)
        self.tracker.seen(tp, offset, pending=True)
        self.retry_delay.pop(tp, None)
        self.first_failure.pop((tp, offset), None)
        if event.snapshot == "last":
            self._mark_snapshot_complete(route.pipeline_id)

    def handle_schema(self, msg: Message, tp: TopicPartitionKey) -> None:
        if msg.value() is None:
            self.tracker.seen(tp, msg.offset(), pending=False)
            return
        pipeline_id = self.schema_topics[tp[0]]
        try:
            source = (json.loads(msg.value())["payload"].get("source") or {})
            with new_session() as db:
                pipeline = db.get(Pipeline, pipeline_id)
                for change_type, schema in parse_schema_change(msg.value()):
                    reason = apply_schema_change(db, self.ch, pipeline, change_type, schema, str(source.get("scn")))
                    if reason:
                        mapping_id = db.scalar(select(TableMapping.id).where(
                            TableMapping.pipeline_id == pipeline_id, TableMapping.source_schema == schema.schema_name,
                            TableMapping.source_table == schema.table_name))
                        metrics.record_error(db, pipeline_id, mapping_id, "schema_change_blocked", reason, tp[0], tp[1], msg.offset())
        except Exception:
            # Typically ClickHouse/PostgreSQL unavailability; the schema event is retried, never skipped.
            logger.exception("Schema change at %s@%d failed; retrying", tp[0], msg.offset())
            self.defer(tp, msg.offset())
            return
        self.tracker.seen(tp, msg.offset(), pending=False)
        self.retry_delay.pop(tp, None)
        self.refresh()

    def block(self, route: TableRoute, reason: str, tp: TopicPartitionKey, offset: int) -> None:
        logger.error("Blocking %s at %s@%d: %s", route.layout.view, tp[0], offset, reason)
        with new_session() as db:
            mapping = db.get(TableMapping, route.mapping_id)
            mapping.status, mapping.status_reason = "blocked", reason
            db.commit()
            metrics.record_error(db, route.pipeline_id, route.mapping_id, "event_blocked", reason, tp[0], tp[1], offset)
        route.status = "blocked"
        self.defer(tp, offset, MAX_RETRY_DELAY)

    def _record(self, route: TableRoute | None, kind: str, message: str, tp: TopicPartitionKey, offset: int) -> None:
        if route is None:
            return
        with new_session() as db:
            metrics.record_error(db, route.pipeline_id, route.mapping_id, kind, message, tp[0], tp[1], offset)

    def _mark_snapshot_complete(self, pipeline_id: uuid.UUID) -> None:
        with new_session() as db:
            pipeline = db.get(Pipeline, pipeline_id)
            if pipeline and pipeline.snapshot_status != "completed":
                pipeline.snapshot_status = "completed"
                db.commit()

    # ------------------------------------------------------------ writing

    def flush(self, key) -> None:
        batch: Batch = self.buffer.pop(key)
        topic, partition, _ = key
        route = batch.route
        for attempt in range(INSERT_ATTEMPTS):
            try:
                self.ch.insert(
                    route.layout.table, batch.rows, column_names=route.column_names, database=route.layout.database,
                    column_type_names=[t for _, t in route.layout.physical_columns()],
                )
                break
            except Exception as exc:  # insert failures must never advance offsets
                if attempt == INSERT_ATTEMPTS - 1:
                    self._flush_failed(batch, topic, partition, exc)
                    return
                time.sleep(min(2**attempt, 8))
        self.tracker.done((topic, partition), batch.offsets)
        logger.debug("Wrote %d rows (%d events) to %s", len(batch.rows), len(batch.offsets), route.layout.table)
        try:
            with new_session() as db:
                metrics.record_batch(db, route.mapping_id, len(batch.offsets), batch.last_source_ts_ms)
        except Exception:
            logger.warning("Could not update metrics for %s", route.layout.table, exc_info=True)

    def _flush_failed(self, batch: Batch, topic: str, partition: int, exc: Exception) -> None:
        route = batch.route
        message = f"ClickHouse insert into {route.layout.table} failed: {str(exc).splitlines()[0][:500] if str(exc) else type(exc).__name__}"
        logger.error("%s; retrying from offset %d", message, batch.offsets[0])
        rest = self.buffer.drop_partition(topic, partition)
        first = min(batch.offsets[0], rest if rest is not None else batch.offsets[0])
        try:
            with new_session() as db:
                metrics.record_batch(db, route.mapping_id, 0, None, failed=True)
                metrics.record_error(db, route.pipeline_id, route.mapping_id, "clickhouse_insert", message, topic, partition, first)
        except Exception:
            logger.warning("Could not record the failed batch", exc_info=True)
        self.defer((topic, partition), first)

    def commit(self) -> None:
        positions = self.tracker.to_commit()
        if not positions:
            return
        try:
            self.consumer.commit(offsets=[TopicPartition(t, p, o) for (t, p), o in positions.items()], asynchronous=False)
            self.tracker.committed(positions)
        except KafkaException as exc:
            logger.warning("Offset commit failed (will retry): %s", exc)

    # ------------------------------------------------------------ main loop

    def run(self) -> None:
        self.refresh()
        logger.info("Consumer started")
        while self.running:
            if time.monotonic() - self.last_refresh >= CONSUMER_REFRESH_SECONDS:
                self.refresh()
            self.resume_due()
            for msg in self.consumer.consume(num_messages=1000, timeout=0.5) if self.subscribed else []:
                if msg.error():
                    if msg.error().fatal():
                        raise KafkaException(msg.error())
                    logger.warning("Kafka: %s", msg.error())
                    continue
                self.handle(msg)
            for key in self.buffer.due():
                self.flush(key)
            self.commit()
            if not self.subscribed:
                time.sleep(1)
        self.shutdown()

    def shutdown(self) -> None:
        logger.info("Shutting down: flushing %d batches", len(self.buffer.batches))
        for key in list(self.buffer.batches):
            self.flush(key)
        self.commit()
        self.consumer.close()
        self.ch.close()
        logger.info("Consumer stopped")

    def stop(self, *_: object) -> None:
        self.running = False


def main() -> None:
    configure_logging("consumer")
    worker = ReplicationWorker()
    signal.signal(signal.SIGTERM, worker.stop)
    signal.signal(signal.SIGINT, worker.stop)
    worker.run()


if __name__ == "__main__":
    main()

