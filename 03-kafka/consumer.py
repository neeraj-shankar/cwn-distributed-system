"""
Kafka Consumer in Python
========================
Uses the `kafka-python` library (pip install kafka-python)

Covers:
  - Basic consumer with auto-commit
  - Manual offset commit (at-least-once delivery)
  - Batch processing
  - Multi-topic subscription
  - Partition assignment & seeking (replay messages)
  - Graceful shutdown on SIGINT / SIGTERM
"""

import json
import signal
import logging
import time
from datetime import datetime
from kafka import KafkaConsumer, TopicPartition
from kafka.errors import KafkaError

# ─── Logging ────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s"
)
log = logging.getLogger(__name__)

# ─── Configuration ───────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = ["localhost:9092"]   # Change to your broker address(es)
TOPIC             = "my-events"          # Default topic to consume
GROUP_ID          = "python-consumer-group"

# ─── Deserializer ────────────────────────────────────────────────────────────
def deserialize(data: bytes):
    """Convert raw bytes back to a Python object (mirrors the producer's serializer)."""
    if data is None:
        return None
    try:
        return json.loads(data.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return data.decode("utf-8", errors="replace")


# ══════════════════════════════════════════════════════════════════════════════
#  1. Basic Consumer – Auto Commit
# ══════════════════════════════════════════════════════════════════════════════
def basic_consumer(topic: str = TOPIC, max_messages: int = 10):
    """
    Simplest consumer pattern.

    enable_auto_commit=True  → Kafka automatically commits offsets every
    `auto_commit_interval_ms` milliseconds. Easy to use, but messages may be
    re-delivered if the process crashes between a poll and the next auto-commit.

    auto_offset_reset:
      'earliest' – start from the very first unread message
      'latest'   – start from new messages only (ignore history)
    """
    log.info("▶ Starting basic consumer (auto-commit) on topic '%s'", topic)

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        value_deserializer=deserialize,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        auto_commit_interval_ms=1000,   # Commit offsets every 1 second
        consumer_timeout_ms=5000,        # Stop iterating after 5s of no messages
    )

    count = 0
    try:
        for record in consumer:
            with open("test.txt", 'w+') as file:
                file.write(str(record))

            log.info(
                "📨 topic=%-15s partition=%d offset=%6d key=%-10s value=%s",
                record.topic, record.partition, record.offset,
                record.key, record.value,
            )
            count += 1
            if count >= max_messages:
                break
        return consumer
    finally:
        consumer.close()
        log.info("Basic consumer closed after %d messages.", count)


# ══════════════════════════════════════════════════════════════════════════════
#  2. Manual Commit – At-Least-Once Delivery
# ══════════════════════════════════════════════════════════════════════════════
def manual_commit_consumer(topic: str = TOPIC, max_messages: int = 10):
    """
    Manual offset commit gives you full control over when an offset is marked
    as 'processed'. This guarantees AT-LEAST-ONCE delivery:
      - A message is only committed AFTER your processing logic succeeds.
      - If the process crashes mid-way, the message will be re-delivered.

    Use this for anything where losing a message is worse than processing it twice
    (payments, alerts, audit logs).
    """
    log.info("▶ Starting manual-commit consumer on topic '%s'", topic)

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=f"{GROUP_ID}-manual",
        value_deserializer=deserialize,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        auto_offset_reset="earliest",
        enable_auto_commit=False,        # ← disable auto-commit
        max_poll_records=50,             # Max records returned per poll()
        consumer_timeout_ms=5000,
    )

    count = 0
    try:
        for record in consumer:
            try:
                # ── Your processing logic goes here ──────────────────────────
                process_record(record)
                # ─────────────────────────────────────────────────────────────

                # Commit this specific partition + offset (not all pending)
                consumer.commit({
                    TopicPartition(record.topic, record.partition):
                        record.offset + 1   # Kafka stores "next offset to fetch"
                })
                count += 1
                if count >= max_messages:
                    break

            except Exception as e:
                # Don't commit – message will be redelivered on next poll
                log.error("Processing failed for offset %d: %s", record.offset, e)

    finally:
        consumer.close()
        log.info("Manual-commit consumer closed after %d messages.", count)


# ══════════════════════════════════════════════════════════════════════════════
#  3. Batch Consumer
# ══════════════════════════════════════════════════════════════════════════════
def batch_consumer(topic: str = TOPIC, batch_size: int = 20, timeout_ms: int = 3000):
    """
    Uses consumer.poll() directly instead of iterating record-by-record.
    poll() returns a dict of {TopicPartition: [ConsumerRecord, ...]} and
    returns as soon as `batch_size` records are ready OR `timeout_ms` elapses
    (whichever comes first).

    Ideal for:
      - Bulk database inserts
      - Aggregation / windowing before writing
      - Any I/O-heavy sink where batching reduces round-trips
    """
    log.info("▶ Starting batch consumer (batch_size=%d) on topic '%s'", batch_size, topic)

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=f"{GROUP_ID}-batch",
        value_deserializer=deserialize,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=batch_size,
    )

    total = 0
    try:
        for _ in range(5):   # poll 5 times then stop (demo limit)
            # poll() blocks up to timeout_ms waiting for records
            batch: dict = consumer.poll(timeout_ms=timeout_ms, max_records=batch_size)

            if not batch:
                log.info("No messages in this poll window.")
                continue

            all_records = [r for records in batch.values() for r in records]
            log.info("🗂  Processing batch of %d records...", len(all_records))

            # ── Bulk-process the whole batch ─────────────────────────────────
            process_batch(all_records)
            # ─────────────────────────────────────────────────────────────────

            # Commit all offsets in the batch at once
            consumer.commit()
            total += len(all_records)
            log.info("✅ Batch committed. Total processed: %d", total)

    finally:
        consumer.close()
        log.info("Batch consumer closed. Total: %d", total)


# ══════════════════════════════════════════════════════════════════════════════
#  4. Multi-Topic Consumer
# ══════════════════════════════════════════════════════════════════════════════
def multi_topic_consumer(topics: list[str] | None = None, max_messages: int = 15):
    """
    Subscribe to multiple topics in a single consumer.
    Each ConsumerRecord tells you which topic it came from via record.topic,
    so you can route to different handlers.
    """
    if topics is None:
        topics = ["my-events", "logs", "alerts"]

    log.info("▶ Starting multi-topic consumer on topics: %s", topics)

    consumer = KafkaConsumer(
        *topics,                             # Unpack list as positional args
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=f"{GROUP_ID}-multi",
        value_deserializer=deserialize,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=5000,
    )

    # Topic → handler function mapping
    handlers = {
        "my-events": handle_event,
        "logs":      handle_log,
        "alerts":    handle_alert,
    }

    count = 0
    try:
        for record in consumer:
            handler = handlers.get(record.topic, handle_unknown)
            handler(record)
            count += 1
            if count >= max_messages:
                break
    finally:
        consumer.close()
        log.info("Multi-topic consumer closed after %d messages.", count)


# ══════════════════════════════════════════════════════════════════════════════
#  5. Partition Seek – Replay Messages
# ══════════════════════════════════════════════════════════════════════════════
def seek_consumer(topic: str = TOPIC, partition: int = 0, offset: int = 0):
    """
    Manually assign a partition and seek to a specific offset.

    Unlike subscribe(), assign() bypasses consumer-group rebalancing
    – this consumer owns the partition outright.

    Use cases:
      - Replaying messages from a known point (disaster recovery)
      - Debugging: re-read a specific offset range
      - Backfill / reprocessing pipelines
    """
    tp = TopicPartition(topic, partition)
    log.info("▶ Seeking to offset %d on %s[%d]", offset, topic, partition)

    consumer = KafkaConsumer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_deserializer=deserialize,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
    )

    # Manually assign (not subscribe) – no group rebalancing
    consumer.assign([tp])
    consumer.seek(tp, offset)   # Jump to the desired offset

    log.info("Replaying from offset %d...", offset)
    try:
        for record in consumer:
            log.info(
                "🔁 Replayed  offset=%d  key=%s  value=%s",
                record.offset, record.key, record.value
            )
            if record.offset >= offset + 9:   # Replay 10 messages then stop
                break
    finally:
        consumer.close()
        log.info("Seek consumer closed.")


# ══════════════════════════════════════════════════════════════════════════════
#  6. Long-Running Consumer with Graceful Shutdown
# ══════════════════════════════════════════════════════════════════════════════
class GracefulConsumer:
    """
    Production-style consumer designed to run indefinitely.

    Handles:
      - SIGINT (Ctrl+C) and SIGTERM (Docker stop / systemd stop)
      - Clean offset commit before shutdown
      - Exponential backoff on poll errors
    """

    def __init__(self, topic: str = TOPIC):
        self.topic    = topic
        self.running  = True
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id=f"{GROUP_ID}-graceful",
            value_deserializer=deserialize,
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            max_poll_records=100,
            session_timeout_ms=30000,       # Mark consumer dead after 30s silence
            heartbeat_interval_ms=10000,    # Heartbeat every 10s
            max_poll_interval_ms=300000,    # Max time between polls before kicked out
        )

        # Graceful shutdown on OS signals
        signal.signal(signal.SIGINT,  self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, signum, frame):
        log.info("🛑 Shutdown signal received (%s). Draining...", signal.Signals(signum).name)
        self.running = False

    def run(self):
        log.info("▶ Graceful consumer running on topic '%s'. Send SIGINT to stop.", self.topic)
        backoff = 1

        try:
            while self.running:
                try:
                    batch = self.consumer.poll(timeout_ms=1000, max_records=100)

                    for tp, records in batch.items():
                        for record in records:
                            if not self.running:
                                break
                            try:
                                process_record(record)
                                # Commit per-partition after each successful record
                                self.consumer.commit({tp: record.offset + 1})
                                backoff = 1   # Reset backoff on success
                            except Exception as e:
                                log.error("Error processing offset %d: %s", record.offset, e)
                                # Don't commit – will be retried on restart

                except KafkaError as e:
                    log.error("Kafka poll error: %s. Retrying in %ds...", e, backoff)
                    time.sleep(backoff)
                    backoff = min(backoff * 2, 60)   # Exponential backoff, cap 60s

        finally:
            log.info("Committing final offsets and closing consumer...")
            try:
                self.consumer.commit()
            except Exception:
                pass
            self.consumer.close()
            log.info("✅ Graceful consumer shut down cleanly.")


# ─── Processing Stubs ────────────────────────────────────────────────────────
def process_record(record):
    """Replace with your real processing logic."""
    log.info(
        "  ⚙ Processing  topic=%-12s partition=%d offset=%6d | %s",
        record.topic, record.partition, record.offset, record.value
    )

def process_batch(records):
    """Replace with bulk insert / aggregation logic."""
    log.info("  ⚙ Bulk-processing %d records...", len(records))
    for r in records:
        log.debug("    offset=%d value=%s", r.offset, r.value)

def handle_event(record):
    log.info("  [EVENT]  offset=%d → %s", record.offset, record.value)

def handle_log(record):
    log.info("  [LOG]    offset=%d → %s", record.offset, record.value)

def handle_alert(record):
    log.warning("  [ALERT]  offset=%d → %s", record.offset, record.value)

def handle_unknown(record):
    log.warning("  [???]    Unknown topic '%s' offset=%d", record.topic, record.offset)


# ─── Main ─────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import sys

    DEMOS = {
        "1": ("Basic auto-commit",        lambda: basic_consumer()),
        "2": ("Manual commit",             lambda: manual_commit_consumer()),
        "3": ("Batch processing",          lambda: batch_consumer()),
        "4": ("Multi-topic",               lambda: multi_topic_consumer()),
        "5": ("Seek / replay",             lambda: seek_consumer()),
        "6": ("Graceful (long-running)",   lambda: GracefulConsumer().run()),
    }

    print("\nKafka Consumer Demo\n" + "─" * 40)
    for key, (label, _) in DEMOS.items():
        print(f"  {key}. {label}")
    print()

    choice = (sys.argv[1] if len(sys.argv) > 1 else input("Choose a demo [1-6]: ")).strip()

    if choice not in DEMOS:
        print(f"Invalid choice '{choice}'. Run with: python kafka_consumer.py <1-6>")
        sys.exit(1)

    label, fn = DEMOS[choice]
    log.info("Running demo: %s", label)
    fn()