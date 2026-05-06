"""
Kafka Producer in Python
========================
Uses the `kafka-python` library (pip install kafka-python)

Covers:
  - Simple fire-and-forget
  - Synchronous (blocking) send
  - Asynchronous send with callbacks
  - Sending JSON payloads
  - Keyed messages (consistent partition routing)
  - Custom partitioning
"""

import json
import time
import logging
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

# ─── Logging ────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger(__name__)

# ─── Configuration ───────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = ["localhost:9092"]   # Change to your broker address(es)
TOPIC             = "my-events"          # Target topic name


# ─── Producer Factory ────────────────────────────────────────────────────────
def create_producer() -> KafkaProducer:
    """
    Creates and returns a KafkaProducer instance.

    Key settings explained:
      bootstrap_servers  – One or more broker addresses to bootstrap the connection.
      value_serializer   – Converts the message value to bytes (JSON → UTF-8 here).
      key_serializer     – Converts the message key to bytes.
      acks               – 'all' waits for full ISR replication (safest).
      retries            – Auto-retry transient failures up to N times.
      linger_ms          – Wait up to N ms to batch messages (improves throughput).
      compression_type   – Compress batches ('gzip', 'snappy', 'lz4', or None).
    """
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",               # Strongest delivery guarantee
        retries=3,                # Retry up to 3 times on transient errors
        linger_ms=5,              # Small delay to allow micro-batching
        compression_type="gzip",  # Compress message batches
    )


# ─── Delivery Callback ────────────────────────────────────────────────────────
def on_send_success(record_metadata):
    """Called when a message is successfully acknowledged by the broker."""
    log.info(
        "✅ Delivered  topic=%s  partition=%d  offset=%d",
        record_metadata.topic,
        record_metadata.partition,
        record_metadata.offset,
    )


def on_send_error(exc):
    """Called when message delivery fails after all retries."""
    log.error("❌ Delivery failed: %s", exc)


# ─── 1. Fire-and-Forget ───────────────────────────────────────────────────────
def fire_and_forget(producer: KafkaProducer):
    """
    Send without waiting for any acknowledgment.
    Fastest, but you won't know if the message was lost.
    """
    log.info("--- Fire-and-Forget ---")
    message = {"event": "page_view", "url": "/home", "ts": datetime.utcnow().isoformat()}
    producer.send(TOPIC, value=message)
    # Note: flush() is called at the end of main() to drain all pending messages


# ─── 2. Synchronous (Blocking) Send ──────────────────────────────────────────
def send_sync(producer: KafkaProducer):
    """
    Block until the broker acknowledges the message.
    Slowest, but simplest error handling.
    """
    log.info("--- Synchronous Send ---")
    message = {"event": "login", "user_id": 42, "ts": datetime.utcnow().isoformat()}
    try:
        future = producer.send(TOPIC, value=message)
        record_metadata = future.get(timeout=10)  # Block up to 10 seconds
        log.info("Delivered to partition %d at offset %d",
                 record_metadata.partition, record_metadata.offset)
    except KafkaError as e:
        log.error("Failed to deliver message: %s", e)


# ─── 3. Async Send with Callbacks ────────────────────────────────────────────
def send_async(producer: KafkaProducer):
    """
    Non-blocking send. Delivery result is handled in callbacks.
    Best balance of throughput and error visibility.
    """
    log.info("--- Async Send with Callbacks ---")
    for i in range(5):
        message = {
            "event": "purchase",
            "order_id": 1000 + i,
            "amount": round(9.99 + i * 5, 2),
            "ts": datetime.utcnow().isoformat(),
        }
        (
            producer
            .send(TOPIC, value=message)
            .add_callback(on_send_success)
            .add_errback(on_send_error)
        )


# ─── 4. Keyed Messages ────────────────────────────────────────────────────────
def send_keyed(producer: KafkaProducer):
    """
    Messages with the same key always go to the same partition.
    Guarantees ordering per key (e.g., all events for user_id=7 are ordered).
    """
    log.info("--- Keyed Messages ---")
    events = [
        {"user_id": 7, "action": "add_to_cart",  "item": "keyboard"},
        {"user_id": 7, "action": "checkout",      "item": "keyboard"},
        {"user_id": 3, "action": "add_to_cart",   "item": "mouse"},
        {"user_id": 7, "action": "payment_done",  "item": "keyboard"},
    ]
    for event in events:
        key = str(event["user_id"])   # Route by user_id → consistent partition
        (
            producer
            .send(TOPIC, key=key, value=event)
            .add_callback(on_send_success)
            .add_errback(on_send_error)
        )


# ─── 5. Send to a Specific Partition ─────────────────────────────────────────
def send_to_partition(producer: KafkaProducer):
    """
    Explicitly target a partition. Useful for custom sharding strategies.
    """
    log.info("--- Send to Specific Partition ---")
    message = {"event": "audit_log", "action": "delete", "resource": "user:99"}
    (
        producer
        .send(TOPIC, value=message, partition=0)   # Always goes to partition 0
        .add_callback(on_send_success)
        .add_errback(on_send_error)
    )


# ─── Main ─────────────────────────────────────────────────────────────────────
def main():
    log.info("Connecting to Kafka at %s ...", BOOTSTRAP_SERVERS)

    try:
        producer = create_producer()
    except NoBrokersAvailable:
        log.error("No brokers available at %s. Is Kafka running?", BOOTSTRAP_SERVERS)
        return

    try:
        fire_and_forget(producer)
        send_sync(producer)
        send_async(producer)
        send_keyed(producer)
        send_to_partition(producer)

        # Flush ensures all buffered/async messages are sent before exit
        log.info("Flushing remaining messages ...")
        producer.flush(timeout=15)
        log.info("All messages delivered.")

    finally:
        producer.close()
        log.info("Producer closed.")


if __name__ == "__main__":
    # main()

    try: 
        producer = create_producer()
    except NoBrokersAvailable:
        log.info(f"Broker not available")


    try:
        fire_and_forget(producer)
    finally:
        producer.close()
        log.info("Producer closed") 
