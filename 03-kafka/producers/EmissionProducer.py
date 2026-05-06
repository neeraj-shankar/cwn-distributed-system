"""
Carbon Emission Kafka Producer
==============================
Reads a CSV dataset with columns: year, country, continent, emission_value
Formats each row as JSON, enriches it with a datetime field, and publishes
to a Kafka topic in batches of 5 records with a configurable wait between batches.

Usage:
    python carbon_emission_producer.py --file emissions.csv
    python carbon_emission_producer.py --file emissions.csv --topic carbon-emissions --batch-size 5 --wait 300

Requirements:
    pip install kafka-python
"""

import csv
import json
import time
import signal
import logging
import argparse
from pathlib import Path
from datetime import datetime, timezone
from dataclasses import dataclass, field, asdict
from typing import Iterator

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

# ─── Logging ────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("CarbonEmissionProducer")


# ══════════════════════════════════════════════════════════════════════════════
#  Data Model
# ══════════════════════════════════════════════════════════════════════════════

@dataclass
class EmissionRecord:
    """
    Represents one enriched carbon emission event sent to Kafka.

    Original CSV fields
    -------------------
    year           : int   – Reporting year  (e.g. 2020)
    country        : str   – Country name    (e.g. "India")
    continent      : str   – Continent name  (e.g. "Asia")
    emission_value : float – CO₂ in metric tonnes (or whatever unit the CSV uses)

    Enriched fields (added by the producer)
    ----------------------------------------
    ingested_at    : str   – ISO-8601 UTC timestamp of when this record was published
    source         : str   – Identifies where the data came from
    """
    year           : int
    country        : str
    continent      : str
    emission_value : float
    ingested_at    : str   = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    source         : str   = "csv-pipeline"

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json_bytes(self) -> bytes:
        return json.dumps(self.to_dict(), ensure_ascii=False).encode("utf-8")

    @classmethod
    def from_csv_row(cls, row: dict) -> "EmissionRecord":
        """
        Parse a raw CSV row dict into an EmissionRecord.
        Handles whitespace, case variations, and type casting.
        """
        # Normalise keys: strip whitespace, lowercase
        normalised = {k.strip().lower().replace(" ", "_"): v.strip() for k, v in row.items()}

        return cls(
            year           = int(normalised["year"]),
            country        = normalised["country"].title(),
            continent      = normalised["continent"].title(),
            emission_value = float(normalised["emission"]),
        )


# ══════════════════════════════════════════════════════════════════════════════
#  Config
# ══════════════════════════════════════════════════════════════════════════════

@dataclass
class ProducerConfig:
    """All tuneable settings in one place – easy to load from env / config file."""
    bootstrap_servers : list[str] = field(default_factory=lambda: ["localhost:9092"])
    topic             : str       = "carbon-emissions"
    csv_file          : str       = "emissions.csv"
    batch_size        : int       = 5          # Records per batch
    wait_seconds      : int       = 300        # Seconds to pause between batches (5 min)
    acks              : str       = "all"      # Delivery guarantee
    retries           : int       = 3
    linger_ms         : int       = 10
    compression_type  : str       = "gzip"
    request_timeout_ms: int       = 30_000
    delivery_timeout_ms: int      = 120_000


# ══════════════════════════════════════════════════════════════════════════════
#  CSV Reader
# ══════════════════════════════════════════════════════════════════════════════

class CSVReader:
    """
    Lazy iterator over a CSV file. Yields one EmissionRecord at a time
    so the whole file is never loaded into memory at once.
    """

    def __init__(self, filepath: str | Path):
        self.filepath = Path(filepath)
        if not self.filepath.exists():
            raise FileNotFoundError(f"CSV file not found: {self.filepath}")
        log.info("CSV source: %s", self.filepath.resolve())

    def __iter__(self) -> Iterator[EmissionRecord]:
        with self.filepath.open(newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            for line_num, row in enumerate(reader, start=2):  # line 1 = header
                try:
                    yield EmissionRecord.from_csv_row(row)
                except (KeyError, ValueError) as e:
                    log.warning("Skipping line %d – parse error: %s | row=%s", line_num, e, row)

    def count(self) -> int:
        """Return total number of data rows (reads file once)."""
        with self.filepath.open(newline="", encoding="utf-8") as fh:
            return sum(1 for _ in csv.DictReader(fh))


# ══════════════════════════════════════════════════════════════════════════════
#  Producer
# ══════════════════════════════════════════════════════════════════════════════

class CarbonEmissionProducer:
    """
    Reads a carbon emission CSV, enriches each row with an ingestion timestamp,
    and publishes records to Kafka in fixed-size batches with a timed pause
    between each batch.

    Lifecycle
    ---------
        producer = CarbonEmissionProducer(config)
        producer.connect()
        producer.run()          # blocks until CSV is exhausted or SIGINT
        producer.close()

    Or use as a context manager:
        with CarbonEmissionProducer(config) as p:
            p.run()
    """

    def __init__(self, config: ProducerConfig):
        self.config   = config
        self._producer: KafkaProducer | None = None
        self._running = True

        # Stats
        self._total_sent      = 0
        self._total_failed    = 0
        self._batches_sent    = 0

        # Graceful shutdown on Ctrl+C or Docker stop
        signal.signal(signal.SIGINT,  self._handle_shutdown)
        signal.signal(signal.SIGTERM, self._handle_shutdown)

    # ── Connection ───────────────────────────────────────────────────────────

    def connect(self) -> "CarbonEmissionProducer":
        """Initialise the Kafka producer connection. Call before run()."""
        log.info("Connecting to Kafka: %s", self.config.bootstrap_servers)
        try:
            self._producer = KafkaProducer(
                bootstrap_servers    = self.config.bootstrap_servers,
                acks                 = self.config.acks,
                retries              = self.config.retries,
                linger_ms            = self.config.linger_ms,
                compression_type     = self.config.compression_type,
                request_timeout_ms   = self.config.request_timeout_ms,
                delivery_timeout_ms  = self.config.delivery_timeout_ms,
                # Pre-serialised bytes – we do serialisation in EmissionRecord
                value_serializer     = lambda v: v,
                key_serializer       = lambda k: k.encode("utf-8") if k else None,
            )
            log.info("✅ Connected to Kafka.")
        except NoBrokersAvailable as exc:
            raise ConnectionError(
                f"No Kafka brokers available at {self.config.bootstrap_servers}"
            ) from exc
        return self

    def close(self):
        """Flush pending messages and close the producer gracefully."""
        if self._producer:
            log.info("Flushing remaining messages...")
            self._producer.flush(timeout=30)
            self._producer.close()
            self._producer = None
        self._log_summary()

    # ── Context Manager ──────────────────────────────────────────────────────

    def __enter__(self) -> "CarbonEmissionProducer":
        return self.connect()

    def __exit__(self, *_):
        self.close()

    # ── Core Logic ───────────────────────────────────────────────────────────

    def run(self):
        """
        Main loop:
          1. Read CSV lazily via CSVReader
          2. Group records into batches of `config.batch_size`
          3. Send each batch to Kafka
          4. Wait `config.wait_seconds` before the next batch
          5. Repeat until CSV is exhausted or a shutdown signal is received
        """
        if not self._producer:
            raise RuntimeError("Call connect() before run().")

        reader     = CSVReader(self.config.csv_file)
        total_rows = reader.count()
        log.info("Total rows in CSV: %d", total_rows)
        log.info(
            "Batch plan: %d records/batch, %ds pause → ~%d batches",
            self.config.batch_size,
            self.config.wait_seconds,
            -(-total_rows // self.config.batch_size),   # ceiling division
        )

        record_iter = iter(reader)
        batch_number = 0

        while self._running:
            # ── Collect next batch ───────────────────────────────────────────
            batch = []
            for record in record_iter:
                batch.append(record)
                if len(batch) >= self.config.batch_size:
                    break

            if not batch:
                log.info("📭 CSV fully consumed. Producer finished.")
                break

            batch_number += 1
            log.info(
                "─── Batch %d │ %d records ───────────────────────────────",
                batch_number, len(batch)
            )

            # ── Send batch ───────────────────────────────────────────────────
            self._send_batch(batch, batch_number)

            # ── Wait before next batch (unless this was the last one) ────────
            remaining = total_rows - (self._total_sent + self._total_failed)
            if remaining > 0 and self._running:
                self._wait(self.config.wait_seconds, batch_number)

    def _send_batch(self, records: list[EmissionRecord], batch_number: int):
        """Send every record in the batch asynchronously with delivery callbacks."""
        for record in records:
            if not self._running:
                break
            self._send_record(record, batch_number)

        # Flush this batch before waiting – ensures records are on the broker
        self._producer.flush(timeout=30)
        log.info(
            "✅ Batch %d flushed. Sent so far: %d | Failed: %d",
            batch_number, self._total_sent, self._total_failed
        )

    def _send_record(self, record: EmissionRecord, batch_number: int):
        """
        Publish a single EmissionRecord to Kafka.

        Key   = country name  → all events for the same country land on the
                                same partition (preserves ordering per country)
        Value = JSON bytes from EmissionRecord.to_json_bytes()
        """
        key = record.country

        (
            self._producer
            .send(
                self.config.topic,
                key   = key,
                value = record.to_json_bytes(),
            )
            .add_callback(self._on_success, record=record, batch=batch_number)
            .add_errback(self._on_error,   record=record, batch=batch_number)
        )

    # ── Callbacks ────────────────────────────────────────────────────────────

    def _on_success(self, metadata, record: EmissionRecord, batch: int):
        self._total_sent += 1
        log.info(
            "  📤 [Batch %d | #%4d] %-20s %-15s %d → topic=%s part=%d offset=%d",
            batch,
            self._total_sent,
            record.country,
            record.continent,
            record.year,
            metadata.topic,
            metadata.partition,
            metadata.offset,
        )

    def _on_error(self, exc: Exception, record: EmissionRecord, batch: int):
        self._total_failed += 1
        log.error(
            "  ❌ [Batch %d] Failed to send %s/%d: %s",
            batch, record.country, record.year, exc
        )

    # ── Wait with countdown ──────────────────────────────────────────────────

    def _wait(self, seconds: int, batch_number: int):
        """
        Sleep between batches. Wakes up every second to stay responsive
        to SIGINT/SIGTERM so shutdown is never more than 1 second delayed.
        """
        log.info(
            "⏱  Batch %d complete. Waiting %ds before next batch...",
            batch_number, seconds
        )
        for remaining in range(seconds, 0, -1):
            if not self._running:
                log.info("Shutdown during wait – skipping remaining %ds.", remaining)
                break
            if remaining % 60 == 0 or remaining <= 10:
                log.info("  ⏳ Next batch in %ds...", remaining)
            time.sleep(1)

    # ── Shutdown ─────────────────────────────────────────────────────────────

    def _handle_shutdown(self, signum, _frame):
        log.info(
            "🛑 Signal %s received – finishing current batch then stopping.",
            signal.Signals(signum).name
        )
        self._running = False

    def _log_summary(self):
        log.info(
            "═══ Summary ═══ Batches: %d │ Sent: %d │ Failed: %d",
            self._batches_sent, self._total_sent, self._total_failed
        )


# ══════════════════════════════════════════════════════════════════════════════
#  CLI Entry Point
# ══════════════════════════════════════════════════════════════════════════════

def parse_args() -> ProducerConfig:
    parser = argparse.ArgumentParser(
        description="Stream a carbon-emission CSV to Kafka in timed batches."
    )
    parser.add_argument("--file",        default="emissions.csv",      help="Path to CSV file")
    parser.add_argument("--brokers",     default="localhost:9092",      help="Comma-separated broker list")
    parser.add_argument("--topic",       default="carbon-emissions",    help="Target Kafka topic")
    parser.add_argument("--batch-size",  default=5,   type=int,         help="Records per batch (default: 5)")
    parser.add_argument("--wait",        default=300, type=int,         help="Seconds between batches (default: 300)")
    parser.add_argument("--acks",        default="all",                 help="Producer acks setting (0, 1, all)")
    parser.add_argument("--compression", default="gzip",                help="Compression: gzip, snappy, lz4, none")

    args = parser.parse_args()

    return ProducerConfig(
        bootstrap_servers = [b.strip() for b in args.brokers.split(",")],
        topic             = args.topic,
        csv_file          = args.file,
        batch_size        = args.batch_size,
        wait_seconds      = args.wait,
        acks              = args.acks,
        compression_type  = None if args.compression == "none" else args.compression,
    )


def main():
    config = parse_args()

    log.info("═" * 60)
    log.info("  Carbon Emission Kafka Producer")
    log.info("  Topic      : %s", config.topic)
    log.info("  Source     : %s", config.csv_file)
    log.info("  Brokers    : %s", config.bootstrap_servers)
    log.info("  Batch size : %d records", config.batch_size)
    log.info("  Batch wait : %ds (%dm)", config.wait_seconds, config.wait_seconds // 60)
    log.info("═" * 60)

    try:
        with CarbonEmissionProducer(config) as producer:
            producer.run()
    except FileNotFoundError as e:
        log.error("%s", e)
    except ConnectionError as e:
        log.error("%s", e)
    except Exception as e:
        log.exception("Unexpected error: %s", e)


if __name__ == "__main__":
    main()