import json
import logging
import os
import signal
import time
from confluent_kafka import Consumer, KafkaError
import clickhouse_connect
from clickhouse_connect.driver.client import Client

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
TOPIC = "raw-data"
BATCH_SIZE = int(os.getenv("CH_BATCH_SIZE", "100"))
FLUSH_INTERVAL_SEC = float(os.getenv("CH_FLUSH_INTERVAL", "2.0"))

running = True


def get_clickhouse_client() -> Client:
    """Creates ClickHouse client from environment variables."""
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=os.getenv("CLICKHOUSE_DATABASE", "analytics"),
    )


def init_db() -> Client:
    """Creates raw table if not exists and returns client."""
    client = get_clickhouse_client()
    client.command("""
        CREATE TABLE IF NOT EXISTS analytics.raw_trades
        (
            payload String,
            ingested_at DateTime DEFAULT now()
        )
        ENGINE = MergeTree()
        ORDER BY ingested_at
        TTL ingested_at + INTERVAL 7 DAY
        SETTINGS index_granularity = 8192;
    """)
    return client


def shutdown(signum, frame):
    global running
    logger.info("Shutdown signal received, stopping gracefully...")
    running = False


signal.signal(signal.SIGINT, shutdown)
signal.signal(signal.SIGTERM, shutdown)


def flush_batch(chclient: Client, consumer: Consumer, batch: list[list[str]]) -> bool:
    """Inserts accumulated batch into ClickHouse and commits Kafka offsets."""
    if not batch:
        return True
    try:
        chclient.insert(
            "analytics.raw_trades",
            batch,
            column_names=["payload"],
        )
        consumer.commit(asynchronous=False)
        logger.info("Flushed %d messages to raw_trades and committed offsets.", len(batch))
        return True
    except Exception as e:
        logger.error("Failed to insert batch into ClickHouse: %s", e)
        return False


def main():
    logger.info("Connecting to Kafka: %s", KAFKA_SERVERS)
    consumer = Consumer({
        "bootstrap.servers": KAFKA_SERVERS,
        "group.id": "clickhouse-trades-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])

    chclient = init_db()
    batch: list[list[str]] = []
    last_flush = time.monotonic()

    logger.info("Starting to consume messages (batch_size=%d, flush_sec=%.1f)...", BATCH_SIZE, FLUSH_INTERVAL_SEC)
    while running:
        msg = consumer.poll(timeout=0.5)

        if msg is not None:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Kafka error: %s", msg.error())
            else:
                try:
                    raw = msg.value().decode("utf-8")
                    data = json.loads(raw)
                    if data.get("method") == "trades_update":
                        batch.append([raw])
                except Exception as e:
                    logger.warning("Skipping malformed message: %s", e)

        now = time.monotonic()
        if len(batch) >= BATCH_SIZE or (batch and (now - last_flush) >= FLUSH_INTERVAL_SEC):
            if flush_batch(chclient, consumer, batch):
                batch.clear()
                last_flush = now
            else:
                time.sleep(1.0)

    # Final flush on graceful shutdown
    if batch:
        flush_batch(chclient, consumer, batch)

    logger.info("Closing connections...")
    consumer.close()
    chclient.close()
    logger.info("Done.")


if __name__ == "__main__":
    main()
