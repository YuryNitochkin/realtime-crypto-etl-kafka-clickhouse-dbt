import asyncio
import json
import logging
import os
import signal

import websockets
from confluent_kafka import Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "raw-data"
WS_URL = "wss://wss.whitebit.com/ws"
PAIR = os.getenv("TRADING_PAIR", "BTC_USDT")


def delivery_report(err, msg):
    if err is not None:
        logger.error("Delivery failed: %s", err)
    else:
        logger.debug("Delivered to %s [%d] @ offset %d", msg.topic(), msg.partition(), msg.offset())


async def producer_loop(stop_event: asyncio.Event):
    kafka_producer = Producer({
        "bootstrap.servers": KAFKA_SERVERS,
        "acks": "1",
        "linger.ms": 50,
    })

    try:
        while not stop_event.is_set():
            try:
                async with websockets.connect(WS_URL, ping_interval=None) as ws:
                    logger.info("Connected to WhiteBIT WebSocket (%s)", PAIR)

                    await ws.send(json.dumps({
                        "id": 1,
                        "method": "trades_subscribe",
                        "params": [PAIR],
                    }))

                    async def ping_loop():
                        while True:
                            await asyncio.sleep(50)
                            await ws.send(json.dumps({
                                "id": 0,
                                "method": "ping",
                                "params": [],
                            }))

                    ping_task = asyncio.create_task(ping_loop())

                    try:
                        async for message in ws:
                            if stop_event.is_set():
                                break

                            data = json.loads(message)
                            if data.get("method") != "trades_update":
                                continue

                            try:
                                kafka_producer.produce(
                                    topic=TOPIC,
                                    key=PAIR.encode("utf-8"),
                                    value=message.encode("utf-8"),
                                    callback=delivery_report,
                                )
                            except BufferError:
                                logger.warning("Kafka producer queue full, waiting...")
                                kafka_producer.poll(0.5)
                                kafka_producer.produce(
                                    topic=TOPIC,
                                    key=PAIR.encode("utf-8"),
                                    value=message.encode("utf-8"),
                                    callback=delivery_report,
                                )

                            kafka_producer.poll(0)
                    finally:
                        ping_task.cancel()

            except (websockets.exceptions.ConnectionClosed, OSError) as e:
                if not stop_event.is_set():
                    logger.warning("Connection lost: %s. Reconnecting in 5s...", e)
                    await asyncio.sleep(5)
    finally:
        logger.info("Flushing remaining messages to Kafka...")
        kafka_producer.flush(5.0)
        logger.info("Producer stopped cleanly.")


async def main():
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    await producer_loop(stop_event)


if __name__ == "__main__":
    asyncio.run(main())
