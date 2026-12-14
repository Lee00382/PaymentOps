"""Exercise the real Python client against librdkafka's local mock broker."""
from contextlib import closing
from unittest.mock import patch
import os
import time

from confluent_kafka import Consumer, Producer

from paymentops import stream
from paymentops.ledger import Ledger
from paymentops.reconcile import snapshot


def main():
    cluster = Producer({"test.mock.num.brokers": 1})
    broker = next(iter(cluster.list_topics(timeout=5).brokers.values()))
    endpoint = f"{broker.host}:{broker.port}"
    with patch.dict(os.environ, KAFKA_BOOTSTRAP=endpoint), closing(Ledger()) as db:
        topic = "payments.v1"
        stream.produce(topic)
        consumer = Consumer({**stream.config(), "group.id": "smoke", "auto.offset.reset": "earliest",
                             "enable.auto.commit": False})
        consumer.subscribe([topic])
        deadline = time.monotonic() + 40
        delivered = 0
        try:
            while delivered < 108 and time.monotonic() < deadline:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(message.error())
                stream.process_message(consumer, db, message)
                delivered += 1
            rows = snapshot(db)["rows"]
            totals = delivered, len(rows), sum(bool(r["issues"]) for r in rows)
            if totals != (108, 48, 9):
                raise AssertionError(totals)
            print("108 deliveries, 48 payment IDs, 9 exceptions")
        finally:
            consumer.close()


if __name__ == "__main__":
    main()
