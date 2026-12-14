"""Kafka adapters. Commit offsets only after a local transaction has committed."""
from dataclasses import asdict
from hashlib import sha256
import json
import os

from .ledger import Event, InvalidEvent
from .sample import sample


def config():
    return {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")}


def produce(topic):
    from confluent_kafka import Producer
    producer = Producer({**config(), "enable.idempotence": True, "message.timeout.ms": 20000})
    failures = []

    def delivered(error, _):
        if error:
            failures.append(str(error))

    for event in sample():
        producer.produce(topic, key=event.payment_id.encode(),
                         value=json.dumps(asdict(event)).encode(), on_delivery=delivered)
        producer.poll(0)
    if producer.flush(30) or failures:
        raise RuntimeError("Delivery incomplete. Replay with the same event IDs.")


def handle(ledger, raw, source, key):
    try:
        if not raw or len(raw) > 8192:
            raise InvalidEvent("empty or oversized message")
        try:
            payload = json.loads(raw)
        except (ValueError, RecursionError) as exc:
            raise InvalidEvent("invalid JSON") from exc
        event = Event.parse(payload)
        if key != event.payment_id.encode():
            raise InvalidEvent("partition key differs from payment ID")
        return ledger.ingest(event)
    except InvalidEvent as exc:
        ledger.quarantine(source, sha256(raw or b"").hexdigest(), str(exc))
        return "quarantined"


def process_message(consumer, ledger, message):
    source = f"{message.topic()}:{message.partition()}:{message.offset()}"
    result = handle(ledger, message.value(), source, message.key())
    consumer.commit(message=message, asynchronous=False)
    return result


def consume(ledger, topic):
    from confluent_kafka import Consumer, KafkaException
    consumer = Consumer({**config(), "group.id": "paymentops-v1",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    try:
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            print(process_message(consumer, ledger, message), flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
