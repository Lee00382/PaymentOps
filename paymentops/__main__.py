import argparse
from collections import Counter
from contextlib import closing
import os

from .ledger import Ledger
from .reconcile import snapshot, write_report
from .sample import sample
from .stream import consume, produce


def main():
    parser = argparse.ArgumentParser(description="PaymentOps · simulation only")
    parser.add_argument("command", choices=("demo", "init", "produce", "consume", "report"))
    parser.add_argument("--out", default="out")
    args = parser.parse_args()
    topic = os.getenv("KAFKA_TOPIC", "payments.v1")
    if args.command == "produce":
        produce(topic)
        return
    demo = args.command == "demo"
    url = "demo.sqlite3" if demo else os.getenv("PAYMENTOPS_DB", "paymentops.sqlite3")
    with closing(Ledger(url, initialize=args.command in ("demo", "init"))) as db:
        if args.command == "init":
            return
        if args.command == "consume":
            consume(db, topic)
            return
        if demo:
            print("Deliveries:", dict(Counter(db.ingest(e) for e in sample())))
        data = snapshot(db)
        print("Payment IDs:", len(data["rows"]), "•", dict(Counter(r["status"] for r in data["rows"])))
        print("Open", write_report(data, args.out).resolve())


if __name__ == "__main__":
    main()
