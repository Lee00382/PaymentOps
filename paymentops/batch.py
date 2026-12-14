"""Daily, current-state reconciliation. Re-running a run replaces its own artifacts."""
from contextlib import closing
from pathlib import Path
import os
import re

from .ledger import Ledger
from .reconcile import snapshot, write_report


def run_batch(run_key, url, root, bucket=None, client=None):
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", run_key):
        raise ValueError("invalid run key")
    folder = Path(root) / run_key
    with closing(Ledger(url, initialize=False)) as db:
        data = snapshot(db)
    write_report(data, folder)
    if bucket:
        if client is None:
            import boto3
            client = boto3.client("s3")
        for name, mime in [("snapshot.json", "application/json"), ("reconciliation.csv", "text/csv"),
                           ("index.html", "text/html")]:
            client.put_object(Bucket=bucket, Key=f"paymentops/{run_key}/{name}",
                              Body=(folder / name).read_bytes(), ContentType=mime,
                              ServerSideEncryption="AES256")
    return {"payment_ids": len(data["rows"]), "review": sum(bool(r["issues"]) for r in data["rows"])}


def scheduled(run_key):
    return run_batch(run_key, os.environ["PAYMENTOPS_DB"],
                     os.getenv("REPORT_ROOT", "/tmp/paymentops"), os.getenv("REPORT_BUCKET"))
