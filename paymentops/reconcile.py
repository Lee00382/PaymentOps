"""Read one consistent snapshot. Settlement statements never alter the journal."""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import csv
import json


def snapshot(ledger):
    rows = {}
    counts = Counter()
    query = """SELECT e.*,j.debit,j.credit,j.amount_minor AS posted_minor,
        j.currency AS posted_currency FROM events e LEFT JOIN journal j USING(event_id)
        ORDER BY e.payment_id,e.seq"""
    for record in ledger.execute(query):
        event = dict(record)
        key = event["payment_id"]
        row = rows.setdefault(key, dict(payment_id=key, currency=None, expected=None,
            statement_currency=None, actual=None, difference=None, issues=[], history=[]))
        row["history"].append(event)
        counts[event["status"]] += 1
        if event["status"] == "reported":
            row.update(statement_currency=event["currency"], actual=event["amount_minor"])
        elif event["status"] == "posted":
            if event["posted_minor"] != event["amount_minor"] or event["posted_currency"] != event["currency"]:
                raise RuntimeError("Journal integrity check failed for " + event["event_id"])
            sign = 1 if event["debit"] == "processor_clearing" else -1
            row.update(currency=event["posted_currency"],
                       expected=(row["expected"] or 0) + sign * event["posted_minor"])
        elif event["status"] == "rejected":
            row["issues"].append("Rejected event")
        else:
            row["issues"].append("Pending refund")
    for row in rows.values():
        issues = row["issues"]
        if row["expected"] is None:
            issues.insert(0, "Missing payment")
        elif row["actual"] is None:
            issues.insert(0, "Missing settlement")
        elif row["statement_currency"] != row["currency"]:
            issues.insert(0, "Currency mismatch")
        else:
            row["difference"] = row["actual"] - row["expected"]
            if row["difference"]:
                issues.insert(0, "Amount mismatch")
        row["issues"] = list(dict.fromkeys(issues))
        row["status"] = issues[0] if issues else "Matched"
    ordered = sorted(rows.values(), key=lambda r: (not r["issues"], r["payment_id"]))
    return dict(generated=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                counts=dict(counts), rows=ordered)


def write_report(data, folder):
    folder = Path(folder)
    folder.mkdir(exist_ok=True, parents=True)
    payload = json.dumps(data, ensure_ascii=True, separators=(",", ":"))
    (folder / "snapshot.json").write_text(payload, encoding="utf-8")
    template = Path(__file__).with_name("report.html").read_text(encoding="utf-8")
    html = template.replace("__PAYLOAD__", payload.replace("<", r"\u003c"))
    (folder / "index.html").write_text(html, encoding="utf-8")
    with (folder / "reconciliation.csv").open("w", encoding="utf-8", newline="") as out:
        writer = csv.writer(out)
        keys = ["payment_id", "currency", "expected", "statement_currency", "actual",
                "difference", "status"]
        writer.writerow([k + "_minor" if k in ("expected", "actual", "difference") else k
                         for k in keys] + ["issues"])
        for row in data["rows"]:
            writer.writerow([row[k] for k in keys] + [" | ".join(row["issues"])])
    return folder / "index.html"
