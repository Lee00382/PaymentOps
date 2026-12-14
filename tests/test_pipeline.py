from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import asdict, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock
from uuid import uuid4
import csv
import json
import os

from paymentops.ledger import Event, InvalidEvent, Ledger
from paymentops.reconcile import snapshot, write_report
from paymentops.sample import sample
from paymentops.stream import handle, process_message


PAY = Event("cap", "p1", "payment", 1000, "USD")
REF = Event("ref", "p1", "refund", 300, "USD")
STL = Event("stl", "p1", "settlement", 700, "USD")


class Pipeline(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.pg = os.getenv("TEST_PG_URL")
        self.url = self.pg or str(Path(temp.name) / "test.sqlite3")
        self.schema = "test_" + uuid4().hex
        if self.pg:
            admin = Ledger(self.pg, initialize=False)
            self.addCleanup(admin.close)
            admin.execute("CREATE SCHEMA " + self.schema)
            self.addCleanup(admin.execute, "DROP SCHEMA " + self.schema + " CASCADE")
        self.db = self.connect()
        self.addCleanup(self.db.close)
        self.db.migrate()

    def connect(self):
        conn = Ledger(self.url, initialize=False)
        if self.pg:
            conn.execute("SET search_path TO " + self.schema)
        return conn

    def row(self):
        return snapshot(self.db)["rows"][0]

    def count(self, table):
        return self.db.execute("SELECT count(*) AS n FROM " + table).fetchone()["n"]

    def test_repeated_delivery(self):
        self.assertEqual(self.db.ingest(PAY), "posted")
        self.assertEqual(self.db.ingest(PAY), "duplicate")
        self.assertEqual(self.count("ledger_entries"), 2)

    def test_changed_payload(self):
        self.db.ingest(PAY)
        with self.assertRaises(InvalidEvent):
            self.db.ingest(replace(PAY, payment_id="other"))
        self.assertEqual(self.count("streams"), 1)

    def test_order_independent_match(self):
        for item in (STL, REF, REF, PAY):
            self.db.ingest(item)
        self.assertEqual(self.row()["status"], "Matched")
        self.assertEqual(self.row()["expected"], 700)
        self.assertEqual(self.count("ledger_entries"), 4)

    def test_unresolved(self):
        self.db.ingest(REF)
        self.assertEqual(self.row()["issues"], ["Missing payment", "Pending refund"])
        self.assertEqual(self.count("journal"), 0)

    def test_refund_limit_and_currency(self):
        for item in (PAY, REF):
            self.db.ingest(item)
        for item in (replace(REF, event_id="tooMuch", amount_minor=701),
                     replace(REF, event_id="wrong", currency="KRW")):
            self.assertEqual(self.db.ingest(item), "rejected")
        self.assertEqual(self.row()["expected"], 700)

    def test_zero_is_not_missing(self):
        for item in (PAY, replace(REF, amount_minor=1000), replace(STL, amount_minor=0)):
            self.db.ingest(item)
        self.assertEqual(self.row()["status"], "Matched")

    def test_second_capture_and_statement(self):
        for item in (PAY, STL):
            self.db.ingest(item)
            self.assertEqual(self.db.ingest(replace(item, event_id=item.event_id + "2")), "rejected")
        self.assertEqual(self.row()["issues"], ["Amount mismatch", "Rejected event"])
        self.assertEqual(self.row()["difference"], -300)

    def test_statement_currency(self):
        self.db.ingest(PAY)
        self.db.ingest(replace(STL, currency="SGD"))
        self.assertEqual(self.row()["status"], "Currency mismatch")
        self.assertIsNone(self.row()["difference"])

    def test_missing_sides(self):
        self.db.ingest(STL)
        self.assertEqual(self.row()["status"], "Missing payment")
        self.db.ingest(replace(PAY, payment_id="p2"))
        self.assertEqual(snapshot(self.db)["rows"][1]["status"], "Missing settlement")

    def test_invalid_payloads(self):
        for fields in ({"amount_minor": True}, {"amount_minor": 0}, {"amount_minor": 1.1},
                       {"currency": "EUR"}, {"payment_id": "=formula"}, {"kind": "x"}, {"extra": 1}):
            with self.assertRaises(InvalidEvent):
                Event.parse(asdict(PAY) | fields)

    def test_injected_failure_is_atomic(self):
        self.db.ingest(REF)
        with mock.patch.object(self.db, "refund", side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                self.db.ingest(PAY)
        self.assertEqual(self.count("journal"), 0)
        self.assertEqual(self.count("events"), 1)
        self.db.ingest(PAY)
        self.assertEqual(self.row()["expected"], 700)

    def test_concurrent_refund_limit(self):
        self.db.ingest(PAY)

        def work(i):
            with closing(self.connect()) as db:
                return db.ingest(replace(REF, event_id="r" + str(i)))
        with ThreadPoolExecutor(max_workers=5) as pool:
            results = list(pool.map(work, range(8)))
        self.assertEqual(results.count("posted"), 3)
        self.assertEqual(self.row()["expected"], 100)

    def test_malformed_and_colliding_messages_are_quarantined(self):
        self.db.ingest(PAY)
        for i, raw in enumerate((b"bad", b"{}", json.dumps(asdict(replace(PAY, amount_minor=5))).encode())):
            for _ in range(2):
                self.assertEqual(handle(self.db, raw, "part:" + str(i), b"p1"), "quarantined")
        self.assertEqual(self.count("quarantine"), 3)
        self.assertEqual(self.count("journal"), 1)

    def test_offset_failure_retries_safely(self):
        msg = mock.Mock()
        msg.key.return_value = b"p1"
        msg.value.return_value = json.dumps(asdict(PAY)).encode()
        consumer = mock.Mock()
        consumer.commit.side_effect = [RuntimeError(), None]
        with self.assertRaises(RuntimeError):
            process_message(consumer, self.db, msg)
        self.assertEqual(process_message(consumer, self.db, msg), "duplicate")
        self.assertEqual(self.count("journal"), 1)

    def test_db_fault_leaves_offset_uncommitted(self):
        msg = mock.Mock()
        msg.key.return_value = b"p1"
        msg.value.return_value = json.dumps(asdict(PAY)).encode()
        consumer = mock.Mock()
        with mock.patch.object(self.db, "post", side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                process_message(consumer, self.db, msg)
        consumer.commit.assert_not_called()

    def test_replay_balances_and_exports(self):
        for event in sample():
            self.db.ingest(event)
        for event in sample():
            self.assertEqual(self.db.ingest(event), "duplicate")
        self.assertEqual(self.count("events"), 102)
        self.assertEqual(self.count("ledger_entries"), 112)
        broken = self.db.execute("""SELECT event_id FROM ledger_entries GROUP BY event_id,currency
                                    HAVING sum(signed_minor)<>0 OR count(*)<>2""").fetchall()
        self.assertFalse(broken)
        data = snapshot(self.db)
        self.assertEqual(sum(not r["issues"] for r in data["rows"]), 39)
        with TemporaryDirectory() as tmp:
            html = write_report(data, tmp)
            self.assertNotIn("__PAYLOAD__", html.read_text(encoding="utf-8"))
            with (Path(tmp) / "reconciliation.csv").open() as f:
                self.assertEqual(len(list(csv.DictReader(f))), 48)
