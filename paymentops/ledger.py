"""A transaction encloses event receipt, decisions and journal writes."""
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
import re
import sqlite3


class InvalidEvent(ValueError):
    """Permanent input failure, safe to quarantine."""


@dataclass(frozen=True)
class Event:
    event_id: str
    payment_id: str
    kind: str
    amount_minor: int
    currency: str

    def __post_init__(self):
        for value in (self.event_id, self.payment_id):
            if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", value):
                raise InvalidEvent("invalid identifier")
        if self.kind not in ("payment", "refund", "settlement"):
            raise InvalidEvent("unsupported event kind")
        if self.currency not in ("USD", "KRW", "SGD"):
            raise InvalidEvent("unsupported currency")
        low = 0 if self.kind == "settlement" else 1
        if type(self.amount_minor) is not int or not low <= self.amount_minor <= 10**12:
            raise InvalidEvent("invalid amount in minor units")

    @classmethod
    def parse(cls, obj):
        if not isinstance(obj, dict) or obj.keys() != cls.__annotations__.keys():
            raise InvalidEvent("invalid fields")
        return cls(**obj)


class Ledger:
    """Use one connection per worker. SQLite is the standalone demo backend."""

    def __init__(self, url=":memory:", initialize=True):
        self.pg = str(url).startswith(("postgresql://", "postgres://"))
        if self.pg:
            import psycopg
            from psycopg.rows import dict_row
            self.db = psycopg.connect(url, autocommit=True, row_factory=dict_row)
        else:
            self.db = sqlite3.connect(url, isolation_level=None, timeout=15)
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA foreign_keys=ON")
        if initialize:
            self.migrate()

    def execute(self, query, params=()):
        return self.db.execute(query.replace("?", "%s") if self.pg else query, params)

    @contextmanager
    def transaction(self):
        self.execute("BEGIN" if self.pg else "BEGIN IMMEDIATE")
        try:
            yield
            self.execute("COMMIT")
        except BaseException:
            self.execute("ROLLBACK")
            raise

    def migrate(self):
        sql = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
        if self.pg:
            sql = sql.replace("seq INTEGER PRIMARY KEY", "seq BIGSERIAL PRIMARY KEY")
        with self.transaction():
            for statement in sql.split(";"):
                if statement.strip():
                    self.execute(statement)
            ddl = "CREATE OR REPLACE VIEW" if self.pg else "CREATE VIEW IF NOT EXISTS"
            self.execute(ddl + """ ledger_entries AS
                SELECT event_id, currency, debit AS account, amount_minor AS signed_minor FROM journal
                UNION ALL
                SELECT event_id, currency, credit, -amount_minor FROM journal""")

    def ingest(self, event):
        if not isinstance(event, Event):
            raise InvalidEvent("Event required")
        p = (event.payment_id,)
        with self.transaction():
            self.execute("INSERT INTO streams VALUES (?) ON CONFLICT DO NOTHING", p)
            if self.pg:
                self.execute("SELECT 1 FROM streams WHERE payment_id=? FOR UPDATE", p)
            values = asdict(event)
            insert = self.execute("""INSERT INTO events
                (event_id,payment_id,kind,amount_minor,currency,status)
                VALUES (?,?,?,?,?,'pending') ON CONFLICT(event_id) DO NOTHING""",
                tuple(values.values()))
            if not insert.rowcount:
                old = self.execute("SELECT * FROM events WHERE event_id=?", (event.event_id,)).fetchone()
                if any(old[k] != v for k, v in values.items()):
                    raise InvalidEvent("event ID reused with different data")
                return "duplicate"

            if event.kind == "settlement":
                if self.execute("SELECT 1 FROM events WHERE payment_id=? AND status='reported'", p).fetchone():
                    return self.decide(event, "rejected", "second statement")
                return self.decide(event, "reported")

            capture = self.execute("""SELECT * FROM events WHERE payment_id=?
                AND kind='payment' AND status='posted'""", p).fetchone()
            if event.kind == "refund":
                if not capture:
                    return self.decide(event, "pending", "waiting for payment")
                return self.refund(event, capture)

            if capture:
                return self.decide(event, "rejected", "second payment")
            self.post(event)
            waiting = self.execute("""SELECT event_id,payment_id,kind,amount_minor,currency
                FROM events WHERE payment_id=? AND status='pending' AND kind='refund'
                ORDER BY seq""", p).fetchall()
            for row in waiting:
                self.refund(Event(**dict(row)), values)
            return "posted"

    def decide(self, event, state, reason=""):
        self.execute("UPDATE events SET status=?, reason=? WHERE event_id=?",
                     (state, reason, event.event_id))
        return state

    def refund(self, event, capture):
        if capture["currency"] != event.currency:
            return self.decide(event, "rejected", "refund currency differs")
        total = self.execute("""SELECT COALESCE(SUM(amount_minor),0) AS amount FROM events
            WHERE payment_id=? AND kind='refund' AND status='posted'""",
            (event.payment_id,)).fetchone()["amount"]
        if total + event.amount_minor > capture["amount_minor"]:
            return self.decide(event, "rejected", "refund exceeds balance")
        return self.post(event)

    def post(self, event):
        dr, cr = "processor_clearing", "merchant_payable"
        if event.kind == "refund":
            dr, cr = cr, dr
        self.execute("INSERT INTO journal(event_id, amount_minor, currency, debit, credit) VALUES (?,?,?,?,?)",
                     (event.event_id, event.amount_minor, event.currency, dr, cr))
        return self.decide(event, "posted")

    def quarantine(self, source, digest, reason):
        with self.transaction():
            self.execute("INSERT INTO quarantine VALUES (?,?,?) ON CONFLICT DO NOTHING",
                         (source, digest, reason))

    def close(self):
        self.db.close()
