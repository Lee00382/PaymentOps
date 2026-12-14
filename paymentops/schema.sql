CREATE TABLE IF NOT EXISTS streams (
    payment_id TEXT PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY,
    event_id TEXT UNIQUE NOT NULL,
    payment_id TEXT NOT NULL REFERENCES streams(payment_id),
    kind TEXT NOT NULL CHECK (kind IN ('payment','refund','settlement')),
    currency TEXT NOT NULL CHECK (currency IN ('USD','KRW','SGD')),
    amount_minor BIGINT NOT NULL CHECK (amount_minor >= 0 AND (amount_minor > 0 OR kind = 'settlement')),
    status TEXT NOT NULL CHECK (status IN ('pending','posted','rejected','reported')),
    reason TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS event_lookup ON events(payment_id, status, kind, seq);
CREATE UNIQUE INDEX IF NOT EXISTS one_capture ON events(payment_id)
    WHERE kind='payment' AND status='posted';
CREATE UNIQUE INDEX IF NOT EXISTS one_statement ON events(payment_id)
    WHERE kind='settlement' AND status='reported';

CREATE TABLE IF NOT EXISTS journal (
    event_id TEXT PRIMARY KEY REFERENCES events(event_id),
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    currency TEXT NOT NULL CHECK (currency IN ('USD','KRW','SGD')),
    debit TEXT NOT NULL CHECK (debit IN ('processor_clearing','merchant_payable')),
    credit TEXT NOT NULL CHECK (credit IN ('processor_clearing','merchant_payable')),
    CHECK (debit <> credit)
);

CREATE TABLE IF NOT EXISTS quarantine (
    source TEXT PRIMARY KEY,
    digest TEXT NOT NULL,
    reason TEXT NOT NULL
);

