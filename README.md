# PaymentOps

A Python pipeline that reconciles a double-entry journal against independent processor statements. The demo deliberately delivers refunds early, repeats messages and introduces settlement errors. All events are synthetic.

## Try it in one minute

From this directory, using Python 3.11 or later, run

```sh
python -m paymentops demo
python -m unittest discover -s tests -v
```

Open **out/index.html** in a browser. Select **PAY-8403** to see a refund arrive before its payment and a statement that differs from the ledger by ₩2,000. Search for **REF-7** to see why a rejected refund still needs review even though the recorded balances agree. Filters also apply to the CSV download.

The first run delivers 108 messages for 48 payment IDs. Six messages replay existing events. There are 56 posted transactions, 112 ledger entries, 45 statement records and one rejected refund. Running the same workload again leaves the journal unchanged. The demo uses a dedicated local `demo.sqlite3` and ignores the database environment variable.

| Review result | IDs |
| --- | ---: |
| Matched | 39 |
| Amount mismatch | 3 |
| Missing settlement | 3 |
| Missing payment | 1 |
| Currency mismatch | 1 |
| Rejected event | 1 |

## Processing contract

```json
{"event_id":"ref-41","payment_id":"pay-12","kind":"refund","amount_minor":1250,"currency":"USD"}
```

1. The producer keys events by payment ID. The source must keep the same event ID on retries. Amounts are integer cents for USD and SGD and whole won for KRW.
2. The consumer acquires a per-payment row lock in PostgreSQL. A unique event ID and a transaction protect the receipt, decision and journal. A replay with a different payload is quarantined. SQLite serializes writes for the local run.
3. A capture debits processor clearing and credits merchant payable. A refund reverses those accounts. Each journal row contains one amount and both accounts. The `ledger_entries` view expands it into two signed entries.
4. Early refunds wait for the capture. The worker retries them in receipt order under the same lock. It rejects over-refunds, a second capture, a second statement and cross-currency refunds.
5. A statement is independent evidence. Reconciliation compares the journal net to one final statement per payment ID. The difference is statement minus ledger. Missing values stay empty. A fully refunded payment can match a zero statement.
6. Kafka offsets are committed after the database commit. A crash between commits causes a safe replay. Malformed messages leave only a topic, partition, offset, digest and reason in `quarantine`. Unexpected database errors stop the consumer before acknowledgement.

## Run with Kafka and PostgreSQL

Use Docker Compose and a Python virtual environment. The example is for a local shell. Keep the same development password for the lifetime of the Postgres volume. The demo broker uses plaintext and loopback ports.

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[stream]'
export PGPASSWORD="$(python -c 'import secrets; print(secrets.token_hex(18))')"
export PAYMENTOPS_DB='postgresql://paymentops@127.0.0.1:5432/paymentops'
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --partitions 3 --replication-factor 1 --topic payments.v1
python -m paymentops init
python -m paymentops produce
python -m paymentops consume
```

When the consumer is idle after processing 108 deliveries, press Ctrl+C in that terminal. Continue with

```sh
python -m paymentops report --out out/stream
TEST_PG_URL="$PAYMENTOPS_DB" python -m unittest discover -s tests -v
docker compose stop
```

The integration suite creates and drops its own temporary test schemas. Use a development database. `KAFKA_BOOTSTRAP` defaults to `localhost:9092` and `KAFKA_TOPIC` to `payments.v1`. To inspect quarantined deliveries, query `SELECT source, reason FROM quarantine`. The dashboard is scoped to valid payment IDs.

## Daily reporting

Install this package with `pip install '.[stream,aws]'` in an Airflow 2.10 environment and copy `dags/paymentops_daily.py` into the DAG folder. Configure `PAYMENTOPS_DB` on the worker, then enable the DAG. The scheduled task takes a current snapshot at 02:00 UTC with two retries. It writes an HTML report, a CSV of minor units and a JSON history under `REPORT_ROOT` (default `/tmp/paymentops`). Mount durable storage if these files must survive worker shutdown.

For optional S3 delivery, configure `REPORT_BUCKET` and an AWS role with write permission scoped to `paymentops/*` in a private test bucket. Credentials come from the SDK provider chain. The task requests SSE-S3. Each run writes to `paymentops/YYYYMMDD/`. Retries replace that run's files individually. A retry takes a fresh snapshot, so this is not an immutable historical close.

## Verification and limits

The tests cover a crash during posting, a failed offset acknowledgement, competing refunds, duplicate IDs, invalid inputs, late payments, amount and currency differences, and batch export. The S3 unit test uses a mock client. The in-process Kafka smoke test is optional and requires the stream dependencies.

```sh
python -m tests.kafka_smoke
```

This is a portfolio simulator. It assumes one final net statement per payment, stable source IDs and no fees, split settlements, disputes or FX. A distinct refund ID represents a new refund. The report reads the full event history in memory. For a larger deployment, partition reconciliation by settlement cycle, add statement revisions and access controls, and benchmark the workload before choosing a production configuration.
