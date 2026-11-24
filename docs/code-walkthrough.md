# streaming-data-platform: code walkthrough

How to explain this project in an interview. Read it next to the code, [architecture.md](architecture.md),
[design.md](design.md) and the [runbook](runbook.md).

## 1. The 30-second version

> "It's a streaming lakehouse for IoT telemetry: Kafka into Spark Structured Streaming into Apache Iceberg tables in
> bronze, silver and gold layers on S3, queried with Trino. Every write is an idempotent MERGE, so CI deletes the
> checkpoint, replays all 20,000 records and asserts nothing doubled. Bad records go to a quarantine table with a
> reason, late data updates the right hourly aggregate, a data-quality gate reconciles gold against silver, and an
> erasure job removes one device's data from every table *and* every snapshot, so time travel can't bring it back."

## 2. File map

| File | What it does |
|---|---|
| `producer/telemetry_producer.py` | Realistic device readings plus controlled duplicates, late events and bad records; writes the expected counts |
| `sdp/schema.py` | Telemetry schema, metric ranges, table DDL (Iceberg, hidden partitioning) |
| `sdp/quality.py` | 8 validation rules as SQL expressions; first failing rule = reason |
| `sdp/transforms.py` | Pure DataFrame functions: Kafka → bronze, parse, dedupe, silver/rejects split, hourly gold |
| `jobs/stream_ingest.py` | The stream: `foreachBatch` → MERGE into bronze, quarantine, silver |
| `jobs/build_gold.py` | Recompute the last 48 h of hourly aggregates and MERGE |
| `jobs/dq_checks.py` | Reconcile gold vs silver, duplicates, null keys, reject rate; exit non-zero on failure |
| `jobs/maintenance.py` | Compaction, delete-file rewrite, snapshot expiry, manifest rewrite |
| `jobs/forget_device.py` | GDPR/DPDP erasure across tables and snapshots |
| `scripts/e2e.sh`, `verify_e2e.py` | The CI run: 20,000 events, replay, maintenance, exact assertions via Trino |
| `k8s/base`, `terraform/aws` | Strimzi + Spark Operator; MSK Serverless + EMR Serverless + Glue + S3 |

## 3. One record traced

1. Producer sends JSON to `device-telemetry`, keyed by device id.
2. `stream_ingest` micro-batch → `to_bronze` (raw payload, partition, offset) → MERGE into **bronze** on
   (topic, partition, offset).
3. `bronze_to_silver` → `parse` (`from_json`, permissive) → `split_valid_invalid` (rules) → `dedupe_latest`
   (window `row_number` per event_id) → MERGE into **silver** on `event_id`; rejects MERGE into **quarantine**.
4. `build_gold` (scheduled) recomputes the last 48 h by **event time** and MERGEs into **gold**.
5. `dq_checks` reconciles: sum of gold samples = silver rows per device/metric/hour.

## 4. Deep dives (pick one)

### a) Effectively-once with at-least-once parts

Kafka and Spark give at-least-once: producers resend, micro-batches retry, a lost checkpoint replays everything.
Instead of fighting that, every write is an **idempotent MERGE** keyed by an identity:
bronze/quarantine by Kafka (partition, offset), silver by `event_id`, gold by (device, metric, hour) with
`UPDATE SET *`. Proof: CI deletes the checkpoint, replays 20,000 records, and the 7 exact assertions still pass.

### b) Late data

Gold is grouped by **event time**, and each run recomputes a sliding 48-hour window and MERGEs it, so an event that
arrives hours late updates the hour it belongs to (409 late events in the test, all reconciled).

### c) Erasure from an immutable lake (`forget_device.py`)

An Iceberg DELETE only writes a new snapshot: the rows are still readable via `VERSION AS OF`. So, per table:
DELETE → `rewrite_data_files` (silver is merge-on-read, so deletes are only delete files until rewritten) →
`expire_snapshots(retain_last => 1)` → orphan removal → verify every remaining snapshot returns 0 rows. Trino then
**refuses** time travel to the pre-erasure snapshot. Caveat stated in the code: run it with writers stopped, and
Kafka keeps records until retention expires.

### d) Validation as data

Rules are `(reason, SQL condition)` pairs, combined into one nested `CASE` so the first failure names the reason;
`coalesce(..., false)` turns NULL comparisons into failures. Easy to review, test (every reason has a test) and extend.

## 5. Questions you'll likely get (with short answers)

| Question | Answer |
|---|---|
| Why Iceberg over Hive tables? | ACID commits, MERGE/DELETE, hidden partitioning, schema evolution, time travel, safe concurrent readers. |
| Why foreachBatch? | It gives a normal DataFrame per micro-batch, which allows MERGE into several tables; a plain streaming sink can only append. |
| Small files? | Streaming writes many; daily maintenance compacts (`rewrite_data_files`), expires snapshots and rewrites manifests. |
| Why bronze at all? | Raw, byte-for-byte audit copy: you can reprocess silver/gold after a bug fix without re-reading Kafka (which has retention). |
| How would it run on AWS? | MSK Serverless (IAM auth) → EMR Serverless jobs → Iceberg on S3 with the Glue catalog → Athena/Trino. In `terraform/aws`. |
| What's not exactly-once? | Nothing in the tables can double, but the quarantine/silver split depends on the rules version; reprocessing bronze with new rules is the fix. |

## 6. Practise before the interview

1. `pip install -r requirements-dev.txt && pytest -q` (10 tests, local Spark; needs Java 17).
2. `bash scripts/e2e.sh` (WSL), then run `sql/analytics.sql` in Trino.
3. Delete the checkpoint and run `python -m jobs.stream_ingest --once` again: counts don't change.
4. **Small change to make yourself:** add a 9th validation rule (e.g. RSSI must be negative) with a unit test, or a
   gold table for daily aggregates built from the hourly one.
