# Databricks notebook source
# MAGIC %md
# MAGIC # Unified Financial Data Platform · Bronze
# MAGIC Use Unity Catalog compute and a writable project catalog. Set CATALOG below if needed.
# MAGIC Run through setup, upload the six original CSVs into the printed folder, then run the remaining cells.
# MAGIC Use one writer at a time. Keep each delivery folder immutable. Change DELIVERY for new arrivals.
# MAGIC Use a separate SCHEMA for scenario tests. The default creates a managed volume.
# MAGIC For existing ADLS Gen2 storage, pre-create an external volume named landing in that schema.
# MAGIC Each changed file is appended in full. Use the audit manifest to select one version per source in Silver.

# COMMAND ----------

import csv
import hashlib
import re
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
from pyspark.sql import functions as F

CATALOG = spark.sql("SELECT current_catalog()").first()[0]  # or your Unity Catalog name
SCHEMA = "finance_bronze"
DELIVERY = "baseline_001"
SOURCES = None  # all six, or a list such as ["payments"] for a partial delivery
if CATALOG in ("hive_metastore", "system") or not all(
    re.fullmatch(r"[A-Za-z0-9_-]+", x) for x in (CATALOG, SCHEMA, DELIVERY)
):
    raise ValueError("Choose a writable Unity Catalog catalog and simple names.")
spark.conf.set("spark.sql.session.timeZone", "UTC")
db = f"`{CATALOG}`.`{SCHEMA}`"
audit = db + ".ingestion_audit"
folder = Path("/Volumes") / CATALOG / SCHEMA / "landing" / DELIVERY
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {db}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {db}.landing")
folder.mkdir(exist_ok=True)
audit_schema = """run_id STRING, delivery STRING, source STRING, source_file STRING,
file_sha256 STRING, batch_id STRING, row_count BIGINT, status STRING,
logged_at TIMESTAMP, error_message STRING"""
spark.sql(f"CREATE TABLE IF NOT EXISTS {audit} ({audit_schema}) USING DELTA")
print("Upload original CSV files to", folder)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inspect the incoming files
# MAGIC Check CSV structure and count records. Leave business rules, missing callbacks and status comparisons to downstream processing.

# COMMAND ----------

# Match the generators' CSV column order for inspection, hashing and Bronze tables.
HEADERS = {
    "gateway_transactions": [
        "provider", "gateway_transaction_id", "payment_id", "order_id", "transaction_type",
        "original_capture_id", "event_id", "gateway_status", "amount_cents", "currency",
        "processed_at", "available_at",
    ],
    "ledger": [
        "ledger_entry_id", "journal_id", "source_reference", "payment_id", "entry_type",
        "account_code", "side", "amount_cents", "currency", "posted_at", "available_at",
    ],
    "orders": [
        "order_id", "merchant_id", "customer_id", "provider", "order_amount_cents",
        "discount_amount_cents", "currency", "order_status", "ordered_at", "available_at",
    ],
    "payments": [
        "payment_id", "order_id", "merchant_id", "customer_id", "provider",
        "gateway_transaction_id", "amount_cents", "currency", "attempted_at", "available_at",
        "payment_status", "paid_at", "callback_received_at", "status_available_at",
    ],
    "refunds_chargebacks": [
        "event_id", "payment_id", "provider", "original_capture_id", "gateway_transaction_id",
        "event_type", "event_at", "available_at", "amount_cents", "currency", "status",
    ],
    "settlements": [
        "settlement_line_id", "batch_id", "provider", "gateway_transaction_id", "payment_id",
        "settled_at", "available_at", "gross_cents", "fee_cents", "net_amount_cents", "currency",
    ],
}


def fingerprint(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def inspect_file(path, source):
    checksum = fingerprint(path)
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        header = next(reader, [])
        if header != HEADERS[source]:
            raise ValueError(f"Unexpected columns or order in {path.name}: {header}")
        count = 0
        for row in reader:
            if len(row) != len(header):
                raise ValueError(f"Wrong field count near line {reader.line_num}")
            count += 1
    return checksum, count


def plan(expected, stored):
    if stored == expected:
        return "EMPTY" if expected == 0 else "SKIPPED"
    if stored:
        raise ValueError(f"Stored {stored} rows for a file with {expected} records")
    return "LOAD"


# COMMAND ----------

def ingest(source, run_id):
    path = folder / (source + ".csv")
    table = db + "." + source
    batch = checksum = None
    count = None

    def log(status, message=None):
        row = (run_id, DELIVERY, source, str(path), checksum, batch, count,
               status, datetime.now(timezone.utc), message)
        spark.createDataFrame([row], schema=audit_schema).write.format("delta").mode("append").saveAsTable(audit)

    try:
        checksum, count = inspect_file(path, source)
        batch = source + "-" + checksum
        cols = HEADERS[source]
        raw = (spark.read.option("header", True).option("inferSchema", False)
               .option("multiLine", True).option("escape", '"')
               .option("mode", "FAILFAST").csv(str(path)))
        if raw.columns != cols:
            raise ValueError("Spark column order differs from source contract")
        records = (raw
            .withColumn("_record_hash", F.sha2(F.to_json(F.struct(*cols), {"ignoreNullFields":"false"}), 256))
            .withColumn("_source_system", F.lit(source))
            .withColumn("_source_file", F.lit(str(path)))
            .withColumn("_file_sha256", F.lit(checksum))
            .withColumn("_batch_id", F.lit(batch))
            .withColumn("_ingestion_timestamp", F.current_timestamp())
            .withColumn("_ingestion_date", F.to_date("_ingestion_timestamp")))
        definitions = ", ".join(f"`{col}` STRING" for col in cols)
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {table} ({definitions},
            _record_hash STRING, _source_system STRING, _source_file STRING,
            _file_sha256 STRING, _batch_id STRING, _ingestion_timestamp TIMESTAMP,
            _ingestion_date DATE) USING DELTA""")

        def stored_count():
            return spark.table(table).where(F.col("_batch_id") == batch).count()

        status = plan(count, stored_count())
        if status == "LOAD":
            if fingerprint(path) != checksum:
                raise ValueError("Source changed during inspection")
            (records.write.format("delta").mode("append")
             .option("txnAppId", batch).option("txnVersion", 0).saveAsTable(table))
            if stored_count() != count:
                raise ValueError("Delta row count differs from CSV. Inspect this batch before Silver.")
            status = "LOADED"
        log(status)
        print(source, status, count)
    except Exception as exc:
        log("FAILED", str(exc)[:1000])
        raise


# COMMAND ----------

selected = list(HEADERS) if SOURCES is None else SOURCES
if not selected or not set(selected).issubset(HEADERS) or len(selected) != len(set(selected)):
    raise ValueError("Choose distinct source names from HEADERS")
run_id = uuid4().hex
print("Run", run_id)
failures = []
for source in selected:
    try:
        ingest(source, run_id)
    except Exception as exc:
        failures.append(source)
        print(source, str(exc)[:500])

display(spark.table(audit).where(F.col("run_id") == run_id)
        .select("source","row_count","status","batch_id","error_message").orderBy("source"))
if failures:
    raise RuntimeError(f"Incomplete run {run_id}. Resolve errors before Silver: {failures}")
