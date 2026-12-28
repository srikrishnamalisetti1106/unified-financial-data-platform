# Databricks notebook source
# MAGIC %md
# MAGIC # Silver · Six-source financial snapshot
# MAGIC Run after a complete Bronze delivery. Set the same catalog, schema and delivery below.
# MAGIC Run one writer at a time. Each output keeps earlier snapshots. Read only a snapshot listed in silver_manifest.
# MAGIC This processes complete files, not incremental changes. It never writes to Bronze.

# COMMAND ----------

import hashlib
import re
from pyspark.sql import functions as F, Window

CATALOG = spark.sql("SELECT current_catalog()").first()[0]
BRONZE = "finance_bronze"
SILVER = "finance_silver"
DELIVERY = "baseline_001"
RULE_VERSION = "v2"  # increment when changing the quality rules
if BRONZE.lower() == SILVER.lower() or not all(
    re.fullmatch(r"[a-zA-Z0-9_-]+", x) for x in (CATALOG, BRONZE, SILVER, DELIVERY, RULE_VERSION)
):
    raise ValueError("Choose distinct schemas and simple identifiers")
src = f"`{CATALOG}`.`{BRONZE}`"
dst = f"`{CATALOG}`.`{SILVER}`"
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {dst}")

# COMMAND ----------

# Primary key and business event time. Never deduplicate by a parent key.
spec = {
    "orders": ("order_id", "ordered_at"),
    "payments": ("payment_id", "attempted_at"),
    "gateway_transactions": ("gateway_transaction_id", "processed_at"),
    "settlements": ("settlement_line_id", "settled_at"),
    "refunds_chargebacks": ("event_id", "event_at"),
    "ledger": ("ledger_entry_id", "posted_at"),
}
optional = {
    "payments": {"callback_received_at", "paid_at", "gateway_transaction_id", "status_available_at"},
    "gateway_transactions": {"payment_id", "event_id", "original_capture_id"},
}
domains = {
    "currency": ["USD"],
    "payment_status": ["pending", "captured", "declined"],
    "order_status": ["placed", "created", "paid", "pending", "cancelled"],
    "entry_type": ["capture", "settlement", "fee", "refund", "chargeback"],
    "side": ["debit", "credit"],
    "event_type": ["refund", "chargeback"],
    "transaction_type": ["charge", "refund", "chargeback"],
}


def choose_snapshot(rows):
    # Never combine sources from unrelated runs or fall back silently after a failure.
    if not rows:
        raise ValueError("No audit rows. Check CATALOG, BRONZE and DELIVERY.")
    run = rows[0].run_id
    group = [r for r in rows if r.run_id == run]
    batches = {r.source: r for r in group}
    if len(group) != len(spec) or set(batches) != set(spec) or any(
        r.status not in ("LOADED", "SKIPPED", "EMPTY") or not r.batch_id
        or r.row_count is None or r.row_count < 0 for r in group
    ):
        raise ValueError(f"Latest Bronze run {run} is incomplete. Run all six sources together.")
    for name in ("orders", "payments", "gateway_transactions"):
        if not batches[name].row_count:
            raise ValueError(f"Empty core source: {name}")
    signature = "|".join([RULE_VERSION, BRONZE, DELIVERY] + [batches[k].batch_id for k in sorted(spec)])
    return batches, hashlib.sha256(signature.encode()).hexdigest()


# COMMAND ----------

audit = spark.table(src + ".ingestion_audit").where(F.col("delivery") == DELIVERY)
latest = audit.orderBy(F.desc("logged_at"), F.desc("run_id")).first()
rows = [] if latest is None else audit.where(F.col("run_id") == latest.run_id).collect()
batches, snapshot = choose_snapshot(rows)
print("Bronze run", latest.run_id, "Silver snapshot", snapshot)
for name, batch in batches.items():
    print(name, batch.status, batch.row_count)

# COMMAND ----------

def transform(name, frame):
    key, event = spec[name]
    cols = [k for k in frame.columns if not k.startswith("_")]
    trimmed, typed, checks = {}, {}, []
    c = F.col
    for k in cols:
        v = F.trim(c(k))
        trimmed[k] = F.when(F.length(v) > 0, v)
    raw = frame.withColumn("_raw_json", F.to_json(F.struct(*cols), {"ignoreNullFields":"false"}))
    raw = raw.withColumns(trimmed)
    for k in cols:
        v = c(k)
        if k not in optional.get(name, set()):
            checks.append((v.isNull(), "missing " + k))
        if k.endswith("_cents"):
            cast = F.expr(f"try_cast(`{k}` as bigint)")
            valid = v.rlike("^-?[0-9]{1,18}$")
            typed[k] = F.when(valid, cast)
            checks.append((v.isNotNull() & (~valid | cast.isNull()), "invalid " + k))
            checks.append((valid & (cast < 0), "negative " + k))
        elif k.endswith("_at"):
            cast = F.expr(f"try_cast(`{k}` as timestamp)")
            checks.append((v.isNotNull() & (~v.rlike("(Z|[+]00:00)$") | cast.isNull()), "invalid UTC " + k))
            typed[k] = cast
        elif k == "currency":
            typed[k] = F.upper(v)
        elif k.endswith(("_status", "_type")) or k in ("status", "side"):
            typed[k] = F.lower(v)

    def reasons(rules):
        return F.concat_ws(" | ", *[F.when(test, F.lit(reason)) for test, reason in rules])

    # Assess malformed strings before converting them to nulls.
    df = raw.withColumn("_parse_errors", reasons(checks)).withColumns(typed)
    df = df.withColumn("_copies", F.count("*").over(Window.partitionBy(key)))
    rules = [(c("_copies") > 1, "duplicate " + key),
             (c("available_at") < c(event), "available before event")]
    rules += [(~c(k).isin(values), "invalid " + k) for k, values in domains.items() if k in cols]
    if name == "orders":
        df = df.withColumn("amount_due_cents", c("order_amount_cents") - c("discount_amount_cents"))
        rules.append((c("amount_due_cents") < 0, "discount exceeds order amount"))
    elif name == "payments":
        rules += [
            ((c("payment_status") != "pending") & c("status_available_at").isNull(), "missing final outcome time"),
            ((c("payment_status") == "captured") & c("paid_at").isNull(), "captured payment without paid_at"),
        ]
        for field in ("paid_at", "callback_received_at", "status_available_at"):
            rules.append((c(field) < c(event), field + " before attempt"))
    elif name == "gateway_transactions":
        allowed = F.when(
            c("transaction_type") == "charge", c("gateway_status").isin("captured", "declined", "pending")
        ).otherwise(c("gateway_status").isin("succeeded", "failed", "pending"))
        rules.append((~allowed, "invalid provider status"))
    elif name == "refunds_chargebacks":
        rules.append((~c("status").isin("completed","pending","failed"), "invalid reversal status"))
    return (df.withColumn("_errors", F.concat_ws(" | ", F.when(c("_parse_errors") != "", c("_parse_errors")),
                                                *[F.when(t, F.lit(msg)) for t,msg in rules]))
            .drop("_parse_errors","_copies").withColumn("_snapshot_id", F.lit(snapshot)))


# COMMAND ----------

def save(df, table):
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", f"_snapshot_id = '{snapshot}'").saveAsTable(dst + "." + table))


def read(table):
    return spark.table(dst + "." + table).filter(F.col("_snapshot_id") == snapshot)


# Store each source once with a quality decision. Expose accepted data through views.
counts = {}
for name, batch in batches.items():
    frame = spark.table(src + "." + name).where(F.col("_batch_id") == batch.batch_id)
    stage = "checked_" + name
    save(transform(name, frame), stage)
    checked = read(stage)
    total, rejected = checked.agg(F.count("*"), F.count(F.when(F.col("_errors") != "", 1))).first()
    if total != batch.row_count:
        raise RuntimeError(f"{name}: expected {batch.row_count}, found {total}")
    counts[name] = (total, total - rejected, rejected)
    print(name, "input, accepted, quarantined", counts[name])

# COMMAND ----------

# Warnings keep the affected row available for subsequent reconciliation.
def good(name):
    return read("checked_" + name).where(F.col("_errors") == "")


def warning_rows(name, df, field, message):
    return df.select("_snapshot_id", F.lit(name).alias("source"),
                     F.col(spec[name][0]).alias("row_id"), F.lit(field).alias("field"),
                     F.col(field).cast("string").alias("value"), F.lit(message).alias("reason"))


warnings = warning_rows("payments", good("payments").where("callback_received_at IS NULL"),
                        "callback_received_at", "callback absent in snapshot")

# Net is the observed payout. Keep differences available for reconciliation.
difference = F.col("gross_cents") - F.col("fee_cents") - F.col("net_amount_cents")
direction = F.when(difference > 0, "shortfall").otherwise("overpayment")
warnings = warnings.unionByName(warning_rows(
    "settlements", good("settlements").where(difference != 0), "net_amount_cents",
    F.format_string("settlement %s of %d cents", direction, F.abs(difference)),
))

# Each source reference is checked only against its applicable parent table.
links = [
    ("payments", "order_id", "orders", None),
    ("payments", "gateway_transaction_id", "gateway_transactions",
     "gateway_transaction_id IS NOT NULL OR payment_status <> 'pending'"),
    ("gateway_transactions", "order_id", "orders", None),
    ("gateway_transactions", "payment_id", "payments", None),
    ("gateway_transactions", "event_id", "refunds_chargebacks", "transaction_type <> 'charge'"),
    ("gateway_transactions", "original_capture_id", "gateway_transactions", "transaction_type <> 'charge'"),
    ("settlements", "payment_id", "payments", None),
    ("settlements", "gateway_transaction_id", "gateway_transactions", None),
    ("refunds_chargebacks", "payment_id", "payments", None),
    ("refunds_chargebacks", "gateway_transaction_id", "gateway_transactions", None),
    ("refunds_chargebacks", "original_capture_id", "gateway_transactions", None),
    ("ledger", "payment_id", "payments", None),
    ("ledger", "source_reference", "gateway_transactions", "entry_type = 'capture'"),
    ("ledger", "source_reference", "settlements", "entry_type IN ('settlement', 'fee')"),
    ("ledger", "source_reference", "refunds_chargebacks", "entry_type IN ('refund', 'chargeback')"),
]
for name, field, target, condition in links:
    child = good(name)
    if condition:
        child = child.where(condition)
    parent = good(target).select(F.col(spec[target][0]).alias("_lookup_key"))
    missing = child.join(parent, child[field] == parent["_lookup_key"], "left_anti")
    warnings = warnings.unionByName(warning_rows(name, missing, field, "reference unavailable in " + target))
save(warnings, "quality_warnings")

# COMMAND ----------

# Publish six views gated by the manifest. Each contains all published snapshots.
summary = spark.createDataFrame(
    [(snapshot, DELIVERY, RULE_VERSION, latest.run_id, n, batches[n].batch_id, *counts[n]) for n in spec],
    "_snapshot_id string, delivery string, rule_version string, bronze_run_id string, source string, batch_id string, input_rows long, accepted_rows long, quarantined_rows long")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {dst}.silver_manifest (
    _snapshot_id STRING, delivery STRING, rule_version STRING, bronze_run_id STRING,
    source STRING, batch_id STRING, input_rows BIGINT, accepted_rows BIGINT, quarantined_rows BIGINT
) USING DELTA""")
quarantine = []
for name in spec:
    published = f"""FROM {dst}.checked_{name} AS t
        LEFT SEMI JOIN {dst}.silver_manifest AS m
        ON t._snapshot_id = m._snapshot_id AND m.source = '{name}'"""
    fields = ", ".join(f"t.`{k}`" for k in good(name).columns if k not in ("_raw_json","_errors"))
    spark.sql(f"CREATE OR REPLACE VIEW {dst}.{name} AS SELECT {fields} {published} WHERE t._errors = ''")
    quarantine.append(f"""SELECT t._snapshot_id, '{name}' AS source, t._batch_id, t._source_file,
        t._record_hash, t._raw_json, t._errors {published} WHERE t._errors <> ''""")
spark.sql(f"CREATE OR REPLACE VIEW {dst}.quarantine AS " + " UNION ALL ".join(quarantine))
save(summary, "silver_manifest")
display(read("silver_manifest").orderBy("source"))
display(read("quality_warnings").groupBy("source","reason").count())
display(read("quarantine").groupBy("source","_errors").count())
display(read("payments").limit(5))
