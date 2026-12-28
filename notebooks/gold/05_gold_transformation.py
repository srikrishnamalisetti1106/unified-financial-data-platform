# Databricks notebook source
# MAGIC %md
# MAGIC # Gold · Unified financial warehouse
# MAGIC Run after Silver. No reconciliation run is required. Use a dedicated Gold schema and a single writer.
# MAGIC The six facts and five dimensions expose ONE selected snapshot. The underlying store_* Delta tables
# MAGIC retain versions. Never sum across snapshots. Use a separate GOLD schema for scenario experiments.
# MAGIC Set PUBLISH=True only when this delivery should become the reporting snapshot.
# MAGIC All money stays in integer cents. Business dates use the configured timezone. Source timestamps stay UTC.

# COMMAND ----------

import re
from pyspark.sql import functions as F

CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SILVER = "finance_silver"
GOLD = "finance_gold"
DELIVERY = "baseline_001"
SNAPSHOT = ""  # required only if more than one snapshot exists for this delivery
BUSINESS_TZ = "UTC"  # choose a reporting policy before first publication
PUBLISH = True
if not all(re.fullmatch(r"[a-zA-Z0-9_-]+", x) for x in (CATALOG,SILVER,GOLD)):
    raise ValueError("Use simple catalog and schema names")
if GOLD.lower() in (SILVER.lower(),"finance_bronze","finance_reconciliation"):
    raise ValueError("Use a dedicated Gold schema")
if not re.fullmatch(r"[A-Za-z0-9_+/-]+", BUSINESS_TZ):
    raise ValueError("Use a valid timezone name")
spark.conf.set("spark.sql.session.timeZone", "UTC")
src = f"`{CATALOG}`.`{SILVER}`"
dst = f"`{CATALOG}`.`{GOLD}`"
spark.sql(f"SELECT from_utc_timestamp(current_timestamp(), '{BUSINESS_TZ}')").collect()

# COMMAND ----------

# Grain, event timestamp and additive control amounts for every source.
SPEC = {
 "orders": ("fact_orders","order_id","ordered_at",["order_amount_cents","discount_amount_cents","amount_due_cents"]),
 "payments": ("fact_payment_attempts","payment_id","attempted_at",["amount_cents"]),
 "gateway_transactions": ("fact_gateway_transactions","gateway_transaction_id","processed_at",["amount_cents"]),
 "settlements": ("fact_settlement_lines","settlement_line_id","settled_at",["gross_cents","fee_cents","net_amount_cents"]),
 "refunds_chargebacks": ("fact_reversals","event_id","event_at",["amount_cents"]),
 "ledger": ("fact_ledger_entries","ledger_entry_id","posted_at",["amount_cents"]),
}

def queries():
    # Follow unique source IDs so retries and split payouts cannot multiply rows.
    # The capture's order can supply the customer even if the payment is absent.
    attrs = """COALESCE(p.order_id, g.order_id) AS order_id,
               COALESCE(p.merchant_id, o.merchant_id) AS merchant_id,
               COALESCE(p.customer_id, o.customer_id) AS customer_id"""

    def capture_links(capture_id):
        return f"""
          LEFT JOIN g05_payments p ON x.payment_id = p.payment_id
          LEFT JOIN g05_gateway_transactions g
            ON g.gateway_transaction_id = {capture_id} AND g.transaction_type = 'charge'
          LEFT JOIN g05_orders o ON g.order_id = o.order_id"""

    ledger_capture = """CASE WHEN x.entry_type = 'capture' THEN x.source_reference
                             WHEN x.entry_type IN ('settlement', 'fee') THEN s.gateway_transaction_id
                             ELSE r.original_capture_id END"""
    return {
      "orders": "SELECT x.* FROM g05_orders x",
      "payments": """SELECT x.*,
          CASE WHEN x.payment_status='captured' THEN 1 ELSE 0 END AS successful_attempt,
          CASE WHEN x.payment_status='captured' THEN x.amount_cents ELSE 0 END AS internal_captured_cents
          FROM g05_payments x""",
      "gateway_transactions": """SELECT x.*,
          COALESCE(o.merchant_id, p.merchant_id) AS merchant_id,
          COALESCE(o.customer_id, p.customer_id) AS customer_id,
          CASE WHEN p.payment_id IS NULL THEN 1 ELSE 0 END AS unlinked_payment,
          CASE WHEN x.transaction_type='charge' AND x.gateway_status='captured'
               THEN x.amount_cents ELSE 0 END AS provider_captured_cents
          FROM g05_gateway_transactions x
          LEFT JOIN g05_payments p ON x.payment_id = p.payment_id
          LEFT JOIN g05_orders o ON x.order_id = o.order_id""",
      "settlements": f"""SELECT x.*, {attrs}
          FROM g05_settlements x""" + capture_links("x.gateway_transaction_id"),
      "refunds_chargebacks": f"""SELECT x.*, {attrs},
          CASE WHEN x.event_type='refund' AND x.status='completed' THEN x.amount_cents ELSE 0 END AS completed_refund_cents,
          CASE WHEN x.event_type='chargeback' AND x.status='completed' THEN x.amount_cents ELSE 0 END AS completed_chargeback_cents
          FROM g05_refunds_chargebacks x""" + capture_links("x.original_capture_id"),
      "ledger": f"""SELECT x.*, {attrs},
          COALESCE(p.provider, s.provider, r.provider, g.provider) AS provider,
          CASE WHEN x.side='debit' THEN x.amount_cents ELSE 0 END AS debit_cents,
          CASE WHEN x.side='credit' THEN x.amount_cents ELSE 0 END AS credit_cents
          FROM g05_ledger x
          LEFT JOIN g05_settlements s
            ON x.entry_type IN ('settlement', 'fee') AND x.source_reference = s.settlement_line_id
          LEFT JOIN g05_refunds_chargebacks r
            ON x.entry_type = r.event_type AND x.source_reference = r.event_id""" + capture_links(ledger_capture)
    }

# COMMAND ----------

manifest = spark.table(src+".silver_manifest").filter(F.col("delivery")==DELIVERY)
if SNAPSHOT:
    manifest = manifest.filter(F.col("_snapshot_id")==SNAPSHOT)
display(manifest.orderBy("_snapshot_id","source"))
rows = manifest.collect()
if len(rows)!=len(SPEC) or {r.source for r in rows}!=set(SPEC) or len({r._snapshot_id for r in rows})!=1:
    raise ValueError("Choose exactly one complete six-source snapshot using DELIVERY and SNAPSHOT")
sid = rows[0]._snapshot_id
if not re.fullmatch("[a-f0-9]{64}",sid):
    raise ValueError("Expected the SHA-256 snapshot ID from notebook 02")
where = f"_snapshot_id = '{sid}'"
print("Selected", DELIVERY, sid, BUSINESS_TZ)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {dst}")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {dst}.published_snapshot
    (_snapshot_id STRING, delivery STRING, business_timezone STRING) USING DELTA""")
pointer = spark.table(dst+".published_snapshot").collect()
if len(pointer)>1:
    raise ValueError("Gold must have at most one published snapshot")
if pointer and pointer[0].business_timezone!=BUSINESS_TZ:
    raise ValueError("Use a separate Gold schema for a different business timezone")

# Compare each Gold measure to the corresponding Silver rows by currency.
MEASURE_FILTERS = {
    "payments": {"internal_captured_cents": "payment_status = 'captured'"},
    "gateway_transactions": {
        "provider_captured_cents": "transaction_type = 'charge' AND gateway_status = 'captured'",
    },
    "refunds_chargebacks": {
        "completed_refund_cents": "status = 'completed' AND event_type = 'refund'",
        "completed_chargeback_cents": "status = 'completed' AND event_type = 'chargeback'",
    },
    "ledger": {"debit_cents": "side = 'debit'", "credit_cents": "side = 'credit'"},
}

def controls(df, source, *, gold=False):
    _, key, _, amounts = SPEC[source]
    n, unique = df.agg(F.count("*"), F.countDistinct(key)).first()
    if n!=unique:
        raise ValueError(f"Null or duplicate {key} in selected snapshot")
    measures = {k: F.col(k) for k in amounts}
    for measure, condition in MEASURE_FILTERS.get(source, {}).items():
        if gold:
            measures[measure] = F.col(measure)
        else:
            measures[measure] = F.when(F.expr(condition), F.col("amount_cents")).otherwise(0)
    totals = df.groupBy("currency").agg(*[
        F.sum(value.cast("decimal(38,0)")).alias(k) for k, value in measures.items()
    ]).collect()
    return n, {r.currency:tuple(r[1:]) for r in totals}

expected = {}
for r in rows:
    df = spark.table(src+"."+r.source).filter(where)
    event = SPEC[r.source][2]
    expected[r.source] = controls(df, r.source)
    if expected[r.source][0]!=r.accepted_rows or r.accepted_rows+r.quarantined_rows!=r.input_rows:
        raise ValueError("Silver counts disagree for "+r.source)
    if df.where(F.col(event).isNull() | F.col("currency").isNull()).take(1):
        raise ValueError("Missing date or currency in "+r.source)
    df.createOrReplaceTempView("g05_"+r.source)

# COMMAND ----------

def store(name, df):
    table = dst+".store_"+name
    # A published snapshot is immutable. A replay verifies it rather than rewriting it.
    if not pointer or pointer[0]._snapshot_id!=sid:
        (df.write.format("delta").mode("overwrite")
         .option("replaceWhere",where).saveAsTable(table))
    actual = spark.table(table).where(where)
    if df.columns != actual.columns or df.exceptAll(actual).take(1) or actual.exceptAll(df).take(1):
        raise ValueError("Stored data differs for "+name+". Check for source or model changes.")
    return actual

facts = {}
for source, query in queries().items():
    name, _, event, _ = SPEC[source]
    out = (spark.sql(query)
           .withColumn("business_date",F.to_date(F.from_utc_timestamp(F.col(event),BUSINESS_TZ)))
           .withColumn("delivery",F.lit(DELIVERY)))
    if source=="payments":
        out = out.withColumn("callback_delay_seconds",
             F.col("callback_received_at").cast("long")-F.col("attempted_at").cast("long"))
    if controls(out, source, gold=True) != expected[source]:
        raise ValueError("Row count or currency totals changed for "+source)
    facts[name] = store(name,out)
    print(name,expected[source][0],"rows verified",expected[source][1])

# COMMAND ----------

# Snapshot-scoped natural keys. No merchant or customer attributes are invented.
def distinct_keys(field):
    parts = [df.select(field) for df in facts.values() if field in df.columns]
    keys = parts[0]
    for part in parts[1:]:
        keys = keys.unionByName(part)
    return keys.where(F.col(field).isNotNull()).distinct()

dates = distinct_keys("business_date")
calendar = (dates.agg(F.min("business_date").alias("lo"),F.max("business_date").alias("hi"))
    .selectExpr("explode(sequence(lo, hi, interval 1 day)) AS business_date")
    .withColumn("calendar_year",F.year("business_date"))
    .withColumn("calendar_quarter",F.quarter("business_date"))
    .withColumn("calendar_month",F.month("business_date"))
    .withColumn("month_start",F.trunc("business_date","month")))
dims = {"dim_date":calendar, "dim_merchant":distinct_keys("merchant_id"),
        "dim_customer":distinct_keys("customer_id"), "dim_gateway":distinct_keys("provider"),
        "dim_currency":distinct_keys("currency")}
for name, dim in dims.items():
    stored = store(name,dim.withColumn("_snapshot_id",F.lit(sid)))
    print(name,stored.count(),"rows verified")

# COMMAND ----------

# Views read a shared pointer, so consumers never combine versions of a full snapshot.
# Use new schema names for model changes. Run a single publishing job at a time.
if PUBLISH:
    for name in [*facts, *dims]:
        spark.sql(f"""CREATE OR REPLACE VIEW {dst}.{name} AS
        SELECT f.* FROM {dst}.store_{name} f
        LEFT SEMI JOIN {dst}.published_snapshot p ON f._snapshot_id=p._snapshot_id""")
    if not pointer or pointer[0]._snapshot_id!=sid:
        (spark.createDataFrame([(sid,DELIVERY,BUSINESS_TZ)],
             "_snapshot_id string, delivery string, business_timezone string")
         .write.format("delta").mode("overwrite").saveAsTable(dst+".published_snapshot"))
    for source, (name, _, _, _) in SPEC.items():
        if controls(spark.table(dst+"."+name), source, gold=True) != expected[source]:
            raise RuntimeError("Published view verification failed for "+name)
    print("Published and verified",dst,DELIVERY,sid)
else:
    print("Validated storage only. No reporting snapshot was published.")

# COMMAND ----------

# Compare separate aggregates, never join settlement and ledger details directly.
display(facts["fact_payment_attempts"].groupBy("currency").agg(
    F.count("*").alias("attempts"),F.countDistinct("order_id").alias("orders_with_attempts"),
    F.sum("successful_attempt").alias("successful_attempts")))
display(facts["fact_gateway_transactions"].groupBy("currency").agg(
    F.sum("provider_captured_cents").alias("provider_captured_cents"),
    F.sum("unlinked_payment").alias("unlinked_gateway_rows")))
display(facts["fact_settlement_lines"].groupBy("currency").agg(
    F.sum("gross_cents").alias("gross_cents"),F.sum("fee_cents").alias("fee_cents"),
    F.sum("net_amount_cents").alias("net_cents")))
