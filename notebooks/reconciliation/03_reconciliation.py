# Databricks notebook source
# MAGIC %md
# MAGIC # Financial reconciliation · six-source Silver snapshot
# MAGIC Run after Silver. Each run compares one complete USD snapshot. Leave SNAPSHOT blank if the delivery has only one.
# MAGIC The default cutoff is the last observed availability time. Set a fixed UTC cutoff for earlier replays.
# MAGIC Callback, settlement, and posting grace periods are example policies. Change them to match your business rules.
# MAGIC Differences are actual minus expected in cents. A null amount means the amount is unknown or not applicable.
# MAGIC Ledger checks count each journal once. Fee references use a fee: prefix to distinguish them from payouts on the same line.
# MAGIC Never add exposures across checks. A single payment can be involved in several exceptions.

# COMMAND ----------

from datetime import datetime, timezone
import hashlib
import re
from pyspark.sql import functions as F

CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SILVER = "finance_silver"
OUTPUT = "finance_reconciliation"
DELIVERY = "baseline_001"
SNAPSHOT = ""
CUTOFF = ""  # e.g. 2026-01-05T00:00:00Z
CALLBACK_SECONDS = 300
SETTLEMENT_SECONDS = 3 * 86400
POSTING_SECONDS = 86400
VERSION = "journal_v2"
spark.conf.set("spark.sql.session.timeZone", "UTC")
if not all(re.fullmatch("[A-Za-z0-9_-]+", v) for v in (CATALOG,SILVER,OUTPUT)) or OUTPUT.lower()==SILVER.lower():
    raise ValueError("Check catalog and schema names")
src = f"`{CATALOG}`.`{SILVER}`"
dst = f"`{CATALOG}`.`{OUTPUT}`"
names = ["orders","payments","gateway_transactions","settlements","refunds_chargebacks","ledger"]
manifest = spark.table(src+".silver_manifest").where(F.col("delivery")==DELIVERY)
if SNAPSHOT:
    manifest = manifest.where(F.col("_snapshot_id")==SNAPSHOT)
display(manifest.orderBy("_snapshot_id","source"))
rows = manifest.collect()
if len(rows)!=6 or {r.source for r in rows}!=set(names) or len({r._snapshot_id for r in rows})!=1:
    raise ValueError("Select one complete snapshot. Check DELIVERY and set SNAPSHOT from the manifest above.")
sid = rows[0]._snapshot_id
frames = {}
last = []
for r in rows:
    df = spark.table(src+"."+r.source).where(F.col("_snapshot_id")==sid)
    visible_at = F.col("available_at")
    if r.source == "payments":
        visible_at = F.greatest(visible_at, F.col("status_available_at"))
    n, ts, invalid = df.agg(F.count("*"), F.max(visible_at).cast("long"),
        F.count(F.when((F.col("currency")!="USD") | F.col("currency").isNull() | F.col("available_at").isNull(),1))).first()
    if invalid or n!=r.accepted_rows or n+r.quarantined_rows!=r.input_rows:
        raise ValueError("Silver counts, currency or availability invalid for "+r.source)
    if ts is not None:
        last.append(ts)
    frames[r.source]=df
    print(r.source, n, "accepted,", r.quarantined_rows, "excluded by Silver")
if CUTOFF:
    t = datetime.fromisoformat(CUTOFF.replace("Z","+00:00"))
    if t.tzinfo is None:
        raise ValueError("Include a UTC offset")
    cutoff = int(t.timestamp())
else:
    cutoff = max(last)
at = datetime.fromtimestamp(cutoff, timezone.utc)
signature = (sid, VERSION, cutoff, CALLBACK_SECONDS, SETTLEMENT_SECONDS, POSTING_SECONDS)
run = hashlib.sha256(repr(signature).encode()).hexdigest()
print("Snapshot",sid,"UTC cutoff",at,"run",run)

# COMMAND ----------

# Keep only evidence visible by the cutoff. A later callback must not leak into an earlier replay.
for name, df in frames.items():
    v = df.filter(F.col("available_at") <= F.lit(at))
    if name == "payments":
        known = F.col("status_available_at") <= F.lit(at)
        v = v.withColumns({
            "observed": F.when(known, F.col("payment_status")).otherwise("pending"),
            "gateway_transaction_id": F.when(known, F.col("gateway_transaction_id")),
        })
    v.withColumn("seen_s", F.col("available_at").cast("long")).createOrReplaceTempView("fin_"+name)

# COMMAND ----------

def comparisons(cutoff, callback, settlement, posting):
    # Each query returns reference, expected, actual and reason. Stable IDs only.
    return {
    "order_payment": """
    WITH a AS (
      SELECT order_id, COUNT(*) attempts,
        SUM(CASE WHEN observed='captured' THEN 1 ELSE 0 END) captures,
        SUM(CASE WHEN observed='pending' THEN 1 ELSE 0 END) waiting,
        SUM(CASE WHEN observed='captured' THEN amount_cents ELSE 0 END) paid
      FROM fin_payments GROUP BY order_id)
    SELECT COALESCE(o.order_id,a.order_id) AS ref_id, o.amount_due_cents AS expected,
      a.paid AS actual,
      CASE WHEN o.order_id IS NULL THEN 'MISSING_ORDER'
           WHEN a.attempts IS NULL THEN 'NO_ATTEMPT'
           WHEN a.captures>1 THEN 'MULTIPLE_CAPTURES'
           WHEN a.waiting>0 THEN 'PENDING_ATTEMPT'
           WHEN a.captures=0 THEN 'DECLINED_ONLY'
           WHEN o.amount_due_cents<>a.paid THEN 'ORDER_AMOUNT_MISMATCH'
           ELSE 'MATCHED' END AS reason
    FROM fin_orders o FULL OUTER JOIN a ON o.order_id=a.order_id""",

    "gateway_payment": f"""
    WITH g AS (
      SELECT *, COUNT(*) OVER (PARTITION BY payment_id) candidates
      FROM fin_gateway_transactions WHERE transaction_type='charge')
    SELECT COALESCE(g.gateway_transaction_id,p.payment_id) AS ref_id,
      g.amount_cents AS expected,p.amount_cents AS actual,
      CASE WHEN g.gateway_transaction_id IS NULL THEN
             CASE WHEN p.seen_s+{callback}>{cutoff} THEN 'DEFERRED' ELSE 'MISSING_GATEWAY' END
           WHEN g.payment_id IS NOT NULL AND g.candidates>1 THEN 'AMBIGUOUS'
           WHEN p.payment_id IS NULL THEN
             CASE WHEN g.seen_s+{callback}>{cutoff} THEN 'DEFERRED' ELSE 'MISSING_INTERNAL_PAYMENT' END
           WHEN g.provider<>p.provider THEN 'PROVIDER_MISMATCH'
           WHEN g.order_id<>p.order_id OR g.gateway_transaction_id<>p.gateway_transaction_id
             THEN 'PAYMENT_LINK_MISMATCH'
           WHEN p.observed='pending' OR g.gateway_status='pending' THEN
             CASE WHEN g.seen_s+{callback}>{cutoff} THEN 'DEFERRED' ELSE 'PENDING_AFTER_DEADLINE' END
           WHEN g.gateway_status<>p.observed THEN 'PAYMENT_STATUS_MISMATCH'
           WHEN g.amount_cents<>p.amount_cents THEN 'PAYMENT_AMOUNT_MISMATCH'
           ELSE 'MATCHED' END AS reason
    FROM g FULL OUTER JOIN fin_payments p ON g.payment_id=p.payment_id""",

    "capture_settlement": f"""
    WITH g AS (SELECT * FROM fin_gateway_transactions
               WHERE transaction_type='charge' AND gateway_status='captured'),
    s AS (SELECT gateway_transaction_id, SUM(fee_cents) fees, SUM(net_amount_cents) paid,
                 MIN(payment_id) first_pid, MAX(payment_id) last_pid,
                 MIN(provider) first_provider, MAX(provider) last_provider
          FROM fin_settlements GROUP BY gateway_transaction_id)
    SELECT COALESCE(g.gateway_transaction_id,s.gateway_transaction_id) AS ref_id,
      g.amount_cents-s.fees AS expected, s.paid AS actual,
      CASE WHEN g.gateway_transaction_id IS NULL THEN 'MISSING_CAPTURE'
           WHEN s.gateway_transaction_id IS NULL THEN
             CASE WHEN g.seen_s+{settlement}>{cutoff} THEN 'DEFERRED' ELSE 'MISSING_SETTLEMENT' END
           WHEN g.provider<>s.first_provider OR s.first_provider<>s.last_provider THEN 'PROVIDER_MISMATCH'
           WHEN g.payment_id IS NULL OR g.payment_id<>s.first_pid OR s.first_pid<>s.last_pid THEN 'SETTLEMENT_LINK_MISMATCH'
           WHEN g.amount_cents-s.fees=s.paid THEN 'MATCHED'
           WHEN g.seen_s+{settlement}>{cutoff} THEN 'DEFERRED'
           WHEN g.amount_cents-s.fees>s.paid THEN 'SETTLEMENT_SHORTFALL'
           ELSE 'SETTLEMENT_EXCESS' END AS reason
    FROM g FULL OUTER JOIN s ON g.gateway_transaction_id=s.gateway_transaction_id""",

    "reversal_gateway": f"""
    WITH g AS (
      SELECT *, CASE WHEN gateway_status='succeeded' THEN 'completed' ELSE gateway_status END AS normalized_status
      FROM fin_gateway_transactions WHERE transaction_type IN ('refund','chargeback'))
    SELECT COALESCE(r.event_id,g.gateway_transaction_id) AS ref_id,
      r.amount_cents AS expected, g.amount_cents AS actual,
      CASE WHEN r.event_id IS NULL OR g.gateway_transaction_id IS NULL THEN
             CASE WHEN COALESCE(r.seen_s,g.seen_s)+{callback}>{cutoff} THEN 'DEFERRED'
                  WHEN r.event_id IS NULL THEN 'MISSING_INTERNAL_REVERSAL' ELSE 'MISSING_PROVIDER_REVERSAL' END
           WHEN r.provider<>g.provider THEN 'PROVIDER_MISMATCH'
           WHEN r.payment_id<>g.payment_id OR g.payment_id IS NULL OR r.event_type<>g.transaction_type
             OR g.original_capture_id IS NULL OR r.original_capture_id<>g.original_capture_id
             OR (g.event_id IS NOT NULL AND r.event_id<>g.event_id) THEN 'REVERSAL_LINK_MISMATCH'
           WHEN r.status<>g.normalized_status THEN
             CASE WHEN r.event_type='refund' THEN 'REFUND_STATUS_MISMATCH' ELSE 'CHARGEBACK_STATUS_MISMATCH' END
           WHEN r.amount_cents<>g.amount_cents THEN 'REVERSAL_AMOUNT_MISMATCH'
           ELSE 'MATCHED' END AS reason
    FROM fin_refunds_chargebacks r FULL OUTER JOIN g ON r.gateway_transaction_id=g.gateway_transaction_id""",

    "source_ledger": f"""
    WITH events AS (
      -- The application books a capture only when it knows the outcome.
      SELECT COALESCE(gateway_transaction_id, CONCAT('payment:', payment_id)) AS source_ref,
             'capture' AS kind, payment_id, amount_cents AS amount,
             GREATEST(seen_s, CAST(status_available_at AS BIGINT)) AS seen_s
      FROM fin_payments WHERE observed='captured'
      UNION ALL
      SELECT settlement_line_id, 'settlement', payment_id, net_amount_cents, seen_s
      FROM fin_settlements
      UNION ALL
      SELECT settlement_line_id, 'fee', payment_id, fee_cents, seen_s
      FROM fin_settlements WHERE fee_cents > 0
      UNION ALL
      SELECT event_id, event_type, payment_id, -amount_cents, seen_s
      FROM fin_refunds_chargebacks WHERE status='completed'
    ),
    e AS (
      SELECT source_ref, kind, COUNT(*) candidates, MIN(payment_id) payment_id,
             MIN(amount) amount, MAX(seen_s) seen_s
      FROM events GROUP BY source_ref, kind
    ),
    accounts AS (
      SELECT * FROM VALUES
        ('capture',    'processor_clearing', 'customer_receivables'),
        ('settlement', 'cash',               'processor_clearing'),
        ('fee',        'processing_fees',    'processor_clearing'),
        ('refund',     'sales_reversals',    'processor_clearing'),
        ('chargeback', 'sales_reversals',    'processor_clearing')
      AS mapping(kind, debit_account, credit_account)
    ),
    journals AS (
      SELECT source_reference, entry_type, journal_id,
             MIN(payment_id) first_pid, MAX(payment_id) last_pid, MAX(seen_s) seen_s,
             SUM(CASE WHEN side='debit' THEN amount_cents END) debits,
             SUM(CASE WHEN side='credit' THEN amount_cents END) credits,
             MAX(CASE WHEN side='debit' AND account_code=debit_account THEN 0
                      WHEN side='credit' AND account_code=credit_account THEN 0
                      ELSE 1 END) wrong_account
      FROM fin_ledger LEFT JOIN accounts ON entry_type=kind
      GROUP BY source_reference, entry_type, journal_id
    ),
    l AS (
      -- Count journals, then take one side of each balanced posting.
      SELECT source_reference, entry_type, COUNT(*) copies,
             MIN(first_pid) first_pid, MAX(last_pid) last_pid, MAX(seen_s) seen_s,
             MAX(wrong_account) wrong_account,
             MAX(CASE WHEN debits=credits THEN 0 ELSE 1 END) unbalanced,
             SUM(CASE WHEN entry_type IN ('refund','chargeback') THEN -debits ELSE debits END) booked
      FROM journals GROUP BY source_reference, entry_type
    )
    SELECT CONCAT(CASE WHEN COALESCE(e.kind,l.entry_type)='fee' THEN 'fee:' ELSE '' END,
                  COALESCE(e.source_ref,l.source_reference)) AS ref_id,
      CASE WHEN e.candidates=1 THEN e.amount END AS expected, l.booked AS actual,
      CASE WHEN e.source_ref IS NULL THEN
             CASE WHEN l.seen_s+{posting}>{cutoff} THEN 'DEFERRED' ELSE 'ORPHAN_POSTING' END
           WHEN e.candidates>1 THEN 'AMBIGUOUS'
           WHEN l.copies IS NULL THEN
             CASE WHEN e.seen_s+{posting}>{cutoff} THEN 'DEFERRED' ELSE 'MISSING_POSTING' END
           WHEN l.copies>1 THEN 'DUPLICATE_POSTING'
           WHEN e.payment_id<>l.first_pid OR l.first_pid<>l.last_pid THEN 'POSTING_LINK_MISMATCH'
           WHEN l.unbalanced=1 THEN 'UNBALANCED_JOURNAL'
           WHEN l.wrong_account=1 THEN 'POSTING_ACCOUNT_MISMATCH'
           WHEN e.amount<>l.booked THEN 'LEDGER_AMOUNT_MISMATCH'
           ELSE 'MATCHED' END AS reason
    FROM e FULL OUTER JOIN l ON e.source_ref=l.source_reference AND e.kind=l.entry_type"""
    }

# COMMAND ----------

queries = comparisons(cutoff,CALLBACK_SECONDS,SETTLEMENT_SECONDS,POSTING_SECONDS)
result = None
for check, sql in queries.items():
    part = spark.sql(sql).withColumn("check_name", F.lit(check))
    result = part if result is None else result.unionByName(part)
result = (result.withColumnRenamed("expected","expected_cents").withColumnRenamed("actual","actual_cents")
    .withColumn("status", F.when(F.col("reason")=="MATCHED","MATCHED")
        .when(F.col("reason").isin("DECLINED_ONLY","NO_ATTEMPT"),"NOT_APPLICABLE")
        .when(F.col("reason").isin("DEFERRED","PENDING_ATTEMPT"),"DEFERRED").otherwise("REVIEW"))
    .withColumn("difference_cents",F.when(~F.col("status").isin("NOT_APPLICABLE","DEFERRED"),
        F.col("actual_cents")-F.col("expected_cents")))
    .withColumn("currency",F.lit("USD")).withColumn("run_id",F.lit(run))
    .withColumn("_snapshot_id",F.lit(sid)).withColumn("cutoff_utc",F.lit(at))
    .withColumn("rule_version",F.lit(VERSION)).withColumn("delivery",F.lit(DELIVERY))
    .withColumn("callback_seconds",F.lit(CALLBACK_SECONDS))
    .withColumn("settlement_seconds",F.lit(SETTLEMENT_SECONDS))
    .withColumn("posting_seconds",F.lit(POSTING_SECONDS)))
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {dst}")
table = dst + ".check_results"
(result.write.format("delta").mode("overwrite")
 .option("replaceWhere",f"run_id = '{run}'").saveAsTable(table))

# COMMAND ----------

# Select one run only. Counts are checks, not unique payments.
current = spark.table(table).filter(F.col("run_id")==run)
display(current.groupBy("check_name","status","reason").count().orderBy("check_name","status","reason"))
review = current.filter("status = 'REVIEW'")
display(review.orderBy("check_name","ref_id").limit(100))
print("Checks requiring review:",review.count())
