# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Unified financial warehouse
# MAGIC Run after 03, 04 and 05. This notebook replaces the separate business marts notebook.
# MAGIC Creates five live views in one schema. No input tables are modified.
# MAGIC Gold facts follow published_snapshot. The two control views use the latest cutoff for that delivery
# MAGIC only if it belongs to the published snapshot. Run this notebook again to verify a new publication.
# MAGIC Money is integer cents. Rates are percentages. Recompute ratios from totals when aggregating.
# MAGIC Do not sum overlapping exceptions across checks or count checks as unique transactions.

# COMMAND ----------

import re
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
GOLD = "finance_gold"
RECON = "finance_reconciliation"
WAREHOUSE = "finance_warehouse"
CALLBACK_SECONDS = 300
SETTLEMENT_SECONDS = 259200
if not all(re.fullmatch("[A-Za-z0-9_-]+", v) for v in (CATALOG,GOLD,RECON,WAREHOUSE)):
    raise ValueError("Check catalog and schema identifiers")
if len({v.lower() for v in (GOLD,RECON,WAREHOUSE)}) != 3:
    raise ValueError("Use distinct input and reporting schemas")
if any(type(x)!=int or x<=0 for x in (CALLBACK_SECONDS,SETTLEMENT_SECONDS)):
    raise ValueError("Deadlines must be positive integer seconds")
spark.conf.set("spark.sql.session.timeZone","UTC")
gold, recon, dst = [f"`{CATALOG}`.`{schema}`" for schema in (GOLD,RECON,WAREHOUSE)]

# COMMAND ----------

def latest_sql(gold, recon):
    return f"""
      WITH runs AS (
        SELECT DISTINCT delivery, _snapshot_id, run_id, cutoff_utc, rule_version,
                        callback_seconds, settlement_seconds
        FROM {recon}.check_results
      ), ranked AS (
        SELECT r.*, MAX(cutoff_utc) OVER (PARTITION BY delivery) AS newest,
          COUNT(*) OVER (PARTITION BY delivery,cutoff_utc) AS versions
        FROM runs r
      )
      SELECT r.* FROM ranked r JOIN {gold}.published_snapshot p
        ON r.delivery=p.delivery AND r._snapshot_id=p._snapshot_id
      WHERE r.cutoff_utc=r.newest AND r.versions=1"""

def warehouse_sql(gold,recon,callback,settlement):
    latest = latest_sql(gold,recon)
    sources = ["orders","payment_attempts","gateway_transactions","settlement_lines","reversals","ledger_entries"]
    clock = " UNION ALL ".join(
        f"SELECT _snapshot_id, MAX(available_at) AS seen FROM {gold}.fact_{s} GROUP BY _snapshot_id"
        for s in sources)
    horizon = f"SELECT _snapshot_id, MAX(seen) AS observed_through FROM ({clock}) arrivals GROUP BY _snapshot_id"
    keys = "_snapshot_id, delivery, business_date, merchant_id, provider, currency"
    return {

    # Daily cash flows use each event's date. Only capture-cohort measures compare expected and paid.
    "vw_financial_summary": f"""
      WITH horizon AS ({horizon}), payouts AS (
        SELECT _snapshot_id, currency, gateway_transaction_id,
               SUM(fee_cents) AS fees, SUM(net_amount_cents) AS paid
        FROM {gold}.fact_settlement_lines GROUP BY _snapshot_id,currency,gateway_transaction_id
      ), flows AS (
        SELECT g._snapshot_id,g.delivery,g.business_date,g.merchant_id,g.provider,g.currency,
          1 AS captures, g.amount_cents AS captured, 0 AS line_count, 0 AS gross, 0 AS fee,
          0 AS net, 0 AS refunds, 0 AS chargebacks,
          g.amount_cents-p.fees AS expected, p.paid AS linked_paid,
          CASE WHEN p.fees IS NULL THEN 1 ELSE 0 END AS unknown_net,
          CASE WHEN unix_timestamp(h.observed_through)-unix_timestamp(g.available_at)>={settlement}
               AND p.paid IS NULL THEN 1 ELSE 0 END AS missing_due,
          CASE WHEN unix_timestamp(h.observed_through)-unix_timestamp(g.available_at)>={settlement}
               AND g.amount_cents-p.fees>p.paid THEN g.amount_cents-p.fees-p.paid ELSE 0 END AS shortfall
        FROM {gold}.fact_gateway_transactions g JOIN horizon h ON h._snapshot_id=g._snapshot_id
        LEFT JOIN payouts p ON g._snapshot_id=p._snapshot_id AND g.currency=p.currency
          AND g.gateway_transaction_id=p.gateway_transaction_id
        WHERE g.transaction_type='charge' AND g.gateway_status='captured'
        UNION ALL
        SELECT {keys},0,0,1,gross_cents,fee_cents,net_amount_cents,0,0,NULL,NULL,0,0,0
        FROM {gold}.fact_settlement_lines
        UNION ALL
        SELECT {keys},0,0,0,0,0,0,completed_refund_cents,completed_chargeback_cents,NULL,NULL,0,0,0
        FROM {gold}.fact_reversals
      )
      SELECT {keys},SUM(captures) AS captures,SUM(captured) AS captured_cents,
        SUM(line_count) AS settlement_lines,SUM(gross) AS settled_gross_cents,
        SUM(fee) AS fee_cents,SUM(net) AS net_paid_cents,SUM(refunds) AS refund_cents,
        SUM(chargebacks) AS chargeback_cents,SUM(expected) AS known_expected_net_cents,
        SUM(linked_paid) AS linked_net_paid_cents,SUM(unknown_net) AS unknown_net_count,
        SUM(missing_due) AS overdue_missing_payouts,SUM(shortfall) AS known_shortfall_cents
      FROM flows GROUP BY {keys}""",
    # Attempt-level success uses the internal outcome. Receipt latency starts at the attempt.
    # Overdue pending confirmations use provider availability, matching the clock in notebook 03.
    "vw_payment_performance": f"""
        WITH horizon AS ({horizon}), evidence AS (
          SELECT _snapshot_id,payment_id,provider,currency,COUNT(*) AS candidates,MIN(available_at) AS first_seen
          FROM {gold}.fact_gateway_transactions
          WHERE transaction_type='charge' AND payment_id IS NOT NULL
          GROUP BY _snapshot_id,payment_id,provider,currency
        ), detail AS (
          SELECT p.*,h.observed_through,e.candidates,e.first_seen
          FROM {gold}.fact_payment_attempts p
          JOIN horizon h ON h._snapshot_id=p._snapshot_id
          LEFT JOIN evidence e ON p._snapshot_id=e._snapshot_id AND p.payment_id=e.payment_id
                 AND p.provider=e.provider AND p.currency=e.currency
        )
        SELECT {keys}, observed_through, COUNT(*) AS attempts, SUM(successful_attempt) AS successful_attempts,
               ROUND(100.0*SUM(successful_attempt)/COUNT(*),4) AS success_pct,
               SUM(CASE WHEN payment_status='declined' THEN 1 ELSE 0 END) AS declined_attempts,
               SUM(CASE WHEN payment_status='pending' THEN 1 ELSE 0 END) AS pending_attempts,
               SUM(CASE WHEN callback_received_at IS NULL THEN 1 ELSE 0 END) AS missing_callbacks,
               percentile_approx(callback_delay_seconds,0.5,10000) AS median_callback_seconds,
               SUM(CASE WHEN payment_status='pending' AND candidates=1 AND
                  unix_timestamp(observed_through)-unix_timestamp(first_seen)>={callback}
                  THEN 1 ELSE 0 END) AS overdue_confirmations,
               SUM(CASE WHEN payment_status='pending' AND (candidates IS NULL OR candidates>1)
                  THEN 1 ELSE 0 END) AS pending_without_unique_evidence
        FROM detail GROUP BY {keys}, observed_through""",

    # Capture-date cohorts. Multiple disputes against one capture count once in the numerator.
    # Unlinked reversals remain visible by event date in vw_financial_summary.
    "vw_risk_summary": f"""
      WITH reversals AS (
        SELECT _snapshot_id, currency, original_capture_id,
          SUM(completed_refund_cents) AS refunds, SUM(completed_chargeback_cents) AS disputes,
          SUM(CASE WHEN event_type='chargeback' AND status='completed' THEN 1 ELSE 0 END) AS events
        FROM {gold}.fact_reversals GROUP BY _snapshot_id,currency,original_capture_id
      ), detail AS (
        SELECT g._snapshot_id,g.delivery,g.business_date,g.merchant_id,g.provider,g.currency,
               g.amount_cents,r.refunds,r.disputes,r.events
        FROM {gold}.fact_gateway_transactions g LEFT JOIN reversals r
          ON g._snapshot_id=r._snapshot_id AND g.currency=r.currency
          AND g.gateway_transaction_id=r.original_capture_id
        WHERE g.transaction_type='charge' AND g.gateway_status='captured'
      )
      SELECT {keys},COUNT(*) AS captures,SUM(amount_cents) AS captured_cents,
        SUM(COALESCE(refunds,0)) AS linked_refund_cents,
        SUM(COALESCE(disputes,0)) AS linked_chargeback_cents,
        SUM(COALESCE(events,0)) AS chargeback_events,
        SUM(CASE WHEN events>0 THEN 1 ELSE 0 END) AS disputed_captures,
        ROUND(100.0*SUM(CASE WHEN events>0 THEN 1 ELSE 0 END)/COUNT(*),4) AS chargeback_pct
      FROM detail GROUP BY {keys}""",

    # Absolute expected cents prevent signed reversals from cancelling positive postings.
    # Suppress the value rate if any eligible value is unknown. No silent denominator change.
    "vw_reconciliation_summary": f"""
      WITH chosen AS ({latest}), totals AS (
        SELECT c.delivery,c._snapshot_id,c.run_id,c.cutoff_utc,c.rule_version,c.check_name,c.currency,
          COUNT(*) AS checks_total,
          SUM(CASE WHEN c.status='MATCHED' THEN 1 ELSE 0 END) AS matched_count,
          SUM(CASE WHEN c.status='REVIEW' THEN 1 ELSE 0 END) AS review_count,
          SUM(CASE WHEN c.status='DEFERRED' THEN 1 ELSE 0 END) AS deferred_count,
          SUM(CASE WHEN c.status='NOT_APPLICABLE' THEN 1 ELSE 0 END) AS not_applicable_count,
          SUM(CASE WHEN c.status IN ('MATCHED','REVIEW') AND c.expected_cents IS NULL THEN 1 ELSE 0 END) AS unknown_value_count,
          SUM(CASE WHEN c.status IN ('MATCHED','REVIEW') THEN ABS(c.expected_cents) ELSE 0 END) AS known_expected_cents,
          SUM(CASE WHEN c.status='MATCHED' THEN ABS(c.expected_cents) ELSE 0 END) AS matched_expected_cents
        FROM {recon}.check_results c JOIN chosen r ON c.run_id=r.run_id AND c._snapshot_id=r._snapshot_id
        GROUP BY c.delivery,c._snapshot_id,c.run_id,c.cutoff_utc,c.rule_version,c.check_name,c.currency
      )
      SELECT t.*,matched_count+review_count AS eligible_count,
        ROUND(100.0*matched_count/NULLIF(matched_count+review_count,0),4) AS count_match_pct,
        CASE WHEN unknown_value_count=0 THEN
          ROUND(100.0*matched_expected_cents/NULLIF(known_expected_cents,0),4) END AS value_match_pct
      FROM totals t""",

    # The queue already carries unresolved cases forward. Its last observation can predate this run.
    "vw_exception_summary": f"""
      WITH chosen AS ({latest})
      SELECT r.delivery,r._snapshot_id,r.run_id,r.cutoff_utc,r.rule_version,
        e.check_name,e.reason,e.currency,e.age_bucket,COUNT(*) AS open_cases,
        SUM(e.current_exposure_cents) AS known_check_exposure_cents,
        COUNT(*)-COUNT(e.current_exposure_cents) AS unknown_exposure_count,
        SUM(e.stale_flag) AS stale_cases,MAX(e.age_days) AS oldest_age_days
      FROM {recon}.open_exceptions e JOIN chosen r
        ON e.delivery=r.delivery AND e.as_of_utc=r.cutoff_utc
      GROUP BY r.delivery,r._snapshot_id,r.run_id,r.cutoff_utc,r.rule_version,
        e.check_name,e.reason,e.currency,e.age_bucket"""
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate before publishing
# MAGIC The latest reconciliation cutoff must match the published Gold snapshot for this delivery.
# MAGIC Gold summaries reflect the full published snapshot. Check summaries reflect their stated cutoff.
# MAGIC The largest source availability timestamp is a proxy for elapsed time in this simulation.
# MAGIC Cash paid is on the settlement date. Linked payouts and expected net are on the capture date.
# MAGIC Keep unknown exposures separate. The source lacks a shared economic case ID across checks.

# COMMAND ----------

def selected_run():
    if spark.table(gold+".published_snapshot").count()!=1:
        raise ValueError("Publish exactly one Gold snapshot in 05.")
    rows = spark.sql(latest_sql(gold,recon)).collect()
    if len(rows)!=1:
        raise ValueError("Check delivery and snapshot in 03 and 05. Require one latest run for the published delivery matching Gold.")
    row=rows[0]
    if row.callback_seconds!=CALLBACK_SECONDS or row.settlement_seconds!=SETTLEMENT_SECONDS:
        raise ValueError("Set deadlines in this notebook to match notebook 03")
    return row

run = selected_run()
print("Delivery",run.delivery,"run",run.run_id,"cutoff",run.cutoff_utc)
views = warehouse_sql(gold,recon,CALLBACK_SECONDS,SETTLEMENT_SECONDS)

def totals(query):
    return {r[0]:tuple(r[1:]) for r in spark.sql(query).collect()}

def verify(name, measures, control):
    actual = totals(f"SELECT currency,{measures} FROM ({views[name]}) candidate GROUP BY currency")
    expected = totals(control)
    if actual!=expected:
        raise ValueError(f"{name} totals differ: {actual} vs {expected}")
    print(name,"verified",actual)

# Silver reserves 'captured' for charges. Count by status so zero-cent captures
# count too, and use Gold's validated measure independently of the view filters.
capture_control = f"""
    SELECT currency, COUNT(*) AS captures, SUM(provider_captured_cents) AS captured_cents
    FROM {gold}.fact_gateway_transactions
    WHERE gateway_status='captured'
    GROUP BY currency"""

verify("vw_financial_summary",
    "SUM(captures),SUM(captured_cents),SUM(settlement_lines),SUM(fee_cents),SUM(net_paid_cents),SUM(refund_cents),SUM(chargeback_cents)",
    f"""SELECT currency,SUM(n),SUM(amt),SUM(lines_paid),SUM(fees),SUM(net),SUM(refunds),SUM(disputes)
    FROM (
       SELECT currency,captures AS n,captured_cents AS amt,0 AS lines_paid,0 AS fees,0 AS net,0 AS refunds,0 AS disputes
       FROM ({capture_control}) captures_by_currency
       UNION ALL SELECT currency,0,0,1,fee_cents,net_amount_cents,0,0 FROM {gold}.fact_settlement_lines
       UNION ALL SELECT currency,0,0,0,0,0,completed_refund_cents,completed_chargeback_cents FROM {gold}.fact_reversals
    ) controls GROUP BY currency""")
verify("vw_payment_performance","SUM(attempts),SUM(successful_attempts),SUM(missing_callbacks)",
    f"SELECT currency,COUNT(*),SUM(successful_attempt),COUNT(*)-COUNT(callback_received_at) FROM {gold}.fact_payment_attempts GROUP BY currency")
verify("vw_risk_summary","SUM(captures),SUM(captured_cents)",capture_control)
chosen = latest_sql(gold,recon)
verify("vw_reconciliation_summary","SUM(matched_count+review_count+deferred_count+not_applicable_count),SUM(review_count)",
    f"""SELECT c.currency,COUNT(*),SUM(CASE WHEN c.status='REVIEW' THEN 1 ELSE 0 END)
        FROM {recon}.check_results c JOIN ({chosen}) r ON c.run_id=r.run_id GROUP BY c.currency""")
verify("vw_exception_summary","SUM(open_cases),SUM(unknown_exposure_count)",
    f"""SELECT e.currency,COUNT(*),COUNT(*)-COUNT(e.current_exposure_cents)
        FROM {recon}.open_exceptions e JOIN ({chosen}) r ON e.delivery=r.delivery AND e.as_of_utc=r.cutoff_utc GROUP BY e.currency""")

# COMMAND ----------

if selected_run()!=run:
    raise RuntimeError("Publication changed. Retry with a stable snapshot.")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {dst}")
for name, sql in views.items():
    spark.sql(f"CREATE OR REPLACE VIEW {dst}.{name} AS {sql}")
    print("Published",dst+"."+name)
if selected_run()!=run:
    raise RuntimeError("Publication changed. Rerun verification.")
display(spark.table(dst+".vw_reconciliation_summary").orderBy("check_name","currency"))
display(spark.table(dst+".vw_exception_summary").orderBy("check_name","reason","age_bucket"))
