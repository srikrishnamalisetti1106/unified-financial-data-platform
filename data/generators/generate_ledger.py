"""Build balanced journals for observed captures, payouts, fees and reversals."""
from datetime import datetime, timedelta

if __package__:
    from . import _simulation as sim
else:
    import _simulation as sim


FIELDS = ("ledger_entry_id journal_id source_reference payment_id entry_type "
          "account_code side amount_cents currency posted_at available_at")


def journal(source, reference, kind, debit, credit, cents, sequence=1):
    journal_id = f"J-{reference}-{kind}-{sequence}"
    posted = datetime.fromisoformat(source["available_at"]) + timedelta(minutes=5)
    for side, account in (("debit", debit), ("credit", credit)):
        yield {
            "ledger_entry_id": f"L-{journal_id}-{side}", "journal_id": journal_id,
            "source_reference": reference, "payment_id": source["payment_id"], "entry_type": kind,
            "account_code": account, "side": side, "amount_cents": cents, "currency": source["currency"],
            "posted_at": posted.isoformat(), "available_at": (posted + timedelta(minutes=5)).isoformat(),
        }


def ledger_rows(out):
    for payment in sim.read_rows(out, "payments.csv"):
        if payment["payment_status"] != "captured":
            continue
        case = sim.case_for(payment["order_id"])
        if case == "missing_journal":
            continue
        amount = int(payment["amount_cents"]) + (100 if case == "journal_amount_error" else 0)
        # The accounting system first sees the capture when its callback is available.
        source = dict(payment, available_at=payment["status_available_at"])
        for sequence in range(1, 3 if case == "duplicate_journal" else 2):
            yield from journal(source, payment["gateway_transaction_id"], "capture",
                               "processor_clearing", "customer_receivables", amount, sequence)

    for line in sim.read_rows(out, "settlements.csv"):
        reference = line["settlement_line_id"]
        yield from journal(line, reference, "settlement", "cash", "processor_clearing",
                           int(line["net_amount_cents"]))
        fee = int(line["fee_cents"])
        if fee:
            yield from journal(line, reference, "fee", "processing_fees", "processor_clearing", fee)

    for event in sim.read_rows(out, "refunds_chargebacks.csv"):
        if event["status"] == "completed":
            yield from journal(event, event["event_id"], event["event_type"], "sales_reversals",
                               "processor_clearing", int(event["amount_cents"]))


def generate(out):
    sim.write_rows(out, "ledger.csv", FIELDS, ledger_rows(out))


if __name__ == "__main__":
    generate(sim.parser(__doc__).parse_args().out)
