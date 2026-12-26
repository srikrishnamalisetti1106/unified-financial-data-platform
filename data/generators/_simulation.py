"""Shared event rules for the six synthetic source extracts.

The first eight orders in each block of 1,000 exercise named reconciliation
cases. Case names are simulation controls and never appear in source files.
"""
import argparse
import csv
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile


CASES = {
    1: "split_payout",
    2: "late_callback_shortfall",
    3: "missing_payment",
    4: "missing_callback",
    5: "duplicate_journal",
    6: "partial_refund_failure",
    7: "missing_journal",
    8: "journal_amount_error",
}


def case_for(order_id):
    return CASES.get(int(order_id[1:]) % 1000)


def parser(description):
    result = argparse.ArgumentParser(description=description)
    result.add_argument("--out", type=Path, default=Path("data/synthetic"),
                        help="Directory containing the source CSVs (default: data/synthetic)")
    return result


def read_rows(out, filename):
    with (out / filename).open(encoding="utf-8", newline="") as stream:
        yield from csv.DictReader(stream)


def write_rows(out, filename, fields, rows):
    out.mkdir(parents=True, exist_ok=True)
    # Publish a complete CSV only after its last input row was read successfully.
    stream = NamedTemporaryFile(dir=out, mode="w", encoding="utf-8", newline="", delete=False)
    path = Path(stream.name)
    try:
        with stream:
            writer = csv.DictWriter(stream, fieldnames=fields.split())
            writer.writeheader()
            writer.writerows(rows)
        path.replace(out / filename)
    finally:
        path.unlink(missing_ok=True)


def attempts(order):
    """Simulate the provider decision before either source observes the attempt."""
    order_id = order["order_id"]
    number = int(order_id[1:])
    case = case_for(order_id)
    retry = case == "late_callback_shortfall" or number % 17 == 0
    start = datetime.fromisoformat(order["ordered_at"]) + timedelta(seconds=1)
    for attempt in range(1, 3 if retry else 2):
        attempted = start + timedelta(seconds=30 * (attempt - 1))
        declined = (retry and attempt == 1) or number % 25 == 0
        yield {
            "payment_id": f"P{number:010}-{attempt}",
            "order_id": order_id,
            "provider": order["provider"],
            "gateway_transaction_id": f"G{number:010}-{attempt}",
            "amount_cents": int(order["order_amount_cents"]) - int(order["discount_amount_cents"]),
            "currency": order["currency"],
            "attempted_at": attempted,
            "processed_at": attempted + timedelta(seconds=1),
            "gateway_status": "declined" if declined else "captured",
        }


def reversals(order_id, capture_id, amount, captured_at):
    """Shared reversal requests. Each source observes its own completion status."""
    number = int(order_id[1:])
    if case_for(order_id) == "partial_refund_failure":
        requests = [("refund", amount // 3, 4), ("refund", amount // 3, 5)]
    elif number % 97 == 0:
        requests = [("chargeback", amount, 14)]
    elif number % 19 == 0:
        requests = [("refund", amount // 2 if number % 2 else amount, 4)]
    else:
        requests = []

    for index, (kind, cents, days) in enumerate(requests, 1):
        yield {
            "event_id": f"E-{capture_id}-{index}",
            "gateway_transaction_id": f"R-{capture_id}-{index}",
            "event_type": kind,
            "amount_cents": cents,
            "event_at": captured_at + timedelta(days=days),
            "gateway_status": "failed" if index == 2 else "succeeded",
        }
