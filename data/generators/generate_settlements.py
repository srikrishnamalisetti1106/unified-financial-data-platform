"""Generate processor payout lines from captured gateway charges.

Gateway_A charges 2.9% and Gateway_B charges 3%, plus 30 cents per capture.
Fees are rounded half up and booked on the first payout line. net_amount_cents
is the amount actually paid on the line, including any simulated shortfall.
"""
from datetime import datetime, timedelta

if __package__:
    from . import _simulation as sim
else:
    import _simulation as sim


FIELDS = ("settlement_line_id batch_id provider gateway_transaction_id payment_id "
          "settled_at available_at gross_cents fee_cents net_amount_cents currency")


def settlement_rows(transactions):
    for txn in transactions:
        if txn["transaction_type"] != "charge" or txn["gateway_status"] != "captured":
            continue
        gross = int(txn["amount_cents"])
        rate = {"Gateway_A": 29, "Gateway_B": 30}[txn["provider"]]
        fee = (gross * rate + 500) // 1000 + 30
        case = sim.case_for(txn["order_id"])
        if case in ("split_payout", "late_callback_shortfall"):
            # Allocate the example's $40/$47 net split proportionally in cents.
            first_gross = fee + (gross - fee) * 40 // 87
            parts = [first_gross, gross - first_gross]
        elif int(txn["order_id"][1:]) % 13 == 0:
            parts = [gross // 2, gross - gross // 2]
        else:
            parts = [gross]
        processed = datetime.fromisoformat(txn["processed_at"])
        for index, line_gross in enumerate(parts, 1):
            settled = processed + timedelta(days=index)
            line_fee = fee if index == 1 else 0
            actual_net = line_gross - line_fee
            if case == "late_callback_shortfall" and index == len(parts):
                actual_net -= 200
            yield {
                "settlement_line_id": f"S-{txn['gateway_transaction_id']}-{index}",
                "batch_id": f"B-{txn['provider']}-{txn['currency']}-{settled.date()}",
                "provider": txn["provider"], "gateway_transaction_id": txn["gateway_transaction_id"],
                "payment_id": txn["payment_id"], "settled_at": settled.isoformat(),
                "available_at": (settled + timedelta(hours=1)).isoformat(),
                "gross_cents": line_gross, "fee_cents": line_fee,
                "net_amount_cents": actual_net, "currency": txn["currency"],
            }


def generate(out):
    sim.write_rows(out, "settlements.csv", FIELDS, settlement_rows(sim.read_rows(out, "gateway_transactions.csv")))


if __name__ == "__main__":
    generate(sim.parser(__doc__).parse_args().out)
