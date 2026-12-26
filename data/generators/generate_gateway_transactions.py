"""Generate provider charges and reversals from orders, independently of callbacks."""
from datetime import timedelta

if __package__:
    from . import _simulation as sim
else:
    import _simulation as sim


FIELDS = ("provider gateway_transaction_id payment_id order_id transaction_type "
          "original_capture_id event_id gateway_status amount_cents currency processed_at available_at")


def transactions(orders):
    for order in orders:
        for attempt in sim.attempts(order):
            processed = attempt["processed_at"]
            common = {key: attempt[key] for key in ("order_id", "payment_id", "provider", "currency")}
            capture_id = attempt["gateway_transaction_id"]
            yield {
                **common, "gateway_transaction_id": capture_id, "transaction_type": "charge",
                "gateway_status": attempt["gateway_status"], "amount_cents": attempt["amount_cents"],
                "processed_at": processed.isoformat(), "available_at": (processed + timedelta(seconds=1)).isoformat(),
            }
            if attempt["gateway_status"] == "captured":
                for event in sim.reversals(order["order_id"], capture_id, attempt["amount_cents"], processed):
                    completed = event["event_at"] + timedelta(minutes=2)
                    yield {
                        **common, "gateway_transaction_id": event["gateway_transaction_id"],
                        "transaction_type": event["event_type"], "original_capture_id": capture_id,
                        "event_id": event["event_id"], "amount_cents": event["amount_cents"],
                        "gateway_status": event["gateway_status"], "processed_at": completed.isoformat(),
                        "available_at": (completed + timedelta(minutes=3)).isoformat(),
                    }


def generate(out):
    sim.write_rows(out, "gateway_transactions.csv", FIELDS, transactions(sim.read_rows(out, "orders.csv")))


if __name__ == "__main__":
    generate(sim.parser(__doc__).parse_args().out)
