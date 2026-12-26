"""Write one internal refund or chargeback per event on a known capture."""
from datetime import datetime, timedelta

if __package__:
    from . import _simulation as sim
else:
    import _simulation as sim


FIELDS = ("event_id payment_id provider original_capture_id gateway_transaction_id "
          "event_type event_at available_at amount_cents currency status")


def refund_rows(payments):
    for payment in payments:
        if payment["payment_status"] != "captured":
            continue
        capture_id = payment["gateway_transaction_id"]
        captured_at = datetime.fromisoformat(payment["paid_at"])
        for event in sim.reversals(payment["order_id"], capture_id, int(payment["amount_cents"]), captured_at):
            yield {
                "event_id": event["event_id"], "payment_id": payment["payment_id"],
                "provider": payment["provider"], "original_capture_id": capture_id,
                "gateway_transaction_id": event["gateway_transaction_id"],
                "event_type": event["event_type"], "event_at": event["event_at"].isoformat(),
                "available_at": (event["event_at"] + timedelta(minutes=1)).isoformat(),
                "amount_cents": event["amount_cents"], "currency": payment["currency"],
                "status": "completed",
            }


def generate(out):
    sim.write_rows(out, "refunds_chargebacks.csv", FIELDS, refund_rows(sim.read_rows(out, "payments.csv")))


if __name__ == "__main__":
    generate(sim.parser(__doc__).parse_args().out)
