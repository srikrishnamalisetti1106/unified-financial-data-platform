"""Write internal payment attempts, or run with --all to generate all six CSVs.

With --all, --orders (alias --rows) counts orders, including orders with retries.
Standalone generation reads orders.csv when present. With an explicit count or
seed, or without orders.csv, it simulates the orders using those parameters.

available_at marks when the attempt was first visible, initially pending.
payment_status is its eventual state, visible from status_available_at onward.
"""
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

if __package__:
    from . import _simulation as sim
    from . import generate_gateway_transactions, generate_ledger, generate_orders, generate_refunds, generate_settlements
else:
    import _simulation as sim
    import generate_gateway_transactions, generate_ledger, generate_orders, generate_refunds, generate_settlements


FIELDS = ("payment_id order_id merchant_id customer_id provider gateway_transaction_id "
          "amount_cents currency attempted_at available_at payment_status paid_at "
          "callback_received_at status_available_at")


def payment_rows(orders):
    for order in orders:
        case = sim.case_for(order["order_id"])
        for attempt in sim.attempts(order):
            status = attempt["gateway_status"]
            if status == "captured" and case == "missing_payment":
                continue
            processed = attempt["processed_at"]
            callback = processed + timedelta(seconds=2)
            if status == "captured" and case == "late_callback_shortfall":
                callback = processed + timedelta(seconds=4)
            if status == "captured" and case == "missing_callback":
                callback = None
            attempted = attempt["attempted_at"].isoformat()
            yield {
                "payment_id": attempt["payment_id"], "order_id": order["order_id"],
                "merchant_id": order["merchant_id"], "customer_id": order["customer_id"],
                "provider": attempt["provider"], "gateway_transaction_id": attempt["gateway_transaction_id"] if callback else None,
                "amount_cents": attempt["amount_cents"], "currency": attempt["currency"],
                "attempted_at": attempted, "available_at": attempted,
                "payment_status": status if callback else "pending",
                "paid_at": processed.isoformat() if callback and status == "captured" else None,
                "callback_received_at": callback.isoformat() if callback else None,
                "status_available_at": callback.isoformat() if callback else attempted,
            }


def generate(out, rows=None, seed=None):
    if rows is None and seed is None and (out / "orders.csv").exists():
        orders = sim.read_rows(out, "orders.csv")
    else:
        orders = generate_orders.order_rows(10000 if rows is None else rows, 42 if seed is None else seed)
    sim.write_rows(out, "payments.csv", FIELDS, payment_rows(orders))


def generate_all(out, orders=10000, seed=42):
    out.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=out) as staging:
        work = Path(staging)
        generate_orders.generate(work, orders, seed)
        generate_gateway_transactions.generate(work)
        generate(work)
        generate_settlements.generate(work)
        generate_refunds.generate(work)
        generate_ledger.generate(work)
        for source in work.glob("*.csv"):
            source.replace(out / source.name)


if __name__ == "__main__":
    parser = sim.parser(__doc__)
    parser.add_argument("--orders", "--rows", type=int, help="Number of orders (default: 10000)")
    parser.add_argument("--seed", type=int, help="Order generation seed (default: 42)")
    parser.add_argument("--all", action="store_true", help="Generate all six sources")
    args = parser.parse_args()
    if args.orders is not None and args.orders < 1:
        parser.error("--orders must be positive")
    if args.all:
        generate_all(args.out, args.orders or 10000, 42 if args.seed is None else args.seed)
    else:
        generate(args.out, args.orders, args.seed)
    print("Generated CSV output in", args.out.resolve())
