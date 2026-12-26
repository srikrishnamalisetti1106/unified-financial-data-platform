"""Generate one order at placement. All amounts are integer USD cents."""
from datetime import datetime, timedelta, timezone
from random import Random

if __package__:
    from . import _simulation as sim
else:
    import _simulation as sim


FIELDS = ("order_id merchant_id customer_id provider order_amount_cents "
          "discount_amount_cents currency order_status ordered_at available_at")


def order_rows(rows=10000, seed=42):
    if rows < 1:
        raise ValueError("Order count must be positive")
    rng = Random(seed)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for number in range(1, rows + 1):
        order_id = f"O{number:010}"
        ordered = start + timedelta(seconds=(number - 1) * 30 * 86400 // rows)
        gross = rng.randint(500, 100000)
        discount = gross // 10 if rng.randrange(4) == 0 else 0
        provider = rng.choice(["Gateway_A", "Gateway_B"])
        case = sim.case_for(order_id)
        if case in ("split_payout", "late_callback_shortfall"):
            gross, discount, provider = 10000, 1000, "Gateway_B"
        if case == "late_callback_shortfall":
            # The retry is captured at 23:59:58 UTC, visible one second later.
            ordered = ordered.replace(hour=23, minute=59, second=26)
        yield {
            "order_id": order_id, "merchant_id": f"M{rng.randrange(100):03}",
            "customer_id": f"C{rng.randrange(5000):05}", "provider": provider,
            "order_amount_cents": gross, "discount_amount_cents": discount,
            "currency": "USD", "order_status": "placed",
            "ordered_at": ordered.isoformat(), "available_at": ordered.isoformat(),
        }


def generate(out, rows=10000, seed=42):
    sim.write_rows(out, "orders.csv", FIELDS, order_rows(rows, seed))


if __name__ == "__main__":
    parser = sim.parser(__doc__)
    parser.add_argument("--orders", "--rows", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if args.orders < 1:
        parser.error("--orders must be positive")
    generate(args.out, args.orders, args.seed)
