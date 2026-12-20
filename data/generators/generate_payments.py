"""Run python3 generate_payments.py --all to create all four synthetic CSVs.
Python 3.9+, standard library only. All money is in USD cents, times in UTC.
Use --out to choose a fresh directory. Existing CSVs with these names are replaced.
"""
import argparse
import csv
from datetime import datetime, timedelta, timezone
from pathlib import Path
from random import Random


def generate(out, rows=10000, seed=42):
    out.mkdir(parents=True, exist_ok=True)
    rng = Random(seed)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with (out / "payments.csv").open("w", newline="", encoding="utf8") as f:
        w = csv.writer(f)
        w.writerow("payment_id merchant_id customer_id gateway paid_at amount_cents currency status".split())
        for i in range(1, rows + 1):
            paid = start + timedelta(seconds=(i - 1) * 30 * 86400 // rows)
            w.writerow([f"P{i:010}", f"M{rng.randrange(100):03}", f"C{rng.randrange(5000):05}",
                        rng.choice(["Gateway_A", "Gateway_B"]), paid.isoformat(),
                        rng.randint(500, 100000), "USD", "declined" if i % 25 == 0 else "captured"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("data"))
    parser.add_argument("--rows", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--all", action="store_true", help="Run all four generators")
    args = parser.parse_args()
    if args.rows < 1:
        parser.error("--rows must be positive")
    generate(args.out, args.rows, args.seed)
    if args.all:
        import generate_settlements
        import generate_refunds
        import generate_ledger
        generate_settlements.generate(args.out)
        generate_refunds.generate(args.out)
        generate_ledger.generate(args.out)
    print("Generated CSV files in", args.out.resolve())
