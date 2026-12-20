"""Generate next-day settlement records from payments.csv. Declines never settle."""
import argparse
import csv
from datetime import datetime, timedelta
from pathlib import Path


def generate(out):
    with (out / "payments.csv").open(encoding="utf8", newline="") as src, (out / "settlements.csv").open("w", encoding="utf8", newline="") as dst:
        w = csv.writer(dst)
        w.writerow("settlement_id payment_id settled_at gross_cents fee_cents net_cents currency".split())
        for p in csv.DictReader(src):
            if p["status"] != "captured":
                continue
            pid = p["payment_id"]
            amount = int(p["amount_cents"])
            # Split selected payments into two captures, preserving every cent.
            parts = [amount // 2, amount - amount // 2] if int(pid[1:]) % 13 == 0 else [amount]
            settled = datetime.fromisoformat(p["paid_at"]) + timedelta(days=1)
            for k, gross in enumerate(parts, 1):
                # Synthetic pricing: 2.9% rounded half up plus 30 cents per capture.
                fee = (gross * 29 + 500) // 1000 + 30
                w.writerow([f"S{pid[1:]}-{k}", pid, settled.isoformat(), gross, fee, gross - fee, p["currency"]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("data"))
    generate(parser.parse_args().out)