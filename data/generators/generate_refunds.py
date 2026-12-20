"""Generate positive reversal amounts for captured payments. Ledger signs are negative."""
import argparse
import csv
from datetime import datetime, timedelta
from pathlib import Path


def generate(out):
    with (out / "payments.csv").open(encoding="utf8", newline="") as src, (out / "refunds_chargebacks.csv").open("w", encoding="utf8", newline="") as dst:
        w = csv.writer(dst)
        w.writerow("event_id payment_id event_type event_at amount_cents currency".split())
        for p in csv.DictReader(src):
            if p["status"] != "captured":
                continue
            pid = p["payment_id"]
            i = int(pid[1:])
            amount = int(p["amount_cents"])
            if i % 97 == 0:
                kind, days = "chargeback", 14
            elif i % 19 == 0:
                kind, days = "refund", 4
                if i % 2:
                    amount //= 2
            else:
                continue
            event = datetime.fromisoformat(p["paid_at"]) + timedelta(days=days)
            w.writerow(["E" + pid[1:], pid, kind, event.isoformat(), amount, p["currency"]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("data"))
    generate(parser.parse_args().out)
