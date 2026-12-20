"""Build a signed cash ledger extract, one posting per source event before anomalies.
For reconciliation practice, first captures with payment number modulo 1000 equal
to 1, 2, or 3 have a missing posting, duplicate posting, or +100 cent mismatch.
Compare settlement net to settlement postings and reversals separately by source_id.
"""
import argparse
import csv
from pathlib import Path


def generate(out):
    with (out / "settlements.csv").open(encoding="utf8", newline="") as settlements, \
         (out / "refunds_chargebacks.csv").open(encoding="utf8", newline="") as events, \
         (out / "ledger.csv").open("w", encoding="utf8", newline="") as dst:
        w = csv.writer(dst)
        w.writerow("entry_id payment_id source_id entry_type posted_at signed_amount_cents currency".split())
        for s in csv.DictReader(settlements):
            sid, pid = s["settlement_id"], s["payment_id"]
            case = int(pid[1:]) % 1000 if sid.endswith("-1") else 0
            if case == 1:
                continue
            amount = int(s["net_cents"]) + (100 if case == 3 else 0)
            for k in range(2 if case == 2 else 1):
                w.writerow([f"L-{sid}-{k}", pid, sid, "settlement", s["settled_at"], amount, s["currency"]])
        for e in csv.DictReader(events):
            w.writerow(["L-" + e["event_id"], e["payment_id"], e["event_id"], e["event_type"],
                        e["event_at"], -int(e["amount_cents"]), e["currency"]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("data"))
    generate(parser.parse_args().out)