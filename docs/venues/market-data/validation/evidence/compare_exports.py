"""Summarize two offline exports made with the validation's synthetic positions.

Run with the before and after export folders and the number of recording
hours (12 or 24). Each folder contains pnl-{final,90s}.csv and the matching
asof-{final,90s}.err.txt. Report only the payment counts and modeled cash.
The original hourly observations and account data are not required.
"""

import argparse
import csv
import re
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

START = datetime(2026, 12, 23, 12, tzinfo=timezone.utc)
FIELDS = [
    "mode",
    "instrument",
    "rows_before",
    "rows_after",
    "incomplete_before",
    "incomplete_after",
    "micro_usdc_before",
    "micro_usdc_after",
]


def read(folder, mode):
    payments = defaultdict(list)
    with (folder / f"pnl-{mode}.csv").open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            payments[row["instrument"]].append(row)
    log = (folder / f"asof-{mode}.err.txt").read_text(encoding="utf-8")
    for instrument, rows in payments.items():
        count, cash = totals(rows)
        prefix = f"{instrument}: P&L "
        lines = [line for line in log.splitlines() if line.startswith(prefix)]
        if len(lines) != 1:
            raise ValueError(f"expected one printed total for {instrument}")
        amount = Decimal(lines[0][len(prefix) :].split()[0])
        incomplete = re.search(r"INCOMPLETE \((\d+) hours\)", lines[0])
        if cash != amount * 1_000_000 or count != (int(incomplete[1]) if incomplete else 0):
            raise ValueError(f"printed total or incomplete count differs for {instrument}")
    return payments


def totals(rows):
    complete = [r for r in rows if r["complete"] == "true"]
    cash = sum(int(r["cash_quote_lots"]) for r in complete)
    return len(rows) - len(complete), cash


def compare(before, after, hours):
    # The reporting interval includes the incomplete first and last hours.
    stop = START + timedelta(hours=hours + 1)
    for mode in ("final", "90s"):
        old, new = read(before, mode), read(after, mode)
        if old.keys() != new.keys() or len(old) != 16:
            raise ValueError("different or missing markets")
        for instrument in sorted(old):
            prior, current = old[instrument], new[instrument]
            selected = [
                row for row in prior if START <= datetime.fromisoformat(row["hour_utc"].replace("Z", "+00:00")) < stop
            ]
            if current != selected:
                raise ValueError(f"window or payment changed for {instrument} in {mode}")
            old_count, old_cash = totals(prior)
            count, cash = totals(current)
            yield mode, instrument, len(prior), len(current), old_count, count, old_cash, cash


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("hours", type=int, choices=(12, 24))
    args = parser.parse_args()
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(FIELDS)
    writer.writerows(compare(args.before, args.after, args.hours))
