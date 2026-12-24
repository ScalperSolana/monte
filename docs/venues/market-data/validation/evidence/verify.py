"""Recompute the published aggregates. Requires only Python's standard library."""

import csv
import hashlib
from collections import Counter
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def read(name):
    with (ROOT / name).open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def totals(rows, columns):
    return tuple(sum(int(r[key]) for r in rows) for key in columns.split())


def verify_hours(path, count, zeros, lost):
    rows = read(path)
    assert len(rows) == len({(r["symbol"], r["hour_utc"]) for r in rows}) == count
    assert Counter(r["funding_status"] for r in rows) == {"observed": count - zeros, "zero": zeros}
    differences = set()
    for r in rows:
        amount = Decimal(r["recorded_usdc_per_unit"])
        assert amount == Decimal(r["venue_usdc_per_unit"])
        assert (amount == 0) == (r["funding_status"] == "zero")
        assert r["prices_in_range"] == "true"
        if any(r[k] != r["candle_" + k] for k in ("fills", "base_lots", "quote_lots")):
            assert int(r["fills"]) + 1 == int(r["candle_fills"])
            differences.add((r["symbol"], r["hour_utc"]))
    assert differences == lost
    print(f"{path} matched funding in {count} hours and candles in {count - len(lost)}")


def check_market_data():
    markets = read("markets-24h.csv")
    assert len({r["symbol"] for r in markets}) == len(markets) == 16
    assert totals(markets, "trade_rows fills_sum_numFills quote_lots") == (33770, 34885, 7328572403565)
    assert totals(markets, "book_images recorder_empty_books") == (863451, 96)
    assert totals(markets, "duplicate_tsn missing_tsn_undeclared missing_declared") == (0, 0, 3)
    losses = read("declared-trade-losses.csv")
    assert len(losses) == 3
    for r in losses:
        assert int(r["previous_id"]) + 1 == int(r["missing_id"]) == int(r["next_id"]) - 1
    lost = {(r["symbol"], r["archive_stop_utc"][:13] + ":00Z") for r in losses}
    assert {s for s, _ in lost} == {"XRP", "HYPE", "GOLD"}
    verify_hours("../phoenix-12h-hours.csv", 176, 23, {r for r in lost if r[1] < "2026-12-24"})
    verify_hours("hours-24h.csv", 368, 44, lost)
    cells = read("depth-cut.csv")
    assert Counter(r["market"] for r in cells) == {"BNBUSDCP": 4, "KBONKUSDCP": 6}
    assert all(r["job_equals_cut"] == r["check_equals_full"] == "True" for r in cells)
    taps = read("replay.csv")
    assert len(taps) == 5 and all(r["markets"] == "16" for r in taps)
    assert totals(taps, "compared mismatches live_only replay_only") == (46800, 0, 0, 0)
    for pct, bounds in (("p50", (235, 299)), ("p99", (922, 1167))):
        us = [Decimal(r[f"socket_to_nats_{pct}_ms"]) * 1000 for r in taps]
        assert (min(us), max(us)) == bounds
    for name, expected in (
        ("12h", (685975, 762, 37, 208, 106)),
        ("24h", (1363633, 3107, 156, 869, 586)),
    ):
        marks = [r for r in read("marks.csv") if r["input"] == name]
        assert len(marks) == 16 and totals(marks, "problems") == (0,)
        assert totals(marks, "equal leads lags intermediate unexplained") == expected
        assert totals(marks, "compared") == (sum(expected),)
        print(f"{name} marks matched exactly on {expected[0] / sum(expected):.4%} of rows")


def check_readers():
    hashes = read("reader-output-hashes.csv")
    assert len(hashes) == len({(r["input"], r["output"]) for r in hashes}) == 36
    for r in hashes:
        changed = r["before_sha256"] != r["after_sha256"]
        assert changed == r["output"].startswith("pnl-")
    holes = read("funding-holes.csv")
    assert Counter(r["input"] for r in holes) == {"12h": 32, "24h": 64}
    assert all(r["continues"] == "False" and r["early_window"] == "no" for r in holes)
    control = (ROOT / "avax-control.txt").read_text(encoding="utf-8")
    assert "('confirmed_zero', 'Ok') -> ('unknown:InsideGap', 'NotCompared')" in control
    windows = read("payment-windows.csv")
    for sample, kept, before, after, cash in (
        ("12h", 208, (574, 597), (18, 41), -32970),
        ("12h-later", 208, (450, 486), (16, 41), -32970),
        ("24h", 400, (389, 434), (16, 61), -60070),
    ):
        for i, mode in enumerate(("final", "90s")):
            rows = [r for r in windows if r["input"] == sample and r["mode"] == mode]
            assert len(rows) == len({r["instrument"] for r in rows}) == 16
            assert totals(rows, "rows_before rows_after") == (784, kept)
            assert totals(rows, "incomplete_before incomplete_after") == (before[i], after[i])
            initial = -51340 if sample == "12h-later" else cash
            assert totals(rows, "micro_usdc_before micro_usdc_after") == (initial, cash)
            if sample == "24h" and mode == "final":
                assert all(r["incomplete_after"] == "1" for r in rows)
            print(f"{sample} {mode} kept {kept} payments, {after[i]} incomplete")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without -O to enable the consistency checks.")
    for line in (ROOT.parent / "SHA256SUMS").read_text(encoding="utf-8").splitlines():
        digest, name = line.split(maxsplit=1)
        assert hashlib.sha256((ROOT.parent / name).read_bytes()).hexdigest() == digest, name
    check_market_data()
    check_readers()
