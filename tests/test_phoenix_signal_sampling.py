"""Phoenix Perpetuals (PHOENIX) signal sampling on live recorded data.

The recorder's first window of a read-only run against Phoenix mainnet on
2026-12-18 (07:11:36 to 07:15:00 UTC): whole-book `l2Book` images, about one
a second, and taker trades on SOL and BTC. Covers the top of book, midpoint
and spread, depth walks with insufficient depth, Microprice, trade
attributes with the aggressor's sign, packet and update counters, and the
recording's catalog entry from its segment header."""
from __future__ import annotations

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.market_data.catalog import classify_partition
from monte.signal_sampling import (
    BookSampler,
    ClockSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from monte.signals import (
    BookField,
    Expression,
    MarketDataCounter,
    Microprice,
    Midpoint,
    PriceForNotional,
    TradeAttrImpulse,
)
from tests.signal_sampling_fixture import assert_matches_fixture

REPO = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = REPO / "tests" / "fixtures" / "market_data"
FIXTURE = REPO / "tests" / "fixtures" / "phoenix_perp_sol_btc_2026-12-18_071136_071500.csv"

SOL = "PHOENIX.SOLUSDCP"
BTC = "PHOENIX.BTCUSDCP"
# The checked-in segments' window.
START_NS = 1_797_577_896_708_656_133
END_NS = 1_797_578_100_000_000_000

SOL_BP = BookField(SOL, "bid", "price", 0)
SOL_BQ = BookField(SOL, "bid", "quantity", 0)
SOL_AQ = BookField(SOL, "ask", "quantity", 0)
SOL_AP = BookField(SOL, "ask", "price", 0)
SOL_MID = Midpoint(SOL)
SOL_SPREAD = Expression("s1 - s0", [SOL_BP, SOL_AP])
SOL_MICRO = Microprice(SOL, exclude_own_orders=True)
SOL_BID_1K = PriceForNotional(SOL, 1_000, "bid")
SOL_BID_100K = PriceForNotional(SOL, 100_000, "bid")
SOL_ASK_1K = PriceForNotional(SOL, 1_000, "ask")
SOL_ASK_100K = PriceForNotional(SOL, 100_000, "ask")
# More than the whole book on either side.
SOL_BID_100M = PriceForNotional(SOL, 100_000_000, "bid")
SOL_SIGNED_QTY = TradeAttrImpulse(SOL, "signed_quantity")
SOL_QTY = TradeAttrImpulse(SOL, "quantity")
SOL_SIDE = TradeAttrImpulse(SOL, "side")
SOL_TRADE_PX = TradeAttrImpulse(SOL, "price")
SOL_PACKETS = MarketDataCounter(SOL, "packets")
SOL_UPDATES = MarketDataCounter(SOL, "updates")
BTC_BP = BookField(BTC, "bid", "price", 0)
BTC_AP = BookField(BTC, "ask", "price", 0)
BTC_SIGNED_QTY = TradeAttrImpulse(BTC, "signed_quantity")
BTC_TRADE_PX = TradeAttrImpulse(BTC, "price")
BTC_PACKETS = MarketDataCounter(BTC, "packets")
BTC_UPDATES = MarketDataCounter(BTC, "updates")

SIGNALS = [
    SOL_BP,
    SOL_BQ,
    SOL_AQ,
    SOL_AP,
    SOL_MID,
    SOL_SPREAD,
    SOL_MICRO,
    SOL_BID_1K,
    SOL_BID_100K,
    SOL_ASK_1K,
    SOL_ASK_100K,
    SOL_BID_100M,
    SOL_SIGNED_QTY,
    SOL_QTY,
    SOL_SIDE,
    SOL_TRADE_PX,
    SOL_PACKETS,
    SOL_UPDATES,
    BTC_BP,
    BTC_AP,
    BTC_SIGNED_QTY,
    BTC_TRADE_PX,
    BTC_PACKETS,
    BTC_UPDATES,
]

# Positional columns: timestamp, four samplers, then SIGNALS in order.
COL_BOOK_SAMPLER = 1
COL_SOL_TRADE_SAMPLER = 2
COL_BTC_TRADE_SAMPLER = 3
COL_CLOCK_SAMPLER = 4
COL = {id(signal): 5 + index for index, signal in enumerate(SIGNALS)}


def sampling_spec(output_path: Path) -> SignalSamplingSpec:
    return SignalSamplingSpec(
        signals=SIGNALS,
        output_signals=SIGNALS,
        samplers=[
            BookSampler(instrument=SOL),
            TradeSampler(instrument=SOL),
            TradeSampler(instrument=BTC),
            ClockSampler(interval_ms=1_000),
        ],
        start_ts=START_NS,
        end_ts=END_NS,
        output_path=str(output_path),
        output_format="csv",
    )


def sample(output_path: Path) -> str:
    SignalSampling.run(
        sampling_spec(output_path),
        env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)},
    )
    return output_path.read_text(encoding="utf-8")


def read_rows() -> tuple[list[str], list[list[str]]]:
    with FIXTURE.open() as handle:
        reader = csv.reader(handle)
        header = next(reader)
        return header, list(reader)


def value(row: list[str], signal) -> str:
    return row[COL[id(signal)]]


def number(row: list[str], signal) -> float:
    return float(value(row, signal))


class PhoenixSignalSamplingTests(unittest.TestCase):
    def test_01_live_sol_and_btc_sampling_is_deterministic_and_fixed(self) -> None:
        with TemporaryDirectory() as tmp:
            first = sample(Path(tmp) / "run1.csv")
            second = sample(Path(tmp) / "run2.csv")
        # Replay must be byte-for-byte deterministic.
        self.assertEqual(first, second)
        assert_matches_fixture(self, first, FIXTURE, min_rows=200)

    def test_02_books_midpoint_spread_and_microprice(self) -> None:
        header, rows = read_rows()
        self.assertEqual(len(header), 5 + len(SIGNALS))
        self.assertGreaterEqual(len(rows), 400)
        # The first clock sample comes before the first SOL image: every book
        # signal is invalid (empty), not a plausible-looking zero.
        self.assertEqual(rows[0][COL_CLOCK_SAMPLER], "1")
        for signal in (SOL_BP, SOL_AP, SOL_MID, SOL_SPREAD, SOL_MICRO, SOL_BID_1K, BTC_BP):
            self.assertEqual(value(rows[0], signal), "", signal)

        timestamps = [int(row[0]) for row in rows]
        # Non-decreasing, not strictly: one socket read can carry a BTC trade
        # and a SOL image, which share its receive time.
        self.assertEqual(timestamps, sorted(timestamps))
        self.assertEqual(len(set(timestamps)), len(timestamps) - 1)

        clock_rows = 0
        for row in rows[1:]:
            ts = row[0]
            clock_rows += row[COL_CLOCK_SAMPLER] == "1"
            bp, ap = number(row, SOL_BP), number(row, SOL_AP)
            self.assertTrue(55.0 < bp < ap < 57.0, (ts, bp, ap))
            self.assertGreater(number(row, SOL_BQ), 0.0, ts)
            self.assertGreater(number(row, SOL_AQ), 0.0, ts)
            self.assertAlmostEqual(number(row, SOL_MID), (bp + ap) / 2, places=9, msg=ts)
            self.assertAlmostEqual(number(row, SOL_SPREAD), ap - bp, places=9, msg=ts)
            # One tick (0.01) or more.
            self.assertGreaterEqual(number(row, SOL_SPREAD), 0.01 - 1e-9, ts)
            self.assertTrue(bp < number(row, SOL_MICRO) < ap, ts)
            if value(row, BTC_BP) == "":
                # SOL's first image came 0.14 s before BTC's.
                self.assertEqual(row, rows[1])
                continue
            btc_bp, btc_ap = number(row, BTC_BP), number(row, BTC_AP)
            self.assertTrue(44_000 < btc_bp < btc_ap < 46_000, (ts, btc_bp, btc_ap))
        self.assertEqual(clock_rows, 202)

    def test_03_depth_walks_and_insufficient_depth(self) -> None:
        _, rows = read_rows()
        for row in rows[1:]:
            ts = row[0]
            bp, ap = number(row, SOL_BP), number(row, SOL_AP)
            bid_1k, bid_100k = number(row, SOL_BID_1K), number(row, SOL_BID_100K)
            ask_1k, ask_100k = number(row, SOL_ASK_1K), number(row, SOL_ASK_100K)
            # Bigger sizes never get better prices, and $100k walks past the
            # touch on both sides.
            self.assertLessEqual(bid_1k, bp, ts)
            self.assertLess(bid_100k, bid_1k, ts)
            self.assertGreaterEqual(ask_1k, ap, ts)
            self.assertGreater(ask_100k, ask_1k, ts)
            # $100M is more than the whole bid side: invalid, not clamped.
            self.assertEqual(value(row, SOL_BID_100M), "", ts)

    def test_04_trades_carry_the_aggressor_side_and_base_size(self) -> None:
        _, rows = read_rows()
        sol_trades = btc_trades = 0
        for row in rows:
            ts = row[0]
            if row[COL_SOL_TRADE_SAMPLER] == "1":
                sol_trades += 1
                side = number(row, SOL_SIDE)
                quantity = number(row, SOL_QTY)
                price = number(row, SOL_TRADE_PX)
                self.assertIn(side, (1.0, -1.0), ts)
                self.assertAlmostEqual(number(row, SOL_SIGNED_QTY), side * quantity, places=12)
                # Whole base lots of 0.01 SOL.
                self.assertAlmostEqual(quantity * 100, round(quantity * 100), places=9)
                # The taker's side: a buy at or near the ask, a sell at or
                # near the bid of the book at the end of its packet.
                mid = number(row, SOL_MID)
                self.assertTrue(price >= mid if side > 0 else price <= mid, ts)
            else:
                for signal in (SOL_SIGNED_QTY, SOL_QTY, SOL_SIDE, SOL_TRADE_PX):
                    self.assertEqual(value(row, signal), "0", (ts, signal))
            if row[COL_BTC_TRADE_SAMPLER] == "1":
                btc_trades += 1
                signed = number(row, BTC_SIGNED_QTY)
                price = number(row, BTC_TRADE_PX)
                self.assertAlmostEqual(abs(signed), 0.0001, places=12)
                mid = (number(row, BTC_BP) + number(row, BTC_AP)) / 2
                self.assertTrue(price >= mid if signed > 0 else price <= mid, ts)
            else:
                self.assertEqual(value(row, BTC_SIGNED_QTY), "0", ts)
        # Two buys and two sells on SOL; three sells and one buy on BTC.
        self.assertEqual((sol_trades, btc_trades), (4, 4))
        sol_signed = [number(row, SOL_SIGNED_QTY) for row in rows if row[COL_SOL_TRADE_SAMPLER] == "1"]
        self.assertEqual(sol_signed, [0.04, 0.06, -0.08, -0.05])

    def test_05_packet_and_update_counters_advance(self) -> None:
        _, rows = read_rows()
        for packets, updates in ((SOL_PACKETS, SOL_UPDATES), (BTC_PACKETS, BTC_UPDATES)):
            packet_counts = [int(number(row, packets)) for row in rows]
            update_counts = [int(number(row, updates)) for row in rows]
            self.assertEqual(packet_counts, sorted(packet_counts))
            self.assertEqual(update_counts, sorted(update_counts))
            self.assertTrue(all(u >= p for p, u in zip(packet_counts, update_counts)))
        last = rows[-1]
        # Every SOL packet is a lone image or trade (237 = 233 + 4); two BTC
        # packets held a trade and an image from the same socket read.
        self.assertEqual((int(number(last, SOL_PACKETS)), int(number(last, SOL_UPDATES))), (237, 237))
        self.assertEqual((int(number(last, BTC_PACKETS)), int(number(last, BTC_UPDATES))), (341, 343))
        # The SOL book sampler fires on all 237 SOL packets: the 233 images,
        # and the 4 trades too, whose size the Feed takes off the book at once
        # (Phoenix trades lead the book), a book change of its own.
        self.assertEqual(sum(row[COL_BOOK_SAMPLER] == "1" for row in rows), 237)
        trade_rows = [row for row in rows if row[COL_SOL_TRADE_SAMPLER] == "1"]
        self.assertTrue(all(row[COL_BOOK_SAMPLER] == "1" for row in trade_rows))

    def test_06_recording_catalogs_from_its_segment_header(self) -> None:
        for market_dir, instrument in (("SOLUSDCP", SOL), ("BTCUSDCP", BTC)):
            segment = next((MARKET_DATA_ROOT / "phoenix" / "events" / market_dir).rglob("*.avro"))
            key, stream = classify_partition(("phoenix", "events", market_dir), segment_path=segment)
            self.assertEqual(key.instrument_id, instrument)
            self.assertEqual(stream, "events")


if __name__ == "__main__":
    unittest.main()
