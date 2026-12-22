"""Phoenix Perpetuals (PHOENIX) ETH signal sampling on live recorded data.

A read-only run of `phoenix_recorder` against Phoenix mainnet on
2026-12-19, ETH alone, from 05:11:31 UTC to the 05:15:00 segment rotation:
whole-book `l2Book` images, about three every two seconds, and taker
trades. Covers the top of book, midpoint and spread on ETH's 0.1 tick,
depth walks with insufficient depth, Microprice, trade attributes in whole
0.001 ETH lots with the aggressor's sign, packet and update counters, and
the recording's catalog entry from its segment header."""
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
FIXTURE = REPO / "tests" / "fixtures" / "phoenix_perp_eth_2026-12-19_051131_051500.csv"

ETH = "PHOENIX.ETHUSDCP"
# The checked-in segment's window.
START_NS = 1_797_657_091_636_046_652
END_NS = 1_797_657_300_000_000_000

BP = BookField(ETH, "bid", "price", 0)
BQ = BookField(ETH, "bid", "quantity", 0)
AQ = BookField(ETH, "ask", "quantity", 0)
AP = BookField(ETH, "ask", "price", 0)
MID = Midpoint(ETH)
SPREAD = Expression("s1 - s0", [BP, AP])
MICRO = Microprice(ETH, exclude_own_orders=True)
BID_10K = PriceForNotional(ETH, 10_000, "bid")
BID_250K = PriceForNotional(ETH, 250_000, "bid")
ASK_10K = PriceForNotional(ETH, 10_000, "ask")
ASK_250K = PriceForNotional(ETH, 250_000, "ask")
# More than the whole book on either side.
BID_1B = PriceForNotional(ETH, 1_000_000_000, "bid")
SIGNED_QTY = TradeAttrImpulse(ETH, "signed_quantity")
QTY = TradeAttrImpulse(ETH, "quantity")
SIDE = TradeAttrImpulse(ETH, "side")
TRADE_PX = TradeAttrImpulse(ETH, "price")
PACKETS = MarketDataCounter(ETH, "packets")
UPDATES = MarketDataCounter(ETH, "updates")

SIGNALS = [
    BP,
    BQ,
    AQ,
    AP,
    MID,
    SPREAD,
    MICRO,
    BID_10K,
    BID_250K,
    ASK_10K,
    ASK_250K,
    BID_1B,
    SIGNED_QTY,
    QTY,
    SIDE,
    TRADE_PX,
    PACKETS,
    UPDATES,
]

# Positional columns: timestamp, three samplers, then SIGNALS in order.
COL_BOOK_SAMPLER = 1
COL_TRADE_SAMPLER = 2
COL_CLOCK_SAMPLER = 3
COL = {id(signal): 4 + index for index, signal in enumerate(SIGNALS)}


def sampling_spec(output_path: Path) -> SignalSamplingSpec:
    return SignalSamplingSpec(
        signals=SIGNALS,
        output_signals=SIGNALS,
        samplers=[
            BookSampler(instrument=ETH),
            TradeSampler(instrument=ETH),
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


class PhoenixEthSignalSamplingTests(unittest.TestCase):
    def test_01_live_eth_sampling_is_deterministic_and_fixed(self) -> None:
        with TemporaryDirectory() as tmp:
            first = sample(Path(tmp) / "run1.csv")
            second = sample(Path(tmp) / "run2.csv")
        # Replay must be byte-for-byte deterministic.
        self.assertEqual(first, second)
        assert_matches_fixture(self, first, FIXTURE, min_rows=200)

    def test_02_books_midpoint_spread_and_microprice(self) -> None:
        header, rows = read_rows()
        self.assertEqual(len(header), 4 + len(SIGNALS))
        self.assertEqual(len(rows), 516)
        # The first clock sample comes before the first image: every book
        # signal is invalid (empty), not a plausible-looking zero.
        self.assertEqual(rows[0][COL_CLOCK_SAMPLER], "1")
        for signal in (BP, AP, MID, SPREAD, MICRO, BID_10K):
            self.assertEqual(value(rows[0], signal), "", signal)

        timestamps = [int(row[0]) for row in rows]
        self.assertEqual(timestamps, sorted(set(timestamps)))

        clock_rows = 0
        for row in rows[1:]:
            ts = row[0]
            clock_rows += row[COL_CLOCK_SAMPLER] == "1"
            bp, ap = number(row, BP), number(row, AP)
            self.assertTrue(1_500.0 < bp < ap < 1_600.0, (ts, bp, ap))
            self.assertGreater(number(row, BQ), 0.0, ts)
            self.assertGreater(number(row, AQ), 0.0, ts)
            self.assertAlmostEqual(number(row, MID), (bp + ap) / 2, places=9, msg=ts)
            spread = number(row, SPREAD)
            self.assertAlmostEqual(spread, ap - bp, places=9, msg=ts)
            # Whole ticks of 0.1, one or more.
            self.assertGreaterEqual(spread, 0.1 - 1e-9, ts)
            self.assertAlmostEqual(spread * 10, round(spread * 10), places=6, msg=ts)
            self.assertTrue(bp < number(row, MICRO) < ap, ts)
        self.assertEqual(clock_rows, 207)

    def test_03_depth_walks_and_insufficient_depth(self) -> None:
        _, rows = read_rows()
        for row in rows[1:]:
            ts = row[0]
            bp, ap = number(row, BP), number(row, AP)
            bid_10k, bid_250k = number(row, BID_10K), number(row, BID_250K)
            ask_10k, ask_250k = number(row, ASK_10K), number(row, ASK_250K)
            # Bigger sizes never get better prices, and $250k walks past
            # the $10k price on both sides.
            self.assertLessEqual(bid_10k, bp, ts)
            self.assertLess(bid_250k, bid_10k, ts)
            self.assertGreaterEqual(ask_10k, ap, ts)
            self.assertGreater(ask_250k, ask_10k, ts)
            # $1B is more than the whole bid side: invalid, not clamped.
            self.assertEqual(value(row, BID_1B), "", ts)

    def test_04_trades_carry_the_aggressor_side_and_base_size(self) -> None:
        _, rows = read_rows()
        trades = []
        for row in rows:
            ts = row[0]
            if row[COL_TRADE_SAMPLER] != "1":
                for signal in (SIGNED_QTY, QTY, SIDE, TRADE_PX):
                    self.assertEqual(value(row, signal), "0", (ts, signal))
                continue
            side = number(row, SIDE)
            quantity = number(row, QTY)
            price = number(row, TRADE_PX)
            self.assertIn(side, (1.0, -1.0), ts)
            self.assertAlmostEqual(number(row, SIGNED_QTY), side * quantity, places=12)
            # Whole base lots of 0.001 ETH.
            self.assertAlmostEqual(quantity * 1_000, round(quantity * 1_000), places=6)
            # The book at the end of the trade's packet: no buy below its
            # best bid, no sell above its best ask.
            if side > 0:
                self.assertGreaterEqual(price, number(row, BP), ts)
            else:
                self.assertLessEqual(price, number(row, AP), ts)
            trades.append((number(row, SIGNED_QTY), price))
        self.assertEqual(
            [signed for signed, _ in trades],
            [0.003, -4.624, -1.275, 4.624, 0.255, 0.255, 0.765, 0.002, -0.003, -0.002],
        )
        # A trade's price is the VWAP of its fills: one of the ten, 0.765
        # ETH at 1549.5333..., prints between ticks.
        off_grid = [price for _, price in trades if abs(price * 10 - round(price * 10)) > 1e-6]
        self.assertEqual(len(off_grid), 1)
        self.assertAlmostEqual(off_grid[0], 1549.5333333333333, places=9)

    def test_05_packet_and_update_counters_advance(self) -> None:
        _, rows = read_rows()
        packet_counts = [int(number(row, PACKETS)) for row in rows]
        update_counts = [int(number(row, UPDATES)) for row in rows]
        self.assertEqual(packet_counts, sorted(packet_counts))
        self.assertEqual(update_counts, sorted(update_counts))
        self.assertTrue(all(u >= p for p, u in zip(packet_counts, update_counts)))
        # 299 images and 10 trades in 308 packets: one socket read held two
        # of them.
        self.assertEqual((packet_counts[-1], update_counts[-1]), (308, 309))
        # The book sampler fires on 306 packets: every image, and each
        # trade whose size the Feed takes off a resting level of the book
        # (Phoenix trades lead the book). It does not fire on the trade
        # priced between ticks, nor on the sell at 1552.4 where the book
        # held no bid level.
        self.assertEqual(sum(row[COL_BOOK_SAMPLER] == "1" for row in rows), 306)
        quiet = [
            number(row, TRADE_PX)
            for row in rows
            if row[COL_TRADE_SAMPLER] == "1" and row[COL_BOOK_SAMPLER] == "0"
        ]
        self.assertEqual(len(quiet), 2)
        self.assertAlmostEqual(quiet[0], 1549.5333333333333, places=9)
        self.assertEqual(quiet[1], 1552.4)

    def test_06_recording_catalogs_from_its_segment_header(self) -> None:
        segment = next((MARKET_DATA_ROOT / "phoenix" / "events" / "ETHUSDCP").rglob("*.avro"))
        key, stream = classify_partition(("phoenix", "events", "ETHUSDCP"), segment_path=segment)
        self.assertEqual(key.instrument_id, ETH)
        self.assertEqual(stream, "events")


if __name__ == "__main__":
    unittest.main()
