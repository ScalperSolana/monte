# Phoenix Eternal mainnet recording, 12-hour interim results

Can a recorder detect lost trades and reproduce the [live stream](../../../glossary.md#market-data-recording)
from its archive? An earlier experimental recorder detected two lost trades during
restarts. In a 17-minute sample within the run, replay matched all 10,759 live packets.

These measurements cover an earlier single-connection build only. Its executable
SHA-256 was `f5dca6a6bf1d3493b588a05c3c98c9cd6f322545c55f324345776dca68932e09`.
The current implementation records statistics on a separate connection and
still needs its own end-to-end run. The experiment read public market data
without placing orders or measuring account settlement.

## Recording and replay

From 12:15:34 UTC on December 23, 2026 to 00:15:34 UTC on December 24, the
recorder followed 16 markets. It wrote events, funding and mark prices in
15-minute segments. Funding is a periodic payment between holders of opposing
positions. The mark price is the venue's reference price for valuing a position.

- By recorder receive time, the archive held 455,095 order book images,
  17,547 taker trades and 687,984 mark observations. Each taker trade grouped
  one or more executions, giving 18,183 fills. Trade sequence numbers showed
  no duplicates or unexplained gaps within each market's recorded range.
- From 13:00 to 13:17 UTC on December 23, the comparison paired live packets
  from the NATS messaging system with replay packets in order per market.
  All 16 markets contributed. Neither side had unmatched packets. The checker
  correctly rejected an empty interval and an archive with XRP omitted.

## Per-market evidence

The last column counts matched live and replay packets in the 17-minute sample.
All other columns cover the full 12-hour window.

| Market | Book images | Taker orders | Fills | Mark rows | Matched packets |
| --- | ---: | ---: | ---: | ---: | ---: |
| AVAX | 9921 | 849 | 849 | 43003 | 211 |
| BNB | 12671 | 842 | 842 | 43003 | 287 |
| BTC | 73940 | 2136 | 2275 | 42735 | 1774 |
| DOGE | 16582 | 846 | 846 | 43003 | 404 |
| ETH | 56260 | 1189 | 1253 | 43017 | 1312 |
| GOLD | 7671 | 851 | 851 | 43007 | 231 |
| GOOGL | 12594 | 923 | 930 | 43002 | 220 |
| HYPE | 71430 | 1406 | 1443 | 43009 | 1851 |
| LINK | 13143 | 854 | 854 | 43006 | 318 |
| ORCA | 7463 | 838 | 854 | 43028 | 160 |
| SOL | 52663 | 1948 | 2207 | 43076 | 1224 |
| SPCX | 42792 | 1107 | 1215 | 43016 | 837 |
| SUI | 15486 | 870 | 870 | 43020 | 356 |
| XRP | 3684 | 863 | 864 | 43015 | 117 |
| ZEC | 52027 | 1192 | 1197 | 43028 | 1327 |
| kBONK | 6768 | 833 | 833 | 43016 | 130 |

The [hourly evidence](./phoenix-12h-hours.csv) pairs each complete venue hour with
its candle and funding overview. Compare each recorded column with its venue
counterpart, grouping by the case-sensitive venue symbol and UTC interval start.
The experimental recorder retained exact fill counts and lots. Monte’s current
live event records contain aggregate trade price and size, so these exact
fill comparisons cannot be reproduced from those records alone.

## Hourly reconciliation

Grouping trades by venue timestamp gave 11 complete hours per market after
excluding the two partial hours. In **174 of 176 market-hours**, fill count
and traded amounts in both currencies matched Phoenix's hourly summary
(candle) in integer units called lots. Recorded prices fell within the
candle's range. Each exception coincided with a gap the recorder declared
after restarting.

| Hour starting December 23 UTC | Event | Archive gap | Market | Recorded / venue fills |
| --- | --- | ---: | --- | ---: |
| 13:00 | Unexpected disconnect | 1.332 s | XRP | 71 / 72 |
| 18:00 | Forced WebSocket reset | 1.173 s | HYPE | 188 / 189 |

The recorder continued writing during a ten-minute NATS outage. Live subscribers
missed messages, but all 16 markets reconciled for that hour. Suppressing BTC
statistics for five minutes left a 300.995-second gap between BTC marks.

## Funding and limits

The original funding and mark checks failed on `kBONK` because they expected
the uppercase market directory spelling. The funding checker matched 165 market-hours
directly. An independent comparison of the hourly results with Phoenix's saved
funding overview used the exact venue symbol and interval start, comparing
decimal amounts per unit. All 176 market-hours matched, including 153 nonzero and 23
confirmed zero amounts. This comparison excludes partial hours and does not
establish equality of settlement marks.

This interim report preserves the first 12 hours. The [corrected offline
analysis](./phoenix-12h-corrected.md) explains the effect of the export
window and the original symbol-case issue. The [24-hour report](./phoenix-24h.md)
adds four replay samples and describes the outstanding depth comparisons,
remote readback and validation of the two-connection recorder. The original
recordings remain outside this repository.
