# Corrected readers on the 24-hour Phoenix archive

The offline re-read changed which payments appear in the profit and loss
(P&L) export. **The 400 retained rows match the original rows inside the
requested window.** Funding classifications and mark comparisons were unchanged.

## What was compared

The [mainnet report](./phoenix-24h.md) covers the earlier single-connection
release `d837d1be`. The analysis compared the pre-fix and corrected readers
on the same archived files, using finalized segments and the saved funding
overview. All 4,851 files matched the original manifest. The corrected
tools ran offline. Monte's current dual-connection implementation still
needs its own live validation.

The [original output hashes](./evidence/reader-output-hashes.csv) match
byte for byte between the two readers for the funding and mark checks,
including both JSON and text. They also match for the funding exports and
their summaries. These hashes identify the original outputs. The separate
[publication checksums](./SHA256SUMS) cover the sanitized evidence here.

| Check | Before and after |
| --- | --- |
| 23 complete UTC hours per market | 324 observed settlements, 44 confirmed zeros, 0 unknown. All 368 amounts matched Phoenix. |
| Including both partial hours | 339 observed, 45 confirmed zeros, 16 unknown |
| Marks across 16 markets | 1,368,351 comparisons, 1,363,633 exact matches, 3,107 leads, 156 lags, 869 intermediate, 586 unexplained. All 16 markets passed. |

All 64 [funding segment gaps](./evidence/funding-holes.csv) occurred at
the four restarts. Each following socket seed already marked a broken
chain. None of those gaps ended in the minute before an hour. Restricting
the nearby book images to the selected run did not change the mark
classifications on this recording. The [hourly data](./evidence/hours-24h.csv)
contains amounts per base unit. Funding rates were not fetched separately.

## Missing-file control

On a separate AVAX archive copy, the analyst removed four 15-minute
segments spanning 14:45–15:15 and 15:45–16:15 UTC on December 23.
Equal counters survived on either side. The original reader claimed a
confirmed zero at 15:00. The corrected reader reported
[`unknown:InsideGap`](./evidence/avax-control.txt) and excluded the
amount from comparison. Phoenix reported zero, but the remaining files
could not prove it. One of 23 hourly classifications changed.

## Payment window

The [synthetic input](./evidence/synthetic-positions.csv) starts with
10 base lots long per market on December 23 at 00:00 UTC. SOL switches
to 10 lots short at 18:20 and BTC goes flat on December 24 at 03:10.
The input covers two days. Its positions are illustrative. No account
activity or order execution was measured.

The export covers hour starts from December 23 12:00 UTC through December
24 12:00 UTC, with the 13:00 boundary excluded. This includes the partial
first and last hours. The original export included 49 rows per market.
Applying the window after computing eligible positions keeps 25 per market.

| Knowledge at query time | Rows before → after | Incomplete before → after | Known P&L before and after |
| --- | ---: | ---: | ---: |
| Final | 784 → 400 | 389 → 16 | −0.060070 USDC |
| 90 seconds after each hour | 784 → 400 | 434 → 61 | −0.060070 USDC |

All 16 remaining incomplete final hours are the partial starting hour,
one per market. At 90 seconds the reader still lacked proof for 45 zero
hours. On this recording the confirming seed could arrive about 15 minutes
later. The [payment comparison](./evidence/payment-windows.csv) checks the
printed total against complete rows per market. The [12-hour analysis](./phoenix-12h-corrected.md)
shows a case where excluding later payments also changes the total.

## Reproducing the comparisons

From the directory containing this report, run the following offline checks.

```sh
sha256sum -c SHA256SUMS
python3 evidence/verify.py
```

[verify.py](./evidence/verify.py) checks the published tables, including
the [market totals](./evidence/markets-24h.csv), [mark classes](./evidence/marks.csv),
[replay samples](./evidence/replay.csv) and [depth exceptions](./evidence/depth-cut.csv).
It compares recorded output hashes. The raw archives, logs and original
per-row checker outputs are outside the public evidence. These checks
cannot recreate the live run or independently regenerate those original
hashes.

For analysts with the original reader exports, the following command
recomputes the per-market payment comparison and checks each retained row
and each printed total. Use 12 for either 12-hour input.

```sh
python3 evidence/compare_exports.py BEFORE_DIR AFTER_DIR 24
```

[compare_exports.py](./evidence/compare_exports.py) expects `pnl-final.csv`,
`pnl-90s.csv`, `asof-final.err.txt` and `asof-90s.err.txt` in each directory.
The original export modes were `--final` and `--as-of-each-hour +90s`.
Use the same synthetic positions for both runs. These historical
measurements do not test remote uploads, operator jobs or settlement
on an individual account.
