# Corrected readers on the first 12 hours

The [original 12-hour report](./phoenix-12h.md) covers December 23, 2026
12:15:34 UTC through December 24 00:15:34 UTC. The recorder was the earlier
single-connection release `d837d1be`. This comparison used saved files and
the funding overview offline. It does not establish mainnet performance
for the public dual-connection recorder.

## Archive inputs

The original working copy was no longer available. The analyst reconstructed
its finalized input from 2,402 files whose hashes matched the report manifest.
The original tools excluded 96 open or stale copies. A second, later copy
contained the same 2,402 files plus 1,682 more through 08:15 UTC on December 24.
The later copy demonstrates how a wider archive can affect a fixed export.

## Funding and marks

- The 176 [complete market-hours](./phoenix-12h-hours.csv) contained
  153 observed payments and 23 confirmed zeros. All matched Phoenix.
  Including the two partial hours gave 167 observed, 23 confirmed zero
  and 18 unknown on the reconstructed input.
- Of 687,088 [mark comparisons](./evidence/marks.csv), 685,975 matched
  exactly. The rest comprised 762 leads, 37 lags, 208 intermediate values
  and 106 unexplained samples. All 16 markets passed.
- Both versions used the correct case-sensitive venue symbol for `kBONK`.
  That issue affected the original interim check and had already been
  fixed before these four corrections. The [reader output hashes](./evidence/reader-output-hashes.csv)
  show unchanged funding and mark outputs between the two offline runs.
  All 32 restart gaps already had a discontinuous seed.

## Exporting only the requested payments

The requested window was December 23 12:00 UTC to December 24 01:00 UTC,
end excluded. The [synthetic positions](./evidence/synthetic-positions.csv)
began before the window. Each export kept the 13 requested hour starts per
market, 208 of 784 rows. Every retained payment matched its original row.

| Input and mode | Incomplete before → after | Known P&L before → after (USDC) |
| --- | ---: | ---: |
| Reconstructed, final | 574 → 18 | −0.032970 → −0.032970 |
| Reconstructed, +90 seconds | 597 → 41 | −0.032970 → −0.032970 |
| Later copy, final | 450 → 16 | −0.051340 → −0.032970 |
| Later copy, +90 seconds | 486 → 41 | −0.051340 → −0.032970 |

The later copy previously included eight hours of payments beyond the
requested end. Excluding them removed −0.018370 USDC from the modeled
total. The [comparison table](./evidence/payment-windows.csv) labels these
inputs `12h` and `12h-later`. No account-level settlement was measured.

See the [24-hour report](./phoenix-24h.md), [missing-file control](./phoenix-24h-corrected.md#missing-file-control)
and [reproduction instructions](./phoenix-24h-corrected.md#reproducing-the-comparisons).
