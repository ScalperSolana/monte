# Phoenix Perpetuals (PHOENIX) Verification

What has been checked for the Phoenix Perpetuals recorder, per behaviour and per market, and how to run each check again. The feed itself is described in [Phoenix Perpetuals market data](./phoenix.md).

These results describe the builds used on the dates shown. The December 19–20 runs predate the mark archive, expanded market coverage and subsequent integration with Monte.

Each check rests on one of three kinds of evidence:

| Evidence | What it is | What it proves |
| --- | --- | --- |
| **Raw WebSocket fixture** | Frames captured from `wss://perp-api.phoenix.trade/v1/ws` and REST answers from `https://perp-api.phoenix.trade`, checked in byte for byte | The parser reads what Phoenix really sends: frame shapes, number text, lots and ticks, acks and error frames |
| **Archived recording fixture** | Segments that `phoenix_recorder` wrote during a live run, checked in under `tests/fixtures/market_data/phoenix/` | Replay, size rules, the catalog and signal sampling work on real recorder output, and give the same result every time (golden CSVs) |
| **Live run** | The recorder, or a capture, ran against Phoenix mainnet. Its output was checked against Phoenix's own REST answers or against replay, sometimes afterwards | The whole path works on real traffic over real time: socket, segments, the live NATS stream, and funding boundaries |

A **test only** check runs on synthetic input. Some of these tests feed edited copies of captured frames, or a fake socket and NATS server. A test only check shows that the code does what it says, not that Phoenix behaves the way the test assumes.

The live runs on 18 December 2026 used earlier builds of this recorder. R9, on 19 December, ran the recorder for ETH alone and with no NATS. R10, the [end-to-end run](#end-to-end-run-19-december) on 19 December, ran on all four markets with its own NATS server.

## Live Runs

All times UTC, December 2026. "Development machine" means a workstation outside any datacenter. "US datacenter host" is the host described in [Clock and latency](./phoenix.md#clock-and-latency).

| Run | When | Duration | Host | Markets | NATS | What was checked |
| --- | --- | --- | --- | --- | --- | --- |
| **R1** | 18 Dec 04:26–04:56 | 30 min | Development machine | SOL, BTC, ETH, ORCA | None (a raw capture, not the recorder) | Frame shapes and book options, 7,543 images, 210 trades, 5 reconnects. Source of most of `messages.jsonl` |
| **R1k** | 18 Dec 06:55 | One frame each | Development machine | kBONK | None (raw capture) | Ack, image and trade with `baseLotsDecimals` -2. Part of `messages.jsonl` |
| **R2** | 18 Dec 07:11–07:31 | 20 min | Development machine | SOL, BTC, ETH, ORCA | Off | Replay of every segment. First segment (07:11:36–07:15:00) checked in for SOL and BTC |
| **R3** | 18 Dec 08:35:26–10:05:26 | 90 min | Development machine | SOL, BTC, ETH, ORCA | Off | Replay of every segment: books, trades, seeding, silences, receive minus venue time. Stopped with SIGTERM |
| **F0900** | 18 Dec 08:59:54–09:00:04 | 10 s of frames | Development machine | SOL, BTC, ETH | None (raw capture) | `marketStatsV2` frames and REST answers around the 09:00 step. Checked in as the 09:00 funding fixture |
| **R4** | 18 Dec 10:31:08–11:20:04 | 49 min | Development machine | SOL, BTC, ETH, ORCA | Off | 11:00 funding step against Phoenix's settled hour, settlement mark and `/rates`. Then a SIGKILL check |
| **R5** | 18 Dec 11:33:33–12:03:25 | 30 min | Development machine | SOL, BTC, ETH, ORCA | Off | 12:00 funding step, same checks as R4 |
| **R6** | 18 Dec, 2 min from about 11:45 | 2 min | US datacenter host | SOL, BTC, ETH, ORCA | Real `nats-server` on the host | 529 market envelopes, live stream against replay |
| **R7** | 18 Dec from 11:49:51, still running on 19 Dec | Continuous, restarted by its service after each socket reset | US datacenter host | SOL, BTC, ETH, ORCA | Real `nats-server` on the host | Live stream against replay, 12:15–12:30. NATS and receive delays. Funding 12:00–18:00 against `/v1/funding/overview`. Two restarts in the middle of an hour |
| **R8** | 18 Dec 19:17:01–20:04:08 | 47 min | Development machine | SOL, BTC, ETH, ORCA | Off | 20:00 funding against the overview. Exit counters, warnings, start-up anchor spacing |
| **F0500** | 19 Dec 04:57:30–05:03 | 5.5 min | Development machine | ETH | None (raw capture) | ETH `marketStatsV2` frames and REST answers around the 05:00 step. Checked in as the ETH funding fixture |
| **R9** | 19 Dec from 05:11:31 | First segment, to 05:15:00 | Development machine | ETH | Off | ETH alone. Market key check, books and trades. First segment checked in |
| **R10** | 19 Dec 07:13:00–08:46:00 | 93 min | US datacenter host | SOL, BTC, ETH, ORCA | Its own `nats-server` | Current code end to end: live stream against replay in two windows, a 57-minute NATS outage and reconnect, two restarts around the 08:00 step, 08:00 funding against the overview. See [End-to-end run](#end-to-end-run-19-december) |
| **S1** | 19 Dec 22:40:18–22:58:40 | 18 min | Development machine | SOL, BTC, ETH, ORCA | A local stand-in that saves envelopes | Two recorders at once on the same traffic, one with throttled storage; spool on, 900-second segments. See [Storage throttling](#storage-throttling) and [Remote uploads](#remote-uploads) |
| **S2** | 20 Dec 09:02:42–09:07:49 | 5 min, then SIGINT | Development machine | SOL, BTC, ETH, ORCA | A local stand-in that saves envelopes | The storage throttle again, on the code with the timed flush, the parallel close and the one-write spool event: stop time and the last segments' names. A debug build. See [Storage throttling](#storage-throttling) |
| **K1** | 20 Dec 09:11:43–09:15:08 | 3 min, SIGKILL, then a 20 s restart | Development machine | SOL, BTC, ETH, ORCA | A local stand-in that saves envelopes | Rows a SIGKILL loses with the timed flush, against every envelope the killed run published. The same debug build |
| **C0958**, **C1622** | 21 Dec 09:57–10:07 and 16:22–16:32 | 10 min each | Development machine | SPCX, GOOGL, GOLD, SOL | None (raw captures) | `marketStatsV2` cadence with US markets closed and open: how often the mark, its slot, the oracle and the open interest change. The first 20 frames of C0958 are the mark fixture |
| **M1** | 21 Dec 16:47:22–16:57:26 | 10 min | Development machine | SOL, BTC, ETH | Off | The mark stream on 300-second segments: rows, rotation, sizes, `midPrice` against the book. See [Mark price](#mark-price) |

## Coverage per Market

| | SOL | BTC | ETH | ORCA | kBONK |
| --- | --- | --- | --- | --- | --- |
| **Raw WebSocket fixture** ([messages.jsonl](../../../tests/fixtures/phoenix/messages.jsonl)) | Yes: acks, 2 images, 3 `trades` messages (R1) | Yes: acks, 2 images, 5 `trades` messages (R1) | Yes: acks, 2 images, 1 `trades` message (R1) | Yes: acks, 2 images, 2 `trades` messages (R1) | Yes: ack, 1 image, 1 trade (R1k) |
| **REST market list fixture** ([phoenix_exchange_markets.json](../../../crates/venues/src/testdata/phoenix_exchange_markets.json), 125 markets, 18 Dec 05:21) | Yes | Yes | Yes | Yes, also verbatim in [phoenix_exchange_markets_verbatim.json](../../../crates/venues/src/testdata/phoenix_exchange_markets_verbatim.json) | Yes |
| **Archived recording fixture** | Yes: 18 Dec 07:11:36–07:15:00, 233 images, 4 trades (R2) | Yes: same window, 340 images, 4 trades (R2) | Yes: 19 Dec 05:11:31–05:15:00, 299 images, 10 trades (R9) | No | No |
| **Golden signal-sampling CSV** | Yes: [phoenix_perp_sol_btc_2026-12-18_071136_071500.csv](../../../tests/fixtures/phoenix_perp_sol_btc_2026-12-18_071136_071500.csv) (444 rows, shared with BTC) | Yes: same file | Yes: [phoenix_perp_eth_2026-12-19_051131_051500.csv](../../../tests/fixtures/phoenix_perp_eth_2026-12-19_051131_051500.csv) (516 rows) | No | No |
| **Funding fixture** (`tests/fixtures/phoenix/funding/`) | 18 Dec 09:00: frames, market views before and after, settled hour | 18 Dec 09:00: frames, market views, settled hour | 18 Dec 09:00: frames and settled hour, no market view. 19 Dec 05:00: frames, market views, settled hour | 18 Dec 19:00: one recorded funding segment (R7) and the overview's settled hour, no `/rates` | No |
| **Recorded live** | R2–R8, R10 | R2–R8, R10 | R2–R8, R9 alone, R10 | R2–R8, R10 | No (capture only) |
| **Live funding checked against Phoenix** | 10 market-hours: 11:00 and 12:00 with mark and `/rates` (R4, R5), 12:00–18:00 (R7), 20:00 (R8) | 10 market-hours, same hours | 10 market-hours, same hours | 10 market-hours, same hours, including an hour with no step (16:00, which the overview settled at 0) and negative steps (18:00: -7, 20:00: -2) | No |

The 12:00 hour of 18 December was checked twice, once by R5 and once by R7. That makes 9 distinct hours per market.

Gaps in the fixtures:

- **ORCA** has no archived book recording or golden CSV. Its fixture coverage is the raw frames, its REST market entry and one recorded funding segment with a negative step (19:00 on 18 Dec, from R7). Everything else about ORCA comes from live runs: thin-book silences, coarse funding, the zero hour and the other negative steps.
- **ETH's recording** is read by the Python ETH sampling test and by `checked_in_recordings_give_their_markets_rules`. The Rust replay tests (`the_checked_in_recording_replays_whole_books_and_aggressor_trades`, `the_checked_in_trades_reconcile_with_their_lots`, `replay_from_between_images_starts_at_the_image_before`) read SOL and BTC only.
- **kBONK** is covered only by its one raw image and trade, and by unit tests. It has not been recorded for any length of time.

## Coverage per Behaviour

How to read the reproduce column:

- A bare test name is a Rust test. Run it with `cargo test -p monte-market-data --lib <name>`, or with `-p monte-venues` for tests in `crates/venues/src/phoenix_tests.rs`.
- Python tests run as `PYTHONPATH=src python3 -m unittest <module>`. The two sampling tests build `signal_sampling` themselves.
- "Not in repo" means the live check used a tool that is not checked in. The column then describes the procedure.

### Parsing

| Behaviour | Live verified | Fixture | Test only | How to reproduce |
| --- | --- | --- | --- | --- |
| Book images parse into valid books on the market's grid | R1: no image crossed, locked, unsorted or off the grid in 7,543. R3: 0 crossed, locked, disordered, empty or zero-quantity in 23,185 images | Every captured image, all five markets | Off-grid, zero, negative, unsorted and duplicate levels are errors | `captured_frames_parse_into_valid_books_and_trades`, `book_levels_off_the_grid_or_out_of_order_are_errors` |
| Levels read as their number text (the `f64` any JSON reader gives) | Live envelopes equal replay to the bit (R6, R7) | Every captured level | | `captured_levels_read_as_their_text`, `live_envelopes_carry_the_archived_floats_exactly` |
| Trades: lots, side, builder fee, price from `quoteLotsFilled / baseLotsFilled` | R3: price × size equals `quoteLots / 10^6` within 2.2e-16 on all 572 trades | Captured trades, including `numFills` 2 and a builder fee. Archived trades reconcile with their lots (SOL, BTC) | | `trades_keep_their_lots_side_and_builder_fee`, `the_checked_in_trades_reconcile_with_their_lots` |
| Negative `baseLotsDecimals` (kBONK, 100 kBONK per lot) | Captured once (R1k), not recorded | kBONK image and trade | Size rule `size_units` 0.01 | `negative_lot_decimals_read_from_a_live_kbonk_image_and_trade`, `a_phoenix_definition_gives_its_base_lot` |
| Trade prices whose ratio passes 2^53 | Never seen | | Correctly rounded long division: ties to even, and a kBONK trade worth about $19M | `large_ratios_round_correctly`, `decimals_parse_exactly`, `scaling_keeps_whole_numbers_only` |
| Crossed image becomes an empty book; locked image kept | None seen live (R1, R3) | | Yes | `a_crossed_image_is_flagged_and_a_locked_one_kept` |
| `bypassExecutionBand` checked before the levels, in both parsers: absent, `null` or `false` permitted; `true` or a malformed flag stops the recorder, even beside a three-element level | Absent from every captured frame (R1) | | Yes: every flag value with readable and unreadable levels, keys in order and reordered, with and without `slotIndex`; a bypassing image with a three-element level stops the recorder and is never recorded as an empty book | `the_band_flag_is_read_before_the_levels`, `a_three_element_level_cannot_hide_a_bypassing_image` |
| `slotIndex` present, `0`, absent or `null` all read; a present index that is not an unsigned integer is an error | Present on every captured image (R1: 9 in the fixture) and every recorded row (R3: 23,185 images) | | Yes, through the fast, routed and bad-level parsers | `a_book_index_may_be_present_zero_absent_or_null` |
| Integers as JSON numbers or strings; routing by channel | | | Yes | `integers_may_be_numbers_or_strings`, `frames_route_on_their_channel_and_refuse_the_rest` |
| Avro schema and round trip | R2 and R3 segments replay | Archived fixtures | A null `slotIndex` row | `the_schema_shares_the_level_events_union`, `rows_round_trip_through_avro`, `funding_rows_round_trip_through_avro` |
| Files from before `slotIndex` became nullable still read | | SOL, BTC and ETH segments (written with an `int` index) read with today's schema give the same rows; their replay tests and golden CSVs are unchanged | | `event_files_from_before_a_nullable_index_still_read` |
| Funding files from before `slot` and `slotIndex` became nullable still read; a null round-trips | | ORCA 19:00 funding segment (R7, a `long` slot and `int` index) read with today's schema gives the same values | A row with a null slot and index | `funding_files_from_before_a_nullable_slot_still_read`, `a_row_without_a_slot_or_index_round_trips` |

### Market list and metadata

| Behaviour | Live verified | Fixture | Test only | How to reproduce |
| --- | --- | --- | --- | --- |
| Naming rule `PHOENIX.<SYMBOL>USDCP`, no two markets share a name | Each run resolved its markets from the live list | All 125 markets listed on 18 Dec | | `markets_are_named_by_the_rule`, `every_listed_market_resolves_to_its_own_name`, `symbols_one_name_would_join_are_refused` |
| Price and size steps from `tickSize` and `baseLotsDecimals`, in integers | Live runs record `price_tick` and `quantity_step` in every header | All 125 markets | | `steps_come_from_tick_size_and_base_lot_decimals`, `every_listed_market_has_exact_steps`, `scaled_decimal_shifts_without_floats` |
| Market key decodes to exactly 32 bytes | R9 only (ETH). Earlier runs predate the check | All 125 listed keys | 31- and 33-byte keys, bad characters, `0x` text | `a_market_key_decodes_to_exactly_32_bytes`, `bad_units_and_keys_are_refused` |
| Paused, closed or delisted market left out, the rest recorded; `postOnly` recorded | Never seen: no recorded market was paused | | Yes | `a_market_that_is_not_trading_is_skipped`, `a_post_only_market_is_recorded`, `a_paused_market_is_left_out_and_the_rest_recorded` |
| Unlisted or misspelled symbol left out with a hint | | | Yes | `an_unlisted_symbol_is_skipped` |
| Unrecorded asset class refused; equities and commodities recorded | | GOLD, SPCX, GOOGL, AAPL and EURUSD entries (verbatim) | | `crypto_equity_and_commodity_markets_are_recorded`, `a_market_of_an_unrecorded_asset_class_is_refused_at_startup`, `quiet_equity_and_commodity_markets_do_not_stop_the_recorder`, `verbatim_markets_parse` |
| Lenient list: only requested entries read; a duplicate resolves to its `active` entry | | | Yes | `the_market_list_is_read_one_requested_entry_at_a_time`, `a_symbol_listed_twice_prefers_its_active_entry` |
| Live API still names SOL, BTC, ETH, ORCA, kBONK as before | Passed against the live API on 19 Dec, 08:2x UTC (development machine) | | | `cargo test -p monte-venues -- --ignored live_api` (calls the live API) |
| Fees 0.5 / 3.5 bps | | Market list fees | | `listed_fees_match_the_default` |
| Execution band in events segment headers (`execution_band` = `filtered`), not in funding headers | | | Yes | `with_a_permitted_flag_a_bad_level_unseeds_only_its_market` |
| Definition in segment headers; catalog reads it | R4: the catalog build over its root cataloged all 32 segments, 0 skipped | Archived headers (SOL, BTC, ETH) | ORCA header | `segments_rotate_on_utc_aligned_windows`, `checked_in_recordings_give_their_markets_rules`, `tests.test_market_data_catalog` (`test_phoenix_markets_resolve_from_the_recorders_header`) |

### Replay, live stream and signal sampling

| Behaviour | Live verified | Fixture | Test only | How to reproduce |
| --- | --- | --- | --- | --- |
| Replay determinism | R2 and R3: every market replayed twice, identical (R3: 23,661 packets) | SOL and BTC replay twice, identical. Golden CSVs byte-identical over two runs | | `the_checked_in_recording_replays_whole_books_and_aggressor_trades`; Python `test_01_*` in both sampling tests |
| Replay across a recorder outage: unseeded where the earlier segment stops; no seed from before a hole; the next recording's first image seeds again; chunked equals whole | R7's 28.4 h (18–19 Dec, from its backup): rotations contiguous, 10 restarts left holes of 0.08–6.8 s, each market's first row after each an image 0.06–0.09 s in, no trade before it. Not replayed under the rule | | Yes: hand-built segments with a 4-minute hole inside the seed lookback and trades after the reconnect before the first image; replay across it and from inside it (at the hole's start, middle and end); chunks of 20–450 s with boundaries at both ends of the hole and inside it; feed validity after each packet; a rotation is no hole; a two-day hole and the newest segment; a market silent for a whole one-second segment window | `replay_across_an_outage_unseeds_at_its_start_and_recovers_on_the_next_image`, `replay_started_inside_an_outage_takes_no_seed_from_before_it`, `a_marked_recording_replays_across_an_outage_alike`, `a_market_silent_for_a_whole_window_replays_unseeded_across_it`, `only_segments_without_a_hole_reach_the_start`, `a_hole_unseeds_where_the_earlier_segment_stops` |
| A run's first trade of a market follows an empty book in its envelope (live and replay) | Never seen needed: no restart had a trade before the first image | | Yes: SOL trade first, BTC image first; same publisher sequence; live equals replay | `a_run_that_begins_with_a_trade_unseeds_the_book_first` |
| Seeding: a replay started between images begins at the image before | R3: 157 of 157 starts per market seeded and equal to the full replay (ORCA's oldest seed 48.4 s back). R2: starts 1 ms and 5 s after each segment boundary | SOL, three starts | | `replay_from_between_images_starts_at_the_image_before` |
| Trades lead the book (image before each trade is older) | R3: all 572 trades. First image at or past the trade 0.35–0.45 s later (median) | | | Not in repo: replay R3's segments and compare each trade's `(slot, slotIndex)` with the images around it. |
| An image older than a trade, received after it, puts the traded size back until the next image (live and replay alike; trades not re-applied) | R3: 110 of 572 trades, undo 0.5 s median, 0.27% of the time, 0.32% of one-second samples. S1's control run: 15 of 98, 0.16% of the time | ETH: 1565155 (older image 117.598 ms later), 1565157 (188.935 ms), 1565158 (same read); book after every event, live equal to replay | | `eth_older_images_after_a_trade_restore_the_book_live_and_in_replay`; `phoenix_trade_alignment` example |
| Prints the images do not explain are flagged, kept with their side and price | R3: 14 of 572 (11 BTC, 2 SOL, 1 ORCA) | ETH: 1565156 and 1565159; SOL and BTC: none | | `prints_the_images_do_not_explain_are_flagged_and_kept_as_sent`; `phoenix_trade_alignment` example |
| Live stream equals replay, real NATS server | R6: 529 packets, 0 mismatches. R7, 12:15–12:30: 3,675 packets, 0 mismatches, 0 live-only, 0 replay-only, contiguous `publisher_sequence`. Keeping venue time in the comparison makes all 3,675 mismatch. R7 and R10's windows re-run with the checked-in check: same counts, and venue time, checked on its own, agrees in every packet. Re-run on 20 Dec, with a market on one side, nothing compared and the kinds of empty book checked: every capture the same counts (see [Live stream against replay](#live-stream-against-replay)) | | | `phoenix_live_parity` example; see [Live stream against replay](#live-stream-against-replay) |
| Live packets equal replay packets, in-process | Every replayed packet of the real segments of R2 (4,862 packets), R4 (13,756) and R8 (13,368) was encoded as a live envelope and read back by the live consumer: 0 mismatches. The tool is not in the repo | | Fake socket and capturing NATS, including stale, crossed and bad-level images and multi-row reads | `live_packets_are_the_packets_replay_builds`, `books_and_trades_are_archived_and_published` |
| NATS and recorder delays | R7, 12:15–12:30: socket read to NATS publish 0.65 ms median, 1.38 ms p99. Subscriber 0.38 ms median after publish | | | `phoenix_live_parity tap`, then `compare` prints both |
| Signal sampling | Replay of R3 (08:50–08:55, SOL and BTC) for profiling only, with no golden | SOL and BTC (444 rows) and ETH (516 rows) golden CSVs | | `PYTHONPATH=src python3 -m unittest tests.test_phoenix_signal_sampling tests.test_phoenix_eth_signal_sampling` |
| Feed source flags (whole images, deep book, trades lead) | | | Yes | `cargo test -p monte-feed --lib phoenix_sends_deep_whole_images_and_its_trades_lead` |
| Simulation refused (no fill model) | | | Yes | `cargo test -p monte-runtime --lib rejects_a_simulator_on_a_venue_it_cannot_queue_on` |

### Funding

| Behaviour | Live verified | Fixture | Test only | How to reproduce |
| --- | --- | --- | --- | --- |
| One `CumulativeStep` per market per hour, equal to Phoenix's settled `fundingAmountPerUnit` | 40 market-hours (39 steps, and one hour with no step that the overview settled at 0), all equal: R4 (11:00), R5 (12:00), R7 (12:00–18:00, 28 market-hours), R8 (20:00) | 09:00 on 18 Dec (SOL, BTC, ETH); 05:00 on 19 Dec (ETH, counter below zero) | | `the_0900_step_is_one_row_per_market_with_the_mark_before_it`, `the_step_is_the_settled_hour`, `the_eth_0500_step_is_one_row_with_the_settled_amount`. Live: not in repo, see below the table |
| Settlement mark equals the overview's `markPrice`; `step / mark` equals `/rates` | R4 and R5, all four markets | 09:00 (SOL, BTC, ETH) | Stale frame (over 5 s) or off-tick mark nulls only the mark | `the_step_is_the_settled_hour`, `a_stale_frame_before_the_step_nulls_the_mark`, `a_mark_off_the_tick_nulls_only_the_mark` |
| Anchor names the hour (interval start moves by 3,600 s) | R4 and R5: moved by exactly 3,600 s. Every hour the reader named in R7 and R8 | 09:00 (SOL, BTC); 05:00 (ETH) | | `the_anchor_names_the_interval_the_step_settled`, `the_eth_anchor_names_the_0500_interval` |
| Zero hour (no step; an anchor names it) | R7: ORCA at 16:00. The counter did not move, an anchor 1.1 s after the hour named the new hour, and `/v1/funding/overview` settled the hour at 0. The zero was confirmed against the overview, not proven by the rows: R7 wrote them before `chainContinues` existed, so the reading rule now reads that hour as unknown | | Boundary fetch 5 s after the hour. A zero needs joined socket rows across the hour, and a joined row at least 60 s after the hour and its anchor; a stall across the rotation leaves it unknown | `a_zero_step_hour_is_anchored_just_after_the_boundary`, `a_zero_needs_joined_socket_rows_across_the_settlement`, `a_zero_waits_for_a_joined_row_after_the_hour_and_its_anchor` |
| Negative step | R7: ORCA at 18:00, -7, and 19:00, -8. R8: ORCA at 20:00, -2. All three equal the overview's amount. The settlement mark equals the overview's at 19:00 only: 0.9872 against 0.9863 at 18:00, 0.9977 against 0.9978 at 20:00 | ORCA 19:00 (R7's segment, -8, mark and rate against the overview); ETH counter below zero (steps positive) | Sign and rounding of the test's own decimal helpers, both signs at ties | `the_orca_1900_negative_step_is_the_settled_hour`, `fixed_keeps_the_sign`, `round_div_rounds_half_away_from_zero`, `the_eth_0500_step_is_one_row_with_the_settled_amount` |
| REST ahead of the socket | R7, 16:00: BTC's anchor showed the new hour and counter 0.8 s before the socket's step. ETH did the same. The hour read correctly | | Yes | `a_step_the_anchor_already_showed_is_not_chased`, `every_hour_is_observed_a_confirmed_zero_or_unknown` (10:00 case), `a_zero_waits_for_a_joined_row_after_the_hour_and_its_anchor` |
| REST behind the socket | R7, 17:00: ORCA's anchor 47 ms after the step still showed the old hour and counter. The next one, 10 s later, named 17:00. The hour read correctly | | Yes | `after_a_step_the_anchor_is_chased_until_the_interval_moves`, `a_boundary_fetch_that_sees_the_old_hour_is_chased_until_it_moves`, `every_hour_is_observed_a_confirmed_zero_or_unknown` (09:00 case), `a_zero_waits_for_a_joined_row_after_the_hour_and_its_anchor` |
| Boundary fetch 5 s after every hour | R8: the 20:00:05 anchor already showed the new hour and counter | | Repeats hourly; skips a market already showing the hour | `the_boundary_fetch_repeats_every_hour`, `a_market_already_showing_the_hour_is_not_fetched_for_it`, `a_step_at_the_boundary_is_chased_once`, `a_step_during_the_boundary_chase_is_not_chased_again` |
| Restart in the middle of an hour | R7: Phoenix reset the socket at 13:56:00, and the recorder was back 5 s later. A redeploy at 17:28:39 took 0.2 s. The 14:00 and 18:00 hours read correctly | | | Funding segments end at 13:56:00.3 and resume at 13:56:05.6 |
| Restarts around a boundary | R10: restarts at 07:59:50 and 08:00:03, about 0.1 s lost each; the 08:00 step landed at 08:00:01.0, between them, and every market's hour read exactly | | Yes: a step or a zero spanning a restart is a gap's total, and the hour is unknown | `every_hour_is_observed_a_confirmed_zero_or_unknown` (12:00 case), `a_restart_across_the_settlement_leaves_its_hour_unknown`, `the_first_frame_after_connect_writes_no_step` |
| Stats stall over 30 s is written as a gap | Never seen. R8 reported "0 chains broken by a stall" | | Yes: an outage from 08:59:50 to 10:00:40 that misses +7 and +9 keeps +16 as one gap's total, and both hours are unknown; a 29 s pause stays a step | `a_two_hour_outage_keeps_its_total_and_both_hours_unknown`, `a_recorder_outage_lists_the_hours_no_anchor_named` |
| Hours are observed, confirmed zero or unknown, never zero for want of a payment | R7's and R8's files predate `chainContinues`: their exact steps read as observed, their hours with no step as unknown | ORCA 19:00 segment (R7), decoded with today's schema | Yes: offsetting steps (across an outage, and within one hour), anchors with no socket rows, old files | `offsetting_steps_are_not_a_zero`, `an_anchor_without_socket_data_is_unknown`, `a_step_no_anchor_names_is_reported_unnamed`, `old_funding_files_read_with_unknown_continuity` |
| A step's hour is named only by an anchor of the hour it was received in (or of the next hour, received in the last 60 s before it); a counter that returns to an earlier value is never named by an earlier hour's anchor; a step no anchor names is unnamed, and its hour is unknown, never a zero | R10, 08:00 on 19 Dec (the hour checked for this): all four markets' steps were received at 08:00:01.0 and the anchors naming 08:00 at 08:00:04.0–05.0, well inside the bounds | | Yes: 100 → 107 → 100 with REST down for the 09:00 hour (the -7 is 10:00's, not 08:00's; 10:00 is no zero; 09:00 unknown); 100 → 107 → 100 → 107 with the 10:00 hour missed (09:00's anchor names only the first +7); a whole hour of REST down while the socket runs (the step is unnamed, not given to the next hour); an anchor naming the hour with the counter from before the step (no zero; a non-hourly hour stays unsupported); a +3 named and a +7 not in one hour (no partial total); steps received 59.5 s and 60.5 s before the hour | `a_repeated_counter_is_not_named_by_an_older_hour`, `a_revisited_counter_is_named_in_its_own_hour`, `a_step_in_an_hour_rest_missed_is_unnamed_not_given_to_the_next`, `an_hour_holding_an_unnamed_step_is_no_zero`, `an_unsupported_hour_holding_an_unnamed_step_stays_unsupported`, `an_hour_holding_an_unnamed_step_has_no_partial_total`, `an_hour_names_steps_from_60_s_before_it`, `a_step_no_anchor_names_is_reported_unnamed` |
| Stats frame stepping back in `(slot, slotIndex)` is skipped | Never seen. R8 reported "0 stepped back" | | Yes | `a_stats_frame_that_steps_back_is_skipped` |
| Stats frames without a `slot` or `slotIndex` are recorded, taken in the order they came where their key cannot order them; the missing part is null in the row | Never seen: every captured and recorded stats frame has both | Captured 09:00 frames with the keys removed or nulled | Yes: absent, `null` and `0` parse and a bad value is refused; a step across keyless frames is a payment; a missing index in a known index's slot is no conflict and two such frames no duplicate; 40 s of keyless frames is no stall; over the fake socket SOL's and BTC's 09:00 steps across a null index, a missing index and a missing slot are written as payments with no gap | `stats_frames_parse_with_a_slot_or_index_absent_null_or_zero`, `a_step_across_frames_without_a_slot_or_index_is_written`, `keyless_frames_with_one_counter_keep_the_chain_alive`, `stats_frames_without_a_slot_or_index_keep_their_funding`, `known_keys_order_frames_and_zero_is_an_index`, `a_missing_index_is_taken_in_the_order_it_came`, `a_missing_slot_is_taken_and_keeps_the_last_known_key` |
| Exact duplicate stats entries are ignored; a different counter at the same `(slot, slotIndex)` writes no step and breaks the chain | Never seen: the captured frames' keys are all distinct and increasing | | Yes, counted in the exit report | `exact_duplicate_stats_are_ignored`, `a_conflicting_counter_at_one_key_writes_no_step` |
| Stats coverage per market: a partial ack covers the markets it names and leaves the others uncovered, a refusal applies to the markets it names, a timeout is not a refusal, a late ack still covers; the book records on throughout | Phoenix acked the subscription in every live run that wrote funding rows. A refused-subscribe error frame was captured from Phoenix on 18 Dec | Error-frame shapes | Yes | `a_stats_error_frame_is_told_apart`, `the_stats_ack_names_its_markets_as_a_set`, `only_book_and_trades_acks_are_due`, `refusal_timeout_and_late_ack_are_told_apart`, `a_refused_stats_subscription_keeps_the_book_recording`, `a_stats_ack_that_never_comes_keeps_the_book_recording`, `a_late_stats_ack_turns_funding_on_without_a_retry` |
| An uncovered market writes no rows (its anchors included) and is retried alone, with back-off; once covered, its first frame is a seed that starts a chain | Never seen as a partial ack. A second `marketStatsV2` subscribe on an open socket was tried against Phoenix on 19 Dec: acked within 0.2 s and its market's entries followed; subscribing a covered market again doubled that market's entries | | Fake socket: SOL and BTC asked for, SOL acked, BTC's market view served; one retry naming only BTC | `a_partial_stats_ack_records_sol_and_retries_btc_alone`, `a_partial_ack_retries_only_the_missing_market`, `retries_back_off_to_a_cap`, `entries_cover_a_market_its_ack_left_out` |
| Uncovered markets are warned about every 5 minutes and listed in the exit report; doubled entries write one step | Never seen | | Yes | `the_warning_repeats_while_a_market_is_uncovered`, `the_exit_report_names_each_uncovered_market`, `entries_from_two_subscriptions_write_one_step` |
| No market covered for 15 minutes ends the run so a restart subscribes again | Never seen | | Yes | `funding_that_stays_off_ends_the_run_for_a_retry` |
| A covered market with no stats entry for the silence limit is uncovered (no rows, anchors included), warned about, and asked for again alone; the ack of that subscribe leaves it uncovered until its first entry; its entries from the shared stream are ignored once its own subscribe is sent, and a frame tag of another shape is no tag, never an unreadable frame; it comes back with a seed that starts a new chain, so its silent span is a gap, never a step; the other markets' funding and every book go on | Never seen: "0 stats silences" in every exit report so far. Live probe on 20 Dec: every stats frame carries its subscribe's `symbols` tag, a one-market subscribe on an open socket streams that market under its own tag, an unsubscribe naming one market of a shared stream stops nothing. Live capture on 20 Dec, 120 s, 30 markets on one stream beside ORCA alone on its own: every frame carried an entry for each of its markets (120 per market shared, 117 on ORCA's stream, subscribed 2 s later), at most 1.23 s between a market's entries on either stream, so the 120 s limit is about 100 times the normal gap | Captured 09:00 frames, tagged and split per market | Yes (1 s limit): SOL and BTC on one stream, BTC's entries stop; one subscribe naming only BTC and nothing else; BTC's first row from its own stream is a seed (93,645 to 93,701 reads as a gap of 56, no step); the shared stream resuming with BTC's old counter is ignored; SOL's seed and +7 and both books unbroken. Across 09:00 with the 120 s limit, the 09:00 anchor fetched while silent is not written and 09:00 reads unknown | `a_silent_market_is_recovered_on_its_own_stream`, `a_silent_market_is_uncovered_and_asked_for_alone`, `a_silent_market_that_resumes_on_its_own_is_not_asked_for`, `a_silent_market_is_never_asked_for_with_others`, `a_silent_span_reads_as_a_gap_and_its_hour_unknown`, `a_frames_tag_is_a_set_and_a_bad_one_is_no_tag` |
| A market whose own stream goes quiet too is asked for alone again, its own stream unsubscribed first; ignored entries do not keep it from going silent; an `unsubscribed` ack is not a refusal | Never seen. Live probe on 20 Dec: Phoenix acks every unsubscribe as `unsubscribed`, even one for a market never subscribed; an unsubscribe naming exactly a stream's markets, in any order, stops it | | Yes: BTC's own stream acked but silent while the shared stream sends BTC's old counter; unsubscribe and subscribe of BTC alone, then one seed of the new counter. The ignored entries write no funding but every one writes its mark row; with both streams sending BTC, one mark row per frame key | `ignored_entries_do_not_keep_a_silent_market_alive`, `an_entry_ignored_for_funding_still_writes_its_mark`, `a_second_silence_unsubscribes_the_markets_own_stream_first`, `the_exit_report_tells_each_silence` |
| Every market silent while the books go on: each asked for alone, the shared stream unsubscribed once no market is left on it; acked retries with no entries still end the run after 15 minutes | Never seen | | Yes: a fake server that acks every request and sends no entry; the run ends with "covered no market" after the 3 s test limit, every subscribe names one market | `a_whole_stats_stream_gone_quiet_ends_the_run_though_its_retries_are_acked`, `every_market_silent_is_asked_for_alone_and_only_entries_stop_the_clock` |
| A failed funding writer degrades its market alone, is reopened with back-off, and stays degraded until the new writer writes; the missed span reads as a gap | Never seen | | Yes: an injected append failure on SOL across the 09:00 step (its +7 reads as a gap total), and BTC's and ETH's funding directories made impossible to create; the books and the other markets' funding go on and close cleanly | `one_failed_funding_writer_leaves_the_rest_recording`, `two_failed_funding_writers_recover_on_their_own`, `a_failed_funding_writer_stays_degraded_until_a_reopened_one_writes` |
| A funding writer failing as the run ends is reported as final, with no new writer tried, and listed as degraded at exit | Never seen | | Yes (unit test; the recorder marking its writers as exiting before the last release is not tested end to end) | `a_funding_writer_that_fails_at_exit_is_not_retried` |
| 429 holds every request; the hold does not run down a chase | Seen once, a 30-market run on the US datacenter host, 20 Dec 10:00 UTC: five 429s with Retry-After 2 at the boundary fetch, waited out. "rate limited 0" in R4, R5 and R8 | | Yes, over real HTTP | `rate_limits_and_failures_are_counted_and_retried`, `a_rate_limit_hold_does_not_run_down_a_chase` |
| A startup 429 is waited out in the process for its `Retry-After`, then the list completes startup; another failure still ends it | Never seen | | Yes: `Retry-After: 90` asks nothing before 90 s (paused clock); over real HTTP the recorder waits a 1 s `Retry-After` and records | `a_startup_429_waits_its_retry_after`, `a_startup_429_is_waited_out_and_recording_starts`, `another_failure_still_ends_startup` |
| The hold survives a restart: saved to `$MARKET_DATA_ROOT/phoenix/.rest-hold` before waiting, read before the first request, by startup and by the funding poller | Never seen | | Yes: a run killed 10 s into a 90 s hold, and the restarted run's first request at 90 s; a recorder started inside a saved hold asks nothing before it ends; the poller's first request waits a saved hold; a hold that cannot be saved is still waited out in memory | `a_restart_mid_hold_does_not_ask_early`, `a_restarted_recorder_waits_out_the_saved_hold`, `a_saved_hold_holds_the_pollers_first_request`, `a_saved_hold_is_capped_ignored_when_unreadable_and_kept_in_memory` |
| Missing, unreadable, dated, zero and long `Retry-After` | Whole seconds only, a 30-market run on the US datacenter host, 20 Dec 10:00 UTC: five 429s with Retry-After 2 at the boundary fetch, waited out; missing, unreadable, dated, zero and long never seen | | Yes: startup waits 30, 60, 120 s for missing and unreadable (`soon`) headers in a row, until an HTTP date, 900 s for `7200` (capped, logged), 1 s for `0`; the poller waits 900 s for `7200`, until a date, and its 300 ms test back-off for `soon`; over real HTTP the poller reads seconds and dates from the header; the market list keeps the header for the caller and other venues' errors read as before | `missing_invalid_dated_and_long_retry_after_at_startup`, `a_long_dated_or_unreadable_retry_after_holds_the_poller`, `a_retry_after_header_holds_the_poller_over_http`, `retry_after_reads_seconds_and_http_dates`, `a_hold_is_floored_capped_or_defaulted`, `a_rate_limited_market_list_keeps_its_retry_after`, `a_refused_get_keeps_its_status_and_retry_after` |
| Chase gives up after its limit and counts | Never seen: "gave up 0" in R8 | | Yes | `a_chase_that_never_sees_the_interval_move_gives_up_and_counts`, `a_boundary_fetch_that_never_sees_the_new_hour_gives_up_and_counts`, `a_steps_chase_first_fetches_one_chase_interval_after_it` |
| Start-up anchors after the acks, 1 s apart | R8: SOL +0.0 s, BTC +0.9 s, ETH +2.0 s, ORCA +3.1 s | | Yes | `start_up_fetches_are_spaced`, `anchors_are_fetched_after_the_acks` |
| Anchor requests at least `PHOENIX_ANCHOR_REQUEST_GAP_MS` (500 ms) apart across markets, the one due longest first: the boundary fetch from 5 s past the hour and none earlier, chases of steps seen in the same second, and the backlog a 429's hold leaves all go out in turn | Before the gap, a 30-market run on the US datacenter host, 20 Dec 10:00 UTC: five 429s with Retry-After 2 at the boundary fetch, waited out. With it: not yet run live | | Yes: 30 markets on the paused clock with a 20 ms gap. Boundary fetches at the offset and every 20 ms after, each market once, the chases of the markets that saw the old hour after them; 30 simultaneous steps' chases from `chase_every` on, 20 ms apart; after a 429 at the boundary, nothing until its hold ends, then 20 ms apart; every request in each run at least the gap after the last. The environment variable: default, `0`, at most 10000; set to 400 ms, the recorder's two start-up anchors come at least 400 ms apart | `boundary_fetches_of_many_markets_go_out_a_gap_apart`, `chases_of_steps_seen_at_once_go_out_a_gap_apart`, `the_backlog_a_hold_leaves_goes_out_a_gap_apart`, `the_anchor_request_gap_is_read_from_the_environment`, `the_anchor_request_gap_setting_spaces_the_recorders_requests` |
| `fundingIntervalSeconds` other than 3,600 is counted, warned about once per market, and its intervals read as unsupported | Every live view reported 3,600 | | Yes: SOL's views give 28,800 while BTC's give 3,600; every SOL anchor is counted and recorded with 28,800, and the hour it names reads unsupported even with the socket covering it. The schedule stays hourly | `a_non_hourly_interval_is_marked_unsupported` |
| Counter not an integer; overflowing step refused and chain broken | Never seen | | Yes | `a_counter_that_is_not_an_integer_is_refused`, `an_overflowing_step_is_refused_and_breaks_the_chain` |
| Each segment opens with a seed | R4: one seed per market in every segment. R7 at 17:00 had ORCA's step in the segment's first frame | 09:00 | | `each_segment_opens_with_a_seed_of_the_count_it_began_with` |
| Stats frames take no publisher sequence, reach no NATS envelope and do not keep the recorder alive | R6 and R7 parity: contiguous sequences with stats on the socket | | Fake socket and NATS | `stats_frames_write_funding_rows_and_never_reach_the_live_stream`, `stats_frames_do_not_keep_the_recorder_alive` |

**Live funding check procedure.** This is not in the repo. Dump the `phoenix/funding/` rows and rebuild each hour by the rule in [Funding](./phoenix.md#funding): payments come only from socket rows, and anchors only name the hour. Then compare each hour with the point of the same hour in `GET /v1/funding/overview`. For R4 and R5, also compare the settlement mark with the overview's `markPrice`, and `step / mark` with `/v1/funding/{symbol}/rates`. Every hour listed above was equal, with 0 problems.

### Mark price

| Behaviour | Live verified | Fixture | Test only | How to reproduce |
| --- | --- | --- | --- | --- |
| A row per change of `markPrice`, `markPriceSlot` or `oraclePrice`, with `midPrice` and `openInterest` carried, every value as sent | M1: 598–599 rows per market in 10 min (1.00 a second), no row repeating the last key mid-file, no field null | C0958 excerpt: 17–18 rows per market from 20 frames, SOL's `midPrice` `58.105000000000004` kept | A change in mid or open interest alone writes nothing; an entry without `markPrice` writes nothing | `the_captured_frames_write_a_row_per_change_with_the_text_sent`, `mid_and_open_interest_are_carried_and_write_no_row_alone`, `missing_oracle_is_null_and_missing_mark_is_skipped`, `missing_slots_are_null` |
| `midPrice` is the book's mid | M1: equal to the newest image's mid at or before the row's `(slot, slotIndex)` on 594–598 of each market's rows | | | Live: `mid_check.py` over the run's root (not in repo) |
| Each segment opens with a row; files rotate with the book's | M1: three finalized files per market, each opening at its segment start | | One-second segments: a mark file for every segment funding seeds | `each_segment_and_a_forget_start_with_a_row`, `mark_files_rotate_with_the_segments_and_each_opens_with_a_row` |
| Out-of-order or copied frames write nothing | M1: none came (exit counter 0) | | A frame behind or at the newest `(slot, slotIndex)` writes nothing | `a_frame_out_of_order_writes_nothing` |
| Mark and funding are independent | M1: funding seeds and anchors as before, no warning | 09:00 frames with SOL's first counter removed: its mark is written, its funding starts a frame later | A failing funding writer leaves the market's mark recording and a failing mark writer its funding | `stats_entries_write_mark_rows_beside_funding_and_never_reach_the_live_stream`, `a_failed_side_stream_leaves_the_other_recording` |
| Writer failure: degraded, reopened after the back-off, the new writer writes the unchanged mark | | | Same lifecycle as funding's | `a_failed_mark_writer_is_degraded_until_a_new_one_writes`, `a_new_mark_writer_writes_the_unchanged_mark` |
| Written through on the timed flush interval (`PHOENIX_EVENTS_FLUSH_SECONDS`), once a minute with it off, one block each; read back as written | M1 (a block a minute, before the interval applied to mark): 6 blocks in each full 300-second file; 24–29 bytes a row under zstandard, about 2–3 MB a day per market | | The open file holds nothing before the first check, then every row once the interval has passed since the last write (15 s; a minute with the timed flush off); the recorder, under a 1 s interval, has rows a second old in the open file | `mark_rows_are_written_through_on_the_timed_flush_interval`, `the_recorder_writes_mark_rows_through_on_the_flush_interval`, `mark_rows_round_trip_through_the_writer_and_are_written_through_each_minute` |
| Never on NATS; in the catalog and the segment spool | M1: 9 of 27 spool manifests are mark segments | | Stats frames take no publisher sequence | `stats_entries_write_mark_rows_beside_funding_and_never_reach_the_live_stream`, `tests/test_market_data_catalog.py` |

### Faults, silence, NATS and shutdown

| Behaviour | Live verified | Fixture | Test only | How to reproduce |
| --- | --- | --- | --- | --- |
| A bad level empties that market's book alone; a bad trade still stops the recorder | Never seen: no bad level in any run | | Yes (off-grid level, then a level that is not a pair) | `a_bad_level_unseeds_only_its_market_and_a_bad_trade_still_stops` |
| Stale image dropped before it takes a sequence | Never seen: R3 had 0 slot regressions | | Yes | `books_and_trades_are_archived_and_published` |
| Images without a `slotIndex` never stop the recorder: an older slot is dropped, a newer one taken, a lower known index in the slot dropped, and an unknown order in the slot taken as it came; live equals replay | Never seen: every image had an index | | Yes: SOL mixed indexed and unindexed images in two slots (one read holding two) while BTC publishes, its own unindexed image among them; live packets equal replay, chunked too | `a_missing_book_index_never_stops_the_recorder`, `known_indexes_order_a_slot_and_zero_is_one`, `a_missing_index_in_the_slot_is_taken_in_the_order_it_came`, `the_slot_orders_unindexed_images` |
| With a permitted band flag, an image with a three-element level empties its market's book alone until the next valid image | Never seen | | Yes (`bypassExecutionBand: false`, SOL and BTC) | `with_a_permitted_flag_a_bad_level_unseeds_only_its_market` |
| Trade sequence gap stops the recorder | Never seen. R1: the sequence continued across 5 reconnects with no gap. R3: 0 gaps | | Yes | `a_trade_sequence_gap_ends_the_recorder` |
| Thin market silence (images only when the book changes) | R3: ORCA up to 49.4 s with no image (37 gaps over 30 s, none over 60 s). R2: 48.2 s. R7, 18 Dec 11:49 – 19 Dec ~16:00 (28.4 h, from its backup): ORCA max 49.5 s (473 gaps over 30 s, none over 60 s); SOL, BTC and ETH at most 7.5, 6.5 and 10.0 s; trade to next image at most 4.0 s | | | Not in repo: replay the segments and measure the gaps between images, skipping holes between segments |
| Stale book unseeded per market (no image for `PHOENIX_BOOK_MAX_AGE_SECONDS`, or a trade with no image within `PHOENIX_BOOK_AFTER_TRADE_SECONDS`); BTC keeps its depth; a fresh image seeds again; live equals replay; a replay started in the stale spell starts unseeded | Never fired live; at the defaults it would not have fired in the 28.4 h above | | Yes: SOL seeded, then only trades, only empty `trades` arrays or only images that step back (three runs), BTC every 100 ms; limits scaled to seconds | `trades_alone_leave_sol_depth_unavailable_until_a_fresh_image`, `empty_trade_arrays_leave_sol_depth_unavailable_until_a_fresh_image`, `regressing_images_leave_sol_depth_unavailable_until_a_fresh_image`, `no_image_for_the_maximum_age_unseeds_once`, `a_trade_no_image_follows_unseeds_after_its_limit` |
| A quiet thin book under its limit is left alone, and never restarts the recorder | ORCA's 49.5 s maximum against its 120 s default | | Yes: ORCA quiet twice for 49.4 s scaled to a 3 s limit (kept), then past it (unseeded, the recorder runs on); per-market overrides | `a_quiet_orca_book_is_left_alone_under_its_limit`, `limits_read_per_market`, `a_limit_for_a_market_not_recorded_is_refused` |
| Only accepted images and valid trades keep the data-silence limit alive | | | Yes: empty `trades` arrays and images that step back alone end the run | `ignored_frames_do_not_keep_the_socket_alive` |
| Socket-wide stall | R3, at 08:48: all four markets paused together for about 20 s (receive minus venue time up to 28.6 s), then caught up in order. The recorder rode through | | | As above |
| Per-market silence warning (no frame for 10 min), never fatal | No false warning in R8 (47 min) | | Unit test for the warning; the end-to-end test checks only that the recorder keeps running (the warning shows on stderr) | `a_silence_is_warned_about_once`, `one_quiet_market_does_not_stop_the_recorder` |
| Data silence with pings still arriving ends the run | | | Yes | `pings_alone_do_not_keep_the_recorder_alive` |
| Unacked subscription, `error` frame, or unsubscribed channel ends the run | Never seen. R1: the first image after each reconnect came 177–620 ms after subscribing | | Yes | `an_unacked_subscription_ends_the_recorder`, `an_error_frame_ends_the_recorder`, `a_channel_nothing_subscribed_ends_the_recorder` |
| Socket reset leads to a clean exit and a restart | R7, 13:56:00: the recorder exited cleanly and restarted, about 5.5 s missing. Later resets restarted after about 1 s | | | Service journal on the recording host |
| NATS down at start: archive continues, live copies dropped, NATS retried | 18 Dec, development machine: started with no NATS server; every segment was written and live copies were dropped with retries. No committed test | | | Start `phoenix_recorder` with `MARKET_DATA_NATS_URL` pointing at a port with no server |
| NATS outage mid-run, and reconnect | R10: NATS stopped 07:32:00 and stayed down for 57 min. The archive kept every segment; live copies were dropped with retries. After NATS came back at 08:29:09 the recorder reconnected without a restart and the next window matched replay | | | See [End-to-end run](#end-to-end-run-19-december) |
| Segments rotate on UTC-aligned 15-minute windows with no gap or overlap | R3 (7 segments per market), R4, R5, R7, R8 | | 1 s windows | `segments_rotate_on_utc_aligned_windows` |
| SIGTERM finalizes every open segment | R3, R4, R5, R8: every segment finalized (R4: 32 of 32, R5: 24 of 24) | | | `systemctl stop` on a running recorder, then list segments with no `<start>.avro` left open |
| Shutdown flushes every market even after one fails | | | Yes | `every_market_is_flushed_after_one_fails` |
| SIGKILL: funding rows survive | After R4 (SIGKILL after 15 s): the open funding files kept their rows and the next start finalized them. The open events files had no readable rows yet and were removed, as the shared writer does | | Open funding segment readable before it closes | `funding_rows_are_flushed_as_they_are_written` |
| SIGKILL: events rows older than the flush interval survive; an idle market is not flushed again; a failed flush stops the recorder as a failed append does | K1: the restart finalized all 8 files the killed run left open and removed none. Against the envelopes the killed run published, BTC lost 9 of 308 socket reads (all in the last 4.3 s before the kill), ETH 3 of 215 (1.2 s), ORCA 1 of 28 (0.8 s), SOL none of 186. Before the timed flush (19 Dec recovery run), three of four events files had no flushed block and were removed, about 3 minutes each | | Yes: rows flushed after the interval, then the writer forgotten (a kill) and the next run's recovery; idle ticks; an injected flush failure | `a_killed_recorder_keeps_rows_older_than_the_flush_interval`, `an_idle_market_is_not_flushed_again`, `a_flush_failure_degrades_like_an_append_failure` |
| A run's last segments are named for when the feed stopped reading, never at or before their last row, however slow their close; replay unseeds there | S2: all 8 last segments named 2.9 ms after the SIGINT, on storage that stalled every write 2 s. In S1, before this, three events segments and all four funding segments were named for their window's end, 70 s after the recorder stopped reading | | Yes: every writer's close slowed by 1.5 s; events, funding and mark names; a later recording, then replay across the hole | `the_last_segment_stops_where_the_feed_stopped_reading`, `a_late_close_never_ends_before_its_last_row`, `a_slow_stop_unseeds_where_the_feed_stopped` |
| Shutdown closes every writer at once; each spool event is one write; the generated unit waits 180 s | S2: a clean stop in 6.2 s under the 2 s write stall, against S1's 10 min 10 s; after the SIGINT, one write per events writer, and one write and one fsync per spool event (37 writes before) | | Yes: six slowed writers (events, funding and mark of two markets) close in about one close's time; a spool event counted in writes; the unit's `TimeoutStopSec` for Phoenix and for other recorders | `writers_close_in_parallel`, `a_spool_event_is_written_in_one_write`, `PYTHONPATH=src python3 -m unittest tests.test_deployment_services` (`test_only_phoenix_waits_longer_for_its_recorder_to_stop`) |
| Deployment: one unit for every market; a second Phoenix unit is refused | | | Yes | `PYTHONPATH=src python3 -m unittest tests.test_deployment_services` (`test_phoenix_recorder_records_its_markets_in_one_unit`) |

## End-to-end Run, 19 December

R10 ran on the US datacenter host with its own `nats-server` on a separate port, next to (and separate from) the long-running recorder.

| Item | Result |
| --- | --- |
| Binary | December 19 release build, sha256 `35bf4352bc831645eac91fa984016f27bc980fcede5842f74acb1bdd3677e47b` |
| Window | 19 Dec 07:13:00–08:46:00 UTC, across the 08:00 funding boundary |
| Markets | SOL, BTC, ETH, ORCA |
| Live stream against replay, 07:15–07:30 | 3,850 packets compared (SOL 1,048, BTC 1,539, ETH 1,099, ORCA 164): 0 mismatches, 0 live-only, 0 replay-only, contiguous `publisher_sequence` (0 gaps), one publisher session per market |
| NATS outage | `nats-server` stopped at 07:32:00 and stayed down until 08:29:09 (57 min). Every events and funding segment was still written; live copies were dropped and NATS retried with back-off. At 08:29:09 the recorder reconnected without a restart |
| Live stream against replay, 08:30–08:45 (after the outage) | 4,311 packets compared (SOL 1,165, BTC 1,658, ETH 1,337, ORCA 151): 0 mismatches, 0 live-only, 0 replay-only, 0 sequence gaps |
| Delays (07:15–07:30) | Socket read to NATS publish 0.11–0.21 ms median per market (0.18 ms over all four, 0.35 ms p99); subscriber 0.30–0.33 ms median after publish |
| Recorder restart 07:59:50 (SIGINT, then start) | Segments closed at 07:59:50.69 and reopened at 07:59:50.79: about 0.1 s without data. Each funding stream opened with a seed |
| Recorder restart 08:00:03 | Closed 08:00:03.76, reopened 08:00:03.87: about 0.1 s. The 08:00 step had arrived at 08:00:01.05, between the two restarts; the restarted recorder seeded with the new counter and anchors named 08:00 at 08:00:04–05 |
| Funding against `/v1/funding/overview`, 08:00 hour | SOL +7 (0.0007), BTC +59 (0.59), ETH +18 (0.018), ORCA +2 (0.00002): all four exact and equal, 0 problems |
| Exit counters and warnings | 0 unreadable stats frames, 0 stepped back, 0 stalls, 0 stats silences, 0 anchor failures, 0 rate limited, 0 gave up; no warning lines |
| Evidence | Recorder journal, timeline of each action, the two NATS captures (sha256 in [Live stream against replay](#live-stream-against-replay)) and the segments are kept with the run and available on request |

### Full Repository Test Results

The December 20 test build included the stale-book, outage, funding coverage, missing-key and rate-limit changes on Monte main `c08cd5c3`. `./scripts/test.sh` runs every check below.

| Command | Result |
| --- | --- |
| `./scripts/test.sh`, first run | Stopped at the `monte-market-data` library: 1,236 passed, 1 failed, 21 ignored. The failure was `cdc::tests::live_envelopes_carry_spot_and_perp_market_types` at `crates/market_data/src/cdc/tests.rs:812`: "expected perp market_type on BTCUSDP envelope", left `None`, right `Some("perp")`, after "live market-data NATS connect failed: Connection reset by peer" |
| `./scripts/test.sh`, repeated | **Pass.** Rust workspace tests 3,834 passed, 0 failed, 55 ignored (3,840 counting the simulation stage); clippy `-D warnings`, 0 warnings; profiling feature check; 6 live-bot simulation scenarios and the seed sweep; Python 708 run, OK (3 skipped); JavaScript 81/81 and 59/59; invariants and links |
| `python3 scripts/docs/check_links.py` | Pass |
| `python3 scripts/check_repo_invariants.py` | Pass |
| `gitleaks git --log-opts=<Monte main>..HEAD` | No leaks |
| Known unrelated failures | `cdc::tests::live_envelopes_carry_spot_and_perp_market_types` (Crypto.com recorder, not changed here) is flaky on Monte main too: run alone 20 times it failed 12 times on `c08cd5c3`. `cargo fmt --all --check` reports formatting in 438 files on Monte main and 435 here; every file on the development build's list that the patch touches is on Monte main's list too |

### Live Runs of the December 19 Build

On the US datacenter host, each with its own data folder (and its own `nats-server` where NATS is named), next to the long-running recorder.

| Run | Result |
| --- | --- |
| Soak, 22:14–23:59 UTC, no NATS | 23:00 funding SOL +8, BTC +59, ETH +7, ORCA +1, all equal to `/v1/funding/overview`. 21,453 images and 605 trades: no empty book written (the stale-book limits never fired), no warning. `chainContinues` false on the first seed only, true on every rotation seed and on the step. Exit counters all 0 |
| Recovery, 22:14–22:32 UTC, own NATS | NATS stopped 22:19:07–22:21:07: every row archived (478), live copies dropped and NATS retried; reconnected without a restart. Live stream against replay before (22:15:00–22:18:55) and after (22:21:15–22:25:45) the outage: 901 and 1,019 packets, 0 mismatches, 0 one-sided, 0 sequence gaps. A clean stop finalized every open segment in 12 ms. A SIGKILL left 8 open segments: on restart the 4 funding files were kept, one events file kept rows up to 76 s before the kill, and three events files with no flushed block yet were removed (about 3 minutes of book and trade rows), as the shared writer's block flushing implies |
| Restart, 02:51–02:57 UTC 20 Dec, own NATS | One tap across a clean restart at 02:54:25: 1,308 packets, 0 mismatches, 0 one-sided; each market's publisher session restarts at sequence 0 (reported, not a gap). Replay unseeds at the 0.1 s hole between the two runs' segments (one outage unseed per market); live has no packet there |

## Release Evidence

Tools and records behind the live-stream, replay, profiling, storage and upload checks. All times UTC, December 2026.

### Live stream against replay

The `phoenix_live_parity` example in `crates/market_data/examples/` saves the live stream and compares it with replay of the archive the same recorder wrote:

```sh
# While the recorder runs with MARKET_DATA_NATS_URL set:
cargo run --release -p monte-market-data --example phoenix_live_parity -- \
    tap 127.0.0.1:4222 1200 phoenix.tap
# Afterwards, for a receive-time window inside the tap:
cargo run --release -p monte-market-data --example phoenix_live_parity -- \
    compare phoenix.tap "$MARKET_DATA_ROOT" <window_start_ns> <window_end_ns>
```

- **What it compares:** every envelope on `md.phoenix.<symbol>.default` is decoded with `parse_market_data_envelope`, the call a live strategy's feed makes, and matched by recorder receive time with the packet `HistoricalMarketDataReader` replays from the segments: one socket read is one receive time, one envelope and one replay packet. Packets must be equal update for update, in the same order, with each archived row's `sequenceNumber` equal to its envelope's `publisher_sequence`, and `publisher_sequence` contiguous per market over the whole tap.
- **Venue time, separately:** the live stream leaves venue time off Phoenix's updates, so the packet comparison leaves out replay's. Venue time is then checked on its own: each envelope's `event_ts_ns` must equal its replay packet's last update's venue time (its receive time, for an empty book the recorder made), every replayed venue time must be whole seconds, and no live update may carry one.
- **Markets:** every market with a packet received in the window on either side, a live envelope or an archived row, is checked. A market on one side only fails by name ("only in the live stream", "only in the archive"), and so does a market with no packet compared, or a run with none compared at all, which is what a wrong window, root or tap gives. Archive folders with no row in the window are listed and left out, so an archive holding older markets does not fail.
- **Empty books, told apart by the archive, not by live:** (a) an empty book the recorder made (a stale book, or a trade before any image) is an archived row with slot 0 and a null `slotIndex`; (b) a venue image recorded empty (crossed, or a level refused) is an archived row with the venue's slot. Both are published, so both must be in live, and each is counted. (c) Replay's own unseed at a hole between segments has no archived row, and its receive time is where a segment's file name stops (or, for a segment left unfinalized, where the next one starts), read from the file names as replay reads them. Only (c) is excused, and only there: any other replay packet with no archived row fails, and a live empty book can only match a recorded one.
- **After a crash:** the restarted recorder names the killed segment for its last readable row, so replay's unseed has that row's receive time and joins its packet, last. This is real: in the recovery run (19 Dec), replay's packet at BTC's recovered stop, 22:27:53.2, is that row's image followed by an empty book. Live never had that empty book, so the check compares such a packet without its trailing empty book and counts it as (c). Replay is unchanged. No tap has covered a crash yet: over the recovery run's archive through 22:30, past its tap's end, the check finds that packet and counts its unseed as (c) in a row's packet, but the packet comes after the tap and is compared with live only in a unit test.
- **Exclusions:** messages on other subjects (`md.phoenix.instruments`, the instrument list), envelopes without a packet (heartbeats), and funding, which is not published. Replay packets before the tap's first envelope or after its last (of any market), and the unseeds (c), are counted and reported but do not fail the check.
- **Result:** the exit status is non-zero on any mismatch, packet on one side only, unexplained replay packet, sequence gap, order or row-sequence disagreement, venue-time disagreement, market on one side only, or nothing (or nothing of one market) compared. It also prints socket read to publish and publish to tap, per market.
- **Tests:** the checks' logic has unit tests in the example: `cargo test -p monte-market-data --example phoenix_live_parity` (`a_market_only_in_the_tap_fails`, `a_market_only_in_the_archive_fails`, `nothing_compared_fails`, `a_market_with_nothing_compared_is_named`, `a_recorded_empty_book_missing_live_fails`, `recorded_empty_books_compare`, `an_outage_unseed_is_excused_only_at_a_hole`, `a_live_empty_book_needs_an_archived_row`, `an_unseed_in_a_rows_packet_is_not_a_mismatch`, `holes_are_read_from_the_file_names_as_replay_reads_them`).

| Run | Window (receive time) | Markets | Packets compared | Excluded | Result | Socket read to publish |
| --- | --- | --- | --- | --- | --- | --- |
| R7 | 18 Dec 12:15–12:30 | SOL, BTC, ETH, ORCA | 3,675 | 780 instrument-list messages, 0 heartbeats | 0 mismatches, 0 live-only, 0 replay-only, 0 venue-time disagreements, 0 sequence gaps | 0.65 ms median, 1.38 ms p99 |
| R10 | 19 Dec 07:15–07:30 | SOL, BTC, ETH, ORCA | 3,850 | 500, 0 | Same, all zero | 0.18 ms median, 0.35 ms p99 |
| R10, after the NATS outage | 19 Dec 08:30–08:45 | SOL, BTC, ETH, ORCA | 4,311 | 525, 0 | Same, all zero | 0.17 ms median, 0.34 ms p99 |
| Storage control run (development machine) | 19 Dec 22:40:18–22:58:40, whole run | SOL, BTC, ETH, ORCA | 3,067 | 550, 0 | Same, all zero | 0.15 ms median, 0.46 ms p99 |

Window bounds in Unix ns: R7 `1797596100000000000`–`1797597000000000000`, R10 `1797664500000000000`–`1797665400000000000` and `1797669000000000000`–`1797669900000000000`. Capture sha256: R7 `de543c7cf200c91426532689dfc0dea7ebc1c2027f1dde9339f20d9b77305012`, R10 07:15 `096540c534a21d585bfb36f6d9a1f185cc0578a6599fbd16fc97f2da2e9c58d6`, R10 08:30 `4ead532363e722f6ddc0454f66583cd9ca92590ee2ffa792272d5d9df6d9db5b`. R7 and R10's captures were taken with a standalone tap that writes the same record format, and re-checked with this example; their first comparisons gave the same counts. A negative control against the wrong archive fails all 3,675 R7 packets as live-only, and keeping venue time in the packet comparison fails every packet. The example's own `tap` was checked by serving R10's 07:15 capture from a scripted NATS server: it saved all 4,769 messages, answered the server's `PING`, and `compare` gave the same 3,850 packets.

**Re-run with the market and empty-book checks (20 Dec).** Every saved capture was compared again with the current check. Each passed with the counts it gave before (the last row adds a window past the recovery run's tap):

| Capture | Window (receive time) | Markets | Packets compared | Outage unseeds (c) | Recorded empty books (a, b) | Result |
| --- | --- | --- | --- | --- | --- | --- |
| R7 | 18 Dec 12:15–12:30 | 4 | 3,675 | 0 | 0, 0 | Pass |
| R10 | 19 Dec 07:15–07:30 | 4 | 3,850 | 0 | 0, 0 | Pass |
| R10, after the NATS outage | 19 Dec 08:30–08:45 | 4 | 4,311 | 0 | 0, 0 | Pass |
| Recovery run, before its NATS outage | 19 Dec 22:15:00–22:18:55 | 4 | 901 | 0 | 0, 0 | Pass |
| Recovery run, after it | 19 Dec 22:21:15–22:25:45 | 4 | 1,019 | 0 | 0, 0 | Pass |
| Restart run | 20 Dec 02:52:00–02:57:05 | 4 | 1,308 | 4, one per market at the 0.1 s hole between the two runs' segments | 0, 0 | Pass |
| Storage control run | 19 Dec 22:40:18–23:01:58 | 4 | 3,067 | 0 | 0, 0 | Pass |
| Storage throttled run | 19 Dec 22:40:18–23:13:38 | 4 | 3,072 | 0 | 0, 0 | Pass |
| Recovery run, through its clean stop and kill | 19 Dec 22:21:15–22:30:00 | 4 | 1,032 | 5: one per market at the clean stop's hole (22:26:07.6), and BTC's after the kill, in its last row's packet (22:27:53.2) | 0, 0 | Pass; the 373 replay packets after the tap's end are reported as outside its span |

No window holds an archived empty book of either kind, so (a) and (b) are tested only by unit test. Where a market has more archived rows than packets (restart run BTC: 523 rows, 522 packets; storage runs: up to 7 more), one socket read wrote more than one row: the check counts both, and every read is one packet.

Negative controls, each failing with its reason printed; the check before this change passed the first three:

| Control | Before | Now |
| --- | --- | --- |
| R10 07:15 against an archive with ORCA's folder removed | Exit 0: 3,686 compared, ORCA never compared | Exit 1: ORCA "only in the live stream" (164 packets); the other three markets pass |
| R10 07:15 with SOL's envelopes removed from the capture | Exit 0: SOL's 1,048 replay packets counted as outside the tap's span | Exit 1: SOL "only in the archive" (1,048 rows) |
| R10 07:15 with a window holding no data (18 Dec 13:20–13:35) | Exit 0: 0 compared | Exit 1: no market, "no packet compared" |
| R10 07:15 against a root with no archive | Exit 1: an I/O error | Exit 1: "no archive at", the four markets "only in the live stream", nothing compared |
| R10 07:15 against R10 08:30's archive | Exit 1: all 3,850 packets live only | Exit 1: the four markets "only in the live stream", nothing compared |

### feed_replay samples

`feed_replay` prints the normalized updates and the Feed's book after each packet. The excerpts below are condensed: each update's fields on one line, prices and sizes without trailing zeros, and two of the ten book levels the tool prints per side.

- **Trade, then an older image (checked-in ETH recording):** `feed_replay --instrument PHOENIX.ETHUSDCP --date 2026-12-19 --start-time 05:12:30.70 --stop-time 05:12:30.92 --market-data-root tests/fixtures/market_data`

  ```text
  packet 0  timestamp 1797657150732156012 [05:12:30.732156012Z]
    PublicTradeUpdate  venue_timestamp 05:12:28  trade_side Sell  trade_price 1551.3  trade_size 1.275
    asks: 0 price=1552.1 total=4.624   1 price=1552.2 total=7.641
    bids: 0 price=1550.9 total=42.065  1 price=1550.8 total=1.0
  packet 1  timestamp 1797657150849754260 [05:12:30.849754260Z]
    BookSnapshot  venue_timestamp 05:12:29  bid_levels 70  ask_levels 64
    best_bid 1551.3 x 7.386  best_ask 1551.4 x 1.105
  packet 2  timestamp 1797657150916031377 [05:12:30.916031377Z]
    PublicTradeUpdate  venue_timestamp 05:12:29  trade_side Buy  trade_price 1549.7  trade_size 4.624
    asks: 0 price=1551.4 total=1.105   1 price=1551.6 total=1.275
    bids: 0 price=1549.7 total=1.0     1 price=1549.3 total=190.417
  ```

  Packet 1 is the image of slot 483281368, older than the trade in packet 0; the trade print keeps its side and price. The image's venue second is later than the trade's: whole-second venue time does not order Phoenix's events.
- **Recovery across a restart (R10's archive, not checked in):** `feed_replay --instrument PHOENIX.SOLUSDCP --date 2026-12-19 --start-time 07:59:50.0 --stop-time 07:59:51.5 --market-data-root <R10 market_data>`

  ```text
  packet 1  timestamp 1797667190554220335 [07:59:50.554220335Z]
    BookSnapshot  venue_timestamp 07:59:50  bid_levels 158  ask_levels 141  best_bid 60.17 x 137.67  best_ask 60.18 x 19.0
  packet 2  timestamp 1797667190685620461 [07:59:50.685620461Z]
    BookSnapshot  venue_timestamp -  bid_levels 0  ask_levels 0
  packet 3  timestamp 1797667190853537972 [07:59:50.853537972Z]
    BookSnapshot  venue_timestamp 07:59:50  bid_levels 158  ask_levels 141  best_bid 60.17 x 137.67  best_ask 60.18 x 19.0
  ```

  The recording before the restart stops at 07:59:50.686; replay unseeds there (an empty book with no venue time), and the first image of the next recording, 0.17 s later, seeds the book again. The checked-in recordings have no restart; the hand-built outage tests above cover the same rule.

### Profiling

The five-minute SOL and BTC workload of [Replay measurements](./phoenix.md#clock-and-latency): R3, 08:50–08:55 UTC on 18 December, the checklist's signals on a one-second `ClockSampler`, one `signal_sampling` run per market, on the development machine. The binaries were built from the development build at `df555d34` (they report `-dirty` for the tests and examples not yet committed then).

| | SOL | BTC |
| --- | ---: | ---: |
| Packets (updates) | 362 (362) | 552 (553) |
| Callgrind `Ir`, release build with debug symbols, no profiling feature | 42,063,958 | 71,697,209 |
| Wall time, same binary, 20 runs (min / median / max) | 10.4 / 11.9 / 13.9 ms | 14.9 / 16.2 / 18.8 ms |
| Peak RSS | 15.7–16.2 MB | 22.0–23.4 MB |
| `MONTE_PROFILE=1`, profiling build, 4 runs: replay load / Avro read | 7.3–9.9 ms / 6.1–8.4 ms | 11.2–13.8 ms / 9.9–13.1 ms |
| Snapshot apply / `feed_apply`, average | 4.1–4.8 µs / 1.8–2.2 µs | 3.7–4.9 µs / 1.9–2.6 µs |

- **Dominant functions (self `Ir`, SOL / BTC):** `LevelArchivePlan::decode_payload` 19% / 23%, two libc functions Callgrind could not name (no symbols; most likely memory copies) 16% / 17%, zstd decompression 7% / 10%, `BTreeMap::insert` 4% / 2%, `merge_duplicate_prices` 3% / 4%. Inclusive, replay loading is 73% of SOL's instructions and CSV sampling 21%. 48% sits under the seed lookup (`newest_snapshot_ns`): it decodes the whole 15-minute segment the start falls in to find the image before the start, and the window's read then reuses those decoded rows, so a five-minute window pays for decoding the full segment. There is no Callgrind count from before the Phoenix replay changes to compare with; the `MONTE_PROFILE` times match the earlier measurement (SOL replay load 7.4 ms then).
- **Outputs:** the four plain runs, the four profiling runs and the Callgrind run wrote byte-identical CSVs per market. No optimization was made, so nothing was re-measured.
- **Live parser:** over the 18-minute storage control run below, the recorder used 2.6 s of CPU for all four markets.

### Storage throttling

Two recorders ran at once on the development machine, on the same Phoenix traffic: SOL, BTC, ETH and ORCA, 19 December 22:40:18–22:58:40 UTC (1,100 s of recording), 900-second segments with the spool on, each publishing to a local NATS stand-in that saved every envelope in the tap's format. One wrote to storage as usual (the control); the other was throttled.

- **What was throttled:** user services here cannot use the cgroup I/O controller and there was no root, so a shim loaded with `LD_PRELOAD` into the throttled recorder made every `write()`, `writev()`, `fsync()` and `fdatasync()` on a regular file under its data and spool directories wait 2 s, plus the bytes at 16 KB/s, before running. Sockets, pipes and the console were not slowed. A bandwidth cap alone would not have mattered: the four markets' archive grows by about 0.4 KB/s compressed (R3: 2.0 MB in 90 minutes), and each writer buffers rows into 1 MB (uncompressed) Avro blocks before it writes.

| | Control | Throttled |
| --- | --- | --- |
| Live stream against replay, whole run | 3,067 packets: 0 mismatches, 0 one-sided, 0 sequence gaps, 0 venue-time disagreements | 3,072 packets: same, all zero |
| Socket read to NATS publish | 0.15 ms median, 0.46 ms p99 | 0.15 ms median, 0.44 ms p99 |
| Peak RSS / CPU | 66.0 MB / 2.6 s | 66.0 MB / 2.7 s |
| Trades archived | 98, no sequence gap | 99, no sequence gap; the same trade numbers where the runs overlap |
| Longest stall of one writer thread | Not measured (no shim) | 76–82 s (a rotation's spool event takes 37 throttled writes); 10 s on the main thread at startup (the writer lock), none while recording |
| Clean shutdown | Under 1 s | 10 min 10 s |

- **Writer queue:** the shared writer has no queue counter, so the delay was taken from the write log: a row received while its writer thread was stalled waits for the stall to end. 307 of 3,081 events rows (10%) waited, 15–46 s at the median per market, 77 s at p99 and 81 s at most; the most rows queued in one stall was 84 (SOL), against 65,536 per writer before the feed thread would block. At the busiest market's rate of about one row a second, a writer would have to stall for about 18 hours to fill its queue. Nothing reached the feed thread: publish delay and memory are the same as the control's.
- **Socket read to disk:** a row reaches disk when its 1 MB block fills or its segment closes, so the block, not the queue, sets this delay, throttled or not. Throttled: BTC 78 s median and 243 s p99, SOL 119 s and 271 s; ETH (536 s median) and ORCA (666 s) fill one block per segment, written when the segment closes. The control's segments have the same block counts (BTC 3 and 5, ETH and ORCA 1).
- **Data loss:** none. Every envelope's rows are in the archive, replay builds every envelope, and neither run has a trade sequence gap.
- **Shutdown:** the throttled recorder took 10 minutes to stop cleanly: its eight writers close one after another, and each writes its spool event in 37 separate writes. The generated recorder unit allows 60 s (`TimeoutStopSec=60`) before SIGKILL, so on storage this slow a stop would leave open segments for recovery at the next start and lose the rows still in memory, as [Known Limits](#known-limits) describes for SIGKILL.
- **Segment names after a slow stop:** a segment closed after its 15-minute window ended is named for the window's end. Three of the throttled recorder's events segments (and all four funding segments) closed after 23:00 and are named 22:45–23:00, though the recorder stopped reading at 22:58:50, so replay treats the last 70 s as recorded and does not unseed there. The control's events segments are named for their close, under 4 s after their last row.
- **Two connections see different images:** the two recorders archived the same trades, but only 289 of the control's 2,983 images had a `(slot, slotIndex)` the throttled recorder also received. Phoenix appears to sample images per connection, so two recordings of one market agree trade for trade, not image for image.
- **Not tested:** more than four markets, a slow disk on a real host, and a stall long enough to fill a writer's queue.
- **Since then (S2, 20 December):** the same throttle and markets, 5 minutes of recording on the code that flushes each market's events every 5 s, closes every writer at once and writes each spool event in one write. A SIGINT at 09:07:42.744 ended the run at 09:07:48.939: 6.2 s, against 10 min 10 s. Every last segment, events and funding, is named for 09:07:42.747, when the recorder stopped reading. Each market's events file took one write per flush, 37 in the run (25 for ORCA): under the 2 s stall a flush came every 8.0 s (the 5 s interval from when the last flush returned, the next 1 s tick, then the stalled write), so on such storage a kill would lose up to about 8 s. Live stream against replay over the run's flushed segments: 1,094 packets, 0 mismatches, 0 one-sided, 0 sequence gaps. The generated unit now allows Phoenix 180 s to stop.

### Remote uploads

A recorder run with `MARKET_DATA_SEGMENT_SPOOL` set and the default 900-second segments (the storage control run, 22:40:18–22:58:40 UTC on 19 December, crossing the 22:45 boundary) wrote 16 spool events: the events and funding segment of each of the four markets closed at 22:45:00 by rotation, and the rest at shutdown. The ingest code's own row builder (`write_spool_segments_csv`, which `metadata_db.py ingest-spool` runs before `psql`) turned all 16 into `market_data_segments` rows, 0 missing, and with `psql` replaced by a stub, `ingest_segment_spool` built the upsert and acknowledged all 16 events. Rows, local paths left out:

| `instrument_id` | `stream` | Segment (UTC) | `status` | `byte_size` |
| --- | --- | --- | --- | ---: |
| `PHOENIX.SOLUSDCP` | `events` | 22:40:19.744–22:45:00.000 | `upload_pending` | 26,990 |
| `PHOENIX.SOLUSDCP` | `funding` | 22:40:19.744–22:45:00.000 | `upload_pending` | 4,974 |
| `PHOENIX.BTCUSDCP` | `events` | 22:40:19.744–22:45:00.000 | `upload_pending` | 36,024 |
| `PHOENIX.BTCUSDCP` | `funding` | 22:40:19.744–22:45:00.000 | `upload_pending` | 4,974 |
| `PHOENIX.ETHUSDCP` | `events` | 22:40:19.744–22:45:00.000 | `upload_pending` | 25,203 |
| `PHOENIX.ETHUSDCP` | `funding` | 22:40:19.744–22:45:00.000 | `upload_pending` | 4,974 |
| `PHOENIX.ORCAUSDCP` | `events` | 22:40:19.744–22:45:00.000 | `upload_pending` | 7,667 |
| `PHOENIX.ORCAUSDCP` | `funding` | 22:40:19.744–22:45:00.000 | `upload_pending` | 4,980 |
| `PHOENIX.SOLUSDCP` | `events` | 22:45:00.000–22:58:40.547 | `upload_pending` | 43,315 |
| `PHOENIX.SOLUSDCP` | `funding` | 22:45:00.000–22:58:40.552 | `upload_pending` | 4,991 |
| `PHOENIX.BTCUSDCP` | `events` | 22:45:00.000–22:58:40.554 | `upload_pending` | 45,326 |
| `PHOENIX.BTCUSDCP` | `funding` | 22:45:00.000–22:58:40.556 | `upload_pending` | 4,992 |
| `PHOENIX.ETHUSDCP` | `events` | 22:45:00.000–22:58:40.557 | `upload_pending` | 39,879 |
| `PHOENIX.ETHUSDCP` | `funding` | 22:45:00.000–22:58:40.562 | `upload_pending` | 4,991 |
| `PHOENIX.ORCAUSDCP` | `events` | 22:45:00.000–22:58:40.564 | `upload_pending` | 8,630 |
| `PHOENIX.ORCAUSDCP` | `funding` | 22:45:00.000–22:58:40.568 | `upload_pending` | 4,997 |

Each row's `object_key` is `<colo>/market-data/v1/phoenix/<stream>/<SYMBOL>USDCP/YYYY/MM/DD/<start>_<end>.avro`.

**Remote verification is pending with the Monte operator**, who has the database and object storage this needs. On a recorder host with the generated services:

1. Set `MARKET_DATA_SEGMENTS_DATABASE_URL` for `monte-spool-ingest` and `monte-catalog-upload`, and the rclone remote for `monte-catalog-upload`.
2. Run `phoenix_recorder` as `monte-recorder-phoenix` (it sets `MARKET_DATA_SEGMENT_SPOOL`) across at least one 900-second boundary.
3. Let `monte-spool-ingest` run (`metadata_db.py ingest-spool --table-name market_data_segments`), then `monte-catalog-upload` (`sync.py upload-db --verify-local-sha256 --execute`).
4. Check that `market_data_segments` has the events and funding rows of each market, with `status = 'uploaded'`: `SELECT instrument_id, stream, segment_start_ns, segment_end_ns, status FROM market_data_segments WHERE exchange = 'PHOENIX' ORDER BY segment_start_ns;`

## Known Limits

- **Venue time is whole seconds.** `timestamp` on `l2Book`, `trades` and `marketStatsV2` is whole Unix seconds. Receive minus venue time therefore measures mostly Phoenix's half-second push schedule. The fastest messages bound the true delay at about 0.1–0.3 s, and nothing finer can be measured. See [Clock and latency](./phoenix.md#clock-and-latency).
- **An older image can briefly undo a trade.** In R3, an image older than the trade but received after it undid 110 of 572 trades (104 with the image just before the trade in slot order arriving after it, 6 with an older image in the trade's own socket read). It put the traded size back until the next image at or past the trade's slot, about 0.5 s later at the median and 1.96 s at most: 0.27% of the recording's time and 0.32% of one-second clock samples. This is the documented policy, applied alike live and in replay, not a double count; the trade adjustment is unchanged. See [Trades and book alignment](./phoenix.md#trades-and-book-alignment).
- **A few prints are unexplained.** In R3, 14 of 572 trades (11 BTC, 2 SOL, 1 ORCA) printed away from the taker's touch in a way the images around them do not explain, by the rule in [Trades and book alignment](./phoenix.md#trades-and-book-alignment) (an earlier count with a rule that was not kept gave 11). They may be off-book fills such as liquidations; this is unconfirmed. In the checked-in recordings, every SOL and BTC trade is explained, and 2 of ETH's 10 are not: 1565156, a buy at 1,549.7 below the preceding image's bid of 1,551.3, and 1565159, a buy at 1,549.53 (off the tick) below the asks of the images before (1,549.6) and after (1,549.8) it. They are kept as Phoenix sent them and flagged by `phoenix_trade_alignment`.
- **Live-only: gaps are permanent.** Phoenix does not resend data. R7's restart at 13:56 lost about 5.5 s, and only an independent recording can fill such a gap.
- **After a crash, replay's unseed shares the last row's packet.** The restarted recorder names a killed segment for its last readable row, and replay unseeds at a segment's stop, so the empty book lands in that row's packet (the recovery run's BTC segment, 22:27:53.2 on 19 Dec). Live never sent it. The live stream check compares such a packet without it; replay is unchanged.
- **Funding is not on NATS.** Funding rows go only to `phoenix/funding/`. The live-stream comparisons above cover books and trades only, and funding is checked from the archive.
- **SIGKILL loses up to about the flush interval of rows.** Each market's events and mark rows are flushed every 15 s by default (`PHOENIX_EVENTS_FLUSH_SECONDS`) and funding rows one by one, so a kill loses up to about the last 15–16 s of a market's book, trade and mark rows, plus rows still queued for its writer thread (K1, at the 5 s interval then in use: at most 4.3 s). Neither is synced to disk, so a host crash can lose more. The flush has a size cost: each block is compressed on its own, and whole-book images compress far better beside each other. Re-encoding the four markets' 15-minute segments of 19 December 08:15 UTC from R10, 5 s blocks took 3.3 times the bytes of 1 MB blocks at zstd's default level (382 KB to 1.27 MB) and 4.0 times at level 19 (286 KB to 1.14 MB); ORCA, a thin market whose images rarely share a block, 14 times, ETH 2.0 times. At 15 s the four markets took 1.8 times (2.1 at level 19), at 30 s 1.4 (1.5), at 60 s 1.16 (1.23). The default is 15 s: under twice the bytes for a loss of up to about 15 s.

  | Interval | Four markets, zstd default | Level 19 | BTC | SOL | ETH | ORCA |
  | --- | ---: | ---: | ---: | ---: | ---: | ---: |
  | 1 MB blocks | 381,696 B | 285,732 B | 158,574 B | 76,245 B | 133,506 B | 13,371 B |
  | 5 s | 3.3 times | 4.0 | 2.66 | 5.09 | 2.03 | 13.87 |
  | 15 s | 1.8 times | 2.1 | 1.51 | 2.41 | 1.40 | 6.47 |
  | 30 s | 1.4 times | 1.5 | 1.19 | 1.68 | 1.21 | 4.02 |
  | 60 s | 1.16 times | 1.23 | 1.04 | 1.27 | 1.09 | 2.67 |

  The per-market columns are at zstd's default level. Mark rows were not part of this measurement; their 24–29 bytes a row were measured with a block a minute.
- **Never seen live:** a paused or delisted market, a bad level, a crossed or out-of-order image, an image without a `slotIndex`, a stats frame without a `slot` or `slotIndex`, a `bypassExecutionBand` flag of any value, a trade sequence gap, an unacked subscription or `error` frame, a 429 at startup, an anchor 429 without a `Retry-After` or with one as a date or over 15 minutes (anchor 429s with `Retry-After: 2` were seen once, at a 30-market boundary fetch before requests were spaced), a refused or partly acked stats subscription, a stats retry, a silent market's stats and its recovery, a funding writer failure, a stats stall or out-of-order stats frame, an overflowing counter, a trade price past 2^53, a funding interval other than one hour, a stale-book unseed, and a run whose first event for a market is a trade. These rest on tests only.
