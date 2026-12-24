//! Optional statistics feed. Its connection and restart boundary are
//! independent of the order book and trade recorder.
fn main() -> anyhow::Result<()> {
    eprintln!("{}", monte_core::startup_line!());
    monte_market_data::feed_thread::run(monte_market_data::phoenix::run_stats_from_env())
}
