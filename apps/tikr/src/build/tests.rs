use super::*;

fn limit(bot: &str) -> usize {
    let cfg: BotConfig = toml::from_str(bot).expect("a bot config");
    max_open_orders_for(&cfg)
}

/// A sweep limit under what the strategy keeps resting cancels its exits.
#[test]
fn the_sweep_allows_what_each_strategy_keeps_resting() {
    let bot = |strategy: &str| format!("symbol = \"BTCUSDT\"\nstrategy = \"{strategy}\"\n");
    for off in ["simple-gap", "sgap", "ladder-reentry", "lr"] {
        assert_eq!(limit(&bot(off)), 0, "{off}: the sweep is off");
    }
    let entries = format!(
        "{}[micro_mean_reversion]\nmax_open_entries = 3\n",
        bot("micro-mean-reversion")
    );
    assert_eq!(limit(&entries), 6);
    assert_eq!(limit(&bot("glft")), 2);
}
