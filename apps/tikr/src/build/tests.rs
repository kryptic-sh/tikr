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

#[tokio::test]
async fn a_bot_with_its_own_cap_still_waits_for_the_account() {
    let (account, account_rx) = watch::channel(PositionCap::Unread);
    let mut own = without_account_limit(account_rx);
    assert_eq!(*own.borrow(), PositionCap::Unread);

    let limit = |limit: i64| PositionCap::Limit(Decimal::from(limit));
    for (read, wanted) in [(limit(100), PositionCap::Off), (limit(0), limit(0))] {
        account.send(read).unwrap();
        own.changed().await.unwrap();
        assert_eq!(*own.borrow_and_update(), wanted);
    }
}
