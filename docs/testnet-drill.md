# The testnet drill

The procedure run on Binance futures testnet before live use, and again after
the refactor slices that [the plan](plan/02-refactor.md) names. It checks what a
person sees when `tikr` starts, stops and clears
([order rules](order-rules.md)). Written for Linux and macOS.

## Before anything is started

- **No live `tikr` runs on this machine**: `pgrep -x tikr` prints nothing
  (`./run` starts the same binary). Steps 5 and 8 also cut the network.
- Make a key on <https://testnet.binancefuture.com>. `tikr` reads
  `TIKR_BINANCE_FUTURES_API_KEY` with `TIKR_BINANCE_FUTURES_API_SECRET`, or with
  `TIKR_BINANCE_FUTURES_KEY_TYPE=ed25519` and
  `TIKR_BINANCE_FUTURES_PRIVATE_KEY_PATH`. Mainnet uses the same names.
- In the bash or zsh shell you start from, export the testnet key under those
  names, and `export TIKR_BINANCE_ENABLE_MAINNET=0`. With the secret form,
  export `TIKR_BINANCE_FUTURES_KEY_TYPE=hmac` too: with `ed25519` from a `.env`,
  the testnet key is signed for with the live PEM key. `tikr` loads `.env`,
  which may set any of these; a variable the shell already has wins over it.
  Mainnet writes need exactly `1`. A new shell needs the exports again.
- Copy `config/micro-mean-reversion.toml` to `~/tikr-drill.toml`. Keep only
  symbols the testnet lists. Add no `key_file` and no `[bagboy]` table (MEXC has
  no testnet).
- `grep '^env' ~/tikr-drill.toml` prints exactly `env = "futures-testnet"`.
  `--check` does not prove this: it prints `config OK` for a mainnet or a
  misspelt `env` too.
- `cargo build --release -p tikr`, then
  `target/release/tikr --config ~/tikr-drill.toml --check` prints `config OK`.
  Never start it without `--config`: the root `config.toml` is mainnet.

## How to start and stop it

**Run** means this, from the repository's root, with the log followed in a
second terminal:

```bash
sh -c 'echo $$ > ~/tikr-drill.pid
  exec target/release/tikr --config "$HOME/tikr-drill.toml" --headless \
    > ~/tikr-drill.log'
```

Start the binary itself, not `cargo run` or `./run`, so that signals reach it.
Signal only the process started here: before any `kill`,
`ps -p "$(cat ~/tikr-drill.pid)" -o args=` must name `tikr-drill.toml`. To
**stop** it is `kill "$(cat ~/tikr-drill.pid)"`. "Exchange" is the testnet's web
page: Open Orders, Positions and balances. **Cut the network** means this
machine's own connection, not the router's.

## When a step goes wrong

Stop the drill at the first step that does not show what it says. Stop the
process (again after a second if it stays), cancel every order and close every
position by hand on the testnet page, keep the log, and write what happened as a
backlog item. Start again from the top once it is understood.

## Steps

1. **Start flat**, with no orders. Run. In the first `account balance poll` line
   that has `wallet_usd` (a failed one says `account balance poll failed`),
   `breakdown` lists the balances the testnet page shows: if not, stop at once.
   No `live: order placed` line comes before it; orders appear on the exchange
   once the price moves enough.
2. **SIGTERM** (`kill "$(cat ~/tikr-drill.pid)"`). The terminal says
   `tikr: stopping bots and cancelling the orders that add exposure`; the
   process ends within about twenty seconds; entries are gone from the exchange
   and a reduce-only exit, if there was one, still rests.
3. **Start with a position.** With `tikr` stopped, open a small DOGEUSDT
   position by hand with a market order, run. The log says `position preserved`;
   one reduce-only order for the position's size rests on the closing side. An
   entry the strategy places on that side first can take its place (a known
   gap).
4. **Ctrl-C once**, with a position and orders. As step 2; the exchange keeps
   the exit and the position. A position without an exit is named in the
   terminal.
5. **Ctrl-C twice.** Run. With entry orders resting, cut the network, press
   Ctrl-C, wait two seconds, press it again. It says
   `asked again, not waiting for the bots`, lists each order that
   `may still be open` and exits at once. Restore the network: those orders are
   on the exchange; cancel them there. A second press within a second is
   ignored.
6. **`:q` in the dashboard.** Run
   `target/release/tikr --config ~/tikr-drill.toml`, type `:q` and Enter (a bare
   `q` does nothing). The terminal is restored and the exchange looks as after
   step 2.
7. **Closed stderr.** Run it this way, then press Ctrl-C, which ends `tee` too:

   ```bash
   sh -c 'echo $$ > ~/tikr-drill.pid
     exec target/release/tikr --config "$HOME/tikr-drill.toml" --headless 2>&1' |
     tee ~/tikr-drill.log
   ```

   Within about twenty seconds `ps -p "$(cat ~/tikr-drill.pid)"` lists no
   process, and the exchange looks as after step 2.

8. **Cut network during a cancel.** Run. With entry orders resting, cut the
   network, press Ctrl-C once. `tikr` ends within about twenty seconds and names
   each order as `may still be open: its cancel was not confirmed`; with the
   network back, the exchange still has them. Cancel them there.
9. **Restart with orders resting.** Run, put one limit order of your own on a
   configured symbol, then `kill -9 "$(cat ~/tikr-drill.pid)"`: every order
   stays on the exchange. Run. All orders on each configured symbol are
   cancelled, yours included, the position is unchanged, and a symbol with a
   position gets one reduce-only exit and no second one. Stop.
10. **`--clear --check`.** With `tikr` stopped, a position and resting orders
    made by hand, one of them on a symbol not in the config,
    `target/release/tikr --config ~/tikr-drill.toml --clear --check` prints
    `config OK` and exits; the exchange and `~/.cache/tikr` (or
    `$XDG_CACHE_HOME/tikr`) are unchanged.
11. **`--clear`.** It closes the whole account, so check again that
    `grep '^env' ~/tikr-drill.toml` prints `env = "futures-testnet"` and that
    `echo "$TIKR_BINANCE_ENABLE_MAINNET"` prints `0`. Run with `--clear` added.
    The log shows `wiped session data`,
    `cancelling all open orders before flatten` and `flatten position`; the
    whole account has no order and no position, the hand-made ones included;
    then the bots start. Do not press Ctrl-C during the clear: a signal there
    kills. Stop it once they run.

## Afterwards

Close the shell, so the exports go with it. If `.env` was changed for the drill,
put the live key back deliberately.
