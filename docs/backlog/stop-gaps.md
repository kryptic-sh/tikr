# What a stop can leave on the book

2026-12-24

`own_orders.rs`, `supervisor.rs`, `signals.rs`. Read and unit tested; not run on
a venue. The signals, the dashboard's exit and the process's exit have no test;
the [drill](../testnet-drill.md) covers them.

- A killed process cancels nothing: `kill -9`, SIGHUP, and on Windows a closed
  console or Ctrl-Break, which `signals.rs` does not listen for. A signal before
  the bots are up, as during `--clear`, kills too.
- A placement the venue has not answered when its bot is aborted has no id to
  cancel by: it is named, not cancelled. So are orders from before a run whose
  start never got its cancel-all confirmed.
- The ids are the order mirror's. An order one listing lacked is cancelled only
  once a later listing has it again, and only the latest `DROPPED_KEPT` are
  kept. A hand-made order a strategy replaced counts as the runner's own.
- If the next bot's start never gets its cancel-all through, what the bot before
  it left is no longer named at the stop.
- A bot's start still cancels every order on its symbol, the exits a stop kept
  and hand-made orders among them.
- `run_spot`, the Hyperliquid `run_live` and other callers of `run_with_resume`
  cancel nothing.
