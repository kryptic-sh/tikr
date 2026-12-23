# Three tide configs start no bot

2026-12-23

`config/tide.auto.mainnet.toml`, `config/tide.btcusdc.mainnet.toml` and
`config/tide.top5-usdt.mainnet.toml` hold only a `[tide_auto]` table, which no
code reads and which is ignored without a word. `--clear` still acts with them;
the BNB refill does not, as it is off by default. Slice 1 of the
[refactor](../plan/02-refactor.md) makes them fail to load, so it needs this
answered first.

- (a) Delete them.
- (b) Rewrite them as `[rampage]` configs, which makes three idle mainnet
  configs trade.

Recommendation: (a). Nobody can be running them.
