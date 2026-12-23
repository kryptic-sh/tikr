# Order handling on venues the live bot does not run

2026-12-23

`tikr` runs Binance futures bots (`venue::parse_env`) and `bagboy` on MEXC (see
[its gaps](bagboy-gaps.md)), so nothing below is reachable by it today. Found by
reading.

- **Unknown outcomes:** Spot has no `order_status`, so an unknown spot placement
  ends in a cancel-all. The Hyperliquid adapter puts no expiry on its actions,
  so one may land after `LANDING_WINDOW`, taken from Binance's `recvWindow`.
- **Replaces:** on Hyperliquid and spot, one whose old order was cancelled and
  whose placement is then refused or rate limited returns that error, and the
  mirror keeps the dead order until a reconciliation. A replaced order keeps its
  id, so a late partial fill of the old one is taken off the new one, which is
  counted too small until then.
- **Binance spot `open_orders`** answers an empty list instead of an error, so
  every reconciliation drops the mirrored orders and a strategy can quote beside
  what rests. An error instead would stop `retry_maker_exit`, which lists before
  it sends; the listing needs writing.
