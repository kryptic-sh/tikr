# `bagboy`'s counts and cancels

2026-12-24

Read; not run on MEXC, which has no testnet. `spawn_bagboy`'s own loop has no
test (its `Ledger`, its cancel and its client have).

- The MEXC adapter reports a timeout as `Network` and a 5xx as a refusal, not as
  `Unknown`. `bagboy`, its only caller in `tikr`, treats both as an order that
  may rest (`may_rest`).
- A buy whose placement failed is cancelled by id at a stop for `UNSURE_AGE`,
  and forgotten after. How late MEXC lists an order, or one it had not answered
  for can still land, is not verified, nor what it answers to a cancel of an
  order it never got.
- A buy and a sale between two looks at the balance net out, and only the gain
  is counted. A fall is taken once a second reading agrees, so two bad readings
  in a row are believed, and so is one followed by a real sale: the difference
  then counts as bought.
- A reached cap, or a state that cannot be read or saved, calls `cancel_all`,
  which takes hand-made orders too.
