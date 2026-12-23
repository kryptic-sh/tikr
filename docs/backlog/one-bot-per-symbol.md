# Nothing refuses two bots on one symbol

2026-12-24

A bot's start cancels every order on its symbol, and the dashboard and the
stop's own-order records are keyed by symbol, so a second bot on the same symbol
and account breaks the first. Rampage keeps one per symbol. `config::load` does
not reject two `[[bot]]` tables with one symbol, and nothing sees a second
`tikr` process (`./run` starts one per config). README.md's "one per
symbol/strategy" reads as if two strategies could share one. Found by reading.

Refusing the duplicate table at load is the small part; across processes it
needs a lock per account and symbol, or a plain statement in README.md.
