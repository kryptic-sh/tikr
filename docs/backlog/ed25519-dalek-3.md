# Move `tikr-binance` to ed25519-dalek 3

2026-12-14

`deny.toml` ignores RUSTSEC-2026-0620, with the reason. The owner decided to
ignore it now and upgrade later. The fix is in tikr's own hands: move to
`ed25519-dalek` 3 and make the lockfile resolve `curve25519-dalek` 5.1.0 or
later (`ed25519-dalek` 3.0.0 also allows 5.0.0, which is not enough). The API
changes against `tikr-binance`'s signing code are not checked.

Done when `Cargo.lock` has no `curve25519-dalek` below 5.1.0 and the ignore is
gone.
