# `--clear` goes on after a failure

2026-12-24

The session data is wiped first. If the open orders cannot be listed, the
account-wide cancel is skipped; if the positions cannot be listed, the flatten
is; a failed cancel or close leaves what it was for. Each is a warning and the
bots start, a fixed bot trying its own symbol once more
(`flatten_all_open_positions` in `main.rs`, `clear.rs`). Found by reading.

The other behaviour is to stop the run and say what is left.
