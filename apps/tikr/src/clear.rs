//! What `--clear` does before it reaches the account: refuse, or wipe the
//! session data.

use std::path::Path;

use anyhow::Context as _;
use tikr_venue::VenueError;

/// Wipe the session data, the per-bot snapshots and `bagboy`'s totals
/// included. With the write `gate` closed the run is refused instead, and
/// nothing is touched.
pub fn start(gate: Result<(), VenueError>, session_dir: &Path) -> anyhow::Result<()> {
    gate.context("--clear refused, nothing was touched")?;
    match std::fs::remove_dir_all(session_dir) {
        Ok(()) => {
            tracing::info!(dir = %session_dir.display(), "--clear: wiped session data")
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            tracing::warn!(error = ?e, dir = %session_dir.display(), "--clear: could not wipe session dir")
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
