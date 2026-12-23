//! The mainnet write gate. Every write function of this crate takes a
//! [`WritePermit`], which only [`permit`] makes, so a write that skips the gate
//! does not compile.

use tikr_venue::VenueError;

/// Proof that the gate let a write through.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WritePermit(());

/// A permit, unless mainnet writes are not `enabled`.
pub(crate) fn permit(enabled: bool) -> Result<WritePermit, VenueError> {
    if !enabled {
        return Err(VenueError::Rejected {
            reason: "mainnet writes disabled — set TIKR_MEXC_ENABLE_MAINNET=1".into(),
        });
    }
    Ok(WritePermit(()))
}
