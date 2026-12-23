//! The mainnet write gate. Every write function of this crate takes a
//! [`WritePermit`], which only [`permit`] makes, so a write that skips the gate
//! does not compile.

use tikr_venue::VenueError;

use crate::BinanceEnv;

/// Proof that the gate let a write through.
#[derive(Clone, Copy)]
pub(crate) struct WritePermit(());

/// Whether writes on `env` are enabled: on testnet always, on mainnet only with
/// `TIKR_BINANCE_ENABLE_MAINNET=1`.
pub(crate) fn writes_enabled(env: BinanceEnv) -> bool {
    !env.is_mainnet() || std::env::var("TIKR_BINANCE_ENABLE_MAINNET").as_deref() == Ok("1")
}

/// A permit, unless `env` is mainnet and its writes are not `enabled`.
pub(crate) fn permit(env: BinanceEnv, enabled: bool) -> Result<WritePermit, VenueError> {
    if env.is_mainnet() && !enabled {
        return Err(VenueError::Rejected {
            reason: "mainnet writes disabled — set TIKR_BINANCE_ENABLE_MAINNET=1".into(),
        });
    }
    Ok(WritePermit(()))
}

#[cfg(test)]
mod tests;
