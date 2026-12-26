//! What a live bot's position may be worth.

use tikr_core::Decimal;
use tracing::{
    info,
    warn,
};

/// The account's cap on a bot's position, in quote currency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PositionCap {
    /// The account has not been read yet: a live bot sends no order that adds
    /// exposure.
    Unread,
    /// No cap is wanted.
    Off,
    /// The position may be worth this much. At zero or less a live bot sends no
    /// order that adds exposure.
    Limit(Decimal),
}

impl PositionCap {
    /// The limit, if there is one.
    pub fn limit(self) -> Option<Decimal> {
        match self {
            Self::Limit(limit) => Some(limit),
            Self::Unread | Self::Off => None,
        }
    }

    /// Why a live bot sends no order that adds exposure, if it does not.
    pub(crate) fn withholds(self) -> Option<&'static str> {
        match self {
            Self::Unread => Some("account not read yet"),
            Self::Limit(limit) if limit <= Decimal::ZERO => Some("position cap is zero"),
            Self::Off | Self::Limit(_) => None,
        }
    }

    /// Say when a change from this cap to `now` starts or stops holding a live
    /// bot's orders back.
    pub(crate) fn log_change(self, now: Self) {
        match (self.withholds(), now.withholds()) {
            (was, Some(reason)) if was != Some(reason) => {
                warn!("live: {reason} — no order that adds exposure goes out");
            }
            (Some(_), None) => info!("live: orders that add exposure may go out"),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests;
