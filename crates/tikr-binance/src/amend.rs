//! Futures amends: what an amend's `quantity` counts, and what its answer says
//! of the order.
//!
//! Binance counts `quantity` from the start of the order, the filled part
//! included. Its connectors document that an amend of a partly filled order
//! cancels it when `quantity` is not above `executedQty`; that the order
//! otherwise rests `quantity` less `executedQty` is inferred from that. So an
//! amend sends what has filled and the size that is to rest. The caller says
//! what has filled, as far as its position accounts for it: a fill it has yet
//! to hear of then comes off what rests, as it will off the position. Where the
//! caller does not know, it is read from the open orders.

use std::collections::HashMap;

use serde_json::Value;
use tikr_core::{Decimal, Size};
use tikr_venue::{OrderState, VenueError};

use crate::BinanceClient;
use crate::futs::network_err;
use crate::http::read_json;
use crate::outcome::parse_order_state;
use crate::sign::append_auth_dispatch;

impl BinanceClient {
    /// `executedQty` of each open order of `symbol`, by `orderId`, from
    /// `GET /fapi/v1/openOrders` (weight 1).
    ///
    /// # Errors
    ///
    /// Nothing has been sent that changes an order, so none is
    /// [`VenueError::Unknown`].
    pub(crate) async fn listed_filled(
        &self,
        symbol: &str,
    ) -> Result<HashMap<u64, Decimal>, VenueError> {
        let signed = append_auth_dispatch(&format!("symbol={symbol}"), &self.key_material);
        let url = format!("{}/fapi/v1/openOrders?{signed}", self.rest_url);
        let resp = self
            .http
            .get(url)
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await
            .map_err(|e| network_err(e.without_url()))?;
        let body = match read_json(resp).await {
            Ok(body) => body,
            Err(VenueError::Unknown { reason, .. }) => return Err(not_sent(&reason)),
            Err(e) => return Err(e),
        };
        let Some(orders) = body.as_array() else {
            return Err(not_sent("the open orders are not a list"));
        };
        // One whose figure cannot be read is left out, never taken as zero:
        // its amend would rest less than asked.
        Ok(orders
            .iter()
            .filter_map(|order| {
                let id = order.get("orderId")?.as_u64()?;
                let filled = order.get("executedQty")?.as_str()?;
                Some((id, Decimal::from_str_exact(filled).ok()?))
            })
            .collect())
    }
}

/// What `listing`, from [`BinanceClient::listed_filled`], says has filled of
/// the order `order_id`.
///
/// # Errors
///
/// The order is not in it. It may have filled, or the venue may not list it
/// yet: an order taken for gone would get a second one beside it, so this is
/// not [`VenueError::UnknownQuote`].
pub(crate) fn filled_in(
    listing: Option<&HashMap<u64, Decimal>>,
    order_id: u64,
) -> Result<Size, VenueError> {
    listing
        .and_then(|listing| listing.get(&order_id))
        .map(|&filled| Size(filled))
        .ok_or_else(|| not_sent("the order is not among the open ones"))
}

/// The amend was not sent.
fn not_sent(reason: &str) -> VenueError {
    VenueError::Network(std::io::Error::other(format!("amend not sent: {reason}")))
}

/// Read the answer to an amend the venue took. An order it says no longer
/// rests - the amend took it off the book, or it has filled - is
/// [`VenueError::UnknownQuote`].
///
/// The answer carries the order's `status`; which one an order cancelled by the
/// amend has is not documented, so every final one counts.
pub(crate) fn still_resting(answer: &Value) -> Result<(), VenueError> {
    match parse_order_state(answer) {
        Ok(OrderState::Filled(_) | OrderState::Closed(_)) => Err(VenueError::UnknownQuote),
        // An answer without a status says nothing against it.
        Ok(OrderState::Resting(_) | OrderState::Absent) | Err(_) => Ok(()),
    }
}
