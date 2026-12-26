//! Writes whose outcome Binance did not tell, and the lookup that settles a
//! placement.

use std::fmt::Display;

use reqwest::Client as HttpClient;
use serde_json::Value;
use tikr_core::QuoteId;
use tikr_venue::{
    OrderState,
    VenueError,
};
use uuid::Uuid;

use crate::http::{
    network_err,
    read_json,
};
use crate::sign::{
    BinanceKeyMaterial,
    append_auth_dispatch,
};

/// A request that may or may not have been carried out.
pub(crate) fn unknown(reason: impl Display) -> VenueError {
    VenueError::Unknown {
        reason: reason.to_string(),
        client_id: None,
    }
}

/// The error of a write that got no response. Only a connection that was never
/// made shows that Binance did not get it.
pub(crate) fn send_err(e: reqwest::Error) -> VenueError {
    if e.is_connect() || e.is_builder() {
        network_err(e)
    } else {
        // The URL carries the signature.
        unknown(format!("no response: {:?}", e.without_url()))
    }
}

/// `GET /fapi/v1/order` by `origClientOrderId` (weight 1).
pub(crate) async fn order_status(
    http: &HttpClient,
    base_url: &str,
    api_key: &str,
    key_material: &BinanceKeyMaterial,
    symbol: &str,
    client_order_id: &str,
) -> Result<OrderState, VenueError> {
    let params = format!("symbol={symbol}&origClientOrderId={client_order_id}");
    let signed = append_auth_dispatch(&params, key_material);
    let resp = http
        .get(format!("{base_url}/fapi/v1/order?{signed}"))
        .header("X-MBX-APIKEY", api_key)
        .send()
        .await
        .map_err(network_err)?;
    match read_json(resp).await {
        Ok(body) => parse_order_state(&body),
        // -2013: order does not exist.
        Err(VenueError::UnknownQuote) => Ok(OrderState::Absent),
        Err(e) => Err(e),
    }
}

pub(crate) fn parse_order_state(body: &Value) -> Result<OrderState, VenueError> {
    let order_id = body.get("orderId").and_then(Value::as_u64);
    let status = body.get("status").and_then(Value::as_str);
    let (Some(order_id), Some(status)) = (order_id, status) else {
        return Err(unexpected(body));
    };
    let id = QuoteId::from_uuid(Uuid::from_u128(u128::from(order_id)));
    match status {
        "NEW" | "PARTIALLY_FILLED" => Ok(OrderState::Resting(id)),
        "FILLED" => Ok(OrderState::Filled(id)),
        "CANCELED" | "EXPIRED" | "EXPIRED_IN_MATCH" | "REJECTED" => Ok(OrderState::Closed(id)),
        _ => Err(unexpected(body)),
    }
}

fn unexpected(body: &Value) -> VenueError {
    VenueError::Internal(Box::new(std::io::Error::other(format!(
        "futures order lookup: unexpected response: {body}"
    ))))
}

#[cfg(test)]
pub(crate) mod tests;
