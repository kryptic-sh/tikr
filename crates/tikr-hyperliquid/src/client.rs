//! HTTP client for the Hyperliquid `/info` endpoint.
//!
//! All read-side queries (snapshot, position, user fills) are POSTed as JSON
//! to a single endpoint with a `type` discriminator.

use crate::HyperliquidEnv;
use crate::exchange::quote_id_from_oid;
use crate::mapping::*;
use crate::messages::*;
use reqwest::Client as HttpClient;
use serde_json::{
    Value,
    json,
};
use tikr_core::{
    Fill,
    Position,
    Snapshot,
    Symbol,
};
use tikr_venue::{
    OpenOrder,
    OrderState,
    VenueError,
};

pub(crate) struct HyperliquidClient {
    http: HttpClient,
    info_url: String,
}

impl HyperliquidClient {
    pub(crate) fn new(env: HyperliquidEnv) -> Self {
        let info_url = match env {
            HyperliquidEnv::Mainnet => "https://api.hyperliquid.xyz/info".to_string(),
            HyperliquidEnv::Testnet => "https://api.hyperliquid-testnet.xyz/info".to_string(),
        };
        Self {
            http: HttpClient::new(),
            info_url,
        }
    }

    pub(crate) async fn snapshot(&self, symbol: &Symbol) -> Result<Snapshot, VenueError> {
        let body = json!({ "type": "l2Book", "coin": symbol.base.0.as_ref() });
        let resp = self
            .http
            .post(&self.info_url)
            .json(&body)
            .send()
            .await
            .map_err(network_err)?;
        let push: L2BookPush = resp.json().await.map_err(internal_err)?;
        Ok(l2_to_snapshot(symbol, &push))
    }

    pub(crate) async fn position(
        &self,
        symbol: &Symbol,
        user: &str,
    ) -> Result<Position, VenueError> {
        let body = json!({ "type": "clearinghouseState", "user": user });
        let resp = self
            .http
            .post(&self.info_url)
            .json(&body)
            .send()
            .await
            .map_err(network_err)?;
        let state: ClearinghouseStateResp = resp.json().await.map_err(internal_err)?;
        Ok(position_from_clearinghouse(symbol, &state))
    }

    pub(crate) async fn user_fills_since(
        &self,
        user: &str,
        coin: &str,
        since_ts: u64,
    ) -> Result<Vec<Fill>, VenueError> {
        let body = json!({ "type": "userFills", "user": user });
        let resp = self
            .http
            .post(&self.info_url)
            .json(&body)
            .send()
            .await
            .map_err(network_err)?;
        let entries: Vec<UserFillEntry> = resp.json().await.map_err(internal_err)?;
        Ok(entries
            .iter()
            .filter(|f| {
                f.coin.eq_ignore_ascii_case(coin) && f.time.saturating_mul(1_000_000) >= since_ts
            })
            .map(fill_from_user_fill)
            .collect())
    }

    /// Look an order up by the cloid it was sent with (`orderStatus`).
    pub(crate) async fn order_status(
        &self,
        user: &str,
        cloid: &str,
    ) -> Result<OrderState, VenueError> {
        let body = json!({ "type": "orderStatus", "user": user, "oid": cloid });
        let resp = self
            .http
            .post(&self.info_url)
            .json(&body)
            .send()
            .await
            .map_err(network_err)?;
        let status = resp.status();
        if status.as_u16() == 429 {
            return Err(VenueError::RateLimited {
                retry_after_ms: 1000,
            });
        }
        // Only a refusal is an answer: the runner asks again, for as long as
        // it takes, for anything that is not.
        if status.is_client_error() && status.as_u16() != 408 {
            return Err(VenueError::Rejected {
                reason: format!("orderStatus: HTTP {status}"),
            });
        }
        let unanswered = |reason: String| VenueError::Unknown {
            reason,
            client_id: None,
        };
        if !status.is_success() {
            return Err(unanswered(format!("orderStatus: HTTP {status}")));
        }
        let body: Value = resp
            .json()
            .await
            .map_err(|e| unanswered(format!("orderStatus: {e}")))?;
        parse_order_status(&body)
    }

    /// Fetch the user's currently-resting orders for `symbol`.
    ///
    /// Queries the account-wide `openOrders` list and filters to the requested
    /// coin before mapping — mirroring [`user_fills_since`](Self::user_fills_since),
    /// the account response is not symbol-scoped.
    pub(crate) async fn open_orders(
        &self,
        symbol: &Symbol,
        user: &str,
    ) -> Result<Vec<OpenOrder>, VenueError> {
        let coin = symbol.base.0.as_ref();
        let body = json!({ "type": "openOrders", "user": user });
        let resp = self
            .http
            .post(&self.info_url)
            .json(&body)
            .send()
            .await
            .map_err(network_err)?;
        let entries: Vec<OpenOrderEntry> = resp.json().await.map_err(internal_err)?;
        Ok(entries
            .iter()
            .filter(|e| e.coin.eq_ignore_ascii_case(coin))
            .map(|e| open_order_from_entry(symbol, e))
            .collect())
    }
}

fn parse_order_status(body: &Value) -> Result<OrderState, VenueError> {
    let unexpected = || {
        VenueError::Internal(Box::new(std::io::Error::other(format!(
            "unexpected orderStatus response: {body}"
        ))))
    };
    match body.get("status").and_then(Value::as_str) {
        Some("unknownOid") => Ok(OrderState::Absent),
        Some("order") => {
            let oid = body.pointer("/order/order/oid").and_then(Value::as_u64);
            let status = body.pointer("/order/status").and_then(Value::as_str);
            let (Some(oid), Some(status)) = (oid, status) else {
                return Err(unexpected());
            };
            let id = quote_id_from_oid(oid);
            // Every status but these two is final: `canceled`, `rejected` and
            // their variants.
            Ok(match status {
                "open" | "triggered" => OrderState::Resting(id),
                "filled" => OrderState::Filled(id),
                _ => OrderState::Closed(id),
            })
        }
        _ => Err(unexpected()),
    }
}

fn network_err(e: reqwest::Error) -> VenueError {
    VenueError::Network(std::io::Error::other(e.without_url()))
}

fn internal_err(e: reqwest::Error) -> VenueError {
    VenueError::Internal(Box::new(e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange::unknown_tests::{
        Reply,
        listener,
    };
    use std::time::Duration;

    #[tokio::test]
    async fn a_lookup_with_no_answer_is_told_from_a_refused_one() {
        let ask = async |reply: Reply| {
            let client = HyperliquidClient {
                http: HttpClient::builder()
                    .no_proxy()
                    .timeout(Duration::from_secs(5))
                    .build()
                    .unwrap(),
                info_url: listener(reply).await,
            };
            client.order_status("0x0", "0x1").await.unwrap_err()
        };
        for reply in [
            Reply::Answer("502 Bad Gateway", ""),
            Reply::Answer("200 OK", "not json"),
        ] {
            let error = ask(reply).await;
            assert!(
                matches!(error, VenueError::Unknown { .. }),
                "{reply:?}: {error:?}"
            );
        }
        let error = ask(Reply::Answer("400 Bad Request", "")).await;
        assert!(matches!(error, VenueError::Rejected { .. }), "{error:?}");
    }

    #[tokio::test]
    async fn a_read_that_fails_keeps_its_cause_without_the_url() {
        let client = HyperliquidClient {
            http: HttpClient::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            info_url: "http://127.0.0.1:9/info".into(),
        };
        let error = client.order_status("0x0", "0x1").await.unwrap_err();
        assert!(
            !format!("{error:?}").contains(&client.info_url),
            "{error:?}"
        );
        assert!(
            matches!(&error, VenueError::Network(e)
                if e.get_ref().is_some_and(|e| e.is::<reqwest::Error>())),
            "{error:?}"
        );
    }

    #[test]
    fn an_order_status_answer_says_where_the_order_is() {
        let status = |status: &str| {
            let body = json!({
                "status": "order",
                "order": { "order": { "oid": 42 }, "status": status },
            });
            parse_order_status(&body).unwrap()
        };
        let id = quote_id_from_oid(42);
        assert_eq!(status("open"), OrderState::Resting(id));
        assert_eq!(status("filled"), OrderState::Filled(id));
        assert_eq!(status("canceled"), OrderState::Closed(id));
        assert_eq!(
            parse_order_status(&json!({ "status": "unknownOid" })).unwrap(),
            OrderState::Absent
        );
        assert!(parse_order_status(&json!({ "status": "other" })).is_err());
    }
}
