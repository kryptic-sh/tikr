//! MEXC Spot REST adapter.
//!
//! Minimum surface for the **bagboy** accumulator: place a single
//! LIMIT BUY at best_bid, cancel it when the book moves, refill when
//! filled. No WS yet — fills detected via `openOrders` polling.
//!
//! Authentication: HMAC-SHA256 over the query string. Pattern matches
//! Binance Spot exactly. Env vars expected:
//! - `MEXC_API_KEY`
//! - `MEXC_API_SECRET`
//!
//! Mainnet write gate: `TIKR_MEXC_ENABLE_MAINNET=1` (mirrors the
//! Binance convention so accidental real-money trades require an
//! explicit env flip). Writes go through [`MexcClient`] only: the write
//! functions of [`spot`] are crate-private and each takes a permit that only the
//! gate makes.

mod gate;
pub mod sign;
pub mod spot;

use std::sync::Arc;
use std::time::Duration;

use reqwest::Client as HttpClient;
use tikr_core::QuoteId;
use tikr_venue::VenueError;

/// Connect and request timeout of every call. reqwest has none by default, and
/// one stalled request would hold up whoever waits for it, a stop's cancels
/// included.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

fn new_http_client() -> HttpClient {
    HttpClient::builder()
        .connect_timeout(HTTP_TIMEOUT)
        .timeout(HTTP_TIMEOUT)
        .build()
        .expect("reqwest client build")
}

/// Holds the credentials + reqwest client shared across REST calls.
#[derive(Clone)]
pub struct MexcClient {
    pub http: HttpClient,
    pub base_url: String,
    pub api_key: Arc<String>,
    pub api_secret: Arc<String>,
    mainnet_writes_enabled: bool,
}

impl MexcClient {
    /// Construct against the standard mainnet endpoint.
    ///
    /// Write operations (place, cancel, cancel_all) are gated behind
    /// `TIKR_MEXC_ENABLE_MAINNET=1` — without it every write call returns
    /// [`VenueError::Rejected`] before any network I/O.
    pub fn new(api_key: String, api_secret: String) -> Self {
        let mainnet_writes_enabled =
            std::env::var("TIKR_MEXC_ENABLE_MAINNET").as_deref() == Ok("1");
        Self {
            http: new_http_client(),
            base_url: "https://api.mexc.com".to_string(),
            api_key: Arc::new(api_key),
            api_secret: Arc::new(api_secret),
            mainnet_writes_enabled,
        }
    }

    /// Internal constructor with explicit gate flag, for testing.
    #[allow(dead_code)]
    pub(crate) fn new_with_mainnet_gate(
        api_key: String,
        api_secret: String,
        mainnet_writes_enabled: bool,
    ) -> Self {
        Self {
            http: new_http_client(),
            base_url: "https://api.mexc.com".to_string(),
            api_key: Arc::new(api_key),
            api_secret: Arc::new(api_secret),
            mainnet_writes_enabled,
        }
    }

    /// Refuse write calls when mainnet writes are disabled.
    fn check_mainnet_gate(&self) -> Result<gate::WritePermit, VenueError> {
        gate::permit(self.mainnet_writes_enabled)
    }

    pub async fn place_limit_buy(
        &self,
        symbol: &str,
        price: &str,
        quantity: &str,
        client_order_id: &str,
    ) -> Result<QuoteId, VenueError> {
        let permit = self.check_mainnet_gate()?;
        spot::place_limit_order(
            permit,
            &self.http,
            &self.base_url,
            &self.api_key,
            &self.api_secret,
            symbol,
            tikr_core::Side::Bid,
            price,
            quantity,
            client_order_id,
        )
        .await
    }

    pub async fn cancel_order(
        &self,
        symbol: &str,
        client_order_id: &str,
    ) -> Result<(), VenueError> {
        let permit = self.check_mainnet_gate()?;
        spot::cancel_order(
            permit,
            &self.http,
            &self.base_url,
            &self.api_key,
            &self.api_secret,
            symbol,
            client_order_id,
        )
        .await
    }

    pub async fn cancel_all(&self, symbol: &str) -> Result<(), VenueError> {
        let permit = self.check_mainnet_gate()?;
        spot::cancel_all_orders(
            permit,
            &self.http,
            &self.base_url,
            &self.api_key,
            &self.api_secret,
            symbol,
        )
        .await
    }

    pub async fn book_ticker(&self, symbol: &str) -> Result<spot::SpotBookTicker, VenueError> {
        spot::get_book_ticker(&self.http, &self.base_url, symbol).await
    }

    pub async fn balance(&self, asset: &str) -> Result<spot::SpotBalance, VenueError> {
        spot::get_balance(
            &self.http,
            &self.base_url,
            &self.api_key,
            &self.api_secret,
            asset,
        )
        .await
    }

    pub async fn symbol_filters(&self, symbol: &str) -> Result<spot::SymbolFilters, VenueError> {
        spot::get_symbol_filters(&self.http, &self.base_url, symbol).await
    }

    pub async fn open_orders(&self, symbol: &str) -> Result<Vec<spot::OpenOrder>, VenueError> {
        spot::get_open_orders(
            &self.http,
            &self.base_url,
            &self.api_key,
            &self.api_secret,
            symbol,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mainnet_gate_refuses_when_disabled() {
        let client = MexcClient::new_with_mainnet_gate("k".into(), "s".into(), false);
        let result = client.check_mainnet_gate();
        assert!(matches!(result, Err(VenueError::Rejected { .. })));
        assert_eq!(
            result.unwrap_err().to_string(),
            "venue rejected: mainnet writes disabled — set TIKR_MEXC_ENABLE_MAINNET=1"
        );
    }

    #[test]
    fn mainnet_gate_allows_when_enabled() {
        let client = MexcClient::new_with_mainnet_gate("k".into(), "s".into(), true);
        assert!(client.check_mainnet_gate().is_ok());
    }

    use tokio::io::{
        AsyncReadExt,
        AsyncWriteExt,
    };
    use tokio::net::TcpListener;

    /// Made up, and what no error may hold.
    const API_KEY: &str = "madeup-api-key";
    const SECRET: &str = "madeup-secret";

    fn client(url: String) -> MexcClient {
        let mut client = MexcClient::new_with_mainnet_gate(API_KEY.into(), SECRET.into(), true);
        client.http = HttpClient::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        client.base_url = url;
        client
    }

    /// Answer every request with `response`, or close without a word on an
    /// empty one.
    async fn answering(response: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = [0u8; 4096];
                let _ = socket.read(&mut request).await;
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        url
    }

    /// Every kind of signed request, each failing.
    async fn signed_failures(client: &MexcClient) -> Vec<VenueError> {
        vec![
            client
                .place_limit_buy("BTCUSDT", "1", "1", "id")
                .await
                .unwrap_err(),
            client.cancel_order("BTCUSDT", "id").await.unwrap_err(),
            client.cancel_all("BTCUSDT").await.unwrap_err(),
            client.balance("BTC").await.unwrap_err(),
            client.open_orders("BTCUSDT").await.unwrap_err(),
        ]
    }

    /// `error` as `{e}`, `{e:#}` and `{e:?}` show it.
    fn shown(error: &VenueError) -> String {
        format!("{error}\n{error:#}\n{error:?}")
    }

    #[tokio::test]
    async fn a_signed_request_that_fails_shows_no_signature() {
        // Refused, closed without a word, and cut off in the body.
        let cut = "HTTP/1.1 200 OK\r\ncontent-length: 9\r\nconnection: close\r\n\r\n{";
        for url in [
            "http://127.0.0.1:9".to_string(),
            answering("").await,
            answering(cut).await,
        ] {
            for error in signed_failures(&client(url)).await {
                let text = shown(&error);
                assert!(!text.contains("signature="), "{text}");
                assert!(!text.contains(API_KEY), "{text}");
                assert!(!text.contains(SECRET), "{text}");
                // The cause stays.
                assert!(
                    matches!(&error, VenueError::Network(e)
                        if e.get_ref().is_some_and(|e| e.is::<reqwest::Error>())),
                    "{text}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_mexc_error_page_that_quotes_a_request_is_left_out() {
        let page = "HTTP/1.1 502 Bad Gateway\r\nconnection: close\r\n\r\n\
                    no upstream for /api/v3/account?signature=0badc0de";
        for error in signed_failures(&client(answering(page).await)).await {
            let text = shown(&error);
            assert!(!text.contains("0badc0de"), "{text}");
            assert!(text.contains("502"), "{text}");
        }
    }

    #[tokio::test]
    async fn a_mexc_error_message_that_quotes_a_request_is_left_out() {
        for reply in [
            "HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n\
             {\"code\":700002,\"msg\":\"bad: ?signature=0badc0de\"}",
            "HTTP/1.1 400 Bad Request\r\nconnection: close\r\n\r\n\
             {\"code\":700002,\"msg\":\"bad: ?signature=0badc0de\"}",
        ] {
            let client = client(answering(reply).await);
            let text = shown(&client.cancel_order("BTCUSDT", "id").await.unwrap_err());
            assert!(!text.contains("0badc0de"), "{text}");
            assert!(text.contains("700002"), "{text}");
        }
    }
}
