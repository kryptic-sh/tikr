//! Binance userDataStream: listenKey lifecycle (futures) + spot WS-API path.
//!
//! ## Architecture
//!
//! ### Spot (WS-API, post-2026-02-20 deprecation)
//!
//! The REST `POST /api/v3/userDataStream` listenKey endpoint was deprecated on
//! 2026-02-20 and returns HTTP 410 Gone. Spot now uses the Binance Spot
//! WebSocket API (`wss://ws-api.testnet.binance.vision/ws-api/v3`):
//!
//! 1. Connect to the WS-API endpoint.
//! 2. Send `session.logon` (Ed25519-signed — **only Ed25519 is supported**).
//! 3. After logon ack, send `userDataStream.subscribe`.
//! 4. Events flow on the same connection, wrapped:
//!    `{"subscriptionId": N, "event": {"e": "executionReport", ...}}`.
//!
//! On WS disconnect: full reconnect (new `session.logon` + `subscribe`).
//! No keepalive needed (no listenKey to extend).
//!
//! ### Futures (unchanged)
//!
//! 1. [`mint_listen_key`] — POST to mint a new listenKey. 60-min server expiry.
//! 2. [`keepalive_listen_key`] — PUT to extend the key. Called every 20 min.
//! 3. [`subscribe_user_data_stream`] — for futures: spawns a WS task +
//!    keepalive task using the listenKey path.
//!
//! On WS disconnect the WS task mints a **fresh** listenKey (never reuses a
//! stale key) and reconnects.
//!
//! ## listenKey endpoints (futures only)
//!
//! | Product | Mint | Keepalive |
//! |---------|------|-----------|
//! | Futures | `POST /fapi/v1/listenKey` | `PUT /fapi/v1/listenKey?listenKey=…` |
//!
//! ## Fill parsing
//!
//! - Spot WS-API: `executionReport` inside `{"subscriptionId":N,"event":{...}}`.
//! - Futures: `ORDER_TRADE_UPDATE` event with `.o.X=FILLED`.

use futures::SinkExt;
use futures::stream::StreamExt;
use reqwest::Client as HttpClient;
use serde::Deserialize;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tikr_core::{
    Asset,
    Decimal,
    Fill,
    MarketKind,
    Notional,
    Price,
    QuoteId,
    Side,
    Size,
    Timestamp,
};
use tikr_venue::VenueError;
use tokio::net::TcpStream;
use tokio::sync::{
    Mutex,
    mpsc,
    watch,
};
use tokio_tungstenite::{
    MaybeTlsStream,
    WebSocketStream,
    connect_async,
    tungstenite::Message,
};
use tracing::{
    Instrument,
    debug,
    info,
    warn,
};
use uuid::Uuid;

use crate::BinanceEnv;
use crate::errors::code_and_msg;
use crate::http::network_err;
use crate::sign::{
    BinanceKeyMaterial,
    sign_query_ed25519,
    timestamp_ms,
};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// How often to fire a listenKey keepalive PUT (20 min in ms).
pub const KEEPALIVE_INTERVAL_MS: u64 = 20 * 60 * 1000;

// ---------------------------------------------------------------------------
// listenKey management
// ---------------------------------------------------------------------------

/// Mint a new listenKey for the given environment.
///
/// Returns the raw listenKey string (no expiry info).
pub async fn mint_listen_key(
    http: &HttpClient,
    env: BinanceEnv,
    api_key: &str,
) -> Result<String, VenueError> {
    mint_at(http, listen_key_url(env), api_key).await
}

/// [`mint_listen_key`] at `url`.
async fn mint_at(http: &HttpClient, url: &str, api_key: &str) -> Result<String, VenueError> {
    let resp = http
        .post(url)
        .header("X-MBX-APIKEY", api_key)
        .send()
        .await
        .map_err(network_err)?;

    // `read_json` maps 429/418/403 to RateLimited (honoring Retry-After) and
    // other non-2xx to typed errors, so an HTML error body never reaches the
    // JSON parser as an opaque Internal error.
    let body: serde_json::Value = crate::http::read_json(resp).await?;

    let key = body
        .get("listenKey")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            // Not the whole reply: it may hold the key in another shape.
            VenueError::Internal(Box::new(std::io::Error::other(format!(
                "mint_listen_key: missing listenKey in response ({})",
                code_and_msg(&body)
            ))))
        })?;

    Ok(key.to_string())
}

/// Extend the expiry of an existing listenKey (PUT).
pub async fn keepalive_listen_key(
    http: &HttpClient,
    env: BinanceEnv,
    api_key: &str,
    listen_key: &str,
) -> Result<(), VenueError> {
    keepalive_at(http, listen_key_url(env), api_key, listen_key).await
}

/// [`keepalive_listen_key`] at `url`.
async fn keepalive_at(
    http: &HttpClient,
    url: &str,
    api_key: &str,
    listen_key: &str,
) -> Result<(), VenueError> {
    let resp = http
        .put(format!("{url}?listenKey={listen_key}"))
        .header("X-MBX-APIKEY", api_key)
        .send()
        .await
        .map_err(network_err)?;

    // A keepalive failure (e.g. 400 "listenKey does not exist") must surface
    // as an error — swallowing it leaves the stream silently dead until the
    // 60-min expiry forces a reconnect.
    crate::http::read_body(resp).await?;
    Ok(())
}

fn listen_key_url(env: BinanceEnv) -> &'static str {
    match env {
        BinanceEnv::SpotTestnet => "https://testnet.binance.vision/api/v3/userDataStream",
        BinanceEnv::SpotMainnet => "https://api.binance.com/api/v3/userDataStream",
        BinanceEnv::FuturesTestnet => "https://testnet.binancefuture.com/fapi/v1/listenKey",
        BinanceEnv::FuturesMainnet => "https://fapi.binance.com/fapi/v1/listenKey",
    }
}

fn ws_base_url(env: BinanceEnv) -> &'static str {
    match env {
        BinanceEnv::SpotTestnet => "wss://testnet.binance.vision/ws",
        BinanceEnv::SpotMainnet => "wss://stream.binance.com:9443/ws",
        BinanceEnv::FuturesTestnet => "wss://stream.binancefuture.com/ws",
        // Mainnet Futures user data stream moved under `/private/` (per
        // 2026 docs). The legacy `/ws/` path still accepts connections
        // but delivers no ORDER_TRADE_UPDATE events — silent failure
        // mode that wasted hours of debugging.
        BinanceEnv::FuturesMainnet => "wss://fstream.binance.com/private/ws",
    }
}

// ---------------------------------------------------------------------------
// Spot WS-API (session.logon + userDataStream.subscribe)
// ---------------------------------------------------------------------------

/// Spot WS-API base URL for `session.logon` + `userDataStream.subscribe`.
///
/// Different from the public stream WS (`testnet.binance.vision/ws/...`).
/// Only supports Ed25519 keys — HMAC is not accepted for this endpoint.
pub fn spot_ws_api_url(env: BinanceEnv) -> &'static str {
    match env {
        BinanceEnv::SpotTestnet => "wss://ws-api.testnet.binance.vision/ws-api/v3",
        BinanceEnv::SpotMainnet => "wss://ws-api.binance.com:443/ws-api/v3",
        // Futures envs do not use the WS-API path; included for completeness.
        BinanceEnv::FuturesTestnet => "wss://ws-api.testnet.binancefuture.com/ws-api/v3",
        BinanceEnv::FuturesMainnet => "wss://ws-api.binance.com:443/ws-api/v3",
    }
}

/// Build the canonical signed string for `session.logon`.
///
/// Binance specifies that params MUST be in **alphabetical order** for
/// the WS-API signature (unlike REST which uses insertion order).
///
/// Alphabetical order: `apiKey` < `recvWindow` < `timestamp`.
/// Result: `"apiKey=<KEY>&recvWindow=5000&timestamp=<MS>"`.
pub fn session_logon_signed_string(api_key: &str, ts_ms: u64) -> String {
    format!("apiKey={api_key}&recvWindow=5000&timestamp={ts_ms}")
}

/// Connect to the Spot WS-API, perform `session.logon`, then
/// `userDataStream.subscribe`. Returns the authenticated WS stream.
///
/// # Errors
///
/// Returns `VenueError::Rejected` if `key_material` is not `Ed25519` —
/// Binance only supports Ed25519 keys for `session.logon`.
pub async fn open_spot_user_data_ws(
    env: BinanceEnv,
    api_key: &str,
    key_material: &BinanceKeyMaterial,
) -> Result<WsStream, VenueError> {
    // Ed25519 required — HMAC not supported for session.logon.
    let signing_key = match key_material {
        BinanceKeyMaterial::Ed25519 { signing_key } => signing_key,
        BinanceKeyMaterial::Hmac { .. } => {
            return Err(VenueError::Rejected {
                reason: "Spot userDataStream via WS-API requires Ed25519 key material; \
                         HMAC is not supported by Binance for session.logon. \
                         Set TIKR_BINANCE_SPOT_KEY_TYPE=ed25519 (or TIKR_BINANCE_KEY_TYPE=ed25519) \
                         and provide an Ed25519 PEM key."
                    .into(),
            });
        }
    };

    let ws_url = spot_ws_api_url(env);
    let (mut stream, _) = connect_async(ws_url)
        .await
        .map_err(|e| VenueError::Network(std::io::Error::other(e.to_string())))?;

    // --- session.logon ---
    let ts = timestamp_ms();
    let signed_str = session_logon_signed_string(api_key, ts);
    let signature = sign_query_ed25519(signing_key, &signed_str);
    // Note: base64 signature in JSON body — no URL percent-encoding needed.

    let logon_id = "tikr-logon-1";
    let logon_msg = serde_json::json!({
        "id": logon_id,
        "method": "session.logon",
        "params": {
            "apiKey": api_key,
            "recvWindow": 5000,
            "timestamp": ts,
            "signature": signature,
        }
    });
    stream
        .send(Message::Text(logon_msg.to_string()))
        .await
        .map_err(|e| VenueError::Network(std::io::Error::other(e.to_string())))?;

    // Wait for session.logon ack.
    wait_for_ack(&mut stream, logon_id, "session.logon").await?;

    // --- userDataStream.subscribe ---
    let subscribe_id = "tikr-sub-1";
    let sub_msg = serde_json::json!({
        "id": subscribe_id,
        "method": "userDataStream.subscribe"
    });
    stream
        .send(Message::Text(sub_msg.to_string()))
        .await
        .map_err(|e| VenueError::Network(std::io::Error::other(e.to_string())))?;

    // Wait for subscribe ack.
    wait_for_ack(&mut stream, subscribe_id, "userDataStream.subscribe").await?;

    info!(env = ?env, "spot WS-API: session.logon + userDataStream.subscribe OK");
    Ok(stream)
}

/// Wait for a JSON response frame with `"id"` matching `expected_id` and
/// `"status"` == 200. Ignores unrelated frames (ping, other events).
/// Bounded by a 10s timeout so a connected-but-silent server can't hang the
/// open/reconnect path forever.
async fn wait_for_ack(
    stream: &mut WsStream,
    expected_id: &str,
    method: &str,
) -> Result<(), VenueError> {
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        wait_for_ack_inner(stream, expected_id, method),
    )
    .await
    .map_err(|_| {
        VenueError::Network(std::io::Error::other(format!(
            "WS-API timed out waiting for {method} ack"
        )))
    })?
}

async fn wait_for_ack_inner(
    stream: &mut WsStream,
    expected_id: &str,
    method: &str,
) -> Result<(), VenueError> {
    loop {
        let frame = stream.next().await;
        match frame {
            None => {
                return Err(VenueError::Network(std::io::Error::other(format!(
                    "WS-API connection closed waiting for {method} ack"
                ))));
            }
            Some(Err(e)) => {
                return Err(VenueError::Network(std::io::Error::other(format!(
                    "WS-API read error waiting for {method} ack: {e}"
                ))));
            }
            Some(Ok(Message::Text(txt))) => {
                let v: serde_json::Value = serde_json::from_str(&txt).map_err(|e| {
                    VenueError::Internal(Box::new(std::io::Error::other(format!(
                        "WS-API non-JSON frame of {} bytes waiting for {method}: {e}",
                        txt.len()
                    ))))
                })?;
                let id = v.get("id").and_then(serde_json::Value::as_str);
                if id != Some(expected_id) {
                    // Not our response — could be an early event; skip.
                    debug!(
                        bytes = txt.len(),
                        "WS-API: skipping non-matching frame while waiting for {method}"
                    );
                    continue;
                }
                let status = v
                    .get("status")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0);
                if status != 200 {
                    // Never the whole reply: a logon's holds the API key.
                    let err_msg = v
                        .get("error")
                        .map_or_else(|| "no error given".to_string(), code_and_msg);
                    return Err(VenueError::Rejected {
                        reason: format!("{method} failed (status {status}): {err_msg}"),
                    });
                }
                return Ok(());
            }
            Some(Ok(Message::Ping(p))) => {
                // Respond to server ping immediately.
                let _ = stream.send(Message::Pong(p)).await;
            }
            Some(Ok(_)) => {} // Binary / Pong — ignore
        }
    }
}

// ---------------------------------------------------------------------------
// userDataStream subscription
// ---------------------------------------------------------------------------

/// Subscribe to userDataStream fills for the given environment.
///
/// **Routing**:
///
/// - Spot (`!env.is_futures()`): uses the Spot WS-API path (`session.logon`
///   + `userDataStream.subscribe`). Requires `BinanceKeyMaterial::Ed25519`;
///     returns `VenueError::Rejected` immediately if HMAC is passed.
/// - Futures (`env.is_futures()`): uses the existing listenKey REST path.
///
/// `symbol_filter` is the Binance symbol string (e.g. `"BTCUSDT"`).
/// Only fills whose symbol field matches are forwarded.
///
/// Returns an `mpsc::UnboundedReceiver<Fill>` that the caller polls.
pub async fn subscribe_user_data_stream(
    http: HttpClient,
    env: BinanceEnv,
    api_key: String,
    key_material: Arc<BinanceKeyMaterial>,
    kind: MarketKind,
    symbol_filter: String,
) -> Result<mpsc::UnboundedReceiver<Fill>, VenueError> {
    subscribe_user_data_stream_cancellable(
        http,
        env,
        api_key,
        key_material,
        kind,
        symbol_filter,
        None,
        None,
    )
    .await
}

/// Like [`subscribe_user_data_stream`] but accepts a `shutdown_rx` so the
/// internally-spawned tasks (keepalive PUT loop and WS read pump) can be
/// stopped cleanly when the caller is done with the subscription.
///
/// Without this, dropping the returned receiver does NOT stop those tasks
/// — they keep running forever, each holding an `Arc<HttpClient>` and the
/// listenKey mutex. The dashboard supervisor restarts bots on every
/// crash, so leaking those tasks compounds quickly.
///
/// Pass `Some(rx)` to get cancellable behavior; pass `None` (or use the
/// non-cancellable wrapper) for one-shot tools like `run_perp` that exit
/// the process on shutdown.
#[allow(clippy::too_many_arguments)]
pub async fn subscribe_user_data_stream_cancellable(
    http: HttpClient,
    env: BinanceEnv,
    api_key: String,
    key_material: Arc<BinanceKeyMaterial>,
    kind: MarketKind,
    symbol_filter: String,
    shutdown_rx: Option<watch::Receiver<bool>>,
    bnb_price_rx: Option<watch::Receiver<Decimal>>,
) -> Result<mpsc::UnboundedReceiver<Fill>, VenueError> {
    if env.is_futures() {
        subscribe_futures_user_data_stream(
            http,
            env,
            api_key,
            kind,
            symbol_filter,
            shutdown_rx,
            bnb_price_rx,
        )
        .await
    } else {
        subscribe_spot_user_data_stream(
            env,
            api_key,
            key_material,
            kind,
            symbol_filter,
            shutdown_rx,
            bnb_price_rx,
        )
        .await
    }
}

/// Resolve when a stream task is woken on its stop channel, with `true` if it is
/// to stop: the signal was sent, or the sender is gone and none can come.
async fn stop_signalled(shutdown_rx: &mut Option<watch::Receiver<bool>>) -> bool {
    match shutdown_rx.as_mut() {
        Some(rx) => rx.changed().await.is_err() || *rx.borrow(),
        None => std::future::pending().await,
    }
}

// ---------------------------------------------------------------------------
// Spot user data subscription (WS-API)
// ---------------------------------------------------------------------------

async fn subscribe_spot_user_data_stream(
    env: BinanceEnv,
    api_key: String,
    key_material: Arc<BinanceKeyMaterial>,
    kind: MarketKind,
    symbol_filter: String,
    shutdown_rx: Option<watch::Receiver<bool>>,
    bnb_price_rx: Option<watch::Receiver<Decimal>>,
) -> Result<mpsc::UnboundedReceiver<Fill>, VenueError> {
    let stream = open_spot_user_data_ws(env, &api_key, &key_material).await?;
    let (tx, rx) = mpsc::unbounded_channel::<Fill>();

    tokio::spawn(
        spot_user_data_pump(
            stream,
            tx,
            env,
            api_key,
            key_material,
            kind,
            symbol_filter,
            shutdown_rx,
            bnb_price_rx,
        )
        .in_current_span(),
    );

    Ok(rx)
}

#[allow(clippy::too_many_arguments)]
async fn spot_user_data_pump(
    mut stream: WsStream,
    tx: mpsc::UnboundedSender<Fill>,
    env: BinanceEnv,
    api_key: String,
    key_material: Arc<BinanceKeyMaterial>,
    kind: MarketKind,
    symbol_filter: String,
    mut shutdown_rx: Option<watch::Receiver<bool>>,
    bnb_price_rx: Option<watch::Receiver<Decimal>>,
) {
    let reconnect_min_ms: u64 = 1_000;
    let reconnect_max_ms: u64 = 30_000;
    let mut backoff_ms = reconnect_min_ms;

    loop {
        let frame_fut = stream.next();
        let shut_fut = stop_signalled(&mut shutdown_rx);
        let frame;
        tokio::select! {
            f = frame_fut => { frame = f; }
            signaled = shut_fut => {
                if signaled {
                    debug!("spot WS-API: shutdown signaled");
                    return;
                }
                continue;
            }
        }
        match frame {
            None => {
                warn!(
                    backoff_ms,
                    "spot WS-API userDataStream closed (24h limit?); reconnecting"
                );
                if !reconnect_spot(
                    &mut stream,
                    env,
                    &api_key,
                    &key_material,
                    &mut backoff_ms,
                    reconnect_min_ms,
                    reconnect_max_ms,
                )
                .await
                {
                    return;
                }
            }
            Some(Err(e)) => {
                warn!(error = %e, "spot WS-API read error; reconnecting");
                if !reconnect_spot(
                    &mut stream,
                    env,
                    &api_key,
                    &key_material,
                    &mut backoff_ms,
                    reconnect_min_ms,
                    reconnect_max_ms,
                )
                .await
                {
                    return;
                }
            }
            Some(Ok(Message::Text(txt))) => {
                backoff_ms = reconnect_min_ms;
                debug!(bytes = txt.len(), "spot WS-API: frame received");

                // Parse: could be a response frame (id present) or an event frame.
                // Event frames: {"subscriptionId": N, "event": {...}}
                // Response frames: {"id": "...", "status": 200, "result": ...}
                let bnb_price = bnb_price_rx
                    .as_ref()
                    .map(|rx| *rx.borrow())
                    .unwrap_or(Decimal::ZERO);
                if let Some(fill) = parse_spot_ws_api_message(&txt, kind, &symbol_filter, bnb_price)
                {
                    info!(
                        quote_id = ?fill.quote_id,
                        price = %fill.price.0,
                        size = %fill.size.0,
                        "spot WS-API: fill received"
                    );
                    if tx.send(fill).is_err() {
                        return; // receiver dropped
                    }
                }
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = stream.send(Message::Pong(p)).await;
            }
            Some(Ok(Message::Close(_))) => {
                debug!("spot WS-API server close; reconnecting");
                if !reconnect_spot(
                    &mut stream,
                    env,
                    &api_key,
                    &key_material,
                    &mut backoff_ms,
                    reconnect_min_ms,
                    reconnect_max_ms,
                )
                .await
                {
                    return;
                }
            }
            Some(Ok(_)) => {} // Binary / Pong — ignore
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn reconnect_spot(
    stream: &mut WsStream,
    env: BinanceEnv,
    api_key: &str,
    key_material: &Arc<BinanceKeyMaterial>,
    backoff_ms: &mut u64,
    reconnect_min_ms: u64,
    reconnect_max_ms: u64,
) -> bool {
    loop {
        warn!(
            backoff_ms = *backoff_ms,
            "spot WS-API disconnected; reconnecting with new session.logon"
        );
        tokio::time::sleep(Duration::from_millis(*backoff_ms)).await;
        match open_spot_user_data_ws(env, api_key, key_material).await {
            Ok(new_stream) => {
                *stream = new_stream;
                *backoff_ms = reconnect_min_ms;
                return true;
            }
            Err(e) => {
                warn!(error = ?e, "spot WS-API reconnect failed");
                *backoff_ms = (*backoff_ms).saturating_mul(2).min(reconnect_max_ms);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Futures user data subscription (listenKey path, unchanged)
// ---------------------------------------------------------------------------

async fn subscribe_futures_user_data_stream(
    http: HttpClient,
    env: BinanceEnv,
    api_key: String,
    kind: MarketKind,
    symbol_filter: String,
    shutdown_rx: Option<watch::Receiver<bool>>,
    bnb_price_rx: Option<watch::Receiver<Decimal>>,
) -> Result<mpsc::UnboundedReceiver<Fill>, VenueError> {
    let (listen_key, stream) = open_futures_stream(
        &http,
        env,
        &api_key,
        &symbol_filter,
        listen_key_url(env),
        ws_base_url(env),
    )
    .await?;
    info!(
        env = ?env,
        symbol_filter = %symbol_filter,
        "userDataStream (futures): WS connected — waiting for ORDER_TRADE_UPDATE events"
    );

    let (tx, rx) = mpsc::unbounded_channel::<Fill>();

    // Share the current listenKey between the WS task and keepalive task.
    let shared_key: Arc<Mutex<String>> = Arc::new(Mutex::new(listen_key));

    // Keepalive task: PUT every 20 min. When `shutdown_rx` is provided
    // the loop exits on signal; otherwise it runs forever (matches the
    // long-standing one-shot `run_perp` behavior).
    let http2 = http.clone();
    let api_key2 = api_key.clone();
    let shared_key2 = shared_key.clone();
    let mut keepalive_shutdown = shutdown_rx.clone();
    tokio::spawn(
        async move {
            let mut interval = tokio::time::interval(Duration::from_millis(KEEPALIVE_INTERVAL_MS));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval.tick().await; // burn first immediate tick
            loop {
                let tick = interval.tick();
                let shut = stop_signalled(&mut keepalive_shutdown);
                tokio::select! {
                    _ = tick => {
                        let key = shared_key2.lock().await.clone();
                        if let Err(e) = keepalive_listen_key(&http2, env, &api_key2, &key).await {
                            warn!(error = ?e, "userDataStream: keepalive PUT failed");
                        } else {
                            debug!("userDataStream: keepalive PUT OK");
                        }
                    }
                    signaled = shut => {
                        if signaled {
                            debug!("userDataStream: keepalive shutdown");
                            return;
                        }
                    }
                }
            }
        }
        .in_current_span(),
    );

    // WS pump task.
    tokio::spawn(
        user_data_pump(
            stream,
            tx,
            http,
            env,
            api_key,
            kind,
            shared_key,
            symbol_filter,
            shutdown_rx,
            bnb_price_rx,
        )
        .in_current_span(),
    );

    Ok(rx)
}

/// Mint a listenKey at `mint_url` and connect to its stream under `ws_base`.
/// The key is all it takes to read the account's orders and fills: it is
/// logged in no part.
async fn open_futures_stream(
    http: &HttpClient,
    env: BinanceEnv,
    api_key: &str,
    symbol_filter: &str,
    mint_url: &str,
    ws_base: &str,
) -> Result<(String, WsStream), VenueError> {
    let listen_key = mint_at(http, mint_url, api_key).await?;
    info!(
        env = ?env,
        symbol_filter = %symbol_filter,
        ws_base,
        "userDataStream (futures): connecting WS"
    );
    let stream = open_user_data_ws(&format!("{ws_base}/{listen_key}")).await?;
    Ok((listen_key, stream))
}

async fn open_user_data_ws(ws_url: &str) -> Result<WsStream, VenueError> {
    let (stream, _) = connect_async(ws_url)
        .await
        .map_err(|e| VenueError::Network(std::io::Error::other(e.to_string())))?;
    Ok(stream)
}

#[allow(clippy::too_many_arguments)]
async fn user_data_pump(
    mut stream: WsStream,
    tx: mpsc::UnboundedSender<Fill>,
    http: HttpClient,
    env: BinanceEnv,
    api_key: String,
    kind: MarketKind,
    shared_key: Arc<Mutex<String>>,
    symbol_filter: String,
    mut shutdown_rx: Option<watch::Receiver<bool>>,
    bnb_price_rx: Option<watch::Receiver<Decimal>>,
) {
    let reconnect_min_ms: u64 = 1_000;
    let reconnect_max_ms: u64 = 30_000;
    let mut backoff_ms = reconnect_min_ms;
    let mut frames_seen: u64 = 0;

    loop {
        let frame_fut = stream.next();
        let shut_fut = stop_signalled(&mut shutdown_rx);
        let frame;
        tokio::select! {
            f = frame_fut => { frame = f; }
            signaled = shut_fut => {
                if signaled {
                    debug!("userDataStream WS: shutdown signaled");
                    return;
                }
                continue;
            }
        }
        match frame {
            None => {
                if !reconnect_user_data(
                    &mut stream,
                    &http,
                    env,
                    &api_key,
                    &shared_key,
                    &mut backoff_ms,
                    reconnect_min_ms,
                    reconnect_max_ms,
                )
                .await
                {
                    return;
                }
            }
            Some(Err(e)) => {
                warn!(error = %e, "userDataStream WS read error; reconnecting");
                if !reconnect_user_data(
                    &mut stream,
                    &http,
                    env,
                    &api_key,
                    &shared_key,
                    &mut backoff_ms,
                    reconnect_min_ms,
                    reconnect_max_ms,
                )
                .await
                {
                    return;
                }
            }
            Some(Ok(Message::Text(txt))) => {
                backoff_ms = reconnect_min_ms;
                frames_seen = frames_seen.saturating_add(1);
                // Visibility: log every frame at debug. Every 50th frame
                // surfaces at info level so default-log operators can
                // confirm the channel is alive even without fills.
                debug!(bytes = txt.len(), "userDataStream: frame received");
                if frames_seen.is_multiple_of(50) {
                    info!(
                        frames = frames_seen,
                        bytes = txt.len(),
                        "userDataStream: alive (frame milestone)"
                    );
                }
                let bnb_price = bnb_price_rx
                    .as_ref()
                    .map(|rx| *rx.borrow())
                    .unwrap_or(Decimal::ZERO);
                if let Some(fill) = parse_user_data_message(&txt, kind, &symbol_filter, bnb_price) {
                    info!(
                        quote_id = ?fill.quote_id,
                        price = %fill.price.0,
                        size = %fill.size.0,
                        "userDataStream: fill received"
                    );
                    if tx.send(fill).is_err() {
                        return; // receiver dropped
                    }
                }
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = stream.send(Message::Pong(p)).await;
            }
            Some(Ok(Message::Close(_))) => {
                debug!("userDataStream WS server-initiated close; reconnecting");
                if !reconnect_user_data(
                    &mut stream,
                    &http,
                    env,
                    &api_key,
                    &shared_key,
                    &mut backoff_ms,
                    reconnect_min_ms,
                    reconnect_max_ms,
                )
                .await
                {
                    return;
                }
            }
            Some(Ok(_)) => {} // Binary / Pong — ignore
        }
    }
}

/// Reconnect: mint a fresh listenKey, update shared key, reconnect WS.
/// Returns false only when the channel receiver has been dropped.
#[allow(clippy::too_many_arguments)]
async fn reconnect_user_data(
    stream: &mut WsStream,
    http: &HttpClient,
    env: BinanceEnv,
    api_key: &str,
    shared_key: &Arc<Mutex<String>>,
    backoff_ms: &mut u64,
    reconnect_min_ms: u64,
    reconnect_max_ms: u64,
) -> bool {
    loop {
        warn!(
            backoff_ms = *backoff_ms,
            "userDataStream WS disconnected; reconnecting"
        );
        tokio::time::sleep(Duration::from_millis(*backoff_ms)).await;

        // Mint a FRESH listenKey (never reuse stale keys after disconnect).
        let new_key = match mint_listen_key(http, env, api_key).await {
            Ok(k) => k,
            Err(e) => {
                warn!(error = ?e, "userDataStream: failed to mint new listenKey");
                *backoff_ms = (*backoff_ms).saturating_mul(2).min(reconnect_max_ms);
                continue;
            }
        };

        *shared_key.lock().await = new_key.clone();
        let ws_url = format!("{}/{}", ws_base_url(env), new_key);

        match open_user_data_ws(&ws_url).await {
            Ok(new_stream) => {
                *stream = new_stream;
                *backoff_ms = reconnect_min_ms;
                return true;
            }
            Err(e) => {
                warn!(error = ?e, "userDataStream WS reconnect failed");
                *backoff_ms = (*backoff_ms).saturating_mul(2).min(reconnect_max_ms);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Fill parsing
// ---------------------------------------------------------------------------

/// Parse a Spot WS-API event frame into a [`Fill`], if applicable.
///
/// Spot WS-API wraps events as `{"subscriptionId": N, "event": {...}}`.
/// Response frames (acks) have `"id"` + `"status"` and no `"event"` — ignored.
pub fn parse_spot_ws_api_message(
    txt: &str,
    kind: MarketKind,
    symbol_filter: &str,
    bnb_price_usdt: Decimal,
) -> Option<Fill> {
    let v: serde_json::Value = serde_json::from_str(txt).ok()?;
    // Only process event frames — ack frames have "id" field, not "event".
    let event = v.get("event")?;
    match kind {
        MarketKind::Spot => parse_execution_report(event, symbol_filter, bnb_price_usdt),
        MarketKind::Perp => parse_order_trade_update(event, symbol_filter, bnb_price_usdt),
    }
}

/// Parse a userDataStream text frame into a [`Fill`], if applicable.
///
/// `symbol_filter` is the Binance symbol string (e.g. `"BTCUSDT"`).
/// Returns `None` if the frame's symbol field doesn't match — necessary
/// because Binance returns ONE listenKey per account so multi-process
/// runs against the same account share an event stream.
///
/// `bnb_price_usdt` is the current BNBUSDT mid; used to convert BNB
/// commissions to USDT-equivalent when the user has BNB-pays-fees
/// enabled (so the tracker sees consistent USDT-denominated fees).
/// Pass `Decimal::ZERO` to disable conversion (commissions kept raw).
///
/// Spot (futures path): `executionReport` with `x=FILL` and `s=<symbol>`.
/// Futures: `ORDER_TRADE_UPDATE` with `.o.X=FILLED` and `.o.s=<symbol>`.
pub fn parse_user_data_message(
    txt: &str,
    kind: MarketKind,
    symbol_filter: &str,
    bnb_price_usdt: Decimal,
) -> Option<Fill> {
    let v: serde_json::Value = serde_json::from_str(txt).ok()?;
    match kind {
        MarketKind::Spot => parse_execution_report(&v, symbol_filter, bnb_price_usdt),
        MarketKind::Perp => parse_order_trade_update(&v, symbol_filter, bnb_price_usdt),
    }
}

// ---------------------------------------------------------------------------
// Spot: executionReport
// ---------------------------------------------------------------------------

/// Spot userDataStream execution report JSON shape.
///
/// Only `FILL` execution types represent a fill; other types (NEW, CANCELED,
/// etc.) are ignored.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionReport {
    /// Event type (`"executionReport"`).
    #[serde(rename = "e")]
    pub event_type: String,
    /// Event time (ms).
    #[serde(rename = "E")]
    pub event_time: u64,
    /// Venue-assigned order id.
    #[serde(rename = "i")]
    pub order_id: u64,
    /// Client order id.
    #[serde(rename = "c")]
    pub client_order_id: String,
    /// Side (`"BUY"` or `"SELL"`).
    #[serde(rename = "S")]
    pub side: String,
    /// Last filled price.
    #[serde(rename = "L")]
    pub last_price: String,
    /// Last filled quantity.
    #[serde(rename = "l")]
    pub last_qty: String,
    /// Commission amount.
    #[serde(rename = "n")]
    pub commission: String,
    /// Commission asset.
    #[serde(rename = "N")]
    pub commission_asset: Option<String>,
    /// Execution type (`"TRADE"` for fills, `"NEW"`, `"CANCELED"`, etc.).
    #[serde(rename = "x")]
    pub execution_type: String,
    /// Transaction time (ms).
    #[serde(rename = "T")]
    pub transaction_time: u64,
}

fn parse_execution_report(
    v: &serde_json::Value,
    symbol_filter: &str,
    bnb_price_usdt: Decimal,
) -> Option<Fill> {
    let event_type = v.get("e").and_then(serde_json::Value::as_str)?;
    if event_type != "executionReport" {
        return None;
    }
    // Symbol filter: skip fills for other symbols on the same account.
    let frame_symbol = v.get("s").and_then(serde_json::Value::as_str)?;
    if frame_symbol != symbol_filter {
        return None;
    }
    // Binance spot reports fills as execution type `TRADE` (there is no
    // `FILL` value in the spot executionReport spec); accept both defensively.
    let exec_type = v.get("x").and_then(serde_json::Value::as_str)?;
    if exec_type != "TRADE" && exec_type != "FILL" {
        return None;
    }
    // Spot order status field. Treat anything other than FILLED as partial
    // so strategies don't re-quote until the resting order is fully consumed.
    let status = v
        .get("X")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("FILLED");
    let is_full = status == "FILLED";

    let order_id = v.get("i").and_then(serde_json::Value::as_u64)?;
    // Spot executionReport trade id (`t`); see the futures path for why.
    let trade_id = v
        .get("t")
        .and_then(serde_json::Value::as_i64)
        .filter(|&t| t > 0)
        .map(|t| t as u64);
    let side_str = v.get("S").and_then(serde_json::Value::as_str)?;
    let price_str = v.get("L").and_then(serde_json::Value::as_str)?;
    let qty_str = v.get("l").and_then(serde_json::Value::as_str)?;
    let commission_str = v
        .get("n")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("0");
    let commission_asset = v
        .get("N")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("USDT");
    let ts_ms = v.get("T").and_then(serde_json::Value::as_u64).unwrap_or(0);

    let price = Decimal::from_str(price_str).ok()?;
    let qty = Decimal::from_str(qty_str).ok()?;
    let commission = Decimal::from_str(commission_str).unwrap_or(Decimal::ZERO);

    let side = if side_str == "BUY" {
        Side::Bid
    } else {
        Side::Ask
    };
    let quote_id = QuoteId::from_uuid(Uuid::from_u128(order_id as u128));

    let fee_quote_usdt = if commission_asset == "BNB" && bnb_price_usdt > Decimal::ZERO {
        commission * bnb_price_usdt
    } else {
        commission
    };

    Some(Fill {
        quote_id,
        price: Price(price),
        size: Size(qty),
        fee_asset: Asset::new(commission_asset),
        fee_amount: commission,
        fee_quote: Notional(fee_quote_usdt),
        side,
        ts: Timestamp(ts_ms.saturating_mul(1_000_000)),
        is_full,
        trade_id,
    })
}

// ---------------------------------------------------------------------------
// Futures: ORDER_TRADE_UPDATE
// ---------------------------------------------------------------------------

fn parse_order_trade_update(
    v: &serde_json::Value,
    symbol_filter: &str,
    bnb_price_usdt: Decimal,
) -> Option<Fill> {
    let event_type = v.get("e").and_then(serde_json::Value::as_str)?;
    if event_type != "ORDER_TRADE_UPDATE" {
        return None;
    }

    let o = v.get("o")?;

    // Symbol filter: skip fills for other symbols on the same account.
    let frame_symbol = o.get("s").and_then(serde_json::Value::as_str)?;
    if frame_symbol != symbol_filter {
        return None;
    }

    // Only process FILLED status.
    let status = o.get("X").and_then(serde_json::Value::as_str)?;
    if status != "FILLED" && status != "PARTIALLY_FILLED" {
        return None;
    }

    let order_id = o.get("i").and_then(serde_json::Value::as_u64)?;
    // Trade id (`o.t`): unique per executed trade, monotonic per symbol. Used
    // downstream to dedup against the REST userTrades gap-fill path so a fill
    // delivered over BOTH channels is applied exactly once. Absent on some
    // non-trade order updates (we already gate on FILLED/PARTIALLY_FILLED, but
    // be defensive: `<= 0` means "no trade").
    let trade_id = o
        .get("t")
        .and_then(serde_json::Value::as_i64)
        .filter(|&t| t > 0)
        .map(|t| t as u64);
    let side_str = o.get("S").and_then(serde_json::Value::as_str)?;
    let price_str = o.get("L").and_then(serde_json::Value::as_str)?;
    let qty_str = o.get("l").and_then(serde_json::Value::as_str)?;
    let commission_str = o
        .get("n")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("0");
    let commission_asset = o
        .get("N")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("USDT");
    let ts_ms = v.get("E").and_then(serde_json::Value::as_u64).unwrap_or(0);

    let price = Decimal::from_str(price_str).ok()?;
    let qty = Decimal::from_str(qty_str).ok()?;
    let commission = Decimal::from_str(commission_str).unwrap_or(Decimal::ZERO);

    let side = if side_str == "BUY" {
        Side::Bid
    } else {
        Side::Ask
    };
    let quote_id = QuoteId::from_uuid(Uuid::from_u128(order_id as u128));
    let is_full = status == "FILLED";

    // BNB-paid commissions arrive in BNB units. Convert to USDT-equivalent
    // so the tracker sees consistent USDT-denominated fees regardless of
    // payment currency. `fee_amount` + `fee_asset` keep the raw values
    // for audit; `fee_quote` is what the PnL math consumes.
    let fee_quote_usdt = if commission_asset == "BNB" && bnb_price_usdt > Decimal::ZERO {
        commission * bnb_price_usdt
    } else {
        commission
    };

    Some(Fill {
        quote_id,
        price: Price(price),
        size: Size(qty),
        fee_asset: Asset::new(commission_asset),
        fee_amount: commission,
        fee_quote: Notional(fee_quote_usdt),
        side,
        ts: Timestamp(ts_ms.saturating_mul(1_000_000)),
        is_full,
        trade_id,
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use tikr_core::MarketKind;

    fn spot_fill_report() -> &'static str {
        r#"{
            "e": "executionReport",
            "E": 1499405658658,
            "s": "BTCUSDT",
            "c": "tikr_00000000000000000000000000000001",
            "S": "BUY",
            "o": "LIMIT",
            "f": "GTC",
            "q": "0.001",
            "p": "30000.00",
            "P": "0.00000000",
            "F": "0.00000000",
            "g": -1,
            "C": "",
            "x": "TRADE",
            "X": "FILLED",
            "r": "NONE",
            "i": 12345678,
            "l": "0.001",
            "z": "0.001",
            "L": "30000.00",
            "n": "0.03",
            "N": "USDT",
            "T": 1499405658657,
            "t": 1,
            "I": 8641984,
            "w": false,
            "m": true,
            "M": false,
            "O": 1499405658657,
            "Z": "30.000",
            "Y": "30.000",
            "Q": "0.00000000",
            "W": 1499405658657,
            "V": "NONE"
        }"#
    }

    fn futures_fill_report() -> &'static str {
        r#"{
            "e": "ORDER_TRADE_UPDATE",
            "E": 1568879465651,
            "T": 1568879465650,
            "i": "SfsR",
            "o": {
                "s": "BTCUSDT",
                "c": "tikr_00000000000000000000000000000002",
                "S": "SELL",
                "o": "LIMIT",
                "f": "GTC",
                "q": "0.001",
                "p": "31000.00",
                "ap": "31000.00",
                "sp": "0",
                "x": "TRADE",
                "X": "FILLED",
                "i": 8886774,
                "l": "0.001",
                "z": "0.001",
                "L": "31000.00",
                "N": "USDT",
                "n": "0.031",
                "T": 1568879465650,
                "t": 1,
                "b": "0",
                "a": "0",
                "m": false,
                "R": false,
                "wt": "CONTRACT_PRICE",
                "ot": "LIMIT",
                "ps": "BOTH",
                "cp": false,
                "rp": "0",
                "pP": false,
                "si": 0,
                "ss": 0,
                "V": "NONE",
                "pm": "NONE",
                "gtd": 0
            }
        }"#
    }

    #[test]
    fn parse_execution_report_to_fill_spot() {
        let fill = parse_user_data_message(
            spot_fill_report(),
            MarketKind::Spot,
            "BTCUSDT",
            Decimal::ZERO,
        )
        .expect("should parse spot executionReport");

        assert_eq!(fill.price.0, Decimal::from_str("30000.00").unwrap());
        assert_eq!(fill.size.0, Decimal::from_str("0.001").unwrap());
        assert_eq!(fill.side, Side::Bid);
        assert_eq!(fill.fee_asset, Asset::new("USDT"));
        // orderId=12345678 → QuoteId(Uuid::from_u128(12345678))
        let expected_id = QuoteId::from_uuid(Uuid::from_u128(12345678));
        assert_eq!(fill.quote_id, expected_id);
    }

    #[test]
    fn parse_order_trade_update_to_fill_futures() {
        let fill = parse_user_data_message(
            futures_fill_report(),
            MarketKind::Perp,
            "BTCUSDT",
            Decimal::ZERO,
        )
        .expect("should parse futures ORDER_TRADE_UPDATE");

        assert_eq!(fill.price.0, Decimal::from_str("31000.00").unwrap());
        assert_eq!(fill.size.0, Decimal::from_str("0.001").unwrap());
        assert_eq!(fill.side, Side::Ask);
        assert_eq!(fill.fee_asset, Asset::new("USDT"));
        let expected_id = QuoteId::from_uuid(Uuid::from_u128(8886774));
        assert_eq!(fill.quote_id, expected_id);
        // Trade id (`o.t`) is captured for REST-reconciliation dedup.
        assert_eq!(fill.trade_id, Some(1));
    }

    #[test]
    fn listen_key_keepalive_interval_is_20min() {
        // Constants check: 20 min = 20 * 60 * 1000 ms.
        assert_eq!(KEEPALIVE_INTERVAL_MS, 20 * 60 * 1000);
    }

    #[test]
    fn non_fill_execution_report_ignored() {
        // "x": "NEW" should not produce a fill.
        let msg = r#"{"e":"executionReport","s":"BTCUSDT","x":"NEW","i":999,"S":"BUY","L":"0","l":"0","n":"0","T":0}"#;
        let result = parse_user_data_message(msg, MarketKind::Spot, "BTCUSDT", Decimal::ZERO);
        assert!(
            result.is_none(),
            "NEW execution type must not produce a fill"
        );
    }

    #[test]
    fn non_order_event_ignored() {
        // Spot balance update event should not produce a fill.
        let msg = r#"{"e":"outboundAccountPosition","E":1234567890}"#;
        let result = parse_user_data_message(msg, MarketKind::Spot, "BTCUSDT", Decimal::ZERO);
        assert!(result.is_none());
    }

    /// Regression: spot fill for SOLUSDT must NOT produce a Fill when the
    /// process is filtering on BTCUSDT (multi-process listenKey-sharing case).
    #[test]
    fn spot_fill_other_symbol_filtered_out() {
        let mut msg = spot_fill_report().to_string();
        // Replace the symbol in the fixture.
        msg = msg.replace("\"s\": \"BTCUSDT\"", "\"s\": \"SOLUSDT\"");
        let result = parse_user_data_message(&msg, MarketKind::Spot, "BTCUSDT", Decimal::ZERO);
        assert!(
            result.is_none(),
            "spot fill for SOLUSDT must not pass BTCUSDT filter"
        );
    }

    /// Same regression for futures.
    #[test]
    fn futures_fill_other_symbol_filtered_out() {
        let mut msg = futures_fill_report().to_string();
        msg = msg.replace("\"s\": \"BTCUSDT\"", "\"s\": \"ETHUSDT\"");
        let result = parse_user_data_message(&msg, MarketKind::Perp, "BTCUSDT", Decimal::ZERO);
        assert!(
            result.is_none(),
            "futures fill for ETHUSDT must not pass BTCUSDT filter"
        );
    }

    // -----------------------------------------------------------------------
    // New spot WS-API tests
    // -----------------------------------------------------------------------

    /// Locked decision: spot WS-API URLs must match the locked values.
    #[test]
    fn spot_ws_api_url_for_envs() {
        assert_eq!(
            spot_ws_api_url(BinanceEnv::SpotTestnet),
            "wss://ws-api.testnet.binance.vision/ws-api/v3",
            "testnet URL must match locked decision"
        );
        assert_eq!(
            spot_ws_api_url(BinanceEnv::SpotMainnet),
            "wss://ws-api.binance.com:443/ws-api/v3",
            "mainnet URL must match locked decision"
        );
    }

    /// session.logon signed string must be ALPHABETICAL order.
    ///
    /// Binance spec: apiKey < recvWindow < timestamp.
    /// Result: "apiKey=<KEY>&recvWindow=5000&timestamp=<MS>".
    #[test]
    fn session_logon_signed_string_alphabetical() {
        let api_key = "vmPUZE6mv9SD5VNHk4HlbGLMkR5tEPQFAAAA";
        let ts = 1_699_999_999_000u64;
        let s = session_logon_signed_string(api_key, ts);
        let expected = format!("apiKey={api_key}&recvWindow=5000&timestamp={ts}");
        assert_eq!(
            s, expected,
            "signed string must use alphabetical param order"
        );

        // Verify order explicitly: apiKey < recvWindow < timestamp
        let pos_api = s.find("apiKey=").expect("apiKey");
        let pos_recv = s.find("recvWindow=").expect("recvWindow");
        let pos_ts = s.find("timestamp=").expect("timestamp");
        assert!(pos_api < pos_recv, "apiKey must precede recvWindow");
        assert!(pos_recv < pos_ts, "recvWindow must precede timestamp");
    }

    /// Spot + HMAC key must return VenueError::Rejected immediately.
    ///
    /// Binance only supports Ed25519 for session.logon; HMAC must be rejected
    /// with a clear error before any network call is attempted.
    #[tokio::test]
    async fn spot_hmac_rejected() {
        let km = Arc::new(BinanceKeyMaterial::Hmac {
            secret: "test-secret".to_string(),
        });
        let result = subscribe_user_data_stream(
            reqwest::Client::new(),
            BinanceEnv::SpotTestnet,
            "test-api-key".to_string(),
            km,
            MarketKind::Spot,
            "BTCUSDT".to_string(),
        )
        .await;
        assert!(
            matches!(result, Err(VenueError::Rejected { .. })),
            "spot + HMAC must return VenueError::Rejected; got: {result:?}"
        );
    }

    #[tokio::test]
    async fn a_dropped_stop_sender_ends_the_fill_pump() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let _open = tokio_tungstenite::accept_async(socket).await.unwrap();
            std::future::pending::<()>().await;
        });
        let stream = open_user_data_ws(&url).await.unwrap();
        let (tx, _rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let pump = tokio::spawn(user_data_pump(
            stream,
            tx,
            reqwest::Client::new(),
            BinanceEnv::FuturesTestnet,
            "key".into(),
            MarketKind::Perp,
            Arc::default(),
            "BTCUSDT".into(),
            Some(shutdown_rx),
            None,
        ));

        drop(shutdown_tx);

        tokio::time::timeout(Duration::from_secs(5), pump)
            .await
            .expect("the pump goes on")
            .unwrap();
        server.abort();
    }

    /// Spot WS-API event frame (wrapped) parses correctly.
    ///
    /// Format: `{"subscriptionId": N, "event": {"e":"executionReport",...}}`
    #[test]
    fn parse_spot_ws_api_fill_event() {
        // Wrap the existing spot fill fixture in the WS-API envelope.
        let inner = r#"{
            "e": "executionReport",
            "E": 1499405658658,
            "s": "BTCUSDT",
            "c": "tikr_00000000000000000000000000000001",
            "S": "BUY",
            "x": "TRADE",
            "X": "FILLED",
            "i": 12345678,
            "l": "0.001",
            "L": "30000.00",
            "n": "0.03",
            "N": "USDT",
            "T": 1499405658657
        }"#;
        let inner_v: serde_json::Value = serde_json::from_str(inner).unwrap();
        let wrapped = serde_json::json!({
            "subscriptionId": 0,
            "event": inner_v
        });
        let txt = wrapped.to_string();

        let fill = parse_spot_ws_api_message(&txt, MarketKind::Spot, "BTCUSDT", Decimal::ZERO)
            .expect("spot WS-API wrapped executionReport must parse");

        assert_eq!(fill.price.0, Decimal::from_str("30000.00").unwrap());
        assert_eq!(fill.size.0, Decimal::from_str("0.001").unwrap());
        assert_eq!(fill.side, Side::Bid);
        assert_eq!(fill.fee_asset, Asset::new("USDT"));
    }

    /// Spot WS-API ack frame (id + status, no "event") must produce no fill.
    #[test]
    fn parse_spot_ws_api_ack_not_a_fill() {
        let ack =
            r#"{"id":"tikr-logon-1","status":200,"result":{"apiKey":"x","authorizedSince":1}}"#;
        let result = parse_spot_ws_api_message(ack, MarketKind::Spot, "BTCUSDT", Decimal::ZERO);
        assert!(
            result.is_none(),
            "ack frame with no 'event' key must not produce a fill"
        );
    }

    use crate::outcome::tests::{
        Reply,
        listener,
        shown,
        ws_replying,
    };

    /// Made up, and what no error or log line may hold any part of.
    const LISTEN_KEY: &str = "MadeUpListenKey0123456789abcdefghij";
    const MINTED: &str = r#"{"listenKey":"MadeUpListenKey0123456789abcdefghij"}"#;
    /// Nothing listens here.
    const NOWHERE: &str = "http://127.0.0.1:9/fapi/v1/listenKey";

    fn http() -> HttpClient {
        HttpClient::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn a_keepalive_that_cannot_be_sent_names_no_listen_key() {
        let (dropping, _) = listener(vec![Reply::Drop]).await;
        for url in [NOWHERE, &dropping] {
            let error = keepalive_at(&http(), url, "key", LISTEN_KEY)
                .await
                .unwrap_err();
            let text = shown(&error);
            assert!(!text.contains(LISTEN_KEY), "{text}");
            assert!(!text.contains("listenKey="), "{text}");
            // The cause stays.
            assert!(
                matches!(&error, VenueError::Network(e)
                    if e.get_ref().is_some_and(|e| e.is::<reqwest::Error>())),
                "{text}"
            );
        }
    }

    #[tokio::test]
    async fn a_keepalive_reply_that_quotes_the_request_is_left_out() {
        const PAGE: &str = "bad request: /fapi/v1/listenKey?listenKey=MadeUpListenKey0123456789";
        let (url, _) = listener(vec![Reply::Answer("400 Bad Request", PAGE)]).await;
        let error = keepalive_at(&http(), &url, "key", LISTEN_KEY)
            .await
            .unwrap_err();
        let text = shown(&error);
        assert!(!text.contains("MadeUpListenKey"), "{text}");
    }

    #[tokio::test]
    async fn a_listen_key_reply_of_another_shape_is_not_quoted() {
        const ODD: &str = r#"{"listen_key":"MadeUpListenKey0123456789abcdefghij"}"#;
        let (url, _) = listener(vec![Reply::Answer("200 OK", ODD)]).await;
        let text = shown(&mint_at(&http(), &url, "key").await.unwrap_err());
        assert!(!text.contains(LISTEN_KEY), "{text}");
        assert!(text.contains("missing listenKey"), "{text}");
    }

    /// The log lines written while this is read from.
    #[derive(Clone, Default)]
    struct Logged(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Logged {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn no_part_of_the_listen_key_is_logged() {
        let logged = Logged::default();
        let writer = logged.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(move || writer.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let (mint, _) = listener(vec![Reply::Answer("200 OK", MINTED)]).await;
        let ws = ws_replying(None).await;
        let env = BinanceEnv::FuturesTestnet;
        let (key, _stream) = open_futures_stream(&http(), env, "key", "BTCUSDT", &mint, &ws)
            .await
            .unwrap();

        assert_eq!(key, LISTEN_KEY);
        let logged = String::from_utf8(logged.0.lock().unwrap().clone()).unwrap();
        assert!(logged.contains("connecting WS"), "{logged}");
        assert!(!logged.contains(&LISTEN_KEY[..8]), "{logged}");
    }

    #[tokio::test]
    async fn a_stream_that_cannot_connect_names_no_listen_key() {
        let (refusing, _) = listener(vec![Reply::Answer("403 Forbidden", "")]).await;
        for base in [
            "ws://127.0.0.1:9".to_string(),
            refusing.replace("http", "ws"),
        ] {
            let error = open_user_data_ws(&format!("{base}/ws/{LISTEN_KEY}"))
                .await
                .unwrap_err();
            let text = shown(&error);
            assert!(!text.contains(LISTEN_KEY), "{text}");
        }
    }

    /// A refusal, or a reply that is no JSON, can hold what the logon sent.
    #[tokio::test]
    async fn a_refused_spot_logon_does_not_quote_the_reply() {
        for reply in [
            r#"{"id":"tikr-logon-1","status":401,"result":{"apiKey":"madeup-api-key"}}"#,
            "apiKey=madeup-api-key",
        ] {
            let url = ws_replying(Some(reply)).await;
            let (mut stream, _) = connect_async(url).await.unwrap();
            stream.send(Message::Text("logon".into())).await.unwrap();
            let error = wait_for_ack(&mut stream, "tikr-logon-1", "session.logon")
                .await
                .unwrap_err();
            let text = shown(&error);
            assert!(!text.contains("madeup-api-key"), "{text}");
            assert!(text.contains("session.logon"), "{text}");
        }
    }

    #[tokio::test]
    async fn a_refused_spot_logon_leaves_out_a_message_that_quotes_it() {
        let reply = r#"{"id":"tikr-logon-1","status":401,"error":{"code":-1022,"msg":"signature=0badc0de"}}"#;
        let url = ws_replying(Some(reply)).await;
        let (mut stream, _) = connect_async(url).await.unwrap();
        stream.send(Message::Text("logon".into())).await.unwrap();
        let error = wait_for_ack(&mut stream, "tikr-logon-1", "session.logon")
            .await
            .unwrap_err();
        let text = shown(&error);
        assert!(!text.contains("0badc0de"), "{text}");
        assert!(text.contains("-1022"), "{text}");
    }
}
