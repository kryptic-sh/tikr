//! Sign + POST module for the Hyperliquid `/exchange` endpoint (Phase 5).
//!
//! ## Architecture
//!
//! [`ExchangeClient`] holds:
//! - An `HttpClient` for POSTing to `/exchange`.
//! - A [`PrivateKeySigner`] used for EIP-712 typed-data signing.
//! - A base URL (mainnet or testnet).
//! - A mainnet-write-enabled flag (reads `TIKR_HL_ENABLE_MAINNET=1`).
//! - An atomic nonce counter seeded from epoch-ms at construction.
//!
//! ## QuoteId ↔ oid encoding
//!
//! Hyperliquid order IDs (`oid`) are `u64` values assigned by the venue.
//! We round-trip them through `Uuid::from_u128(oid as u128)` → `QuoteId`.
//! Reverse: `uuid.as_u128() as u64` (lossy on high bits, but venue-assigned
//! oids have high 64 bits zero). This is documented here and in the commit.
//!
//! ## Cloid encoding
//!
//! `format!("0x{:032x}", uuid.as_u128())` — 128-bit hex string matching
//! Hyperliquid's cloid format.
//!
//! ## Asset indexing
//!
//! Hyperliquid orders use `asset: u32` (integer index) rather than symbol
//! name. The index is looked up from `GET /info { "type": "meta" }` which
//! returns the `universe` array. We cache this at `ExchangeClient` construction
//! via a one-shot HTTP GET so the hot path (`place_order`) is index-only.
//!
//! ## Signing (L1 action flow)
//!
//! Hyperliquid L1 actions (order, cancel, updateLeverage) are signed as follows:
//!
//! 1. Msgpack-encode the action dict (field-name keys must be sorted — rmp
//!    uses insertion order, so we drive encoding through a struct with
//!    `#[serde(rename)]` to match the Python SDK field ordering).
//! 2. Append nonce as 8 bytes big-endian.
//! 3. Append `\x00` (no vault address).
//! 4. keccak256 the concatenation → `connection_id: B256`.
//! 5. Build phantom `Agent { source: "a"|"b", connectionId: connection_id }`.
//! 6. EIP-712 sign with domain:
//!    `{ name: "Exchange", version: "1", chainId: 1337, verifyingContract: 0x0..0 }`.
//! 7. POST: `{ action, nonce, signature: {r, s, v}, vaultAddress: null }`.
//!
//! ## Mainnet gate
//!
//! If `env == Mainnet` and `TIKR_HL_ENABLE_MAINNET=1` is NOT set, every
//! write-side method returns `VenueError::Rejected` before any network call.

use crate::HyperliquidEnv;
use alloy_primitives::{
    Address,
    B256,
    keccak256,
};
use alloy_signer::Signer;
use alloy_signer_local::PrivateKeySigner;
use reqwest::Client as HttpClient;
use serde::Deserialize;
use serde_json::{
    Value,
    json,
};
use std::sync::Arc;
use std::sync::atomic::{
    AtomicU64,
    Ordering,
};
use std::time::{
    Duration,
    SystemTime,
    UNIX_EPOCH,
};
use tikr_core::{
    Asset,
    Decimal,
    Fill,
    Notional,
    Price,
    QuoteId,
    Size,
    Timestamp,
};
use tikr_venue::{
    ClientId,
    VenueError,
};
use tracing::{
    info,
    warn,
};
use uuid::Uuid;

// ---------------------------------------------------------------------------
// EIP-712 domain for Hyperliquid L1 actions
// ---------------------------------------------------------------------------

/// Hyperliquid EIP-712 domain for L1 actions (order, cancel, updateLeverage).
///
/// Source: Python SDK `l1_payload()`. chainId is the Hyperliquid L1 (NOT
/// Arbitrum 42161 which is only for the bridge).
const HL_CHAIN_ID: u64 = 1337;

// ---------------------------------------------------------------------------
// ExchangeClient
// ---------------------------------------------------------------------------

/// HTTP + signing client for Hyperliquid `/exchange` write-side actions.
///
/// Constructed via [`ExchangeClient::new`]. Must not be cloned — the nonce
/// counter is an `Arc<AtomicU64>` shared across clones would cause nonce
/// collisions; callers should use `Arc<ExchangeClient>` if sharing across
/// tasks.
pub struct ExchangeClient {
    http: HttpClient,
    signer: PrivateKeySigner,
    exchange_url: String,
    info_url: String,
    is_mainnet: bool,
    mainnet_writes_enabled: bool,
    /// Monotonically increasing nonce; seeded from epoch-ms at construction.
    nonce: Arc<AtomicU64>,
    /// Cached `universe` index for asset name → asset index lookup.
    /// Built once at construction from `/info { "type": "meta" }`.
    asset_index: std::collections::HashMap<String, u32>,
    /// Number of decimals for size precision per asset (szDecimals from meta).
    sz_decimals: std::collections::HashMap<String, u32>,
}

impl ExchangeClient {
    /// Construct from a signer and environment.
    ///
    /// Performs a one-shot GET to `/info` to populate the asset index and
    /// size-decimal table. Returns an error if the initial metadata fetch fails.
    pub async fn new(env: HyperliquidEnv, signer: PrivateKeySigner) -> Result<Self, VenueError> {
        let (exchange_url, info_url) = match env {
            HyperliquidEnv::Mainnet => (
                "https://api.hyperliquid.xyz/exchange".to_string(),
                "https://api.hyperliquid.xyz/info".to_string(),
            ),
            HyperliquidEnv::Testnet => (
                "https://api.hyperliquid-testnet.xyz/exchange".to_string(),
                "https://api.hyperliquid-testnet.xyz/info".to_string(),
            ),
        };

        let is_mainnet = env == HyperliquidEnv::Mainnet;
        let mainnet_writes_enabled = if is_mainnet {
            std::env::var("TIKR_HL_ENABLE_MAINNET").as_deref() == Ok("1")
        } else {
            true // testnet always enabled
        };

        if is_mainnet && !mainnet_writes_enabled {
            warn!(
                "ExchangeClient: Mainnet env + TIKR_HL_ENABLE_MAINNET not set; write actions will be refused"
            );
        }

        // Seed nonce from epoch-ms. Doc: single binary per key; multi-binary
        // same key = nonce collision = broken (by design).
        let seed_nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        // Without a timeout a lost reply would hold the caller for ever.
        let http = HttpClient::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(internal_err)?;
        let (asset_index, sz_decimals) = fetch_meta(&http, &info_url).await?;

        Ok(Self {
            http,
            signer,
            exchange_url,
            info_url,
            is_mainnet,
            mainnet_writes_enabled,
            nonce: Arc::new(AtomicU64::new(seed_nonce)),
            asset_index,
            sz_decimals,
        })
    }

    // -------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------

    /// Returns `Err(VenueError::Rejected)` if mainnet writes are disabled.
    fn check_mainnet_gate(&self) -> Result<(), VenueError> {
        if self.is_mainnet && !self.mainnet_writes_enabled {
            return Err(VenueError::Rejected {
                reason: "mainnet writes disabled — set TIKR_HL_ENABLE_MAINNET=1".into(),
            });
        }
        Ok(())
    }

    /// Fetch the next nonce (epoch-ms, strictly increasing).
    fn next_nonce(&self) -> u64 {
        // CAS loop: concurrent callers must not collide on the same nonce.
        // Wall clock seeds the floor; `prev + 1` enforces strict monotonicity
        // even when clock resolution is coarse.
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        loop {
            let prev = self.nonce.load(Ordering::Relaxed);
            let next = now_ms.max(prev + 1);
            if self
                .nonce
                .compare_exchange_weak(prev, next, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
            {
                return next;
            }
        }
    }

    /// Look up the `asset` integer index for a coin name.
    fn asset_index_for(&self, coin: &str) -> Result<u32, VenueError> {
        self.asset_index
            .get(coin)
            .copied()
            .ok_or_else(|| VenueError::Rejected {
                reason: format!("unknown asset '{}'; not in Hyperliquid universe", coin),
            })
    }

    /// Format a decimal for the Hyperliquid wire format (normalized, max 8dp).
    fn format_decimal(d: Decimal) -> String {
        // Normalize strips trailing zeros; Decimal::to_string() then gives a
        // clean representation without scientific notation.
        format!("{}", d.normalize())
    }

    /// Round a price to Hyperliquid's tick rules: at most 5 significant
    /// figures AND at most `6 − szDecimals` decimal places (perps).
    /// Integer prices are always allowed regardless of significant figures.
    /// A violating price is rejected by the venue outright.
    fn round_price(price: Decimal, sz_decimals: u32) -> Decimal {
        if price <= Decimal::ZERO {
            return price;
        }
        let max_dp = 6u32.saturating_sub(sz_decimals);
        // Find e with 10^e <= price < 10^(e+1); 5 sig figs → dp = 4 − e.
        let mut e: i32 = 0;
        let mut x = price;
        while x >= Decimal::TEN {
            x /= Decimal::TEN;
            e += 1;
        }
        while x < Decimal::ONE {
            x *= Decimal::TEN;
            e -= 1;
        }
        let sig_dp = (4 - e).max(0) as u32;
        price.round_dp(sig_dp.min(max_dp))
    }

    // -------------------------------------------------------------------
    // Sign + POST
    // -------------------------------------------------------------------

    /// Sign an L1 action and POST it to `/exchange`.
    ///
    /// `action` must be one of the ordered wire structs below — NOT a
    /// `serde_json::Value`. The signature hash is msgpack over the action
    /// bytes in the Python SDK's canonical field order, and the server
    /// recomputes it from the JSON body in *received* order; `Value` maps
    /// serialize alphabetically and produce a hash the server can never
    /// match (every signed action would be rejected).
    ///
    /// Returns the parsed JSON response body.
    async fn post_action<A: serde::Serialize>(
        &self,
        action: A,
        nonce: u64,
    ) -> Result<Value, VenueError> {
        // 1. Compute action_hash: msgpack(action) ++ nonce(8-byte BE) ++ \x00
        let action_bytes =
            rmp_serde::to_vec_named(&action).map_err(|e| VenueError::Internal(Box::new(e)))?;
        let mut hash_input = action_bytes;
        hash_input.extend_from_slice(&nonce.to_be_bytes());
        hash_input.push(0x00); // no vault address

        let connection_id: B256 = keccak256(&hash_input);

        // 2. Build phantom Agent typed data.
        let source = if self.is_mainnet { "a" } else { "b" };
        let agent_hash = sign_agent_eip712(&self.signer, source, connection_id).await?;

        // 3. Build POST body — an ordered struct for the same reason as the
        // action itself (the server hashes the action in received order).
        let body = ExchangeBody {
            action,
            nonce,
            signature: WireSignature {
                r: format!("0x{}", hex::encode(agent_hash.r)),
                s: format!("0x{}", hex::encode(agent_hash.s)),
                v: agent_hash.v,
            },
            vault_address: None,
        };

        // 4. POST.
        let resp = self
            .http
            .post(&self.exchange_url)
            .json(&body)
            .send()
            .await
            .map_err(send_err)?;

        let status = resp.status();
        if status.as_u16() == 429 {
            return Err(VenueError::RateLimited {
                retry_after_ms: 1000,
            });
        }
        // A server error or gateway timeout does not say what became of the
        // action.
        if status.is_server_error() || status.as_u16() == 408 {
            return Err(unknown(format!("HTTP {status}")));
        }

        match resp.json().await {
            Ok(json_resp) => Ok(json_resp),
            Err(_) if status.is_client_error() => Err(VenueError::Rejected {
                reason: format!("HTTP {status}"),
            }),
            Err(e) => Err(unknown(format!("HTTP {status}: unreadable response: {e}"))),
        }
    }

    // -------------------------------------------------------------------
    // Public API
    // -------------------------------------------------------------------

    /// Place an order with the given parameters. Returns the venue-assigned `oid`.
    ///
    /// `tif` can be `"Alo"` (post-only, add-liquidity-only, the default for
    /// [`Venue::quote`]), `"Ioc"` (immediate-or-cancel, used by
    /// [`Venue::market_close`]), or others supported by the Hyperliquid API.
    #[allow(clippy::too_many_arguments)]
    pub async fn place_order(
        &self,
        coin: &str,
        price: Price,
        size: Size,
        is_buy: bool,
        quote_id: QuoteId,
        reduce_only: bool,
        tif: &'static str,
    ) -> Result<u64, VenueError> {
        self.check_mainnet_gate()?;

        let asset = self.asset_index_for(coin)?;
        let cloid = cloid_from_quote_id(quote_id);

        // Round price to 5 significant figures / max decimals (Hyperliquid
        // perp tick rules). Round size to szDecimals for this asset.
        let sz_dec = self.sz_decimals.get(coin).copied().unwrap_or(3);
        let rounded_size = size.0.round_dp(sz_dec);
        let rounded_price = Self::round_price(price.0, sz_dec);
        let price_str = Self::format_decimal(rounded_price);
        let size_str = Self::format_decimal(rounded_size);

        let action = OrderAction {
            kind: "order",
            orders: vec![WireOrder {
                a: asset,
                b: is_buy,
                p: price_str.clone(),
                s: size_str.clone(),
                r: reduce_only,
                t: WireOrderType {
                    limit: WireLimit { tif },
                },
                c: cloid,
            }],
            grouping: "na",
        };

        let nonce = self.next_nonce();
        info!(
            coin,
            price = %price_str,
            size = %size_str,
            is_buy,
            reduce_only,
            tif,
            nonce,
            "placing order"
        );

        self.post_action(action, nonce)
            .await
            .and_then(|resp| parse_order_response(&resp))
            .map_err(|e| e.with_client_id(ClientId(quote_id)))
    }

    /// Cancel an order by `oid` (extracted from `QuoteId`).
    ///
    /// Idempotent: "never placed", "already canceled", "already filled" → `Ok(())`.
    pub async fn cancel_order(&self, coin: &str, oid: u64) -> Result<(), VenueError> {
        parse_cancel_response(&self.send_cancel(coin, oid).await?)
    }

    /// [`Self::cancel_order`] for a replace, which has to know: an order the
    /// venue no longer has is [`VenueError::UnknownQuote`].
    pub(crate) async fn cancel_resting_order(
        &self,
        coin: &str,
        oid: u64,
    ) -> Result<(), VenueError> {
        let resp = self.send_cancel(coin, oid).await?;
        parse_cancel_response(&resp)?;
        match resp
            .pointer("/response/data/statuses/0")
            .and_then(Value::as_str)
        {
            Some("success") => Ok(()),
            _ => Err(VenueError::UnknownQuote),
        }
    }

    /// Send the cancel of one order, and give the answer unread.
    async fn send_cancel(&self, coin: &str, oid: u64) -> Result<Value, VenueError> {
        self.check_mainnet_gate()?;

        let asset = self.asset_index_for(coin)?;

        let action = CancelAction {
            kind: "cancel",
            cancels: vec![WireCancel { a: asset, o: oid }],
        };

        let nonce = self.next_nonce();
        info!(coin, oid, nonce, "canceling order");

        self.post_action(action, nonce).await
    }

    /// Cancel all orders for a coin via cancel-by-coin (bulk cancel).
    ///
    /// Idempotent: no resting orders → success.
    pub async fn cancel_all(&self, coin: &str) -> Result<(), VenueError> {
        self.check_mainnet_gate()?;

        // Query open orders for this coin first; cancel-all = cancel each oid.
        // Defensive startup behaviour: no resting orders → no-op.
        let open_oids = self.fetch_open_order_oids(coin).await?;
        if open_oids.is_empty() {
            info!(coin, "cancel_all: no open orders");
            return Ok(());
        }

        let asset = self.asset_index_for(coin)?;
        let cancels: Vec<WireCancel> = open_oids
            .into_iter()
            .map(|oid| WireCancel { a: asset, o: oid })
            .collect();

        let cancel_action = CancelAction {
            kind: "cancel",
            cancels,
        };

        let nonce = self.next_nonce();
        info!(coin, nonce, "cancel_all for coin");

        let resp = self.post_action(cancel_action, nonce).await?;
        // For bulk cancel, count successes; ignore already-canceled.
        parse_cancel_response(&resp)
    }

    /// Fetch open order IDs for a coin from `/info`.
    async fn fetch_open_order_oids(&self, coin: &str) -> Result<Vec<u64>, VenueError> {
        let user = self.signer.address().to_checksum(None);
        let body = json!({
            "type": "openOrders",
            "user": user,
        });
        let resp = self
            .http
            .post(&self.info_url)
            .json(&body)
            .send()
            .await
            .map_err(network_err)?;
        let orders: Vec<OpenOrderEntry> = resp.json().await.map_err(internal_err)?;
        Ok(orders
            .into_iter()
            .filter(|o| o.coin == coin)
            .map(|o| o.oid)
            .collect())
    }

    /// Set cross-margin leverage to 1x for a coin. Called once at startup.
    pub async fn update_leverage(&self, coin: &str, leverage: u32) -> Result<(), VenueError> {
        self.check_mainnet_gate()?;

        let asset = self.asset_index_for(coin)?;

        let action = UpdateLeverageAction {
            kind: "updateLeverage",
            asset,
            is_cross: true,
            leverage,
        };

        let nonce = self.next_nonce();
        info!(coin, leverage, nonce, "updating leverage");

        let resp = self.post_action(action, nonce).await?;
        parse_generic_ok(&resp)
    }

    /// Cancel a single order by its venue-assigned `oid`.
    ///
    /// Looks up the asset index from open orders (the cancel action requires
    /// `a`), then cancels. An oid not found in open orders is treated as
    /// already-resolved (idempotent success).
    pub async fn cancel_by_oid_raw(&self, oid: u64) -> Result<(), VenueError> {
        self.check_mainnet_gate()?;

        let (asset, real_oid) = self.fetch_asset_for_oid(oid).await?;
        if let Some(asset) = asset {
            let cancel_action = CancelAction {
                kind: "cancel",
                cancels: vec![WireCancel {
                    a: asset,
                    o: real_oid,
                }],
            };
            let nonce = self.next_nonce();
            let resp = self.post_action(cancel_action, nonce).await?;
            return parse_cancel_response(&resp);
        }
        Ok(())
    }

    /// Cancel a single order by cloid (128-bit hex string).
    ///
    /// Used by [`crate::Hyperliquid::cancel`] which knows the cloid but not
    /// necessarily the asset integer index.
    ///
    /// Idempotent on already-canceled / already-filled strings.
    pub async fn cancel_by_cloid_raw(&self, cloid: &str) -> Result<(), VenueError> {
        self.check_mainnet_gate()?;

        // We need the asset index to cancel by cloid. Since `cancelByCloid`
        // requires asset + cloid, and we don't store the asset in the cloid
        // itself, we look up the open order by cloid via /info first.
        let oid = self.fetch_oid_for_cloid(cloid).await?;
        if let Some(oid) = oid {
            // We still need the asset. Fetch it from the open order.
            let (asset, real_oid) = self.fetch_asset_for_oid(oid).await?;
            if let Some(asset) = asset {
                let cancel_action = CancelAction {
                    kind: "cancel",
                    cancels: vec![WireCancel {
                        a: asset,
                        o: real_oid,
                    }],
                };
                let nonce = self.next_nonce();
                let resp = self.post_action(cancel_action, nonce).await?;
                return parse_cancel_response(&resp);
            }
        }
        // If cloid not found in open orders, treat as idempotent success.
        Ok(())
    }

    /// Find the oid matching a cloid in open orders.
    async fn fetch_oid_for_cloid(&self, cloid: &str) -> Result<Option<u64>, VenueError> {
        let user = self.signer.address().to_checksum(None);
        let body = serde_json::json!({ "type": "openOrders", "user": user });
        let resp = self
            .http
            .post(&self.info_url)
            .json(&body)
            .send()
            .await
            .map_err(network_err)?;
        let orders: Vec<OpenOrderWithCloidEntry> = resp.json().await.map_err(internal_err)?;
        Ok(orders
            .into_iter()
            .find(|o| o.cloid.as_deref() == Some(cloid))
            .map(|o| o.oid))
    }

    /// Find the (asset, oid) for a given oid across all open orders.
    async fn fetch_asset_for_oid(&self, target_oid: u64) -> Result<(Option<u32>, u64), VenueError> {
        let user = self.signer.address().to_checksum(None);
        let body = serde_json::json!({ "type": "openOrders", "user": user });
        let resp = self
            .http
            .post(&self.info_url)
            .json(&body)
            .send()
            .await
            .map_err(network_err)?;
        let orders: Vec<OpenOrderWithCloidEntry> = resp.json().await.map_err(internal_err)?;
        for o in orders {
            if o.oid == target_oid {
                let asset = self.asset_index.get(&o.coin).copied();
                return Ok((asset, target_oid));
            }
        }
        Ok((None, target_oid))
    }

    /// Return the signer's Ethereum address (for WS subscriptions etc.).
    pub fn address(&self) -> String {
        self.signer.address().to_checksum(None)
    }
}

// ---------------------------------------------------------------------------
// Signed-action wire types
// ---------------------------------------------------------------------------
//
// Field DECLARATION ORDER in these structs is load-bearing: it must match
// the Python SDK's canonical insertion order exactly. The action hash is
// msgpack over these bytes, and the server recomputes the hash from the
// JSON body in the order it was received — serde struct serialization
// preserves declaration order for both encodings, `serde_json::Value` does
// not (BTreeMap → alphabetical → hash mismatch → every action rejected).

/// `{"limit": {"tif": ...}}` order type wrapper.
#[derive(serde::Serialize)]
struct WireOrderType {
    limit: WireLimit,
}

#[derive(serde::Serialize)]
struct WireLimit {
    tif: &'static str,
}

/// One order in an `order` action. Canonical order: a, b, p, s, r, t, c.
#[derive(serde::Serialize)]
struct WireOrder {
    a: u32,
    b: bool,
    p: String,
    s: String,
    r: bool,
    t: WireOrderType,
    c: String,
}

/// `order` action. Canonical order: type, orders, grouping.
#[derive(serde::Serialize)]
struct OrderAction {
    #[serde(rename = "type")]
    kind: &'static str,
    orders: Vec<WireOrder>,
    grouping: &'static str,
}

/// One cancel target. Canonical order: a, o.
#[derive(serde::Serialize)]
struct WireCancel {
    a: u32,
    o: u64,
}

/// `cancel` action. Canonical order: type, cancels.
#[derive(serde::Serialize)]
struct CancelAction {
    #[serde(rename = "type")]
    kind: &'static str,
    cancels: Vec<WireCancel>,
}

/// `updateLeverage` action. Canonical order: type, asset, isCross, leverage.
#[derive(serde::Serialize)]
struct UpdateLeverageAction {
    #[serde(rename = "type")]
    kind: &'static str,
    asset: u32,
    #[serde(rename = "isCross")]
    is_cross: bool,
    leverage: u32,
}

#[derive(serde::Serialize)]
struct WireSignature {
    r: String,
    s: String,
    v: u8,
}

/// `/exchange` POST body. Canonical order: action, nonce, signature,
/// vaultAddress.
#[derive(serde::Serialize)]
struct ExchangeBody<A: serde::Serialize> {
    action: A,
    nonce: u64,
    signature: WireSignature,
    #[serde(rename = "vaultAddress")]
    vault_address: Option<String>,
}

// ---------------------------------------------------------------------------
// EIP-712 Agent signing
// ---------------------------------------------------------------------------

/// EIP-712 signature components.
struct Sig {
    r: [u8; 32],
    s: [u8; 32],
    v: u8,
}

/// Sign the phantom Agent struct with EIP-712.
///
/// Domain: `{ name: "Exchange", version: "1", chainId: 1337, verifyingContract: 0x0..0 }`.
/// Types: `Agent: [{name: "source", type: "string"}, {name: "connectionId", type: "bytes32"}]`.
/// Message: `{ source: "a"|"b", connectionId: <B256> }`.
async fn sign_agent_eip712(
    signer: &PrivateKeySigner,
    source: &str,
    connection_id: B256,
) -> Result<Sig, VenueError> {
    // Build the EIP-712 struct hash manually.
    // typeHash = keccak256("Agent(string source,bytes32 connectionId)")
    let type_hash = keccak256(b"Agent(string source,bytes32 connectionId)");

    // Encode type hash ++ keccak256(source) ++ connectionId
    let source_hash = keccak256(source.as_bytes());

    let mut struct_data = Vec::with_capacity(96);
    struct_data.extend_from_slice(type_hash.as_slice());
    struct_data.extend_from_slice(source_hash.as_slice());
    struct_data.extend_from_slice(connection_id.as_slice());
    let struct_hash = keccak256(&struct_data);

    // Domain separator.
    // domainTypeHash = keccak256("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)")
    let domain_type_hash = keccak256(
        b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
    );
    let name_hash = keccak256(b"Exchange");
    let version_hash = keccak256(b"1");
    let chain_id_bytes: [u8; 32] = {
        let mut b = [0u8; 32];
        b[24..32].copy_from_slice(&HL_CHAIN_ID.to_be_bytes());
        b
    };
    let verifying_contract = Address::ZERO;

    let mut domain_data = Vec::with_capacity(160);
    domain_data.extend_from_slice(domain_type_hash.as_slice());
    domain_data.extend_from_slice(name_hash.as_slice());
    domain_data.extend_from_slice(version_hash.as_slice());
    domain_data.extend_from_slice(&chain_id_bytes);
    // address is padded to 32 bytes (left-padded with zeros)
    domain_data.extend_from_slice(&[0u8; 12]);
    domain_data.extend_from_slice(verifying_contract.as_slice());
    let domain_separator = keccak256(&domain_data);

    // Final digest: keccak256("\x19\x01" ++ domainSeparator ++ structHash)
    let mut digest_input = Vec::with_capacity(66);
    digest_input.push(0x19u8);
    digest_input.push(0x01u8);
    digest_input.extend_from_slice(domain_separator.as_slice());
    digest_input.extend_from_slice(struct_hash.as_slice());
    let digest = keccak256(&digest_input);

    // Sign the raw digest (not hashed again — alloy sign_hash signs the raw 32 bytes).
    let sig = signer
        .sign_hash(&digest)
        .await
        .map_err(|e| VenueError::Internal(Box::new(std::io::Error::other(e.to_string()))))?;

    let sig_bytes = sig.as_bytes();
    // alloy signature: [r(32) | s(32) | v(1)] where v is already 27 or 28
    // (alloy uses legacy Ethereum v encoding, not the raw recovery id 0/1).
    let mut r = [0u8; 32];
    let mut s = [0u8; 32];
    r.copy_from_slice(&sig_bytes[0..32]);
    s.copy_from_slice(&sig_bytes[32..64]);
    let v = sig_bytes[64]; // already 27 or 28

    Ok(Sig { r, s, v })
}

// ---------------------------------------------------------------------------
// Response parsers
// ---------------------------------------------------------------------------

fn parse_order_response(resp: &Value) -> Result<u64, VenueError> {
    // Success: {"status":"ok","response":{"type":"order","data":{"statuses":[{"resting":{"oid":N}}]}}}
    // Error:   {"status":"ok","response":{"type":"order","data":{"statuses":[{"error":"..."}]}}}
    // Outer error: {"status":"err","response":"..."}
    if resp.get("status").and_then(Value::as_str) == Some("err") {
        let reason = resp
            .get("response")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        return classify_rejection(reason);
    }
    // An answer of another shape does not say the order was not placed.
    let status = resp
        .pointer("/response/data/statuses/0")
        .ok_or_else(|| unknown(format!("unexpected order response shape: {resp}")))?;
    if let Some(resting) = status.get("resting") {
        let oid = resting
            .get("oid")
            .and_then(Value::as_u64)
            .ok_or_else(|| unknown("missing oid"))?;
        info!(oid, "order placed");
        return Ok(oid);
    }
    if let Some(err) = status.get("error").and_then(Value::as_str) {
        return classify_rejection(err.to_string());
    }
    // "filled" immediately is also possible for Ioc — not expected for Alo.
    // A missing oid must be an error, not a silent 0: QuoteId(0) breaks all
    // subsequent cancel/fill correlation for the order.
    if let Some(filled) = status.get("filled") {
        let oid = filled
            .get("oid")
            .and_then(Value::as_u64)
            .ok_or_else(|| unknown("filled status missing oid"))?;
        return Ok(oid);
    }
    Err(unknown(format!("unexpected order status: {status}")))
}

fn parse_cancel_response(resp: &Value) -> Result<(), VenueError> {
    if resp.get("status").and_then(Value::as_str) == Some("err") {
        let reason = resp
            .get("response")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        // Idempotent cancel strings.
        if is_idempotent_cancel(reason) {
            return Ok(());
        }
        return Err(VenueError::Rejected {
            reason: reason.to_string(),
        });
    }
    // Per-order statuses in bulk cancel, each `"success"` or `{"error": ...}`.
    // Any other shape does not say whether the orders still rest.
    let unexpected = || unknown(format!("unexpected cancel response: {resp}"));
    let statuses = resp
        .pointer("/response/data/statuses")
        .and_then(Value::as_array)
        .filter(|_| resp.get("status").and_then(Value::as_str) == Some("ok"))
        .ok_or_else(unexpected)?;
    for s in statuses {
        if s.as_str() == Some("success") {
            continue;
        }
        let err = s
            .get("error")
            .and_then(Value::as_str)
            .ok_or_else(unexpected)?;
        if !is_idempotent_cancel(err) {
            return Err(VenueError::Rejected {
                reason: err.to_string(),
            });
        }
    }
    Ok(())
}

fn parse_generic_ok(resp: &Value) -> Result<(), VenueError> {
    if resp.get("status").and_then(Value::as_str) == Some("err") {
        let reason = resp
            .get("response")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        return Err(VenueError::Rejected {
            reason: reason.to_string(),
        });
    }
    Ok(())
}

/// Returns true if the cancel error string is idempotent (safe to ignore).
pub(crate) fn is_idempotent_cancel(err: &str) -> bool {
    let lower = err.to_lowercase();
    lower.contains("never placed")
        || lower.contains("already canceled")
        || lower.contains("already filled")
        || lower.contains("order not found")
        || lower.contains("no such")
}

fn classify_rejection(reason: String) -> Result<u64, VenueError> {
    let lower = reason.to_lowercase();
    if lower.contains("post-only") || lower.contains("would have crossed") {
        return Err(VenueError::Rejected {
            reason: format!("post-only crossed: {}", reason),
        });
    }
    if lower.contains("insufficient") || lower.contains("not enough margin") {
        return Err(VenueError::InsufficientBalance {
            need: Size(Decimal::ZERO),
            have: Size(Decimal::ZERO),
        });
    }
    Err(VenueError::Rejected { reason })
}

// ---------------------------------------------------------------------------
// Metadata fetch
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct MetaResponse {
    universe: Vec<AssetMeta>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AssetMeta {
    name: String,
    sz_decimals: u32,
}

#[derive(Debug, Deserialize)]
struct OpenOrderEntry {
    coin: String,
    oid: u64,
}

#[derive(Debug, Deserialize)]
struct OpenOrderWithCloidEntry {
    coin: String,
    oid: u64,
    cloid: Option<String>,
}

async fn fetch_meta(
    http: &HttpClient,
    info_url: &str,
) -> Result<
    (
        std::collections::HashMap<String, u32>,
        std::collections::HashMap<String, u32>,
    ),
    VenueError,
> {
    let body = json!({ "type": "meta" });
    let resp = http
        .post(info_url)
        .json(&body)
        .send()
        .await
        .map_err(network_err)?;
    let meta: MetaResponse = resp.json().await.map_err(internal_err)?;

    let mut asset_index = std::collections::HashMap::new();
    let mut sz_decimals = std::collections::HashMap::new();
    for (i, asset) in meta.universe.iter().enumerate() {
        asset_index.insert(asset.name.clone(), i as u32);
        sz_decimals.insert(asset.name.clone(), asset.sz_decimals);
    }
    Ok((asset_index, sz_decimals))
}

// ---------------------------------------------------------------------------
// QuoteId ↔ cloid helpers
// ---------------------------------------------------------------------------

/// Derive a cloid from a `QuoteId`: `"0x{:032x}"` of the UUID's u128.
pub fn cloid_from_quote_id(id: QuoteId) -> String {
    format!("0x{:032x}", id.0.as_u128())
}

/// Derive a `QuoteId` from a Hyperliquid `oid` (u64).
///
/// High 64 bits of the UUID are zero; vendor-assigned `oid` values fit in
/// 64 bits so no information is lost.
pub fn quote_id_from_oid(oid: u64) -> QuoteId {
    QuoteId::from_uuid(Uuid::from_u128(oid as u128))
}

/// Extract `oid` from a `QuoteId`.
///
/// See `quote_id_from_oid` for the encoding contract.
pub fn oid_from_quote_id(id: QuoteId) -> u64 {
    id.0.as_u128() as u64
}

// ---------------------------------------------------------------------------
// Error helpers (reuse pattern from client.rs)
// ---------------------------------------------------------------------------

pub(crate) fn network_err(e: reqwest::Error) -> VenueError {
    VenueError::Network(std::io::Error::other(e.without_url()))
}

/// A request that may or may not have been carried out.
fn unknown(reason: impl std::fmt::Display) -> VenueError {
    VenueError::Unknown {
        reason: reason.to_string(),
        client_id: None,
    }
}

/// The error of an action that got no response. Only a connection that was
/// never made shows that the venue did not get it.
fn send_err(e: reqwest::Error) -> VenueError {
    if e.is_connect() || e.is_builder() {
        network_err(e)
    } else {
        unknown(format!("no response: {:?}", e.without_url()))
    }
}

pub(crate) fn internal_err(e: reqwest::Error) -> VenueError {
    VenueError::Internal(Box::new(e))
}

// ---------------------------------------------------------------------------
// userEvents fill mapping
// ---------------------------------------------------------------------------

/// Map a `userEvents` fill payload to a [`Fill`].
///
/// `oid` is widened to `Uuid::from_u128(oid as u128)` → `QuoteId`.
pub fn fill_from_user_event(_coin: &str, f: &UserEventFill) -> Fill {
    let side = if f.side == "B" {
        tikr_core::Side::Bid
    } else {
        tikr_core::Side::Ask
    };
    let fee = parse_decimal_str(&f.fee);
    Fill {
        quote_id: quote_id_from_oid(f.oid),
        price: Price(parse_decimal_str(&f.px)),
        size: Size(parse_decimal_str(&f.sz)),
        fee_asset: Asset::new(&f.fee_token),
        fee_amount: fee,
        fee_quote: Notional(fee),
        side,
        is_full: false,
        ts: Timestamp(f.time.saturating_mul(1_000_000)),
        // Venue trade id keeps `fills_since` reconciliation from
        // double-counting fills already applied from this WS event.
        trade_id: Some(f.tid),
    }
}

fn parse_decimal_str(s: &str) -> Decimal {
    use std::str::FromStr;
    match Decimal::from_str(s) {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!(value = %s, error = %e, "userEvents: failed to parse decimal — defaulting to 0");
            Decimal::ZERO
        }
    }
}

/// Fill shape from `userEvents` WS channel.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserEventFill {
    /// Fill price.
    pub px: String,
    /// Fill size.
    pub sz: String,
    /// User side: "B" or "A".
    pub side: String,
    /// Fee amount.
    pub fee: String,
    /// Fee currency.
    pub fee_token: String,
    /// Venue-assigned order id.
    pub oid: u64,
    /// Fill time in milliseconds.
    pub time: u64,
    /// Venue-side trade id — the `fills_since` dedup key.
    #[serde(default)]
    pub tid: u64,
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    /// cloid must be exactly 32 hex chars after the "0x" prefix (64 chars total? No —
    /// Hyperliquid cloid is 128-bit = 32 hex chars = 34 chars with "0x").
    #[test]
    fn cloid_from_quote_id_is_32_hex_chars() {
        let uuid = Uuid::from_u128(0xdeadbeef_cafe_1234_5678_abcdef012345u128);
        let id = QuoteId(uuid);
        let cloid = cloid_from_quote_id(id);
        assert!(cloid.starts_with("0x"), "cloid must start with 0x");
        let hex_part = &cloid[2..];
        assert_eq!(
            hex_part.len(),
            32,
            "hex portion must be exactly 32 chars (128-bit)"
        );
        assert!(
            hex_part.chars().all(|c| c.is_ascii_hexdigit()),
            "must be valid hex"
        );
    }

    /// Nonce counter increments strictly from the seeded value.
    #[test]
    fn nonce_strictly_increasing() {
        let seed = 1_000_000u64;
        let counter = AtomicU64::new(seed);

        // Simulate next_nonce logic: max(now_ms, prev+1).
        // In the test we use a fixed "now" to isolate clock dependency.
        let now_ms = seed; // same as seed (won't trigger max branch)
        let prev = counter.load(Ordering::Relaxed);
        let next = now_ms.max(prev + 1);
        counter.store(next, Ordering::Relaxed);
        assert_eq!(next, seed + 1);

        // Second call must be > first.
        let prev2 = counter.load(Ordering::Relaxed);
        let next2 = now_ms.max(prev2 + 1);
        counter.store(next2, Ordering::Relaxed);
        assert!(next2 > next, "nonce must strictly increase");
    }

    /// Cancel response parser treats idempotent strings as Ok.
    #[test]
    fn cancel_response_idempotent_on_already_canceled_string() {
        let idempotent_cases = [
            "never placed",
            "already canceled",
            "already filled",
            "order not found",
            "Order never placed",      // mixed case
            "Already Canceled by FOK", // prefix match
        ];
        for case in idempotent_cases {
            assert!(
                is_idempotent_cancel(case),
                "expected idempotent for: {case}"
            );
        }
        // A real error must NOT be idempotent.
        assert!(!is_idempotent_cancel("signature verification failed"));
        assert!(!is_idempotent_cancel("insufficient margin"));
    }

    /// Every signed write of a mainnet client with the gate closed is refused
    /// before it sends anything: nothing listens on the url.
    #[tokio::test]
    async fn a_closed_mainnet_gate_refuses_every_write() {
        let mut client = unknown_tests::client("http://127.0.0.1:9".into());
        client.is_mainnet = true;
        client.mainnet_writes_enabled = false;
        let (id, one) = (QuoteId::new(), Size(Decimal::ONE));

        let results = [
            client
                .place_order("BTC", Price(Decimal::ONE), one, true, id, false, "Alo")
                .await
                .map(|_| ()),
            client.cancel_order("BTC", 7).await,
            client.cancel_resting_order("BTC", 7).await,
            client.cancel_all("BTC").await,
            client.update_leverage("BTC", 1).await,
            client.cancel_by_oid_raw(7).await,
            client.cancel_by_cloid_raw("0x07").await,
        ];

        for result in results {
            assert!(
                matches!(&result, Err(VenueError::Rejected { reason }) if reason.contains("mainnet writes disabled")),
                "{result:?}"
            );
        }
    }

    /// userEvents fill mapping must not claim is_full — Hyperliquid does
    /// not expose remaining size in the fill payload.
    #[test]
    fn user_event_fill_is_partial() {
        let event = UserEventFill {
            px: "50000.0".into(),
            sz: "0.5".into(),
            side: "B".into(),
            fee: "0.01".into(),
            fee_token: "USDC".into(),
            oid: 999,
            time: 1_730_000_000_000,
            tid: 111,
        };
        let fill = fill_from_user_event("BTC", &event);
        assert!(
            !fill.is_full,
            "userEvent fill must not claim is_full (Hyperliquid does not expose remaining size)"
        );
        assert_eq!(fill.trade_id, Some(111));
        assert_eq!(fill.side, tikr_core::Side::Bid);
    }

    /// fill_from_user_event marks ask-side fill correctly.
    #[test]
    fn user_event_fill_ask_side() {
        let event = UserEventFill {
            px: "3000.0".into(),
            sz: "1.0".into(),
            side: "A".into(),
            fee: "0.03".into(),
            fee_token: "USDC".into(),
            oid: 1000,
            time: 1_730_000_001_000,
            tid: 222,
        };
        let fill = fill_from_user_event("ETH", &event);
        assert_eq!(fill.side, tikr_core::Side::Ask);
        assert!(!fill.is_full);
    }

    /// parse_cancel_response rejects non-idempotent errors.
    #[test]
    fn cancel_response_rejects_non_idempotent_errors() {
        let cases = [
            (
                r#"{"status":"ok","response":{"type":"order","data":{"statuses":[{"error":"signature verification failed"}]}}}"#,
                "signature verification failed",
            ),
            (
                r#"{"status":"ok","response":{"type":"order","data":{"statuses":[{"error":"insufficient margin"}]}}}"#,
                "insufficient margin",
            ),
        ];
        for (json_str, expected_reason) in &cases {
            let v: serde_json::Value = serde_json::from_str(json_str).unwrap();
            let result = parse_cancel_response(&v);
            match result {
                Err(VenueError::Rejected { reason }) => {
                    assert!(
                        reason.contains(expected_reason),
                        "expected '{expected_reason}' in '{reason}'"
                    );
                }
                other => panic!("expected Rejected for '{expected_reason}', got {other:?}"),
            }
        }
    }

    /// parse_cancel_response returns Ok for idempotent cancel errors.
    #[test]
    fn cancel_response_ok_for_idempotent_errors() {
        let cases = [
            r#"{"status":"ok","response":{"type":"order","data":{"statuses":[{"error":"order not found"}]}}}"#,
            r#"{"status":"ok","response":{"type":"order","data":{"statuses":[{"error":"already canceled"}]}}}"#,
            r#"{"status":"ok","response":{"type":"order","data":{"statuses":[{"error":"never placed"}]}}}"#,
        ];
        for json_str in &cases {
            let v: serde_json::Value = serde_json::from_str(json_str).unwrap();
            let result = parse_cancel_response(&v);
            assert!(
                result.is_ok(),
                "expected Ok for idempotent cancel: {json_str}"
            );
        }
    }

    /// parse_cancel_response handles outer error status.
    #[test]
    fn cancel_response_outer_error_rejected() {
        let v: serde_json::Value =
            serde_json::from_str(r#"{"status":"err","response":"invalid nonce"}"#).unwrap();
        let result = parse_cancel_response(&v);
        match result {
            Err(VenueError::Rejected { reason }) => {
                assert!(reason.contains("invalid nonce"));
            }
            other => panic!("expected Rejected, got {other:?}"),
        }
    }

    /// market_close price convention: 0 for sell (close long), high for buy (close short).
    #[test]
    fn market_close_price_convention() {
        // Close long (sell) → price 0
        let ask_price = Price(Decimal::ZERO);
        assert_eq!(ask_price.0, Decimal::ZERO);

        // Close short (buy) → very high price
        let buy_price = Price(Decimal::from(1_000_000_000u64));
        assert!(buy_price.0 > Decimal::from(500_000u64));

        // Both must round-trip through format_decimal without error
        assert_eq!(ExchangeClient::format_decimal(ask_price.0), "0");
        assert_eq!(ExchangeClient::format_decimal(buy_price.0), "1000000000");
    }

    /// WireOrder reduce_only field is correctly mapped.
    #[test]
    fn wire_order_reduce_only() {
        // We can't construct an ExchangeClient (needs network),
        // but we can verify the WireOrder struct serialization
        // includes the `r` field in the correct position.
        let order = WireOrder {
            a: 0,
            b: true,
            p: "50000.0".into(),
            s: "0.1".into(),
            r: true,
            t: WireOrderType {
                limit: WireLimit { tif: "Ioc" },
            },
            c: "0x00000000000000000000000000000001".into(),
        };
        let json = serde_json::to_value(&order).unwrap();
        assert_eq!(json["r"], true);
        assert_eq!(json["t"]["limit"]["tif"], "Ioc");

        let order_no_reduce = WireOrder {
            r: false,
            t: WireOrderType {
                limit: WireLimit { tif: "Alo" },
            },
            ..order
        };
        let json = serde_json::to_value(&order_no_reduce).unwrap();
        assert_eq!(json["r"], false);
        assert_eq!(json["t"]["limit"]["tif"], "Alo");
    }
}

#[cfg(test)]
pub(crate) mod unknown_tests;
