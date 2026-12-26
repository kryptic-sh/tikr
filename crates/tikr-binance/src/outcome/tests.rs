//! What each answer means, against a local listener.

use std::collections::HashMap;
use std::sync::{
    Arc,
    Mutex,
};
use std::time::Duration;

use ed25519_dalek::SigningKey;
use futures::{
    SinkExt,
    StreamExt,
};
use reqwest::Client as HttpClient;
use serde_json::{
    Value,
    json,
};
use tikr_core::{
    Asset,
    Decimal,
    MarketKind,
    Price,
    QuoteKind,
    Side,
    Size,
    Symbol,
    TimeInForce,
    VenueId,
};
use tikr_venue::{
    ClientId,
    OrderState,
    QuoteId,
    QuoteIntent,
    Venue,
    VenueError,
};
use tokio::io::{
    AsyncReadExt,
    AsyncWriteExt,
};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

use crate::exchange_info::parse_exchange_info;
use crate::sign::BinanceKeyMaterial;
use crate::ws_order::WsOrderClient;
use crate::{
    BinanceClient,
    BinanceEnv,
};

/// How a listener treats one request.
#[derive(Clone)]
pub(crate) enum Reply {
    /// An HTTP status line and body.
    Answer(&'static str, &'static str),
    /// `200 OK` with this body, after long enough for an earlier reply to have
    /// been read.
    Late(&'static str),
    /// Keep the connection open and say nothing.
    Never,
    /// Close the connection without a word.
    Drop,
}

/// The request lines a listener has seen.
type Seen = Arc<Mutex<Vec<String>>>;

/// Serve `replies` in turn, the last one for ever. Returns the base url.
pub(crate) async fn listener(replies: Vec<Reply>) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Seen::default();
    let log = seen.clone();
    tokio::spawn(async move {
        let mut held = Vec::new();
        let mut next = 0;
        while let Ok((mut socket, _)) = listener.accept().await {
            // A signed request carries everything in its head.
            let mut request = Vec::new();
            let mut chunk = [0u8; 4096];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                match socket.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => request.extend_from_slice(&chunk[..n]),
                }
            }
            let head = String::from_utf8_lossy(&request);
            log.lock()
                .unwrap()
                .push(head.lines().next().unwrap_or_default().to_string());
            let mut reply = replies[next.min(replies.len() - 1)].clone();
            next += 1;
            if let Reply::Late(body) = reply {
                tokio::time::sleep(Duration::from_millis(500)).await;
                reply = Reply::Answer("200 OK", body);
            }
            match reply {
                Reply::Answer(status, body) => {
                    let response = format!(
                        "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                }
                Reply::Never => held.push(socket),
                Reply::Drop => drop(socket),
                Reply::Late(_) => unreachable!("answered above"),
            }
        }
    });
    (url, seen)
}

/// A local WebSocket server that answers the first frame with `reply`, if it
/// has one, and then says nothing.
pub(crate) async fn ws_replying(reply: Option<&'static str>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        if let Some(reply) = reply {
            ws.next().await;
            ws.send(Message::Text(reply.into())).await.unwrap();
        }
        std::future::pending::<()>().await;
    });
    url
}

/// `error` as `{e}`, `{e:#}` and `{e:?}` show it.
pub(crate) fn shown(error: &VenueError) -> String {
    format!("{error}\n{error:#}\n{error:?}")
}

pub(crate) fn client(rest_url: String, timeout: Duration) -> BinanceClient {
    let info = serde_json::from_str(r#"{"symbols":[{"symbol":"BTCUSDT","filters":[]}]}"#).unwrap();
    BinanceClient {
        env: BinanceEnv::FuturesTestnet,
        http: HttpClient::builder()
            .no_proxy()
            .timeout(timeout)
            .build()
            .unwrap(),
        rest_url,
        api_key: "key".into(),
        key_material: BinanceKeyMaterial::Hmac {
            secret: "secret".into(),
        },
        mainnet_writes_enabled: true,
        exchange_info_cache: parse_exchange_info(&info),
        commission_maker_bps: HashMap::new(),
        quote_symbols: Arc::default(),
        unlisted: Arc::default(),
        ws_order: None,
    }
}

/// A client of a listener serving `replies`.
async fn serving(replies: Vec<Reply>) -> (BinanceClient, Seen) {
    let (url, seen) = listener(replies).await;
    (client(url, Duration::from_secs(5)), seen)
}

pub(crate) fn symbol() -> Symbol {
    Symbol {
        base: Asset::new("BTC"),
        quote: Asset::new("USDT"),
        venue: VenueId::new("binance"),
        kind: MarketKind::Perp,
    }
}

pub(crate) fn intent(price: i64) -> QuoteIntent {
    QuoteIntent {
        symbol: symbol(),
        side: Side::Bid,
        price: Price(Decimal::from(price)),
        size: Size(Decimal::ONE),
        tif: TimeInForce::PostOnly,
        kind: QuoteKind::Point,
        reduce_only: false,
    }
}

pub(crate) fn order(id: u64) -> QuoteId {
    QuoteId::from_uuid(Uuid::from_u128(u128::from(id)))
}

/// The caller knows that nothing has filled, so an amend reads nothing.
const NONE_FILLED: Option<Size> = Some(Size(Decimal::ZERO));

/// A batch's amend of an order with nothing filled.
fn leg(id: u64, price: i64) -> (QuoteId, QuoteIntent, Option<Size>) {
    (order(id), intent(price), NONE_FILLED)
}

fn filled(size: &str) -> Option<Size> {
    Some(Size(Decimal::from_str_exact(size).unwrap()))
}

fn client_id_of(error: &VenueError) -> ClientId {
    match error {
        VenueError::Unknown {
            client_id: Some(id),
            ..
        } => *id,
        other => panic!("not an unknown placement: {other:?}"),
    }
}

/// The `clientOrderId` hex of `id`.
fn hex_of(id: ClientId) -> String {
    format!("{:032x}", id.0.0.as_u128())
}

const TIMEOUT: &str = r#"{"code":-1007,"msg":"Timeout waiting for response from backend server."}"#;

#[tokio::test]
async fn a_reply_that_comes_too_late_is_unknown_and_names_the_order() {
    let (url, seen) = listener(vec![Reply::Never]).await;
    // Time enough to connect and send on a loaded machine.
    let client = client(url, Duration::from_secs(2));
    let error = client.quote(intent(100)).await.unwrap_err();
    let id = client_id_of(&error);
    let sent = seen.lock().unwrap()[0].clone();
    assert!(
        sent.contains(&format!("newClientOrderId={}", hex_of(id))),
        "{sent}"
    );
    assert!(!error.to_string().contains("signature="), "{error}");
}

#[tokio::test]
async fn an_answer_that_does_not_say_leaves_the_outcome_unknown() {
    for reply in [
        Reply::Drop,
        Reply::Answer("503 Service Unavailable", "<html>busy</html>"),
        Reply::Answer("502 Bad Gateway", ""),
        Reply::Answer("408 Request Timeout", TIMEOUT),
        Reply::Answer("400 Bad Request", TIMEOUT),
        Reply::Answer(
            "400 Bad Request",
            r#"{"code":-1006,"msg":"An unexpected response was received."}"#,
        ),
        Reply::Answer("200 OK", "not json"),
        Reply::Answer("200 OK", "{}"),
    ] {
        let label = match &reply {
            Reply::Answer(status, body) => format!("{status} {body}"),
            _ => "dropped".into(),
        };
        let (client, _) = serving(vec![reply]).await;
        let error = client.quote(intent(100)).await.unwrap_err();
        assert!(
            matches!(
                error,
                VenueError::Unknown {
                    client_id: Some(_),
                    ..
                }
            ),
            "{label}: {error:?}"
        );
    }
}

#[tokio::test]
async fn a_refusal_stays_a_refusal() {
    let (client, _) = serving(vec![
        Reply::Answer("400 Bad Request", r#"{"code":-2010,"msg":"no margin"}"#),
        Reply::Answer("400 Bad Request", r#"{"code":-2022,"msg":"reduce only"}"#),
        Reply::Answer("429 Too Many Requests", ""),
        Reply::Answer("404 Not Found", "nothing here"),
    ])
    .await;
    assert!(matches!(
        client.quote(intent(100)).await,
        Err(VenueError::InsufficientBalance { .. })
    ));
    assert!(matches!(
        client.quote(intent(100)).await,
        Err(VenueError::ReduceOnlyRejected { .. })
    ));
    assert!(matches!(
        client.quote(intent(100)).await,
        Err(VenueError::RateLimited { .. })
    ));
    assert!(matches!(
        client.quote(intent(100)).await,
        Err(VenueError::Rejected { .. })
    ));
}

#[tokio::test]
async fn a_venue_that_was_never_reached_got_nothing() {
    let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", free.local_addr().unwrap());
    drop(free);
    let client = client(url, Duration::from_secs(5));
    assert!(matches!(
        client.quote(intent(100)).await,
        Err(VenueError::Network(_))
    ));
}

#[tokio::test]
async fn every_write_reports_an_unknown_outcome() {
    let (client, _) = serving(vec![Reply::Answer("503 Service Unavailable", "")]).await;
    client
        .quote_symbols
        .lock()
        .unwrap()
        .insert(order(7), ("BTCUSDT".into(), "coid".into()));
    let unknown = |result: Result<(), VenueError>| {
        assert!(
            matches!(result, Err(VenueError::Unknown { .. })),
            "{result:?}"
        );
    };
    unknown(client.cancel(order(7)).await);
    unknown(client.batch_cancel(vec![order(7)]).await.remove(0));
    unknown(client.cancel_all(&symbol()).await);
    unknown(
        client
            .market_close(&symbol(), Side::Ask, Size(Decimal::ONE))
            .await
            .map(drop),
    );
    unknown(client.requote(order(7), intent(100), NONE_FILLED).await);
    let limit = client
        .reduce_only_limit(
            &symbol(),
            Side::Ask,
            Price(Decimal::from(101)),
            Size(Decimal::ONE),
        )
        .await
        .unwrap_err();
    client_id_of(&limit);
}

#[tokio::test]
async fn each_leg_of_an_unanswered_batch_names_its_own_order() {
    let (client, seen) = serving(vec![Reply::Answer("503 Service Unavailable", "")]).await;
    let results = client.batch_quote(vec![intent(100), intent(99)]).await;
    let ids: Vec<ClientId> = results
        .iter()
        .map(|r| client_id_of(r.as_ref().unwrap_err()))
        .collect();
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert_ne!(ids[0], ids[1]);
}

#[tokio::test]
async fn each_leg_of_a_batch_reply_is_read_for_itself() {
    for body in [
        r#"[{"orderId":1},{"code":-1007,"msg":"Timeout"}]"#,
        r#"[{"orderId":1}]"#,
    ] {
        let (client, _) = serving(vec![Reply::Answer("200 OK", body)]).await;
        let mut results = client.batch_quote(vec![intent(100), intent(99)]).await;
        client_id_of(&results.pop().unwrap().unwrap_err());
        assert_eq!(results.pop().unwrap().unwrap(), order(1), "{body}");
    }
}

#[tokio::test]
async fn an_unanswered_batch_replace_is_not_repeated_order_by_order() {
    let (client, seen) = serving(vec![Reply::Answer("503 Service Unavailable", "")]).await;
    let results = client.batch_requote(vec![leg(7, 100), leg(8, 99)]).await;
    // Cloned: a second lock in the message would never return.
    let requests = seen.lock().unwrap().clone();
    assert_eq!(requests.len(), 1, "{requests:?}");
    for result in results {
        assert!(
            matches!(
                result,
                Err(VenueError::Unknown {
                    client_id: None,
                    ..
                })
            ),
            "{result:?}"
        );
    }
}

#[tokio::test]
async fn an_order_is_looked_up_by_its_client_id_and_can_then_be_cancelled() {
    let id = ClientId(QuoteId::new());
    let (client, seen) = serving(vec![
        Reply::Answer("200 OK", r#"{"orderId":42,"status":"NEW"}"#),
        Reply::Answer("200 OK", "{}"),
        Reply::Answer("200 OK", r#"{"orderId":42,"status":"FILLED"}"#),
        Reply::Answer("200 OK", r#"{"orderId":42,"status":"EXPIRED"}"#),
        Reply::Answer("400 Bad Request", r#"{"code":-2013,"msg":"no such order"}"#),
    ])
    .await;
    let symbol = symbol();
    let state = async || client.order_status(&symbol, id).await.unwrap();
    assert_eq!(state().await, OrderState::Resting(order(42)));
    client.cancel(order(42)).await.unwrap();
    assert_eq!(state().await, OrderState::Filled(order(42)));
    assert_eq!(state().await, OrderState::Closed(order(42)));
    assert_eq!(state().await, OrderState::Absent);

    let seen = seen.lock().unwrap();
    let named = format!("origClientOrderId={}", hex_of(id));
    assert!(seen[0].starts_with("GET /fapi/v1/order?"), "{}", seen[0]);
    assert!(seen[0].contains(&named), "{}", seen[0]);
    assert!(seen[1].starts_with("DELETE "), "{}", seen[1]);
    assert!(seen[1].contains(&named), "{}", seen[1]);
}

/// What the WS-API does with the one order request it gets.
#[derive(Clone, Copy)]
enum WsReply {
    Drop,
    Never,
    Error(u64, i64),
}

/// A client sending its orders to a local WS-API.
async fn ws_client(reply: WsReply) -> BinanceClient {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        ws.next().await;
        let ack = r#"{"id":"tikr-wsorder-logon","status":200}"#;
        ws.send(Message::Text(ack.into())).await.unwrap();
        let Some(Ok(Message::Text(request))) = ws.next().await else {
            return;
        };
        let id = serde_json::from_str::<Value>(&request).unwrap()["id"].clone();
        match reply {
            WsReply::Drop => return,
            WsReply::Never => {}
            WsReply::Error(status, code) => {
                let body = json!({
                    "id": id,
                    "status": status,
                    "error": { "code": code, "msg": "no" },
                });
                ws.send(Message::Text(body.to_string())).await.unwrap();
            }
        }
        std::future::pending::<()>().await;
    });
    over_websocket(url, NO_REST.into()).await
}

/// A REST url nothing listens on.
const NO_REST: &str = "http://127.0.0.1:9";

/// A client sending its orders to the WS-API at `url`, and its reads to
/// `rest_url`.
async fn over_websocket(url: String, rest_url: String) -> BinanceClient {
    let ws = WsOrderClient::connect_url(url, "key", SigningKey::from_bytes(&[7; 32]))
        .await
        .unwrap();
    let mut client = client(rest_url, Duration::from_secs(5));
    client.ws_order = Some(Arc::new(ws));
    client
}

#[tokio::test]
async fn a_websocket_that_drops_with_an_order_in_flight_leaves_it_unknown() {
    let client = ws_client(WsReply::Drop).await;
    client_id_of(&client.quote(intent(100)).await.unwrap_err());
}

#[tokio::test]
async fn a_websocket_server_error_leaves_the_order_unknown() {
    for (status, code) in [(503, -1008), (400, -1007), (400, -1006)] {
        let client = ws_client(WsReply::Error(status, code)).await;
        client_id_of(&client.quote(intent(100)).await.unwrap_err());
    }
}

#[tokio::test]
async fn a_websocket_refusal_stays_a_refusal() {
    let client = ws_client(WsReply::Error(400, -2022)).await;
    assert!(matches!(
        client.quote(intent(100)).await,
        Err(VenueError::ReduceOnlyRejected { .. })
    ));
}

#[tokio::test]
async fn a_websocket_reply_that_never_comes_leaves_the_order_unknown() {
    let client = ws_client(WsReply::Never).await;
    // The request's own timeout passes at once.
    tokio::time::pause();
    client_id_of(&client.quote(intent(100)).await.unwrap_err());
}

#[tokio::test]
async fn a_convert_accept_with_no_answer_is_unknown() {
    let quote = Reply::Answer("200 OK", r#"{"quoteId":"q1","toAmount":"1"}"#);
    let (client, _) = serving(vec![quote, Reply::Drop]).await;
    match client.convert("USDT", "BNB", "10.00").await {
        Err(VenueError::Unknown { reason, .. }) => {
            assert!(!reason.contains("signature"), "{reason}");
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn an_unreachable_signed_request_names_no_signature() {
    let client = client(NO_REST.into(), Duration::from_secs(5));
    let error = client.position(&symbol()).await.unwrap_err();
    let text = format!("{error} {error:?}");
    assert!(!text.contains("signature"), "{text}");
}

const TOO_MANY: Reply = Reply::Answer("429 Too Many Requests", "");

fn limited<T: std::fmt::Debug>(results: &[Result<T, VenueError>]) {
    for result in results {
        assert!(
            matches!(result, Err(VenueError::RateLimited { .. })),
            "{result:?}"
        );
    }
}

/// Whether the limit refuses a whole request or one order in it, no further
/// request follows.
#[tokio::test]
async fn a_rate_limit_ends_a_batch_of_placements() {
    let five = r#"[{"orderId":1},{"orderId":2},{"orderId":3},{"orderId":4},{"orderId":5}]"#;
    let one_limited = r#"[{"orderId":6},{"code":-1015,"msg":"Too many new orders"},{"orderId":8},{"orderId":9},{"orderId":10}]"#;
    for (second, accepted) in [(TOO_MANY, 5), (Reply::Answer("200 OK", one_limited), 9)] {
        let (client, seen) = serving(vec![Reply::Answer("200 OK", five), second]).await;
        let results = client
            .batch_quote((0..12).map(|n| intent(100 - n)).collect())
            .await;
        assert_eq!(seen.lock().unwrap().len(), 2);
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), accepted);
        assert_eq!(results[4].as_ref().unwrap(), &order(5));
        limited(&results[10..]);
    }
}

/// A listing may lag a placement: what it lacks can still be cancelled, once.
#[tokio::test]
async fn an_order_a_listing_lacked_is_still_cancelled() {
    let (client, seen) = serving(vec![
        Reply::Answer("200 OK", "[]"),
        Reply::Answer("200 OK", "{}"),
        Reply::Answer("200 OK", "[{}]"),
    ])
    .await;
    for (id, name) in [(7, "seven"), (8, "eight")] {
        client
            .quote_symbols
            .lock()
            .unwrap()
            .insert(order(id), ("BTCUSDT".into(), name.into()));
    }
    assert!(client.open_orders(&symbol()).await.unwrap().is_empty());
    // The second time each is forgotten, and nothing more is sent.
    for _ in 0..2 {
        client.cancel(order(7)).await.unwrap();
        assert!(client.batch_cancel(vec![order(8)]).await[0].is_ok());
    }
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 3, "{seen:?}");
    assert!(
        seen[1].starts_with("DELETE /fapi/v1/order?symbol=BTCUSDT&origClientOrderId=seven&"),
        "{seen:?}"
    );
    assert!(
        seen[2].starts_with("DELETE /fapi/v1/batchOrders?symbol=BTCUSDT&"),
        "{seen:?}"
    );
}

/// By the name the listing gives it.
#[tokio::test]
async fn a_listed_order_this_client_did_not_place_is_cancelled() {
    let listed =
        r#"[{"orderId":7,"side":"SELL","price":"101","origQty":"1","clientOrderId":"web_7"}]"#;
    let (client, seen) = serving(vec![
        Reply::Answer("200 OK", listed),
        Reply::Answer("200 OK", "{}"),
    ])
    .await;
    assert_eq!(client.open_orders(&symbol()).await.unwrap()[0].id, order(7));
    client.cancel(order(7)).await.unwrap();
    let seen = seen.lock().unwrap();
    assert!(
        seen[1].starts_with("DELETE /fapi/v1/order?symbol=BTCUSDT&origClientOrderId=web_7&"),
        "{seen:?}"
    );
}

#[tokio::test]
async fn a_rate_limit_ends_a_batch_of_cancels() {
    let (client, seen) = serving(vec![TOO_MANY]).await;
    let ids: Vec<QuoteId> = (1..=25).map(order).collect();
    for &id in &ids {
        client
            .quote_symbols
            .lock()
            .unwrap()
            .insert(id, ("BTCUSDT".into(), "coid".into()));
    }
    let results = client.batch_cancel(ids).await;
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert_eq!(results.len(), 25);
    limited(&results);
    assert_eq!(client.quote_symbols.lock().unwrap().len(), 25);
}

#[tokio::test]
async fn a_rate_limit_ends_a_batch_of_replaces() {
    let (client, seen) = serving(vec![TOO_MANY]).await;
    let items = (1..=12).map(|n| leg(n, 100)).collect();
    let results = client.batch_requote(items).await;
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert_eq!(results.len(), 12);
    limited(&results);
}

#[tokio::test]
async fn a_refused_batch_replace_is_retried_one_by_one_until_a_rate_limit() {
    let (client, seen) = serving(vec![
        Reply::Answer("400 Bad Request", r#"{"code":-1102,"msg":"malformed"}"#),
        Reply::Answer("200 OK", r#"{"orderId":7}"#),
        TOO_MANY,
    ])
    .await;
    let items = (7..=9).map(|n| leg(n, 100)).collect();
    let mut results = client.batch_requote(items).await;
    assert_eq!(seen.lock().unwrap().len(), 3);
    assert!(results[0].is_ok(), "{results:?}");
    limited(&results.split_off(1));
}

/// The sides are placed at once, and share the limit.
#[tokio::test]
async fn a_rate_limit_on_one_side_of_a_batch_stops_the_other() {
    let five = r#"[{"orderId":1},{"orderId":2},{"orderId":3},{"orderId":4},{"orderId":5}]"#;
    let (client, seen) = serving(vec![TOO_MANY, Reply::Late(five)]).await;
    let asks = (0..6).map(|n| QuoteIntent {
        side: Side::Ask,
        ..intent(101 + n)
    });
    let bids = (0..6).map(|n| intent(100 - n));
    let results = client.batch_quote(bids.chain(asks).collect()).await;
    assert_eq!(seen.lock().unwrap().len(), 2);
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 5);
}

#[tokio::test]
async fn a_rate_limit_on_one_order_ends_a_batch_of_cancels() {
    let legs = r#"[{},{"code":-1015,"msg":"Too many new orders"},{},{},{},{},{},{},{},{}]"#;
    let (client, seen) = serving(vec![Reply::Answer("200 OK", legs)]).await;
    let ids: Vec<QuoteId> = (1..=25).map(order).collect();
    for &id in &ids {
        client
            .quote_symbols
            .lock()
            .unwrap()
            .insert(id, ("BTCUSDT".into(), "coid".into()));
    }
    let results = client.batch_cancel(ids).await;
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 9);
    limited(&results[10..]);
    assert_eq!(client.quote_symbols.lock().unwrap().len(), 16);
}

/// An amend that was never sent is not sent again order by order.
#[tokio::test]
async fn a_batch_replace_that_never_connected_is_not_repeated_order_by_order() {
    let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", free.local_addr().unwrap());
    drop(free);
    let client = client(url, Duration::from_secs(5));
    let results = client.batch_requote(vec![leg(7, 100), leg(8, 99)]).await;
    for result in results {
        assert!(
            matches!(&result, Err(VenueError::Network(e)) if e.to_string().contains("batch modify")),
            "{result:?}"
        );
    }
}

/// Gone usually means filled: another order would add to the position.
#[tokio::test]
async fn an_amend_that_finds_the_order_gone_places_nothing() {
    let gone = r#"{"code":-2013,"msg":"no such order"}"#;
    let legs = r#"[{"code":-2013,"msg":"no such order"},{"orderId":8}]"#;
    let (client, seen) = serving(vec![
        Reply::Answer("400 Bad Request", gone),
        Reply::Answer("200 OK", legs),
    ])
    .await;
    let is_gone = |result: &Result<(), VenueError>| matches!(result, Err(VenueError::UnknownQuote));
    let result = client.requote(order(7), intent(100), NONE_FILLED).await;
    assert!(is_gone(&result), "{result:?}");
    let results = client.batch_requote(vec![leg(7, 100), leg(8, 99)]).await;
    assert!(is_gone(&results[0]) && results[1].is_ok(), "{results:?}");
    assert_eq!(seen.lock().unwrap().len(), 2);
    // An id that holds no venue orderId names no order either.
    let result = client.requote(order(0), intent(100), None).await;
    assert!(is_gone(&result), "{result:?}");
    let results = client
        .batch_requote(vec![(order(0), intent(100), None)])
        .await;
    assert!(is_gone(&results[0]), "{results:?}");
    assert_eq!(seen.lock().unwrap().len(), 2);
}

/// A WS-API that answers a request for an order in `by_order` with its code,
/// and the others in turn with `codes`, `None` for an order with `status`. Any
/// further one is refused. It keeps their methods, an amend's with its
/// quantity. Reads go to `rest_url`.
async fn ws_answering(
    rest_url: String,
    status: &'static str,
    by_order: &'static [(u64, i64)],
    codes: Vec<Option<i64>>,
) -> (BinanceClient, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let seen = Seen::default();
    let log = seen.clone();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        ws.next().await;
        let ack = r#"{"id":"tikr-wsorder-logon","status":200}"#;
        ws.send(Message::Text(ack.into())).await.unwrap();
        let mut codes = codes.into_iter();
        while let Some(Ok(Message::Text(text))) = ws.next().await {
            let request: Value = serde_json::from_str(&text).unwrap();
            let mut method = request["method"].as_str().unwrap().to_string();
            if method == "order.modify" {
                let quantity = request["params"]["quantity"].as_str().unwrap();
                method = format!("{method} {quantity}");
            }
            log.lock().unwrap().push(method);
            let order_id = request["params"]["orderId"].as_u64();
            let code = match by_order.iter().find(|(id, _)| Some(*id) == order_id) {
                Some(&(_, code)) => Some(code),
                None => codes.next().unwrap_or(Some(-2010)),
            };
            let body = match code {
                None => {
                    let result = json!({ "orderId": 1, "status": status });
                    json!({ "id": request["id"], "status": 200, "result": result })
                }
                Some(code) => json!({
                    "id": request["id"],
                    "status": 400,
                    "error": { "code": code, "msg": "no" },
                }),
            };
            ws.send(Message::Text(body.to_string())).await.unwrap();
        }
    });
    (over_websocket(url, rest_url).await, seen)
}

#[tokio::test]
async fn over_the_websocket_an_amend_that_finds_the_order_gone_places_nothing() {
    let by_order = &[(7, -2013), (8, -1015)];
    let (client, seen) = ws_answering(NO_REST.into(), "NEW", by_order, Vec::new()).await;
    let mut results = client.batch_requote(vec![leg(7, 100), leg(8, 99)]).await;
    limited(&results.split_off(1));
    assert!(
        matches!(results[0], Err(VenueError::UnknownQuote)),
        "{results:?}"
    );
    assert_eq!(*seen.lock().unwrap(), ["order.modify 1", "order.modify 1"]);
}

/// The legs leave together, so one the venue took stays taken.
#[tokio::test]
async fn over_the_websocket_each_leg_of_a_limited_batch_keeps_its_own_answer() {
    let codes = vec![Some(-1015), None, Some(-1015), None];
    let (client, seen) = ws_answering(NO_REST.into(), "NEW", &[], codes).await;
    let mut placed = client.batch_quote(vec![intent(100), intent(99)]).await;
    assert_eq!(placed.pop().unwrap().unwrap(), order(1));
    limited(&placed);
    for id in [order(7), order(8)] {
        client
            .quote_symbols
            .lock()
            .unwrap()
            .insert(id, ("BTCUSDT".into(), "coid".into()));
    }
    let mut cancelled = client.batch_cancel(vec![order(7), order(8)]).await;
    assert!(cancelled.pop().unwrap().is_ok());
    limited(&cancelled);
    assert_eq!(
        *seen.lock().unwrap(),
        ["order.place", "order.place", "order.cancel", "order.cancel"]
    );
}

#[tokio::test]
async fn a_websocket_ban_waits_as_long_as_one_over_rest() {
    let banned = r#"{"code":-1003,"msg":"Way too many requests."}"#;
    let (rest, _) = serving(vec![Reply::Answer("418 I'm a teapot", banned)]).await;
    let ws = ws_client(WsReply::Error(418, -1003)).await;
    for client in [rest, ws] {
        let error = client.quote(intent(100)).await.unwrap_err();
        assert!(
            matches!(
                error,
                VenueError::RateLimited {
                    retry_after_ms: 60_000
                }
            ),
            "{error:?}"
        );
    }
}

/// The open orders: 7 with 0.4 filled, 8 with 2, and one that does not say.
const OPEN: Reply = Reply::Answer(
    "200 OK",
    r#"[{"orderId":7,"executedQty":"0.400"},{"orderId":8,"executedQty":"2"},{"orderId":6}]"#,
);

const AMENDED: Reply = Reply::Answer("200 OK", r#"{"orderId":7,"status":"NEW"}"#);

/// The amend among the requests seen.
fn amend_sent(seen: &Seen) -> String {
    let seen = seen.lock().unwrap();
    let amend = seen.iter().find(|line| line.starts_with("PUT "));
    amend
        .unwrap_or_else(|| panic!("no amend: {seen:?}"))
        .clone()
}

/// A batch amend's parameter, as it stands in the request line.
fn batch_field(name: &str, value: &str) -> String {
    format!("%22{name}%22%3A%22{value}%22")
}

/// A fill the caller has yet to hear of is not counted, so it comes off what
/// rests.
#[tokio::test]
async fn an_amend_counts_what_the_caller_says_has_filled() {
    for (heard, quantity) in [(filled("0"), "1"), (filled("0.400"), "1.4")] {
        let (client, seen) = serving(vec![AMENDED]).await;
        client.requote(order(7), intent(100), heard).await.unwrap();
        let amend = amend_sent(&seen);
        assert!(amend.contains(&format!("&quantity={quantity}&")), "{amend}");
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    let legs = Reply::Answer("200 OK", r#"[{"orderId":7},{"orderId":8}]"#);
    let (client, seen) = serving(vec![legs]).await;
    let items = vec![
        (order(7), intent(100), filled("0.4")),
        (order(8), intent(99), filled("2")),
    ];
    let results = client.batch_requote(items).await;
    let amend = amend_sent(&seen);
    for quantity in ["1.4", "3"] {
        assert!(
            amend.contains(&batch_field("quantity", quantity)),
            "{amend}"
        );
    }
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_amend_reads_what_has_filled_when_the_caller_does_not_know() {
    let (client, seen) = serving(vec![OPEN, AMENDED]).await;
    client.requote(order(7), intent(100), None).await.unwrap();
    let amend = amend_sent(&seen);
    assert!(amend.contains("&quantity=1.4&"), "{amend}");
    let read = seen.lock().unwrap()[0].clone();
    assert!(
        read.starts_with("GET /fapi/v1/openOrders?symbol=BTCUSDT&"),
        "{read}"
    );

    // One reading for a batch, whatever the number of its legs.
    let legs = Reply::Answer("200 OK", r#"[{"orderId":7},{"orderId":8},{"orderId":9}]"#);
    let (client, seen) = serving(vec![OPEN, legs]).await;
    let items = vec![
        (order(7), intent(100), None),
        (order(8), intent(99), None),
        (order(9), intent(98), filled("0.5")),
    ];
    let results = client.batch_requote(items).await;
    let amend = amend_sent(&seen);
    for quantity in ["1.4", "3", "1.5"] {
        assert!(
            amend.contains(&batch_field("quantity", quantity)),
            "{amend}"
        );
    }
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn over_the_websocket_an_amend_counts_what_has_filled() {
    let (rest_url, read) = listener(vec![OPEN]).await;
    let (client, seen) = ws_answering(rest_url, "NEW", &[], vec![None, None]).await;
    let items = vec![
        (order(7), intent(100), None),
        (order(8), intent(99), filled("0.5")),
    ];
    let results = client.batch_requote(items).await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    assert_eq!(
        *seen.lock().unwrap(),
        ["order.modify 1.4", "order.modify 1.5"]
    );
    assert_eq!(read.lock().unwrap().len(), 1);
}

/// Without what has filled an amend could rest less than asked, and an order
/// wrongly taken for gone would get a second one beside it.
#[tokio::test]
async fn an_order_whose_filled_size_cannot_be_read_is_left_as_it_is() {
    for (id, reply) in [
        (6, OPEN),
        (5, OPEN),
        (7, Reply::Answer("200 OK", "{}")),
        (7, Reply::Answer("503 Service Unavailable", "")),
        (7, Reply::Drop),
    ] {
        let (client, seen) = serving(vec![reply, AMENDED]).await;
        let error = client
            .requote(order(id), intent(100), None)
            .await
            .unwrap_err();
        assert!(matches!(error, VenueError::Network(_)), "{id}: {error:?}");
        assert_eq!(seen.lock().unwrap().len(), 1, "{id}: {error:?}");
    }
}

#[tokio::test]
async fn a_batch_amend_leaves_out_the_orders_it_cannot_amend() {
    let legs = Reply::Answer("200 OK", r#"[{"orderId":7}]"#);
    let (client, seen) = serving(vec![OPEN, legs]).await;
    let items = [7, 5].map(|n| (order(n), intent(100), None)).to_vec();
    let results = client.batch_requote(items).await;
    let amend = amend_sent(&seen);
    assert!(amend.contains(&batch_field("orderId", "7")), "{amend}");
    assert!(!amend.contains(&batch_field("orderId", "5")), "{amend}");
    assert!(results[0].is_ok(), "{results:?}");
    assert!(
        matches!(results[1], Err(VenueError::Network(_))),
        "{results:?}"
    );
}

#[tokio::test]
async fn a_batch_amend_sends_nothing_when_its_reading_fails() {
    for reply in [
        TOO_MANY,
        Reply::Answer("503 Service Unavailable", ""),
        Reply::Drop,
    ] {
        let limit = matches!(reply, Reply::Answer("429 Too Many Requests", _));
        let (client, seen) = serving(vec![reply, AMENDED]).await;
        let results = client
            .batch_requote(vec![leg(7, 100), (order(8), intent(99), None)])
            .await;
        for result in &results {
            let as_expected = match result {
                Err(VenueError::RateLimited { .. }) => limit,
                Err(VenueError::Network(_)) => !limit,
                _ => false,
            };
            assert!(as_expected, "{results:?}");
        }
        assert_eq!(seen.lock().unwrap().len(), 1, "{results:?}");
    }
}

/// A fill after the figure was taken can leave the amend's `quantity` not above
/// what has filled, which cancels the order.
#[tokio::test]
async fn an_amend_that_takes_the_order_off_the_book_reports_it_gone() {
    let is_gone = |result: &Result<(), VenueError>| matches!(result, Err(VenueError::UnknownQuote));
    let cancelled = r#"{"orderId":7,"status":"CANCELED","origQty":"1","executedQty":"1"}"#;
    let (client, _) = serving(vec![Reply::Answer("200 OK", cancelled)]).await;
    let result = client.requote(order(7), intent(100), NONE_FILLED).await;
    assert!(is_gone(&result), "{result:?}");

    let legs = r#"[{"orderId":7,"status":"EXPIRED"}]"#;
    let (client, _) = serving(vec![Reply::Answer("200 OK", legs)]).await;
    let results = client.batch_requote(vec![leg(7, 100)]).await;
    assert!(is_gone(&results[0]), "{results:?}");

    let (client, _) = ws_answering(NO_REST.into(), "REJECTED", &[], vec![None]).await;
    let result = client.requote(order(7), intent(100), NONE_FILLED).await;
    assert!(is_gone(&result), "{result:?}");
}

async fn spot_holding(id: QuoteId, replies: Vec<Reply>) -> (BinanceClient, Seen) {
    let (mut client, seen) = serving(replies).await;
    client.env = BinanceEnv::SpotTestnet;
    client
        .quote_symbols
        .lock()
        .unwrap()
        .insert(id, ("BTCUSDT".into(), "coid".into()));
    (client, seen)
}

#[tokio::test]
async fn a_spot_replace_places_nothing_when_the_cancel_fails() {
    for reply in [
        TOO_MANY,
        Reply::Answer("400 Bad Request", r#"{"code":-2010,"msg":"refused"}"#),
    ] {
        let (client, seen) = spot_holding(order(7), vec![reply]).await;
        assert!(
            client
                .requote(order(7), intent(100), NONE_FILLED)
                .await
                .is_err()
        );
        assert_eq!(seen.lock().unwrap().len(), 1);
    }
}

const GONE: Reply = Reply::Answer(
    "400 Bad Request",
    r#"{"code":-2011,"msg":"Unknown order sent."}"#,
);

#[tokio::test]
async fn a_spot_replace_that_finds_the_order_gone_places_nothing() {
    let placed = Reply::Answer("200 OK", r#"{"orderId":9}"#);
    let in_a_reply = Reply::Answer("200 OK", r#"{"code":-2013,"msg":"gone"}"#);
    for gone in [GONE, in_a_reply] {
        let (client, seen) = spot_holding(order(7), vec![gone, placed.clone()]).await;
        // The second time the client no longer knows the id.
        for _ in 0..2 {
            let error = client
                .requote(order(7), intent(100), NONE_FILLED)
                .await
                .unwrap_err();
            assert!(matches!(error, VenueError::UnknownQuote), "{error:?}");
            assert_eq!(seen.lock().unwrap().len(), 1);
        }
    }
}

#[tokio::test]
async fn a_spot_cancel_of_a_gone_order_succeeds() {
    let (client, seen) = spot_holding(order(7), vec![GONE]).await;
    client.cancel(order(7)).await.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 1);
}

/// `requote` returns no id: the order a spot replace places is cancelled by
/// the old one.
#[tokio::test]
async fn a_replaced_order_is_cancelled_by_the_id_it_had() {
    let placed = Reply::Answer("200 OK", r#"{"orderId":9}"#);
    let done = Reply::Answer("200 OK", "{}");
    let (client, seen) = spot_holding(order(7), vec![done.clone(), placed, done]).await;
    client
        .requote(order(7), intent(100), NONE_FILLED)
        .await
        .unwrap();
    client.cancel(order(7)).await.unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 3, "{seen:?}");
    let coid = seen[1]
        .split("newClientOrderId=")
        .nth(1)
        .and_then(|rest| rest.split('&').next())
        .unwrap();
    assert!(seen[2].starts_with("DELETE "), "{}", seen[2]);
    assert!(
        seen[2].contains(&format!("origClientOrderId={coid}&")),
        "{seen:?}"
    );
}

/// Every kind of signed request, each failing.
async fn signed_failures(client: &BinanceClient) -> Vec<VenueError> {
    let one = Size(Decimal::ONE);
    let price = Price(Decimal::from(101));
    client
        .quote_symbols
        .lock()
        .unwrap()
        .insert(order(7), ("BTCUSDT".into(), "coid".into()));
    vec![
        client.quote(intent(100)).await.unwrap_err(),
        client
            .reduce_only_limit(&symbol(), Side::Ask, price, one)
            .await
            .unwrap_err(),
        client
            .market_close(&symbol(), Side::Ask, one)
            .await
            .unwrap_err(),
        client
            .requote(order(7), intent(100), NONE_FILLED)
            .await
            .unwrap_err(),
        client.cancel(order(7)).await.unwrap_err(),
        client.cancel_all(&symbol()).await.unwrap_err(),
        client.position(&symbol()).await.unwrap_err(),
        client.futures_balance("USDT").await.unwrap_err(),
        client.convert("USDT", "BNB", "10.00").await.unwrap_err(),
        client.open_orders(&symbol()).await.unwrap_err(),
        client.fills_since(&symbol(), 0).await.unwrap_err(),
        client
            .order_status(&symbol(), ClientId(QuoteId::new()))
            .await
            .unwrap_err(),
    ]
}

/// Nothing of a request that was never sent, or never answered, names what
/// signed it.
#[tokio::test]
async fn no_signed_request_that_fails_shows_its_signature_or_key() {
    let (dropping, _) = listener(vec![Reply::Drop]).await;
    for url in [NO_REST.to_string(), dropping] {
        let mut client = client(url, Duration::from_secs(5));
        client.api_key = "madeup-api-key".into();
        client.key_material = BinanceKeyMaterial::Hmac {
            secret: "madeup-secret".into(),
        };
        let mut errors = signed_failures(&client).await;
        // Spot writes go by functions of their own.
        client.env = BinanceEnv::SpotTestnet;
        errors.push(client.quote(intent(100)).await.unwrap_err());
        errors.push(client.cancel(order(7)).await.unwrap_err());
        errors.push(client.cancel_all(&symbol()).await.unwrap_err());
        for error in errors {
            let text = shown(&error);
            assert!(!text.contains("signature="), "{text}");
            assert!(!text.contains("madeup"), "{text}");
        }
    }
}

/// A gateway's error page can quote the request back, signature and all.
#[tokio::test]
async fn an_error_page_that_quotes_a_signed_request_is_left_out() {
    const PAGE: &str = "no upstream for /fapi/v2/positionRisk?symbol=BTCUSDT&signature=0badc0de";
    for status in ["502 Bad Gateway", "400 Bad Request"] {
        let (client, _) = serving(vec![Reply::Answer(status, PAGE)]).await;
        let text = shown(&client.position(&symbol()).await.unwrap_err());
        assert!(!text.contains("0badc0de"), "{text}");
        assert!(text.contains(&status[..3]), "{text}");
    }
}

#[tokio::test]
async fn an_error_message_that_quotes_a_request_is_left_out() {
    const SAID: &str = r#"{"code":-1022,"msg":"bad request: ?signature=0badc0de"}"#;
    for status in ["200 OK", "400 Bad Request"] {
        let (client, _) = serving(vec![Reply::Answer(status, SAID)]).await;
        let text = shown(&client.position(&symbol()).await.unwrap_err());
        assert!(!text.contains("0badc0de"), "{text}");
        assert!(text.contains("-1022"), "{text}");
    }
}
