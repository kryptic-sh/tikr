//! What each answer means, against a local listener.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ed25519_dalek::SigningKey;
use futures::{SinkExt, StreamExt};
use reqwest::Client as HttpClient;
use serde_json::{Value, json};
use tikr_core::{
    Asset, Decimal, MarketKind, Price, QuoteKind, Side, Size, Symbol, TimeInForce, VenueId,
};
use tikr_venue::{ClientId, OrderState, QuoteId, QuoteIntent, Venue, VenueError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

use crate::exchange_info::parse_exchange_info;
use crate::sign::BinanceKeyMaterial;
use crate::ws_order::WsOrderClient;
use crate::{BinanceClient, BinanceEnv};

/// How a listener treats one request.
#[derive(Clone)]
enum Reply {
    /// An HTTP status line and body.
    Answer(&'static str, &'static str),
    /// Keep the connection open and say nothing.
    Never,
    /// Close the connection without a word.
    Drop,
}

/// The request lines a listener has seen.
type Seen = Arc<Mutex<Vec<String>>>;

/// Serve `replies` in turn, the last one for ever. Returns the base url.
async fn listener(replies: Vec<Reply>) -> (String, Seen) {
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
            let reply = replies[next.min(replies.len() - 1)].clone();
            next += 1;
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
            }
        }
    });
    (url, seen)
}

fn client(rest_url: String, timeout: Duration) -> BinanceClient {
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
        ws_order: None,
    }
}

/// A client of a listener serving `replies`.
async fn serving(replies: Vec<Reply>) -> (BinanceClient, Seen) {
    let (url, seen) = listener(replies).await;
    (client(url, Duration::from_secs(5)), seen)
}

fn symbol() -> Symbol {
    Symbol {
        base: Asset::new("BTC"),
        quote: Asset::new("USDT"),
        venue: VenueId::new("binance"),
        kind: MarketKind::Perp,
    }
}

fn intent(price: i64) -> QuoteIntent {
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

fn order(id: u64) -> QuoteId {
    QuoteId::from_uuid(Uuid::from_u128(u128::from(id)))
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
            .await,
    );
    unknown(client.requote(order(7), intent(100)).await);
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
    let results = client
        .batch_requote(vec![(order(7), intent(100)), (order(8), intent(99))])
        .await;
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
    let ws = WsOrderClient::connect_url(url, "key", SigningKey::from_bytes(&[7; 32]))
        .await
        .unwrap();
    let mut client = client("http://127.0.0.1:9".into(), Duration::from_secs(5));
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
