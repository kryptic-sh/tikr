//! What each answer to a signed action means, against a local listener.

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::{
    Arc,
    Mutex,
};
use std::time::Duration;

use alloy_signer_local::PrivateKeySigner;
use reqwest::Client as HttpClient;
use tikr_core::{
    Asset,
    Decimal,
    MarketKind,
    Price,
    QuoteId,
    QuoteKind,
    Side,
    Size,
    Symbol,
    TimeInForce,
    VenueId,
};
use tikr_venue::{
    ClientId,
    QuoteIntent,
    Venue,
    VenueError,
};
use tokio::io::{
    AsyncReadExt,
    AsyncWriteExt,
};
use tokio::net::{
    TcpListener,
    TcpStream,
};

use super::{
    ExchangeClient,
    parse_cancel_response,
    quote_id_from_oid,
};
use crate::{
    Hyperliquid,
    HyperliquidConfig,
};

/// How a listener treats a request.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Reply {
    /// An HTTP status line and body.
    Answer(&'static str, &'static str),
    /// Keep the connection open and say nothing.
    Never,
    /// Close the connection without a word.
    Drop,
}

/// Read a whole request, so that closing does not reset the connection.
async fn read_request(socket: &mut TcpStream) -> String {
    let mut request = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let text = String::from_utf8_lossy(&request).to_ascii_lowercase();
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .and_then(|n| n.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if body.len() >= length {
                break;
            }
        }
        match socket.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => request.extend_from_slice(&chunk[..n]),
        }
    }
    String::from_utf8_lossy(&request).into_owned()
}

/// Answer each request with the next of `bodies`, the last one for ever, and
/// keep the requests.
async fn in_turn(bodies: Vec<&'static str>) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    tokio::spawn(async move {
        let mut next = 0;
        while let Ok((mut socket, _)) = listener.accept().await {
            let request = read_request(&mut socket).await;
            log.lock().unwrap().push(request);
            let body = bodies[next.min(bodies.len() - 1)];
            next += 1;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        }
    });
    (url, seen)
}

/// Serve `reply` to every request. Returns the url.
pub(crate) async fn listener(reply: Reply) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((mut socket, _)) = listener.accept().await {
            read_request(&mut socket).await;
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
    url
}

pub(super) fn client(url: String) -> ExchangeClient {
    ExchangeClient {
        http: HttpClient::builder()
            .no_proxy()
            // Over the time a refused connection takes to show on Windows.
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap(),
        signer: PrivateKeySigner::from_slice(&[7; 32]).unwrap(),
        exchange_url: url.clone(),
        info_url: url,
        is_mainnet: false,
        mainnet_writes_enabled: true,
        nonce: Arc::new(AtomicU64::new(1)),
        asset_index: HashMap::from([("BTC".to_string(), 0)]),
        sz_decimals: HashMap::from([("BTC".to_string(), 3)]),
    }
}

async fn place(client: &ExchangeClient, id: QuoteId) -> Result<u64, VenueError> {
    client
        .place_order(
            "BTC",
            Price(Decimal::from(100)),
            Size(Decimal::ONE),
            true,
            id,
            false,
            "Alo",
        )
        .await
}

#[tokio::test]
async fn an_answer_that_does_not_say_leaves_the_order_unknown() {
    for reply in [
        Reply::Never,
        Reply::Drop,
        Reply::Answer("503 Service Unavailable", ""),
        Reply::Answer("408 Request Timeout", ""),
        Reply::Answer("200 OK", "not json"),
        Reply::Answer("200 OK", r#"{"status":"ok"}"#),
    ] {
        let client = client(listener(reply).await);
        let id = QuoteId::new();
        let error = place(&client, id).await.unwrap_err();
        assert!(
            matches!(
                error,
                VenueError::Unknown { client_id: Some(named), .. } if named == ClientId(id)
            ),
            "{reply:?}: {error:?}"
        );
    }
}

#[tokio::test]
async fn a_refusal_stays_a_refusal() {
    for reply in [
        Reply::Answer("200 OK", r#"{"status":"err","response":"bad"}"#),
        Reply::Answer("422 Unprocessable Entity", "bad"),
    ] {
        let client = client(listener(reply).await);
        let error = place(&client, QuoteId::new()).await.unwrap_err();
        assert!(
            matches!(error, VenueError::Rejected { .. }),
            "{reply:?}: {error:?}"
        );
    }
}

#[test]
fn a_cancel_answer_of_another_shape_is_unknown() {
    let parse = |body: &str| parse_cancel_response(&serde_json::from_str(body).unwrap());
    for body in [
        "{}",
        r#"{"status":"ok"}"#,
        r#"{"status":"ok","response":{"data":{"statuses":["pending"]}}}"#,
        r#"{"response":{"data":{"statuses":["success"]}}}"#,
    ] {
        let result = parse(body);
        assert!(
            matches!(result, Err(VenueError::Unknown { .. })),
            "{body}: {result:?}"
        );
    }
    let taken = r#"{"status":"ok","response":{"data":{"statuses":["success"]}}}"#;
    assert!(parse(taken).is_ok());
}

#[tokio::test]
async fn an_unanswered_cancel_is_unknown() {
    let client = client(listener(Reply::Answer("502 Bad Gateway", "")).await);
    let result = client.cancel_order("BTC", 7).await;
    assert!(
        matches!(result, Err(VenueError::Unknown { .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn a_venue_that_was_never_reached_got_nothing() {
    let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", free.local_addr().unwrap());
    drop(free);
    let result = place(&client(url), QuoteId::new()).await;
    assert!(matches!(result, Err(VenueError::Network(_))), "{result:?}");
}

#[tokio::test]
async fn a_request_with_no_answer_does_not_name_its_url() {
    let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let refused = format!("http://{}", free.local_addr().unwrap());
    drop(free);
    for url in [refused, listener(Reply::Drop).await] {
        let error = client(url.clone())
            .cancel_order("BTC", 7)
            .await
            .unwrap_err();
        let text = format!("{error}\n{error:#}\n{error:?}");
        assert!(!text.contains(&url), "{text}");
    }
}

fn venue(url: String) -> Hyperliquid {
    let mut venue = Hyperliquid::with_config(HyperliquidConfig::default());
    venue.exchange = Some(client(url));
    venue
}

fn bid() -> QuoteIntent {
    QuoteIntent {
        symbol: Symbol {
            base: Asset::new("BTC"),
            quote: Asset::new("USDC"),
            venue: VenueId::new("hyperliquid"),
            kind: MarketKind::Perp,
        },
        side: Side::Bid,
        price: Price(Decimal::from(100)),
        size: Size(Decimal::ONE),
        tif: TimeInForce::PostOnly,
        kind: QuoteKind::Point,
        reduce_only: false,
    }
}

#[tokio::test]
async fn a_replace_that_finds_the_order_gone_places_nothing() {
    let placed = r#"{"status":"ok","response":{"type":"order","data":{"statuses":[{"resting":{"oid":9}}]}}}"#;
    for gone in [
        r#"{"status":"ok","response":{"type":"cancel","data":{"statuses":[{"error":"Order was never placed, already canceled, or filled."}]}}}"#,
        r#"{"status":"err","response":"already filled"}"#,
    ] {
        let (url, seen) = in_turn(vec![gone, placed]).await;
        let result = venue(url).requote(quote_id_from_oid(7), bid(), None).await;
        assert!(
            matches!(result, Err(VenueError::UnknownQuote)),
            "{gone}: {result:?}"
        );
        assert_eq!(seen.lock().unwrap().len(), 1, "{gone}");
    }
}

/// `requote` returns no id: later replaces and the cancel come with the first
/// one, and must reach the order placed last.
#[tokio::test]
async fn a_replaced_order_is_cancelled_by_the_id_it_had() {
    let cancelled = r#"{"status":"ok","response":{"data":{"statuses":["success"]}}}"#;
    let placed = |oid: u32| match oid {
        9 => r#"{"status":"ok","response":{"data":{"statuses":[{"resting":{"oid":9}}]}}}"#,
        _ => r#"{"status":"ok","response":{"data":{"statuses":[{"resting":{"oid":11}}]}}}"#,
    };
    let (url, seen) = in_turn(vec![
        cancelled,
        placed(9),
        cancelled,
        placed(11),
        r#"[{"coin":"BTC","oid":11}]"#,
        cancelled,
    ])
    .await;
    let venue = venue(url);
    let id = quote_id_from_oid(7);
    venue.requote(id, bid(), None).await.unwrap();
    venue.requote(id, bid(), None).await.unwrap();
    venue.cancel(id).await.unwrap();

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 6, "{seen:?}");
    for (request, oid) in [(0, 7), (2, 9), (5, 11)] {
        assert!(
            seen[request].contains(&format!(r#""o":{oid}}}"#)),
            "{}",
            seen[request]
        );
    }
}
