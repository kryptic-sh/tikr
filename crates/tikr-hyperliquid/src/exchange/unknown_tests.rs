//! What each answer to a signed action means, against a local listener.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use alloy_signer_local::PrivateKeySigner;
use reqwest::Client as HttpClient;
use tikr_core::{Decimal, Price, QuoteId, Size};
use tikr_venue::{ClientId, VenueError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::{ExchangeClient, parse_cancel_response};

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
async fn read_request(socket: &mut TcpStream) {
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
                return;
            }
        }
        match socket.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => request.extend_from_slice(&chunk[..n]),
        }
    }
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

fn client(url: String) -> ExchangeClient {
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
