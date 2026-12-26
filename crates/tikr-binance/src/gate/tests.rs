//! What the gate lets out, seen by a local listener.

use std::time::Duration;

use tikr_core::{
    Price,
    Side,
    Size,
};
use tikr_venue::{
    Venue,
    VenueError,
};

use crate::outcome::tests::{
    Reply,
    client,
    intent,
    listener,
    order,
    symbol,
};
use crate::{
    BinanceClient,
    BinanceEnv,
};

/// A mainnet client of a listener, with the gate as given.
fn mainnet(url: String, writes_enabled: bool) -> BinanceClient {
    let mut client = client(url, Duration::from_secs(5));
    client.env = BinanceEnv::FuturesMainnet;
    client.mainnet_writes_enabled = writes_enabled;
    client
}

#[track_caller]
fn refused<T: std::fmt::Debug>(result: Result<T, VenueError>) {
    assert!(
        matches!(&result, Err(VenueError::Rejected { reason }) if reason.contains("mainnet writes disabled")),
        "{result:?}"
    );
}

#[tokio::test]
async fn a_closed_mainnet_gate_sends_no_write() {
    let (url, seen) = listener(vec![Reply::Answer("200 OK", "{}")]).await;
    let client = mainnet(url, false);
    let (symbol, one) = (symbol(), Size(1.into()));

    refused(client.quote(intent(100)).await);
    refused(
        client
            .reduce_only_limit(&symbol, Side::Ask, Price(100.into()), one)
            .await,
    );
    refused(client.market_close(&symbol, Side::Ask, one).await);
    refused(client.requote(order(7), intent(101), None).await);
    refused(client.cancel(order(7)).await);
    refused(client.cancel_all(&symbol).await);
    for result in client.batch_quote(vec![intent(100)]).await {
        refused(result);
    }
    for result in client.batch_cancel(vec![order(7)]).await {
        refused(result);
    }
    for result in client
        .batch_requote(vec![(order(7), intent(101), None)])
        .await
    {
        refused(result);
    }
    refused(client.convert("USDT", "BNB", "10.00").await);

    let seen = seen.lock().unwrap();
    assert!(seen.is_empty(), "{seen:?}");
}

/// A request line without the parameters that differ on every call.
fn unsigned(line: &str) -> String {
    let mut parts = line.split(' ');
    let (method, target) = (parts.next().unwrap(), parts.next().unwrap());
    let (path, query) = target.split_once('?').unwrap();
    let params: Vec<&str> = query
        .split('&')
        .filter(|p| !p.starts_with("timestamp=") && !p.starts_with("signature="))
        .collect();
    format!("{method} {path}?{}", params.join("&"))
}

#[tokio::test]
async fn an_open_gate_sends_cancel_all_and_the_convert() {
    let (url, seen) = listener(vec![
        Reply::Answer("200 OK", r#"{"code":200,"msg":"ok"}"#),
        Reply::Answer("200 OK", r#"{"quoteId":"q1","toAmount":"0.5"}"#),
        Reply::Answer("200 OK", r#"{"orderStatus":"PROCESS"}"#),
    ])
    .await;
    let client = mainnet(url, true);

    client.cancel_all(&symbol()).await.unwrap();
    let bought = client.convert("USDT", "BNB", "10.00").await.unwrap();

    assert_eq!(bought, tikr_core::Decimal::new(5, 1));
    let sent: Vec<String> = seen.lock().unwrap().iter().map(|l| unsigned(l)).collect();
    assert_eq!(
        sent,
        [
            "DELETE /fapi/v1/allOpenOrders?symbol=BTCUSDT&recvWindow=5000",
            "POST /fapi/v1/convert/getQuote?fromAsset=USDT&toAsset=BNB&fromAmount=10.00&validTime=10s&recvWindow=5000",
            "POST /fapi/v1/convert/acceptQuote?quoteId=q1&recvWindow=5000",
        ]
    );
}
