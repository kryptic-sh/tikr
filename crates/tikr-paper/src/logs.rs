//! Log setup of the binaries and examples: what a log must never hold.

use tracing::Subscriber;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// Holds the WebSocket library to info and above: at debug and trace it logs
/// whole requests and frames, a listen key in a request line, the API key and a
/// signature in a logon. A layer beside the `RUST_LOG` filter, where a longer
/// or a span directive would win over one added to it.
pub fn without_wire_dumps<S: Subscriber>() -> impl Layer<S> {
    filter_fn(|metadata| {
        !metadata.target().starts_with("tungstenite") || *metadata.level() <= tracing::Level::INFO
    })
}

/// Log to stdout what `RUST_LOG` asks for, or `default_filter` while it is
/// unset, [`without_wire_dumps`].
///
/// # Panics
///
/// If a global subscriber is installed already.
pub fn init(default_filter: &str) {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter));
    stdout(filter).init();
}

fn stdout(filter: EnvFilter) -> impl Subscriber + Send + Sync {
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .finish()
        .with(without_wire_dumps())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trace_logging_leaves_out_the_websocket_handshake() {
        // Longer than the library's name, so it wins inside the filter.
        let filter = EnvFilter::new("trace,tungstenite::protocol=trace");
        tracing::subscriber::with_default(stdout(filter), || {
            assert!(tracing::enabled!(tracing::Level::TRACE));
            assert!(tracing::enabled!(
                target: "tungstenite::protocol",
                tracing::Level::INFO
            ));
            assert!(!tracing::enabled!(
                target: "tungstenite::protocol",
                tracing::Level::TRACE
            ));
            assert!(!tracing::enabled!(
                target: "tungstenite::handshake::client",
                tracing::Level::DEBUG
            ));
        });
    }
}
