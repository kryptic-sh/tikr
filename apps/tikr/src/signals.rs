//! The signals that ask tikr to stop: Ctrl-C, and on Unix SIGTERM.

use std::time::Duration;

use tokio::time::Instant;

/// A signal this soon after shutdown began is the same request arriving twice,
/// as when `./run` passes on the Ctrl-C the terminal has already delivered.
const REPEAT_GRACE: Duration = Duration::from_secs(1);

/// Listens from [`StopSignals::listen`] on. A signal then no longer kills the
/// process.
pub struct StopSignals {
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
    #[cfg(windows)]
    interrupt: tokio::signal::windows::CtrlC,
}

impl StopSignals {
    #[cfg(unix)]
    pub fn listen() -> std::io::Result<Self> {
        use tokio::signal::unix::{
            SignalKind,
            signal,
        };
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    #[cfg(windows)]
    pub fn listen() -> std::io::Result<Self> {
        Ok(Self {
            interrupt: tokio::signal::windows::ctrl_c()?,
        })
    }

    /// Wait for the next one, and name it.
    #[cfg(unix)]
    pub async fn recv(&mut self) -> &'static str {
        tokio::select! {
            _ = self.interrupt.recv() => "Ctrl-C",
            _ = self.terminate.recv() => "SIGTERM",
        }
    }

    /// Wait for the next one, and name it.
    #[cfg(windows)]
    pub async fn recv(&mut self) -> &'static str {
        self.interrupt.recv().await;
        "Ctrl-C"
    }

    /// Wait for a signal that asks again, after a shutdown that began at
    /// `since`.
    pub async fn again(&mut self, since: Instant) {
        loop {
            self.recv().await;
            if since.elapsed() >= REPEAT_GRACE {
                return;
            }
        }
    }
}
