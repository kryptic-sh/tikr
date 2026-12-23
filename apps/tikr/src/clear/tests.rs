use std::path::PathBuf;

use clap::Parser;
use tikr_venue::VenueError;

use super::start;

/// A directory of this test's own, holding a session file, and that file.
fn session(name: &str) -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!("tikr-clear-{name}-{}", uuid::Uuid::new_v4()));
    let session = dir.join("session");
    std::fs::create_dir_all(&session).unwrap();
    let file = session.join("totals.json");
    std::fs::write(&file, "{}").unwrap();
    (dir, file)
}

#[test]
fn a_refused_clear_keeps_the_session() {
    let (dir, file) = session("refused");
    let closed = VenueError::Rejected {
        reason: "mainnet writes disabled".into(),
    };

    let error = start(Err(closed), file.parent().unwrap()).unwrap_err();

    assert!(error.to_string().contains("--clear refused"), "{error:?}");
    assert!(file.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_allowed_clear_wipes_the_session() {
    let (dir, file) = session("allowed");

    start(Ok(()), file.parent().unwrap()).unwrap();

    assert!(!file.parent().unwrap().exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn check_keeps_the_session_that_clear_would_wipe() {
    let (dir, file) = session("check");
    // No such env: a run that goes on past `--check` stops there, before it
    // could reach a venue.
    let config = dir.join("config.toml");
    std::fs::write(&config, "[account]\nenv = \"none\"\n").unwrap();
    let args = crate::Args::parse_from(["tikr", "--headless", "--clear", "--check"]);

    crate::run(args, config, file.parent().unwrap().to_path_buf())
        .await
        .unwrap();

    assert!(file.exists());
    std::fs::remove_dir_all(dir).unwrap();
}
