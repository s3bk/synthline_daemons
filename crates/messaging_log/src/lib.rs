//! Logging setup shared by the messaging daemons.
//!
//! Console output keeps its old behaviour (`RUST_LOG`, default `info`). In
//! addition every daemon appends everything, at TRACE level and regardless
//! of `RUST_LOG`, to `<name>.log`.
//!
//! The file is `$MESSAGING_<NAME>_LOG` if set, else `<name>.log` next to the
//! daemon's socket. If it can't be opened the daemon still starts, with
//! console logging only, and says so on stderr.

use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer, filter::LevelFilter};

/// Where `name`'s log goes: the env override, else beside `socket`.
pub fn log_path(name: &str, socket: &Path) -> PathBuf {
    let var = format!("MESSAGING_{}_LOG", name.to_ascii_uppercase());
    match std::env::var(&var).ok().filter(|s| !s.is_empty()) {
        Some(p) => PathBuf::from(p),
        None => socket.parent().unwrap_or_else(|| Path::new(".")).join(format!("{name}.log")),
    }
}

/// Install the global subscriber. Call once, first thing in `main`.
pub fn init(name: &str, socket: &Path) {
    let console = tracing_subscriber::fmt::layer()
        .with_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()));

    let path = log_path(name, socket);
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let file = match OpenOptions::new().create(true).append(true).open(&path) {
        Ok(f) => Some(tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(Arc::new(f))
            .with_filter(LevelFilter::TRACE)),
        Err(e) => {
            eprintln!("{name}: cannot open log file {}: {e}; logging to the console only", path.display());
            None
        }
    };

    tracing_subscriber::registry().with(console).with(file).init();
    tracing::info!(log = %path.display(), "{name}: trace log file");
}
