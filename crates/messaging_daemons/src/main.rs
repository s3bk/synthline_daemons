//! synthline-messaging: one executable, three daemons.
//!
//! The daemon is chosen by the name the executable was started under
//! (so `messaging_signal` can be a symlink or hardlink to this file),
//! or else by the first argument:
//!
//!     synthline-messaging signal | telegram | whatsapp
//!
//! Each daemon is configured through environment variables, exactly as
//! the standalone `messaging_*` binaries are; nothing is forwarded.

use std::ffi::OsStr;
use std::path::Path;

enum Daemon {
    Signal,
    Telegram,
    Whatsapp,
}

impl Daemon {
    fn from_name(name: &str) -> Option<Self> {
        match name {
            "signal" | "messaging_signal" => Some(Self::Signal),
            "telegram" | "messaging_telegram_user" => Some(Self::Telegram),
            "whatsapp" | "messaging_whatsapp" => Some(Self::Whatsapp),
            _ => None,
        }
    }
}

fn main() -> anyhow::Result<()> {
    let mut args = std::env::args_os();
    let argv0 = args.next();
    let from_exe = argv0
        .as_deref()
        .map(Path::new)
        .and_then(Path::file_name)
        .and_then(OsStr::to_str)
        .and_then(Daemon::from_name);
    let daemon = match from_exe {
        Some(d) => d,
        None => match args.next().as_deref().and_then(OsStr::to_str).and_then(Daemon::from_name) {
            Some(d) => d,
            None => {
                eprintln!("usage: synthline-messaging <signal|telegram|whatsapp>");
                std::process::exit(2);
            }
        },
    };
    match daemon {
        Daemon::Signal => messaging_signal::daemon_main(),
        Daemon::Telegram => messaging_telegram_user::daemon_main(),
        Daemon::Whatsapp => messaging_whatsapp::daemon_main(),
    }
}
