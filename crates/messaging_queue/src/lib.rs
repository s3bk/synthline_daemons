//! Per-chat pacing and rate-limit retry for outbound sends.
//!
//! One [`SendQueue`] belongs to a daemon process. A send takes the chat's
//! slot with [`SendQueue::slot`] and holds it until the send is over: sends
//! to one chat run one at a time, in arrival order, no closer together than
//! the chat spacing; sends to different chats run in parallel, no closer
//! together than the global spacing.
//!
//! [`SendQueue::send`] adds the rate-limit part on top: when the op answers
//! with a rate-limit rejection (Telegram `FLOOD_WAIT`, an HTTP 429, a
//! WhatsApp rate limit, ...), the same op is tried again after the wait the
//! server named, or an exponential default when it named none. The chat's
//! slot is held throughout, so a burst of messages is delivered slower
//! instead of failing.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use messaging_protocol::Reply;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

/// Minimum gap between two sends to the same chat.
pub const DEFAULT_CHAT_SPACING: Duration = Duration::from_millis(1000);
/// Minimum gap between any two sends of the daemon.
pub const DEFAULT_GLOBAL_SPACING: Duration = Duration::from_millis(100);
/// Back-off used when a rate-limit error does not say how long to wait.
pub const DEFAULT_RATE_LIMIT_WAIT: Duration = Duration::from_secs(5);
/// Longest single wait between rate-limit retries.
pub const MAX_RATE_LIMIT_WAIT: Duration = Duration::from_secs(600);
/// How many times a rate-limited send is tried again before the error is
/// handed back to the caller.
pub const MAX_RATE_LIMIT_RETRIES: u32 = 10;

const ENV_CHAT_SPACING: &str = "MESSAGING_SEND_SPACING_MS";
const ENV_GLOBAL_SPACING: &str = "MESSAGING_SEND_GLOBAL_SPACING_MS";

#[derive(Clone)]
pub struct SendQueue {
    inner: Arc<Inner>,
}

struct Inner {
    chat_spacing: Duration,
    global_spacing: Duration,
    chats: Mutex<HashMap<String, ChatSlot>>,
    /// Earliest instant any chat may start a send (global pacing and
    /// rate-limit holds).
    global_next: Mutex<Instant>,
}

struct ChatSlot {
    /// Held for the whole send; tokio's mutex hands it over in arrival
    /// order and is safe to cancel while waiting.
    gate: Arc<AsyncMutex<()>>,
    /// Earliest instant the next holder may start (pacing after the last
    /// send).
    next_ok: Arc<Mutex<Instant>>,
}

/// The chat's send slot, held from [`SendQueue::slot`] until dropped.
pub struct SendSlot {
    spacing: Duration,
    next_ok: Arc<Mutex<Instant>>,
    _guard: OwnedMutexGuard<()>,
}

impl Drop for SendSlot {
    fn drop(&mut self) {
        let at = Instant::now() + self.spacing;
        let mut next = self.next_ok.lock().unwrap_or_else(|p| p.into_inner());
        if at > *next {
            *next = at;
        }
    }
}

fn env_millis(var: &str, default: Duration) -> Duration {
    match std::env::var(var).ok().and_then(|v| v.trim().parse::<u64>().ok()) {
        Some(ms) => Duration::from_millis(ms),
        None => default,
    }
}

impl SendQueue {
    pub fn new(chat_spacing: Duration, global_spacing: Duration) -> Self {
        Self {
            inner: Arc::new(Inner {
                chat_spacing,
                global_spacing,
                chats: Mutex::new(HashMap::new()),
                global_next: Mutex::new(Instant::now()),
            }),
        }
    }

    /// The queue with this process's spacing: `MESSAGING_SEND_SPACING_MS`
    /// (default 1000) per chat, `MESSAGING_SEND_GLOBAL_SPACING_MS`
    /// (default 100) for the daemon. `0` switches a spacing off.
    pub fn from_env() -> Self {
        Self::new(
            env_millis(ENV_CHAT_SPACING, DEFAULT_CHAT_SPACING),
            env_millis(ENV_GLOBAL_SPACING, DEFAULT_GLOBAL_SPACING),
        )
    }

    /// Wait for the chat's turn. The returned slot is held for the whole
    /// send and paces the next one from the moment it is dropped.
    pub async fn slot(&self, chat: &str) -> SendSlot {
        let (gate, next_ok) = {
            let mut chats = self.inner.chats.lock().unwrap_or_else(|p| p.into_inner());
            let slot = chats.entry(chat.to_owned()).or_insert_with(|| ChatSlot {
                gate: Arc::new(AsyncMutex::new(())),
                next_ok: Arc::new(Mutex::new(Instant::now())),
            });
            (slot.gate.clone(), slot.next_ok.clone())
        };
        let guard = gate.lock_owned().await;
        let when = *next_ok.lock().unwrap_or_else(|p| p.into_inner());
        let now = Instant::now();
        if when > now {
            tokio::time::sleep(when - now).await;
        }
        // Global pacing: take the next free slot, waiting if another chat
        // just took it (or a rate-limit hold is running).
        loop {
            let now = Instant::now();
            let wait = {
                let mut next = self.inner.global_next.lock().unwrap_or_else(|p| p.into_inner());
                if *next <= now {
                    *next = now + self.inner.global_spacing;
                    None
                } else {
                    Some(*next - now)
                }
            };
            match wait {
                None => break,
                Some(d) => tokio::time::sleep(d).await,
            }
        }
        SendSlot {
            spacing: self.inner.chat_spacing,
            next_ok,
            _guard: guard,
        }
    }

    /// Run `op` in the chat's slot; if it comes back as a rate-limit
    /// rejection, wait (holding the slot) and try it again.
    ///
    /// `op` must be callable more than once, so the caller builds it from
    /// cloned request data and its own cloned handles.
    pub async fn send<F, Fut>(&self, chat: &str, mut op: F) -> Reply
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Reply>,
    {
        let _slot = self.slot(chat).await;
        let mut attempt: u32 = 0;
        loop {
            let reply = op().await;
            if reply.ok == Some(true) {
                return reply;
            }
            let error = reply.error.as_deref().unwrap_or("").to_string();
            if !is_rate_limit(&error) {
                return reply;
            }
            if attempt >= MAX_RATE_LIMIT_RETRIES {
                tracing::warn!(
                    chat,
                    attempt,
                    error = %error,
                    "send still rate limited after retries; giving up"
                );
                return reply;
            }
            attempt += 1;
            // A wait the server named is honoured as given; without one,
            // back off: 5s, 10s, 20s, 40s, then 40s steps.
            let wait = match named_wait(&error) {
                Some(wait) => wait.min(MAX_RATE_LIMIT_WAIT),
                None => (DEFAULT_RATE_LIMIT_WAIT * (1u32 << (attempt - 1).min(3)))
                    .min(MAX_RATE_LIMIT_WAIT),
            };
            tracing::warn!(
                chat,
                attempt,
                wait_s = wait.as_secs_f64(),
                error = %error,
                "send rate limited; retrying later"
            );
            // Hold the whole daemon back too: an account-level limit hits
            // every chat, not only this one.
            {
                let mut next = self.inner.global_next.lock().unwrap_or_else(|p| p.into_inner());
                let at = Instant::now() + wait;
                if at > *next {
                    *next = at;
                }
            }
            tokio::time::sleep(wait).await;
        }
    }
}

/// Lower-cased substrings that mark a rate-limit rejection.
const RATE_LIMIT_MARKERS: &[&str] = &[
    "flood_wait",
    "flood wait",
    "floodwait",
    "flood_premium_wait",
    "rate limit",
    "rate-limit",
    "ratelimit",
    "rate overlimit",
    "rate-overlimit",
    "too many requests",
    "too many messages",
    "too many attempts",
    "slow down",
    "slowdown",
    "throttl",
];

/// Whether an error text says the server refused the send for rate limiting.
pub fn is_rate_limit(error: &str) -> bool {
    let lower = error.to_ascii_lowercase();
    RATE_LIMIT_MARKERS.iter().any(|m| lower.contains(m)) || has_number(&lower, 429)
}

/// The wait a rate-limit error names, if it names one.
///
/// Handles grammers' Display (`rpc error 420: FLOOD_WAIT (value: 31)`), the
/// raw `FLOOD_WAIT_31` form, and `retry after N` / `retry_after=N` /
/// `wait N seconds` style messages.
pub fn named_wait(error: &str) -> Option<Duration> {
    let lower = error.to_ascii_lowercase();
    for marker in ["value:", "flood_wait_", "flood_premium_wait_", "retry after", "retry_after", "wait"] {
        if let Some(secs) = seconds_after(&lower, marker) {
            return Some(Duration::from_secs(secs.clamp(1, 3600)));
        }
    }
    None
}

/// The first number within `limit` chars after each occurrence of `marker`.
fn seconds_after(hay: &str, marker: &str) -> Option<u64> {
    let mut rest = hay;
    while let Some(pos) = rest.find(marker) {
        let tail = &rest[pos + marker.len()..];
        if let Some(n) = first_number_within(tail, 16) {
            return Some(n);
        }
        rest = tail;
    }
    None
}

fn first_number_within(s: &str, limit: usize) -> Option<u64> {
    let mut digits = String::new();
    for (i, ch) in s.chars().enumerate() {
        if i >= limit {
            break;
        }
        if ch.is_ascii_digit() {
            digits.push(ch);
        } else if !digits.is_empty() {
            break;
        }
    }
    if digits.is_empty() { None } else { digits.parse().ok() }
}

/// `n` as a whole number token in `hay` (not part of a longer number).
fn has_number(hay: &str, n: u32) -> bool {
    let needle = n.to_string();
    let bytes = hay.as_bytes();
    hay.match_indices(&needle).any(|(i, _)| {
        let before = i == 0 || !bytes[i - 1].is_ascii_digit();
        let after = i + needle.len() >= bytes.len() || !bytes[i + needle.len()].is_ascii_digit();
        before && after
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use messaging_protocol::Reply;

    fn ok() -> Reply {
        Reply { id: 0, ok: Some(true), error: None, result: None, chat_push: None, connection_push: None }
    }

    fn err(msg: &str) -> Reply {
        Reply { id: 0, ok: Some(false), error: Some(msg.to_string()), result: None, chat_push: None, connection_push: None }
    }

    #[test]
    fn telegram_flood_wait_is_a_rate_limit_with_a_named_wait() {
        let msg = "send_text: request error: rpc error 420: FLOOD_WAIT (value: 31)";
        assert!(is_rate_limit(msg));
        assert_eq!(named_wait(msg), Some(Duration::from_secs(31)));
    }

    #[test]
    fn raw_and_http_rate_limit_shapes_are_recognised() {
        assert!(is_rate_limit("FLOOD_WAIT_12"));
        assert_eq!(named_wait("FLOOD_WAIT_12"), Some(Duration::from_secs(12)));
        assert!(is_rate_limit("request failed: HTTP 429 Too Many Requests"));
        assert!(is_rate_limit("rate-overlimit"));
        assert_eq!(named_wait("retry after 7 seconds"), Some(Duration::from_secs(7)));
        assert_eq!(named_wait("HTTP 429 Too Many Requests"), None);
    }

    #[test]
    fn ordinary_errors_are_not_rate_limits() {
        assert!(!is_rate_limit("send_text: chat not found"));
        assert!(!is_rate_limit("message 4290 not found"));
        assert!(!is_rate_limit("peer 1555123429 unreachable"));
    }

    #[test]
    fn a_burst_on_one_chat_is_spaced_and_completes() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let queue = SendQueue::new(Duration::from_millis(40), Duration::from_millis(0));
            let start = Instant::now();
            let mut tasks = Vec::new();
            for _ in 0..4 {
                let q = queue.clone();
                tasks.push(tokio::spawn(async move { q.send("chat", || async { ok() }).await }));
            }
            for t in tasks {
                assert!(t.await.unwrap().ok == Some(true));
            }
            // Four sends 40ms apart: at least 3 gaps of pacing.
            assert!(start.elapsed() >= Duration::from_millis(120), "elapsed {:?}", start.elapsed());
        });
    }

    #[test]
    fn a_rate_limited_send_is_retried_and_then_succeeds() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let queue = SendQueue::new(Duration::from_millis(0), Duration::from_millis(0));
            let mut calls = 0u32;
            let reply = queue
                .send("chat", || {
                    calls += 1;
                    let n = calls;
                    async move {
                        if n == 1 { err("rpc error 420: FLOOD_WAIT (value: 1)") } else { ok() }
                    }
                })
                .await;
            assert!(reply.ok == Some(true));
            assert_eq!(calls, 2);
        });
    }
}
