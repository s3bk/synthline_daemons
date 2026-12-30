//! messaging_signal — presage-backed daemon speaking `messaging_protocol`
//! over a Unix-domain socket.
//!
//! Runs on a single-threaded tokio runtime because presage's Manager
//! futures aren't `Send` (libsignal's session store uses !Send
//! interior state — Rc<UnsafeCell<Rng>>, dyn SessionStore, etc). We
//! host the whole daemon in a `LocalSet` and use `spawn_local` for
//! everything that touches the Manager.
//!
//! Startup:
//!   1. Open the sqlite-backed presage store at `MESSAGING_SIGNAL_STORE`
//!      (default `/var/lib/messaging_signal/store.sqlite`) with the
//!      passphrase from `SIGNAL_STORE_PASSPHRASE`.
//!   2. Attempt `Manager::load_registered(store)`. If registered, we
//!      enter `RegState::Registered` and spawn the inbound receive
//!      loop. If not, we enter `RegState::Unregistered` — the daemon
//!      binds the socket and accepts `Register` / `RegisterConfirm`
//!      ops which drive the state machine to Registered and then
//!      spawn the receive loop.
//!   3. Bind `MESSAGING_SIGNAL_SOCKET`, else
//!      `/run/messaging_signal/signal.sock`.
//!
//! No app-specific paths are hardcoded in this crate — every default
//! is generic under the crate name. Downstream integrators (e.g. the
//! `messaging` client crate) can override via env before spawning
//! the daemon.
//!
//! Method wiring status:
//!   Ping             — implemented
//!   Register/Confirm — implemented (presage phone-number primary
//!                      registration; captcha token supplied via
//!                      Register.ext.captcha when the server demands
//!                      one)
//!   SendText         — implemented (recipient must be an ACI UUID)
//!   Others           — "wiring pending" reply

use futures::FutureExt;
use futures::StreamExt;
use futures::future::LocalBoxFuture;
use futures::pin_mut;
use futures::stream::FuturesUnordered;
use lru::LruCache;
use messaging_protocol::{
    ChatPush, ConnectionPush, Envelope, ReceiptKind, RegisterConfirmExt, RegisterExt, Reply,
    Request, SignalRegisterExt,
};
use std::num::NonZeroUsize;

/// Internal envelope the daemon broadcasts to connected clients.
/// Lets a single broadcast::channel carry both chat-stream events
/// and connection-lifecycle events; the per-connection forwarder
/// matches on it and routes to the right Reply slot on the wire.
#[derive(Debug, Clone)]
enum DaemonPush {
    Chat(ChatPush),
    #[allow(dead_code)] // senders are commented out below until the connection events return
    Connection(ConnectionPush),
}
use presage::libsignal_service::configuration::SignalServers;
use presage::libsignal_service::content::{ContentBody, DataMessage, GroupContextV2};
use presage::libsignal_service::prelude::phonenumber::PhoneNumber;
use presage::libsignal_service::proto::{ReceiptMessage, receipt_message};
use presage::libsignal_service::protocol::ServiceId;
use presage::libsignal_service::zkgroup::profiles::ProfileKey;
use presage::manager::{Confirmation, Manager, Registered, RegistrationOptions};
use presage::store::ContentsStore;
use presage::model::identity::OnNewIdentity;
use presage::model::messages::Received;
use presage_store_sqlite::SqliteStore;
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::rc::Rc;
use std::str::FromStr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::broadcast;
use tokio::task::LocalSet;
use uuid::Uuid;

/// Manager is Clone (internally Arc + a few bytes) per presage; pass
/// it by clone, no RefCell/Rc wrapping needed.
type ManagerHandle = Manager<SqliteStore, Registered>;

/// Minimum time between two session resets for the same contact in answer
/// to a DecryptionErrorMessage (see the `Received::DecryptionError` arm).
const DECRYPTION_ERROR_RESET_COOLDOWN: Duration = Duration::from_secs(60);

/// One outbound message, kept so that a message a peer's device reported as
/// undecryptable can be sent again once the session is cleared. Signal
/// receivers dedupe on the sender's address and the message timestamp, so
/// the second copy goes out with the SAME timestamp: devices that already
/// have it drop it, and the device that failed decrypts it on the new
/// session instead of the user getting nothing.
#[derive(Clone)]
struct OutboundSend {
    /// Millisecond timestamp put on the message; the peer's
    /// DecryptionErrorMessage names it, and it is the id the agent sees.
    ts_ms: u64,
    /// Wire chat id it went to (dashed-UUID DM or 64-hex group master key).
    chat: String,
    /// The DataMessage as sent: timestamp set and, for a group, `group_v2`.
    dm: DataMessage,
    /// When we sent it, for the age bound below.
    sent_at: Instant,
    /// How many times it has been sent again after a decryption error.
    resends: u32,
}

/// Bounded ring of recent outbound sends; see `OutboundSend`.
type OutboundCache = Rc<RefCell<VecDeque<OutboundSend>>>;

/// How many recent outbound sends are kept, and how long a peer's decryption
/// error can still name one (a retry from a phone that was offline is
/// minutes late, not hours).
const OUTBOUND_CACHE_CAP: usize = 64;
const OUTBOUND_CACHE_AGE: Duration = Duration::from_secs(15 * 60);
/// Most times one message is sent again for decryption errors. Two covers
/// an error from two of the peer's devices; past that the peer's client is
/// broken in some other way and more copies only add noise.
const MAX_DECRYPTION_ERROR_RESENDS: u32 = 2;

fn new_outbound_cache() -> OutboundCache {
    Rc::new(RefCell::new(VecDeque::with_capacity(OUTBOUND_CACHE_CAP)))
}

fn outbound_record(cache: &OutboundCache, entry: OutboundSend) {
    let mut c = cache.borrow_mut();
    c.push_back(entry);
    while c.len() > OUTBOUND_CACHE_CAP {
        c.pop_front();
    }
}

/// Daemon-wide registration state. The Manager types are !Send;
/// state lives behind `Rc<RefCell<>>` shared across every client
/// task. Transitions:
///     Unregistered --Register-------------> PendingConfirmation
///     PendingConfirmation --RegisterConfirm-> Registered
///     Registered ---(persistent, restart to reset)---
enum RegState {
    Unregistered,
    PendingConfirmation(Manager<SqliteStore, Confirmation>),
    Registered(ManagerHandle),
}

type StateHandle = Rc<RefCell<RegState>>;

/// Best-effort inbound-message → sender-ACI cache. Populated from
/// the receive loop, consulted by SendReaction when the caller
/// omits `target_author`. Bounded at 8192 entries (~350 kB in the
/// worst case — string keys + UUID string values); older entries
/// evict LRU-style. Cache miss → error; we do NOT guess.
///
/// Keys: (chat_wire_id, message_id_wire_string).
///   chat = sender ACI for DMs, group id for group messages.
///   message_id = server-timestamp millis as string, same wire
///   form emitted on Push::Inbound.
type AuthorCache = Rc<RefCell<LruCache<(String, String), String>>>;

fn new_author_cache() -> AuthorCache {
    Rc::new(RefCell::new(LruCache::new(
        NonZeroUsize::new(8192).expect("nonzero"),
    )))
}

/// Per-poll vote sequence numbers, keyed by (chat, poll message id). The
/// poll message id is its sender timestamp millis, the same string the
/// wire uses everywhere else. Signal's `PollVote.vote_count` is a per-voter
/// counter for one poll: it starts at 1 and goes up by one on every vote,
/// change and clear, so a receiver can tell the newest vote from one that
/// arrived out of order. We keep the count here because the caller only
/// names the poll and its options; a poll nobody has voted on yet has no
/// entry. Bounded like `AuthorCache` so a long-lived daemon with many polls
/// cannot grow it without limit.
type PollVoteCounts = Rc<RefCell<LruCache<(String, String), u32>>>;

const POLL_VOTE_COUNTS_CAP: usize = 4096;

fn new_poll_vote_counts() -> PollVoteCounts {
    Rc::new(RefCell::new(LruCache::new(
        NonZeroUsize::new(POLL_VOTE_COUNTS_CAP).expect("nonzero"),
    )))
}

/// Bounded replay buffer of recent inbound pushes. The broadcast channel
/// drops anything sent while no client is subscribed, which is exactly the
/// agent-restart window: with the agent down, daemon-received messages went
/// nowhere and the agent never learned they existed. A client that connects
/// gets this buffer replayed first, flagged `backlog: true`, so it can ingest
/// and catch up instead of losing the whole offline stretch.
///
/// In-memory only. A daemon restart empties it, but presage re-drains the
/// Signal server queue on start, so that window is the daemon's downtime and
/// is refilled by the receive loop.
type Backlog = Rc<RefCell<VecDeque<ChatPush>>>;

/// How many inbound pushes the backlog keeps: a long offline stretch is
/// dozens of messages, and each entry is a few hundred bytes.
const BACKLOG_CAP: usize = 200;

fn new_backlog() -> Backlog {
    Rc::new(RefCell::new(VecDeque::with_capacity(BACKLOG_CAP)))
}

/// Record an inbound for later replay, dropping the oldest entry when full.
fn backlog_record(backlog: &Backlog, push: &ChatPush) {
    let mut b = backlog.borrow_mut();
    if b.len() >= BACKLOG_CAP {
        b.pop_front();
    }
    b.push_back(push.clone());
}

/// Snapshot the backlog with `backlog: true` set on every inbound, ready to
/// be replayed to a newly connected client.
fn backlog_snapshot(backlog: &Backlog) -> Vec<ChatPush> {
    backlog
        .borrow()
        .iter()
        .cloned()
        .map(|mut p| {
            if let ChatPush::Inbound { backlog, .. } = &mut p {
                *backlog = true;
            }
            p
        })
        .collect()
}

fn socket_path() -> PathBuf {
    std::env::var("MESSAGING_SIGNAL_SOCKET")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/run/messaging_signal/signal.sock"))
}

fn store_path() -> PathBuf {
    std::env::var("MESSAGING_SIGNAL_STORE")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/var/lib/messaging_signal/store.sqlite"))
}

fn store_passphrase() -> Option<String> {
    std::env::var("SIGNAL_STORE_PASSPHRASE")
        .ok()
        .filter(|s| !s.is_empty())
}

async fn open_store() -> Result<SqliteStore, String> {
    let sp = store_path();
    if let Some(parent) = sp.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    let pass = store_passphrase();
    let sp_str = sp
        .to_str()
        .ok_or_else(|| "store path is not utf-8".to_string())?;
    SqliteStore::open_with_passphrase(sp_str, pass.as_deref(), OnNewIdentity::Trust)
        .await
        .map_err(|e| format!("open store: {e}"))
}

async fn try_load_registered() -> Result<ManagerHandle, String> {
    let store = open_store().await?;
    let manager = Manager::load_registered(store)
        .await
        .map_err(|e| format!("load_registered: {e}"))?;
    Ok(manager)
}

/// Mentions in a Signal body: every `body_range` carrying an ACI, with
/// UTF-16 offsets converted to char offsets of `text`.
fn signal_mentions(
    text: &str,
    ranges: &[presage::libsignal_service::proto::BodyRange],
    own_aci: &Uuid,
) -> Vec<messaging_protocol::Mention> {
    use messaging_protocol::{utf16_to_char_offset, Mention};
    use presage::libsignal_service::proto::body_range::AssociatedValue;

    ranges
        .iter()
        .filter_map(|br| {
            let id = match br.associated_value.as_ref()? {
                AssociatedValue::MentionAci(aci) => Uuid::parse_str(aci).ok()?,
                AssociatedValue::MentionAciBinary(bytes) => Uuid::from_slice(bytes).ok()?,
                AssociatedValue::Style(_) => return None,
            };
            let start16 = br.start? as usize;
            let end16 = start16 + br.length? as usize;
            let start = utf16_to_char_offset(text, start16)?;
            let end = utf16_to_char_offset(text, end16)?;
            Some(Mention { start, len: end - start, is_self: id == *own_aci, id: id.to_string() })
        })
        .collect()
}

/// Does this DataMessage carry a body_range naming our own ACI? Both carriers
/// count: the dashed-UUID string and the 16 raw bytes, as the group mention
/// check below does. Shared between the normal text path and the poll path so
/// an @-mention inside a poll question reaches us the same way.
fn body_mentions_us(dm: &DataMessage, own_aci: &Uuid, own_aci_hex_no_dashes: &str) -> bool {
    use presage::libsignal_service::proto::body_range;
    dm.body_ranges.iter().any(|br| match &br.associated_value {
        Some(body_range::AssociatedValue::MentionAci(aci)) => {
            aci.eq_ignore_ascii_case(&own_aci.to_string())
        }
        Some(body_range::AssociatedValue::MentionAciBinary(bytes)) => bytes
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
            .eq_ignore_ascii_case(own_aci_hex_no_dashes),
        _ => false,
    })
}

/// The readable text a Signal poll becomes for the agent. Signal Desktop
/// draws a poll card; the agent only ever sees text, so the question, the
/// options and a trailer naming the poll id (what a vote or a terminate has
/// to quote as `target`) and whether more than one answer is allowed are
/// laid out here. Each option is labelled with the 0-based index a vote
/// sends (`[0]`, `[1]`, ...), and a line says so, so a model or a human
/// never has to convert between what they read and what `VotePoll` takes.
fn poll_create_text(question: &str, options: &[String], ts_ms: u64, allow_multiple: bool) -> String {
    let mut out = format!("[Poll] {question}\n(options are 0-based: vote by the index in brackets)");
    for (i, opt) in options.iter().enumerate() {
        out.push_str(&format!("\n[{i}] {opt}"));
    }
    out.push_str(&format!(
        "\n(poll id: {ts_ms}; allow_multiple: {allow_multiple})"
    ));
    out
}

/// The sender's display name for an inbound: the synced contact's name when
/// presage has one, else the profile name unlocked by the sender's profile
/// key (typical for other members of a group, who were never synced as
/// contacts). `None` when neither is known.
async fn sender_display_name(
    manager: &ManagerHandle,
    sender: &ServiceId,
    profile_key: Option<&[u8]>,
) -> Option<String> {
    match manager.store().contact_by_id(sender).await {
        Ok(Some(c)) if !c.name.trim().is_empty() => Some(c.name),
        // Not a synced contact: the message carries the sender's profile
        // key, which unlocks the name they set on their profile.
        _ => match profile_key.and_then(|k| <[u8; 32]>::try_from(k).ok()) {
            Some(k) => {
                let mut mgr = manager.clone();
                profile_name(&mut mgr, sender.raw_uuid(), ProfileKey::create(k)).await
            }
            None => None,
        },
    }
}

pub fn daemon_main() -> anyhow::Result<()> {
    messaging_log::init("signal", &socket_path());

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let local = LocalSet::new();

    local.block_on(&rt, run())
}

async fn run() -> anyhow::Result<()> {
    // Broadcast channel — every connected client subscribes; the
    // receive-loop task pushes here on each inbound Content. Created
    // before state so `RegisterConfirm` can spawn a receive loop that
    // shares the same broadcast channel with clients already connected
    // when registration finishes.
    let (push_tx, _) = broadcast::channel::<DaemonPush>(256);
    let author_cache = new_author_cache();
    // Per-poll vote sequence numbers for outgoing poll votes. See
    // `PollVoteCounts`.
    let poll_counts = new_poll_vote_counts();
    // Replay buffer for the pushes that go nowhere while no client is
    // connected (agent restart). Shared by the receive loops and every
    // client connection. See `Backlog`.
    let backlog = new_backlog();
    // Recent outbound sends, so the receive loop can send one again when a
    // peer reports it could not decrypt it. See `OutboundSend`.
    let outbound = new_outbound_cache();

    let state: StateHandle = match try_load_registered().await {
        Ok(mgr) => {
            tracing::info!("signal manager loaded (registered)");
            let tx = push_tx.clone();
            let mgr_for_recv = mgr.clone();
            let cache_for_recv = author_cache.clone();
            let backlog_for_recv = backlog.clone();
            let outbound_for_recv = outbound.clone();
            // Wrap the receive loop in a reconnect retry: Signal's
            // websocket occasionally closes (transient network blips,
            // libsignal tungstenite errors). When `receive_messages()`
            // yields None the stream has ended; run_receive_loop then
            // returns Ok(()) and the task was previously ending silently,
            // leaving the daemon's send socket accepting outbound ops
            // but inbound frozen. Reconnect with capped exponential
            // backoff. The failure mode was the bare spawn + no retry.
            tokio::task::spawn_local(async move {
                let mut backoff_ms: u64 = 1000;
                loop {
                    match run_receive_loop(
                        mgr_for_recv.clone(),
                        tx.clone(),
                        cache_for_recv.clone(),
                        backlog_for_recv.clone(),
                        outbound_for_recv.clone(),
                    )
                    .await
                    {
                        Ok(()) => tracing::warn!(
                            backoff_ms,
                            "signal receive loop exited cleanly (websocket closed); reconnecting after backoff"
                        ),
                        Err(e) => tracing::warn!(
                            error = %e,
                            backoff_ms,
                            "signal receive loop exited with error; reconnecting after backoff"
                        ),
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms * 2).min(60_000);
                }
            });
            Rc::new(RefCell::new(RegState::Registered(mgr)))
        }
        Err(e) => {
            tracing::warn!(error = %e, "signal manager unregistered; send ops will fail until Register+RegisterConfirm completes");
            Rc::new(RefCell::new(RegState::Unregistered))
        }
    };

    let sock_path = socket_path();
    if let Some(parent) = sock_path.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    let _ = std::fs::remove_file(&sock_path);
    let listener = UnixListener::bind(&sock_path)?;
    tracing::info!(?sock_path, "messaging_signal listening");

    // Pacing and rate-limit retry for outbound sends, shared by every
    // client connection of this daemon.
    let queue = messaging_queue::SendQueue::from_env();

    loop {
        let (sock, _addr) = listener.accept().await?;
        let state = state.clone();
        let push_tx = push_tx.clone();
        let cache = author_cache.clone();
        let poll_counts = poll_counts.clone();
        let backlog = backlog.clone();
        let outbound = outbound.clone();
        let queue = queue.clone();
        tokio::task::spawn_local(async move {
            if let Err(e) =
                handle_client(sock, state, push_tx, cache, poll_counts, backlog, outbound, queue).await
            {
                tracing::warn!(error = %e, "client task ended with error");
            }
        });
    }
}

/// Chat id one inbound DataMessage belongs to: a group is the hex of its
/// master key (`<missing>` when the key is absent, the fallback the agent
/// side already tolerates), a direct message is the sender's ACI. One
/// derivation, used by the inbound path and by the reaction arm, so a
/// reaction can never land under a chat the agent has no window for.
fn inbound_chat_id(group_v2: Option<&GroupContextV2>, sender: &str) -> String {
    match group_v2 {
        Some(gv2) => gv2
            .master_key
            .as_ref()
            .map(|k| k.iter().map(|b| format!("{b:02x}")).collect::<String>())
            .unwrap_or_else(|| "<missing>".to_string()),
        None => sender.to_string(),
    }
}

#[tracing::instrument(skip(manager, push_tx, author_cache, backlog, outbound))]
async fn run_receive_loop(
    mut manager: ManagerHandle,
    push_tx: broadcast::Sender<DaemonPush>,
    author_cache: AuthorCache,
    backlog: Backlog,
    outbound: OutboundCache,
) -> anyhow::Result<()> {
    // Snapshot our own ACI used to compute `mentioned` on inbound
    // group messages (BodyRange::MentionAci{,Binary} matching this
    // uuid = someone @-mentioned us). The ACI is set at registration
    // and never changes thereafter.
    let own_aci: Uuid = manager.registration_data().service_ids.aci().into();
    let own_aci_hex_no_dashes: String = own_aci.simple().to_string();

    let stream = manager
        .receive_messages()
        .await
        .map_err(|e| anyhow::anyhow!("receive_messages: {e}"))?;
    pin_mut!(stream);

    // In-flight attachment downloads. One future per announced
    // attachment; completes with the chat/message_id/attachment_id/
    // mime bundle so the result push can be assembled. Downloads run
    // concurrently with the receive stream via tokio::select! below.
    let mut downloads: FuturesUnordered<LocalBoxFuture<'static, AttachmentDownload>> =
        FuturesUnordered::new();

    // Last time we cleared the session with a contact because a
    // DecryptionErrorMessage named it, keyed by their ACI. One reset per
    // contact per cooldown: after a reset, errors for messages sent before
    // it can still arrive, and must not tear down the fresh session the
    // next send has already established.
    let mut decryption_error_resets: HashMap<Uuid, Instant> = HashMap::new();

    loop {
        tokio::select! {
            received = stream.next() => {
                let Some(received) = received else {
                    tracing::info!("signal receive stream ended");
                    break;
                };
                match received {
            Received::Content(content) => {
                let ContentBody::DataMessage(dm) = &content.body else { continue };
                let sender = content.metadata.sender.raw_uuid().to_string();
                // Sender's send-timestamp, NOT server_timestamp. Signal
                // receipts (Delivery/Read/Viewed) correlate against the
                // sender's local timestamp; using server_timestamp here
                // produced receipts the sender's client silently dropped
                // because they didn't match any outbound message id.
                // Reactions use the same key, so flipping both for free.
                let ts_ms = content.metadata.client_timestamp.timestamp_millis().max(0) as u64;

                // Reaction: a DataMessage whose `reaction` field is
                // populated is NOT a normal inbound text — it's an
                // emoji-add or emoji-remove on a previous message.
                // Emit Push::Reaction and skip the Inbound path
                // entirely so downstream consumers don't have to
                // filter "is this a reaction masquerading as text?".
                if let Some(reaction) = &dm.reaction {
                    // Our own reactions come back on the receive stream as
                    // sync messages from our account. In the chat they are
                    // already visible as ours, so rendering them here would
                    // show a reaction nobody in this chat made; skip, and say
                    // so in the log rather than dropping it silently.
                    if content.metadata.sender.raw_uuid() == own_aci {
                        tracing::info!(
                            sender = %sender,
                            target = ?reaction.target_sent_timestamp,
                            own_aci = %own_aci,
                            "signal receive_loop: own reaction echoed back by the sync stream; skipped"
                        );
                        continue;
                    }
                    // The same chat id the inbound path below derives: the
                    // group's hex master key for a group, the sender's ACI
                    // for a DM. With the sender ACI in every case a group
                    // reaction landed under a chat the agent has no window
                    // for, and its target was looked up in the wrong chat.
                    let chat = inbound_chat_id(dm.group_v2.as_ref(), &sender);
                    let target = reaction
                        .target_sent_timestamp
                        .map(|t| t.to_string())
                        .unwrap_or_default();
                    let emoji = reaction.emoji.clone().unwrap_or_default();
                    let remove = reaction.remove.unwrap_or(false);
                    let push = ChatPush::Reaction {
                        chat,
                        sender,
                        target,
                        emoji,
                        remove,
                        pub_ts_ms: ts_ms,
                    };
                    let _ = push_tx.send(DaemonPush::Chat(push));
                    continue;
                }

                // Delete: a DataMessage whose `delete` field is populated is
                // the author retracting an earlier message; it carries no
                // text. Emitting `ChatPush::Deleted` lets the agent drop a
                // reply it has not sent yet, and keeps an empty-bodied delete
                // from landing in history as a phantom inbound.
                if let Some(delete) = &dm.delete {
                    let Some(target_ts) = delete.target_sent_timestamp else {
                        tracing::warn!(
                            sender = %sender,
                            "signal receive_loop: delete without a target timestamp; ignored"
                        );
                        continue;
                    };
                    // Our own deletions echo back on the sync stream: the chat
                    // already shows the message gone and nobody waits for us.
                    if content.metadata.sender.raw_uuid() == own_aci {
                        tracing::info!(
                            target = target_ts,
                            "signal receive_loop: own delete echoed back by the sync stream; skipped"
                        );
                        continue;
                    }
                    let chat = inbound_chat_id(dm.group_v2.as_ref(), &sender);
                    tracing::info!(
                        chat = %chat,
                        sender = %sender,
                        target = target_ts,
                        "signal receive_loop: emitting ChatPush::Deleted"
                    );
                    let _ = push_tx.send(DaemonPush::Chat(ChatPush::Deleted {
                        chat,
                        target: target_ts.to_string(),
                    }));
                    continue;
                }

                // Poll create: a DataMessage whose `poll_create` is populated
                // is a poll, not a message with text. The agent has no poll
                // card of its own, so the poll is rendered as readable text
                // (question, numbered options, and the trailing line naming
                // the poll id to vote on) and sent down the normal Inbound
                // path. That keeps history, paging and the turn trigger the
                // same as any other inbound, and an @-mention inside the
                // question still marks the message `mentioned`.
                if let Some(poll) = &dm.poll_create {
                    // Our own polls come back on the sync stream, created
                    // from another of our devices; skip them like own
                    // reactions and deletes so a poll is not announced twice
                    // and never triggers a turn on ourselves.
                    if content.metadata.sender.raw_uuid() == own_aci {
                        tracing::info!(
                            sender = %sender,
                            question = ?poll.question,
                            own_aci = %own_aci,
                            "signal receive_loop: own poll create echoed back by the sync stream; skipped"
                        );
                        continue;
                    }
                    let chat = inbound_chat_id(dm.group_v2.as_ref(), &sender);
                    let question = poll.question.clone().unwrap_or_default();
                    let options = poll.options.clone();
                    // Signal defaults allow_multiple to true when the field
                    // is absent (a single-choice poll sets it false).
                    let allow_multiple = poll.allow_multiple.unwrap_or(true);
                    let text = poll_create_text(&question, &options, ts_ms, allow_multiple);
                    let message_id = ts_ms.to_string();
                    let mentioned = if dm.group_v2.is_some() {
                        body_mentions_us(dm, &own_aci, &own_aci_hex_no_dashes)
                    } else {
                        // DM: implicit mention, same as a plain DM.
                        true
                    };
                    // Stash the poll's author so a later VotePoll from the
                    // caller can resolve target_author without it having to
                    // remember who created the poll.
                    author_cache
                        .borrow_mut()
                        .put((chat.clone(), message_id.clone()), sender.clone());
                    let sender_name =
                        sender_display_name(&manager, &content.metadata.sender, dm.profile_key.as_deref())
                            .await;
                    let push = ChatPush::Inbound {
                        chat: chat.clone(),
                        sender: sender.clone(),
                        sender_name,
                        text,
                        attachments: Vec::new(),
                        reply_to: None,
                        pub_ts_ms: ts_ms,
                        message_id: message_id.clone(),
                        mentioned,
                        mentions: Vec::new(),
                        from_me: false,
                        backlog: false,
                    };
                    // Recorded before the broadcast so a client connecting
                    // mid-emit still sees the poll on replay.
                    backlog_record(&backlog, &push);
                    tracing::info!(
                        chat = %chat,
                        sender = %sender,
                        message_id = %message_id,
                        mentioned,
                        "signal receive_loop: poll create rendered as ChatPush::Inbound"
                    );
                    let _ = push_tx.send(DaemonPush::Chat(push));
                    continue;
                }

                // Poll vote: a DataMessage whose `poll_vote` is populated is
                // a vote (or change, or clear) on an earlier poll. It is
                // context, never a turn: emit ChatPush::PollVote and skip the
                // Inbound path so a vote does not land in history as an
                // empty-bodied message. An empty `option_indexes` is a cleared
                // vote, and the agent reads it as such.
                if let Some(vote) = &dm.poll_vote {
                    if content.metadata.sender.raw_uuid() == own_aci {
                        tracing::info!(
                            sender = %sender,
                            target = ?vote.target_sent_timestamp,
                            own_aci = %own_aci,
                            "signal receive_loop: own poll vote echoed back by the sync stream; skipped"
                        );
                        continue;
                    }
                    let chat = inbound_chat_id(dm.group_v2.as_ref(), &sender);
                    let target = vote.target_sent_timestamp.unwrap_or_default().to_string();
                    let options = vote.option_indexes.clone();
                    tracing::info!(
                        chat = %chat,
                        sender = %sender,
                        target = %target,
                        options = ?options,
                        "signal receive_loop: emitting ChatPush::PollVote"
                    );
                    let _ = push_tx.send(DaemonPush::Chat(ChatPush::PollVote {
                        chat,
                        sender,
                        target,
                        options,
                        pub_ts_ms: ts_ms,
                    }));
                    continue;
                }

                // Poll terminate: a DataMessage whose `poll_terminate` is
                // populated ends a poll. Nothing to push yet (the agent only
                // needs the log line), but it must not fall through to the
                // text path and land in history as a phantom empty inbound.
                if let Some(terminate) = &dm.poll_terminate {
                    if content.metadata.sender.raw_uuid() == own_aci {
                        tracing::info!(
                            sender = %sender,
                            target = ?terminate.target_sent_timestamp,
                            own_aci = %own_aci,
                            "signal receive_loop: own poll terminate echoed back by the sync stream; skipped"
                        );
                        continue;
                    }
                    let chat = inbound_chat_id(dm.group_v2.as_ref(), &sender);
                    tracing::info!(
                        chat = %chat,
                        sender = %sender,
                        target = ?terminate.target_sent_timestamp,
                        "signal receive_loop: poll terminated"
                    );
                    continue;
                }

                let text = dm.body.clone().unwrap_or_default();
                let message_id = ts_ms.to_string();

                // Chat id first (shared with the reaction arm), then the
                // mentioned flag + decide-whether-to-emit, splitting on
                // DM vs group. The agent-side sink ingests ALL forwarded
                // ChatPush::Inbound events into history unconditionally,
                // and gates backend dispatch on `mentioned` (groups) /
                // UUID-shape (DMs).
                let chat = inbound_chat_id(dm.group_v2.as_ref(), &sender);
                let mentioned = if let Some(gv2) = &dm.group_v2 {
                    let revision = gv2.revision.unwrap_or_default();
                    use presage::libsignal_service::proto::body_range;
                    // mention is "any body_range whose associated_value
                    // carries OUR aci, either as a dashed-UUID string or
                    // as 16 raw bytes". Both carriers are valid; modern
                    // clients prefer binary.
                    let mut mentioned = false;
                    let ranges: Vec<String> = dm
                        .body_ranges
                        .iter()
                        .map(|br| {
                            let start = br.start.unwrap_or_default();
                            let length = br.length.unwrap_or_default();
                            let kind = match &br.associated_value {
                                Some(body_range::AssociatedValue::MentionAci(aci)) => {
                                    if aci.eq_ignore_ascii_case(&own_aci.to_string()) {
                                        mentioned = true;
                                    }
                                    format!("mention_aci={aci}")
                                }
                                Some(body_range::AssociatedValue::MentionAciBinary(bytes)) => {
                                    let hex: String =
                                        bytes.iter().map(|b| format!("{b:02x}")).collect();
                                    if hex.eq_ignore_ascii_case(&own_aci_hex_no_dashes) {
                                        mentioned = true;
                                    }
                                    format!("mention_aci_bin={hex}")
                                }
                                Some(body_range::AssociatedValue::Style(s)) => {
                                    let name = body_range::Style::try_from(*s)
                                        .map(|st| st.as_str_name().to_string())
                                        .unwrap_or_else(|_| format!("style={s}"));
                                    format!("style={name}")
                                }
                                None => "unknown".to_string(),
                            };
                            format!("[start={start} length={length} {kind}]")
                        })
                        .collect();
                    tracing::info!(
                        group_master_key = %chat,
                        revision,
                        sender = %sender,
                        message_id = %message_id,
                        mentioned,
                        body = %text,
                        body_ranges = ?ranges,
                        "signal receive_loop: GROUP message forwarded (backend gates on `mentioned`)"
                    );
                    mentioned
                } else {
                    // DM: implicit mention; the account is the sole
                    // recipient. Downstream treats DMs as always-eval.
                    true
                };

                // Stash (chat, message_id) → sender_aci so a future
                // SendReaction on this message can populate the
                // target_author field without the caller having to
                // remember it.
                author_cache
                    .borrow_mut()
                    .put((chat.clone(), message_id.clone()), sender.clone());
                // Build AttachmentRef metadata list from the inbound
                // DataMessage.attachments, and push one download future
                // per attachment into the `downloads` FuturesUnordered.
                // The downloads run concurrently with the receive stream;
                // when they finish they fire ChatPush::AttachmentDownloaded.
                let mut attachments: Vec<messaging_protocol::AttachmentRef> =
                    Vec::with_capacity(dm.attachments.len());
                for (idx, ap) in dm.attachments.iter().enumerate() {
                    let voice_note = ap.flags.unwrap_or(0) & 0x01 != 0; // VOICE_MESSAGE flag
                    let mime = ap
                        .content_type
                        .clone()
                        .unwrap_or_else(|| "application/octet-stream".to_string());
                    let attachment_id = format!("{}:{}", message_id, idx);
                    attachments.push(messaging_protocol::AttachmentRef {
                        attachment_id: attachment_id.clone(),
                        mime: mime.clone(),
                        filename: ap.file_name.clone(),
                        size: ap.size.map(|s| s as u64),
                        voice_note,
                    });
                    let mgr = manager.clone();
                    let pointer = ap.clone();
                    let chat_c = chat.clone();
                    let message_id_c = message_id.clone();
                    let fut: LocalBoxFuture<'static, AttachmentDownload> = async move {
                        let result = mgr.get_attachment(&pointer).await;
                        AttachmentDownload {
                            chat: chat_c,
                            message_id: message_id_c,
                            attachment_id,
                            mime,
                            result: result.map_err(|e| e.to_string()),
                        }
                    }
                    .boxed_local();
                    downloads.push(fut);
                }
                // Signal quote: when the inbound is a reply to a prior
                // message, `dm.quote` carries the quoted message's
                // timestamp (which is Signal's wire-form message id).
                // Stringify to match ChatPush::Inbound.reply_to shape
                // (per messaging_protocol docs: timestamp millis as
                // String for signal).
                let reply_to = dm.quote.as_ref().and_then(|q| q.id).map(|id| id.to_string());
                // Look up the sender's profile name from the local
                // presage contacts cache (no network). Only populated
                // after a Signal contact-sync; empty for senders we
                // haven't synced yet (e.g. first-contact strangers),
                // which the agent-side `contacts` table already
                // tolerates (ingest_push only fills when non-empty).
                let sender_name =
                    sender_display_name(&manager, &content.metadata.sender, dm.profile_key.as_deref())
                        .await;
                // Mention spans. Signal leaves a single U+FFFC placeholder in
                // `body` per mention and describes it in `body_ranges`
                // (UTF-16 offsets); hand the agent char-offset spans keyed by
                // ACI so it can resolve the placeholder.
                let mentions = signal_mentions(&text, &dm.body_ranges, &own_aci);
                let push = ChatPush::Inbound {
                    chat: chat.clone(),
                    sender: sender.clone(),
                    sender_name,
                    text,
                    attachments,
                    reply_to,
                    pub_ts_ms: ts_ms,
                    message_id: message_id.clone(),
                    mentioned,
                    mentions,
                    from_me: false,
                    backlog: false,
                };
                // Keep it for clients that are not connected right now
                // (agent restart): they get it replayed on connect instead
                // of never hearing about it. Recorded before the broadcast
                // so a client connecting mid-emit still sees it on replay.
                backlog_record(&backlog, &push);
                tracing::info!(
                    chat = %chat,
                    sender = %sender,
                    message_id = %message_id,
                    mentioned,
                    "signal receive_loop: emitting ChatPush::Inbound"
                );
                let _ = push_tx.send(DaemonPush::Chat(push));
            }
            Received::DecryptionError(err) => {
                // Someone (one of their devices) could not decrypt a
                // message we sent, and their client sent a
                // DecryptionErrorMessage back naming it: our stored
                // session with that contact is out of step. Drop it so the
                // next send builds a fresh session from a prekey bundle
                // instead of failing every send to that device, and then
                // send the named message again on that fresh session, so it
                // is not just lost. Signal Desktop stopped decrypting our
                // group sends this way on 2026-12-28 because nothing ever
                // reset the session or re-sent the failed message.
                let sender_service_id = err.sender;
                let sender_aci = sender_service_id.raw_uuid();
                let now = Instant::now();
                let due = decryption_error_resets
                    .get(&sender_aci)
                    .map(|last| now.duration_since(*last) >= DECRYPTION_ERROR_RESET_COOLDOWN)
                    .unwrap_or(true);
                if !due {
                    tracing::info!(
                        sender = %sender_aci,
                        message_id = ?err.timestamp,
                        "signal receive_loop: DecryptionErrorMessage within the reset cooldown; session left as is"
                    );
                } else {
                    match manager.clear_sessions(&sender_service_id).await {
                        Ok(()) => {
                            decryption_error_resets.insert(sender_aci, now);
                            tracing::warn!(
                                sender = %sender_aci,
                                message_id = ?err.timestamp,
                                "signal receive_loop: peer reported a decryption error; cleared the session so the next send re-establishes it"
                            );
                        }
                        Err(e) => tracing::warn!(
                            error = %e,
                            sender = %sender_aci,
                            "signal receive_loop: peer reported a decryption error; clearing the session failed"
                        ),
                    }
                }
                // A DecryptionErrorMessage names the timestamp of the
                // message that failed to decrypt; send that message again.
                // A sealed-sender failure (timestamp None) is an envelope
                // we could not open at all, not a report about one of ours,
                // so there is nothing to resend for it.
                if let Some(ts_ms) = err.timestamp {
                    resend_named_message(manager.clone(), &outbound, sender_aci, ts_ms).await;
                }
            }
            Received::QueueEmpty => tracing::info!("signal: queue sync complete"),
                }
            }
            Some(dl) = downloads.next(), if !downloads.is_empty() => {
                let AttachmentDownload { chat, message_id, attachment_id, mime, result } = dl;
                let push_result = match result {
                    Ok(bytes) => {
                        tracing::info!(
                            chat = %chat,
                            message_id = %message_id,
                            attachment_id = %attachment_id,
                            size = bytes.len(),
                            "signal: attachment download OK"
                        );
                        messaging_protocol::AttachmentResult::Ok {
                            data: messaging_protocol::AttachmentData::Bytes { bytes },
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            chat = %chat,
                            message_id = %message_id,
                            attachment_id = %attachment_id,
                            error = %e,
                            "signal: attachment download failed"
                        );
                        messaging_protocol::AttachmentResult::Err { error: e }
                    }
                };
                let push = ChatPush::AttachmentDownloaded {
                    chat,
                    message_id,
                    attachment_id,
                    mime,
                    result: push_result,
                };
                let _ = push_tx.send(DaemonPush::Chat(push));
            }
            else => break,
        }
    }
    Ok(())
}

/// One attachment-download future's completion payload.
struct AttachmentDownload {
    chat: String,
    message_id: String,
    attachment_id: String,
    mime: String,
    result: Result<Vec<u8>, String>,
}

async fn handle_client(
    sock: UnixStream,
    state: StateHandle,
    push_tx: broadcast::Sender<DaemonPush>,
    author_cache: AuthorCache,
    poll_counts: PollVoteCounts,
    backlog: Backlog,
    outbound: OutboundCache,
    queue: messaging_queue::SendQueue,
) -> anyhow::Result<()> {
    let (read_half, mut write_half) = sock.into_split();

    // Fan pushes to this client. Use a tokio::sync::mpsc so both the
    // request-handler side and the push-forwarder side can enqueue
    // writes without contending on the socket half.
    let (write_tx, mut write_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    let mut push_rx = push_tx.subscribe();

    // Catch a reconnecting client up. Everything the daemon received while
    // no client was subscribed went into the broadcast channel and was
    // dropped, which is the agent-restart hole. Replay the backlog first,
    // flagged `backlog: true`, before the live forwarder starts, so the
    // wire stays oldest-first. A push landing between `subscribe` and the
    // snapshot can arrive twice; the consumer dedups per (chat,
    // message_id) on history ingest.
    let replay = backlog_snapshot(&backlog);
    if !replay.is_empty() {
        tracing::info!(count = replay.len(), "signal: replaying backlog to new client");
    }
    for push in replay {
        let reply = Reply {
            id: 0,
            ok: None,
            error: None,
            result: None,
            chat_push: Some(push),
            connection_push: None,
        };
        match messaging_protocol::encode_frame(&reply) {
            Ok(bytes) => {
                if write_tx.send(bytes).is_err() {
                    break;
                }
            }
            Err(e) => tracing::warn!(error = %e, "signal: backlog frame not encodable"),
        }
    }

    let push_forwarder_tx = write_tx.clone();
    tokio::task::spawn_local(async move {
        while let Ok(push) = push_rx.recv().await {
            let (chat_push, connection_push) = match push {
                DaemonPush::Chat(c) => (Some(c), None),
                DaemonPush::Connection(c) => (None, Some(c)),
            };
            let reply = Reply {
                id: 0,
                ok: None,
                error: None,
                result: None,
                chat_push,
                connection_push,
            };
            let bytes = match messaging_protocol::encode_frame(&reply) {
                Ok(b) => b,
                Err(_) => continue,
            };
            if push_forwarder_tx.send(bytes).is_err() {
                break;
            }
        }
    });

    // Socket writer — the one place `write_half` lives.
    tokio::task::spawn_local(async move {
        while let Some(bytes) = write_rx.recv().await {
            if write_half.write_all(&bytes).await.is_err() {
                break;
            }
        }
    });

    let mut read_half = read_half;
    loop {
        let Envelope { id, payload } = match messaging_protocol::read_frame::<Envelope, _>(&mut read_half).await {
            Ok(Some(env)) => env,
            Ok(None) => break,
            Err(e) => {
                // A bad or oversize frame leaves the stream desynchronised:
                // say why, then drop the connection.
                let reply = Reply {
                    id: 0,
                    ok: Some(false),
                    error: Some(format!("parse: {e}")),
                    result: None,
                    chat_push: None,
                    connection_push: None,
                };
                if let Ok(bytes) = messaging_protocol::encode_frame(&reply) {
                    let _ = write_tx.send(bytes);
                }
                break;
            }
        };
        // One task per request: a send that is slow or stuck (an upload, a
        // dropped websocket being retried) must not hold up the requests
        // behind it, or they all time out on the client. Replies carry the
        // request id, so they may go out in any order.
        let (state, push_tx, author_cache, poll_counts, write_tx, backlog, outbound, queue) = (
            state.clone(),
            push_tx.clone(),
            author_cache.clone(),
            poll_counts.clone(),
            write_tx.clone(),
            backlog.clone(),
            outbound.clone(),
            queue.clone(),
        );
        tokio::task::spawn_local(async move {
            let mut reply =
                dispatch(payload, state, push_tx, author_cache, poll_counts, backlog, outbound, queue)
                    .await;
            reply.id = id;
            match messaging_protocol::encode_frame(&reply) {
                Ok(bytes) => {
                    let _ = write_tx.send(bytes);
                }
                Err(e) => tracing::warn!(error = %e, id, "signal: reply not encodable"),
            }
        });
    }
    Ok(())
}

async fn dispatch(
    req: Request,
    state: StateHandle,
    push_tx: broadcast::Sender<DaemonPush>,
    author_cache: AuthorCache,
    poll_counts: PollVoteCounts,
    backlog: Backlog,
    outbound: OutboundCache,
    queue: messaging_queue::SendQueue,
) -> Reply {
    match req {
        Request::Ping => reply_ok(serde_json::json!({
            "pong": true,
            "backend": "signal",
            "protocol": messaging_protocol::PROTOCOL_VERSION,
            "link": match &*state.borrow() {
                RegState::Unregistered => "unlinked",
                RegState::PendingConfirmation(_) => "linking",
                RegState::Registered(_) => "linked",
            },
            // Account ACI once registered; the client shows it next to "Linked".
            "aci": match &*state.borrow() {
                RegState::Registered(m) => Some(m.registration_data().service_ids.aci().service_id_string()),
                _ => None,
            },
        })),
        Request::SendText { chat, text, mention_spans, tokens, reply_to, .. } => match current_manager(&state) {
            Some(mgr) => {
                let text = messaging_protocol::TokenUsage::append_to(tokens, text);
                let cache = author_cache.clone();
                let outbound = outbound.clone();
                let key = chat.clone();
                queue
                    .send(&key, move || {
                        let (mgr, chat, text, mention_spans, reply_to, cache, outbound) = (
                            mgr.clone(),
                            chat.clone(),
                            text.clone(),
                            mention_spans.clone(),
                            reply_to.clone(),
                            cache.clone(),
                            outbound.clone(),
                        );
                        async move {
                            send_text_impl(mgr, chat, text, mention_spans, reply_to, &cache, &outbound).await
                        }
                    })
                    .await
            }
            None => reply_err("send_text: signal manager not registered"),
        },
        Request::Register { identity, ext } => dispatch_register(state, identity, ext).await,
        Request::RegisterConfirm { code, ext } => {
            dispatch_register_confirm(state, code, ext, push_tx, author_cache, backlog, outbound)
                .await
        }
        Request::SendReaction {
            chat,
            target,
            target_author,
            emoji,
            remove,
        } => match current_manager(&state) {
            Some(mgr) => {
                // If caller didn't supply target_author, consult the
                // inbound-message cache. Miss falls through to the
                // "must supply target_author" error inside the impl.
                let resolved_author = target_author.or_else(|| {
                    author_cache
                        .borrow_mut()
                        .get(&(chat.clone(), target.clone()))
                        .cloned()
                });
                let key = chat.clone();
                queue
                    .send(&key, move || {
                        let (mgr, chat, target, resolved_author, emoji) = (
                            mgr.clone(),
                            chat.clone(),
                            target.clone(),
                            resolved_author.clone(),
                            emoji.clone(),
                        );
                        async move {
                            send_reaction_impl(mgr, chat, target, resolved_author, emoji, remove).await
                        }
                    })
                    .await
            }
            None => reply_err("send_reaction: signal manager not registered"),
        },
        Request::SendReceipt {
            chat,
            kind,
            targets,
        } => match current_manager(&state) {
            Some(mgr) => send_receipt_impl(mgr, author_cache, chat, kind, targets).await,
            None => reply_err("send_receipt: signal manager not registered"),
        },
        Request::SendMedia { chat, text, attachments, reply_to, .. } => match current_manager(&state) {
            Some(mgr) => {
                let cache = author_cache.clone();
                let outbound = outbound.clone();
                let key = chat.clone();
                queue
                    .send(&key, move || {
                        let (mgr, chat, text, attachments, reply_to, cache, outbound) = (
                            mgr.clone(),
                            chat.clone(),
                            text.clone(),
                            attachments.clone(),
                            reply_to.clone(),
                            cache.clone(),
                            outbound.clone(),
                        );
                        async move {
                            send_media_impl(mgr, chat, text, attachments, reply_to, &cache, &outbound).await
                        }
                    })
                    .await
            }
            None => reply_err("send_media: signal manager not registered"),
        },
        Request::EditText { .. } => reply_err("edit_text: presage wiring pending"),
        Request::Delete { .. } => reply_err("delete: presage wiring pending"),
        Request::ListGroups => match current_manager(&state) {
            Some(mgr) => list_groups_impl(mgr).await,
            None => reply_err("list_groups: signal manager not registered"),
        },
        Request::CreateGroup { .. } => reply_err("create_group: presage wiring pending"),
        Request::JoinGroup { .. } => reply_err("join_group: presage wiring pending"),
        Request::QuitGroup { .. } => reply_err("quit_group: presage wiring pending"),
        Request::SignalLink { device_name } => {
            dispatch_signal_link(state, device_name, push_tx, author_cache, backlog, outbound).await
        }
        Request::LookupUsername { username } => match current_manager(&state) {
            Some(mgr) => lookup_username_impl(mgr, username).await,
            None => reply_err("lookup_username: signal manager not registered"),
        },
        Request::SetProfile {
            given_name,
            family_name,
            about,
            emoji,
            avatar,
        } => match current_manager(&state) {
            Some(mgr) => {
                set_profile_impl(mgr, given_name, family_name, about, emoji, avatar).await
            }
            None => reply_err("set_profile: signal manager not registered"),
        },
        Request::GetProfile => match current_manager(&state) {
            Some(mgr) => get_profile_impl(mgr).await,
            None => reply_err("get_profile: signal manager not registered"),
        },
        Request::ListUsers => reply_err("list_users: this backend has no user directory"),
        Request::SubmitCaptcha { token, captcha } => match current_manager(&state) {
            Some(mgr) => submit_captcha_impl(mgr, token, captcha).await,
            None => reply_err("submit_captcha: signal manager not registered"),
        },
        Request::CreatePoll { chat, question, options, allow_multiple } => match current_manager(&state) {
            Some(mgr) => {
                let outbound = outbound.clone();
                let key = chat.clone();
                queue
                    .send(&key, move || {
                        let (mgr, chat, question, options, outbound) = (
                            mgr.clone(),
                            chat.clone(),
                            question.clone(),
                            options.clone(),
                            outbound.clone(),
                        );
                        async move {
                            create_poll_impl(mgr, chat, question, options, allow_multiple, &outbound)
                                .await
                        }
                    })
                    .await
            }
            None => reply_err("create_poll: signal manager not registered"),
        },
        Request::VotePoll { chat, target, target_author, options, vote_count } => {
            match current_manager(&state) {
                Some(mgr) => {
                    // The poll is keyed on its author's ACI, the same shape
                    // SendReaction uses. A caller that does not name the
                    // author gets it from the inbound cache (filled when the
                    // poll create arrived); a DM falls back to the chat ACI
                    // inside the impl.
                    let resolved_author = target_author.or_else(|| {
                        author_cache
                            .borrow_mut()
                            .get(&(chat.clone(), target.clone()))
                            .cloned()
                    });
                    let counts = poll_counts.clone();
                    let outbound = outbound.clone();
                    let key = chat.clone();
                    queue
                        .send(&key, move || {
                            let (mgr, chat, target, resolved_author, options, counts, outbound) = (
                                mgr.clone(),
                                chat.clone(),
                                target.clone(),
                                resolved_author.clone(),
                                options.clone(),
                                counts.clone(),
                                outbound.clone(),
                            );
                            async move {
                                vote_poll_impl(
                                    mgr,
                                    chat,
                                    target,
                                    resolved_author,
                                    options,
                                    vote_count,
                                    &counts,
                                    &outbound,
                                )
                                .await
                            }
                        })
                        .await
                }
                None => reply_err("vote_poll: signal manager not registered"),
            }
        }
        Request::TerminatePoll { chat, target, target_author } => {
            // Signal's PollTerminate names the poll by its timestamp only, so
            // no target_author is needed (the field stays on the request for
            // backends that key differently).
            let _ = target_author;
            match current_manager(&state) {
                Some(mgr) => {
                    let outbound = outbound.clone();
                    let key = chat.clone();
                    queue
                        .send(&key, move || {
                            let (mgr, chat, target, outbound) = (
                                mgr.clone(),
                                chat.clone(),
                                target.clone(),
                                outbound.clone(),
                            );
                            async move {
                                terminate_poll_impl(mgr, chat, target, &outbound).await
                            }
                        })
                        .await
                }
                None => reply_err("terminate_poll: signal manager not registered"),
            }
        }
    }
}

/// `Request::SubmitCaptcha`: hand the server the proof a person just produced,
/// `PUT /v1/challenge`. The challenge page prints `signalcaptcha://…`; Signal
/// Desktop posts the bare response behind the scheme, presage passes the string
/// through untouched — so the bare spelling goes first and, if the server
/// refuses it, the one with the scheme before the error is returned.
async fn submit_captcha_impl(mgr: ManagerHandle, token: String, captcha: String) -> Reply {
    let token = token.trim().to_string();
    let given = captcha.trim().to_string();
    if token.is_empty() {
        return reply_err(
            "submit_captcha: empty challenge token (the id in \"required using token …\")",
        );
    }
    if given.is_empty() {
        return reply_err("submit_captcha: empty captcha");
    }
    let bare = given
        .strip_prefix("signalcaptcha://")
        .unwrap_or(&given)
        .to_string();
    let with_scheme = if given.starts_with("signalcaptcha://") {
        given.clone()
    } else {
        format!("signalcaptcha://{bare}")
    };
    let mut last = String::new();
    let mut attempts = 0u8;
    for candidate in [bare, with_scheme] {
        attempts += 1;
        match mgr.submit_recaptcha_challenge(&token, &candidate).await {
            Ok(()) => {
                return reply_ok(serde_json::json!({
                    "submitted": true,
                    "challenge": token,
                    "attempts": attempts,
                }));
            }
            Err(e) => last = e.to_string(),
        }
    }
    reply_err(format!(
        "submit_captcha: the server refused the response (tried it with and without the \
         signalcaptcha:// scheme): {last}"
    ))
}


/// The profile name of `aci`, from its profile key. presage caches the
/// profile after the first fetch; a fetch that hangs or fails gives `None`.
async fn profile_name(
    mgr: &mut ManagerHandle,
    aci: impl Into<presage::libsignal_service::protocol::Aci>,
    key: ProfileKey,
) -> Option<String> {
    let fetch = mgr.retrieve_profile_by_uuid(aci, key);
    let profile = tokio::time::timeout(std::time::Duration::from_secs(6), fetch).await.ok()?.ok()?;
    let name = profile.name?.to_string();
    let name = name.trim();
    (!name.is_empty()).then(|| name.to_string())
}

/// `Request::ListGroups`: the groups in presage's local cache. `chat` is
/// the hex master key (what `send_data_message` accepts), `members` are
/// member ACIs, and `member_names` comes from synced contacts.
async fn list_groups_impl(mgr: ManagerHandle) -> Reply {
    use presage::store::ContentsStore;
    let mut mgr = mgr;
    let groups = match mgr.store().groups().await {
        Ok(g) => g,
        Err(e) => return reply_err(format!("list_groups: {e}")),
    };
    let mut out = Vec::new();
    for item in groups {
        let (key, group) = match item {
            Ok(x) => x,
            Err(e) => return reply_err(format!("list_groups: {e}")),
        };
        let mut members = Vec::with_capacity(group.members.len());
        let mut member_names = std::collections::BTreeMap::new();
        for m in &group.members {
            let id = m.aci.service_id_string();
            let contact = mgr.store().contact_by_id(&m.aci.into()).await;
            if let Ok(Some(c)) = contact
                && !c.name.trim().is_empty()
            {
                member_names.insert(id.clone(), c.name);
            } else if let Some(n) = profile_name(&mut mgr, m.aci, m.profile_key).await {
                // Not a synced contact: the group state carries every member's
                // profile key, which unlocks the name on their profile.
                member_names.insert(id.clone(), n);
            }
            members.push(id);
        }
        out.push(messaging_protocol::Group {
            chat: key.iter().map(|b| format!("{b:02x}")).collect(),
            name: group.title.clone(),
            members,
            member_names,
        });
    }
    reply_ok(serde_json::json!({ "groups": out }))
}

/// Resolve a Signal username ("handle.NNNN") via presage's
/// `look_up_username` websocket op. On success the result is
/// `{"aci": "<uuid>"}`; a well-formed-but-unregistered username
/// returns `{"found": false}` (ok=true, no error). Protocol-level
/// errors (invalid username format, websocket failure, etc.) go to
/// `reply_err`.
async fn lookup_username_impl(mgr: ManagerHandle, username: String) -> Reply {
    let mut m = mgr;
    match m.lookup_username(&username).await {
        Ok(Some(aci)) => reply_ok(serde_json::json!({ "aci": aci.service_id_string() })),
        Ok(None) => reply_ok(serde_json::json!({ "found": false })),
        Err(e) => reply_err(format!("lookup_username: {e}")),
    }
}

/// Read-before-write: pull the current profile from presage's local
/// store, compare to the requested state, and only issue
/// `update_profile` if at least one field would change. A supplied avatar
/// counts as changed when its SHA-256 differs from the one recorded after
/// the last successful upload (presage only exposes the avatar's CDN path,
/// which can't be compared). Reply carries `{"changed": true|false}` so
/// the caller can log the no-op case.
/// `Request::GetProfile`: the account's own profile as the Signal servers
/// have it.
async fn get_profile_impl(mgr: ManagerHandle) -> Reply {
    let mut m = mgr;
    let p = match m.retrieve_profile().await {
        Ok(p) => p,
        Err(e) => return reply_err(format!("get_profile: retrieve_profile: {e}")),
    };
    let (given, family) = match &p.name {
        Some(n) => (Some(n.given_name.clone()), n.family_name.clone()),
        None => (None, None),
    };
    reply_ok(serde_json::json!({
        "given_name": given,
        "family_name": family,
        "about": p.about,
        "emoji": p.about_emoji,
        "has_avatar": p.avatar.is_some(),
    }))
}

async fn set_profile_impl(
    mgr: ManagerHandle,
    given_name: String,
    family_name: Option<String>,
    about: Option<String>,
    emoji: Option<String>,
    avatar: Option<messaging_protocol::Attachment>,
) -> Reply {
    use presage::libsignal_service::profile_name::ProfileName;
    use sha2::{Digest, Sha256};
    let mut m = mgr;

    let current = match m.retrieve_profile().await {
        Ok(p) => p,
        Err(e) => return reply_err(format!("set_profile: retrieve_profile: {e}")),
    };

    let (cur_given, cur_family) = match &current.name {
        Some(n) => (n.given_name.clone(), n.family_name.clone()),
        None => (String::new(), None),
    };
    let cur_about = current.about.clone();
    let cur_emoji = current.about_emoji.clone();
    // Treat Some("") and None as the same empty-state so an operator who
    // omits a field in config matches a prior clear-via-empty-string.
    let norm = |s: &Option<String>| s.as_deref().filter(|v| !v.is_empty()).map(str::to_string);
    let cur_fam = norm(&cur_family);
    let want_fam = norm(&family_name);
    let cur_abt = norm(&cur_about);
    let want_abt = norm(&about);
    let cur_emj = norm(&cur_emoji);
    let want_emj = norm(&emoji);

    let avatar = match avatar {
        Some(a) => match a.read().await {
            Ok(bytes) if bytes.is_empty() => None,
            Ok(bytes) => Some(bytes),
            Err(e) => return reply_err(format!("set_profile: avatar: {e}")),
        },
        None => None,
    };
    let hash_path = store_path().with_extension("avatar.sha256");
    let avatar_hash = avatar.as_ref().map(|b| {
        Sha256::digest(b).iter().map(|x| format!("{x:02x}")).collect::<String>()
    });
    let avatar_changed = match &avatar_hash {
        Some(h) => std::fs::read_to_string(&hash_path).map(|s| s.trim() != h).unwrap_or(true),
        None => false,
    };

    if cur_given == given_name
        && cur_fam == want_fam
        && cur_abt == want_abt
        && cur_emj == want_emj
        && !avatar_changed
    {
        return reply_ok(serde_json::json!({ "changed": false }));
    }

    let profile_name = ProfileName {
        given_name,
        family_name,
    };
    let result = match avatar.filter(|_| avatar_changed) {
        Some(bytes) => m.update_profile_with_avatar(profile_name, about, emoji, bytes).await,
        None => m.update_profile(profile_name, about, emoji).await,
    };
    match result {
        Ok(()) => {
            if let (true, Some(h)) = (avatar_changed, avatar_hash) {
                if let Err(e) = std::fs::write(&hash_path, h) {
                    tracing::warn!(error = %e, path = %hash_path.display(), "could not record avatar hash; avatar will be re-uploaded next start");
                }
            }
            reply_ok(serde_json::json!({ "changed": true }))
        }
        Err(e) => reply_err(format!("set_profile: update_profile: {e}")),
    }
}

/// Non-consuming peek at the Registered manager, if we're in that
/// state. Every op that speaks to Signal goes through this.
fn current_manager(state: &StateHandle) -> Option<ManagerHandle> {
    match &*state.borrow() {
        RegState::Registered(m) => Some(m.clone()),
        _ => None,
    }
}

async fn dispatch_register(state: StateHandle, identity: String, ext: RegisterExt) -> Reply {
    // Only proceed from Unregistered. PendingConfirmation and
    // Registered are terminal until the daemon restarts / re-registers
    // with `force`.
    match &*state.borrow() {
        RegState::PendingConfirmation(_) => {
            return reply_err(
                "register: pending confirmation exists; call register_confirm with the SMS/call code, or restart daemon to reset",
            );
        }
        RegState::Registered(_) => {
            return reply_err(
                "register: already registered; set ext.force=true to clear and re-register",
            );
        }
        RegState::Unregistered => {}
    }

    let RegisterExt::Signal(SignalRegisterExt {
        captcha,
        voice_call,
        force,
    }) = ext
    else {
        return reply_err(
            "register: expected RegisterExt::Signal; other backends' ext are not for this daemon",
        );
    };

    let phone = match PhoneNumber::from_str(&identity) {
        Ok(p) => p,
        Err(e) => return reply_err(format!("identity must be E.164: {e}")),
    };
    let store = match open_store().await {
        Ok(s) => s,
        Err(e) => return reply_err(e),
    };
    let manager = Manager::register(
        store,
        RegistrationOptions {
            signal_servers: SignalServers::Production,
            phone_number: phone,
            use_voice_call: voice_call,
            captcha: captcha.as_deref(),
            force,
        },
    )
    .await;
    match manager {
        Ok(m) => {
            *state.borrow_mut() = RegState::PendingConfirmation(m);
            reply_ok(serde_json::json!({ "phase": "verify_code" }))
        }
        Err(e) => reply_err(format!("register: {e}")),
    }
}

/// Phase 2: `Request::SignalLink`. Starts presage's secondary-device
/// link flow. Returns the provisioning URL synchronously in
/// `result.provisioning_url` so the client can render it as a QR;
/// then spawns a background task that drives the link to completion
/// and emits `Push::SignalLinkCompleted` or `Push::SignalLinkFailed`
/// on the broadcast channel.
///
/// State preconditions mirror `dispatch_register`: must be in
/// `Unregistered`. The daemon doesn't take `force` here (clearing an
/// existing registration before linking is a separate op or a daemon
/// restart with the store wiped).
///
async fn dispatch_signal_link(
    state: StateHandle,
    device_name: Option<String>,
    push_tx: broadcast::Sender<DaemonPush>,
    author_cache: AuthorCache,
    backlog: Backlog,
    outbound: OutboundCache,
) -> Reply {
    match &*state.borrow() {
        RegState::PendingConfirmation(_) => {
            return reply_err(
                "link: a pending primary-registration confirmation exists; cancel it or restart the daemon before linking",
            );
        }
        RegState::Registered(_) => {
            return reply_err(
                "link: already registered; wipe the store and restart the daemon to re-link",
            );
        }
        RegState::Unregistered => {}
    }

    let store = match open_store().await {
        Ok(s) => s,
        Err(e) => return reply_err(e),
    };
    let device_name = device_name.unwrap_or_else(|| "synthline".to_string());

    // presage hands the provisioning URL out through a oneshot while the link
    // future keeps waiting for the primary device to accept it, so the future
    // runs on its own task and this call only waits for the URL.
    let (url_tx, url_rx) = futures::channel::oneshot::channel();
    let link_fut = Manager::link_secondary_device(store, SignalServers::Production, device_name, url_tx);
    tokio::task::spawn_local(async move {
        match link_fut.await {
            Ok(registered) => {
                let data = registered.registration_data();
                let aci = data.service_ids.aci.to_string();
                let pni = Some(data.service_ids.pni.to_string());
                *state.borrow_mut() = RegState::Registered(registered.clone());
                let (recv_tx, recv_cache) = (push_tx.clone(), author_cache.clone());
                let recv_backlog = backlog.clone();
                let recv_outbound = outbound.clone();
                tokio::task::spawn_local(async move {
                    if let Err(e) = run_receive_loop(registered, recv_tx, recv_cache, recv_backlog, recv_outbound).await {
                        tracing::warn!(error = %e, "receive loop exited");
                    }
                });
                tracing::info!(%aci, "signal: linked as secondary device");
                let _ = push_tx.send(DaemonPush::Connection(ConnectionPush::SignalLinkCompleted { aci, pni }));
            }
            Err(e) => {
                tracing::warn!(error = %e, "signal: link failed");
                let _ = push_tx.send(DaemonPush::Connection(ConnectionPush::SignalLinkFailed { error: e.to_string() }));
            }
        }
    });
    match url_rx.await {
        Ok(url) => reply_ok(serde_json::json!({ "provisioning_url": url.to_string() })),
        Err(_) => reply_err("link: presage failed before it produced a provisioning URL (see the daemon log)"),
    }
}

async fn dispatch_register_confirm(
    state: StateHandle,
    code: String,
    ext: RegisterConfirmExt,
    push_tx: broadcast::Sender<DaemonPush>,
    author_cache: AuthorCache,
    backlog: Backlog,
    outbound: OutboundCache,
) -> Reply {
    let RegisterConfirmExt::Signal(_) = ext else {
        return reply_err(
            "register_confirm: expected RegisterConfirmExt::Signal; other backends' ext are not for this daemon",
        );
    };

    // Take ownership of the pending manager. `confirm_verification_code`
    // consumes `self`, so we can't hold a RefCell borrow across it;
    // swap the state to Unregistered while we work and only install
    // the Registered manager on success.
    let pending = {
        let mut g = state.borrow_mut();
        match std::mem::replace(&mut *g, RegState::Unregistered) {
            RegState::PendingConfirmation(m) => m,
            other => {
                *g = other;
                return reply_err("register_confirm: no pending registration");
            }
        }
    };
    let registered = match pending.confirm_verification_code(&code).await {
        Ok(m) => m,
        Err(e) => return reply_err(format!("confirm: {e}")),
    };
    let data = registered.registration_data();
    let aci = data.service_ids.aci.to_string();
    let pni = data.service_ids.pni.to_string();
    *state.borrow_mut() = RegState::Registered(registered.clone());
    let recv_handle = registered;
    let recv_tx = push_tx.clone();
    let recv_cache = author_cache.clone();
    let recv_backlog = backlog.clone();
    let recv_outbound = outbound.clone();
    tokio::task::spawn_local(async move {
        if let Err(e) = run_receive_loop(recv_handle, recv_tx, recv_cache, recv_backlog, recv_outbound).await {
            tracing::warn!(error = %e, "receive loop exited");
        }
    });
    reply_ok(serde_json::json!({ "aci": aci, "pni": pni }))
}

async fn send_reaction_impl(
    mut manager: ManagerHandle,
    chat: String,
    target: String,
    target_author: Option<String>,
    emoji: String,
    remove: bool,
) -> Reply {
    // Reaction protobuf keys by author-ACI + timestamp, not by chat.
    // For DMs the sender = chat so falling back to `chat` is right.
    // For groups `chat` is the group master key (64 hex), so the
    // author must come from the caller or the inbound cache; there
    // is no sound fallback.
    let group_key = parse_group_master_key(&chat);
    let author_str = match (&target_author, &group_key) {
        (Some(a), _) => a.as_str(),
        (None, None) => chat.as_str(),
        (None, Some(_)) => {
            return reply_err(
                "send_reaction: target_author required for group messages not seen since daemon start",
            );
        }
    };
    let author_uuid = match Uuid::parse_str(author_str) {
        Ok(u) => u,
        Err(e) => return reply_err(format!("target_author must be an ACI UUID: {e}")),
    };
    let target_ts: u64 = match target.parse() {
        Ok(t) => t,
        Err(e) => return reply_err(format!("target must be a message timestamp (u64): {e}")),
    };
    let recipient_uuid = if group_key.is_some() {
        None
    } else {
        match Uuid::parse_str(&chat) {
            Ok(u) => Some(u),
            Err(e) => {
                return reply_err(format!(
                    "chat must be a dashed-UUID (DM) or 64-char hex (group master key): {e}"
                ));
            }
        }
    };
    let ts_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);

    use presage::libsignal_service::proto::data_message::Reaction;
    let mut dm = DataMessage {
        timestamp: Some(ts_ms),
        reaction: Some(Reaction {
            emoji: Some(emoji),
            remove: Some(remove),
            target_author_aci: Some(author_uuid.to_string()),
            target_sent_timestamp: Some(target_ts),
            ..Default::default()
        }),
        ..Default::default()
    };
    let result = match (group_key, recipient_uuid) {
        (Some(master_key), _) => {
            dm.group_v2 = Some(presage::libsignal_service::content::GroupContextV2 {
                master_key: Some(master_key.to_vec()),
                revision: Some(0),
                ..Default::default()
            });
            manager
                .send_message_to_group(&master_key, dm, ts_ms)
                .await
                .map_err(|e| format!("send_message_to_group: {e}"))
        }
        (None, Some(uuid)) => manager
            .send_message(ServiceId::Aci(uuid.into()), dm, ts_ms)
            .await
            .map_err(|e| e.to_string()),
        (None, None) => unreachable!("recipient resolved above"),
    };
    match result {
        Ok(_) => reply_ok(serde_json::json!({ "message_id": ts_ms.to_string() })),
        Err(e) => reply_err(e),
    }
}

/// Signal's own poll limits (signal-cli's `SendPollCreateCommand` checks the
/// same): the question is required and at most 200 characters, a poll has 2
/// to 10 options and each option is non-empty and at most 100 characters. The
/// receiving clients enforce these too, so a poll outside them is refused here
/// rather than sent and silently dropped at the other end.
const POLL_QUESTION_MAX_CHARS: usize = 200;
const POLL_OPTION_MAX_CHARS: usize = 100;
const POLL_OPTIONS_MIN: usize = 2;
const POLL_OPTIONS_MAX: usize = 10;

/// Check a poll create against Signal's limits. Returns the user-facing error
/// text on the first problem found.
fn validate_poll(question: &str, options: &[String]) -> Result<(), String> {
    if question.trim().is_empty() {
        return Err("create_poll: question must not be blank".to_string());
    }
    if question.trim().chars().count() > POLL_QUESTION_MAX_CHARS {
        return Err(format!(
            "create_poll: question is {} characters; Signal allows at most {POLL_QUESTION_MAX_CHARS}",
            question.trim().chars().count()
        ));
    }
    if options.len() < POLL_OPTIONS_MIN || options.len() > POLL_OPTIONS_MAX {
        return Err(format!(
            "create_poll: {} options; Signal allows {POLL_OPTIONS_MIN} to {POLL_OPTIONS_MAX}",
            options.len()
        ));
    }
    for (i, opt) in options.iter().enumerate() {
        if opt.trim().is_empty() {
            return Err(format!("create_poll: option {} is empty", i + 1));
        }
        if opt.trim().chars().count() > POLL_OPTION_MAX_CHARS {
            return Err(format!(
                "create_poll: option {} is {} characters; Signal allows at most {POLL_OPTION_MAX_CHARS}",
                i + 1,
                opt.trim().chars().count()
            ));
        }
    }
    Ok(())
}

/// `Request::CreatePoll`: a poll is a DataMessage with `poll_create` set and
/// no body. The reply carries the sent timestamp, which is the poll's message
/// id: the string a later VotePoll/TerminatePoll names as `target`.
async fn create_poll_impl(
    manager: ManagerHandle,
    chat: String,
    question: String,
    options: Vec<String>,
    allow_multiple: bool,
    outbound: &OutboundCache,
) -> Reply {
    if let Err(e) = validate_poll(&question, &options) {
        return reply_err(e);
    }
    use presage::libsignal_service::proto::data_message::PollCreate;
    let dm = DataMessage {
        poll_create: Some(PollCreate {
            question: Some(question.trim().to_string()),
            allow_multiple: Some(allow_multiple),
            options: options.iter().map(|o| o.trim().to_string()).collect(),
        }),
        ..Default::default()
    };
    send_data_message(manager, chat, dm, outbound).await
}

/// The largest 0-based option index a vote may name: Signal polls have at
/// most ten options, so the indexes run 0 to 9.
const POLL_MAX_OPTION_INDEX: u32 = 9;

/// Check and dedupe vote option indexes. 0-based, each at most 9, duplicates
/// dropped (a repeated index is the same answer twice), and an empty list is
/// valid: it clears the voter's vote.
fn poll_vote_indexes(options: Vec<u32>) -> Result<Vec<u32>, String> {
    let mut out: Vec<u32> = Vec::with_capacity(options.len());
    for idx in options {
        if idx > POLL_MAX_OPTION_INDEX {
            return Err(format!(
                "vote_poll: option index {idx} is out of range (a Signal poll has at most {} options, indexed 0 to {POLL_MAX_OPTION_INDEX})",
                POLL_MAX_OPTION_INDEX + 1
            ));
        }
        if !out.contains(&idx) {
            out.push(idx);
        }
    }
    Ok(out)
}

/// The next vote sequence number for a poll, given what the counter holds.
/// Starts at 1 for a poll nobody has voted on yet.
fn next_vote_count(counts: &PollVoteCounts, key: &(String, String)) -> u32 {
    counts.borrow().peek(key).copied().unwrap_or(0) + 1
}

/// `Request::VotePoll`: a DataMessage with `poll_vote` set and no body.
/// `target` is the poll's message id (its sender timestamp millis). Signal's
/// PollVote keys a poll by its author's ACI plus that timestamp, the same
/// shape SendReaction uses: in a DM the author is the chat, in a group it
/// comes from the caller or the inbound cache.
async fn vote_poll_impl(
    manager: ManagerHandle,
    chat: String,
    target: String,
    target_author: Option<String>,
    options: Vec<u32>,
    vote_count: Option<u32>,
    counts: &PollVoteCounts,
    outbound: &OutboundCache,
) -> Reply {
    let group_key = parse_group_master_key(&chat);
    let author_str = match (&target_author, &group_key) {
        (Some(a), _) => a.as_str(),
        (None, None) => chat.as_str(),
        (None, Some(_)) => {
            return reply_err(
                "vote_poll: target_author required for group polls not seen since daemon start",
            );
        }
    };
    let author_uuid = match Uuid::parse_str(author_str) {
        Ok(u) => u,
        Err(e) => return reply_err(format!("vote_poll: target_author must be an ACI UUID: {e}")),
    };
    let target_ts: u64 = match target.parse() {
        Ok(t) => t,
        Err(e) => {
            return reply_err(format!("vote_poll: target must be a poll message timestamp (u64): {e}"));
        }
    };
    let indexes = match poll_vote_indexes(options) {
        Ok(i) => i,
        Err(e) => return reply_err(e),
    };
    let counter_key = (chat.clone(), target.clone());
    let next = next_vote_count(counts, &counter_key);
    // The caller may name the sequence number explicitly; otherwise it is
    // the counter's next value. Either way the counter records what was sent
    // so the following vote continues from it.
    let count = vote_count.unwrap_or(next);
    use presage::libsignal_service::proto::data_message::PollVote;
    let dm = DataMessage {
        poll_vote: Some(PollVote {
            target_author_aci_binary: Some(author_uuid.as_bytes().to_vec()),
            target_sent_timestamp: Some(target_ts),
            option_indexes: indexes,
            vote_count: Some(count),
        }),
        ..Default::default()
    };
    let reply = send_data_message(manager, chat, dm, outbound).await;
    // Only a vote that actually went out advances the counter: a refused
    // or failed send did not consume a sequence number.
    if reply.ok == Some(true) {
        counts.borrow_mut().put(counter_key, count);
    }
    reply
}

/// `Request::TerminatePoll`: a DataMessage with `poll_terminate` set and no
/// body, naming the poll only by its timestamp. No author is needed.
async fn terminate_poll_impl(
    manager: ManagerHandle,
    chat: String,
    target: String,
    outbound: &OutboundCache,
) -> Reply {
    let target_ts: u64 = match target.parse() {
        Ok(t) => t,
        Err(e) => {
            return reply_err(format!(
                "terminate_poll: target must be a poll message timestamp (u64): {e}"
            ));
        }
    };
    use presage::libsignal_service::proto::data_message::PollTerminate;
    let dm = DataMessage {
        poll_terminate: Some(PollTerminate {
            target_sent_timestamp: Some(target_ts),
        }),
        ..Default::default()
    };
    send_data_message(manager, chat, dm, outbound).await
}

/// Decode a 64-char hex group id into the 32-byte group master key.
fn parse_group_master_key(chat: &str) -> Option<[u8; 32]> {
    if chat.len() != 64 || !chat.is_ascii() {
        return None;
    }
    let mut key = [0u8; 32];
    for (i, b) in key.iter_mut().enumerate() {
        *b = u8::from_str_radix(&chat[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(key)
}

/// Send a ReceiptMessage (DELIVERY / READ / VIEWED) for one or more
/// previously-received messages. Signal receipts go to the author of
/// each message: in a DM that is `chat`; in a group (`chat` = 64-hex
/// master key) each target's author is looked up in the inbound cache
/// and one receipt is sent per author. Targets not in the cache are
/// reported as an error after the resolvable ones were sent.
async fn send_receipt_impl(
    mut manager: ManagerHandle,
    author_cache: AuthorCache,
    chat: String,
    kind: ReceiptKind,
    targets: Vec<String>,
) -> Reply {
    if targets.is_empty() {
        return reply_err("send_receipt: targets must be non-empty");
    }
    let mut timestamps = Vec::with_capacity(targets.len());
    for t in &targets {
        match t.parse::<u64>() {
            Ok(v) => timestamps.push((t.clone(), v)),
            Err(e) => return reply_err(format!("target {t:?} is not a signal timestamp: {e}")),
        }
    }
    // Group timestamps by recipient ACI.
    let mut by_recipient: Vec<(Uuid, Vec<u64>)> = Vec::new();
    let mut unresolved: Vec<String> = Vec::new();
    if parse_group_master_key(&chat).is_some() {
        for (t, ts) in &timestamps {
            let author = author_cache
                .borrow_mut()
                .get(&(chat.clone(), t.clone()))
                .and_then(|a| Uuid::parse_str(a).ok());
            match author {
                Some(u) => match by_recipient.iter_mut().find(|(r, _)| *r == u) {
                    Some((_, v)) => v.push(*ts),
                    None => by_recipient.push((u, vec![*ts])),
                },
                None => unresolved.push(t.clone()),
            }
        }
    } else {
        let uuid = match Uuid::parse_str(&chat) {
            Ok(u) => u,
            Err(e) => {
                return reply_err(format!(
                    "chat must be a dashed-UUID (DM) or 64-char hex (group master key): {e}"
                ));
            }
        };
        by_recipient.push((uuid, timestamps.iter().map(|(_, ts)| *ts).collect()));
    }
    let r#type = match kind {
        ReceiptKind::Delivery => receipt_message::Type::Delivery as i32,
        ReceiptKind::Read => receipt_message::Type::Read as i32,
        ReceiptKind::Viewed => receipt_message::Type::Viewed as i32,
    };
    let kind_tag = match kind {
        ReceiptKind::Delivery => "delivery",
        ReceiptKind::Read => "read",
        ReceiptKind::Viewed => "viewed",
    };
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut errors: Vec<String> = Vec::new();
    for (uuid, ts) in by_recipient {
        let timestamps_log = format!("{ts:?}");
        let rm = ReceiptMessage {
            r#type: Some(r#type),
            timestamp: ts,
        };
        match manager
            .send_message(
                ServiceId::Aci(uuid.into()),
                ContentBody::ReceiptMessage(rm),
                now_ms,
            )
            .await
        {
            Ok(_) => tracing::info!(
                recipient = %uuid,
                kind = kind_tag,
                timestamps = %timestamps_log,
                "signal receipt sent"
            ),
            Err(e) => errors.push(format!("{uuid}: {e}")),
        }
    }
    if !unresolved.is_empty() {
        errors.push(format!(
            "author unknown (not seen since daemon start) for targets {unresolved:?}"
        ));
    }
    if errors.is_empty() {
        reply_ok(serde_json::json!({ "sent_at_ms": now_ms }))
    } else {
        reply_err(errors.join("; "))
    }
}

/// Outbound body + body ranges. A mention whose id is an ACI keeps its
/// U+FFFC placeholder and gets a `mention_aci` range (UTF-16 offsets, as
/// Signal measures them); anything else degrades to plain `@id` text so a
/// hallucinated id can't produce a broken range.
fn signal_body(
    text: String,
    spans: &[messaging_protocol::Mention],
) -> (String, Vec<presage::libsignal_service::proto::BodyRange>) {
    use messaging_protocol::{char_to_utf16_offset, resolve_placeholders, Slot};
    use presage::libsignal_service::proto::{body_range::AssociatedValue, BodyRange};

    if spans.is_empty() {
        return (text, Vec::new());
    }
    let (body, kept) = resolve_placeholders(&text, spans, |m| match Uuid::parse_str(&m.id) {
        Ok(_) => Slot::Keep,
        Err(_) => Slot::Text(format!("@{}", m.id)),
    });
    let ranges = kept
        .iter()
        .filter_map(|m| {
            let aci = Uuid::parse_str(&m.id).ok()?;
            Some(BodyRange {
                start: Some(char_to_utf16_offset(&body, m.start) as u32),
                length: Some(1),
                associated_value: Some(AssociatedValue::MentionAci(aci.to_string())),
            })
        })
        .collect();
    (body, ranges)
}

/// Longest message body a Signal receiver accepts.
const SIGNAL_MAX_BODY_BYTES: usize = 2048;

async fn send_text_impl(
    manager: ManagerHandle,
    chat: String,
    text: String,
    mention_spans: Vec<messaging_protocol::Mention>,
    reply_to: Option<String>,
    author_cache: &AuthorCache,
    outbound: &OutboundCache,
) -> Reply {
    let (text, body_ranges) = signal_body(text, &mention_spans);
    // Receivers drop a body over 2048 bytes (signal-cli: "Body exceeds 2048
    // bytes!") while the send itself succeeds, so refuse it here, loudly.
    if text.len() > SIGNAL_MAX_BODY_BYTES {
        return reply_err(format!(
            "send_text: body is {} bytes; Signal receivers drop bodies over {SIGNAL_MAX_BODY_BYTES} bytes, split the message",
            text.len()
        ));
    }
    let quote = signal_quote(reply_to.as_deref(), &chat, author_cache);
    let quoted = quote.is_some();
    let dm = DataMessage {
        body: Some(text),
        body_ranges,
        quote,
        ..Default::default()
    };
    let mut reply = send_data_message(manager, chat, dm, outbound).await;
    if reply.ok == Some(true)
        && let Some(result) = reply.result.as_mut()
        && let Some(obj) = result.as_object_mut()
    {
        obj.insert("quoted".to_string(), serde_json::Value::Bool(quoted));
    }
    reply
}

/// The `Quote` that makes an outgoing message a reply to `reply_to`, or `None`
/// when there is nothing to quote.
///
/// Signal identifies a quoted message by its timestamp (the wire-form id this
/// daemon hands out) and its author's ACI. The author comes from the inbound
/// cache, which is filled by the receive loop and stores the own ACI for a
/// message sent from this account. A target the cache does not know is sent
/// without a quote rather than failing the send (or, in a DM, guessing the peer
/// and attributing one of our own messages to them); the caller reports that.
fn signal_quote(
    reply_to: Option<&str>,
    chat: &str,
    author_cache: &AuthorCache,
) -> Option<presage::libsignal_service::proto::data_message::Quote> {
    use presage::libsignal_service::proto::data_message::Quote;
    let id: u64 = reply_to?.trim().parse().ok()?;
    let author = author_cache
        .borrow_mut()
        .get(&(chat.to_string(), id.to_string()))
        .cloned()?;
    Some(Quote {
        id: Some(id),
        author_aci: Some(author),
        // The quoted text is not kept: Signal clients fill the bubble from
        // their own copy of the message, and an empty one is what a client
        // that has it sends.
        text: None,
        ..Default::default()
    })
}

/// `Request::SendMedia`: read each attachment's file, upload it, and send one
/// message carrying all the pointers (and the caption as the body).
async fn send_media_impl(
    manager: ManagerHandle,
    chat: String,
    text: String,
    attachments: Vec<messaging_protocol::Attachment>,
    reply_to: Option<String>,
    author_cache: &AuthorCache,
    outbound: &OutboundCache,
) -> Reply {
    use presage::libsignal_service::sender::AttachmentSpec;

    if attachments.is_empty() {
        return reply_err("send_media: no attachments");
    }
    let mut files = Vec::with_capacity(attachments.len());
    for a in attachments {
        let (mime, filename, voice_note) = (a.mime.clone(), a.filename.clone(), a.voice_note);
        let data = match a.read().await {
            Ok(d) => d,
            Err(e) => return reply_err(format!("send_media: attachment: {e}")),
        };
        files.push((mime, filename, voice_note, data));
    }
    // Each file goes out as its own message, so a long list becomes a flood:
    // past two files, send one zip instead (voice notes stay as they are).
    if files.len() > 2 && !files.iter().any(|f| f.2) {
        match zip_attachments(&files) {
            Ok(zipped) => {
                files = vec![("application/zip".into(), Some("attachments.zip".into()), false, zipped)];
            }
            Err(e) => return reply_err(format!("send_media: zip: {e}")),
        }
    }
    let mut uploads = Vec::with_capacity(files.len());
    for (mime, filename, voice_note, data) in files {
        let mime = wire_mime(&mime, &data);
        // Signal draws an attachment by its content type; the dimensions are
        // how the receiving client reserves the right box for a picture.
        let (width, height) = match mime.starts_with("image/") {
            true => match image_size(&data) {
                Some((w, h)) => (Some(w), Some(h)),
                None => (None, None),
            },
            false => (None, None),
        };
        let spec = AttachmentSpec {
            content_type: mime,
            length: data.len(),
            file_name: filename,
            preview: None,
            // Marks the attachment with Signal's VOICE_MESSAGE flag.
            voice_note: Some(voice_note).filter(|v| *v),
            borderless: None,
            width,
            height,
            caption: None,
            blur_hash: None,
        };
        uploads.push((spec, data));
    }
    // One message per attachment: Signal Desktop refuses a message with
    // several files, so only one arrived. The caption rides on the first, and
    // so does the quote: a chat shows one, on the message that opens the send.
    let mut text = Some(text).filter(|t| !t.is_empty());
    let mut quote = signal_quote(reply_to.as_deref(), &chat, author_cache);
    let quoted = quote.is_some();
    let mut first_reply = None;
    for upload in uploads {
        let pointer = match manager.upload_attachments(vec![upload]).await {
            Ok(results) => match results.into_iter().next() {
                Some(Ok(p)) => p,
                Some(Err(e)) => return reply_err(format!("send_media: upload: {e}")),
                None => return reply_err("send_media: upload returned no pointer"),
            },
            Err(e) => return reply_err(format!("send_media: upload: {e}")),
        };
        let dm = DataMessage {
            body: text.take(),
            attachments: vec![pointer],
            quote: quote.take(),
            ..Default::default()
        };
        let reply = send_data_message(manager.clone(), chat.clone(), dm, outbound).await;
        if reply.ok != Some(true) {
            return reply;
        }
        first_reply.get_or_insert(reply);
    }
    match first_reply {
        Some(mut reply) => {
            if let Some(result) = reply.result.as_mut()
                && let Some(obj) = result.as_object_mut()
            {
                obj.insert("quoted".to_string(), serde_json::Value::Bool(quoted));
            }
            reply
        }
        None => reply_err("send_media: nothing sent"),
    }
}

/// The content type to put on the wire. An image that reaches us labelled
/// `application/octet-stream` (no extension, a temp file, a caller that did
/// not sniff) still is an image: Signal clients draw an attachment strictly
/// by its content type, so a wrong one turns a picture into a file card.
fn wire_mime(mime: &str, data: &[u8]) -> String {
    if !mime.is_empty() && mime != "application/octet-stream" {
        return mime.to_string();
    }
    match sniff_image(data) {
        Some(sniffed) => sniffed.to_string(),
        None if mime.is_empty() => "application/octet-stream".to_string(),
        None => mime.to_string(),
    }
}

/// Image type from the magic bytes, for the formats Signal renders inline.
fn sniff_image(data: &[u8]) -> Option<&'static str> {
    if data.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if data.starts_with(&[0xff, 0xd8, 0xff]) {
        Some("image/jpeg")
    } else if data.starts_with(b"GIF87a") || data.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if data.len() >= 12 && &data[0..4] == b"RIFF" && &data[8..12] == b"WEBP" {
        Some("image/webp")
    } else {
        None
    }
}

/// Pixel dimensions from an image header: what a Signal client uses to lay
/// the picture out before it has the bytes. `None` when we cannot tell.
fn image_size(data: &[u8]) -> Option<(u32, u32)> {
    let size = match sniff_image(data)? {
        "image/png" => png_size(data),
        "image/gif" => gif_size(data),
        "image/jpeg" => jpeg_size(data),
        "image/webp" => webp_size(data),
        _ => None,
    };
    size.filter(|(w, h)| *w > 0 && *h > 0)
}

fn png_size(data: &[u8]) -> Option<(u32, u32)> {
    if data.len() < 24 || &data[12..16] != b"IHDR" {
        return None;
    }
    let w = u32::from_be_bytes([data[16], data[17], data[18], data[19]]);
    let h = u32::from_be_bytes([data[20], data[21], data[22], data[23]]);
    Some((w, h))
}

fn gif_size(data: &[u8]) -> Option<(u32, u32)> {
    if data.len() < 10 {
        return None;
    }
    let w = u16::from_le_bytes([data[6], data[7]]) as u32;
    let h = u16::from_le_bytes([data[8], data[9]]) as u32;
    Some((w, h))
}

/// Walk the JPEG markers to the first start-of-frame, which carries the size.
fn jpeg_size(data: &[u8]) -> Option<(u32, u32)> {
    let mut i = 2; // past SOI
    while i + 8 < data.len() {
        if data[i] != 0xff {
            i += 1;
            continue;
        }
        let marker = data[i + 1];
        // Standalone markers and fill bytes carry no length.
        if marker == 0xff {
            i += 1;
            continue;
        }
        if marker == 0xd8 || marker == 0x01 || (0xd0..=0xd7).contains(&marker) {
            i += 2;
            continue;
        }
        if marker == 0xd9 || marker == 0xda {
            return None; // end of image / scan started without a frame header
        }
        let len = u16::from_be_bytes([data[i + 2], data[i + 3]]) as usize;
        let is_sof = (0xc0..=0xcf).contains(&marker) && !matches!(marker, 0xc4 | 0xc8 | 0xcc);
        if is_sof {
            let h = u16::from_be_bytes([data[i + 5], data[i + 6]]) as u32;
            let w = u16::from_be_bytes([data[i + 7], data[i + 8]]) as u32;
            return Some((w, h));
        }
        if len < 2 {
            return None;
        }
        i += 2 + len;
    }
    None
}

fn webp_size(data: &[u8]) -> Option<(u32, u32)> {
    if data.len() < 30 {
        return None;
    }
    match &data[12..16] {
        // Lossy: frame tag, then the 0x9d 0x01 0x2a start code, then 14-bit sizes.
        b"VP8 " => {
            if data[23..26] != [0x9d, 0x01, 0x2a] {
                return None;
            }
            let w = u16::from_le_bytes([data[26], data[27]]) & 0x3fff;
            let h = u16::from_le_bytes([data[28], data[29]]) & 0x3fff;
            Some((w as u32, h as u32))
        }
        // Lossless: 0x2f signature, then 14 bits each, both minus one.
        b"VP8L" => {
            if data[20] != 0x2f {
                return None;
            }
            let bits = u32::from_le_bytes([data[21], data[22], data[23], data[24]]);
            Some(((bits & 0x3fff) + 1, ((bits >> 14) & 0x3fff) + 1))
        }
        // Extended: 24-bit canvas size, both minus one.
        b"VP8X" => {
            let w = 1 + u32::from_le_bytes([data[24], data[25], data[26], 0]);
            let h = 1 + u32::from_le_bytes([data[27], data[28], data[29], 0]);
            Some((w, h))
        }
        _ => None,
    }
}

/// Pack `files` into one zip, numbering entries whose names collide.
fn zip_attachments(files: &[(String, Option<String>, bool, Vec<u8>)]) -> Result<Vec<u8>, String> {
    use std::io::Write;
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let opts = zip::write::SimpleFileOptions::default();
    let mut used = std::collections::HashSet::new();
    for (i, (_, name, _, data)) in files.iter().enumerate() {
        let base = name.as_deref().filter(|n| !n.is_empty()).unwrap_or("file");
        let name = if used.insert(base.to_string()) { base.to_string() } else { format!("{i}-{base}") };
        zip.start_file(name, opts).map_err(|e| e.to_string())?;
        zip.write_all(data).map_err(|e| e.to_string())?;
    }
    Ok(zip.finish().map_err(|e| e.to_string())?.into_inner())
}

/// A send that hit a dropped websocket ("Websocket closing ...") is sent again
/// once the receive loop has reconnected (it backs off 1-2 s first). Same
/// timestamp, so recipients that already got it drop the duplicate. `true`
/// = wait is over, try again; at most two retries.
async fn retry_after_ws_drop(error: &str, attempt: &mut u32) -> bool {
    if !error.to_ascii_lowercase().contains("websocket closing") || *attempt >= 2 {
        return false;
    }
    *attempt += 1;
    let wait = 3 * u64::from(*attempt);
    tracing::warn!(error, attempt = *attempt, wait_s = wait, "signal send hit a dropped websocket; retrying");
    tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
    true
}

/// The message a peer's DecryptionErrorMessage named: send it again on the
/// session just cleared, with its original timestamp (receivers dedupe on
/// sender and timestamp, so devices that already have the message ignore
/// the second copy and the device that failed decrypts the re-encrypted
/// one). At most `MAX_DECRYPTION_ERROR_RESENDS` times per message.
async fn resend_named_message(
    manager: ManagerHandle,
    outbound: &OutboundCache,
    sender_aci: Uuid,
    ts_ms: u64,
) {
    let now = Instant::now();
    let entry = {
        let mut cache = outbound.borrow_mut();
        cache.retain(|e| now.duration_since(e.sent_at) < OUTBOUND_CACHE_AGE);
        let Some(idx) = cache.iter().position(|e| e.ts_ms == ts_ms) else {
            tracing::info!(
                sender = %sender_aci,
                message_id = ts_ms,
                "signal receive_loop: decryption error names a message that is not in the outbound cache; nothing to resend"
            );
            return;
        };
        if cache[idx].resends >= MAX_DECRYPTION_ERROR_RESENDS {
            tracing::warn!(
                sender = %sender_aci,
                message_id = ts_ms,
                resends = cache[idx].resends,
                "signal receive_loop: decryption error for a message already sent again the most times; not resending"
            );
            return;
        }
        cache[idx].resends += 1;
        cache[idx].clone()
    };
    tracing::warn!(
        sender = %sender_aci,
        chat = %entry.chat,
        message_id = entry.ts_ms,
        resends = entry.resends,
        "signal receive_loop: sending the message again with the same timestamp after the peer's decryption error"
    );
    let reply = resend_outbound(manager, &entry).await;
    if reply.ok == Some(true) {
        tracing::info!(
            chat = %entry.chat,
            message_id = entry.ts_ms,
            resends = entry.resends,
            "signal receive_loop: message sent again after the decryption error"
        );
    } else {
        tracing::warn!(
            chat = %entry.chat,
            message_id = entry.ts_ms,
            resends = entry.resends,
            error = ?reply.error,
            "signal receive_loop: sending the message again after the decryption error failed"
        );
    }
}

/// Deliver a remembered outbound message a second time, as it went out:
/// same chat, same DataMessage (timestamp and, for a group, `group_v2`
/// already set) and the same send timestamp.
async fn resend_outbound(mut manager: ManagerHandle, entry: &OutboundSend) -> Reply {
    if let Ok(uuid) = Uuid::parse_str(&entry.chat) {
        match manager.send_message(ServiceId::Aci(uuid.into()), entry.dm.clone(), entry.ts_ms).await {
            Ok(_) => reply_ok(serde_json::json!({ "message_id": entry.ts_ms.to_string() })),
            Err(e) => reply_err(e.to_string()),
        }
    } else if let Some(master_key) = parse_group_master_key(&entry.chat) {
        match manager.send_message_to_group(&master_key, entry.dm.clone(), entry.ts_ms).await {
            Ok(_) => reply_ok(serde_json::json!({ "message_id": entry.ts_ms.to_string() })),
            Err(e) => reply_err(format!("send_message_to_group: {e}")),
        }
    } else {
        reply_err(format!(
            "chat must be a dashed-UUID (DM) or 64-char hex (group master key); got {} chars",
            entry.chat.len()
        ))
    }
}

/// Deliver `dm` to a DM (dashed-UUID chat) or a group (64-hex master key).
/// Sets the timestamp, and for groups the `group_v2` context, and records
/// the message in `outbound` so the receive loop can send it again if a
/// peer reports it could not decrypt it.
async fn send_data_message(
    mut manager: ManagerHandle,
    chat: String,
    mut dm: DataMessage,
    outbound: &OutboundCache,
) -> Reply {
    let ts_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    dm.timestamp = Some(ts_ms);

    // chat is either a dashed-UUID (DM, 36 chars) or a 64-char hex
    // encoding of the group master key (32 raw bytes). Try UUID first;
    // on failure, try group-key shape.
    if let Ok(uuid) = Uuid::parse_str(&chat) {
        let mut attempt = 0;
        return loop {
            match manager.send_message(ServiceId::Aci(uuid.into()), dm.clone(), ts_ms).await {
                Ok(_) => {
                    tracing::info!(message_id = ts_ms, attempt, "signal: direct message sent");
                    outbound_record(
                        outbound,
                        OutboundSend {
                            ts_ms,
                            chat: chat.clone(),
                            dm: dm.clone(),
                            sent_at: Instant::now(),
                            resends: 0,
                        },
                    );
                    break reply_ok(serde_json::json!({ "message_id": ts_ms.to_string() }));
                }
                Err(e) if retry_after_ws_drop(&e.to_string(), &mut attempt).await => continue,
                Err(e) => break reply_err(e.to_string()),
            }
        };
    }

    // Group path: 64 hex chars → 32-byte master key.
    if chat.len() == 64 && chat.chars().all(|c| c.is_ascii_hexdigit()) {
        let mut master_key = [0u8; 32];
        for i in 0..32 {
            master_key[i] = match u8::from_str_radix(&chat[i * 2..i * 2 + 2], 16) {
                Ok(b) => b,
                Err(e) => return reply_err(format!("group master key hex decode: {e}")),
            };
        }
        dm.group_v2 = Some(presage::libsignal_service::content::GroupContextV2 {
            master_key: Some(master_key.to_vec()),
            revision: Some(0),
            ..Default::default()
        });
        let mut attempt = 0;
        return loop {
            match manager.send_message_to_group(&master_key, dm.clone(), ts_ms).await {
                Ok(_) => {
                    tracing::info!(message_id = ts_ms, attempt, "signal: group message sent");
                    outbound_record(
                        outbound,
                        OutboundSend {
                            ts_ms,
                            chat: chat.clone(),
                            dm: dm.clone(),
                            sent_at: Instant::now(),
                            resends: 0,
                        },
                    );
                    break reply_ok(serde_json::json!({ "message_id": ts_ms.to_string() }));
                }
                Err(e) if retry_after_ws_drop(&e.to_string(), &mut attempt).await => continue,
                Err(e) => {
                    tracing::warn!(message_id = ts_ms, attempt, error = %e, "signal: group send failed");
                    break reply_err(format!("send_message_to_group: {e}"));
                }
            }
        };
    }

    reply_err(format!(
        "chat must be a dashed-UUID (DM) or 64-char hex (group master key); got {} chars",
        chat.len()
    ))
}

fn reply_ok(result: serde_json::Value) -> Reply {
    Reply {
        id: 0,
        ok: Some(true),
        error: None,
        result: Some(result),
        chat_push: None,
        connection_push: None,
    }
}

#[cfg(test)]
mod quote_tests {
    use super::*;

    const DM: &str = "6f1d9a54-2b7c-4c1e-9a3f-1d2e3f4a5b6c";
    const GROUP: &str = "e0097f41edbd907adf281c49e44ac8e158c0a4d10158c9c70b105a0c9cf93d57";
    const AUTHOR: &str = "9a3f1d2e-3f4a-5b6c-6f1d-9a542b7c4c1e";

    fn cache() -> AuthorCache {
        new_author_cache()
    }

    #[test]
    fn a_known_message_is_quoted_with_its_author() {
        let c = cache();
        c.borrow_mut()
            .put((GROUP.to_string(), "1792000000001".into()), AUTHOR.into());
        let q = signal_quote(Some("1792000000001"), GROUP, &c).expect("a quote");
        assert_eq!(q.id, Some(1_792_000_000_001));
        assert_eq!(q.author_aci.as_deref(), Some(AUTHOR));
        // the receiving client draws the bubble from its own copy
        assert_eq!(q.text, None);
    }

    #[test]
    fn a_direct_message_quotes_its_cached_author() {
        let c = cache();
        c.borrow_mut()
            .put((DM.to_string(), "42".into()), AUTHOR.into());
        let q = signal_quote(Some("42"), DM, &c).expect("a quote");
        assert_eq!(q.id, Some(42));
        assert_eq!(q.author_aci.as_deref(), Some(AUTHOR));
    }

    #[test]
    fn a_direct_message_quotes_our_own_message_with_our_aci() {
        const OWN: &str = "11111111-2222-3333-4444-555555555555";
        let c = cache();
        c.borrow_mut()
            .put((DM.to_string(), "43".into()), OWN.into());
        let q = signal_quote(Some("43"), DM, &c).expect("a quote");
        assert_eq!(
            q.author_aci.as_deref(),
            Some(OWN),
            "our own message must not be attributed to the peer"
        );
    }

    #[test]
    fn an_unknown_direct_message_is_sent_without_a_quote() {
        let c = cache();
        assert!(signal_quote(Some("42"), DM, &c).is_none());
    }

    #[test]
    fn an_unknown_group_message_is_sent_without_a_quote() {
        let c = cache();
        assert!(signal_quote(Some("42"), GROUP, &c).is_none());
    }

    #[test]
    fn no_target_and_a_bad_target_quote_nothing() {
        let c = cache();
        assert!(signal_quote(None, DM, &c).is_none());
        assert!(signal_quote(Some(""), DM, &c).is_none());
        // a non-numeric id is not a Signal timestamp
        assert!(signal_quote(Some("abc"), DM, &c).is_none());
    }
}

#[cfg(test)]
mod poll_tests {
    use super::*;

    fn opts(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn a_poll_reads_as_question_indexed_options_and_a_trailer() {
        let text = poll_create_text(
            "Pizza tonight?",
            &opts(&["pepperoni", "margherita"]),
            1_792_000_000_000,
            true,
        );
        assert_eq!(
            text,
            "[Poll] Pizza tonight?\n(options are 0-based: vote by the index in brackets)\n\
             [0] pepperoni\n[1] margherita\n\
             (poll id: 1792000000000; allow_multiple: true)"
        );
    }

    #[test]
    fn a_single_choice_poll_says_so() {
        let text = poll_create_text("Day?", &opts(&["mon", "tue", "wed"]), 42, false);
        assert!(text.ends_with("\n(poll id: 42; allow_multiple: false)"));
        // ten options take their 0-based indexes 0 to 9
        let ten: Vec<String> = (1..=10).map(|n| format!("opt {n}")).collect();
        let text = poll_create_text("q", &ten, 7, true);
        assert!(text.contains("\n[9] opt 10\n(poll id: 7;"));
        assert!(text.contains("\n[0] opt 1\n"));
        assert!(text.starts_with("[Poll] q\n(options are 0-based: vote by the index in brackets)\n"));
    }

    #[test]
    fn poll_create_accepts_what_signal_accepts() {
        assert!(validate_poll("Which?", &opts(&["a", "b"])).is_ok());
        // the bounds themselves are allowed
        let long_q = "q".repeat(POLL_QUESTION_MAX_CHARS);
        let long_opt = "o".repeat(POLL_OPTION_MAX_CHARS);
        // 10 options, each at the limit
        let ten = vec![long_opt; POLL_OPTIONS_MAX];
        assert!(validate_poll(&long_q, &ten).is_ok());
        // characters, not bytes: 200 multi-byte chars still fit
        assert!(validate_poll(&"é".repeat(POLL_QUESTION_MAX_CHARS), &opts(&["a", "b"])).is_ok());
    }

    #[test]
    fn poll_create_refuses_what_signal_refuses() {
        assert!(validate_poll("   ", &opts(&["a", "b"])).is_err(), "blank question");
        assert!(
            validate_poll(&"q".repeat(POLL_QUESTION_MAX_CHARS + 1), &opts(&["a", "b"])).is_err(),
            "question past the limit"
        );
        assert!(validate_poll("q", &opts(&["only"])).is_err(), "fewer than 2 options");
        let eleven: Vec<String> = (0..11).map(|n| format!("opt {n}")).collect();
        assert!(validate_poll("q", &eleven).is_err(), "more than 10 options");
        assert!(validate_poll("q", &opts(&["a", "  "])).is_err(), "empty option");
        let long_opt = "o".repeat(POLL_OPTION_MAX_CHARS + 1);
        assert!(validate_poll("q", &vec!["a".to_string(), long_opt]).is_err(), "option past the limit");
    }

    #[test]
    fn vote_indexes_are_range_checked_and_deduped() {
        assert_eq!(poll_vote_indexes(vec![]).unwrap(), Vec::<u32>::new(), "empty clears the vote");
        assert_eq!(poll_vote_indexes(vec![0, 2, 0, 9]).unwrap(), vec![0, 2, 9]);
        let err = poll_vote_indexes(vec![10]).unwrap_err();
        assert!(err.contains("out of range"), "{err}");
        assert!(poll_vote_indexes(vec![0, 100]).is_err());
    }

    #[test]
    fn the_vote_counter_starts_at_one_and_moves_only_on_success() {
        let counts = new_poll_vote_counts();
        let key = ("chat".to_string(), "1792000000000".to_string());
        assert_eq!(next_vote_count(&counts, &key), 1, "first vote is 1");
        counts.borrow_mut().put(key.clone(), 3);
        assert_eq!(next_vote_count(&counts, &key), 4);
        // another poll has its own sequence
        let other = ("chat".to_string(), "1792000000001".to_string());
        assert_eq!(next_vote_count(&counts, &other), 1);
    }
}

#[cfg(test)]
mod backlog_tests {
    use super::*;

    fn inbound(message_id: &str) -> ChatPush {
        ChatPush::Inbound {
            chat: "c".into(),
            sender: "s".into(),
            sender_name: None,
            text: message_id.into(),
            attachments: Vec::new(),
            reply_to: None,
            pub_ts_ms: 0,
            message_id: message_id.into(),
            mentioned: false,
            mentions: Vec::new(),
            from_me: false,
            backlog: false,
        }
    }

    #[test]
    fn replay_is_capped_flags_backlog_and_drops_the_oldest() {
        let b = new_backlog();
        for n in 0..(BACKLOG_CAP + 5) {
            backlog_record(&b, &inbound(&n.to_string()));
        }
        let replay = backlog_snapshot(&b);
        assert_eq!(replay.len(), BACKLOG_CAP, "cap holds under overflow");
        match &replay[0] {
            ChatPush::Inbound { message_id, backlog, .. } => {
                assert_eq!(message_id, "5", "oldest entries were evicted");
                assert!(*backlog, "replay is flagged as backlog");
            }
            other => panic!("unexpected push {other:?}"),
        }
    }

    #[test]
    fn replay_leaves_the_stored_entries_untouched() {
        let b = new_backlog();
        backlog_record(&b, &inbound("1"));
        let _ = backlog_snapshot(&b);
        match &b.borrow()[0] {
            ChatPush::Inbound { backlog, .. } => assert!(!*backlog, "snapshot must not mutate the buffer"),
            other => panic!("unexpected push {other:?}"),
        }
    }
}

#[cfg(test)]
mod chat_id_tests {
    use super::*;

    fn group(master_key: Option<Vec<u8>>) -> GroupContextV2 {
        GroupContextV2 {
            master_key,
            revision: Some(0),
            ..Default::default()
        }
    }

    #[test]
    fn a_group_chat_id_is_the_hex_master_key() {
        assert_eq!(
            inbound_chat_id(Some(&group(Some(vec![0xab, 0x01, 0xff]))), "aci"),
            "ab01ff"
        );
    }

    #[test]
    fn a_group_without_a_master_key_falls_back_to_the_marker() {
        assert_eq!(inbound_chat_id(Some(&group(None)), "aci"), "<missing>");
    }

    #[test]
    fn a_direct_message_chat_id_is_the_sender_aci() {
        assert_eq!(inbound_chat_id(None, "aci-123"), "aci-123");
    }
}

#[cfg(test)]
mod image_header_tests {
    use super::*;

    fn png(w: u32, h: u32) -> Vec<u8> {
        let mut v = b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR".to_vec();
        v.extend_from_slice(&w.to_be_bytes());
        v.extend_from_slice(&h.to_be_bytes());
        v.extend_from_slice(&[8, 6, 0, 0, 0]);
        v
    }

    fn gif(w: u16, h: u16) -> Vec<u8> {
        let mut v = b"GIF89a".to_vec();
        v.extend_from_slice(&w.to_le_bytes());
        v.extend_from_slice(&h.to_le_bytes());
        v.extend_from_slice(&[0, 0, 0]);
        v
    }

    fn jpeg(w: u16, h: u16) -> Vec<u8> {
        let mut v = vec![0xff, 0xd8];
        // An APP0 segment in front, to prove the walk skips it.
        v.extend_from_slice(&[0xff, 0xe0, 0x00, 0x10, b'J', b'F', b'I', b'F', 0, 1, 1, 0, 0, 1, 0, 1, 0, 0]);
        v.extend_from_slice(&[0xff, 0xc0, 0x00, 0x11, 0x08]);
        v.extend_from_slice(&h.to_be_bytes());
        v.extend_from_slice(&w.to_be_bytes());
        v.extend_from_slice(&[0x03, 1, 0x22, 0, 2, 0x11, 1, 3, 0x11, 1]);
        v
    }

    fn webp_lossless(w: u32, h: u32) -> Vec<u8> {
        let mut v = b"RIFF\x00\x00\x00\x00WEBPVP8L".to_vec();
        v.extend_from_slice(&[0, 0, 0, 0, 0x2f]);
        let bits = (w - 1) | ((h - 1) << 14);
        v.extend_from_slice(&bits.to_le_bytes());
        v.extend_from_slice(&[0; 8]);
        v
    }

    #[test]
    fn sizes_come_from_the_headers() {
        assert_eq!(image_size(&png(1280, 720)), Some((1280, 720)));
        assert_eq!(image_size(&gif(64, 48)), Some((64, 48)));
        assert_eq!(image_size(&jpeg(1920, 1080)), Some((1920, 1080)));
        assert_eq!(image_size(&webp_lossless(100, 50)), Some((100, 50)));
        assert_eq!(image_size(b"not an image at all"), None);
        assert_eq!(image_size(&[]), None);
    }

    #[test]
    fn mime_is_sniffed_only_when_the_caller_did_not_know() {
        let p = png(1, 1);
        assert_eq!(wire_mime("application/octet-stream", &p), "image/png");
        assert_eq!(wire_mime("", &p), "image/png");
        // A type the caller did state wins, even when it is odd.
        assert_eq!(wire_mime("image/svg+xml", &p), "image/svg+xml");
        assert_eq!(wire_mime("text/plain", b"hello"), "text/plain");
        assert_eq!(wire_mime("", b"hello"), "application/octet-stream");
        assert_eq!(wire_mime("application/pdf", b"hello"), "application/pdf");
    }
}

fn reply_err(err: impl Into<String>) -> Reply {
    Reply {
        id: 0,
        ok: Some(false),
        error: Some(err.into()),
        result: None,
        chat_push: None,
        connection_push: None,
    }
}
