//! messaging_whatsapp — whatsapp-rust-backed daemon speaking
//! `messaging_protocol` over a Unix-domain socket. Sibling of
//! `messaging_signal`; same socket framing (one JSON `Envelope` per
//! line in, one JSON `Reply` per line out, pushes interleaved).
//!
//! Unlike presage, whatsapp-rust is `Send` and event-driven, so there is
//! no `LocalSet` and no receive loop to supervise: a `Bot` is built at
//! startup, owns its own reconnect logic, and calls our handlers.
//!
//! Startup:
//!   1. Open the sqlite store at `MESSAGING_WHATSAPP_STORE`
//!      (default `/var/lib/messaging_whatsapp/whatsapp.db`).
//!   2. Build + spawn the `Bot`. If the store holds a paired device it
//!      connects; otherwise the client stays paused (no connection, no QR
//!      codes) until the first `Register` call resumes it. A phone-number
//!      pair code is requested per `Register` call, with the phone supplied
//!      by the agent in `WhatsappRegisterExt::phone`.
//!   3. Bind `MESSAGING_WHATSAPP_SOCKET`, else
//!      `/run/messaging_whatsapp/whatsapp.sock`.
//!
//! Chat ids on the wire are WhatsApp JID strings
//! (`1555…@s.whatsapp.net`, `…@lid`, `…@g.us`). Bare digit strings are
//! accepted on input as phone numbers. Message ids are WhatsApp's own
//! string ids. `ChatPush::Inbound.reply_to` is the quoted message's id.
//!
//! Method wiring status:
//!   Ping, SendText, SendReaction, SendReceipt (read / viewed; delivery
//!   receipts are sent automatically by the library), SetProfile
//!   (push name + about), ListGroups, Register (returns the current
//!   pairing QR / pair code), RegisterConfirm / SignalLink /
//!   LookupUsername (rejected: not applicable to WhatsApp).
//!   SendMedia, EditText, Delete, CreateGroup, JoinGroup, QuitGroup:
//!   backend helpers exist below but are not routed yet, see
//!   `dispatch`.

use lru::LruCache;
use messaging_protocol::{
    Attachment, AttachmentData, AttachmentRef, AttachmentResult, ChatPush, ConnectionPush, Envelope, Mention, ReceiptKind, RegisterExt,
    Reply, Request, resolve_placeholders, Slot,
};
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, watch};
use whatsapp_rust::prelude::*;
use whatsapp_rust::send::RevokeType;
use whatsapp_rust::wacore::download::MediaType;
use whatsapp_rust::wacore::iq::groups::{GroupCreateOptions, GroupParticipantOptions};
use whatsapp_rust::wacore::companion_reg::CompanionOs;
use whatsapp_rust::wacore::pair_code::PairCodeOptions;
use whatsapp_rust::wacore_binary::JidExt as _;
use whatsapp_rust::media::{self, AudioOptions, DocumentOptions, ImageOptions, VideoOptions};
use whatsapp_rust::upload::UploadOptions;

// ---------------------------------------------------------------- config

fn socket_path() -> PathBuf {
    env_path("MESSAGING_WHATSAPP_SOCKET", "/run/messaging_whatsapp/whatsapp.sock")
}

fn store_path() -> PathBuf {
    env_path("MESSAGING_WHATSAPP_STORE", "/var/lib/messaging_whatsapp/whatsapp.db")
}

fn env_path(var: &str, default: &str) -> PathBuf {
    std::env::var(var)
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(default))
}

// ----------------------------------------------------------------- state

/// What the pairing flow most recently told us. Written by bot event
/// handlers, read by `Register`.
#[derive(Clone, Debug, Default)]
enum Pairing {
    #[default]
    Idle,
    Qr { code: String, valid_for_s: u64 },
    /// `at` is when it was issued; the concurrent QR rotation must not
    /// replace a live pair code in `Register` replies.
    PairCode { code: String, valid_for_s: u64, at: std::time::Instant },
    Paired { jid: String },
}

impl Pairing {
    fn to_json(&self) -> serde_json::Value {
        match self {
            Pairing::Idle => serde_json::json!({ "phase": "idle" }),
            Pairing::Qr { code, valid_for_s } => {
                serde_json::json!({ "phase": "scan_qr", "qr": code, "valid_for_s": valid_for_s })
            }
            Pairing::PairCode { code, valid_for_s, .. } => serde_json::json!({
                "phase": "enter_pair_code", "pair_code": code, "valid_for_s": valid_for_s
            }),
            Pairing::Paired { jid } => serde_json::json!({ "phase": "paired", "jid": jid }),
        }
    }
}

/// Inbound-message → (sender, from_me) cache; same role as the author
/// cache in messaging_signal. Key: (chat jid, message id). Bounded at
/// 8192 entries; a miss is an error for groups, never a guess.
type AuthorCache = Mutex<LruCache<(String, String), (String, bool)>>;

/// Bounded replay buffer of recent inbound pushes, same shape and cap as
/// `messaging_signal`'s. `broadcast` drops anything sent while no client is
/// subscribed — the agent-restart window — and WhatsApp has already acked
/// the message by then, so without a buffer the whole offline stretch is
/// lost. Entries recorded here are replayed, flagged `backlog: true`, to the
/// next client that attaches.
type Backlog = Arc<Mutex<VecDeque<ChatPush>>>;

/// How many inbound pushes the backlog keeps (Signal's `BACKLOG_CAP`).
const BACKLOG_CAP: usize = 200;

fn new_backlog() -> Backlog {
    Arc::new(Mutex::new(VecDeque::with_capacity(BACKLOG_CAP)))
}

/// Record an inbound for later replay, dropping the oldest entry when full.
fn backlog_record(backlog: &Backlog, push: &ChatPush) {
    let mut b = backlog.lock().unwrap_or_else(|p| p.into_inner());
    if b.len() >= BACKLOG_CAP {
        b.pop_front();
    }
    b.push_back(push.clone());
}

/// Take the backlog, oldest first, flagged `backlog: true` and drained: these
/// entries are being delivered now, so replaying them to a later client as
/// well would duplicate them.
fn backlog_take(backlog: &Backlog) -> Vec<ChatPush> {
    backlog
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .drain(..)
        .map(|mut p| {
            if let ChatPush::Inbound { backlog, .. } = &mut p {
                *backlog = true;
            }
            p
        })
        .collect()
}

/// Record an inbound only while no client is attached. With a client
/// attached the broadcast delivers it live, so recording it would replay it
/// a second time on the next attach. (A client attaching in the gap between
/// this check and the broadcast can still see an entry twice; consumers
/// dedup per (chat, message_id), as with Signal's replay.)
fn record_if_detached(backlog: &Backlog, attached: &AtomicUsize, push: &ChatPush) {
    if attached.load(Ordering::SeqCst) == 0 {
        backlog_record(backlog, push);
    }
}

/// Counts the client sessions attached right now; a guard so a dropped
/// connection (or a panicking task) cannot leave the count stuck above zero.
struct AttachedGuard(Arc<AtomicUsize>);

impl AttachedGuard {
    fn new(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self(counter.clone())
    }
}

impl Drop for AttachedGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Shared {
    /// Swapped for a fresh client after a logout (see `relink_supervisor`).
    client: std::sync::RwLock<Arc<Client>>,
    pairing: watch::Receiver<Pairing>,
    pairing_tx: Arc<watch::Sender<Pairing>>,
    authors: Arc<AuthorCache>,
    /// Set when WhatsApp nacked a send with 463 (MissingTcToken, possibly a
    /// reachout timelock). While set, `Ping` reports the link as
    /// "unlinked" so the client shows WhatsApp as unlinked. Cleared by a
    /// successful (re-)pairing; a daemon restart also clears it.
    send_blocked: Arc<AtomicBool>,
    deps: BotDeps,
    /// The account's store; used to wipe it when re-linking.
    account: SqliteStore,
    /// Serialises `recover` (supervisor and `Register` can race).
    recover_lock: tokio::sync::Mutex<()>,
    /// Pacing and rate-limit retry for outbound sends.
    queue: messaging_queue::SendQueue,
}

impl Shared {
    /// The account cannot be used until it is linked again.
    fn needs_link(&self) -> bool {
        self.deps.needs_relink.load(Ordering::Relaxed) || self.send_blocked.load(Ordering::Relaxed)
    }

    fn client(&self) -> Arc<Client> {
        self.client.read().unwrap_or_else(|p| p.into_inner()).clone()
    }
}

type SharedHandle = Arc<Shared>;

/// What the bot's event handlers share with the rest of the daemon.
#[derive(Clone)]
struct BotDeps {
    push_tx: broadcast::Sender<ChatPush>,
    pairing_tx: Arc<watch::Sender<Pairing>>,
    authors: Arc<AuthorCache>,
    send_blocked: Arc<AtomicBool>,
    /// The client's run loop ended unexpectedly; read by `relink_supervisor`.
    lost_tx: tokio::sync::mpsc::UnboundedSender<Lost>,
    /// Bumped whenever a client is started or retired on purpose, so the
    /// watcher of a retired client doesn't report its (expected) end.
    generation: Arc<AtomicU64>,
    /// The client is dead (logged out, or recovery failed): report the
    /// account as unlinked until a recovery succeeds.
    needs_relink: Arc<AtomicBool>,
    /// Inbounds seen while no client was attached (replayed on attach).
    backlog: Backlog,
    /// Live client sessions, so recording can be skipped while one is up.
    attached: Arc<AtomicUsize>,
    conn_tx: broadcast::Sender<ConnectionPush>,
}

/// Why a client stopped by itself.
struct Lost {
    /// The stored credentials are dead (logged out / device removed): the
    /// account must be wiped before it can be linked again.
    wipe: bool,
    reason: String,
}

impl BotDeps {
    /// A client's run loop finished without us asking. The library fires its
    /// LoggedOut event right before shutting down, which cancels the event
    /// handlers, so the run result is the only reliable signal.
    fn run_ended(&self, outcome: whatsapp_rust::bot::BotRunOutcome) {
        use whatsapp_rust::bot::BotRunOutcome;
        use whatsapp_rust::{ConflictKind, ProtocolTerminalReason as P};
        let reason = match outcome {
            BotRunOutcome::Completed(r) => r,
            BotRunOutcome::AbortRequested => return,
            other => {
                tracing::warn!(?other, "whatsapp: client run result unavailable");
                self.needs_relink.store(true, Ordering::Relaxed);
                let _ = self.lost_tx.send(Lost { wipe: false, reason: "WhatsApp stopped unexpectedly".into() });
                return;
            }
        };
        let (wipe, text) = match &reason {
            RunCompletionReason::ShutdownRequested => return,
            RunCompletionReason::AutoReconnectDisabled { protocol_error: Some(p), .. } => match p {
                P::ConnectFailure(r) if r.is_logged_out() => (true, "WhatsApp logged this device out".to_string()),
                P::StreamErrorCode(401 | 516) | P::Conflict(ConflictKind::DeviceRemoved) => {
                    (true, "WhatsApp removed this device".to_string())
                }
                other => (false, format!("WhatsApp stopped ({other:?})")),
            },
            other => (false, format!("WhatsApp stopped unexpectedly ({other:?})")),
        };
        tracing::warn!(wipe, %text, ?reason, "whatsapp: client run loop ended");
        self.needs_relink.store(true, Ordering::Relaxed);
        let _ = self.lost_tx.send(Lost { wipe, reason: text });
    }

    /// Tell the agent (and through it the user) that WhatsApp must be linked again.
    fn link_lost(&self, reason: impl Into<String>) {
        let _ = self.conn_tx.send(ConnectionPush::LinkLost { reason: reason.into() });
    }
}

/// Build a bot over `store` and spawn it. An unpaired store is left parked
/// (no connection, no QR codes) until `Register` resumes it.
async fn start_bot(store: SqliteStore, deps: &BotDeps) -> anyhow::Result<Arc<Client>> {
    let BotDeps { push_tx, pairing_tx, authors, send_blocked, .. } = deps.clone();
    let backlog = deps.backlog.clone();
    let attached = deps.attached.clone();
    let deps = deps.clone();
    let builder = Bot::builder()
        .with_backend(store)
        .on_qr_code({
            let tx = pairing_tx.clone();
            move |code, timeout| {
                let tx = tx.clone();
                async move {
                    tracing::info!("whatsapp: pairing QR issued (valid {}s)", timeout.as_secs());
                    // A live pair code stays on screen; QRs rotate every ~20s.
                    let pair_code_live = matches!(
                        &*tx.borrow(),
                        Pairing::PairCode { valid_for_s, at, .. }
                            if at.elapsed().as_secs() < *valid_for_s
                    );
                    if !pair_code_live {
                        tx.send_replace(Pairing::Qr { code, valid_for_s: timeout.as_secs() });
                    }
                }
            }
        })
        .on_pair_code({
            let tx = pairing_tx.clone();
            move |code, timeout| {
                let tx = tx.clone();
                async move {
                    tracing::info!("whatsapp: pair code issued (valid {}s)", timeout.as_secs());
                    tx.send_replace(Pairing::PairCode {
                        code,
                        valid_for_s: timeout.as_secs(),
                        at: std::time::Instant::now(),
                    });
                }
            }
        })
        .on_connected({
            let tx = pairing_tx.clone();
            move |client| {
                let tx = tx.clone();
                async move {
                    if let Some(pn) = client.pn() {
                        tx.send_replace(Pairing::Paired { jid: pn.to_non_ad().to_string() });
                    }
                    tracing::info!("whatsapp: connected");
                }
            }
        })
        .on_logged_out({
            let tx = pairing_tx.clone();
            move |info| {
                let tx = tx.clone();
                async move {
                    // Best effort: the library cancels handlers as it shuts
                    // down. Recovery is driven by the run result instead.
                    tracing::error!(reason = ?info.reason, "whatsapp: logged out; re-pair via Register");
                    tx.send_replace(Pairing::Idle);
                }
            }
        })
        .on_event_for(&[EventKind::PairSuccess], {
            let tx = pairing_tx.clone();
            let send_blocked = send_blocked.clone();
            move |event, _client| {
                let tx = tx.clone();
                let send_blocked = send_blocked.clone();
                async move {
                    if let Event::PairSuccess(ps) = &*event {
                        send_blocked.store(false, Ordering::Relaxed);
                        tracing::info!("whatsapp: pair success");
                        tx.send_replace(Pairing::Paired { jid: ps.id.to_non_ad().to_string() });
                    }
                }
            }
        })
        .on_event_for(&[EventKind::ServerAck], {
            let push_tx = push_tx.clone();
            let send_blocked = send_blocked.clone();
            let deps = deps.clone();
            move |event, _client| {
                let push_tx = push_tx.clone();
                let send_blocked = send_blocked.clone();
                let deps = deps.clone();
                async move {
                    if let Event::ServerAck(ack) = &*event
                        && let Some(code) = &ack.error
                        && matches!(ack.class.as_deref(), None | Some("message"))
                    {
                        if code == "463" {
                            tracing::warn!("whatsapp: 463 nack; reporting the account as unlinked");
                            send_blocked.store(true, Ordering::Relaxed);
                            deps.link_lost("WhatsApp refused to deliver a message (463). If this keeps happening, link the account again.");
                        }
                        let _ = push_tx.send(ChatPush::SendFailed {
                            chat: ack.from.as_ref().map(|j| j.to_string()),
                            message_id: ack.id.clone(),
                            code: code.clone(),
                            reason: nack_reason(code),
                        });
                    }
                }
            }
        })
        .on_message({
            let push_tx = push_tx.clone();
            let authors = authors.clone();
            let backlog = backlog.clone();
            let attached = attached.clone();
            move |ctx| {
                let push_tx = push_tx.clone();
                let authors = authors.clone();
                let backlog = backlog.clone();
                let attached = attached.clone();
                async move { handle_inbound(ctx, push_tx, authors, backlog, attached).await }
            }
        });

    let bot = builder
        .build()
        .await
        .map_err(|e| anyhow::anyhow!("build bot: {e}"))?;
    let client = bot.client();
    // An unpaired store makes the client start pairing (QR codes) the moment
    // it runs. Keep it parked until someone asks via `Register`.
    if client.pn().is_none() {
        tracing::info!("whatsapp: no paired device; not connecting until Register is called");
        client.pause().await;
    }
    let my_generation = deps.generation.fetch_add(1, Ordering::SeqCst) + 1;
    let handle = bot.spawn();
    let watcher = deps.clone();
    tokio::spawn(async move {
        let reason = handle.await;
        if watcher.generation.load(Ordering::SeqCst) == my_generation {
            watcher.run_ended(reason);
        }
    });
    Ok(client)
}

/// Wipe the account and start a fresh, parked client over the same store.
/// The library shuts a client down for good after a logout and keeps its
/// now-invalid credentials, so without this the daemon would stay dead until
/// restarted by hand. Safe to call at any time and from several tasks.
async fn recover(sh: &Shared) -> Result<(), String> {
    let _guard = sh.recover_lock.lock().await;
    // Retire the current client on purpose: its watcher must stay quiet.
    sh.deps.generation.fetch_add(1, Ordering::SeqCst);
    let _ = tokio::time::timeout(Duration::from_secs(10), sh.client().shutdown()).await;
    let fresh = sh
        .account
        .database()
        .reset_device(sh.account.device_id())
        .await
        .map_err(|e| format!("reset account: {e}"))?;
    let client = start_bot(fresh, &sh.deps).await.map_err(|e| format!("restart client: {e:#}"))?;
    *sh.client.write().unwrap_or_else(|p| p.into_inner()) = client;
    sh.deps.needs_relink.store(false, Ordering::Relaxed);
    sh.send_blocked.store(false, Ordering::Relaxed);
    sh.pairing_tx.send_replace(Pairing::Idle);
    tracing::info!("whatsapp: account reset; ready to be linked");
    Ok(())
}

/// When a client stops by itself: tell the user, and if its credentials are
/// dead wipe the account and start a fresh parked client (retrying with
/// backoff). If recovery keeps failing the account stays "unlinked" and the
/// user is asked to link it again, which retries the recovery via `Register`.
async fn relink_supervisor(shared: SharedHandle, mut lost_rx: tokio::sync::mpsc::UnboundedReceiver<Lost>) {
    while let Some(lost) = lost_rx.recv().await {
        let advice = if lost.wipe { "It is being reset; please link it again." } else { "Link it again to recover." };
        shared.deps.link_lost(format!("{}. {advice}", lost.reason));
        if !lost.wipe {
            continue;
        }
        let mut delay = Duration::from_secs(5);
        let mut last_err = String::new();
        for attempt in 1..=4 {
            match recover(&shared).await {
                Ok(()) => {
                    last_err.clear();
                    break;
                }
                Err(e) => {
                    tracing::error!(attempt, error = %e, "whatsapp: automatic recovery failed");
                    last_err = e;
                    tokio::time::sleep(delay).await;
                    delay *= 2;
                }
            }
        }
        if !last_err.is_empty() {
            shared.deps.needs_relink.store(true, Ordering::Relaxed);
            shared
                .deps
                .link_lost(format!("WhatsApp could not recover on its own ({last_err}). Please link it again."));
        }
    }
}

// ------------------------------------------------------------------ main

#[tokio::main(flavor = "current_thread")]
pub async fn daemon_main() -> anyhow::Result<()> {
    messaging_log::init("whatsapp", &socket_path());

    let (push_tx, _) = broadcast::channel::<ChatPush>(256);
    let (conn_tx, _) = broadcast::channel::<ConnectionPush>(16);
    let (lost_tx, lost_rx) = tokio::sync::mpsc::unbounded_channel::<Lost>();
    let (pairing_tx, pairing_rx) = watch::channel(Pairing::Idle);
    let pairing_tx = Arc::new(pairing_tx);
    let send_blocked = Arc::new(AtomicBool::new(false));
    let authors: Arc<AuthorCache> =
        Arc::new(Mutex::new(LruCache::new(NonZeroUsize::new(8192).expect("nonzero"))));

    let sp = store_path();
    if let Some(parent) = sp.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    let sp_str = sp
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("store path is not utf-8"))?;
    let store = SqliteStore::open(sp_str)
        .await
        .map_err(|e| anyhow::anyhow!("open store: {e}"))?;

    let account = store.clone();
    let deps = BotDeps {
        push_tx: push_tx.clone(),
        pairing_tx: pairing_tx.clone(),
        authors: authors.clone(),
        send_blocked: send_blocked.clone(),
        lost_tx,
        generation: Arc::new(AtomicU64::new(0)),
        needs_relink: Arc::new(AtomicBool::new(false)),
        backlog: new_backlog(),
        attached: Arc::new(AtomicUsize::new(0)),
        conn_tx,
    };
    let client = start_bot(store, &deps).await?;

    let shared: SharedHandle = Arc::new(Shared {
        client: std::sync::RwLock::new(client),
        pairing: pairing_rx,
        pairing_tx: pairing_tx.clone(),
        authors,
        send_blocked,
        deps: deps.clone(),
        account,
        recover_lock: tokio::sync::Mutex::new(()),
        queue: messaging_queue::SendQueue::from_env(),
    });

    tokio::spawn(relink_supervisor(shared.clone(), lost_rx));

    let sock_path = socket_path();
    if let Some(parent) = sock_path.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    let _ = std::fs::remove_file(&sock_path);
    let listener = UnixListener::bind(&sock_path)?;
    tracing::info!(?sock_path, "messaging_whatsapp listening");

    let accept = async {
        loop {
            let (sock, _) = listener.accept().await?;
            let shared = shared.clone();
            let push_tx = push_tx.clone();
            tokio::spawn(async move {
                if let Err(e) = handle_client(sock, shared, push_tx).await {
                    tracing::warn!(error = %e, "client task ended with error");
                }
            });
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };

    tokio::select! {
        r = accept => r?,
        _ = shutdown_signal() => {
            tracing::info!("shutdown signal received");
            // Retire the watcher first: this end is expected.
            deps.generation.fetch_add(1, Ordering::SeqCst);
            shared.client().shutdown().await;
        }
    }
    let _ = std::fs::remove_file(&sock_path);
    Ok(())
}

// --------------------------------------------------------------- inbound

/// User-facing explanation of a server nack code on a sent message.
fn nack_reason(code: &str) -> String {
    match code {
        "463" => "the recipient requires a valid tctoken or cstoken (463 MissingTcToken); \
                  this may indicate a reachout timelock on the account"
            .into(),
        "479" => "WhatsApp rejected the message format (479 SmaxInvalid)".into(),
        other => format!("WhatsApp rejected the message (code {other}); it was likely not delivered"),
    }
}

/// Downloadable media pointer lifted off an inbound message. An enum
/// (not `Box<dyn Downloadable>`) so the download task is `Send`.
enum MediaPtr {
    Image(wa::message::ImageMessage),
    Video(wa::message::VideoMessage),
    Audio(wa::message::AudioMessage),
    Document(wa::message::DocumentMessage),
    Sticker(wa::message::StickerMessage),
}

impl MediaPtr {
    async fn download(&self, client: &Client) -> anyhow::Result<Vec<u8>> {
        match self {
            MediaPtr::Image(m) => client.download(m).await.map_err(Into::into),
            MediaPtr::Video(m) => client.download(m).await.map_err(Into::into),
            MediaPtr::Audio(m) => client.download(m).await.map_err(Into::into),
            MediaPtr::Document(m) => client.download(m).await.map_err(Into::into),
            MediaPtr::Sticker(m) => client.download(m).await.map_err(Into::into),
        }
    }
}

/// (attachment metadata, download pointer, caption) for the message's
/// media payload, if it has one. WhatsApp messages carry at most one.
fn extract_media(base: &wa::Message, message_id: &str) -> Option<(AttachmentRef, MediaPtr, Option<String>)> {
    let attachment_id = format!("{message_id}:0");
    if let Some(m) = base.image_message.as_option() {
        let mime = m.mimetype.clone().unwrap_or_else(|| "image/jpeg".into());
        let r = AttachmentRef { attachment_id, mime, filename: None, size: m.file_length, voice_note: false };
        return Some((r, MediaPtr::Image(m.clone()), m.caption.clone()));
    }
    if let Some(m) = base.video_message.as_option() {
        let mime = m.mimetype.clone().unwrap_or_else(|| "video/mp4".into());
        let r = AttachmentRef { attachment_id, mime, filename: None, size: m.file_length, voice_note: false };
        return Some((r, MediaPtr::Video(m.clone()), m.caption.clone()));
    }
    if let Some(m) = base.audio_message.as_option() {
        let mime = m.mimetype.clone().unwrap_or_else(|| "audio/ogg; codecs=opus".into());
        let voice_note = m.ptt.unwrap_or(false);
        let r = AttachmentRef { attachment_id, mime, filename: None, size: m.file_length, voice_note };
        return Some((r, MediaPtr::Audio(m.clone()), None));
    }
    if let Some(m) = base.document_message.as_option() {
        let mime = m.mimetype.clone().unwrap_or_else(|| "application/octet-stream".into());
        let r = AttachmentRef { attachment_id, mime, filename: m.file_name.clone(), size: m.file_length, voice_note: false };
        return Some((r, MediaPtr::Document(m.clone()), m.caption.clone()));
    }
    if let Some(m) = base.sticker_message.as_option() {
        let mime = m.mimetype.clone().unwrap_or_else(|| "image/webp".into());
        let r = AttachmentRef { attachment_id, mime, filename: None, size: m.file_length, voice_note: false };
        return Some((r, MediaPtr::Sticker(m.clone()), None));
    }
    None
}

/// The `ContextInfo` of whichever payload the message carries.
fn context_of(base: &wa::Message) -> Option<&wa::ContextInfo> {
    base.extended_text_message
        .as_option()
        .and_then(|m| m.context_info.as_option())
        .or_else(|| base.image_message.as_option().and_then(|m| m.context_info.as_option()))
        .or_else(|| base.video_message.as_option().and_then(|m| m.context_info.as_option()))
        .or_else(|| base.audio_message.as_option().and_then(|m| m.context_info.as_option()))
        .or_else(|| base.document_message.as_option().and_then(|m| m.context_info.as_option()))
}

/// True if `s` (a JID string, any device) is this account's PN or LID.
fn is_own(client: &Client, s: &str) -> bool {
    let norm = |j: Option<Jid>| j.map(|j| j.to_non_ad().to_string());
    let s_norm = s.parse::<Jid>().map(|j| j.to_non_ad().to_string()).unwrap_or_else(|_| s.to_string());
    norm(client.pn()).as_deref() == Some(s_norm.as_str())
        || norm(client.lid()).as_deref() == Some(s_norm.as_str())
}

/// Mention spans for a WhatsApp message. WhatsApp keeps the mentioned JIDs
/// in `ContextInfo.mentioned_jid` and writes a literal `@<user>` into the
/// text, so each JID is located by that token. A JID whose token isn't in
/// the text (e.g. the text shows a phone number but the JID is a LID) yields
/// no span; the `mentioned` flag still covers the "is it us" case.
fn whatsapp_mentions(client: &Client, text: &str, jids: &[String]) -> Vec<Mention> {
    let mut out = Vec::new();
    for jid in jids {
        let id = jid.parse::<Jid>().map(|j| j.to_non_ad().to_string()).unwrap_or_else(|_| jid.clone());
        let Some(user) = id.split('@').next().filter(|u| !u.is_empty()) else { continue };
        let needle = format!("@{user}");
        let is_self = is_own(client, jid);
        for (byte, _) in text.match_indices(&needle) {
            // "@123" must not match inside "@1234": the token ends here.
            let after = &text[byte + needle.len()..];
            if after.chars().next().is_some_and(|c| c.is_alphanumeric()) {
                continue;
            }
            out.push(Mention {
                start: text[..byte].chars().count(),
                len: needle.chars().count(),
                id: id.clone(),
                is_self,
            });
        }
    }
    out
}

async fn handle_inbound(
    ctx: MessageContext,
    push_tx: broadcast::Sender<ChatPush>,
    authors: Arc<AuthorCache>,
    backlog: Backlog,
    attached: Arc<AtomicUsize>,
) {
    let base = ctx.message.get_base_message();
    let info = &ctx.info;
    let chat = info.source.chat.to_string();
    let sender = info.source.sender.to_non_ad().to_string();
    let message_id = info.id.to_string();
    let ts_ms = info.timestamp.timestamp_millis().max(0) as u64;

    // Reaction: not a normal inbound; emit ChatPush::Reaction only.
    if let Some(r) = base.reaction_message.as_option() {
        let target = r.key.as_option().and_then(|k| k.id.clone()).unwrap_or_default();
        let emoji = r.text.clone().unwrap_or_default();
        // WhatsApp encodes removal as an empty reaction text.
        let remove = emoji.is_empty();
        let _ = push_tx.send(ChatPush::Reaction { chat, sender, target, emoji, remove, pub_ts_ms: ts_ms });
        return;
    }

    authors
        .lock()
        .expect("author cache poisoned")
        .put((chat.clone(), message_id.clone()), (sender.clone(), info.source.is_from_me));

    let media = extract_media(base, &message_id);
    let text = base
        .text_content()
        .map(str::to_owned)
        .or_else(|| media.as_ref().and_then(|(_, _, caption)| caption.clone()))
        .unwrap_or_default();

    // Same contract as messaging_signal: DMs are an implicit mention;
    // groups are mentioned only when our PN/LID is in mentioned_jid.
    let ctx_info = context_of(base);
    let mentioned = if info.source.is_group {
        ctx_info.is_some_and(|ci| ci.mentioned_jid.iter().any(|j| is_own(&ctx.client, j)))
    } else {
        true
    };
    let reply_to = ctx_info.and_then(|ci| ci.stanza_id.clone());
    let mentions = ctx_info
        .map(|ci| whatsapp_mentions(&ctx.client, &text, &ci.mentioned_jid))
        .unwrap_or_default();
    let sender_name = Some(info.push_name.to_string()).filter(|n| !n.trim().is_empty());

    if text.is_empty() && media.is_none() {
        // Protocol housekeeping (key distribution, revokes, polls, ...).
        return;
    }

    let attachments: Vec<AttachmentRef> = media.iter().map(|(r, _, _)| r.clone()).collect();
    let push = ChatPush::Inbound {
        chat: chat.clone(),
        sender,
        sender_name,
        text,
        attachments,
        reply_to,
        pub_ts_ms: ts_ms,
        message_id: message_id.clone(),
        mentioned,
        mentions,
        from_me: info.source.is_from_me,
        backlog: false,
    };
    // Keep it for the next client if nobody is listening (see `Backlog`):
    // recorded before the broadcast, in arrival order, like Signal.
    record_if_detached(&backlog, &attached, &push);
    let _ = push_tx.send(push);

    // Download after the Inbound push so text is never held up by media.
    if let Some((aref, ptr, _)) = media {
        let client = ctx.client.clone();
        let push_tx = push_tx.clone();
        tokio::spawn(async move {
            let result = match ptr.download(&client).await {
                Ok(bytes) => AttachmentResult::Ok { data: AttachmentData::Bytes { bytes } },
                Err(e) => {
                    tracing::warn!(error = %e, attachment_id = %aref.attachment_id, "whatsapp: attachment download failed");
                    AttachmentResult::Err { error: e.to_string() }
                }
            };
            let _ = push_tx.send(ChatPush::AttachmentDownloaded {
                chat,
                message_id,
                attachment_id: aref.attachment_id,
                mime: aref.mime,
                result,
            });
        });
    }
}

// ---------------------------------------------------------- socket / IPC

async fn handle_client(
    sock: UnixStream,
    shared: SharedHandle,
    push_tx: broadcast::Sender<ChatPush>,
) -> anyhow::Result<()> {
    let (read_half, mut write_half) = sock.into_split();
    let (write_tx, mut write_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();

    let mut conn_rx = shared.deps.conn_tx.subscribe();
    let conn_fwd = write_tx.clone();
    tokio::spawn(async move {
        while let Ok(push) = conn_rx.recv().await {
            let reply = Reply {
                id: 0,
                ok: None,
                error: None,
                result: None,
                chat_push: None,
                connection_push: Some(push),
            };
            let Ok(bytes) = messaging_protocol::encode_frame(&reply) else { continue };
            if conn_fwd.send(bytes).is_err() {
                break;
            }
        }
    });

    // Subscribe before replaying so a push that arrives in between is
    // buffered by the broadcast rather than dropped, then count this client
    // as attached: from here on pushes go live and are not buffered.
    let mut push_rx = push_tx.subscribe();
    let _attached = AttachedGuard::new(&shared.deps.attached);

    // Whatever arrived while no client was attached (agent restart, no GUI
    // running) is delivered first, in arrival order, flagged `backlog: true`.
    let replayed = backlog_take(&shared.deps.backlog);
    if !replayed.is_empty() {
        tracing::info!(
            count = replayed.len(),
            "whatsapp: replaying backlog to new client"
        );
    }
    for push in replayed {
        let reply = Reply {
            id: 0,
            ok: None,
            error: None,
            result: None,
            chat_push: Some(push),
            connection_push: None,
        };
        let Ok(bytes) = messaging_protocol::encode_frame(&reply) else { continue };
        if write_tx.send(bytes).is_err() {
            break;
        }
    }

    let fwd_tx = write_tx.clone();
    tokio::spawn(async move {
        loop {
            match push_rx.recv().await {
                Ok(push) => {
                    let reply = Reply {
                        id: 0,
                        ok: None,
                        error: None,
                        result: None,
                        chat_push: Some(push),
                        connection_push: None,
                    };
                    let Ok(bytes) = messaging_protocol::encode_frame(&reply) else { continue };
                    if fwd_tx.send(bytes).is_err() {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(dropped = n, "client lagged; push events dropped");
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });
    tokio::spawn(async move {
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
                let reply = reply_err(format!("parse: {e}"));
                if let Ok(bytes) = messaging_protocol::encode_frame(&reply) {
                    let _ = write_tx.send(bytes);
                }
                break;
            }
        };
        // One task per request: a queued send (or a rate-limit wait) must
        // not hold up the requests behind it. Replies carry the request id,
        // so they may go out in any order.
        let (shared, write_tx) = (shared.clone(), write_tx.clone());
        tokio::spawn(async move {
            let mut reply = dispatch(payload, shared.clone()).await;
            reply.id = id;
            match messaging_protocol::encode_frame(&reply) {
                Ok(bytes) => {
                    let _ = write_tx.send(bytes);
                }
                Err(e) => tracing::warn!(error = %e, id, "whatsapp: reply not encodable"),
            }
        });
    }
    Ok(())
}

async fn dispatch(req: Request, sh: SharedHandle) -> Reply {
    match req {
        Request::Ping => reply_ok(serde_json::json!({
            "pong": true,
            "backend": "whatsapp",
            "protocol": messaging_protocol::PROTOCOL_VERSION,
            "logged_in": sh.client().is_logged_in(),
            "link": if sh.needs_link() {
                "unlinked"
            } else if sh.client().is_logged_in() {
                "linked"
            } else if matches!(&*sh.pairing.borrow(), Pairing::Idle) {
                "unlinked"
            } else {
                "linking"
            },
        })),
        Request::Register { ext, .. } => {
            let RegisterExt::Whatsapp(ext) = ext else {
                return reply_err("register: expected RegisterExt::Whatsapp; other backends' ext are not for this daemon");
            };
            register_impl(&sh, ext.phone).await
        }
        Request::RegisterConfirm { .. } => reply_err(
            "register_confirm: WhatsApp pairing has no confirmation code; scan the QR from register, or pass a phone in register for a pair code",
        ),
        Request::SignalLink { .. } => reply_err("signal_link: not applicable to the whatsapp backend"),
        Request::LookupUsername { .. } => reply_err("lookup_username: WhatsApp has no usernames"),
        _ if !sh.client().is_logged_in() => reply_err("whatsapp: not paired/connected; call register first"),

        Request::SendText { chat, text, mention_spans, tokens, reply_to, .. } => {
            let text = messaging_protocol::TokenUsage::append_to(tokens, text);
            let key = chat.clone();
            let sh2 = sh.clone();
            sh.queue
                .send(&key, move || {
                    let (sh, chat, text, mention_spans, reply_to) = (
                        sh2.clone(),
                        chat.clone(),
                        text.clone(),
                        mention_spans.clone(),
                        reply_to.clone(),
                    );
                    async move {
                        send_text_impl(&sh.client(), &chat, text, &mention_spans, reply_to.as_deref(), &sh.authors).await
                    }
                })
                .await
        }
        Request::SendReaction { chat, target, target_author, emoji, remove } => {
            let emoji = if remove { String::new() } else { emoji };
            send_reaction_impl(&sh, &chat, target, target_author, emoji).await
        }
        Request::SendReceipt { chat, kind, targets } => send_receipt_impl(&sh, &chat, kind, targets).await,
        Request::SetProfile { given_name, family_name, about, avatar, .. } => {
            // `emoji` has no WhatsApp equivalent and is ignored.
            set_profile_impl(&sh.client(), given_name, family_name, about, avatar).await
        }
        Request::GetProfile => get_profile_impl(&sh.client()).await,
        Request::ListGroups => list_groups_impl(&sh.client()).await,

        // The helpers for these exist below (send_media_impl,
        // edit_text_impl, delete_impl, create_group_impl,
        // join_group_impl, quit_group_impl). They are not routed because
        // the field names of these `Request` variants are not visible in
        // the files this was written from; each arm is a one-liner once
        // they are known.
        Request::SendMedia { chat, text, attachments, reply_to, .. } => {
            let key = chat.clone();
            let sh2 = sh.clone();
            sh.queue
                .send(&key, move || {
                    let (sh, chat, text, attachments, reply_to) = (
                        sh2.clone(),
                        chat.clone(),
                        text.clone(),
                        attachments.clone(),
                        reply_to.clone(),
                    );
                    async move {
                        send_media_request(&sh.client(), &chat, text, attachments, reply_to.as_deref(), &sh.authors).await
                    }
                })
                .await
        }
        Request::EditText { .. } => reply_err("edit_text: request fields not wired (see edit_text_impl)"),
        Request::Delete { .. } => reply_err("delete: request fields not wired (see delete_impl)"),
        Request::CreateGroup { .. } => reply_err("create_group: request fields not wired (see create_group_impl)"),
        Request::JoinGroup { .. } => reply_err("join_group: request fields not wired (see join_group_impl)"),
        Request::QuitGroup { .. } => reply_err("quit_group: request fields not wired (see quit_group_impl)"),
        Request::ListUsers => reply_err("list_users: this backend has no user directory"),
        Request::SubmitCaptcha { .. } => {
            reply_err("submit_captcha: only signal has send-time captchas")
        }
        Request::CreatePoll { .. } => reply_err("create_poll: not supported (signal-only)"),
        Request::VotePoll { .. } => reply_err("vote_poll: not supported (signal-only)"),
        Request::TerminatePoll { .. } => reply_err("terminate_poll: not supported (signal-only)"),
    }
}

// -------------------------------------------------------------- handlers

/// Return the current pairing state, waiting briefly for the first QR /
/// pair code if the bot hasn't produced one yet. Later QR rotations are
/// not pushed (no WhatsApp push variant exists in the protocol crate
/// yet); call Register again to fetch the current one.
async fn register_impl(sh: &Shared, phone: Option<String>) -> Reply {
    // A dead or refused account can't be paired in place: reset it first.
    if sh.needs_link()
        && let Err(e) = recover(sh).await
    {
        return reply_err(format!("register: could not reset the WhatsApp account: {e}; try again"));
    }
    // Explicit link request: let a parked, unpaired client connect and pair.
    if sh.client().is_paused() {
        tracing::info!("whatsapp: Register called; starting pairing");
        sh.client().resume();
    }
    if sh.client().is_logged_in() {
        let jid = sh.client().pn().map(|j| j.to_non_ad().to_string());
        return reply_ok(serde_json::json!({ "phase": "paired", "jid": jid }));
    }
    // Phone-number linking: ask WhatsApp for a pair code unless one for
    // this call is already live (the client re-sends Register to poll).
    let digits: String = phone
        .unwrap_or_default()
        .chars()
        .filter(|c| c.is_ascii_digit())
        .collect();
    if !digits.is_empty() {
        let live = matches!(
            &*sh.pairing.borrow(),
            Pairing::PairCode { valid_for_s, at, .. } if at.elapsed().as_secs() < *valid_for_s
        );
        if !live {
            // The library's default device OS is "rust", which the pair-code
            // server rejects as a display OS; say Linux explicitly.
            let opts = PairCodeOptions {
                phone_number: digits,
                display_os: Some(CompanionOs::Linux.wire_str().to_owned()),
                ..Default::default()
            };
            match sh.client().pair_with_code(opts).await {
                Ok(code) => {
                    sh.pairing_tx.send_replace(Pairing::PairCode {
                        code,
                        valid_for_s: whatsapp_rust::wacore::pair_code::PairCodeUtils::code_validity()
                            .as_secs(),
                        at: std::time::Instant::now(),
                    });
                }
                Err(e) => return reply_err(format!("register: pair code request failed: {e}")),
            }
        }
    }
    let mut rx = sh.pairing.clone();
    let wait = async {
        loop {
            let p = rx.borrow_and_update().clone();
            if !matches!(p, Pairing::Idle) {
                return Some(p);
            }
            if rx.changed().await.is_err() {
                return None;
            }
        }
    };
    match tokio::time::timeout(Duration::from_secs(30), wait).await {
        Ok(Some(p)) => reply_ok(p.to_json()),
        _ => reply_err("register: no pairing QR issued within 30s; check connectivity and retry"),
    }
}

fn parse_jid(s: &str) -> Result<Jid, String> {
    if s.contains('@') {
        s.parse::<Jid>().map_err(|e| format!("invalid jid {s:?}: {e}"))
    } else if !s.is_empty() && s.chars().all(|c| c.is_ascii_digit()) {
        Ok(Jid::pn(s))
    } else {
        Err(format!("chat must be a JID (…@s.whatsapp.net / @lid / @g.us) or a phone number; got {s:?}"))
    }
}

async fn send_text_impl(client: &Client, chat: &str, text: String, mention_spans: &[Mention], reply_to: Option<&str>, authors: &AuthorCache) -> Reply {
    let jid = match parse_jid(chat) {
        Ok(j) => j,
        Err(e) => return reply_err(e),
    };
    // WhatsApp mentions are a literal `@<user>` in the text plus the JID in
    // `ContextInfo.mentioned_jid`. An id that isn't a JID stays plain text.
    let mut mentioned_jid: Vec<String> = Vec::new();
    let (text, _) = resolve_placeholders(&text, mention_spans, |m| match m.id.parse::<Jid>() {
        Ok(j) => {
            let full = j.to_non_ad().to_string();
            let user = full.split('@').next().unwrap_or_default().to_owned();
            if !mentioned_jid.contains(&full) {
                mentioned_jid.push(full);
            }
            Slot::Text(format!("@{user}"))
        }
        Err(_) => Slot::Text(format!("@{}", m.id)),
    });
    let quote = whatsapp_quote(reply_to, chat, authors);
    let quoted = quote.is_some();
    let msg = if mentioned_jid.is_empty() && quote.is_none() {
        wa::Message::text(text)
    } else {
        let mut ctx = quote.unwrap_or_default();
        ctx.mentioned_jid = mentioned_jid;
        let mut ext = wa::message::ExtendedTextMessage::default();
        ext.text = Some(text);
        ext.context_info = MessageField::some(ctx);
        let mut msg = wa::Message::default();
        msg.extended_text_message = MessageField::some(ext);
        msg
    };
    match client.send_message(jid, msg).await {
        Ok(r) => reply_ok(serde_json::json!({ "message_id": r.message_id.as_str(), "quoted": quoted })),
        Err(e) => reply_err(format!("send_text: {e}")),
    }
}

/// The `ContextInfo` that makes an outgoing message a reply to `reply_to`, or
/// `None` when there is nothing to quote.
///
/// WhatsApp identifies a quoted message by its id plus the JID of whoever sent
/// it, and carries a copy of the quoted body. The sender comes from the inbound
/// cache, which stores the own JID for a message sent from this account and the
/// peer's JID for one received. A target the cache does not know is sent
/// without a quote rather than failing the send (or, in a DM, guessing the peer
/// and attributing one of our own messages to them); the caller reports that.
/// The copy is not kept, so the quote goes out with an empty one and the
/// receiving client fills the bubble from its own history.
fn whatsapp_quote(reply_to: Option<&str>, chat: &str, authors: &AuthorCache) -> Option<wa::ContextInfo> {
    let id = reply_to?.trim();
    if id.is_empty() {
        return None;
    }
    let participant = authors
        .lock()
        .expect("author cache poisoned")
        .get(&(chat.to_string(), id.to_string()))
        .map(|(a, _)| a.clone())?;
    let mut ctx = wa::ContextInfo::default();
    ctx.stanza_id = Some(id.to_string());
    ctx.participant = Some(participant);
    ctx.quoted_message = MessageField::some(wa::Message::default());
    Some(ctx)
}

/// `emoji == ""` removes a previous reaction (WhatsApp's encoding).
async fn send_reaction_impl(
    sh: &Shared,
    chat: &str,
    target: String,
    target_author: Option<String>,
    emoji: String,
) -> Reply {
    let jid = match parse_jid(chat) {
        Ok(j) => j,
        Err(e) => return reply_err(e),
    };
    // Resolve (author, from_me): explicit arg, else inbound cache, else
    // the chat itself for DMs. Groups with neither are an error.
    let cached = sh.authors.lock().expect("author cache poisoned").get(&(chat.to_string(), target.clone())).cloned();
    let (author, from_me) = match (target_author, cached) {
        (Some(a), _) => {
            let own = is_own(&sh.client(), &a);
            (a, own)
        }
        (None, Some((a, own))) => (a, own),
        (None, None) if !jid.is_group() => (chat.to_string(), false),
        (None, None) => {
            return reply_err("send_reaction: target_author required for group messages not seen since daemon start");
        }
    };
    let mut key = wa::MessageKey::default();
    key.remote_jid = Some(jid.to_string());
    key.from_me = Some(from_me);
    key.id = Some(target);
    key.participant = jid.is_group().then_some(author);
    match sh.client().send_reaction_raw(jid, key, &emoji).await {
        Ok(r) => reply_ok(serde_json::json!({ "message_id": r.message_id.as_str() })),
        Err(e) => reply_err(format!("send_reaction: {e}")),
    }
}

/// Delivery receipts are sent automatically by whatsapp-rust on receipt,
/// so `Delivery` is a successful no-op. `Read` → read receipt, `Viewed`
/// → played receipt (the closest WhatsApp equivalent).
async fn send_receipt_impl(sh: &Shared, chat: &str, kind: ReceiptKind, targets: Vec<String>) -> Reply {
    if targets.is_empty() {
        return reply_err("send_receipt: targets must be non-empty");
    }
    if matches!(kind, ReceiptKind::Delivery) {
        return reply_ok(serde_json::json!({ "sent": false, "note": "delivery receipts are automatic" }));
    }
    let jid = match parse_jid(chat) {
        Ok(j) => j,
        Err(e) => return reply_err(e),
    };
    // Group receipts need the original sender; take it from the cache
    // using the first target (a batch is expected to share one sender).
    let sender: Option<Jid> = if jid.is_group() {
        let hit = sh.authors.lock().expect("author cache poisoned").get(&(chat.to_string(), targets[0].clone())).cloned();
        match hit.and_then(|(s, _)| s.parse::<Jid>().ok()) {
            Some(s) => Some(s),
            None => return reply_err("send_receipt: sender of group message unknown (not seen since daemon start)"),
        }
    } else {
        None
    };
    let ids: Vec<&str> = targets.iter().map(String::as_str).collect();
    let res = match kind {
        ReceiptKind::Read => sh.client().mark_as_read(&jid, sender.as_ref(), &ids).await,
        _ => sh.client().mark_as_played(&jid, sender.as_ref(), &ids).await,
    };
    match res {
        Ok(()) => reply_ok(serde_json::json!({ "sent": true })),
        Err(e) => reply_err(format!("send_receipt: {e}")),
    }
}

/// Read-before-write like messaging_signal: only hit the network when a
/// field actually changes. WhatsApp has one display name (push name), so
/// given + family are joined; `about` maps to the status text.
async fn set_profile_impl(
    client: &Client,
    given: String,
    family: Option<String>,
    about: Option<String>,
    avatar: Option<Attachment>,
) -> Reply {
    let name = match family.as_deref().filter(|f| !f.is_empty()) {
        Some(f) => format!("{given} {f}"),
        None => given,
    };
    let mut changed = false;
    if client.push_name() != name {
        if let Err(e) = client.profile().set_push_name(&name).await {
            return reply_err(format!("set_profile: set_push_name: {e}"));
        }
        changed = true;
    }
    // The current status text isn't cached locally, so it is always
    // written when supplied.
    if let Some(about) = about {
        if let Err(e) = client.profile().set_status_text(&about).await {
            return reply_err(format!("set_profile: set_status_text: {e}"));
        }
        changed = true;
    }
    if let Some(a) = avatar {
        // WhatsApp takes JPEG; the bytes are not transcoded.
        if a.mime != "image/jpeg" {
            return reply_err(format!("set_profile: WhatsApp profile pictures must be image/jpeg, got {}", a.mime));
        }
        let bytes = match a.read().await {
            Ok(b) => b,
            Err(e) => return reply_err(format!("set_profile: avatar: {e}")),
        };
        if let Err(e) = client.profile().set_profile_picture(bytes).await {
            return reply_err(format!("set_profile: set_profile_picture: {e}"));
        }
        changed = true;
    }
    reply_ok(serde_json::json!({ "changed": changed }))
}

/// `Request::GetProfile`: the push name is cached locally; the about text
/// and picture id come from a usync query on our own JID.
async fn get_profile_impl(client: &Client) -> Reply {
    let Some(jid) = client.pn().map(|j| j.to_non_ad()) else {
        return reply_err("get_profile: not paired");
    };
    let info = match client.contacts().get_user_info(&[jid.clone()]).await {
        Ok(mut m) => m.remove(&jid),
        Err(e) => {
            tracing::warn!(error = %e, "whatsapp: get_user_info for self failed");
            None
        }
    };
    reply_ok(serde_json::json!({
        "given_name": client.push_name(),
        "about": info.as_ref().and_then(|i| i.status.clone()),
        "has_avatar": info.as_ref().map(|i| i.picture_id.is_some()),
        "jid": jid.to_string(),
    }))
}

async fn list_groups_impl(client: &Client) -> Reply {
    match client.groups().list_participating().await {
        Ok(map) => {
            let groups: Vec<_> = map
                .iter()
                .map(|g| {
                    serde_json::json!({
                        "chat": g.id.to_string(),
                        "subject": g.subject,
                        "participants": g.participant_count,
                    })
                })
                .collect();
            reply_ok(serde_json::json!({ "groups": groups }))
        }
        Err(e) => reply_err(format!("list_groups: {e}")),
    }
}

// ------------------------------------------- helpers not yet routed

/// `Request::SendMedia`: read each attachment's file and send it through
/// [`send_media_impl`]. The caption goes on the first attachment. Stops at
/// the first failure; the reply is the last send's.
async fn send_media_request(client: &Client, chat: &str, text: String, attachments: Vec<Attachment>, reply_to: Option<&str>, authors: &AuthorCache) -> Reply {
    if attachments.is_empty() {
        return reply_err("send_media: no attachments");
    }
    let mut caption = Some(text).filter(|t| !t.is_empty());
    // The quote rides the first attachment, the one that carries the caption.
    let mut quote = whatsapp_quote(reply_to, chat, authors);
    let quoted = quote.is_some();
    let mut last = reply_err("send_media: nothing sent");
    for a in attachments {
        let (mime, filename, voice_note, duration_secs) =
            (a.mime.clone(), a.filename.clone(), a.voice_note, a.duration_secs);
        let waveform = a.waveform.clone();
        let data = match a.read().await {
            Ok(d) => d,
            Err(e) => return reply_err(format!("send_media: attachment: {e}")),
        };
        last = send_media_impl(client, chat, mime, filename, caption.take(), voice_note, duration_secs, waveform, data, quote.take()).await;
        if last.ok != Some(true) {
            return last;
        }
    }
    if let Some(result) = last.result.as_mut()
        && let Some(obj) = result.as_object_mut()
    {
        obj.insert("quoted".to_string(), serde_json::Value::Bool(quoted));
    }
    last
}

async fn send_media_impl(
    client: &Client,
    chat: &str,
    mime: String,
    filename: Option<String>,
    caption: Option<String>,
    voice_note: bool,
    duration_secs: u32,
    waveform: Vec<u8>,
    data: Vec<u8>,
    quote: Option<wa::ContextInfo>,
) -> Reply {
    let jid = match parse_jid(chat) {
        Ok(j) => j,
        Err(e) => return reply_err(e),
    };
    let (media_type, kind) = if mime.starts_with("image/") {
        (MediaType::Image, 0)
    } else if mime.starts_with("video/") {
        (MediaType::Video, 1)
    } else if mime.starts_with("audio/") {
        (MediaType::Audio, 2)
    } else {
        (MediaType::Document, 3)
    };
    let upload = match client.upload(data, media_type, UploadOptions::default()).await {
        Ok(u) => u,
        Err(e) => return reply_err(format!("send_media: upload: {e}")),
    };
    let mimetype = Some(mime);
    let mut msg = match kind {
        0 => {
            let mut o = ImageOptions::default();
            o.caption = caption;
            o.mimetype = mimetype;
            media::image_message(upload, o)
        }
        1 => {
            let mut o = VideoOptions::default();
            o.caption = caption;
            o.mimetype = mimetype;
            media::video_message(upload, o)
        }
        2 => {
            let mut o = AudioOptions::default();
            o.mimetype = mimetype;
            o.ptt = Some(voice_note);
            o.duration_seconds = Some(duration_secs).filter(|d| *d > 0);
            o.waveform = Some(waveform).filter(|w| !w.is_empty());
            media::audio_message(upload, o)
        }
        _ => {
            let mut o = DocumentOptions::default();
            o.mimetype = mimetype;
            o.file_name = filename;
            o.caption = caption;
            media::document_message(upload, o)
        }
    };
    // The quote rides the payload's own context, which is where WhatsApp reads
    // it from for a media message.
    if let Some(ctx) = quote {
        msg.set_context_info(ctx);
    }
    match client.send_message(jid, msg).await {
        Ok(r) => reply_ok(serde_json::json!({ "message_id": r.message_id.as_str() })),
        Err(e) => reply_err(format!("send_media: {e}")),
    }
}

#[allow(dead_code)]
async fn edit_text_impl(client: &Client, chat: &str, message_id: String, text: String) -> Reply {
    let jid = match parse_jid(chat) {
        Ok(j) => j,
        Err(e) => return reply_err(e),
    };
    let new_content = wa::Message::text(text);
    match client.edit_message_raw(jid, message_id, new_content, Default::default()).await {
        Ok(new_id) => reply_ok(serde_json::json!({ "message_id": new_id.message_id.as_str() })),
        Err(e) => reply_err(format!("edit_text: {e}")),
    }
}

/// Delete-for-everyone of our own message.
#[allow(dead_code)]
async fn delete_impl(client: &Client, chat: &str, message_id: String) -> Reply {
    let jid = match parse_jid(chat) {
        Ok(j) => j,
        Err(e) => return reply_err(e),
    };
    match client.revoke_message_raw(jid, message_id, RevokeType::Sender).await {
        Ok(_) => reply_ok(serde_json::json!({})),
        Err(e) => reply_err(format!("delete: {e}")),
    }
}

#[allow(dead_code)]
async fn create_group_impl(client: &Client, subject: String, participants: Vec<String>) -> Reply {
    let mut members = Vec::with_capacity(participants.len());
    for p in &participants {
        match parse_jid(p) {
            Ok(j) => members.push(GroupParticipantOptions::new(j)),
            Err(e) => return reply_err(e),
        }
    }
    let opts = GroupCreateOptions::builder().subject(subject).participants(members).finish();
    match client.groups().create_group(opts).await {
        Ok(r) => reply_ok(serde_json::json!({ "chat": r.metadata.id.to_string() })),
        Err(e) => reply_err(format!("create_group: {e}")),
    }
}

/// `invite` is a chat.whatsapp.com link or a bare invite code.
#[allow(dead_code)]
async fn join_group_impl(client: &Client, invite: &str) -> Reply {
    match client.groups().join_with_invite_code(invite).await {
        Ok(r) => reply_ok(serde_json::json!({
            "chat": r.group_jid().to_string(),
            "pending_approval": matches!(r, whatsapp_rust::wacore::iq::groups::JoinGroupResult::PendingApproval(_)),
        })),
        Err(e) => reply_err(format!("join_group: {e}")),
    }
}

#[allow(dead_code)]
async fn quit_group_impl(client: &Client, chat: &str) -> Reply {
    let jid = match parse_jid(chat) {
        Ok(j) => j,
        Err(e) => return reply_err(e),
    };
    match client.groups().leave(jid).await {
        Ok(()) => reply_ok(serde_json::json!({})),
        Err(e) => reply_err(format!("quit_group: {e}")),
    }
}

// ---------------------------------------------------------------- replies

fn reply_ok(result: serde_json::Value) -> Reply {
    Reply { id: 0, ok: Some(true), error: None, result: Some(result), chat_push: None, connection_push: None }
}

fn reply_err(err: impl Into<String>) -> Reply {
    Reply { id: 0, ok: Some(false), error: Some(err.into()), result: None, chat_push: None, connection_push: None }
}

#[cfg(test)]
mod nack_tests {
    use super::nack_reason;

    #[test]
    fn explains_known_and_unknown_codes() {
        assert!(nack_reason("463").contains("MissingTcToken"));
        assert!(nack_reason("463").contains("timelock"));
        assert!(nack_reason("479").contains("SmaxInvalid"));
        assert!(nack_reason("503").contains("code 503"));
    }
}

#[cfg(test)]
mod backlog_tests {
    use super::{
        AuthorCache, BACKLOG_CAP, ChatPush, LruCache, Mutex, NonZeroUsize, backlog_take,
        new_backlog, record_if_detached, whatsapp_quote,
    };
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    fn inbound(id: &str) -> ChatPush {
        ChatPush::Inbound {
            chat: "15551234@s.whatsapp.net".into(),
            sender: "15551234@s.whatsapp.net".into(),
            sender_name: Some("Ada".into()),
            text: format!("message {id}"),
            attachments: Vec::new(),
            reply_to: None,
            pub_ts_ms: 1_700_000_000_000,
            message_id: id.into(),
            mentioned: true,
            mentions: Vec::new(),
            from_me: false,
            backlog: false,
        }
    }

    #[test]
    fn a_push_with_no_session_is_replayed_as_backlog() {
        let backlog = new_backlog();
        let attached = Arc::new(AtomicUsize::new(0));
        record_if_detached(&backlog, &attached, &inbound("A"));

        let replayed = backlog_take(&backlog);
        match replayed.as_slice() {
            [
                ChatPush::Inbound {
                    message_id,
                    backlog,
                    ..
                },
            ] => {
                assert_eq!(message_id, "A");
                assert!(*backlog, "a replayed inbound must be flagged backlog");
            }
            other => panic!("expected one replayed inbound, got {other:?}"),
        }
        assert!(
            backlog_take(&backlog).is_empty(),
            "replay must drain the buffer"
        );
    }

    #[test]
    fn an_attached_session_does_not_fill_the_backlog() {
        let backlog = new_backlog();
        let attached = Arc::new(AtomicUsize::new(1));
        record_if_detached(&backlog, &attached, &inbound("A"));
        assert!(backlog_take(&backlog).is_empty());
    }

    #[test]
    fn the_backlog_keeps_the_cap_and_drops_the_oldest() {
        let backlog = new_backlog();
        let attached = Arc::new(AtomicUsize::new(0));
        for n in 0..BACKLOG_CAP + 5 {
            record_if_detached(&backlog, &attached, &inbound(&n.to_string()));
        }
        let replayed = backlog_take(&backlog);
        assert_eq!(replayed.len(), BACKLOG_CAP);
        match (replayed.first(), replayed.last()) {
            (
                Some(ChatPush::Inbound {
                    message_id: first, ..
                }),
                Some(ChatPush::Inbound {
                    message_id: last, ..
                }),
            ) => {
                assert_eq!(first, "5", "the oldest entries are the ones evicted");
                assert_eq!(last, &(BACKLOG_CAP + 4).to_string());
            }
            _ => panic!("unexpected backlog contents"),
        }
    }

    const GROUP: &str = "120363098765432100@g.us";
    const MEMBER: &str = "551199887766@s.whatsapp.net";

    fn cache() -> AuthorCache {
        Mutex::new(LruCache::new(NonZeroUsize::new(8).expect("nonzero")))
    }

    #[test]
    fn a_known_message_is_quoted_with_its_sender() {
        let c = cache();
        c.lock()
            .expect("cache")
            .put((GROUP.to_string(), "3EB0ABC".into()), (MEMBER.into(), false));
        let ctx = whatsapp_quote(Some("3EB0ABC"), GROUP, &c).expect("a quote");
        assert_eq!(ctx.stanza_id.as_deref(), Some("3EB0ABC"));
        assert_eq!(ctx.participant.as_deref(), Some(MEMBER));
        // the receiving client fills the bubble from its own copy
        assert!(ctx.quoted_message.is_set());
        assert_eq!(
            ctx.quoted_message.as_option().and_then(|m| m.conversation.as_deref()),
            None
        );
    }

    #[test]
    fn a_direct_message_quotes_its_cached_sender() {
        let c = cache();
        c.lock().expect("cache").put(
            (MEMBER.to_string(), "3EB0ABC".into()),
            (MEMBER.into(), false),
        );
        let ctx = whatsapp_quote(Some("3EB0ABC"), MEMBER, &c).expect("a quote");
        assert_eq!(ctx.participant.as_deref(), Some(MEMBER));
    }

    #[test]
    fn a_direct_message_quotes_our_own_message_with_our_jid() {
        const OWN: &str = "15550000@s.whatsapp.net";
        let c = cache();
        c.lock()
            .expect("cache")
            .put((MEMBER.to_string(), "3EB0OWN".into()), (OWN.into(), true));
        let ctx = whatsapp_quote(Some("3EB0OWN"), MEMBER, &c).expect("a quote");
        assert_eq!(
            ctx.participant.as_deref(),
            Some(OWN),
            "our own message must not be attributed to the peer"
        );
    }

    #[test]
    fn an_unknown_direct_message_is_sent_without_a_quote() {
        let c = cache();
        assert!(whatsapp_quote(Some("3EB0ABC"), MEMBER, &c).is_none());
    }

    #[test]
    fn an_unknown_group_message_is_sent_without_a_quote() {
        let c = cache();
        assert!(whatsapp_quote(Some("3EB0ABC"), GROUP, &c).is_none());
    }

    #[test]
    fn no_target_and_an_empty_target_quote_nothing() {
        let c = cache();
        assert!(whatsapp_quote(None, MEMBER, &c).is_none());
        assert!(whatsapp_quote(Some("  "), MEMBER, &c).is_none());
    }
}
