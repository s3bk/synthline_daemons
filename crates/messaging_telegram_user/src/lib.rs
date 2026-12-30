//! messaging_telegram_user — grammers-rs-backed daemon (MTProto
//! user flavor) that speaks `messaging_protocol` over a
//! Unix-domain socket. Registers a real user account via
//! SMS/voice-code + optional cloud-2FA, no Telegram app running
//! anywhere.
//!
//! Runs alongside — but exclusive with — `messaging_telegram_bot`
//! (teloxide Bot API): both share the same telegram.sock path, so
//! the operator picks one flavor per instance at boot.
//!
//! Registration is two-phase:
//!   Register        → auth.sendCode (SMS/call); daemon parks a
//!                     grammers `LoginToken` in PendingConfirmation
//!   RegisterConfirm → client.sign_in(&token, code); on
//!                     `SignInError::PasswordRequired`, retries via
//!                     client.check_password(pw_token, pw_2fa). A failed
//!                     confirm (wrong code, missing/wrong 2FA password)
//!                     leaves the registration pending so the caller can
//!                     simply call register_confirm again.
//!
//! Env (no app-specific paths are hardcoded):
//!   MESSAGING_TELEGRAM_SOCKET    unix socket path
//!   MESSAGING_TG_SESSION_PATH    grammers session SQLite path
//!   MESSAGING_TG_API_ID          boot-time rehydrate (optional)
//!   MESSAGING_TG_MEDIA_DIR       where inbound attachments are written
//!                                (default: $TMPDIR/messaging_telegram_user_media)
//!
//! Op status:
//!   Ping, Register, RegisterConfirm, SendText (reply_to, mentions),
//!   SendMedia, EditText, Delete, SendReaction, SendReceipt,
//!   ListGroups, CreateGroup, JoinGroup, QuitGroup — implemented.
//!   SignalLink, LookupUsername — signal-only, "not supported".
//!
//! Inbound → ChatPush: Inbound (with attachments), Edited, Deleted,
//! Reaction. GroupEvent is not emitted yet.
//!
//! Every call into grammers that could not be compile-checked against
//! git master when this file was written is tagged `GRAMMERS?` —
//! `grep -n 'GRAMMERS?'` after the first `cargo check` and adjust.

use grammers_client::client::{LoginToken, UpdatesConfiguration};
use grammers_client::message::{InputMessage, InputReactions};
use grammers_client::peer::Peer; // GRAMMERS?: module path
use grammers_client::session::types::PeerRef;
use grammers_client::tl; // GRAMMERS?: re-export of grammers_tl_types
use grammers_client::update::{Message as UpdateMessage, Update};
use grammers_client::{Client, SenderPool, SignInError};
use messaging_protocol::{
    resolve_placeholders, Attachment, AttachmentData, AttachmentRef, AttachmentResult, ChatPush,
    Envelope, Group, Mention, ReceiptKind,
    RegisterConfirmExt, Slot,
    RegisterExt, Reply, Request, TelegramRegisterConfirmExt, TelegramRegisterExt,
    TelegramUserRegisterConfirmExt, TelegramUserRegisterExt, PROTOCOL_VERSION,
};
mod session;
use session::RusqliteSession;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, mpsc, Mutex};

/// grammers's SenderPool.updates receiver. Uncloneable: exactly one
/// task (the update poller) may own it.
type UpdatesRx = mpsc::UnboundedReceiver<grammers_client::session::updates::UpdatesLike>;

/// bot-API channel/supergroup dialog ids are `-(10^12 + channel_id)`.
const CHANNEL_OFFSET: i64 = 1_000_000_000_000;

// ───────────────────────── shared state ─────────────────────────

#[derive(Clone, Copy)]
struct PeerEntry {
    peer_ref: PeerRef,
}

/// Process-wide state that isn't registration state.
struct Inner {
    /// bot_api_dialog_id → PeerRef. Filled from inbound updates and
    /// from the dialog list (`warm_peer_cache`). grammers's send ops
    /// need a `PeerRef` (id + access hash); the wire only carries ids.
    peers: Mutex<HashMap<i64, PeerEntry>>,
    /// bot_api_dialog_id → "@username", for SendText `mentions`.
    handles: Mutex<HashMap<i64, String>>,
    /// (chat, msg_id) → {(sender, emoji)} last seen, to turn
    /// aggregate UpdateMessageReactions into per-transition pushes.
    reactions: Mutex<HashMap<(i64, i32), HashSet<(i64, String)>>>,
    /// Our own bot_api id; own echoes (messages, reactions) are not pushed.
    self_id: AtomicI64,
    /// Unix secs of the last dialog-list refresh (rate limit).
    last_warm: AtomicU64,
    media_dir: PathBuf,
    push_tx: broadcast::Sender<ChatPush>,
    /// Pacing and rate-limit retry for outbound sends.
    queue: messaging_queue::SendQueue,
}
type Shared = Arc<Inner>;

/// Daemon-wide registration state. PendingConfirmation parks the
/// client, login token and the (single-owner) updates receiver between
/// Register and RegisterConfirm.
#[allow(dead_code)]
enum RegState {
    Unregistered,
    PendingConfirmation {
        client: Client,
        token: LoginToken,
        api_hash: String,
        updates_rx: UpdatesRx,
    },
    Registered(Client),
}
type StateHandle = Arc<Mutex<RegState>>;

fn socket_path() -> PathBuf {
    std::env::var("MESSAGING_TELEGRAM_SOCKET")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/run/messaging_telegram/telegram.sock"))
}

fn session_path() -> PathBuf {
    std::env::var("MESSAGING_TG_SESSION_PATH")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/var/lib/messaging_telegram_user/session"))
}

fn media_dir() -> PathBuf {
    std::env::var("MESSAGING_TG_MEDIA_DIR")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("messaging_telegram_user_media"))
}

// ───────────────────────── client bootstrap ─────────────────────────

async fn build_client(session: Arc<RusqliteSession>, api_id: i32) -> (Client, UpdatesRx) {
    let SenderPool {
        runner,
        updates,
        handle,
    } = SenderPool::new(session, api_id);
    tokio::spawn(runner.run());
    (Client::new(handle), updates)
}

async fn try_load_registered(api_id: i32) -> Option<(Client, UpdatesRx)> {
    let session_arc = Arc::new(RusqliteSession::open(session_path()).ok()?);
    let (client, updates) = build_client(session_arc, api_id).await;
    match client.is_authorized().await {
        Ok(true) => Some((client, updates)),
        _ => None,
    }
}

/// Everything that should happen once a client is authorized, whether
/// via boot rehydrate or RegisterConfirm: remember our own id, start
/// the update poller, and prefetch dialogs so outbound ops work for
/// peers we haven't received a message from yet.
async fn on_authorized(client: &Client, updates_rx: UpdatesRx, sh: &Shared) {
    match client.get_me().await {
        Ok(me) => sh
            .self_id
            .store(me.id().bot_api_dialog_id(), Ordering::Relaxed),
        Err(e) => tracing::warn!(error = %e, "telegram_user: get_me failed; own echoes may leak"),
    }
    spawn_update_poller(client.clone(), updates_rx, sh.clone());
    let (c, s) = (client.clone(), sh.clone());
    tokio::spawn(async move { warm_peer_cache(&s, &c).await });
}

// ───────────────────────── peer cache ─────────────────────────

/// Composable display name for a peer: name (first_name for users,
/// title for groups/channels) plus "@username" when present. Returns
/// `None` when neither is available. The client stores it as the
/// contact's display name so a UI can show a human-readable name for
/// Telegram senders.
fn peer_display_name(peer: &Peer) -> Option<String> {
    let name = peer.name().map(str::trim).filter(|s| !s.is_empty());
    let uname = peer.username().map(str::trim).filter(|s| !s.is_empty());
    match (name, uname) {
        (Some(n), Some(u)) => Some(format!("{n} (@{u})")),
        (Some(n), None) => Some(n.to_string()),
        (None, Some(u)) => Some(format!("@{u}")),
        (None, None) => None,
    }
}

async fn cache_peer(sh: &Shared, peer: &Peer) {
    // GRAMMERS?: Peer::to_ref (async, Option), Peer::id, Peer::username
    if let Some(peer_ref) = peer.to_ref().await {
        let id = peer.id().bot_api_dialog_id();
        sh.peers.lock().await.insert(id, PeerEntry { peer_ref });
        if let Some(u) = peer.username() {
            sh.handles.lock().await.insert(id, format!("@{u}"));
        }
    }
}

/// Walk the dialog list and cache every peer. Rate-limited to once per
/// 30s unless `force`d via `sh.last_warm.store(0, ..)`.
async fn warm_peer_cache(sh: &Shared, client: &Client) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let last = sh.last_warm.load(Ordering::Relaxed);
    if last != 0 && now.saturating_sub(last) < 30 {
        return;
    }
    sh.last_warm.store(now, Ordering::Relaxed);

    let mut dialogs = client.iter_dialogs(); // GRAMMERS?
    let mut n = 0usize;
    loop {
        match dialogs.next().await {
            Ok(Some(d)) => {
                cache_peer(sh, d.peer()).await; // GRAMMERS?: Dialog::peer()
                n += 1;
            }
            Ok(None) => break,
            Err(e) => {
                tracing::warn!(error = %e, "telegram_user: dialog walk failed");
                break;
            }
        }
    }
    tracing::info!(dialogs = n, "telegram_user: peer cache warmed");
}

/// Resolve a wire chat id (decimal bot_api_dialog_id) to a PeerRef,
/// refreshing from the dialog list once on a miss.
async fn get_peer(sh: &Shared, client: &Client, chat: &str) -> Result<PeerRef, String> {
    let id: i64 = chat
        .parse()
        .map_err(|_| format!("chat {chat:?} is not a telegram dialog id (decimal i64)"))?;
    if let Some(e) = sh.peers.lock().await.get(&id) {
        return Ok(e.peer_ref);
    }
    warm_peer_cache(sh, client).await;
    sh.peers
        .lock()
        .await
        .get(&id)
        .map(|e| e.peer_ref)
        .ok_or_else(|| format!("peer {id} not found in dialogs or inbound history"))
}

fn parse_msg_id(s: &str, what: &str) -> Result<i32, String> {
    s.parse().map_err(|e| format!("{what} {s:?} is not an i32 message id: {e}"))
}

// ───────────────────────── inbound updates ─────────────────────────

fn spawn_update_poller(client: Client, updates_rx: UpdatesRx, sh: Shared) {
    tokio::spawn(async move {
        let mut stream = client
            .stream_updates(updates_rx, UpdatesConfiguration::default())
            .await;
        loop {
            match stream.next().await {
                Ok(update) => {
                    for push in translate_update(&client, &sh, &update).await {
                        let _ = sh.push_tx.send(push);
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "telegram_user: update stream error; retrying in 5s");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    });
}

/// Mention spans from a message's entities (UTF-16 offsets -> char offsets).
/// `MentionName` carries the user id directly. A plain `@username` mention
/// is resolved through the handle cache (the same map `SendText.mentions`
/// uses), falling back to the literal `@username` when that user is unknown;
/// the id is then not usable as a `SendText` mention, but still tells the
/// model who was addressed.
async fn tg_mentions(
    sh: &Shared,
    text: &str,
    entities: Option<&Vec<tl::enums::MessageEntity>>,
) -> Vec<Mention> {
    use messaging_protocol::utf16_to_char_offset;
    let Some(entities) = entities else { return Vec::new() };
    let self_id = sh.self_id.load(Ordering::Relaxed);
    let handles = sh.handles.lock().await;
    let mut out = Vec::new();
    for e in entities {
        let (offset, length, id) = match e {
            tl::enums::MessageEntity::MentionName(m) => (m.offset, m.length, Some(m.user_id)),
            tl::enums::MessageEntity::Mention(m) => (m.offset, m.length, None),
            _ => continue,
        };
        let (Some(start), Some(end)) = (
            utf16_to_char_offset(text, offset.max(0) as usize),
            utf16_to_char_offset(text, (offset + length).max(0) as usize),
        ) else {
            continue;
        };
        let id = match id {
            Some(id) => id,
            None => {
                let handle: String = text.chars().skip(start).take(end - start).collect();
                match handles.iter().find(|(_, h)| h.eq_ignore_ascii_case(&handle)) {
                    Some((id, _)) => *id,
                    None => {
                        // The entity range is sender-controlled: only a
                        // well-formed @username is passed on.
                        let name = handle.strip_prefix('@').unwrap_or("");
                        if (1..=64).contains(&name.len())
                            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                        {
                            out.push(Mention { start, len: end - start, id: handle, is_self: false });
                        }
                        continue;
                    }
                }
            }
        };
        out.push(Mention { start, len: end - start, id: id.to_string(), is_self: id == self_id });
    }
    out
}

async fn translate_update(client: &Client, sh: &Shared, update: &Update) -> Vec<ChatPush> {
    match update {
        Update::NewMessage(m) => {
            // Our own sends come back as updates; the agent already knows.
            if m.outgoing() {
                return Vec::new();
            }
            let chat = m.peer_id().bot_api_dialog_id().to_string();
            let sender = m
                .sender_id()
                .map(|p| p.bot_api_dialog_id().to_string())
                .unwrap_or_else(|| chat.clone());
            let sender_name = m.sender().and_then(|p| peer_display_name(&p));
            if let Some(peer) = m.sender() {
                cache_peer(sh, &peer).await;
            }
            if let Some(peer) = m.peer() {
                cache_peer(sh, &peer).await;
            }
            let saved = save_attachments(client, sh, m, &chat).await;
            let attachments = saved.iter().map(|s| s.aref.clone()).collect();
            let text = m.text().to_string();
            let mentions = tg_mentions(sh, &text, m.fmt_entities()).await;
            let inbound = ChatPush::Inbound {
                chat,
                sender,
                sender_name,
                text,
                attachments,
                reply_to: m.reply_to_message_id().map(|i| i.to_string()),
                pub_ts_ms: m.date().timestamp_millis().max(0) as u64,
                message_id: m.id().to_string(),
                mentioned: m.mentioned(), // GRAMMERS?
                mentions,
                from_me: false,
                backlog: false,
            };
            message_pushes(inbound, saved)
        }
        Update::MessageEdited(m) => {
            if m.outgoing() {
                return Vec::new();
            }
            vec![ChatPush::Edited {
                chat: m.peer_id().bot_api_dialog_id().to_string(),
                target: m.id().to_string(),
                text: m.text().to_string(),
            }]
        }
        Update::MessageDeleted(d) => {
            // GRAMMERS?: MessageDeletion::{channel_id, messages}.
            // Only channels/supergroups report the chat on deletes;
            // for DMs and basic groups Telegram omits it, so `chat`
            // is "" and consumers must match on `target` alone.
            let chat = d
                .channel_id()
                .map(|id| (-(CHANNEL_OFFSET + id)).to_string())
                .unwrap_or_default();
            d.messages()
                .iter()
                .map(|id| ChatPush::Deleted {
                    chat: chat.clone(),
                    target: id.to_string(),
                })
                .collect()
        }
        Update::Raw(raw) => translate_reaction(sh, &raw.raw).await, // GRAMMERS?: Raw.raw
        _ => Vec::new(),
    }
}

/// tl Peer → bot_api dialog id.
fn wire_peer_id(p: &tl::enums::Peer) -> i64 {
    match p {
        tl::enums::Peer::User(u) => u.user_id,
        tl::enums::Peer::Chat(c) => -c.chat_id,
        tl::enums::Peer::Channel(c) => -(CHANNEL_OFFSET + c.channel_id),
    }
}

fn reaction_emoji(r: &tl::enums::Reaction) -> Option<String> {
    match r {
        tl::enums::Reaction::Emoji(e) => Some(e.emoticon.clone()),
        tl::enums::Reaction::CustomEmoji(c) => Some(format!("custom:{}", c.document_id)),
        _ => None,
    }
}

/// Turn `UpdateMessageReactions` (an aggregate with a recent-reactors
/// list) into one `Reaction` push per (sender, emoji) transition by
/// diffing against the last list we saw for that message.
///
/// Limits: Telegram only lists reactors in DMs/small groups and caps
/// `recent_reactions`; removals are only inferred when the list is
/// complete (its length equals the summed per-emoji counts).
async fn translate_reaction(sh: &Shared, upd: &tl::enums::Update) -> Vec<ChatPush> {
    // GRAMMERS?: variant/field names below follow the TL schema
    // (updateMessageReactions, messageReactions, messagePeerReaction).
    let tl::enums::Update::MessageReactions(u) = upd else {
        return Vec::new();
    };
    let chat_id = wire_peer_id(&u.peer);
    let tl::enums::MessageReactions::Reactions(r) = &u.reactions;
    let Some(recent) = &r.recent_reactions else {
        return Vec::new();
    };

    let total: i32 = r
        .results
        .iter()
        .map(|rc| {
            let tl::enums::ReactionCount::Count(c) = rc;
            c.count
        })
        .sum();
    let complete = recent.len() as i32 >= total;

    let me = sh.self_id.load(Ordering::Relaxed);
    let mut now_set: HashSet<(i64, String)> = HashSet::new();
    let mut ts: HashMap<(i64, String), u64> = HashMap::new();
    for pr in recent {
        let tl::enums::MessagePeerReaction::Reaction(pr) = pr;
        let sender = wire_peer_id(&pr.peer_id);
        if sender == me {
            continue;
        }
        if let Some(e) = reaction_emoji(&pr.reaction) {
            ts.insert((sender, e.clone()), (pr.date.max(0) as u64) * 1000);
            now_set.insert((sender, e));
        }
    }

    let key = (chat_id, u.msg_id);
    let mut map = sh.reactions.lock().await;
    let prev = map.get(&key).cloned().unwrap_or_default();
    let mut out = Vec::new();
    let chat = chat_id.to_string();
    for (sender, emoji) in now_set.difference(&prev) {
        out.push(ChatPush::Reaction {
            chat: chat.clone(),
            sender: sender.to_string(),
            target: u.msg_id.to_string(),
            emoji: emoji.clone(),
            remove: false,
            pub_ts_ms: ts.get(&(*sender, emoji.clone())).copied().unwrap_or(0),
        });
    }
    if complete {
        for (sender, emoji) in prev.difference(&now_set) {
            out.push(ChatPush::Reaction {
                chat: chat.clone(),
                sender: sender.to_string(),
                target: u.msg_id.to_string(),
                emoji: emoji.clone(),
                remove: true,
                pub_ts_ms: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0),
            });
        }
        map.insert(key, now_set);
    } else {
        // Truncated list: only ever grow our view, never infer removals.
        let mut merged = prev;
        merged.extend(now_set);
        map.insert(key, merged);
    }
    // Bound memory: forget old entries wholesale if the map balloons.
    if map.len() > 10_000 {
        map.clear();
    }
    out
}

/// Download photo/document media of an inbound message into
/// `media_dir` and pair it with the outcome of that download.
///
/// The `AttachmentRef` travels on the `Inbound` push; the matching
/// `ChatPush::AttachmentDownloaded` follows immediately after it (see
/// [`message_pushes`]) carrying the real byte size and the local path.
/// A failed download is announced too, as `AttachmentResult::Err`: the
/// protocol promises exactly one completion per announced
/// `attachment_id`, so skipping it would leave the agent waiting
/// forever. Same contract as `messaging_signal`.
async fn save_attachments(
    client: &Client,
    sh: &Shared,
    m: &UpdateMessage,
    chat: &str,
) -> Vec<SavedAttachment> {
    use grammers_client::media::Media; // GRAMMERS?: module path / variants
    let Some(media) = m.media() else {
        return Vec::new();
    };
    let (mime, filename, ext) = match &media {
        Media::Photo(_) => ("image/jpeg".to_string(), None, "jpg".to_string()),
        Media::Document(d) => {
            let mime = d
                .mime_type()
                .unwrap_or("application/octet-stream")
                .to_string();
            let name = d.name().unwrap_or_default().to_string();
            let name = if name.is_empty() { None } else { Some(name) };
            let ext = name
                .as_deref()
                .and_then(|n| n.rsplit_once('.').map(|(_, e)| e.to_string()))
                .unwrap_or_else(|| "bin".to_string());
            (mime, name, ext)
        }
        _ => return Vec::new(),
    };
    // Synthesize a stable per-message attachment id. Telegram allows
    // multiple attachments per message in principle but grammers
    // exposes at most one Media per UpdateMessage, so index 0 works.
    let aref = AttachmentRef {
        attachment_id: format!("{}:0", m.id()),
        mime,
        filename,
        size: None,
        voice_note: false,
    };
    if let Err(e) = std::fs::create_dir_all(&sh.media_dir) {
        tracing::warn!(error = %e, "telegram_user: media dir create failed");
        return vec![SavedAttachment::failed(
            aref,
            format!("media dir create failed: {e}"),
        )];
    }
    let path = sh.media_dir.join(format!("{}_{}.{}", chat, m.id(), ext));
    if let Err(e) = client.download_media(&media, &path).await {
        // GRAMMERS?: Client::download_media(&Media, impl AsRef<Path>)
        tracing::warn!(error = %e, "telegram_user: attachment download failed");
        return vec![SavedAttachment::failed(
            aref,
            format!("download failed: {e}"),
        )];
    }
    vec![SavedAttachment::downloaded(aref, &path)]
}

/// An announced `AttachmentRef` plus the outcome of its download.
struct SavedAttachment {
    aref: AttachmentRef,
    result: AttachmentResult,
}

impl SavedAttachment {
    /// Downloaded to `path`: report the real size and hand the agent the
    /// file on disk.
    fn downloaded(mut aref: AttachmentRef, path: &Path) -> Self {
        aref.size = std::fs::metadata(path).ok().map(|m| m.len());
        let result = AttachmentResult::Ok {
            data: AttachmentData::Path {
                path: path.display().to_string(),
            },
        };
        Self { aref, result }
    }

    /// Download failed: still announce the ref, with the error, so the
    /// agent gets exactly one completion for it.
    fn failed(aref: AttachmentRef, error: String) -> Self {
        Self {
            aref,
            result: AttachmentResult::Err { error },
        }
    }
}

/// The pushes for one inbound message: the `Inbound` itself, then one
/// `AttachmentDownloaded` per attachment it announced. `chat` and
/// `message_id` are copied from the inbound, so the two lists cannot
/// drift apart and every announced `attachment_id` gets exactly one
/// completion, success or failure.
fn message_pushes(inbound: ChatPush, saved: Vec<SavedAttachment>) -> Vec<ChatPush> {
    let key = match &inbound {
        ChatPush::Inbound {
            chat, message_id, ..
        } => Some((chat.clone(), message_id.clone())),
        _ => None,
    };
    let Some((chat, message_id)) = key else {
        return vec![inbound];
    };
    let mut out = Vec::with_capacity(1 + saved.len());
    out.push(inbound);
    out.extend(saved.into_iter().map(|s| ChatPush::AttachmentDownloaded {
        chat: chat.clone(),
        message_id: message_id.clone(),
        attachment_id: s.aref.attachment_id,
        mime: s.aref.mime,
        result: s.result,
    }));
    out
}

// ───────────────────────── socket server ─────────────────────────

#[tokio::main]
pub async fn daemon_main() -> anyhow::Result<()> {
    messaging_log::init("telegram", &socket_path());

    let (push_tx, _) = broadcast::channel::<ChatPush>(256);
    let sh: Shared = Arc::new(Inner {
        peers: Mutex::new(HashMap::new()),
        handles: Mutex::new(HashMap::new()),
        reactions: Mutex::new(HashMap::new()),
        self_id: AtomicI64::new(0),
        last_warm: AtomicU64::new(0),
        media_dir: media_dir(),
        push_tx,
        queue: messaging_queue::SendQueue::from_env(),
    });

    // Boot-time rehydrate is opt-in: only if api_id is on env and the
    // session at $MESSAGING_TG_SESSION_PATH is authorized. Fresh
    // installs start Unregistered and wait for a Register op.
    let boot = match std::env::var("MESSAGING_TG_API_ID")
        .ok()
        .and_then(|s| s.parse::<i32>().ok())
    {
        Some(id) => try_load_registered(id).await,
        None => None,
    };

    let state: StateHandle = Arc::new(Mutex::new(match boot {
        Some((c, updates_rx)) => {
            tracing::info!("grammers session loaded (registered)");
            on_authorized(&c, updates_rx, &sh).await;
            RegState::Registered(c)
        }
        None => {
            tracing::info!(
                "no valid session; daemon accepts Register op to provision an mtproto user"
            );
            RegState::Unregistered
        }
    }));

    let path = socket_path();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    let _ = std::fs::remove_file(&path);
    let listener = UnixListener::bind(&path)?;
    tracing::info!(?path, "messaging_telegram_user listening");

    loop {
        let (sock, _addr) = listener.accept().await?;
        let (state, sh) = (state.clone(), sh.clone());
        tokio::spawn(async move {
            if let Err(e) = handle_client(sock, state, sh).await {
                tracing::warn!(error = %e, "client task ended with error");
            }
        });
    }
}

async fn set_profile_impl(
    client: &Client,
    given_name: String,
    family_name: Option<String>,
    about: Option<String>,
    emoji: Option<String>,
    avatar: Option<Attachment>,
) -> Reply {
    let res = client
        .invoke(&tl::functions::account::UpdateProfile {
            first_name: Some(given_name),
            last_name: family_name,
            about,
        })
        .await;
    if let Err(e) = res {
        return reply_err(format!("set_profile: {e}"));
    }
    let mut avatar_set = false;
    if let Some(a) = avatar {
        let filename = a
            .filename
            .clone()
            .filter(|f| !f.is_empty())
            .unwrap_or_else(|| match a.mime.as_str() {
                "image/png" => "avatar.png".to_string(),
                _ => "avatar.jpg".to_string(),
            });
        let bytes = match a.read().await {
            Ok(b) if !b.is_empty() => b,
            Ok(_) => return reply_err("set_profile: avatar is empty"),
            Err(e) => return reply_err(format!("set_profile: avatar: {e}")),
        };
        let size = bytes.len();
        let uploaded = match client
            .upload_stream(&mut std::io::Cursor::new(bytes), size, filename)
            .await
        {
            Ok(u) => u,
            Err(e) => return reply_err(format!("set_profile: avatar upload: {e}")),
        };
        let res = client
            .invoke(&tl::functions::photos::UploadProfilePhoto {
                fallback: false,
                bot: None,
                file: Some(uploaded.raw),
                video: None,
                video_start_ts: None,
                video_emoji_markup: None,
            })
            .await;
        if let Err(e) = res {
            return reply_err(format!("set_profile: avatar: {e}"));
        }
        avatar_set = true;
    }
    reply_ok(serde_json::json!({
        // Telegram doesn't tell us whether anything actually changed.
        "changed": true,
        "emoji_ignored": emoji.is_some(),
        "avatar_set": avatar_set,
    }))
}

/// `Request::GetProfile`: names and username from `getMe`, the bio from
/// `users.getFullUser`.
async fn get_profile_impl(client: &Client) -> Reply {
    let me = match client.get_me().await {
        Ok(u) => u,
        Err(e) => return reply_err(format!("get_profile: get_me: {e}")),
    };
    let full = client
        .invoke(&tl::functions::users::GetFullUser { id: tl::enums::InputUser::UserSelf })
        .await;
    let (about, has_avatar) = match full {
        Ok(tl::enums::users::UserFull::Full(f)) => match f.full_user {
            tl::enums::UserFull::Full(u) => (u.about, u.profile_photo.is_some()),
        },
        Err(e) => {
            tracing::warn!(error = %e, "telegram_user: get_full_user failed");
            (None, false)
        }
    };
    reply_ok(serde_json::json!({
        "given_name": me.first_name(),
        "family_name": me.last_name(),
        "username": me.username(),
        "about": about,
        "has_avatar": has_avatar,
    }))
}

async fn handle_client(sock: UnixStream, state: StateHandle, sh: Shared) -> anyhow::Result<()> {
    let (read_half, write_half) = sock.into_split();

    // One mpsc writer: replies and pushes fan into one queue so they
    // don't contend on the socket half.
    let (write_tx, mut write_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let mut push_rx = sh.push_tx.subscribe();
    let push_forwarder_tx = write_tx.clone();
    tokio::spawn(async move {
        loop {
            let push = match push_rx.recv().await {
                Ok(p) => p,
                // A slow client lost some pushes; keep forwarding the rest.
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(dropped = n, "telegram_user: push receiver lagged");
                    continue;
                }
                Err(broadcast::error::RecvError::Closed) => break,
            };
            let mut reply = reply_blank();
            reply.chat_push = Some(push);
            let bytes = match messaging_protocol::encode_frame(&reply) {
                Ok(b) => b,
                Err(_) => continue,
            };
            if push_forwarder_tx.send(bytes).is_err() {
                break;
            }
        }
    });
    tokio::spawn(async move {
        let mut write_half = write_half;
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
        let (state, sh, write_tx) = (state.clone(), sh.clone(), write_tx.clone());
        tokio::spawn(async move {
            let mut reply = dispatch(payload, state, sh).await;
            reply.id = id;
            match messaging_protocol::encode_frame(&reply) {
                Ok(bytes) => {
                    let _ = write_tx.send(bytes);
                }
                Err(e) => tracing::warn!(error = %e, id, "telegram_user: reply not encodable"),
            }
        });
    }
    Ok(())
}

// ───────────────────────── dispatch ─────────────────────────

async fn dispatch(req: Request, state: StateHandle, sh: Shared) -> Reply {
    match req {
        // `protocol` is required by IpcClient::check_protocol.
        Request::Ping => reply_ok(serde_json::json!({
            "pong": true,
            "backend": "telegram_user",
            "protocol": PROTOCOL_VERSION,
            "link": match &*state.lock().await {
                RegState::Unregistered => "unlinked",
                RegState::PendingConfirmation { .. } => "linking",
                RegState::Registered(_) => "linked",
            },
        })),
        Request::Register { identity, ext } => dispatch_register(state, identity, ext).await,
        Request::RegisterConfirm { code, ext } => {
            dispatch_register_confirm(state, code, ext, sh).await
        }
        Request::SignalLink { .. } => reply_err("signal_link: not supported (signal-only)"),
        Request::LookupUsername { .. } => {
            reply_err("lookup_username: not supported (signal-only)")
        }
        other => {
            let Some(client) = current_client(&state).await else {
                return reply_err("telegram_user not registered");
            };
            dispatch_registered(other, client, sh).await
        }
    }
}

async fn dispatch_registered(req: Request, client: Client, sh: Shared) -> Reply {
    match req {
        Request::SendText {
            chat,
            text,
            reply_to,
            mentions,
            mention_spans,
            tokens,
            ..
        } => {
            let text = messaging_protocol::TokenUsage::append_to(tokens, text);
            let key = chat.clone();
            let sh2 = sh.clone();
            sh.queue
                .send(&key, move || {
                    let (client, sh, chat, text, reply_to, mentions, mention_spans) = (
                        client.clone(),
                        sh2.clone(),
                        chat.clone(),
                        text.clone(),
                        reply_to.clone(),
                        mentions.clone(),
                        mention_spans.clone(),
                    );
                    async move {
                        send_text_impl(&client, &sh, chat, text, reply_to, mentions, mention_spans).await
                    }
                })
                .await
        }
        Request::SendMedia {
            chat,
            text,
            attachments,
            reply_to,
            // No `note` on Telegram: the caption is all the receiver sees.
            ..
        } => {
            let key = chat.clone();
            let sh2 = sh.clone();
            sh.queue
                .send(&key, move || {
                    let (client, sh, chat, text, attachments, reply_to) = (
                        client.clone(),
                        sh2.clone(),
                        chat.clone(),
                        text.clone(),
                        attachments.clone(),
                        reply_to.clone(),
                    );
                    async move {
                        send_media_impl(&client, &sh, chat, text, attachments, reply_to).await
                    }
                })
                .await
        }
        Request::EditText { chat, target, text } => {
            edit_text_impl(&client, &sh, chat, target, text).await
        }
        Request::Delete { chat, target } => delete_impl(&client, &sh, chat, target).await,
        Request::SendReaction {
            chat,
            target,
            target_author: _, // signal-only
            emoji,
            remove,
        } => send_reaction_impl(&client, &sh, chat, target, emoji, remove).await,
        Request::SendReceipt {
            chat,
            kind,
            targets,
        } => send_receipt_impl(&client, &sh, chat, kind, targets).await,
        Request::ListGroups => list_groups_impl(&client, &sh).await,
        Request::CreateGroup { name, members } => {
            create_group_impl(&client, &sh, name, members).await
        }
        Request::JoinGroup { invite } => join_group_impl(&client, &sh, invite).await,
        Request::QuitGroup { chat } => quit_group_impl(&client, &sh, chat).await,
        Request::SetProfile { given_name, family_name, about, emoji, avatar } => {
            set_profile_impl(&client, given_name, family_name, about, emoji, avatar).await
        }
        Request::GetProfile => get_profile_impl(&client).await,
        // Handled before this function is reached.
        Request::Ping
        | Request::Register { .. }
        | Request::RegisterConfirm { .. }
        | Request::SignalLink { .. }
        | Request::LookupUsername { .. } => reply_err("internal: misrouted op"),
        Request::ListUsers => reply_err("list_users: this backend has no user directory"),
        Request::SubmitCaptcha { .. } => {
            reply_err("submit_captcha: only signal has send-time captchas")
        }
        Request::CreatePoll { .. } => reply_err("create_poll: not supported (signal-only)"),
        Request::VotePoll { .. } => reply_err("vote_poll: not supported (signal-only)"),
        Request::TerminatePoll { .. } => reply_err("terminate_poll: not supported (signal-only)"),
    }
}

// ───────────────────────── registration ─────────────────────────

async fn dispatch_register(state: StateHandle, phone: String, ext: RegisterExt) -> Reply {
    let RegisterExt::Telegram(TelegramRegisterExt::User(TelegramUserRegisterExt {
        api_id,
        api_hash,
    })) = ext
    else {
        return reply_err(
            "register: expected RegisterExt::Telegram(User); bot ext belongs to messaging_telegram_bot",
        );
    };

    {
        let g = state.lock().await;
        if matches!(&*g, RegState::PendingConfirmation { .. }) {
            return reply_err(
                "register: pending confirmation exists; call register_confirm with the SMS code",
            );
        }
        if matches!(&*g, RegState::Registered(_)) {
            return reply_err("register: already registered; delete session to re-register");
        }
    }

    let session = match RusqliteSession::open(session_path()) {
        Ok(s) => Arc::new(s),
        Err(e) => return reply_err(format!("register: open session: {e}")),
    };
    let (client, updates_rx) = build_client(session, api_id).await;

    let token = match client.request_login_code(&phone, &api_hash).await {
        Ok(t) => t,
        Err(e) => return reply_err(format!("register: request_login_code: {e}")),
    };

    *state.lock().await = RegState::PendingConfirmation {
        client,
        token,
        api_hash,
        updates_rx,
    };
    reply_ok(serde_json::json!({ "phase": "verify_code" }))
}

async fn dispatch_register_confirm(
    state: StateHandle,
    code: String,
    ext: RegisterConfirmExt,
    sh: Shared,
) -> Reply {
    let RegisterConfirmExt::Telegram(TelegramRegisterConfirmExt::User(
        TelegramUserRegisterConfirmExt { password_2fa },
    )) = ext
    else {
        return reply_err(
            "register_confirm: expected RegisterConfirmExt::Telegram(User); bot flow doesn't call confirm",
        );
    };

    let (client, token, api_hash, updates_rx) = {
        let mut g = state.lock().await;
        match std::mem::replace(&mut *g, RegState::Unregistered) {
            RegState::PendingConfirmation {
                client,
                token,
                api_hash,
                updates_rx,
            } => (client, token, api_hash, updates_rx),
            other => {
                *g = other;
                return reply_err("register_confirm: no pending registration");
            }
        }
    };

    // `sign_in` borrows the token, so on any failure we can put the
    // pending state back and let the caller retry (wrong code, or 2FA
    // password missing/wrong) without a fresh SMS.
    let outcome = match client.sign_in(&token, &code).await {
        Ok(u) => Ok(u),
        Err(SignInError::PasswordRequired(pw_token)) => match password_2fa {
            Some(p) if !p.is_empty() => client
                .check_password(pw_token, &p)
                .await
                .map_err(|e| format!("register_confirm: check_password: {e}")),
            _ => Err("register_confirm: 2FA required — call register_confirm again with \
                      ext.password_2fa set"
                .to_string()),
        },
        Err(SignInError::SignUpRequired) => Err(
            "register_confirm: this phone has no telegram account; use the mobile app to create one first"
                .to_string(),
        ),
        Err(e) => Err(format!("register_confirm: sign_in: {e}")),
    };

    let user = match outcome {
        Ok(u) => u,
        Err(msg) => {
            *state.lock().await = RegState::PendingConfirmation {
                client,
                token,
                api_hash,
                updates_rx,
            };
            return reply_err(msg);
        }
    };

    let user_id = user.id();
    let username = user.username().unwrap_or("").to_string();
    on_authorized(&client, updates_rx, &sh).await;
    *state.lock().await = RegState::Registered(client);
    reply_ok(serde_json::json!({
        "phase": "complete",
        "user_id": user_id.to_string(),
        "username": username,
    }))
}

async fn current_client(state: &StateHandle) -> Option<Client> {
    match &*state.lock().await {
        RegState::Registered(c) => Some(c.clone()),
        _ => None,
    }
}

// ───────────────────────── outbound ops ─────────────────────────

/// Single construction point for outgoing text so a grammers
/// builder-API change is a one-line fix.
fn input_message(text: &str) -> InputMessage {
    InputMessage::new().text(text) // GRAMMERS?: ::new() + .text(), vs. InputMessage::text(..)
}

async fn send_text_impl(
    client: &Client,
    sh: &Shared,
    chat: String,
    text: String,
    reply_to: Option<String>,
    mentions: Vec<String>,
    mention_spans: Vec<Mention>,
) -> Reply {
    // Positioned mentions: the placeholder becomes the user's "@handle"
    // (a plain-text username mention); an id with no known handle degrades
    // to "@id" rather than disappearing from the sentence.
    let text = if mention_spans.is_empty() {
        text
    } else {
        let handles = sh.handles.lock().await;
        resolve_placeholders(&text, &mention_spans, |m| {
            let handle = m.id.parse::<i64>().ok().and_then(|id| handles.get(&id).cloned());
            Slot::Text(handle.unwrap_or_else(|| {
                if m.id.starts_with('@') { m.id.clone() } else { format!("@{}", m.id) }
            }))
        })
        .0
    };
    let peer = match get_peer(sh, client, &chat).await {
        Ok(p) => p,
        Err(e) => return reply_err(format!("send_text: {e}")),
    };
    let reply_id = match reply_to.as_deref().map(|r| parse_msg_id(r, "reply_to")) {
        Some(Ok(i)) => Some(i),
        Some(Err(e)) => return reply_err(format!("send_text: {e}")),
        None => None,
    };

    // Telegram has no out-of-band mention list for plain messages;
    // inline "@username" handles for any mentioned id we know, unless
    // the text already contains them.
    let mut body = String::new();
    if !mentions.is_empty() {
        let handles = sh.handles.lock().await;
        for m in &mentions {
            if let Some(h) = m.parse::<i64>().ok().and_then(|id| handles.get(&id)) {
                if !text.contains(h.as_str()) {
                    body.push_str(h);
                    body.push(' ');
                }
            }
        }
    }
    body.push_str(&text);

    let mut msg = input_message(&body);
    if let Some(r) = reply_id {
        msg = msg.reply_to(Some(r)); // GRAMMERS?: reply_to(Option<i32>)
    }
    match client.send_message(peer, msg).await {
        Ok(m) => reply_ok(serde_json::json!({ "message_id": m.id().to_string(), "quoted": reply_id.is_some() })),
        Err(e) => reply_err(format!("send_text: {e}")),
    }
}

async fn send_media_impl(
    client: &Client,
    sh: &Shared,
    chat: String,
    text: String,
    attachments: Vec<Attachment>,
    reply_to: Option<String>,
) -> Reply {
    if attachments.is_empty() {
        if text.is_empty() {
            return reply_err("send_media: no text and no attachments");
        }
        return send_text_impl(client, sh, chat, text, reply_to, Vec::new(), Vec::new()).await;
    }
    let peer = match get_peer(sh, client, &chat).await {
        Ok(p) => p,
        Err(e) => return reply_err(format!("send_media: {e}")),
    };
    let reply_id = match reply_to.as_deref().map(|r| parse_msg_id(r, "reply_to")) {
        Some(Ok(i)) => Some(i),
        Some(Err(e)) => return reply_err(format!("send_media: {e}")),
        None => None,
    };

    // One Telegram message per attachment; caption + reply_to ride on
    // the first. Photos are only used for formats Telegram renders
    // natively; everything else (gif, svg, …) goes as a document so
    // it isn't recompressed or mangled.
    let mut ids = Vec::new();
    for (i, att) in attachments.iter().enumerate() {
        let uploaded = match &att.data {
            // inline bytes: no file on disk
            Some(data) => {
                let name = att.filename.clone().unwrap_or_else(|| "attachment".into());
                let mut cursor = std::io::Cursor::new(data.as_slice());
                client.upload_stream(&mut cursor, data.len(), name).await
            }
            None => client.upload_file(&att.path).await,
        };
        let uploaded = match uploaded {
            Ok(u) => u,
            Err(e) => return reply_err(format!("send_media: upload: {e}")),
        };
        let caption = if i == 0 { text.as_str() } else { "" };
        let mut msg = input_message(caption);
        if i == 0 {
            if let Some(r) = reply_id {
                msg = msg.reply_to(Some(r));
            }
        }
        let is_photo = matches!(att.mime.as_str(), "image/jpeg" | "image/png" | "image/webp");
        msg = if is_photo {
            msg.photo(uploaded) // GRAMMERS?
        } else {
            msg.document(uploaded) // GRAMMERS?
        };
        match client.send_message(peer, msg).await {
            Ok(m) => ids.push(m.id().to_string()),
            Err(e) => {
                return reply_err(format!(
                    "send_media: send {} (after {} sent): {e}",
                    att.path,
                    ids.len()
                ))
            }
        }
    }
    reply_ok(serde_json::json!({ "message_id": ids[0], "message_ids": ids, "quoted": reply_id.is_some() }))
}

async fn edit_text_impl(
    client: &Client,
    sh: &Shared,
    chat: String,
    target: String,
    text: String,
) -> Reply {
    let peer = match get_peer(sh, client, &chat).await {
        Ok(p) => p,
        Err(e) => return reply_err(format!("edit_text: {e}")),
    };
    let id = match parse_msg_id(&target, "target") {
        Ok(i) => i,
        Err(e) => return reply_err(format!("edit_text: {e}")),
    };
    // GRAMMERS?: edit_message(peer, id, impl Into<InputMessage>)
    match client.edit_message(peer, id, input_message(&text)).await {
        Ok(()) => reply_ok(serde_json::json!({ "message_id": target })),
        Err(e) => reply_err(format!("edit_text: {e}")),
    }
}

async fn delete_impl(client: &Client, sh: &Shared, chat: String, target: String) -> Reply {
    let peer = match get_peer(sh, client, &chat).await {
        Ok(p) => p,
        Err(e) => return reply_err(format!("delete: {e}")),
    };
    let id = match parse_msg_id(&target, "target") {
        Ok(i) => i,
        Err(e) => return reply_err(format!("delete: {e}")),
    };
    // GRAMMERS?: delete_messages(peer, &[i32]) -> Result<usize>
    // (revokes for everyone by default).
    match client.delete_messages(peer, &[id]).await {
        Ok(n) if n > 0 => reply_ok(serde_json::json!({ "deleted": n })),
        Ok(_) => reply_err("delete: telegram reported 0 messages deleted"),
        Err(e) => reply_err(format!("delete: {e}")),
    }
}

async fn send_reaction_impl(
    client: &Client,
    sh: &Shared,
    chat: String,
    target: String,
    emoji: String,
    remove: bool,
) -> Reply {
    let peer = match get_peer(sh, client, &chat).await {
        Ok(p) => p,
        Err(e) => return reply_err(format!("send_reaction: {e}")),
    };
    let msg_id = match parse_msg_id(&target, "target") {
        Ok(i) => i,
        Err(e) => return reply_err(format!("send_reaction: {e}")),
    };
    // Telegram replaces the whole reaction set, so remove == "send empty".
    let reactions = if remove || emoji.is_empty() {
        InputReactions::remove()
    } else {
        InputReactions::emoticon(emoji)
    };
    match client.send_reactions(peer, msg_id, reactions).await {
        Ok(()) => reply_ok(serde_json::json!({ "ok": true })),
        Err(e) => reply_err(format!("send_reaction: {e}")),
    }
}

/// Telegram has one receipt primitive: "read up to here". It maps
/// Read and Viewed; Delivery has no equivalent (the server acks
/// delivery implicitly), so it's refused rather than faked.
async fn send_receipt_impl(
    client: &Client,
    sh: &Shared,
    chat: String,
    kind: ReceiptKind,
    targets: Vec<String>,
) -> Reply {
    if targets.is_empty() {
        return reply_err("send_receipt: targets must be non-empty");
    }
    if matches!(kind, ReceiptKind::Delivery) {
        return reply_err("send_receipt: delivery receipts not supported on telegram");
    }
    for t in &targets {
        if let Err(e) = parse_msg_id(t, "target") {
            return reply_err(format!("send_receipt: {e}"));
        }
    }
    let peer = match get_peer(sh, client, &chat).await {
        Ok(p) => p,
        Err(e) => return reply_err(format!("send_receipt: {e}")),
    };
    // GRAMMERS?: mark_as_read(peer). It marks the whole dialog read,
    // not just `targets` — Telegram's read model is a high-water mark.
    match client.mark_as_read(peer).await {
        Ok(()) => reply_ok(serde_json::json!({ "ok": true, "scope": "dialog" })),
        Err(e) => reply_err(format!("send_receipt: {e}")),
    }
}

// ───────────────────────── groups ─────────────────────────

/// Most members listed per group. Big supergroups would otherwise cost many
/// requests (and flood waits) for a list nobody reads in full.
const MAX_LISTED_MEMBERS: usize = 200;

/// Member ids (bot-API user ids) and display names of one group. Failures
/// (no permission to see the list, flood wait) give an empty result for
/// that group rather than failing the whole listing.
async fn group_members(
    client: &Client,
    peer_ref: PeerRef,
) -> (Vec<String>, std::collections::BTreeMap<String, String>) {
    let mut members = Vec::new();
    let mut names = std::collections::BTreeMap::new();
    let mut it = client.iter_participants(peer_ref);
    while members.len() < MAX_LISTED_MEMBERS {
        match it.next().await {
            Ok(Some(p)) => {
                let id = p.user.id().bot_api_dialog_id().to_string();
                let name = match (p.user.full_name(), p.user.username()) {
                    (n, _) if !n.trim().is_empty() => Some(n),
                    (_, Some(u)) => Some(format!("@{u}")),
                    _ => None,
                };
                if let Some(n) = name {
                    names.insert(id.clone(), n);
                }
                members.push(id);
            }
            Ok(None) => break,
            Err(e) => {
                tracing::warn!(error = %e, "telegram: could not list group members");
                break;
            }
        }
    }
    (members, names)
}

async fn list_groups_impl(client: &Client, sh: &Shared) -> Reply {
    let mut dialogs = client.iter_dialogs(); // GRAMMERS?
    let mut groups: Vec<Group> = Vec::new();
    loop {
        match dialogs.next().await {
            Ok(Some(d)) => {
                let peer = d.peer(); // GRAMMERS?
                cache_peer(sh, peer).await;
                // Basic groups + supergroups; broadcast channels and DMs skipped.
                if let Peer::Group(g) = peer {
                    let (members, member_names) = match peer.to_ref().await {
                        Some(peer_ref) => group_members(client, peer_ref).await,
                        None => Default::default(),
                    };
                    groups.push(Group {
                        chat: peer.id().bot_api_dialog_id().to_string(),
                        name: g.title().unwrap_or("").to_string(), // GRAMMERS?
                        members,
                        member_names,
                    });
                }
            }
            Ok(None) => break,
            Err(e) => return reply_err(format!("list_groups: {e}")),
        }
    }
    reply_ok(serde_json::json!({ "groups": groups }))
}

/// First chat in an `Updates` blob → (bot_api id, title). Used to
/// learn the id of a group we just created or joined.
fn chat_from_updates(u: &tl::enums::Updates) -> Option<(i64, String)> {
    let chats = match u {
        tl::enums::Updates::Updates(x) => &x.chats,
        tl::enums::Updates::Combined(x) => &x.chats,
        _ => return None,
    };
    chats.iter().find_map(|c| match c {
        tl::enums::Chat::Chat(c) => Some((-c.id, c.title.clone())),
        tl::enums::Chat::Channel(c) => Some((-(CHANNEL_OFFSET + c.id), c.title.clone())),
        _ => None,
    })
}

async fn create_group_impl(
    client: &Client,
    sh: &Shared,
    name: String,
    members: Vec<String>,
) -> Reply {
    if members.is_empty() {
        return reply_err("create_group: at least one member required (telegram)");
    }
    let mut users = Vec::with_capacity(members.len());
    for m in &members {
        match get_peer(sh, client, m).await {
            // GRAMMERS?: PeerRef → tl::enums::InputUser conversion
            Ok(p) => users.push(tl::enums::InputUser::from(p)),
            Err(e) => return reply_err(format!("create_group: member {m}: {e}")),
        }
    }
    let res = client
        .invoke(&tl::functions::messages::CreateChat {
            users,
            title: name,
            ttl_period: None,
        })
        .await;
    // GRAMMERS?: layer ≥ ~190 returns messages.InvitedUsers; older
    // layers return Updates directly (drop the destructure then).
    let invited = match res {
        Ok(r) => r,
        Err(e) => return reply_err(format!("create_group: {e}")),
    };
    let tl::enums::messages::InvitedUsers::Users(iu) = invited;
    let Some((id, _)) = chat_from_updates(&iu.updates) else {
        return reply_err("create_group: created, but could not read the new chat id");
    };
    sh.last_warm.store(0, Ordering::Relaxed); // force refresh so the new chat is addressable
    warm_peer_cache(sh, client).await;
    reply_ok(serde_json::json!({ "chat": id.to_string() }))
}

/// Accepts `https://t.me/+HASH`, `t.me/joinchat/HASH`, or a bare hash.
fn invite_hash(invite: &str) -> &str {
    let s = invite.trim();
    let s = s.split('?').next().unwrap_or(s);
    let s = s.rsplit('/').next().unwrap_or(s);
    s.trim_start_matches('+')
}

async fn join_group_impl(client: &Client, sh: &Shared, invite: String) -> Reply {
    let hash = invite_hash(&invite);
    if hash.is_empty() || hash.starts_with('@') {
        return reply_err("join_group: only private invite links/hashes are supported");
    }
    let updates = match client
        .invoke(&tl::functions::messages::ImportChatInvite {
            hash: hash.to_string(),
        })
        .await
    {
        Ok(u) => u,
        Err(e) => return reply_err(format!("join_group: {e}")),
    };
    sh.last_warm.store(0, Ordering::Relaxed);
    warm_peer_cache(sh, client).await;
    match chat_from_updates(&updates) {
        Some((id, name)) => {
            reply_ok(serde_json::json!({ "chat": id.to_string(), "name": name }))
        }
        None => reply_ok(serde_json::json!({ "joined": true })),
    }
}

async fn quit_group_impl(client: &Client, sh: &Shared, chat: String) -> Reply {
    let peer = match get_peer(sh, client, &chat).await {
        Ok(p) => p,
        Err(e) => return reply_err(format!("quit_group: {e}")),
    };
    // GRAMMERS?: delete_dialog(peer) leaves channels/supergroups
    // (channels.leaveChannel) and basic groups (deleteChatUser self).
    match client.delete_dialog(peer).await {
        Ok(()) => {
            if let Ok(id) = chat.parse::<i64>() {
                sh.peers.lock().await.remove(&id);
            }
            reply_ok(serde_json::json!({ "ok": true }))
        }
        Err(e) => reply_err(format!("quit_group: {e}")),
    }
}

// ───────────────────────── replies ─────────────────────────

fn reply_blank() -> Reply {
    Reply {
        id: 0,
        ok: None,
        error: None,
        result: None,
        chat_push: None,
        connection_push: None,
    }
}

fn reply_ok(result: serde_json::Value) -> Reply {
    Reply {
        ok: Some(true),
        result: Some(result),
        ..reply_blank()
    }
}

fn reply_err(err: impl Into<String>) -> Reply {
    Reply {
        ok: Some(false),
        error: Some(err.into()),
        ..reply_blank()
    }
}

#[cfg(test)]
mod tests {
    use super::{SavedAttachment, message_pushes};
    use messaging_protocol::{AttachmentData, AttachmentRef, AttachmentResult, ChatPush};

    fn aref() -> AttachmentRef {
        AttachmentRef {
            attachment_id: "77:0".to_string(),
            mime: "image/jpeg".to_string(),
            filename: None,
            size: None,
            voice_note: false,
        }
    }

    fn inbound(attachments: Vec<AttachmentRef>) -> ChatPush {
        ChatPush::Inbound {
            chat: "12345".to_string(),
            sender: "6789".to_string(),
            sender_name: Some("alice".to_string()),
            text: String::new(),
            attachments,
            reply_to: None,
            pub_ts_ms: 1,
            message_id: "77".to_string(),
            mentioned: false,
            mentions: Vec::new(),
            from_me: false,
            backlog: false,
        }
    }

    /// A small real file, so the size comes from the filesystem.
    fn temp_file(len: usize) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "tg_user_attachment_{}_{}.bin",
            std::process::id(),
            len
        ));
        std::fs::write(&path, vec![b'x'; len]).expect("write temp file");
        path
    }

    #[test]
    fn a_download_is_announced_once_with_its_id_and_size() {
        let path = temp_file(7);
        let saved = SavedAttachment::downloaded(aref(), &path);
        assert_eq!(saved.aref.size, Some(7), "size comes from the file on disk");
        let pushes = message_pushes(inbound(vec![aref()]), vec![saved]);
        let shown = path.display().to_string();
        std::fs::remove_file(&path).ok();

        assert_eq!(pushes.len(), 2, "one Inbound plus one completion");
        assert!(matches!(pushes[0], ChatPush::Inbound { .. }));
        match &pushes[1] {
            ChatPush::AttachmentDownloaded {
                chat,
                message_id,
                attachment_id,
                mime,
                result,
            } => {
                assert_eq!(chat, "12345");
                assert_eq!(message_id, "77");
                assert_eq!(attachment_id, "77:0", "same id as the announced ref");
                assert_eq!(mime, "image/jpeg");
                match result {
                    AttachmentResult::Ok {
                        data: AttachmentData::Path { path },
                    } => assert_eq!(path, &shown),
                    other => panic!("expected a path result, got {other:?}"),
                }
            }
            other => panic!("expected AttachmentDownloaded, got {other:?}"),
        }
    }

    #[test]
    fn a_failed_download_is_announced_once_with_the_error() {
        let saved = SavedAttachment::failed(aref(), "boom".to_string());
        let pushes = message_pushes(inbound(vec![aref()]), vec![saved]);

        assert_eq!(pushes.len(), 2, "a failure still gets its event");
        match &pushes[1] {
            ChatPush::AttachmentDownloaded {
                attachment_id,
                result: AttachmentResult::Err { error },
                ..
            } => {
                assert_eq!(attachment_id, "77:0");
                assert_eq!(error, "boom");
            }
            other => panic!("expected a failed AttachmentDownloaded, got {other:?}"),
        }
    }
}
