//! Wire protocol shared between the agent (client) and every
//! per-backend daemon (`messaging_signal`, `messaging_telegram_bot`,
//! `messaging_telegram_user`, …).
//!
//! Length-prefixed [postcard](https://docs.rs/postcard) frames: a 4-byte
//! big-endian payload length, then one serialized value (see
//! [`encode_frame`] / [`read_frame`]). Requests carry a
//! monotonically-increasing `id`; the daemon echoes it in its response
//! so the client can match reply→call across a pipelined stream. `id: 0`
//! is reserved for unsolicited pushes.
//!
//! Postcard is positional and not self-describing, so the types here must
//! stay serde-plain: externally tagged enums, no `flatten`, no
//! skipped fields, no `serde_json::Value` (a reply's free-form `result`
//! travels as JSON text, see [`Reply::result`]). Adding, removing or
//! reordering a field or variant is a wire change: bump
//! [`PROTOCOL_VERSION`].
//!
//! Both `chat` and message IDs are opaque strings on the wire — each
//! daemon owns its own encoding (E.164 / ACI UUID / group-id for
//! signal, decimal `i64` for telegram) and re-parses on receive. This
//! keeps the enum flat, keeps the frames small, and lets a third backend
//! (Discord snowflakes, Matrix room-ids, …) land without touching this
//! enum's variant shapes.

use serde::{Deserialize, Serialize};

/// `Reply.result` is free-form JSON (each op returns its own shape), which a
/// non-self-describing format can't carry as a `Value`. It travels as the
/// value's JSON text instead; callers keep working with `serde_json::Value`.
mod json_text {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(v: &Option<serde_json::Value>, s: S) -> Result<S::Ok, S::Error> {
        v.as_ref()
            .map(|v| serde_json::to_string(v).map_err(serde::ser::Error::custom))
            .transpose()?
            .serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<serde_json::Value>, D::Error> {
        Option::<String>::deserialize(d)?
            .map(|t| serde_json::from_str(&t).map_err(serde::de::Error::custom))
            .transpose()
    }
}

/// Bump on any wire change: new/changed Request variants, Reply fields.
///
/// 14: `SendMedia` carries `tokens`, so a reply with an attachment shows its
/// counts too (postcard is not self-describing — a stale daemon desyncs).
/// 15: `Request::SubmitCaptcha` — a client (or the agent's temporary tool) can
/// answer a send-time captcha demand instead of only receiving the error text.
/// 16: `TokenUsage` carries `scope`, so the footer says which memory scope
/// answered (postcard is not self-describing — a stale daemon desyncs).
/// 17: poll requests (`CreatePoll`, `VotePoll`, `TerminatePoll`) and the
/// `ChatPush::PollVote` inbound push (postcard is not self-describing, so a
/// stale daemon desyncs).
pub const PROTOCOL_VERSION: u32 = 17;

/// One outbound message attachment. The bytes travel inline in `data`
/// (nothing is written to disk, so there is no file for another user to
/// read). `path` is the legacy alternative: an absolute path on the
/// daemon-side filesystem, used only when `data` is `None`.
///
/// `AttachmentRef` is the inbound counterpart: the daemon downloads lazily
/// and signals completion via `ChatPush::AttachmentDownloaded`.
#[derive(Clone, Serialize, Deserialize)]
pub struct Attachment {
    #[serde(default)]
    pub path: String,
    pub mime: String,
    #[serde(default)]
    pub filename: Option<String>,
    #[serde(default)]
    pub data: Option<Vec<u8>>,
    /// Send as a voice note (push-to-talk) instead of a plain audio file.
    /// Honoured for audio on WhatsApp and Signal; ignored elsewhere.
    #[serde(default)]
    pub voice_note: bool,
    /// Length of an audio attachment in seconds, 0 if unknown. WhatsApp
    /// shows it on voice notes.
    #[serde(default)]
    pub duration_secs: u32,
    /// Up to 64 amplitude bars (0..=100) WhatsApp draws on a voice note; empty = none.
    #[serde(default)]
    pub waveform: Vec<u8>,
}

/// `Debug` shows inline bytes as `[1234 bytes]` instead of a byte list.
impl std::fmt::Debug for Attachment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("Attachment");
        d.field("path", &self.path)
            .field("mime", &self.mime)
            .field("filename", &self.filename)
            .field("voice_note", &self.voice_note);
        match &self.data {
            Some(b) => d.field("data", &format_args!("Some([{} bytes])", b.len())),
            None => d.field("data", &None::<()>),
        };
        d.finish()
    }
}

impl Attachment {
    /// An attachment carrying its own bytes.
    pub fn inline(mime: impl Into<String>, filename: impl Into<String>, data: Vec<u8>) -> Self {
        Self {
            path: String::new(),
            mime: mime.into(),
            filename: Some(filename.into()),
            data: Some(data),
            voice_note: false,
            duration_secs: 0,
            waveform: Vec::new(),
        }
    }

    /// An inline audio attachment sent as a voice note.
    pub fn voice(
        mime: impl Into<String>,
        filename: impl Into<String>,
        data: Vec<u8>,
        duration_secs: u32,
        waveform: Vec<u8>,
    ) -> Self {
        Self { voice_note: true, duration_secs, waveform, ..Self::inline(mime, filename, data) }
    }

    /// The attachment's bytes: the inline `data` if present, else the file
    /// at `path`.
    pub async fn read(self) -> std::io::Result<Vec<u8>> {
        match self.data {
            Some(d) => Ok(d),
            None => tokio::fs::read(&self.path).await,
        }
    }
}

/// Largest frame accepted off the wire (the length prefix is untrusted).
pub const MAX_FRAME: usize = 64 << 20;

/// Serialize `value` into one wire frame: 4-byte big-endian length, then the
/// postcard payload.
pub fn encode_frame<T: Serialize>(value: &T) -> Result<Vec<u8>, postcard::Error> {
    let body = postcard::to_allocvec(value)?;
    let mut out = Vec::with_capacity(4 + body.len());
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

/// Read one frame and decode it. `Ok(None)` is a clean EOF between frames;
/// a frame over [`MAX_FRAME`] or one that doesn't decode is an
/// `InvalidData` error (the stream is then desynchronised: drop it).
pub async fn read_frame<T, R>(r: &mut R) -> std::io::Result<Option<T>>
where
    T: serde::de::DeserializeOwned,
    R: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncReadExt;
    let mut len = [0u8; 4];
    match r.read_exact(&mut len).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_FRAME {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("frame of {len} bytes exceeds {MAX_FRAME}"),
        ));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).await?;
    postcard::from_bytes(&body)
        .map(Some)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// Reference to an inbound attachment the daemon is downloading
/// asynchronously. The `attachment_id` correlates to a later
/// `ChatPush::AttachmentDownloaded`. `size` is the sender-declared
/// byte count; `voice_note` flags Signal-marked push-to-talk audio
/// (distinct from a generic audio attachment).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttachmentRef {
    pub attachment_id: String,
    pub mime: String,
    #[serde(default)]
    pub filename: Option<String>,
    #[serde(default)]
    pub size: Option<u64>,
    #[serde(default)]
    pub voice_note: bool,
}

/// Where a downloaded attachment's bytes live. Small attachments
/// (< 1 MB) travel inline as bytes; larger ones are written to disk
/// and travel as a path.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentData {
    Bytes { bytes: Vec<u8> },
    Path { path: String },
}

/// `Debug` shows the bytes as `[1234 bytes]` instead of a byte list.
impl std::fmt::Debug for AttachmentData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bytes { bytes } => f
                .debug_struct("Bytes")
                .field("bytes", &format_args!("[{} bytes]", bytes.len()))
                .finish(),
            Self::Path { path } => f.debug_struct("Path").field("path", path).finish(),
        }
    }
}

/// Outcome of an async attachment download. Daemon ALWAYS emits a
/// `ChatPush::AttachmentDownloaded` for every attachment it announced
/// in the preceding `ChatPush::Inbound`, success or failure, so the
/// agent never silently waits.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentResult {
    Ok { data: AttachmentData },
    Err { error: String },
}

/// Client → daemon envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Envelope {
    pub id: u64,
    pub payload: Request,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Request {
    /// Liveness / handshake check. Reply carries a `pong` bool +
    /// backend name in `result`.
    Ping,

    /// Send a plain-text message. `reply_to` is the wire-form
    /// message id to quote (backend-specific parse — timestamp
    /// millis for signal, i32 stringified for telegram); `None` = new
    /// message, not a reply. Reply's `result` carries the sent
    /// message's id as a string (`{"message_id": "..."}`).
    SendText {
        chat: String,
        text: String,
        #[serde(default)]
        reply_to: Option<String>,
        /// Wire-form ids for @-mentioned parties. Signal wires them
        /// into the outgoing envelope; telegram inlines the
        /// display-name (username-mention semantics differ).
        #[serde(default)]
        mentions: Vec<String>,
        /// Positioned @-mentions: `text` holds one [`MENTION_PLACEHOLDER`]
        /// at each span (`len` is 1, offsets in chars) and the backend
        /// renders it natively (Signal: a body range; WhatsApp/Telegram:
        /// the `@handle` text). See [`extract_mentions`].
        #[serde(default)]
        mention_spans: Vec<Mention>,
        /// Tokens the turn behind this message has used (debug). Each
        /// backend decides how to show it, see [`TokenUsage::append_to`].
        #[serde(default)]
        tokens: Option<TokenUsage>,
        /// This is a progress note, not something said to a person. A
        /// backend with the notion shows it quietly (e.g. `kind:
        /// "status"`, dimmer in the thread, never counted unread); the
        /// others treat it like any other text.
        #[serde(default)]
        status: bool,
    },

    /// Send a text+media message. Empty `text` sends attachments
    /// only. Backends split the attachment list into their own
    /// per-mime send calls (telegram: send_photo for image/*,
    /// send_document else; signal: single send_message with all
    /// attachments).
    SendMedia {
        chat: String,
        #[serde(default)]
        text: String,
        attachments: Vec<Attachment>,
        #[serde(default)]
        reply_to: Option<String>,
        /// Tokens the turn behind this message has used (debug). A backend
        /// with a place for small print that is not part of what was said
        /// (a client's note field) puts it there, so a reply that carries a file
        /// still shows its counts; the messengers drop it — their caption is
        /// what the receiver sees, and a footer would eat a line of it.
        #[serde(default)]
        tokens: Option<TokenUsage>,
    },

    /// Edit an already-sent text message. `target` is the wire-form
    /// message id from the earlier `SendText` reply.
    EditText {
        chat: String,
        target: String,
        text: String,
    },

    /// Delete an already-sent message. Signal uses "remote delete",
    /// telegram uses `deleteMessage`; both cast to the same op.
    Delete { chat: String, target: String },

    /// List the groups the daemon's account belongs to. Reply
    /// `result` carries `{ "groups": [ Group, ... ] }`.
    /// Backends that don't support group semantics (telegram bots
    /// are not group-first) return `ok=false` + a "not supported"
    /// error rather than an empty list, so the caller can tell the
    /// difference.
    ListGroups,

    /// Create a group with these initial members (wire-form ids).
    /// Reply `result` carries the new group's `chat` id.
    CreateGroup { name: String, members: Vec<String> },

    /// Join a group from an invite link / code, or accept an invitation by
    /// its group chat id (from `ConnectionPush::GroupInvitation`).
    JoinGroup { invite: String },

    /// Leave a group.
    QuitGroup { chat: String },

    /// Add (or remove) an emoji reaction to a previously-seen
    /// message. `chat` and `target` are the wire-form ids the
    /// backend uses everywhere else in this protocol.
    ///
    /// `emoji` is the reaction glyph as its unicode string (`"👍"`,
    /// `"⚙️"`, …). For Telegram, the string must match one of the
    /// currently-allowed reactions the target chat exposes — the
    /// daemon surfaces the backend's error verbatim if it doesn't.
    ///
    /// `remove=true` removes a previously-set reaction. On Signal
    /// this fires the underlying `DataMessage.reaction.remove`
    /// signal; on Telegram bot/user, it clears the client's
    /// current reaction on that message. `emoji` is still required
    /// (Signal identifies WHICH reaction to remove); Telegram
    /// treats it as informational.
    ///
    /// `target_author` is required for Signal group messages
    /// (Signal's reaction protobuf identifies the target by
    /// `target_author_aci + target_sent_timestamp`, not by chat).
    /// Signal DMs and both Telegram flavors can omit it — the
    /// signal daemon defaults to the chat's ACI, telegram ignores
    /// the field.
    SendReaction {
        chat: String,
        target: String,
        #[serde(default)]
        target_author: Option<String>,
        emoji: String,
        #[serde(default)]
        remove: bool,
    },

    /// Begin registration for this daemon's account. `identity` is
    /// backend-specific wire form: signal → E.164 phone; telegram
    /// (future) → E.164 phone (user) or `bot:<token>` (bot). `ext`
    /// carries backend-specific parameters as a strongly-typed
    /// tagged union — see [`RegisterExt`]. Reply `result` on success
    /// carries only status (`{"phase":"verify_code"}`); the daemon
    /// holds the pending-confirmation state internally.
    Register {
        identity: String,
        ext: RegisterExt,
    },

    /// Submit the challenge response completing registration. `code`
    /// is the SMS / voice-call code (empty for backends that don't
    /// challenge — future tg_bot). `ext` carries backend-specific
    /// extras such as a 2FA password — see [`RegisterConfirmExt`].
    /// On success the reply's `result` carries backend-specific
    /// identity (signal: `{"aci":"<uuid>","pni":"<uuid>"}`) and the
    /// daemon activates its inbound receive loop so subsequent
    /// `Push::Inbound` events flow.
    RegisterConfirm {
        code: String,
        ext: RegisterConfirmExt,
    },

    /// Send a receipt (delivery / read / viewed) for one or more
    /// previously-received messages in `chat`. `targets` are the
    /// wire-form message ids of those messages — the same string the
    /// daemon put on `ChatPush::Inbound.message_id` (Signal:
    /// server-timestamp millis; Telegram: stringified i32). On Signal
    /// this emits a single `ReceiptMessage` with every target's
    /// timestamp bundled in; the recipient is the chat's ACI for DMs
    /// (groups: wiring pending — Signal receipts are per-author in a
    /// group, mirroring the SendReaction target_author shape).
    ///
    /// Backends that don't model receipts (future tg_bot) reply
    /// `ok=false` + "not supported" rather than silently succeeding
    /// so the caller doesn't false-advertise "read" state.
    SendReceipt {
        chat: String,
        kind: ReceiptKind,
        targets: Vec<String>,
    },

    /// Signal-only: start a secondary-device link flow instead of a
    /// primary registration. The daemon spawns presage's
    /// `Manager::link_secondary_device`, returns the provisioning URL
    /// synchronously in `result.provisioning_url`, and completes the
    /// flow in the background. On success the daemon transitions to
    /// Registered state and emits [`Push::SignalLinkCompleted`] with
    /// the ACI/PNI; on failure it emits [`Push::SignalLinkFailed`]
    /// with the error.
    ///
    /// `device_name` is the human-readable label the primary device
    /// will show in its linked-devices list (default: "synthline").
    SignalLink {
        #[serde(default)]
        device_name: Option<String>,
    },

    /// Resolve a Signal username ("handle.NNNN") to its ACI UUID.
    /// Signal-only; other backends return `ok=false` + "not supported".
    /// Reply `result` carries `{"aci": "<uuid>"}` on success or
    /// `{"found": false}` when the username doesn't resolve to any
    /// registered account. The ACI is the stable identity: Signal
    /// usernames are rotatable, callers should persist the ACI and
    /// re-resolve the username on demand.
    LookupUsername { username: String },

    /// Set the account's own Signal profile (display name, about, emoji).
    /// The daemon reads the current profile first and only issues an
    /// update when at least one field would change — a no-op call
    /// completes successfully without hitting the Signal servers.
    /// Reply `result` carries `{"changed": true|false}` so the caller
    /// can distinguish an applied update from a no-op.
    ///
    /// Signal-only. Required to be able to join or create group chats:
    /// Signal server-side policy rejects group-join operations from
    /// accounts without a set profile name.
    ///
    /// `avatar` (image bytes, JPEG/PNG) replaces the profile picture. The
    /// daemon remembers a hash of the last avatar it uploaded and skips the
    /// upload when it is unchanged; `None` leaves the current avatar alone.
    SetProfile {
        given_name: String,
        #[serde(default)]
        family_name: Option<String>,
        #[serde(default)]
        about: Option<String>,
        #[serde(default)]
        emoji: Option<String>,
        #[serde(default)]
        avatar: Option<Attachment>,
    },

    /// Read the account's own profile. Reply `result` carries
    /// `{"given_name", "family_name", "about", "emoji", "username",
    /// "has_avatar"}` with whatever the backend knows (missing fields are
    /// null). Backends without a readable own profile reply `ok=false`.
    GetProfile,

    /// List the daemon's server-side user directory, where a backend has
    /// one (every account on the server). Reply `result` carries
    /// `{ "users": [ { "id", "uuid", "handle", "name" }, ... ] }`.
    /// Backends without a directory return `ok=false`.
    ListUsers,

    /// Answer a proof demand — the server refusing every send until a
    /// person solves a challenge:
    ///
    /// ```text
    /// Proof of type ["captcha", "pushChallenge"] required using token 948b1551-…
    /// ```
    ///
    /// `token` is the id from that error (the sendgate keeps the last one
    /// per backend), `captcha` what the challenge page produced — the
    /// `signalcaptcha://…` string, with or without the scheme. The daemon
    /// posts it to the server (`PUT /v1/challenge`); the sendgate lifts the
    /// backend's quiet period on `ok` and the held send can be retried.
    ///
    /// Signal-only so far; the others reply `ok=false` + "not supported".
    /// Appended last: wire index stays stable.
    SubmitCaptcha { token: String, captcha: String },

    /// Signal-only: create a poll in `chat`. `question` must be non-blank
    /// and at most 200 chars, `options` 2 to 10 entries each non-empty and
    /// at most 100 chars. `allow_multiple` defaults to false on the wire
    /// but Signal's own default is multi-choice, so callers that want it
    /// set it explicitly. Reply `result` carries the poll's message id
    /// (its sent timestamp in millis) in `{"message_id": "..."}`.
    ///
    /// Other backends reply `ok=false` + "not supported".
    CreatePoll {
        chat: String,
        question: String,
        options: Vec<String>,
        #[serde(default)]
        allow_multiple: bool,
    },

    /// Signal-only: vote on a poll. `target` is the poll's message id, which
    /// for Signal is the sender timestamp in millis (the same string that
    /// `CreatePoll` and `ChatPush::Inbound` report). `target_author` is the
    /// poll creator's ACI, like `SendReaction`: required in a group where
    /// the creator is not the daemon's own account, optional in a DM (the
    /// daemon falls back to the chat ACI).
    ///
    /// `options` are 0-based option indexes into the poll's option list; an
    /// empty vec clears this voter's vote. `vote_count` is Signal's
    /// per-voter sequence number for that poll; the daemon keeps the count
    /// itself and starts at 1, so this is only an explicit override.
    ///
    /// Other backends reply `ok=false` + "not supported".
    VotePoll {
        chat: String,
        target: String,
        #[serde(default)]
        target_author: Option<String>,
        options: Vec<u32>,
        #[serde(default)]
        vote_count: Option<u32>,
    },

    /// Signal-only: end a poll so no further votes land. `target` is the
    /// poll's message id (sender timestamp millis); `target_author` is the
    /// poll creator's ACI where the backend wants it (Signal's terminate
    /// protobuf keys only on the timestamp, so it is optional).
    ///
    /// Other backends reply `ok=false` + "not supported".
    TerminatePoll {
        chat: String,
        target: String,
        #[serde(default)]
        target_author: Option<String>,
    },
}

/// Which receipt flavour to send. Matches Signal's ReceiptMessage.Type
/// 1:1 (DELIVERY=0, READ=1, VIEWED=2); other backends map onto their
/// nearest primitive or reply "not supported".
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptKind {
    Delivery,
    Read,
    Viewed,
}

/// Backend-specific parameters attached to `Request::Register`.
/// Tagged by `backend` so each variant keeps its own strongly-typed
/// struct — adding a new backend adds a variant, no untyped Value
/// bag on the wire. Serialized as e.g.
/// `{"backend":"signal","captcha":"signalcaptcha://…", ...}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RegisterExt {
    Signal(SignalRegisterExt),
    Telegram(TelegramRegisterExt),
    Whatsapp(WhatsappRegisterExt),
}

/// Signal-side Register parameters. All optional — `captcha` is
/// required whenever presage's verification-session says so (the
/// common case on non-residential IPs), `voice_call` picks call
/// instead of SMS, `force` clears an existing registration in the
/// store before re-registering.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct SignalRegisterExt {
    /// `signalcaptcha://…` URL from
    /// signalcaptchas.org/registration/generate.html (production) or
    /// signalcaptchas.org/staging/registration/generate (staging).
    /// Presage strips the scheme before submission.
    pub captcha: Option<String>,
    pub voice_call: bool,
    pub force: bool,
}

/// Telegram-side Register parameters. Nested-tagged by `flavor` so
/// bot registration (teloxide, single-phase, out-of-band via
/// BotFather) and user registration (grammers-rs, MTProto,
/// two-phase with SMS + optional 2FA) can coexist without either
/// flavor carrying nullable-fields-from-the-other. Serialized as
/// `{"backend":"telegram","flavor":"bot","bot_token":"..."}` or
/// `{"backend":"telegram","flavor":"user","api_id":...}`.
/// The two flavors are handled by two different daemons
/// (`messaging_telegram_bot`, `messaging_telegram_user`); exactly
/// one runs per instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TelegramRegisterExt {
    Bot(TelegramBotRegisterExt),
    User(TelegramUserRegisterExt),
}

/// Telegram bot Register parameters. Registration is single-phase
/// because BotFather already issued the token out-of-band; the
/// daemon just validates it via `getMe`. The `identity` on the
/// outer `Request::Register` is unused for bot flow (empty string
/// acceptable) since the token itself embeds the bot's numeric id.
/// After a successful Register, the reply's `result.phase` is
/// `"complete"` — do NOT call `RegisterConfirm`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelegramBotRegisterExt {
    /// The bot token issued by @BotFather in the wire form
    /// `<bot_id>:<hex>`, e.g. `1234567890:ABC-DEF1234ghIkl-...`.
    pub bot_token: String,
}

/// Telegram MTProto-user Register parameters. Two-phase: this op
/// triggers `auth.sendCode` (SMS by default, voice-call fallback
/// server-side). `identity` on the outer `Request::Register` is the
/// E.164 phone number to receive the code — real SIM, VoIP, or
/// Fragment number, all indistinguishable to the protocol. After a
/// successful Register the reply's `result.phase` is `"verify_code"`
/// — call `RegisterConfirm` with the received code.
///
/// `api_id` / `api_hash` are the app credentials from
/// my.telegram.org; they identify the CLIENT app, not the user
/// account, and are needed on every MTProto call including the
/// initial `sendCode`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelegramUserRegisterExt {
    pub api_id: i32,
    pub api_hash: String,
}

/// Backend-specific parameters attached to `Request::RegisterConfirm`.
/// Same tagging shape as [`RegisterExt`]. Telegram bot flow does not
/// call `RegisterConfirm` at all (see [`TelegramBotRegisterExt`]);
/// the telegram variant here exists for the future MTProto user
/// flavor which will carry the 2FA password.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RegisterConfirmExt {
    Signal(SignalRegisterConfirmExt),
    Telegram(TelegramRegisterConfirmExt),
    Whatsapp(WhatsappRegisterConfirmExt),
}

/// Signal-side RegisterConfirm parameters. Zero fields today —
/// the SMS/call code lives on the outer `code`. Kept as a struct so
/// the deserialize shape stays uniform with backends that DO carry
/// confirm-time extras (future tg_user 2FA password).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SignalRegisterConfirmExt {}

/// Telegram-side RegisterConfirm parameters. Nested-tagged by
/// `flavor` mirroring [`TelegramRegisterExt`]. Bot flow never
/// actually calls RegisterConfirm (Register returns
/// `phase="complete"`); the Bot variant exists for schema symmetry.
/// User flow carries the 2FA password when the account has
/// cloud-2FA enabled (grammers surfaces this via
/// `SignInError::PasswordRequired` after the code succeeds).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TelegramRegisterConfirmExt {
    Bot(TelegramBotRegisterConfirmExt),
    User(TelegramUserRegisterConfirmExt),
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TelegramBotRegisterConfirmExt {}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TelegramUserRegisterConfirmExt {
    /// Cloud-2FA password. Omit on accounts without 2FA; supply on
    /// accounts where `SignInError::PasswordRequired` fires after
    /// the initial code-only sign-in attempt. Grammers handles the
    /// SRP handshake; caller supplies the plaintext.
    pub password_2fa: Option<String>,
}

/// WhatsApp-side Register parameters. Stub for the `messaging_whatsapp`
/// daemon (whatsapp-rust backend, not yet wired). Fields will land
/// when the daemon implements pairing; today the variant exists so
/// the router prefix `whatsapp` is a valid tag on `RegisterExt` and
/// downstream code can pattern-match exhaustively.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WhatsappRegisterExt {
    /// Link with a pair code instead of a QR: the phone number of the
    /// WhatsApp account to link, with country code (`+`, spaces and
    /// dashes are ignored). The daemon returns
    /// `{"phase":"enter_pair_code", "pair_code": …}`; the user types
    /// the code into WhatsApp > Linked devices > Link with phone
    /// number. `None` = QR pairing (default).
    pub phone: Option<String>,
}

/// WhatsApp-side RegisterConfirm parameters. Stub — pairing model
/// TBD; kept for schema symmetry with the other backends.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WhatsappRegisterConfirmExt {}

/// One group as reported by `ListGroups`. `chat` is the same
/// wire-form id used everywhere else in this protocol.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Group {
    pub chat: String,
    pub name: String,
    #[serde(default)]
    pub members: Vec<String>,
    /// Display names for `members`, keyed by member id, for the ones the
    /// daemon knows. Absent ids have no known name.
    #[serde(default)]
    pub member_names: std::collections::BTreeMap<String, String>,
}

/// Daemon → client. Either a response to a specific request, or an
/// unsolicited push. Each push kind has its own slot so the client
/// can wire two distinct consumers (chat events go to a message
/// store, connection events drive registration + state UI) without
/// filtering on an enum tag.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Reply {
    pub id: u64,
    pub ok: Option<bool>,
    pub error: Option<String>,
    #[serde(with = "json_text")]
    pub result: Option<serde_json::Value>,
    /// Per-message events for an established account (Inbound, Edited,
    /// Deleted, Reaction, GroupEvent). Consumed by the message-store
    /// sink on the client side.
    pub chat_push: Option<ChatPush>,
    /// Lifecycle events for the daemon's connection itself
    /// (SignalLinkCompleted, SignalLinkFailed, future: AuthLost,
    /// DisconnectedFromServer, RegisterCompleted). Consumed by the
    /// connection-events sink on the client side; these drive
    /// registration UI and the agent's ws-forwarder for user-visible
    /// state transitions.
    pub connection_push: Option<ConnectionPush>,
}

/// An @-mention inside an inbound message's `text`.
///
/// `start`/`len` are counted in Unicode scalar values (`char`s) of the
/// `text` it travels with, NOT bytes or UTF-16 units, so the consumer needs
/// no knowledge of each network's native offset convention. The span
/// covers whatever the network left in the text for the mention (Signal: a
/// single U+FFFC placeholder; WhatsApp/Telegram: the literal `@handle`).
/// Tokens a turn has used so far; `input` excludes `cached`, `output` includes
/// reasoning, `rounds` counts the turn's model round-trips (one per model
/// response call).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub input: u64,
    pub cached: u64,
    pub output: u64,
    #[serde(default)]
    pub rounds: u64,
    /// Which memory scope the turn answered from, when the agent reported one.
    /// The footer names it only when the answer reached past this chat, since
    /// drawing on this chat alone is the default and needs no line of its own.
    /// `None` for a daemon that was handed no scope.
    #[serde(default)]
    pub scope: Option<RecallReach>,
}

/// How far past its own chat a turn's memory recall reached. The agent's
/// `Reach`, in the wire's words: the same three steps, named as the memory
/// tools name them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecallReach {
    /// Only entries written in this chat.
    ThisChat,
    /// This chat plus the public entries of the other external chats.
    OtherChats,
    /// Every public entry, whichever chat wrote it.
    All,
}

impl RecallReach {
    /// The name the footer and the memory tools use.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ThisChat => "this_chat",
            Self::OtherChats => "other_chats",
            Self::All => "all",
        }
    }
}

impl TokenUsage {
    /// Longest footer [`append_to`](Self::append_to) adds, in bytes: every
    /// count at `u64::MAX` (20 digits), the round count with its plural, and
    /// the longest scope name.
    pub const MAX_FOOTER_BYTES: usize =
        "\n\n[tokens: in , cached , out ,  rounds · scope: other_chats]".len() + 4 * 20;

    /// `text` followed by a `[tokens: in …, cached …, out …, N rounds]` line
    /// (`1 round` for one, plus `· scope: …` when the turn read past this
    /// chat), or `text` as is for `None`. The default rendering; a backend
    /// with a better place for it (a footer style, a reaction) formats its own.
    pub fn append_to(tokens: Option<TokenUsage>, text: String) -> String {
        match tokens {
            Some(t) => format!("{text}\n\n{}", t.footer()),
            None => text,
        }
    }

    /// The `[tokens: …]` line on its own, for a backend that has a small-print
    /// field (`note`) to put it in instead of the body.
    pub fn footer(&self) -> String {
        let round = if self.rounds == 1 { "round" } else { "rounds" };
        // `this_chat` is the default reach and is left unsaid: naming it on
        // every answer is noise. A reach past the chat is the exception a
        // reader should see.
        let scope = match self.scope {
            Some(RecallReach::ThisChat) | None => String::new(),
            Some(s) => format!(" · scope: {}", s.as_str()),
        };
        format!(
            "[tokens: in {}, cached {}, out {}, {} {round}{scope}]",
            self.input, self.cached, self.output, self.rounds
        )
    }
}

/// `id` is the mentioned party in the same wire form as
/// `ChatPush::Inbound.sender`, so it can be fed back into
/// `Request::SendText.mentions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mention {
    pub start: usize,
    pub len: usize,
    pub id: String,
    /// True when the mention is of the daemon's own account.
    #[serde(default)]
    pub is_self: bool,
}

/// Convert an offset in UTF-16 code units (what Signal and Telegram use)
/// into an offset in `char`s of `text`. `None` if it lies beyond the end of
/// `text` or in the middle of a surrogate pair.
pub fn utf16_to_char_offset(text: &str, utf16_offset: usize) -> Option<usize> {
    let mut units = 0usize;
    for (chars, c) in text.chars().enumerate() {
        if units == utf16_offset {
            return Some(chars);
        }
        if units > utf16_offset {
            return None;
        }
        units += c.len_utf16();
    }
    (units == utf16_offset).then(|| text.chars().count())
}

/// Replace each mention span in `text` with `render(mention)`.
///
/// Spans are applied in position order; any that is out of range or overlaps
/// an earlier one is skipped (left as the original text), so a malformed
/// message from the network can never panic or garble the rest.
pub fn replace_mentions(text: &str, mentions: &[Mention], render: impl Fn(&Mention) -> String) -> String {
    if mentions.is_empty() {
        return text.to_owned();
    }
    let chars: Vec<char> = text.chars().collect();
    let mut order: Vec<&Mention> = mentions.iter().collect();
    order.sort_by_key(|m| m.start);

    let mut out = String::with_capacity(text.len());
    let mut pos = 0usize;
    for m in order {
        let Some(end) = m.start.checked_add(m.len) else { continue };
        if m.len == 0 || m.start < pos || end > chars.len() {
            continue;
        }
        out.extend(&chars[pos..m.start]);
        out.push_str(&render(m));
        pos = end;
    }
    out.extend(&chars[pos..]);
    out
}

/// What the sender leaves in `text` where an outbound mention goes.
/// (It is also what Signal itself uses, so Signal needs no rewrite.)
pub const MENTION_PLACEHOLDER: char = '\u{FFFC}';

/// Convert a `char` offset in `text` into UTF-16 code units (what Signal's
/// body ranges are measured in). Offsets past the end clamp to the end.
pub fn char_to_utf16_offset(text: &str, char_offset: usize) -> usize {
    text.chars().take(char_offset).map(char::len_utf16).sum()
}

/// Re-derive each span's position from where the placeholders now sit in
/// `text`: the i-th placeholder belongs to the i-th span (by original
/// order). Lets the text be rewritten between [`extract_mentions`] and the
/// send (e.g. dash normalisation, which changes lengths but never touches
/// U+FFFC). If the counts no longer match the mentions are dropped rather
/// than risk attaching them to the wrong text.
pub fn reposition_placeholders(text: &str, spans: &[Mention]) -> Vec<Mention> {
    let at: Vec<usize> = text
        .chars()
        .enumerate()
        .filter_map(|(i, c)| (c == MENTION_PLACEHOLDER).then_some(i))
        .collect();
    if at.len() != spans.len() {
        return Vec::new();
    }
    let mut order: Vec<&Mention> = spans.iter().collect();
    order.sort_by_key(|m| m.start);
    order
        .into_iter()
        .zip(at)
        .map(|(m, start)| Mention { start, len: 1, id: m.id.clone(), is_self: m.is_self })
        .collect()
}

/// Find `<mention user="ID"/>` tags in model output and turn each into a
/// [`MENTION_PLACEHOLDER`] plus a [`Mention`] span (char offsets into the
/// returned text, `len == 1`).
///
/// This is the inverse of the agent's inbound rendering. It is deliberately
/// forgiving about spacing, quote style and extra attributes (`self="true"`
/// is accepted and ignored), decodes the XML entities the renderer escapes,
/// and leaves tags inside markdown code (inline or fenced) alone so the
/// model can still talk *about* the syntax. Anything that doesn't parse as a
/// complete tag with a non-empty `user` is left as ordinary text.
pub fn extract_mentions(text: &str) -> (String, Vec<Mention>) {
    fn attr(tag: &str, name: &str) -> Option<String> {
        let mut rest = tag;
        while let Some(at) = rest.find(name) {
            let before_ok = rest[..at].chars().next_back().is_none_or(|c| c.is_whitespace());
            let after = rest[at + name.len()..].trim_start();
            if before_ok && let Some(v) = after.strip_prefix('=') {
                let v = v.trim_start();
                let q = v.chars().next().filter(|c| *c == '"' || *c == '\'')?;
                let body = &v[1..];
                let end = body.find(q)?;
                return Some(
                    body[..end]
                        .replace("&quot;", "\"")
                        .replace("&lt;", "<")
                        .replace("&gt;", ">")
                        .replace("&amp;", "&"),
                );
            }
            rest = &rest[at + name.len()..];
        }
        None
    }

    let mut out = String::with_capacity(text.len());
    let mut spans = Vec::new();
    let mut out_chars = 0usize;
    let mut in_inline = false;
    let mut i = 0usize;
    while i < text.len() {
        let rest = &text[i..];
        // fenced block: copy through the closing fence verbatim
        if rest.starts_with("```") {
            let end = rest[3..].find("```").map(|e| 3 + e + 3).unwrap_or(rest.len());
            out.push_str(&rest[..end]);
            out_chars += rest[..end].chars().count();
            i += end;
            continue;
        }
        let c = rest.chars().next().unwrap();
        if c == '`' {
            in_inline = !in_inline;
        } else if c == '<'
            && !in_inline
            && rest.strip_prefix("<mention").is_some_and(|r| r.starts_with(|c: char| c.is_whitespace() || c == '/'))
        {
            if let Some(close) = rest.find("/>") {
                let tag = &rest[..close];
                let tag_ok = !tag.contains('<') || tag.starts_with("<mention") && tag[1..].find('<').is_none();
                if tag_ok
                    && let Some(id) = attr(&tag["<mention".len()..], "user").filter(|u| !u.trim().is_empty())
                {
                    spans.push(Mention { start: out_chars, len: 1, id: id.trim().to_owned(), is_self: false });
                    out.push(MENTION_PLACEHOLDER);
                    out_chars += 1;
                    i += close + 2;
                    continue;
                }
            }
        }
        out.push(c);
        out_chars += 1;
        i += c.len_utf8();
    }
    (out, spans)
}

/// What a backend does with one outbound placeholder.
pub enum Slot {
    /// Leave the placeholder in the text (the backend encodes it itself).
    Keep,
    /// Replace the placeholder with this text.
    Text(String),
}

/// Walk outbound `text` and its placeholder `spans`, asking `decide` what to
/// do with each. Returns the rewritten text and the spans that were kept,
/// re-positioned (char offsets) to the new text. Spans that point outside
/// the text or not at a placeholder are ignored.
pub fn resolve_placeholders(
    text: &str,
    spans: &[Mention],
    mut decide: impl FnMut(&Mention) -> Slot,
) -> (String, Vec<Mention>) {
    let chars: Vec<char> = text.chars().collect();
    let mut order: Vec<&Mention> = spans.iter().collect();
    order.sort_by_key(|m| m.start);

    let mut out = String::with_capacity(text.len());
    let mut out_chars = 0usize;
    let mut kept = Vec::new();
    let mut pos = 0usize;
    for m in order {
        if m.start < pos || m.start >= chars.len() || chars[m.start] != MENTION_PLACEHOLDER {
            continue;
        }
        out.extend(&chars[pos..m.start]);
        out_chars += m.start - pos;
        match decide(m) {
            Slot::Keep => {
                kept.push(Mention { start: out_chars, len: 1, id: m.id.clone(), is_self: m.is_self });
                out.push(MENTION_PLACEHOLDER);
                out_chars += 1;
            }
            Slot::Text(t) => {
                out_chars += t.chars().count();
                out.push_str(&t);
            }
        }
        pos = m.start + 1;
    }
    out.extend(&chars[pos..]);
    (out, kept)
}

/// Per-message events on an established daemon account. Consumed by
/// whichever downstream wants a durable message history (today the
/// agent's `history` crate).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatPush {
    /// New inbound message from the remote network. Attachments are
    /// announced as `AttachmentRef`s only; the daemon downloads them
    /// asynchronously and fires a `ChatPush::AttachmentDownloaded`
    /// per attachment when the bytes land (always one per
    /// `attachment_id`, success or failure, so the agent never waits
    /// silently).
    Inbound {
        chat: String,
        sender: String,
        /// Human-readable name for `sender` as the daemon knows it.
        /// Signal: profile name from the presage contact lookup
        /// (`Contact.name`). Telegram: `first_name` + `last_name` and
        /// `username` composed into a display string. `None` when the
        /// daemon has no name record for the sender (common for
        /// unknown contacts). The client upserts this into its
        /// contact store on each inbound.
        #[serde(default)]
        sender_name: Option<String>,
        #[serde(default)]
        text: String,
        #[serde(default)]
        attachments: Vec<AttachmentRef>,
        #[serde(default)]
        reply_to: Option<String>,
        /// Server timestamp (millis since epoch).
        pub_ts_ms: u64,
        /// Wire-form message id of THIS inbound (so replies can
        /// quote it back).
        message_id: String,
        /// True if this is a group message and the daemon's own
        /// account was @-mentioned. Backends that can't compute this
        /// (older signal-rs sends without mention parsing) leave it
        /// false.
        #[serde(default)]
        mentioned: bool,
        /// Every @-mention in `text` (of us or anyone else), so the
        /// consumer can resolve what the network left behind (Signal's
        /// U+FFFC placeholder, WhatsApp's `@<number>`). Empty when the
        /// backend can't tell.
        #[serde(default)]
        mentions: Vec<Mention>,
        /// Sent by this account's own user (from another of their devices,
        /// e.g. their phone), not by the other party. Only backends where
        /// the daemon is a linked device of the user's account can tell
        /// (WhatsApp); others leave it false.
        #[serde(default)]
        from_me: bool,
        /// Replay of a backlog item: the message arrived while no client
        /// was connected (agent restart), and the daemon is catching the
        /// new client up. Consumers should record it like any inbound,
        /// but fold backlogged messages into one catch-up pass per chat
        /// instead of starting a turn per message, and send no read
        /// receipts for them. Live deliveries leave this false.
        ///
        /// Always on the wire: postcard is not self-describing, so
        /// `skip_serializing_if` would leave the decoder one byte short on
        /// every inbound. Peers must therefore speak the same
        /// `PROTOCOL_VERSION` (a new daemon with an old agent cannot decode
        /// an inbound at all).
        #[serde(default)]
        backlog: bool,
    },

    /// Async completion of an inbound attachment download. One per
    /// `attachment_id` announced in a prior `Inbound`, in whatever
    /// order the downloads finish. `result` is Ok with bytes or path,
    /// or Err with a human-readable error.
    AttachmentDownloaded {
        chat: String,
        message_id: String,
        attachment_id: String,
        mime: String,
        result: AttachmentResult,
    },

    /// Somebody edited a message we already saw. `target` is the
    /// wire-form id of the original.
    Edited {
        chat: String,
        target: String,
        text: String,
    },

    /// Somebody deleted a message we already saw.
    Deleted { chat: String, target: String },

    /// Somebody reacted to a message. `target` is the wire-form id
    /// of the message being reacted to; `sender` is the wire-form
    /// id of who reacted. `emoji` empty AND `remove=true` means the
    /// reaction was cleared. Backends that batch reaction changes
    /// (Telegram user flow surfaces them via updates) emit ONE
    /// per emoji-transition per sender.
    Reaction {
        chat: String,
        sender: String,
        target: String,
        emoji: String,
        #[serde(default)]
        remove: bool,
        pub_ts_ms: u64,
    },

    /// Group membership change — join, leave, kick, rename, etc.
    /// `kind_detail` is a short string so we don't have to model the
    /// per-backend union of every group-event shape.
    GroupEvent {
        chat: String,
        kind_detail: String,
        #[serde(default)]
        actor: Option<String>,
        #[serde(default)]
        subjects: Vec<String>,
    },

    /// The network refused a message we sent (it was accepted locally but
    /// not delivered). `reason` is a user-facing explanation; `code` is the
    /// network's own error code. `chat` is the recipient when the daemon
    /// knows it. Appended last so older variants keep their wire index.
    SendFailed {
        #[serde(default)]
        chat: Option<String>,
        message_id: String,
        code: String,
        reason: String,
    },

    /// Somebody voted on a poll (or changed or cleared their vote).
    /// `target` is the poll's message id (Signal: the poll message's sent
    /// timestamp in millis), `sender` is the wire-form id of the voter and
    /// `options` are 0-based option indexes; an empty `options` means the
    /// vote was cleared. Signal-only so far.
    ///
    /// Context-only: unlike [`ChatPush::Inbound`] this never starts a turn.
    /// It updates the poll state a consumer already recorded for `target`.
    /// Appended last so older variants keep their wire index.
    PollVote {
        chat: String,
        sender: String,
        target: String,
        options: Vec<u32>,
        pub_ts_ms: u64,
    },
}

/// Lifecycle events for the daemon connection itself. These are
/// routed to a different sink than [`ChatPush`] because they drive
/// registration + connection-state UI, not message history.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionPush {
    /// Signal-only. The async link flow started by
    /// [`Request::SignalLink`] succeeded; the primary device accepted
    /// the link and the daemon now holds a Registered manager. The
    /// receive loop is live immediately after this push.
    SignalLinkCompleted {
        /// Account identifier (new in Signal's spec; this is the
        /// stable account id, not the phone number).
        aci: String,
        /// Phone-number identifier.
        pni: Option<String>,
    },

    /// Signal-only. The async link flow started by
    /// [`Request::SignalLink`] failed before completing (user never
    /// scanned, primary device rejected, timeout, network, presage
    /// error). The daemon stays in Unregistered state; callers may
    /// retry with another [`Request::SignalLink`].
    SignalLinkFailed { error: String },

    /// The daemon's account link is no longer usable (logged out, device
    /// removed, or the network refuses to deliver) and the user has to link
    /// it again. `reason` is user-facing. Appended last: wire index stays
    /// stable for older variants.
    LinkLost { reason: String },
}

#[cfg(test)]
mod mention_tests {
    use super::*;

    fn m(start: usize, len: usize, id: &str) -> Mention {
        Mention { start, len, id: id.into(), is_self: false }
    }

    #[test]
    fn signal_placeholder_example() {
        let t = "\u{FFFC} new pdf-tok";
        let out = replace_mentions(t, &[m(0, 1, "u1")], |x| format!("<mention user=\"{}\"/>", x.id));
        assert_eq!(out, "<mention user=\"u1\"/> new pdf-tok");
    }

    #[test]
    fn multiple_and_unsorted() {
        let out = replace_mentions("a @b c @d", &[m(7, 2, "D"), m(2, 2, "B")], |x| format!("[{}]", x.id));
        assert_eq!(out, "a [B] c [D]");
    }

    #[test]
    fn bad_spans_are_skipped() {
        let t = "hello @bob";
        let out = replace_mentions(t, &[m(6, 99, "x"), m(0, 0, "y"), m(6, 4, "ok"), m(7, 2, "overlap")], |x| format!("<{}>", x.id));
        assert_eq!(out, "hello <ok>");
    }

    #[test]
    fn offsets_are_chars_not_bytes() {
        // 😀 is 4 UTF-8 bytes, 2 UTF-16 units, 1 char
        let t = "😀 \u{FFFC}!";
        assert_eq!(utf16_to_char_offset(t, 0), Some(0));
        assert_eq!(utf16_to_char_offset(t, 1), None); // inside the surrogate pair
        assert_eq!(utf16_to_char_offset(t, 3), Some(2)); // the placeholder
        assert_eq!(utf16_to_char_offset(t, 5), Some(4)); // end of text
        assert_eq!(utf16_to_char_offset(t, 6), None);
        let out = replace_mentions(t, &[m(2, 1, "u")], |_| "@u".into());
        assert_eq!(out, "😀 @u!");
    }

    #[test]
    fn extract_round_trips_the_inbound_markup() {
        let (t, sp) = extract_mentions("hi <mention user=\"6c1e\" self=\"true\"/>, and <mention user='x'/>!");
        assert_eq!(t, "hi \u{FFFC}, and \u{FFFC}!");
        assert_eq!(sp.iter().map(|m| (m.start, m.len, m.id.as_str())).collect::<Vec<_>>(), [(3, 1, "6c1e"), (10, 1, "x")]);
    }

    #[test]
    fn extract_decodes_entities_and_skips_code() {
        let (t, sp) = extract_mentions("`<mention user=\"a\"/>` <mention user=\"b&amp;c\"/>");
        assert_eq!(t, "`<mention user=\"a\"/>` \u{FFFC}");
        assert_eq!(sp[0].id, "b&c");
        let (t, sp) = extract_mentions("```\n<mention user=\"a\"/>\n``` ok");
        assert!(sp.is_empty() && t.starts_with("```"));
    }

    #[test]
    fn extract_leaves_malformed_tags_alone() {
        for bad in ["<mention>", "<mention user=\"\"/>", "<mention user=\"a\"", "<mention user=a/>", "<mentioned user=\"a\"/>"] {
            let (t, sp) = extract_mentions(bad);
            assert_eq!((t.as_str(), sp.len()), (bad, 0), "{bad}");
        }
    }

    #[test]
    fn reposition_survives_a_length_changing_rewrite() {
        let (t, sp) = extract_mentions("a \u{2014} <mention user=\"u\"/> -- <mention user=\"v\"/>");
        let rewritten = t.replace('\u{2014}', "-").replace(" -- ", " - ");
        let moved = reposition_placeholders(&rewritten, &sp);
        assert_eq!(moved.iter().map(|m| (m.start, m.id.as_str())).collect::<Vec<_>>(), [(4, "u"), (8, "v")]);
        assert!(reposition_placeholders("no placeholders", &sp).is_empty());
    }

    #[test]
    fn extract_counts_chars_not_bytes() {
        let (t, sp) = extract_mentions("😀<mention user=\"u\"/>😀");
        assert_eq!(t, "😀\u{FFFC}😀");
        assert_eq!(sp[0].start, 1);
        assert_eq!(char_to_utf16_offset(&t, sp[0].start), 2);
    }

    #[test]
    fn resolve_placeholders_repositions_kept_spans() {
        let (t, sp) = extract_mentions("<mention user=\"bad\"/> and <mention user=\"good\"/>");
        let (out, kept) = resolve_placeholders(&t, &sp, |m| {
            if m.id == "good" { Slot::Keep } else { Slot::Text(format!("@{}", m.id)) }
        });
        assert_eq!(out, "@bad and \u{FFFC}");
        assert_eq!(kept.len(), 1);
        assert_eq!((kept[0].start, kept[0].id.as_str()), (9, "good"));
    }
}

#[cfg(test)]
mod wire_tests {
    use super::*;
    use serde::de::DeserializeOwned;

    fn round_trip<T: Serialize + DeserializeOwned>(v: &T) -> T {
        let frame = encode_frame(v).expect("encode");
        let mut rd = &frame[..];
        let out = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(read_frame::<T, _>(&mut rd))
            .expect("read")
            .expect("one frame");
        assert!(rd.is_empty(), "frame consumed exactly");
        out
    }

    fn mention(start: usize, id: &str) -> Mention {
        Mention { start, len: 1, id: id.into(), is_self: false }
    }

    #[test]
    fn envelope_with_every_optional_field_set_and_unset() {
        let full = Envelope {
            id: 7,
            payload: Request::SendText {
                chat: "c".into(),
                text: "hi \u{FFFC}".into(),
                reply_to: Some("12".into()),
                mentions: vec!["a".into()],
                mention_spans: vec![mention(3, "u")],
                tokens: Some(TokenUsage {
                    input: 5,
                    cached: 2,
                    output: 3,
                    rounds: 2,
                    scope: Some(RecallReach::ThisChat),
                }),
                status: false,
            },
        };
        let back = round_trip(&full);
        assert_eq!(format!("{full:?}"), format!("{back:?}"));

        let bare = Envelope {
            id: 8,
            payload: Request::SendText {
                chat: "c".into(),
                text: "x".into(),
                reply_to: None,
                mentions: vec![],
                mention_spans: vec![],
                tokens: None,
                status: true,
            },
        };
        assert_eq!(format!("{bare:?}"), format!("{:?}", round_trip(&bare)));
    }

    #[test]
    fn token_footer_ends_with_the_round_count() {
        assert_eq!(TokenUsage::append_to(None, "hi".into()), "hi");
        let one = TokenUsage { input: 1234, cached: 1000, output: 56, rounds: 1, scope: None };
        assert_eq!(
            TokenUsage::append_to(Some(one), "hi".into()),
            "hi\n\n[tokens: in 1234, cached 1000, out 56, 1 round]"
        );
        let three = TokenUsage { rounds: 3, ..one };
        assert_eq!(
            TokenUsage::append_to(Some(three), "hi".into()),
            "hi\n\n[tokens: in 1234, cached 1000, out 56, 3 rounds]"
        );
        // the bound is the widest footer there is: every count maxed and the
        // longest scope name
        let max = TokenUsage {
            input: u64::MAX,
            cached: u64::MAX,
            output: u64::MAX,
            rounds: u64::MAX,
            scope: Some(RecallReach::OtherChats),
        };
        assert_eq!(TokenUsage::append_to(Some(max), String::new()).len(), TokenUsage::MAX_FOOTER_BYTES);
    }

    #[test]
    fn the_footer_names_the_scope_only_when_it_read_past_this_chat() {
        let one = TokenUsage { input: 5, cached: 0, output: 3, rounds: 1, scope: Some(RecallReach::ThisChat) };
        assert_eq!(one.footer(), "[tokens: in 5, cached 0, out 3, 1 round]");
        let all = TokenUsage { scope: Some(RecallReach::All), ..one };
        assert_eq!(all.footer(), "[tokens: in 5, cached 0, out 3, 1 round · scope: all]");
        let desk = TokenUsage { scope: Some(RecallReach::OtherChats), ..one };
        assert_eq!(desk.footer(), "[tokens: in 5, cached 0, out 3, 1 round · scope: other_chats]");
    }

    #[test]
    fn inline_attachment_bytes_survive() {
        let bytes: Vec<u8> = (0..=255u8).cycle().take(100_000).collect();
        let req = Envelope {
            id: 1,
            payload: Request::SendMedia {
                chat: "c".into(),
                text: String::new(),
                attachments: vec![Attachment::inline("text/plain", "reply.txt", bytes.clone())],
                reply_to: None,
                tokens: None,
            },
        };
        let frame = encode_frame(&req).unwrap();
        assert!(frame.len() < bytes.len() + 200, "binary, not a JSON number array: {}", frame.len());
        let Envelope { payload: Request::SendMedia { attachments, .. }, .. } = round_trip(&req) else {
            panic!("wrong variant")
        };
        assert_eq!(attachments[0].data.as_deref(), Some(&bytes[..]));
        assert_eq!(attachments[0].filename.as_deref(), Some("reply.txt"));
    }

    #[test]
    fn reply_carries_json_result_and_chat_push() {
        let reply = Reply {
            id: 3,
            ok: Some(true),
            error: None,
            result: Some(serde_json::json!({ "message_id": "42", "nested": { "a": [1, 2, null] } })),
            chat_push: Some(ChatPush::Inbound {
                chat: "c".into(),
                sender: "s".into(),
                sender_name: None,
                text: "\u{FFFC} hi".into(),
                attachments: vec![],
                reply_to: None,
                pub_ts_ms: 9,
                message_id: "m".into(),
                mentioned: true,
                mentions: vec![mention(0, "u")],
                from_me: true,
                backlog: false,
            }),
            connection_push: None,
        };
        let back = round_trip(&reply);
        assert_eq!(back.result, reply.result);
        assert_eq!(format!("{:?}", back.chat_push), format!("{:?}", reply.chat_push));

        let none = Reply { id: 4, ok: None, error: Some("e".into()), result: None, chat_push: None, connection_push: None };
        assert_eq!(round_trip(&none).result, None);
    }

    #[test]
    fn poll_requests_and_push_round_trip() {
        // every poll request, with the optional fields both set and unset
        for req in [
            Request::CreatePoll {
                chat: "c".into(),
                question: "which?".into(),
                options: vec!["a".into(), "b".into()],
                allow_multiple: true,
            },
            Request::CreatePoll {
                chat: "c".into(),
                question: "q".into(),
                options: vec!["a".into(), "b".into()],
                allow_multiple: false,
            },
            Request::VotePoll {
                chat: "c".into(),
                target: "1700000000000".into(),
                target_author: Some("aci".into()),
                options: vec![0, 2],
                vote_count: Some(3),
            },
            Request::VotePoll {
                chat: "c".into(),
                target: "1700000000000".into(),
                target_author: None,
                options: vec![],
                vote_count: None,
            },
            Request::TerminatePoll {
                chat: "c".into(),
                target: "1700000000000".into(),
                target_author: Some("aci".into()),
            },
            Request::TerminatePoll {
                chat: "c".into(),
                target: "1700000000000".into(),
                target_author: None,
            },
        ] {
            let env = Envelope { id: 1, payload: req };
            assert_eq!(format!("{env:?}"), format!("{:?}", round_trip(&env)));
        }

        // the inbound vote push, carried on a Reply like any other chat push
        let vote = ChatPush::PollVote {
            chat: "c".into(),
            sender: "s".into(),
            target: "1700000000000".into(),
            options: vec![1],
            pub_ts_ms: 9,
        };
        let push = Reply {
            id: 0,
            ok: None,
            error: None,
            result: None,
            chat_push: Some(vote),
            connection_push: None,
        };
        let back = round_trip(&push);
        assert_eq!(format!("{:?}", back.chat_push), format!("{:?}", push.chat_push));
    }

    #[test]
    fn nested_register_enums_round_trip() {
        let env = Envelope {
            id: 2,
            payload: Request::Register {
                identity: "me".into(),
                ext: RegisterExt::Signal(SignalRegisterExt::default()),
            },
        };
        assert_eq!(format!("{env:?}"), format!("{:?}", round_trip(&env)));
    }

    #[tokio::test]
    async fn framing_edges() {
        // clean EOF between frames
        let mut empty: &[u8] = &[];
        assert!(read_frame::<Envelope, _>(&mut empty).await.unwrap().is_none());
        // oversize length prefix is refused before allocating
        let mut huge: &[u8] = &(MAX_FRAME as u32 + 1).to_be_bytes();
        let e = read_frame::<Envelope, _>(&mut huge).await.unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
        // garbage payload
        let mut junk: &[u8] = &[0, 0, 0, 3, 0xff, 0xff, 0xff];
        let e = read_frame::<Envelope, _>(&mut junk).await.unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
        // truncated body
        let mut cut: &[u8] = &[0, 0, 0, 9, 1, 2];
        assert!(read_frame::<Envelope, _>(&mut cut).await.is_err());
    }
}
