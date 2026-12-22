//! rusqlite-backed grammers [`Session`].
//!
//! grammers-session's own `SqliteSession` is built on libsql, which bundles
//! a second copy of SQLite whose `sqlite3_*` symbols collide with
//! `libsqlite3-sys` (presage, whatsapp-rust) as soon as the daemons are
//! linked into one binary. This is a port of that storage onto rusqlite.
//!
//! The on-disk schema (tables, columns, `PRAGMA user_version = 1`) is
//! identical to grammers' `SqliteSession`, so existing session files load
//! unchanged and can still be opened by either implementation.

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Mutex;

use grammers_client::session::types::{
    ChannelKind, ChannelState, DcOption, PeerAuth, PeerId, PeerInfo, PeerKind, UpdateState,
    UpdatesState,
};
use grammers_client::session::{Session, SessionData};
use rusqlite::{named_params, Connection, OptionalExtension};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

const VERSION: i64 = 1;

#[repr(u8)]
enum PeerSubtype {
    UserSelf = 1,
    UserBot = 2,
    UserSelfBot = 3,
    Megagroup = 4,
    Broadcast = 8,
    Gigagroup = 12,
}

struct Cache {
    home_dc: i32,
    dc_options: HashMap<i32, DcOption>,
}

pub struct RusqliteSession {
    db: Mutex<Connection>,
    cache: Mutex<Cache>,
}

fn init(conn: &mut Connection) -> rusqlite::Result<()> {
    let user_version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if user_version == VERSION {
        return Ok(());
    }
    if user_version == 0 {
        let tx = conn.transaction()?;
        tx.execute_batch(
            "CREATE TABLE dc_home (
                dc_id INTEGER NOT NULL,
                PRIMARY KEY(dc_id));
            CREATE TABLE dc_option (
                dc_id INTEGER NOT NULL,
                ipv4 TEXT NOT NULL,
                ipv6 TEXT NOT NULL,
                auth_key BLOB,
                PRIMARY KEY (dc_id));
            CREATE TABLE peer_info (
                peer_id INTEGER NOT NULL,
                hash INTEGER,
                subtype INTEGER,
                PRIMARY KEY (peer_id));
            CREATE TABLE update_state (
                pts INTEGER NOT NULL,
                qts INTEGER NOT NULL,
                date INTEGER NOT NULL,
                seq INTEGER NOT NULL);
            CREATE TABLE channel_state (
                peer_id INTEGER NOT NULL,
                pts INTEGER NOT NULL,
                PRIMARY KEY (peer_id));",
        )?;
        tx.commit()?;
    }
    // PRAGMA can't take bound parameters; VERSION is a constant.
    conn.execute_batch(&format!("PRAGMA user_version = {VERSION}"))
}

impl RusqliteSession {
    /// Open (creating if needed) the session database at `path`.
    pub fn open<P: AsRef<Path>>(path: P) -> rusqlite::Result<Self> {
        let mut conn = Connection::open(path)?;
        init(&mut conn)?;

        // Statically-known DCs and a default home DC come from the
        // library's own defaults; rows in the database override them.
        let defaults = SessionData::default();
        let mut home_dc = defaults.home_dc;
        let mut dc_options = defaults.dc_options;

        if let Some(dc) = conn
            .query_row("SELECT dc_id FROM dc_home LIMIT 1", [], |r| r.get::<_, i32>(0))
            .optional()?
        {
            home_dc = dc;
        }
        let mut stmt = conn.prepare("SELECT dc_id, ipv4, ipv6, auth_key FROM dc_option")?;
        let rows = stmt.query_map([], |r| {
            let ipv4: String = r.get(1)?;
            let ipv6: String = r.get(2)?;
            let bad = |e: std::net::AddrParseError| {
                rusqlite::Error::FromSqlConversionFailure(
                    1,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            };
            Ok(DcOption {
                id: r.get(0)?,
                ipv4: ipv4.parse().map_err(bad)?,
                ipv6: ipv6.parse().map_err(bad)?,
                auth_key: r
                    .get::<_, Option<Vec<u8>>>(3)?
                    .and_then(|k| <[u8; 256]>::try_from(k).ok()),
            })
        })?;
        for dc in rows {
            let dc = dc?;
            dc_options.insert(dc.id, dc);
        }
        drop(stmt);

        Ok(Self {
            db: Mutex::new(conn),
            cache: Mutex::new(Cache { home_dc, dc_options }),
        })
    }

    /// Run `f` on the connection. A failing write is logged, not fatal:
    /// the in-memory cache still serves the current process.
    fn with_db<T>(&self, what: &str, f: impl FnOnce(&mut Connection) -> rusqlite::Result<T>) -> Option<T> {
        let mut conn = self.db.lock().unwrap();
        match f(&mut conn) {
            Ok(v) => Some(v),
            Err(e) => {
                tracing::error!(error = %e, "telegram session: {what} failed");
                None
            }
        }
    }
}

impl Session for RusqliteSession {
    fn home_dc_id(&self) -> i32 {
        self.cache.lock().unwrap().home_dc
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, ()> {
        self.cache.lock().unwrap().home_dc = dc_id;
        Box::pin(async move {
            self.with_db("set_home_dc_id", |c| {
                let tx = c.transaction()?;
                tx.execute("DELETE FROM dc_home", [])?;
                tx.execute("INSERT INTO dc_home VALUES (:dc_id)", named_params! {":dc_id": dc_id})?;
                tx.commit()
            });
        })
    }

    fn dc_option(&self, dc_id: i32) -> Option<DcOption> {
        self.cache.lock().unwrap().dc_options.get(&dc_id).cloned()
    }

    fn set_dc_option(&self, dc_option: &DcOption) -> BoxFuture<'_, ()> {
        self.cache
            .lock()
            .unwrap()
            .dc_options
            .insert(dc_option.id, dc_option.clone());
        let dc = dc_option.clone();
        Box::pin(async move {
            self.with_db("set_dc_option", |c| {
                c.execute(
                    "INSERT OR REPLACE INTO dc_option VALUES (:dc_id, :ipv4, :ipv6, :auth_key)",
                    named_params! {
                        ":dc_id": dc.id,
                        ":ipv4": dc.ipv4.to_string(),
                        ":ipv6": dc.ipv6.to_string(),
                        ":auth_key": dc.auth_key.map(|k| k.to_vec()),
                    },
                )
            });
        })
    }

    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Option<PeerInfo>> {
        Box::pin(async move {
            let map_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<PeerInfo> {
                let subtype = row.get::<_, Option<i64>>(2)?.map(|s| s as u8);
                Ok(match peer.kind() {
                    PeerKind::User | PeerKind::UserSelf => PeerInfo::User {
                        id: PeerId::user(row.get::<_, i64>(0)?).bare_id(),
                        auth: row.get::<_, Option<i64>>(1)?.map(PeerAuth::from_hash),
                        bot: subtype.map(|s| s & PeerSubtype::UserBot as u8 != 0),
                        is_self: subtype.map(|s| s & PeerSubtype::UserSelf as u8 != 0),
                    },
                    PeerKind::Chat => PeerInfo::Chat { id: peer.bare_id() },
                    PeerKind::Channel => PeerInfo::Channel {
                        id: peer.bare_id(),
                        auth: row.get::<_, Option<i64>>(1)?.map(PeerAuth::from_hash),
                        kind: subtype.and_then(|s| {
                            if (s & PeerSubtype::Gigagroup as u8) == PeerSubtype::Gigagroup as u8 {
                                Some(ChannelKind::Gigagroup)
                            } else if s & PeerSubtype::Broadcast as u8 != 0 {
                                Some(ChannelKind::Broadcast)
                            } else if s & PeerSubtype::Megagroup as u8 != 0 {
                                Some(ChannelKind::Megagroup)
                            } else {
                                None
                            }
                        }),
                    },
                })
            };
            self.with_db("peer", |c| {
                if peer.kind() == PeerKind::UserSelf {
                    c.query_row(
                        "SELECT peer_id, hash, subtype FROM peer_info WHERE subtype & :type LIMIT 1",
                        named_params! {":type": PeerSubtype::UserSelf as i64},
                        map_row,
                    )
                    .optional()
                } else {
                    c.query_row(
                        "SELECT peer_id, hash, subtype FROM peer_info WHERE peer_id = :peer_id LIMIT 1",
                        named_params! {":peer_id": peer.bot_api_dialog_id()},
                        map_row,
                    )
                    .optional()
                }
            })
            .flatten()
        })
    }

    fn cache_peer(&self, peer: &PeerInfo) -> BoxFuture<'_, ()> {
        let peer = peer.clone();
        Box::pin(async move {
            let subtype = match peer {
                PeerInfo::User { bot, is_self, .. } => {
                    match (bot.unwrap_or_default(), is_self.unwrap_or_default()) {
                        (true, true) => Some(PeerSubtype::UserSelfBot),
                        (true, false) => Some(PeerSubtype::UserBot),
                        (false, true) => Some(PeerSubtype::UserSelf),
                        (false, false) => None,
                    }
                }
                PeerInfo::Chat { .. } => None,
                PeerInfo::Channel { kind, .. } => kind.map(|kind| match kind {
                    ChannelKind::Megagroup => PeerSubtype::Megagroup,
                    ChannelKind::Broadcast => PeerSubtype::Broadcast,
                    ChannelKind::Gigagroup => PeerSubtype::Gigagroup,
                }),
            };
            let peer_id = peer.id().bot_api_dialog_id();
            let hash = peer.auth().map(|a| a.hash());
            let subtype = subtype.map(|s| s as i64);
            self.with_db("cache_peer", |c| {
                c.execute(
                    "INSERT OR REPLACE INTO peer_info VALUES (:peer_id, :hash, :subtype)",
                    named_params! {":peer_id": peer_id, ":hash": hash, ":subtype": subtype},
                )
            });
        })
    }

    fn updates_state(&self) -> BoxFuture<'_, UpdatesState> {
        Box::pin(async move {
            self.with_db("updates_state", |c| {
                let mut state = c
                    .query_row("SELECT pts, qts, date, seq FROM update_state LIMIT 1", [], |r| {
                        Ok(UpdatesState {
                            pts: r.get(0)?,
                            qts: r.get(1)?,
                            date: r.get(2)?,
                            seq: r.get(3)?,
                            channels: Vec::new(),
                        })
                    })
                    .optional()?
                    .unwrap_or_default();
                let mut stmt = c.prepare("SELECT peer_id, pts FROM channel_state")?;
                state.channels = stmt
                    .query_map([], |r| Ok(ChannelState { id: r.get(0)?, pts: r.get(1)? }))?
                    .collect::<rusqlite::Result<_>>()?;
                Ok(state)
            })
            .unwrap_or_default()
        })
    }

    fn set_update_state(&self, update: UpdateState) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.with_db("set_update_state", |c| {
                let tx = c.transaction()?;
                match update {
                    UpdateState::All(s) => {
                        tx.execute("DELETE FROM update_state", [])?;
                        tx.execute(
                            "INSERT INTO update_state VALUES (:pts, :qts, :date, :seq)",
                            named_params! {":pts": s.pts, ":qts": s.qts, ":date": s.date, ":seq": s.seq},
                        )?;
                        tx.execute("DELETE FROM channel_state", [])?;
                        for ch in s.channels {
                            tx.execute(
                                "INSERT INTO channel_state VALUES (:peer_id, :pts)",
                                named_params! {":peer_id": ch.id, ":pts": ch.pts},
                            )?;
                        }
                    }
                    UpdateState::Primary { pts, date, seq } => {
                        let have = tx
                            .query_row("SELECT 1 FROM update_state LIMIT 1", [], |_| Ok(()))
                            .optional()?
                            .is_some();
                        if have {
                            tx.execute(
                                "UPDATE update_state SET pts = :pts, date = :date, seq = :seq",
                                named_params! {":pts": pts, ":date": date, ":seq": seq},
                            )?;
                        } else {
                            tx.execute(
                                "INSERT INTO update_state VALUES (:pts, 0, :date, :seq)",
                                named_params! {":pts": pts, ":date": date, ":seq": seq},
                            )?;
                        }
                    }
                    UpdateState::Secondary { qts } => {
                        let have = tx
                            .query_row("SELECT 1 FROM update_state LIMIT 1", [], |_| Ok(()))
                            .optional()?
                            .is_some();
                        if have {
                            tx.execute(
                                "UPDATE update_state SET qts = :qts",
                                named_params! {":qts": qts},
                            )?;
                        } else {
                            tx.execute(
                                "INSERT INTO update_state VALUES (0, :qts, 0, 0)",
                                named_params! {":qts": qts},
                            )?;
                        }
                    }
                    UpdateState::Channel { id, pts } => {
                        tx.execute(
                            "INSERT OR REPLACE INTO channel_state VALUES (:peer_id, :pts)",
                            named_params! {":peer_id": id, ":pts": pts},
                        )?;
                    }
                }
                tx.commit()
            });
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn round_trip() {
        let dir = std::env::temp_dir().join(format!("tg-session-{}", std::process::id()));
        let _ = std::fs::remove_file(&dir);
        let s = RusqliteSession::open(&dir).unwrap();

        let default_home = s.home_dc_id();
        s.set_home_dc_id(default_home + 1).await;
        assert_eq!(s.home_dc_id(), default_home + 1);
        assert!(s.dc_option(1).is_some(), "known DCs are seeded");

        let mut dc = s.dc_option(1).unwrap();
        dc.auth_key = Some([7; 256]);
        s.set_dc_option(&dc).await;

        assert_eq!(s.peer(PeerId::self_user()).await, None);
        let me = PeerInfo::User { id: 1, auth: None, bot: Some(true), is_self: Some(true) };
        s.cache_peer(&me).await;
        assert_eq!(s.peer(PeerId::self_user()).await, Some(me.clone()));
        assert_eq!(s.peer(PeerId::user(1)).await, Some(me));
        let ch = PeerInfo::Channel {
            id: 1,
            auth: Some(PeerAuth::from_hash(-1)),
            kind: Some(ChannelKind::Broadcast),
        };
        s.cache_peer(&ch).await;
        assert_eq!(s.peer(PeerId::channel(1)).await, Some(ch));

        assert_eq!(s.updates_state().await, UpdatesState::default());
        s.set_update_state(UpdateState::All(UpdatesState {
            pts: 1,
            qts: 2,
            date: 3,
            seq: 4,
            channels: vec![ChannelState { id: 5, pts: 6 }, ChannelState { id: 7, pts: 8 }],
        }))
        .await;
        s.set_update_state(UpdateState::Primary { pts: 2, date: 4, seq: 5 }).await;
        s.set_update_state(UpdateState::Secondary { qts: 3 }).await;
        s.set_update_state(UpdateState::Channel { id: 7, pts: 9 }).await;
        let expect = UpdatesState {
            pts: 2,
            qts: 3,
            date: 4,
            seq: 5,
            channels: vec![ChannelState { id: 5, pts: 6 }, ChannelState { id: 7, pts: 9 }],
        };
        assert_eq!(s.updates_state().await, expect);

        // Reopen: everything must come back from disk.
        drop(s);
        let s = RusqliteSession::open(&dir).unwrap();
        assert_eq!(s.home_dc_id(), default_home + 1);
        assert_eq!(s.dc_option(1).unwrap().auth_key, Some([7; 256]));
        assert_eq!(s.updates_state().await, expect);
        assert!(s.peer(PeerId::self_user()).await.is_some());
        let _ = std::fs::remove_file(&dir);
    }
}
