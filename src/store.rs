//! Versioned local state. Call from blocking workers in async sources.
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, bail};
use rusqlite::{Connection, OptionalExtension, params};

use crate::config::ExecutorKind;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conversation {
    pub executor: ExecutorKind,
    pub reference: String,
}

pub fn valid_reference(reference: &str) -> bool {
    !reference.is_empty()
        && !reference.starts_with('-')
        && reference
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || ":-_.".contains(c))
}

/// A channel that registered itself (`[discord.auto_register]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registration {
    pub channel_id: u64,
    pub project: PathBuf,
    pub executor: ExecutorKind,
    pub worktree: Option<String>,
}

fn parse_executor(kind: &str) -> anyhow::Result<ExecutorKind> {
    Ok(match kind {
        "t3" => ExecutorKind::T3,
        "claude" => ExecutorKind::Claude,
        _ => bail!("unknown stored executor `{kind}`"),
    })
}

pub struct Store(Mutex<Connection>);

impl Store {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::create_dir_all(parent)?;
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)?;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        Self::from_connection(Connection::open(path)?)
    }

    #[cfg(test)]
    pub fn open_in_memory() -> anyhow::Result<Self> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    fn from_connection(mut connection: Connection) -> anyhow::Result<Self> {
        migrate(&mut connection)?;
        Ok(Self(Mutex::new(connection)))
    }

    /// The stored run of a conversation, if it was started in `project`. A run
    /// started under another project (the channel now routes elsewhere) counts
    /// as none; a row without a project (from schema version 1) is accepted.
    pub fn conversation(
        &self,
        platform: &str,
        id: &str,
        project: &Path,
    ) -> anyhow::Result<Option<Conversation>> {
        let connection = self.lock()?;
        let row: Option<(String, String, Option<String>)> = connection.query_row(
            "SELECT executor, reference, project FROM conversations WHERE platform = ?1 AND conversation_id = ?2",
            params![platform, id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).optional()?;
        let row = row.filter(|(_, _, stored)| {
            stored
                .as_deref()
                .is_none_or(|stored| Path::new(stored) == project)
        });
        row.map(|(kind, reference, _)| {
            if !valid_reference(&reference) {
                bail!("invalid stored reference; send @bot new <task>");
            }
            let executor =
                parse_executor(&kind).context("unknown stored executor; send @bot new <task>")?;
            Ok(Conversation {
                executor,
                reference,
            })
        })
        .transpose()
    }

    pub fn set_conversation(
        &self,
        platform: &str,
        id: &str,
        run: &Conversation,
        project: &Path,
    ) -> anyhow::Result<()> {
        if !valid_reference(&run.reference) {
            bail!("invalid executor reference");
        }
        let project = project
            .to_str()
            .context("project path is not valid UTF-8")?;
        self.lock()?.execute(
            "INSERT INTO conversations (platform, conversation_id, executor, reference, updated_at, project)
             VALUES (?1, ?2, ?3, ?4, unixepoch(), ?5)
             ON CONFLICT(platform, conversation_id) DO UPDATE SET executor = excluded.executor,
             reference = excluded.reference, updated_at = excluded.updated_at,
             project = excluded.project",
            params![platform, id, run.executor.to_string(), run.reference, project],
        )?;
        Ok(())
    }

    pub fn clear_conversation(&self, platform: &str, id: &str) -> anyhow::Result<()> {
        self.0
            .lock()
            .map_err(|_| anyhow::anyhow!("store lock poisoned"))?
            .execute(
                "DELETE FROM conversations WHERE platform = ?1 AND conversation_id = ?2",
                params![platform, id],
            )?;
        Ok(())
    }

    fn lock(&self) -> anyhow::Result<std::sync::MutexGuard<'_, Connection>> {
        self.0
            .lock()
            .map_err(|_| anyhow::anyhow!("store lock poisoned"))
    }

    /// Every registered channel of `platform`.
    pub fn registrations(&self, platform: &str) -> anyhow::Result<Vec<Registration>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT channel_id, project, executor, worktree FROM registered_channels
             WHERE platform = ?1 ORDER BY created_at",
        )?;
        let rows = statement.query_map(params![platform], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })?;
        rows.map(|row| {
            let (id, project, executor, worktree) = row?;
            Ok(Registration {
                channel_id: id.parse().context("invalid stored channel id")?,
                project: project.into(),
                executor: parse_executor(&executor)?,
                worktree,
            })
        })
        .collect()
    }

    /// Registers a channel and drops its pending question, in one transaction.
    pub fn register_channel(
        &self,
        platform: &str,
        registration: &Registration,
    ) -> anyhow::Result<()> {
        let project = registration
            .project
            .to_str()
            .context("project path is not valid UTF-8")?;
        let id = registration.channel_id.to_string();
        let mut connection = self.lock()?;
        let tx = connection.transaction()?;
        tx.execute(
            "INSERT INTO registered_channels (platform, channel_id, project, executor, worktree, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, unixepoch())
             ON CONFLICT(platform, channel_id) DO UPDATE SET project = excluded.project,
             executor = excluded.executor, worktree = excluded.worktree, created_at = excluded.created_at",
            params![platform, id, project, registration.executor.to_string(), registration.worktree],
        )?;
        tx.execute(
            "DELETE FROM pending_registrations WHERE platform = ?1 AND channel_id = ?2",
            params![platform, id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Removes a registration; returns whether there was one.
    pub fn unregister_channel(&self, platform: &str, channel_id: u64) -> anyhow::Result<bool> {
        Ok(self.lock()?.execute(
            "DELETE FROM registered_channels WHERE platform = ?1 AND channel_id = ?2",
            params![platform, channel_id.to_string()],
        )? > 0)
    }

    /// Remembers that the bot asked which folder a channel should use.
    pub fn set_pending(&self, platform: &str, channel_id: u64) -> anyhow::Result<()> {
        self.lock()?.execute(
            "INSERT INTO pending_registrations (platform, channel_id, asked_at)
             VALUES (?1, ?2, unixepoch())
             ON CONFLICT(platform, channel_id) DO UPDATE SET asked_at = excluded.asked_at",
            params![platform, channel_id.to_string()],
        )?;
        Ok(())
    }

    pub fn is_pending(&self, platform: &str, channel_id: u64) -> anyhow::Result<bool> {
        Ok(self
            .lock()?
            .query_row(
                "SELECT 1 FROM pending_registrations WHERE platform = ?1 AND channel_id = ?2",
                params![platform, channel_id.to_string()],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }
}

/// The newest schema this build reads and writes.
const SCHEMA_VERSION: u32 = 2;

fn migrate(connection: &mut Connection) -> anyhow::Result<()> {
    let tx = connection.transaction()?;
    let version: u32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version > SCHEMA_VERSION {
        bail!("state schema {version} is newer than supported version {SCHEMA_VERSION}");
    }
    if version == 0 {
        tx.execute_batch(
            "CREATE TABLE conversations (
            platform TEXT NOT NULL, conversation_id TEXT NOT NULL,
            executor TEXT NOT NULL, reference TEXT NOT NULL, updated_at INTEGER NOT NULL,
            PRIMARY KEY(platform, conversation_id)
        ); PRAGMA user_version = 1;",
        )
        .context("migrating state schema")?;
    }
    if version < 2 {
        tx.execute_batch(
            "CREATE TABLE registered_channels (
            platform TEXT NOT NULL, channel_id TEXT NOT NULL,
            project TEXT NOT NULL, executor TEXT NOT NULL, worktree TEXT,
            created_at INTEGER NOT NULL,
            PRIMARY KEY(platform, channel_id)
        );
        ALTER TABLE conversations ADD COLUMN project TEXT;
        CREATE TABLE pending_registrations (
            platform TEXT NOT NULL, channel_id TEXT NOT NULL, asked_at INTEGER NOT NULL,
            PRIMARY KEY(platform, channel_id)
        ); PRAGMA user_version = 2;",
        )
        .context("migrating state schema to version 2")?;
    }
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn run() -> Conversation {
        Conversation {
            executor: ExecutorKind::T3,
            reference: "thread:example-1".into(),
        }
    }

    const P: &str = "/projects/example";

    #[test]
    fn round_trip_and_clear() {
        let store = Store::open_in_memory().unwrap();
        store
            .set_conversation("discord", "123", &run(), P.as_ref())
            .unwrap();
        assert_eq!(
            store.conversation("discord", "123", P.as_ref()).unwrap(),
            Some(run())
        );
        assert_eq!(
            store.conversation("slack", "123", P.as_ref()).unwrap(),
            None
        );
        store.clear_conversation("discord", "123").unwrap();
        assert_eq!(
            store.conversation("discord", "123", P.as_ref()).unwrap(),
            None
        );
    }

    #[test]
    fn empty_file_migrates_reopens_and_has_private_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("state/state.db");
        std::fs::create_dir(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "").unwrap();
        let store = Store::open(&path).unwrap();
        store
            .set_conversation("discord", "123", &run(), P.as_ref())
            .unwrap();
        drop(store);
        assert_eq!(
            Store::open(&path)
                .unwrap()
                .conversation("discord", "123", P.as_ref())
                .unwrap(),
            Some(run())
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::metadata(path.parent().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }

    #[test]
    fn rejects_invalid_written_and_stored_reference() {
        let store = Store::open_in_memory().unwrap();
        for reference in ["", "--help", "x/y", "x\ny"] {
            let run = Conversation {
                reference: reference.into(),
                ..run()
            };
            assert!(
                store
                    .set_conversation("discord", "123", &run, P.as_ref())
                    .is_err()
            );
        }
        store
            .0
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO conversations VALUES (?1, ?2, ?3, ?4, 0, NULL)",
                params!["discord", "123", "t3", "--help"],
            )
            .unwrap();
        assert!(store.conversation("discord", "123", P.as_ref()).is_err());
    }

    fn registration() -> Registration {
        Registration {
            channel_id: 123456789012345678,
            project: "/projects/example-project".into(),
            executor: ExecutorKind::T3,
            worktree: Some("main".into()),
        }
    }

    #[test]
    fn registrations_round_trip_and_clear_the_pending_question() {
        let store = Store::open_in_memory().unwrap();
        let id = registration().channel_id;
        assert!(!store.is_pending("discord", id).unwrap());
        store.set_pending("discord", id).unwrap();
        store.set_pending("discord", id).unwrap();
        assert!(store.is_pending("discord", id).unwrap());
        assert!(!store.is_pending("slack", id).unwrap());
        store.register_channel("discord", &registration()).unwrap();
        assert!(!store.is_pending("discord", id).unwrap());
        assert_eq!(
            store.registrations("discord").unwrap(),
            vec![registration()]
        );
        assert!(store.registrations("slack").unwrap().is_empty());
        assert!(store.unregister_channel("discord", id).unwrap());
        assert!(!store.unregister_channel("discord", id).unwrap());
        assert!(store.registrations("discord").unwrap().is_empty());
    }

    #[test]
    fn version_1_database_migrates_in_place_and_reopens() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("state.db");
        {
            let connection = Connection::open(&path).unwrap();
            connection
                .execute_batch(
                    "CREATE TABLE conversations (
                    platform TEXT NOT NULL, conversation_id TEXT NOT NULL,
                    executor TEXT NOT NULL, reference TEXT NOT NULL, updated_at INTEGER NOT NULL,
                    PRIMARY KEY(platform, conversation_id)
                ); PRAGMA user_version = 1;
                INSERT INTO conversations VALUES ('discord', '123', 't3', 'thread:example-1', 0);",
                )
                .unwrap();
        }
        let store = Store::open(&path).unwrap();
        assert_eq!(
            store.conversation("discord", "123", P.as_ref()).unwrap(),
            Some(run())
        );
        store.register_channel("discord", &registration()).unwrap();
        store.set_pending("discord", 42).unwrap();
        drop(store);
        let store = Store::open(&path).unwrap();
        let version: u32 = store
            .lock()
            .unwrap()
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 2);
        assert_eq!(
            store.conversation("discord", "123", P.as_ref()).unwrap(),
            Some(run())
        );
        assert_eq!(
            store.registrations("discord").unwrap(),
            vec![registration()]
        );
        assert!(store.is_pending("discord", 42).unwrap());
        // A row from version 1 has no project and is accepted for any.
        assert_eq!(
            store
                .conversation("discord", "123", Path::new("/projects/any"))
                .unwrap(),
            Some(run())
        );
    }

    #[test]
    fn a_run_from_another_project_is_no_stored_run() {
        let store = Store::open_in_memory().unwrap();
        let other = Path::new("/projects/other");
        store
            .set_conversation("discord", "123", &run(), P.as_ref())
            .unwrap();
        assert_eq!(store.conversation("discord", "123", other).unwrap(), None);
        assert_eq!(
            store.conversation("discord", "123", P.as_ref()).unwrap(),
            Some(run())
        );
        // Starting over in the other project replaces the row.
        store
            .set_conversation("discord", "123", &run(), other)
            .unwrap();
        assert_eq!(
            store.conversation("discord", "123", P.as_ref()).unwrap(),
            None
        );
    }

    #[test]
    fn refuses_a_newer_schema() {
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch("PRAGMA user_version = 3;")
            .unwrap();
        assert!(Store::from_connection(connection).is_err());
    }
}
