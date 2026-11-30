//! Versioned local state. Call from blocking workers in async sources.
use std::path::Path;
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

    pub fn conversation(&self, platform: &str, id: &str) -> anyhow::Result<Option<Conversation>> {
        let connection = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("store lock poisoned"))?;
        let row: Option<(String, String)> = connection.query_row(
            "SELECT executor, reference FROM conversations WHERE platform = ?1 AND conversation_id = ?2",
            params![platform, id], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?;
        row.map(|(kind, reference)| {
            if !valid_reference(&reference) {
                bail!("invalid stored reference; send @bot new <task>");
            }
            let executor = match kind.as_str() {
                "t3" => ExecutorKind::T3,
                "claude" => ExecutorKind::Claude,
                _ => bail!("unknown stored executor; send @bot new <task>"),
            };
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
    ) -> anyhow::Result<()> {
        if !valid_reference(&run.reference) {
            bail!("invalid executor reference");
        }
        self.0.lock().map_err(|_| anyhow::anyhow!("store lock poisoned"))?.execute(
            "INSERT INTO conversations (platform, conversation_id, executor, reference, updated_at)
             VALUES (?1, ?2, ?3, ?4, unixepoch())
             ON CONFLICT(platform, conversation_id) DO UPDATE SET executor = excluded.executor,
             reference = excluded.reference, updated_at = excluded.updated_at",
            params![platform, id, run.executor.to_string(), run.reference],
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
}

fn migrate(connection: &mut Connection) -> anyhow::Result<()> {
    let tx = connection.transaction()?;
    let version: u32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version > 1 {
        bail!("state schema {version} is newer than supported version 1");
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

    #[test]
    fn round_trip_and_clear() {
        let store = Store::open_in_memory().unwrap();
        store.set_conversation("discord", "123", &run()).unwrap();
        assert_eq!(store.conversation("discord", "123").unwrap(), Some(run()));
        assert_eq!(store.conversation("slack", "123").unwrap(), None);
        store.clear_conversation("discord", "123").unwrap();
        assert_eq!(store.conversation("discord", "123").unwrap(), None);
    }

    #[test]
    fn empty_file_migrates_reopens_and_has_private_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("state/state.db");
        std::fs::create_dir(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "").unwrap();
        let store = Store::open(&path).unwrap();
        store.set_conversation("discord", "123", &run()).unwrap();
        drop(store);
        assert_eq!(
            Store::open(&path)
                .unwrap()
                .conversation("discord", "123")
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
            assert!(store.set_conversation("discord", "123", &run).is_err());
        }
        store
            .0
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO conversations VALUES (?1, ?2, ?3, ?4, 0)",
                params!["discord", "123", "t3", "--help"],
            )
            .unwrap();
        assert!(store.conversation("discord", "123").is_err());
    }
}
