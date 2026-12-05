//! Channels that registered themselves, and pending registration questions.

use anyhow::Context;
use rusqlite::{OptionalExtension, params};

use super::{Registration, Store, parse_executor};

impl Store {
    /// Every registered channel of `platform`.
    pub fn registrations(&self, platform: &str) -> anyhow::Result<Vec<Registration>> {
        Ok(self
            .registrations_with_mention(platform)?
            .into_iter()
            .map(|(registration, _)| registration)
            .collect())
    }

    /// Every registered channel of `platform`, with whether a message there
    /// must mention the bot. Rows from before schema 5 have no stored value
    /// and count as `true`.
    pub fn registrations_with_mention(
        &self,
        platform: &str,
    ) -> anyhow::Result<Vec<(Registration, bool)>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT channel_id, project, executor, worktree, require_mention FROM registered_channels
             WHERE platform = ?1 ORDER BY created_at",
        )?;
        let rows = statement.query_map(params![platform], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<bool>>(4)?,
            ))
        })?;
        rows.map(|row| {
            let (id, project, executor, worktree, require_mention) = row?;
            Ok((
                Registration {
                    channel_id: id.parse().context("invalid stored channel id")?,
                    project: project.into(),
                    executor: parse_executor(&executor)?,
                    worktree,
                },
                require_mention.unwrap_or(true),
            ))
        })
        .collect()
    }

    /// Registers a channel where the bot must be mentioned.
    #[cfg(test)]
    pub fn register_channel(
        &self,
        platform: &str,
        registration: &Registration,
    ) -> anyhow::Result<()> {
        self.register_channel_with_mention(platform, registration, true)
    }

    /// Registers a channel and drops its pending question, in one transaction.
    pub fn register_channel_with_mention(
        &self,
        platform: &str,
        registration: &Registration,
        require_mention: bool,
    ) -> anyhow::Result<()> {
        let project = registration
            .project
            .to_str()
            .context("project path is not valid UTF-8")?;
        let id = registration.channel_id.to_string();
        let mut connection = self.lock()?;
        let tx = connection.transaction()?;
        tx.execute(
            "INSERT INTO registered_channels (platform, channel_id, project, executor, worktree, require_mention, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, unixepoch())
             ON CONFLICT(platform, channel_id) DO UPDATE SET project = excluded.project,
             executor = excluded.executor, worktree = excluded.worktree,
             require_mention = excluded.require_mention, created_at = excluded.created_at",
            params![
                platform,
                id,
                project,
                registration.executor.to_string(),
                registration.worktree,
                require_mention
            ],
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
