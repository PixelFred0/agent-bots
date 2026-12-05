//! Follow-ups the agent scheduled for itself, and when they fired.

use anyhow::Context;
use rusqlite::{OptionalExtension, params};

use super::{
    FOLLOW_UP_COLUMNS, FollowUp, Store, check_follow_up, follow_up_from_row, read_follow_up,
};

impl Store {
    /// Stores the conversation's follow-up, replacing a pending one.
    pub fn set_follow_up(&self, platform: &str, follow_up: &FollowUp) -> anyhow::Result<()> {
        check_follow_up(follow_up)?;
        let project = follow_up
            .project
            .to_str()
            .context("project path is not valid UTF-8")?;
        self.lock()?.execute(
            "INSERT INTO follow_ups (platform, conversation_id, channel_id, route_channel_id, due_at,
             note, executor, reference, project, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             ON CONFLICT(platform, conversation_id) DO UPDATE SET channel_id = excluded.channel_id,
             route_channel_id = excluded.route_channel_id, due_at = excluded.due_at,
             note = excluded.note, executor = excluded.executor, reference = excluded.reference,
             project = excluded.project, created_at = excluded.created_at",
            params![
                platform,
                follow_up.conversation_id,
                follow_up.channel_id.to_string(),
                follow_up.route_channel_id.to_string(),
                follow_up.due_at,
                follow_up.note,
                follow_up.run.executor.to_string(),
                follow_up.run.reference,
                project,
                follow_up.created_at
            ],
        )?;
        Ok(())
    }

    /// The conversation's pending follow-up; a stored row that fails the
    /// checks is an error.
    pub fn follow_up(&self, platform: &str, id: &str) -> anyhow::Result<Option<FollowUp>> {
        let connection = self.lock()?;
        let row = connection
            .query_row(
                &format!(
                    "SELECT {FOLLOW_UP_COLUMNS} FROM follow_ups
                     WHERE platform = ?1 AND conversation_id = ?2"
                ),
                params![platform, id],
                read_follow_up,
            )
            .optional()?;
        row.map(follow_up_from_row).transpose()
    }

    /// Every pending follow-up of `platform`, by conversation id; a row that
    /// fails the checks comes back as an error to drop.
    pub fn follow_ups(
        &self,
        platform: &str,
    ) -> anyhow::Result<Vec<(String, anyhow::Result<FollowUp>)>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(&format!(
            "SELECT {FOLLOW_UP_COLUMNS} FROM follow_ups WHERE platform = ?1 ORDER BY due_at"
        ))?;
        let rows = statement.query_map(params![platform], read_follow_up)?;
        rows.map(|row| {
            let row = row?;
            Ok((row.0.clone(), follow_up_from_row(row)))
        })
        .collect()
    }

    /// Drops the conversation's pending follow-up; returns whether there was one.
    pub fn clear_follow_up(&self, platform: &str, id: &str) -> anyhow::Result<bool> {
        Ok(self.lock()?.execute(
            "DELETE FROM follow_ups WHERE platform = ?1 AND conversation_id = ?2",
            params![platform, id],
        )? > 0)
    }

    /// Follow-ups fired in the conversation after `since` (unix seconds).
    pub fn fired_since(&self, platform: &str, id: &str, since: i64) -> anyhow::Result<u32> {
        Ok(self.lock()?.query_row(
            "SELECT COUNT(*) FROM follow_ups_fired
             WHERE platform = ?1 AND conversation_id = ?2 AND fired_at > ?3",
            params![platform, id, since],
            |row| row.get(0),
        )?)
    }

    /// Takes the pending follow-up off the list and counts it as fired at
    /// `now`, in one transaction, before its run starts: a crash during the
    /// run does not fire it again.
    pub fn mark_fired(&self, platform: &str, id: &str, now: i64) -> anyhow::Result<()> {
        let mut connection = self.lock()?;
        let tx = connection.transaction()?;
        tx.execute(
            "DELETE FROM follow_ups WHERE platform = ?1 AND conversation_id = ?2",
            params![platform, id],
        )?;
        tx.execute(
            "INSERT INTO follow_ups_fired (platform, conversation_id, fired_at) VALUES (?1, ?2, ?3)",
            params![platform, id, now],
        )?;
        // Only the last day counts; keep two.
        tx.execute(
            "DELETE FROM follow_ups_fired WHERE fired_at < ?1",
            params![now - 2 * 86_400],
        )?;
        tx.commit()?;
        Ok(())
    }
}
