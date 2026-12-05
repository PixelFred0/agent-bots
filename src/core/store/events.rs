//! Event-source state: events seen, runs started (charges) and how far
//! each watch has looked.

use rusqlite::{OptionalExtension, params};

use super::Store;

impl Store {
    /// Records events of one watch as seen at `first_seen` (unix ms); an event
    /// already recorded keeps its first time.
    pub fn record_seen(
        &self,
        source: &str,
        watch: &str,
        event_ids: &[String],
        first_seen: i64,
    ) -> anyhow::Result<()> {
        let mut connection = self.lock()?;
        let tx = connection.transaction()?;
        for id in event_ids {
            tx.execute(
                "INSERT OR IGNORE INTO event_seen (source, watch, event_id, first_seen)
                 VALUES (?1, ?2, ?3, ?4)",
                params![source, watch, id, first_seen],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// The events of one watch first seen at or after `since` (unix ms).
    pub fn seen_since(
        &self,
        source: &str,
        watch: &str,
        since: i64,
    ) -> anyhow::Result<Vec<(String, i64)>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT event_id, first_seen FROM event_seen
             WHERE source = ?1 AND watch = ?2 AND first_seen >= ?3",
        )?;
        let rows = statement.query_map(params![source, watch, since], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Records one run of a watch starting at `at` (unix ms): its event as
    /// seen and its charge, in one transaction.
    pub fn record_start(
        &self,
        source: &str,
        watch: &str,
        event_id: &str,
        at: i64,
    ) -> anyhow::Result<()> {
        let mut connection = self.lock()?;
        let tx = connection.transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO event_seen (source, watch, event_id, first_seen)
             VALUES (?1, ?2, ?3, ?4)",
            params![source, watch, event_id, at],
        )?;
        tx.execute(
            "INSERT INTO event_charges (source, watch, charged_at) VALUES (?1, ?2, ?3)",
            params![source, watch, at],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Records one run started by a watch at `at` (unix ms).
    #[cfg(test)]
    pub fn record_charge(&self, source: &str, watch: &str, at: i64) -> anyhow::Result<()> {
        self.lock()?.execute(
            "INSERT INTO event_charges (source, watch, charged_at) VALUES (?1, ?2, ?3)",
            params![source, watch, at],
        )?;
        Ok(())
    }

    /// The runs one watch started after `since` (unix ms), oldest first.
    pub fn charges_since(&self, source: &str, watch: &str, since: i64) -> anyhow::Result<Vec<i64>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT charged_at FROM event_charges
             WHERE source = ?1 AND watch = ?2 AND charged_at > ?3 ORDER BY charged_at",
        )?;
        let rows = statement.query_map(params![source, watch, since], |row| row.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// The time (unix ms) up to which one watch has looked, if it ever polled.
    pub fn cutoff(&self, source: &str, watch: &str) -> anyhow::Result<Option<i64>> {
        Ok(self
            .lock()?
            .query_row(
                "SELECT cutoff FROM event_cutoffs WHERE source = ?1 AND watch = ?2",
                params![source, watch],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Stores `cutoff` even when it is earlier than the stored one.
    pub fn reset_cutoff(&self, source: &str, watch: &str, cutoff: i64) -> anyhow::Result<()> {
        self.lock()?.execute(
            "INSERT INTO event_cutoffs (source, watch, cutoff) VALUES (?1, ?2, ?3)
             ON CONFLICT(source, watch) DO UPDATE SET cutoff = excluded.cutoff",
            params![source, watch, cutoff],
        )?;
        Ok(())
    }

    pub fn set_cutoff(&self, source: &str, watch: &str, cutoff: i64) -> anyhow::Result<()> {
        self.lock()?.execute(
            "INSERT INTO event_cutoffs (source, watch, cutoff) VALUES (?1, ?2, ?3)
             ON CONFLICT(source, watch) DO UPDATE SET cutoff = MAX(cutoff, excluded.cutoff)",
            params![source, watch, cutoff],
        )?;
        Ok(())
    }

    /// Deletes seen events first seen before `seen_before` and charges made
    /// at or before `charges_before` (unix ms), for every watch; returns the
    /// number of rows deleted.
    pub fn delete_event_state_before(
        &self,
        seen_before: i64,
        charges_before: i64,
        long_prefixes: &[&str],
        long_before: i64,
    ) -> anyhow::Result<usize> {
        let mut connection = self.lock()?;
        let tx = connection.transaction()?;
        // Ids starting with one of `long_prefixes` are kept until
        // `long_before`, every other id until `seen_before`.
        let mut seen = tx.execute(
            "DELETE FROM event_seen WHERE first_seen < ?1",
            params![long_before.min(seen_before)],
        )?;
        let short: Vec<(String, String, String)> = {
            let mut statement =
                tx.prepare("SELECT source, watch, event_id FROM event_seen WHERE first_seen < ?1")?;
            statement
                .query_map(params![seen_before], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .filter(|(_, _, id): &(String, String, String)| {
                    !long_prefixes.iter().any(|prefix| id.starts_with(prefix))
                })
                .collect()
        };
        {
            let mut delete = tx.prepare(
                "DELETE FROM event_seen WHERE source = ?1 AND watch = ?2 AND event_id = ?3",
            )?;
            for (source, watch, id) in &short {
                seen += delete.execute(params![source, watch, id])?;
            }
        }
        let charges = tx.execute(
            "DELETE FROM event_charges WHERE charged_at <= ?1",
            params![charges_before],
        )?;
        tx.commit()?;
        Ok(seen + charges)
    }
}
