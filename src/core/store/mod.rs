//! Versioned local state. Call from blocking workers in async sources.
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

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

/// A follow-up the agent scheduled for itself in one conversation (at most one
/// per conversation; a new one replaces it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowUp {
    pub conversation_id: String,
    /// Where the follow-up's message goes (the channel or thread).
    pub channel_id: u64,
    /// The channel whose route ran the conversation (the parent for a thread).
    pub route_channel_id: u64,
    /// Unix seconds.
    pub due_at: i64,
    /// The agent's own words, already cleaned (`followup::clean_note`).
    pub note: String,
    /// The run to continue.
    pub run: Conversation,
    pub project: PathBuf,
    /// Unix seconds.
    pub created_at: i64,
}

/// The checks a stored follow-up must pass before it is used: the same
/// reference rule as a stored conversation, a plain absolute project path and
/// a note as `followup::clean_note` leaves it.
fn check_follow_up(follow_up: &FollowUp) -> anyhow::Result<()> {
    if !valid_reference(&follow_up.run.reference) {
        bail!("invalid follow-up reference");
    }
    if !follow_up.project.is_absolute()
        || follow_up
            .project
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        bail!("invalid follow-up project");
    }
    let note = &follow_up.note;
    if note.trim().is_empty()
        || note.chars().count() > crate::followup::NOTE_MAX
        || note.chars().any(|c| c.is_control() || c == '`')
    {
        bail!("invalid follow-up note");
    }
    Ok(())
}

type FollowUpRow = (
    String,
    String,
    String,
    i64,
    String,
    String,
    String,
    String,
    i64,
);

fn follow_up_from_row(row: FollowUpRow) -> anyhow::Result<FollowUp> {
    let (
        conversation_id,
        channel,
        route_channel,
        due_at,
        note,
        executor,
        reference,
        project,
        created_at,
    ) = row;
    let follow_up = FollowUp {
        conversation_id,
        channel_id: channel.parse().context("invalid stored channel id")?,
        route_channel_id: route_channel.parse().context("invalid stored channel id")?,
        due_at,
        note,
        run: Conversation {
            executor: parse_executor(&executor)?,
            reference,
        },
        project: project.into(),
        created_at,
    };
    check_follow_up(&follow_up)?;
    Ok(follow_up)
}

const FOLLOW_UP_COLUMNS: &str = "conversation_id, channel_id, route_channel_id, due_at, note, executor, reference, project, created_at";

fn read_follow_up(row: &rusqlite::Row<'_>) -> rusqlite::Result<FollowUpRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
    ))
}

fn parse_executor(kind: &str) -> anyhow::Result<ExecutorKind> {
    Ok(match kind {
        "t3" => ExecutorKind::T3,
        "claude" => ExecutorKind::Claude,
        _ => bail!("unknown stored executor `{kind}`"),
    })
}

/// The SQLite state. It can also be *unavailable*: the file could not be
/// opened at startup. Then every call fails with [`UNAVAILABLE`], callers
/// that can work without it check [`Store::is_open`] first, and
/// [`Store::try_reopen`] (every [`REOPEN_EVERY`] in the daemon) opens it in
/// place, so everything sharing this store has it back without a restart.
pub struct Store {
    connection: Mutex<Option<Connection>>,
    /// Where to reopen an unavailable store.
    path: Option<PathBuf>,
}

/// The error of every call while the store is unavailable.
pub const UNAVAILABLE: &str = "the state store is not open";

/// How often the daemon tries to open a store that could not be opened.
pub const REOPEN_EVERY: Duration = Duration::from_secs(5 * 60);

/// A locked, open connection.
struct Open<'a>(MutexGuard<'a, Option<Connection>>);

impl Deref for Open<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.0.as_ref().expect("checked when locked")
    }
}

impl DerefMut for Open<'_> {
    fn deref_mut(&mut self) -> &mut Connection {
        self.0.as_mut().expect("checked when locked")
    }
}

impl Store {
    /// Opens the store at `path`, or, when that fails, logs one error that
    /// names the path and the reason and returns an unavailable store.
    pub fn open_or_unavailable(path: &Path) -> Self {
        match Self::open(path) {
            Ok(store) => store,
            Err(err) => {
                eprintln!(
                    "error: cannot open the state store at {}: {err:#}. Running without it: \
                     conversation memory (every mention starts a fresh run; replying to an \
                     answer still continues its run), auto-registration, follow-ups and the \
                     saved state of GitHub and Sentry watches (kept in memory for now) are off \
                     until it opens. Retrying every {} minutes.",
                    path.display(),
                    REOPEN_EVERY.as_secs() / 60
                );
                Self {
                    connection: Mutex::new(None),
                    path: Some(path.to_path_buf()),
                }
            }
        }
    }

    /// Whether the store is open; `false` only for an unavailable one.
    pub fn is_open(&self) -> bool {
        self.connection.lock().is_ok_and(|c| c.is_some())
    }

    /// Opens an unavailable store at its path; returns whether it is open
    /// now. Logs once when it opens. Blocking.
    pub fn try_reopen(&self) -> bool {
        if self.is_open() {
            return true;
        }
        let Some(path) = &self.path else {
            return false;
        };
        let Ok(opened) = Self::open(path) else {
            return false;
        };
        let Some(connection) = opened.connection.into_inner().ok().flatten() else {
            return false;
        };
        let Ok(mut slot) = self.connection.lock() else {
            return false;
        };
        if slot.is_none() {
            *slot = Some(connection);
            eprintln!(
                "store: opened the state store at {}; conversation memory, \
                 auto-registration, follow-ups and saved event state are on again",
                path.display()
            );
        }
        true
    }

    pub fn open(path: &Path) -> anyhow::Result<Self> {
        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        if parent.exists() {
            // Someone else's folder (it may be the home folder): left as it is.
            let mode = std::fs::metadata(parent)?.permissions().mode();
            if mode & 0o077 != 0 {
                eprintln!(
                    "store: the folder that holds the state file can be read by other users \
                     (mode {:o}); consider `chmod 700` on it",
                    mode & 0o777
                );
            }
        } else {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)?;
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
        }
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
        Ok(Self {
            connection: Mutex::new(Some(connection)),
            path: None,
        })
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
        let mut connection = self.lock()?;
        let tx = connection.transaction()?;
        tx.execute(
            "INSERT INTO conversations (platform, conversation_id, executor, reference, updated_at, project)
             VALUES (?1, ?2, ?3, ?4, unixepoch(), ?5)
             ON CONFLICT(platform, conversation_id) DO UPDATE SET executor = excluded.executor,
             reference = excluded.reference, updated_at = excluded.updated_at,
             project = excluded.project",
            params![platform, id, run.executor.to_string(), run.reference, project],
        )?;
        // A follow-up belongs to one run: when the conversation moves to
        // another run or project, the pending follow-up is dropped.
        tx.execute(
            "DELETE FROM follow_ups WHERE platform = ?1 AND conversation_id = ?2
             AND (executor != ?3 OR reference != ?4 OR project != ?5)",
            params![
                platform,
                id,
                run.executor.to_string(),
                run.reference,
                project
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Stores the conversation's run only when the conversation has none
    /// yet; returns whether it was stored. A conversation that a user's run
    /// claimed first is never replaced.
    pub fn insert_conversation_if_absent(
        &self,
        platform: &str,
        id: &str,
        run: &Conversation,
        project: &Path,
    ) -> anyhow::Result<bool> {
        if !valid_reference(&run.reference) {
            bail!("invalid executor reference");
        }
        let project = project
            .to_str()
            .context("project path is not valid UTF-8")?;
        let inserted = self.lock()?.execute(
            "INSERT INTO conversations (platform, conversation_id, executor, reference, updated_at, project)
             VALUES (?1, ?2, ?3, ?4, unixepoch(), ?5)
             ON CONFLICT(platform, conversation_id) DO NOTHING",
            params![platform, id, run.executor.to_string(), run.reference, project],
        )?;
        Ok(inserted > 0)
    }

    /// The projects the conversations of `platform` that point at `reference`
    /// were started under (rows from schema version 1 carry none).
    pub fn run_projects(&self, platform: &str, reference: &str) -> anyhow::Result<Vec<PathBuf>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT DISTINCT project FROM conversations
             WHERE platform = ?1 AND reference = ?2 AND project IS NOT NULL",
        )?;
        let projects = statement
            .query_map(params![platform, reference], |row| row.get::<_, String>(0))?
            .map(|project| project.map(PathBuf::from))
            .collect::<Result<_, _>>()?;
        Ok(projects)
    }

    /// Forgets the conversation's run and its pending follow-up (`@bot new`);
    /// returns whether a run was stored.
    pub fn clear_conversation(&self, platform: &str, id: &str) -> anyhow::Result<bool> {
        let mut connection = self.lock()?;
        let tx = connection.transaction()?;
        let removed = tx.execute(
            "DELETE FROM conversations WHERE platform = ?1 AND conversation_id = ?2",
            params![platform, id],
        )?;
        tx.execute(
            "DELETE FROM follow_ups WHERE platform = ?1 AND conversation_id = ?2",
            params![platform, id],
        )?;
        tx.commit()?;
        Ok(removed > 0)
    }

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

    /// Runs a batch of statements, for tests that break the schema.
    #[cfg(test)]
    pub fn raw_batch(&self, sql: &str) {
        self.lock().unwrap().execute_batch(sql).unwrap();
    }

    /// Runs one statement with one parameter, for tests that plant bad rows.
    #[cfg(test)]
    pub fn raw_execute(&self, sql: &str, value: &str) {
        self.lock().unwrap().execute(sql, params![value]).unwrap();
    }

    fn lock(&self) -> anyhow::Result<Open<'_>> {
        let guard = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("store lock poisoned"))?;
        if guard.is_none() {
            bail!(UNAVAILABLE);
        }
        Ok(Open(guard))
    }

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

/// The newest schema this build reads and writes.
pub const SCHEMA_VERSION: u32 = 5;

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
    if version < 3 {
        tx.execute_batch(
            "CREATE TABLE follow_ups (
            platform TEXT NOT NULL, conversation_id TEXT NOT NULL,
            channel_id TEXT NOT NULL, route_channel_id TEXT NOT NULL,
            due_at INTEGER NOT NULL, note TEXT NOT NULL,
            executor TEXT NOT NULL, reference TEXT NOT NULL, project TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            PRIMARY KEY(platform, conversation_id)
        );
        CREATE TABLE follow_ups_fired (
            platform TEXT NOT NULL, conversation_id TEXT NOT NULL, fired_at INTEGER NOT NULL
        );
        CREATE INDEX follow_ups_fired_by_conversation
            ON follow_ups_fired(platform, conversation_id, fired_at);
        PRAGMA user_version = 3;",
        )
        .context("migrating state schema to version 3")?;
    }
    if version < 4 {
        // Event-source state (`poll::WatchStore`). Times are unix milliseconds;
        // `watch` is built from validated config values only.
        tx.execute_batch(
            "CREATE TABLE event_seen (
            source TEXT NOT NULL, watch TEXT NOT NULL, event_id TEXT NOT NULL,
            first_seen INTEGER NOT NULL,
            PRIMARY KEY(source, watch, event_id)
        );
        CREATE INDEX event_seen_by_time ON event_seen(first_seen);
        CREATE TABLE event_charges (
            source TEXT NOT NULL, watch TEXT NOT NULL, charged_at INTEGER NOT NULL
        );
        CREATE INDEX event_charges_by_watch ON event_charges(source, watch, charged_at);
        CREATE TABLE event_cutoffs (
            source TEXT NOT NULL, watch TEXT NOT NULL, cutoff INTEGER NOT NULL,
            PRIMARY KEY(source, watch)
        );
        PRAGMA user_version = 4;",
        )
        .context("migrating state schema to version 4")?;
    }
    if version < 5 {
        // NULL (every row from before) means the bot must be mentioned.
        tx.execute_batch(
            "ALTER TABLE registered_channels ADD COLUMN require_mention INTEGER;
        PRAGMA user_version = 5;",
        )
        .context("migrating state schema to version 5")?;
    }
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests;
