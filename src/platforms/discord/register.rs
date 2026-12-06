//! Auto-registration: a Discord channel without a route maps itself to the
//! folder of the same name directly under `[discord.auto_register]
//! projects_root`, or asks which folder to use.
//!
//! The decision is pure ([`decide_unrouted`]); [`handle_unrouted`] adds the
//! filesystem and store I/O and is called from a blocking worker. Every folder
//! name, from a channel or from a `use` reply, goes through [`project_in_root`].

use std::path::{Path, PathBuf};

use crate::core::config::{
    AutoRegister, ChannelRoute, ConversationMode, DiscordConfig, ExecutorKind,
};
use crate::core::store::{Registration, Store};
use crate::core::untrusted::defuse_bot_markers;
use crate::events::github::validate_branch;

const PLATFORM: &str = "discord";

/// At most this many folder names are offered in the question.
pub const MAX_LISTED: usize = 20;

/// What the bot knows about a message in a channel that has no route.
#[derive(Debug, Clone)]
pub struct Facts {
    pub channel_id: u64,
    /// `None` when the channel is not a guild text channel (a thread, a DM, …).
    pub channel_name: Option<String>,
    pub guild_id: Option<u64>,
    pub category_id: Option<u64>,
    /// The channel is a forum (the message is in one of its posts): it
    /// registers as mention-free, whatever `[discord.auto_register]
    /// require_mention` says (that is for text channels).
    pub forum: bool,
    pub allowlisted: bool,
    pub author_is_bot: bool,
    pub mentions_bot: bool,
    /// The message text with the bot's mention removed.
    pub text: String,
}

/// What to do with a message in an unrouted channel, before touching disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// No reaction at all.
    Ignore,
    /// Look for the folder named like the channel.
    Match { name: String },
    /// Answer to a pending question: map to this existing folder.
    Use { name: String },
    /// Answer to a pending question: create the folder named like the channel.
    Create { name: String },
}

/// The auto-register settings, if this message may use them at all.
pub fn eligible<'a>(facts: &Facts, discord: &'a DiscordConfig) -> Option<&'a AutoRegister> {
    let auto = discord.auto_register.as_ref()?;
    let qualifies = facts.allowlisted
        && !facts.author_is_bot
        && facts.mentions_bot
        && facts.channel_name.is_some()
        && facts.guild_id == Some(auto.guild_id)
        && auto
            .category_id
            .is_none_or(|category| facts.category_id == Some(category));
    qualifies.then_some(auto)
}

/// The pure routing decision for a message in a channel without a route.
pub fn decide_unrouted(facts: &Facts, discord: &DiscordConfig, pending: bool) -> Step {
    if eligible(facts, discord).is_none() {
        return Step::Ignore;
    }
    let name = facts.channel_name.clone().unwrap_or_default();
    if pending {
        let words: Vec<&str> = facts.text.split_whitespace().collect();
        match words.as_slice() {
            [word, folder] if word.eq_ignore_ascii_case("use") => {
                return Step::Use {
                    name: folder.to_string(),
                };
            }
            [word] if word.eq_ignore_ascii_case("create") => return Step::Create { name },
            _ => {}
        }
    }
    Step::Match { name }
}

/// What the Discord handler does after [`handle_unrouted`].
#[derive(Debug, Clone)]
pub enum Outcome {
    Ignore,
    /// Registered from the channel's name: say `say`, then run the message as
    /// the first message of the conversation.
    Start {
        route: ChannelRoute,
        say: String,
    },
    /// Registered by `use` or `create`: say `say`, start no run.
    Registered {
        route: ChannelRoute,
        say: String,
    },
    /// Say this and nothing else (the question, or a refusal).
    Say(String),
}

/// Decides, then does the filesystem and store work. Blocking.
pub fn handle_unrouted(
    facts: &Facts,
    discord: &DiscordConfig,
    store: &Store,
) -> anyhow::Result<Outcome> {
    let Some(auto) = eligible(facts, discord) else {
        return Ok(Outcome::Ignore);
    };
    let pending = store.is_pending(PLATFORM, facts.channel_id)?;
    let register = |project: PathBuf| -> anyhow::Result<ChannelRoute> {
        let registration = Registration {
            channel_id: facts.channel_id,
            project,
            executor: auto.executor,
            worktree: auto.worktree.clone(),
        };
        let require_mention = auto.require_mention && !facts.forum;
        store.register_channel_with_mention(PLATFORM, &registration, require_mention)?;
        Ok(route_with_mention(&registration, require_mention))
    };
    Ok(match decide_unrouted(facts, discord, pending) {
        Step::Ignore => Outcome::Ignore,
        Step::Match { name } => match project_in_root(&auto.projects_root, &name) {
            Ok(project) => Outcome::Start {
                route: register(project)?,
                say: format!(
                    "Registered this channel for the project folder `{}`.",
                    clean(&name)
                ),
            },
            Err(_) => {
                store.set_pending(PLATFORM, facts.channel_id)?;
                Outcome::Say(question(&name, &list_folders(&auto.projects_root)))
            }
        },
        Step::Use { name } => match project_in_root(&auto.projects_root, &name) {
            Ok(project) => Outcome::Registered {
                route: register(project)?,
                say: format!(
                    "This channel now works in `{}`. Mention me with a task.",
                    clean(&name)
                ),
            },
            Err(err) => Outcome::Say(format!(
                "Cannot use `{}`: {err}. {}",
                clean(&name),
                offer(&list_folders(&auto.projects_root))
            )),
        },
        Step::Create { name } => match create_project(&auto.projects_root, &name) {
            Ok(project) => Outcome::Registered {
                route: register(project)?,
                say: format!(
                    "Created the empty folder `{}` and registered this channel for it. Mention me with a task.",
                    clean(&name)
                ),
            },
            Err(err) => Outcome::Say(format!(
                "Cannot create `{}`: {err}. Mention me with `use <folder>` instead.",
                clean(&name)
            )),
        },
    })
}

/// The route a registration gives its channel, with its stored
/// `require_mention`.
pub fn route_with_mention(registration: &Registration, require_mention: bool) -> ChannelRoute {
    ChannelRoute {
        require_mention: Some(require_mention),
        channel_id: registration.channel_id,
        conversation: ConversationMode::Continue,
        project: registration.project.clone(),
        executor: registration.executor,
        worktree: registration.worktree.clone(),
    }
}

/// The routes of stored registrations that still pass every check: a valid
/// worktree for a t3 executor, and a project folder that is still directly
/// inside the projects root. Others are skipped with a log line. Without
/// `[discord.auto_register]` no registration is used.
pub fn load_routes(discord: &DiscordConfig, stored: &[Registration]) -> Vec<ChannelRoute> {
    let stored: Vec<(Registration, bool)> = stored.iter().map(|r| (r.clone(), true)).collect();
    load_routes_with_mention(discord, &stored)
}

/// [`load_routes`] for registrations read with their `require_mention`.
pub fn load_routes_with_mention(
    discord: &DiscordConfig,
    stored: &[(Registration, bool)],
) -> Vec<ChannelRoute> {
    stored
        .iter()
        .filter_map(|(registration, require_mention)| {
            match check_registration(discord, registration) {
                Ok(()) => Some(route_with_mention(registration, *require_mention)),
                Err(why) => {
                    eprintln!(
                        "discord: skipping registered channel {}: {why}",
                        registration.channel_id
                    );
                    None
                }
            }
        })
        .collect()
}

fn check_registration(discord: &DiscordConfig, registration: &Registration) -> Result<(), String> {
    if let Some(worktree) = &registration.worktree {
        if registration.executor != ExecutorKind::T3 {
            return Err("`worktree` is only supported by the t3 executor".into());
        }
        validate_branch(worktree).map_err(|err| err.to_string())?;
    }
    if !project_still_inside(discord, &registration.project) {
        return Err(GONE.into());
    }
    Ok(())
}

/// Said when a registered folder fails the containment check before a run.
pub const GONE: &str = "the registered folder is gone or no longer inside the projects root; `@bot unregister` clears this channel";

/// Whether a stored project path is still a folder directly inside the
/// projects root, by the same check as [`project_in_root`]. Run it before
/// every run of a registered route: the folder can change after registering.
pub fn project_still_inside(discord: &DiscordConfig, project: &Path) -> bool {
    let Some(auto) = discord.auto_register.as_ref() else {
        return false;
    };
    let Some(name) = project.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    project_in_root(&auto.projects_root, name).is_ok_and(|found| found == project)
}

/// What `unregister` does in a routed channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unregister {
    /// The channel comes from the config file; nothing to remove here.
    InConfig,
    /// Remove the registration of this channel.
    Remove(u64),
}

/// `route_channel` is the channel the route belongs to (the parent for a thread).
pub fn unregister(discord: &DiscordConfig, route_channel: u64) -> Unregister {
    if discord.route(route_channel).is_some() {
        Unregister::InConfig
    } else {
        Unregister::Remove(route_channel)
    }
}

/// Whether `text` (mention removed) is the `unregister` word.
pub fn is_unregister(text: &str) -> bool {
    text.trim().eq_ignore_ascii_case("unregister")
}

fn question(name: &str, folders: &[String]) -> String {
    format!(
        "No project folder is named `{}`. Mention me with `use <folder>` to map this channel to an existing folder, with `create` to create an empty folder named `{}` and use it, or ignore this message. {}",
        clean(name),
        clean(name),
        offer(folders)
    )
}

fn offer(folders: &[String]) -> String {
    if folders.is_empty() {
        "There are no folders to use yet.".into()
    } else {
        let names: Vec<String> = folders.iter().map(|f| format!("`{}`", clean(f))).collect();
        format!("Folders I would accept: {}.", names.join(", "))
    }
}

/// Outside text shown in a message: no newlines or backticks, at most 100
/// characters, and unable to pose as the bot's footer.
pub fn clean(text: &str) -> String {
    let flat: String = text
        .chars()
        .filter(|c| !matches!(c, '`' | '\n' | '\r' | '\u{2028}' | '\u{2029}'))
        .take(100)
        .collect();
    defuse_bot_markers(&flat)
}

/// `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`, and not `.` or `..`.
pub fn valid_folder_name(name: &str) -> bool {
    let mut chars = name.chars();
    name.len() <= 64
        && name != "."
        && name != ".."
        && chars.next().is_some_and(|c| c.is_ascii_alphanumeric())
        && chars.all(|c| c.is_ascii_alphanumeric() || "._-".contains(c))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathError {
    InvalidName,
    NotFound,
    OutsideRoot,
    NotAFolder,
    AlreadyExists,
    Io,
}

impl std::fmt::Display for PathError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            PathError::InvalidName => {
                "a folder name is 1 to 64 letters, digits, `.`, `_` or `-`, starting with a letter or digit"
            }
            PathError::NotFound => "no such folder under the projects root",
            PathError::OutsideRoot => "it leads outside the projects root",
            PathError::NotAFolder => "it is not a folder",
            PathError::AlreadyExists => "it already exists",
            PathError::Io => "the projects root cannot be read",
        })
    }
}

/// The canonical path of the folder `name` directly inside `root`. The one
/// check behind matching, `use` and `create`: the name is checked first, and
/// the canonical result must be a folder whose parent is the canonical root,
/// so a symlink that points elsewhere is refused.
pub fn project_in_root(root: &Path, name: &str) -> Result<PathBuf, PathError> {
    if !valid_folder_name(name) {
        return Err(PathError::InvalidName);
    }
    let root = root.canonicalize().map_err(|_| PathError::Io)?;
    let candidate = root.join(name);
    if std::fs::symlink_metadata(&candidate).is_err() {
        return Err(PathError::NotFound);
    }
    let resolved = candidate.canonicalize().map_err(|_| PathError::NotFound)?;
    if resolved.parent() != Some(root.as_path()) {
        return Err(PathError::OutsideRoot);
    }
    if !resolved.is_dir() {
        return Err(PathError::NotAFolder);
    }
    Ok(resolved)
}

/// Creates exactly one empty folder `name` (mode 0755) directly inside `root`.
pub fn create_project(root: &Path, name: &str) -> Result<PathBuf, PathError> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    if !valid_folder_name(name) {
        return Err(PathError::InvalidName);
    }
    let root = root.canonicalize().map_err(|_| PathError::Io)?;
    let path = root.join(name);
    std::fs::DirBuilder::new()
        .mode(0o755)
        .create(&path)
        .map_err(|err| match err.kind() {
            std::io::ErrorKind::AlreadyExists => PathError::AlreadyExists,
            _ => PathError::Io,
        })?;
    // The umask may have taken bits away.
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
        .map_err(|_| PathError::Io)?;
    project_in_root(&root, name)
}

/// Folders `use` would accept, sorted, hidden ones left out, at most [`MAX_LISTED`].
pub fn list_folders(root: &Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    let mut names: Vec<String> = entries
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| !name.starts_with('.') && project_in_root(root, name).is_ok())
        .collect();
    names.sort();
    names.truncate(MAX_LISTED);
    names
}

#[cfg(test)]
#[path = "tests/register.rs"]
mod tests;
