//! Auto-registration: a Discord channel without a route maps itself to the
//! folder of the same name directly under `[discord.auto_register]
//! projects_root`, or asks which folder to use.
//!
//! The decision is pure ([`decide_unrouted`]); [`handle_unrouted`] adds the
//! filesystem and store I/O and is called from a blocking worker. Every folder
//! name, from a channel or from a `use` reply, goes through [`project_in_root`].

use std::path::{Path, PathBuf};

use crate::config::{AutoRegister, ChannelRoute, ConversationMode, DiscordConfig, ExecutorKind};
use crate::core::untrusted::defuse_bot_markers;
use crate::github::validate_branch;
use crate::store::{Registration, Store};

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
mod tests {
    use super::*;

    const GUILD: u64 = 123456789012345678;
    const CATEGORY: u64 = 234567890123456789;
    const CHANNEL: u64 = 345678901234567890;

    fn discord(root: &Path, category: Option<u64>) -> DiscordConfig {
        DiscordConfig {
            allowed_user_ids: vec![1],
            channels: vec![ChannelRoute {
                require_mention: Some(true),
                channel_id: 10,
                conversation: ConversationMode::Continue,
                project: "/configured".into(),
                executor: ExecutorKind::Claude,
                worktree: None,
            }],
            auto_register: Some(AutoRegister {
                require_mention: true,
                guild_id: GUILD,
                projects_root: root.into(),
                executor: ExecutorKind::T3,
                worktree: Some("main".into()),
                category_id: category,
            }),
        }
    }

    fn facts(name: &str, text: &str) -> Facts {
        Facts {
            channel_id: CHANNEL,
            channel_name: Some(name.into()),
            guild_id: Some(GUILD),
            category_id: Some(CATEGORY),
            forum: false,
            allowlisted: true,
            author_is_bot: false,
            mentions_bot: true,
            text: text.into(),
        }
    }

    fn root() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    #[test]
    fn decision_for_a_mention_in_an_unrouted_channel() {
        let temp = root();
        let config = discord(temp.path(), None);
        let matched = Step::Match {
            name: "example-project".into(),
        };
        let base = facts("example-project", "fix the build");
        assert_eq!(decide_unrouted(&base, &config, false), matched);
        assert_eq!(decide_unrouted(&base, &config, true), matched);

        let ignored = [
            Facts {
                guild_id: Some(1),
                ..base.clone()
            },
            Facts {
                guild_id: None,
                ..base.clone()
            },
            Facts {
                allowlisted: false,
                ..base.clone()
            },
            Facts {
                author_is_bot: true,
                ..base.clone()
            },
            Facts {
                mentions_bot: false,
                ..base.clone()
            },
            Facts {
                channel_name: None,
                ..base.clone()
            },
        ];
        for facts in &ignored {
            assert_eq!(
                decide_unrouted(facts, &config, true),
                Step::Ignore,
                "{facts:?}"
            );
        }
        let no_table = DiscordConfig {
            auto_register: None,
            ..discord(temp.path(), None)
        };
        assert_eq!(decide_unrouted(&base, &no_table, true), Step::Ignore);

        let in_category = discord(temp.path(), Some(CATEGORY));
        assert_eq!(decide_unrouted(&base, &in_category, false), matched);
        for category in [Some(1), None] {
            let other = Facts {
                category_id: category,
                ..base.clone()
            };
            assert_eq!(decide_unrouted(&other, &in_category, false), Step::Ignore);
            // Without a configured category, any category qualifies.
            assert_eq!(decide_unrouted(&other, &config, false), matched);
        }
    }

    #[test]
    fn use_and_create_count_only_as_answers_to_a_pending_question() {
        let temp = root();
        let config = discord(temp.path(), None);
        let use_it = facts("example-project", "USE other");
        let create = facts("example-project", "create");
        assert_eq!(
            decide_unrouted(&use_it, &config, true),
            Step::Use {
                name: "other".into()
            }
        );
        assert_eq!(
            decide_unrouted(&create, &config, true),
            Step::Create {
                name: "example-project".into()
            }
        );
        for facts in [&use_it, &create] {
            assert_eq!(
                decide_unrouted(facts, &config, false),
                Step::Match {
                    name: "example-project".into()
                }
            );
        }
        // Anything else while pending just looks again.
        assert!(matches!(
            decide_unrouted(&facts("example-project", "use a b"), &config, true),
            Step::Match { .. }
        ));
        let stranger = Facts {
            allowlisted: false,
            ..use_it.clone()
        };
        assert_eq!(decide_unrouted(&stranger, &config, true), Step::Ignore);
    }

    #[test]
    fn a_plain_message_never_registers_and_a_mention_stores_the_configured_setting() {
        let temp = root();
        let mut config = discord(temp.path(), None);
        config.auto_register.as_mut().unwrap().require_mention = false;
        std::fs::create_dir(temp.path().join("example-project")).unwrap();
        let store = Store::open_in_memory().unwrap();

        // Even with `require_mention = false` for new registrations, and even
        // while a question is pending, a plain message is ignored.
        let plain = Facts {
            mentions_bot: false,
            ..facts("example-project", "use example-project")
        };
        assert_eq!(decide_unrouted(&plain, &config, true), Step::Ignore);
        assert!(matches!(
            handle_unrouted(&plain, &config, &store).unwrap(),
            Outcome::Ignore
        ));
        assert!(store.registrations("discord").unwrap().is_empty());

        // A mention registers, with the setting stored and on the route.
        let mention = facts("example-project", "fix the build");
        let Outcome::Start { route, .. } = handle_unrouted(&mention, &config, &store).unwrap()
        else {
            panic!("expected a start");
        };
        assert_eq!(route.require_mention, Some(false));
        let stored = store.registrations_with_mention("discord").unwrap();
        assert_eq!(stored.len(), 1);
        assert!(!stored[0].1);
        let routes = load_routes_with_mention(&config, &stored);
        assert_eq!(routes[0].require_mention, Some(false));
    }

    #[test]
    fn a_forum_registers_mention_free_and_a_text_channel_keeps_the_setting() {
        let temp = root();
        // `require_mention = true` for new registrations (the default).
        let config = discord(temp.path(), Some(CATEGORY));
        std::fs::create_dir(temp.path().join("example-project")).unwrap();
        std::fs::create_dir(temp.path().join("example-forum")).unwrap();
        let store = Store::open_in_memory().unwrap();

        // A mention in a post of a forum named like a folder.
        let forum = Facts {
            channel_id: CHANNEL + 1,
            forum: true,
            ..facts("example-forum", "fix the build")
        };
        let Outcome::Start { route, .. } = handle_unrouted(&forum, &config, &store).unwrap() else {
            panic!("expected a start");
        };
        assert_eq!(route.channel_id, CHANNEL + 1);
        assert_eq!(route.require_mention, Some(false));
        // A text channel gets `[discord.auto_register] require_mention`.
        let text = facts("example-project", "fix the build");
        let Outcome::Start { route, .. } = handle_unrouted(&text, &config, &store).unwrap() else {
            panic!("expected a start");
        };
        assert_eq!(route.require_mention, Some(true));
        let stored = store.registrations_with_mention("discord").unwrap();
        let mention: std::collections::HashMap<u64, bool> = stored
            .iter()
            .map(|(registration, require)| (registration.channel_id, *require))
            .collect();
        assert_eq!(mention, [(CHANNEL + 1, false), (CHANNEL, true)].into());

        // The same category rule as for text channels: a forum elsewhere
        // is ignored, and so is a plain message in a post.
        let elsewhere = Facts {
            channel_id: CHANNEL + 2,
            category_id: None,
            ..forum.clone()
        };
        assert_eq!(decide_unrouted(&elsewhere, &config, false), Step::Ignore);
        let plain = Facts {
            channel_id: CHANNEL + 2,
            mentions_bot: false,
            ..forum.clone()
        };
        assert_eq!(decide_unrouted(&plain, &config, false), Step::Ignore);
        // A forum named unlike any folder asks, as a text channel does.
        let unknown = Facts {
            channel_id: CHANNEL + 3,
            ..facts("no-such-folder", "fix the build")
        };
        let unknown = Facts {
            forum: true,
            ..unknown
        };
        assert!(matches!(
            handle_unrouted(&unknown, &config, &store).unwrap(),
            Outcome::Say(_)
        ));
    }

    #[test]
    fn matching_folder_registers_and_starts_missing_folder_asks() {
        let temp = root();
        let config = discord(temp.path(), None);
        let store = Store::open_in_memory().unwrap();
        let mention = facts("example-project", "fix the build");

        // No folder yet: the question, remembered, and no route.
        std::fs::create_dir(temp.path().join("other")).unwrap();
        let Outcome::Say(text) = handle_unrouted(&mention, &config, &store).unwrap() else {
            panic!("expected the question");
        };
        assert!(
            text.contains("`use <folder>`") && text.contains("`create`"),
            "{text}"
        );
        assert!(text.contains("`other`"), "{text}");
        assert!(store.is_pending("discord", CHANNEL).unwrap());
        assert!(store.registrations("discord").unwrap().is_empty());

        // With the folder: registered, and the message starts the conversation.
        std::fs::create_dir(temp.path().join("example-project")).unwrap();
        let Outcome::Start { route, say } = handle_unrouted(&mention, &config, &store).unwrap()
        else {
            panic!("expected a start");
        };
        let expected = temp.path().canonicalize().unwrap().join("example-project");
        assert_eq!(route.project, expected);
        assert_eq!(route.channel_id, CHANNEL);
        assert_eq!(route.executor, ExecutorKind::T3);
        assert_eq!(route.worktree.as_deref(), Some("main"));
        assert!(say.contains("`example-project`"), "{say}");
        assert!(!store.is_pending("discord", CHANNEL).unwrap());
        assert_eq!(
            store.registrations("discord").unwrap(),
            vec![Registration {
                channel_id: CHANNEL,
                project: expected,
                executor: ExecutorKind::T3,
                worktree: Some("main".into()),
            }]
        );
    }

    #[test]
    fn use_and_create_after_the_question_and_their_refusals() {
        let temp = root();
        let config = discord(temp.path(), None);
        let store = Store::open_in_memory().unwrap();
        std::fs::create_dir(temp.path().join("other")).unwrap();
        std::fs::write(temp.path().join("a-file"), "").unwrap();

        // Without a pending question, `use` is an ordinary message.
        let use_other = facts("new-thing", "use other");
        assert!(matches!(
            handle_unrouted(&use_other, &config, &store).unwrap(),
            Outcome::Say(text) if text.starts_with("No project folder")
        ));
        // Now pending.
        for (name, why) in [
            ("../other", "dot-dot"),
            ("a-file", "file"),
            ("missing", "missing"),
            ("/tmp", "absolute"),
        ] {
            let outcome =
                handle_unrouted(&facts("new-thing", &format!("use {name}")), &config, &store)
                    .unwrap();
            assert!(
                matches!(&outcome, Outcome::Say(text) if text.starts_with("Cannot use")),
                "{why}: {outcome:?}"
            );
        }
        assert!(store.is_pending("discord", CHANNEL).unwrap());
        let Outcome::Registered { route, say } =
            handle_unrouted(&use_other, &config, &store).unwrap()
        else {
            panic!("expected use to register");
        };
        assert_eq!(
            route.project,
            temp.path().canonicalize().unwrap().join("other")
        );
        assert!(say.contains("`other`"), "{say}");
        assert!(!store.is_pending("discord", CHANNEL).unwrap());

        // `create` in another pending channel makes exactly one 0755 folder.
        use std::os::unix::fs::PermissionsExt;
        let create = Facts {
            channel_id: 7,
            ..facts("brand-new", "create")
        };
        assert!(matches!(
            handle_unrouted(&create, &config, &store).unwrap(),
            Outcome::Say(_)
        ));
        assert!(
            !temp.path().join("brand-new").exists(),
            "the question creates nothing"
        );
        let Outcome::Registered { route, .. } = handle_unrouted(&create, &config, &store).unwrap()
        else {
            panic!("expected create to register");
        };
        let made = temp.path().canonicalize().unwrap().join("brand-new");
        assert_eq!(route.project, made);
        assert_eq!(
            std::fs::metadata(&made).unwrap().permissions().mode() & 0o777,
            0o755
        );
        assert_eq!(std::fs::read_dir(&made).unwrap().count(), 0);

        // `create` refuses a channel name that cannot be a folder name.
        let odd = Facts {
            channel_id: 8,
            ..facts("über-projekt", "create")
        };
        handle_unrouted(&odd, &config, &store).unwrap();
        assert!(matches!(
            handle_unrouted(&odd, &config, &store).unwrap(),
            Outcome::Say(text) if text.starts_with("Cannot create")
        ));
        assert_eq!(store.registrations("discord").unwrap().len(), 2);
    }

    #[test]
    fn every_path_escape_is_refused() {
        let temp = root();
        let base = temp.path().join("root");
        std::fs::create_dir(&base).unwrap();
        std::fs::create_dir(temp.path().join("outside")).unwrap();
        std::fs::create_dir(base.join("inside")).unwrap();
        std::fs::write(base.join("file"), "").unwrap();
        std::os::unix::fs::symlink(temp.path().join("outside"), base.join("escape")).unwrap();
        std::os::unix::fs::symlink(base.join("inside"), base.join("alias")).unwrap();
        std::os::unix::fs::symlink("/", base.join("slash")).unwrap();

        for (name, expected) in [
            ("..", PathError::InvalidName),
            (".", PathError::InvalidName),
            ("../outside", PathError::InvalidName),
            ("/etc", PathError::InvalidName),
            ("inside/..", PathError::InvalidName),
            ("a/b", PathError::InvalidName),
            ("a\\b", PathError::InvalidName),
            (".hidden", PathError::InvalidName),
            ("-flag", PathError::InvalidName),
            ("", PathError::InvalidName),
            ("a b", PathError::InvalidName),
            ("ünï", PathError::InvalidName),
            ("x\n", PathError::InvalidName),
            (&"a".repeat(65), PathError::InvalidName),
            ("escape", PathError::OutsideRoot),
            ("slash", PathError::OutsideRoot),
            ("file", PathError::NotAFolder),
            ("missing", PathError::NotFound),
        ] {
            assert_eq!(project_in_root(&base, name), Err(expected), "{name:?}");
            if expected != PathError::NotFound {
                assert!(create_project(&base, name).is_err(), "create {name:?}");
            }
        }
        let canonical = base.canonicalize().unwrap();
        assert_eq!(
            project_in_root(&base, "inside"),
            Ok(canonical.join("inside"))
        );
        // A link to a folder inside the root lands on that folder.
        assert_eq!(
            project_in_root(&base, "alias"),
            Ok(canonical.join("inside"))
        );
        assert!(project_in_root(&base, &"a".repeat(64)).is_err_and(|e| e == PathError::NotFound));
        assert_eq!(
            create_project(&base, "inside"),
            Err(PathError::AlreadyExists)
        );
        assert_eq!(
            std::fs::read_dir(temp.path().join("outside"))
                .unwrap()
                .count(),
            0
        );
    }

    #[test]
    fn folder_list_leaves_out_hidden_and_unusable_and_is_capped() {
        let temp = root();
        let base = temp.path();
        for name in [".hidden", "b-project", "a.project"] {
            std::fs::create_dir(base.join(name)).unwrap();
        }
        std::fs::write(base.join("file"), "").unwrap();
        std::os::unix::fs::symlink("/", base.join("escape")).unwrap();
        assert_eq!(list_folders(base), vec!["a.project", "b-project"]);
        for i in 0..30 {
            std::fs::create_dir(base.join(format!("p{i:02}"))).unwrap();
        }
        let listed = list_folders(base);
        assert_eq!(listed.len(), MAX_LISTED);
        assert_eq!(listed[0], "a.project");
    }

    #[test]
    fn a_folder_swapped_for_a_symlink_out_of_the_root_is_refused_at_load_and_use() {
        let temp = root();
        let base = temp.path().join("root");
        std::fs::create_dir_all(base.join("project")).unwrap();
        std::fs::create_dir(temp.path().join("outside")).unwrap();
        let config = discord(&base, None);
        let registration = Registration {
            channel_id: CHANNEL,
            project: project_in_root(&base, "project").unwrap(),
            executor: ExecutorKind::T3,
            worktree: Some("main".into()),
        };
        let routes = load_routes(&config, std::slice::from_ref(&registration));
        assert_eq!(routes.len(), 1);
        assert!(project_still_inside(&config, &routes[0].project));

        std::fs::remove_dir(base.join("project")).unwrap();
        std::os::unix::fs::symlink(temp.path().join("outside"), base.join("project")).unwrap();
        assert!(!project_still_inside(&config, &routes[0].project), "at use");
        assert!(
            load_routes(&config, std::slice::from_ref(&registration)).is_empty(),
            "at load"
        );

        std::fs::remove_file(base.join("project")).unwrap();
        assert!(
            !project_still_inside(&config, &registration.project),
            "gone"
        );
        let no_table = DiscordConfig {
            auto_register: None,
            ..discord(&base, None)
        };
        std::fs::create_dir(base.join("project")).unwrap();
        assert!(load_routes(&config, std::slice::from_ref(&registration)).len() == 1);
        assert!(load_routes(&no_table, &[registration]).is_empty());
    }

    #[test]
    fn a_bad_stored_worktree_or_combination_is_skipped() {
        let temp = root();
        std::fs::create_dir(temp.path().join("project")).unwrap();
        let config = discord(temp.path(), None);
        let good = Registration {
            channel_id: CHANNEL,
            project: project_in_root(temp.path(), "project").unwrap(),
            executor: ExecutorKind::T3,
            worktree: None,
        };
        for (executor, worktree) in [
            (ExecutorKind::T3, "--upload-pack=evil"),
            (ExecutorKind::T3, "a b"),
            (ExecutorKind::T3, ""),
            (ExecutorKind::Claude, "main"),
        ] {
            let bad = Registration {
                executor,
                worktree: Some(worktree.into()),
                ..good.clone()
            };
            assert!(load_routes(&config, &[bad]).is_empty(), "{worktree:?}");
        }
        assert_eq!(load_routes(&config, &[good]).len(), 1);
    }

    #[test]
    fn shown_names_are_cleaned() {
        assert_eq!(clean("a`b\nc\r"), "abc");
        assert_eq!(clean(&"x".repeat(300)).chars().count(), 100);
        assert_eq!(clean("-# t3 `forged`"), "-\\# t3 forged");
        let text = question("bad`name\n-# t3 `x`", &["ok".into()]);
        assert_eq!(text.lines().count(), 1, "{text}");
        assert!(!text.contains("-# "), "{text}");
        assert!(text.contains("`ok`"), "{text}");
    }

    #[test]
    fn unregister_refers_config_channels_to_the_config_file() {
        let temp = root();
        let config = discord(temp.path(), None);
        assert_eq!(unregister(&config, 10), Unregister::InConfig);
        assert_eq!(unregister(&config, CHANNEL), Unregister::Remove(CHANNEL));
        assert!(is_unregister("  Unregister "));
        assert!(!is_unregister("unregister now"));
    }
}
