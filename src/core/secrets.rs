//! The bot's own credentials, and keeping them out of child processes.
//!
//! Each platform, event source and executor declares the environment
//! variables it reads its credentials from ([`SecretEnv`]); the list here is
//! collected from their registries.

use tokio::process::Command;

/// The environment variables one platform, event source or executor reads
/// its credentials from. No child process (agent, its tools, hooks, the
/// project's scripts, `gh`) may see them.
#[derive(Debug, Clone, Copy)]
pub struct SecretEnv {
    /// The variables, by name.
    pub vars: &'static [&'static str],
    /// Every variable whose name starts with this, when set.
    pub prefix: Option<&'static str>,
}

impl SecretEnv {
    /// No credentials from the environment.
    pub const NONE: SecretEnv = SecretEnv {
        vars: &[],
        prefix: None,
    };
}

/// Every declaration: the platforms', the event sources', the bridges' and
/// the executors'.
const DECLARED: &[&[SecretEnv]] = &[
    crate::platforms::SECRET_ENV,
    crate::events::SECRET_ENV,
    crate::bridges::SECRET_ENV,
    crate::executors::SECRET_ENV,
];

fn declared() -> impl Iterator<Item = &'static SecretEnv> {
    DECLARED.iter().flat_map(|list| list.iter())
}

/// The secret variables named one by one.
pub fn secret_env_vars() -> impl Iterator<Item = &'static str> {
    declared().flat_map(|env| env.vars.iter().copied())
}

/// The prefixes of secret variables (cookout's `COOKOUT_`).
pub fn secret_env_prefixes() -> impl Iterator<Item = &'static str> {
    declared().filter_map(|env| env.prefix)
}

/// Removes every declared secret variable, and every variable whose name
/// starts with a declared prefix, from `command`'s environment.
pub fn without_secrets(command: &mut Command) -> &mut Command {
    for var in secret_env_vars() {
        command.env_remove(var);
    }
    for (var, _) in std::env::vars_os() {
        if var
            .to_str()
            .is_some_and(|var| secret_env_prefixes().any(|prefix| var.starts_with(prefix)))
        {
            command.env_remove(var);
        }
    }
    command
}

#[cfg(test)]
mod env_tests {
    use std::time::Duration;

    use super::*;
    use crate::executors::run_process;

    /// Variables no list names but a prefix covers: two `COOKOUT_` ones
    /// (an agent key and another) and the mailbox's token.
    const PREFIXED_TEST_VARS: &[&str] = &["COOKOUT_KEY_SHOP", "COOKOUT_URL", "MAILBOX_TOKEN"];

    /// Runs in a re-executed test binary that has every secret variable set (see below),
    /// so this process never has to call the unsafe `set_var`.
    #[tokio::test]
    #[ignore = "run by child_processes_do_not_see_any_bot_token"]
    async fn probe_child_env() {
        for var in secret_env_vars().chain(PREFIXED_TEST_VARS.iter().copied()) {
            assert_eq!(std::env::var(var).as_deref(), Ok("secret-token"), "{var}");
        }
        let dir = tempfile::tempdir().unwrap();
        let script = crate::test_support::executor::fake_command(
            dir.path(),
            "probe",
            "printf '%s %s %s %s %s %s %s %s' \"${DISCORD_TOKEN-unset}\" \"${SENTRY_AUTH_TOKEN-unset}\" \"${POSTHOG_API_KEY-unset}\" \"${SLACK_APP_TOKEN-unset}\" \"${SLACK_BOT_TOKEN-unset}\" \"${COOKOUT_KEY_SHOP-unset}\" \"${COOKOUT_URL-unset}\" \"${MAILBOX_TOKEN-unset}\"",
        );
        let output = run_process(
            &script.to_string_lossy(),
            &[],
            dir.path(),
            "",
            Duration::from_secs(10),
        )
        .await
        .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "unset unset unset unset unset unset unset unset"
        );
    }

    #[test]
    fn the_stripped_variables_are_exactly_these() {
        let mut names: Vec<&str> = secret_env_vars().collect();
        names.sort_unstable();
        assert_eq!(
            names,
            [
                "DISCORD_TOKEN",
                "POSTHOG_API_KEY",
                "SENTRY_AUTH_TOKEN",
                "SLACK_APP_TOKEN",
                "SLACK_BOT_TOKEN"
            ]
        );
        assert_eq!(
            secret_env_prefixes().collect::<Vec<_>>(),
            ["COOKOUT_", "MAILBOX_"]
        );
    }

    fn is_secret(var: &str) -> bool {
        secret_env_vars().any(|secret| secret == var)
            || secret_env_prefixes().any(|prefix| var.starts_with(prefix))
    }

    /// Calls `read` with a lookup that answers every variable and records
    /// which it asked for.
    fn asked_by(read: impl FnOnce(&dyn Fn(&str) -> Option<String>)) -> Vec<String> {
        let asked = std::sync::Mutex::new(Vec::new());
        read(&|var: &str| {
            asked.lock().unwrap().push(var.to_string());
            Some("secret-token".to_string())
        });
        asked.into_inner().unwrap()
    }

    /// Every credential read from the environment names a variable on the
    /// list: each `*_from_env` reader and the config's cookout key check,
    /// called with a lookup that records what it asks for. A new reader, or
    /// another `std::env::var` read, fails `every_env_read_is_checked_here`
    /// until it is added here.
    // Calls every reader, so it needs every platform and source.
    #[cfg(all(
        feature = "discord",
        feature = "slack",
        feature = "cookout",
        feature = "sentry",
        feature = "posthog",
        feature = "mailbox"
    ))]
    #[test]
    fn every_credential_read_names_a_stripped_variable() {
        let dir = tempfile::tempdir().unwrap();
        let config = format!(
            "prompt_template = \"{{task}}\"\n[cookout]\nurl = \"http://127.0.0.1:4000\"\n\
             [[cookout.agent]]\nname = \"owner/shop\"\nkey_env = \"COOKOUT_KEY_SHOP\"\n\
             project = \"{}\"\nexecutor = \"t3\"\n",
            dir.path().display()
        );
        let config =
            crate::core::config::Config::parse_with_env(&config, &|_| Some("k".into())).unwrap();
        let cookout = config.cookout.as_ref().unwrap();
        let mailbox = crate::core::config::MailboxConfig {
            url: "http://127.0.0.1:8700".into(),
            token_env: Some("MAILBOX_TOKEN".into()),
            conversations: vec!["owner".into()],
        };
        let readers: [(&str, Vec<String>); 7] = [
            (
                "discord::token_from_env",
                asked_by(|env| drop(crate::platforms::discord::token_from_env(env))),
            ),
            (
                "slack::tokens_from_env",
                asked_by(|env| drop(crate::platforms::slack::tokens_from_env(env))),
            ),
            (
                "cookout::keys_from_env",
                asked_by(|env| drop(crate::platforms::cookout::keys_from_env(cookout, env))),
            ),
            (
                "sentry::token_from_env",
                asked_by(|env| drop(crate::events::sentry::token_from_env(env))),
            ),
            (
                "posthog::token_from_env",
                asked_by(|env| drop(crate::events::posthog::token_from_env(env))),
            ),
            (
                "mailbox::token_from_env",
                asked_by(|env| drop(crate::bridges::mailbox::token_from_env(&mailbox, env))),
            ),
            (
                "Config::parse_with_env",
                asked_by(|env| {
                    let text = format!(
                        "prompt_template = \"{{task}}\"\n[cookout]\n\
                         url = \"http://127.0.0.1:4000\"\n[[cookout.agent]]\n\
                         name = \"owner/shop\"\nkey_env = \"COOKOUT_KEY_SHOP\"\n\
                         project = \"{}\"\nexecutor = \"t3\"\n",
                        dir.path().display()
                    );
                    drop(crate::core::config::Config::parse_with_env(&text, env));
                }),
            ),
        ];
        for (reader, asked) in readers {
            assert!(!asked.is_empty(), "{reader} read nothing");
            for var in asked {
                assert!(
                    is_secret(&var),
                    "{reader} reads {var}, which children still see"
                );
            }
        }
    }

    /// The readers `every_credential_read_names_a_stripped_variable` calls.
    const CHECKED_READERS: &[&str] = &[
        "platforms/discord/source.rs: token_from_env",
        "platforms/slack/source.rs: tokens_from_env",
        "platforms/cookout/source.rs: keys_from_env",
        "events/sentry/source.rs: token_from_env",
        "events/posthog/source.rs: token_from_env",
        "bridges/mailbox/mod.rs: token_from_env",
    ];

    /// The production code outside test modules, file by file, relative
    /// to `src/`.
    fn production_sources() -> Vec<(String, String)> {
        fn walk(dir: &std::path::Path, root: &std::path::Path, out: &mut Vec<(String, String)>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                let name = path.file_name().unwrap().to_string_lossy().to_string();
                if path.is_dir() {
                    if name != "tests" && name != "test_support" {
                        walk(&path, root, out);
                    }
                } else if name.ends_with(".rs") && name != "tests.rs" && name != "live_tests.rs" {
                    let text = std::fs::read_to_string(&path).unwrap();
                    // An inline test module (`#[cfg(test)] mod name {`) ends
                    // a file here; `#[cfg(test)] mod name;` does not.
                    let marker = "\n#[cfg(test)]\nmod ";
                    let inline = text.match_indices(marker).map(|(at, _)| at).find(|&at| {
                        let rest = &text[at + marker.len()..];
                        let name = rest
                            .find(|c: char| !(c.is_alphanumeric() || c == '_'))
                            .unwrap_or(rest.len());
                        rest[name..].starts_with(" {")
                    });
                    let code = text[..inline.unwrap_or(text.len())].to_string();
                    let relative = path
                        .strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .to_string();
                    out.push((relative, code));
                }
            }
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut out = Vec::new();
        walk(&root, &root, &mut out);
        out
    }

    /// A function's name, when `line` declares one, whatever its
    /// visibility (`pub`, `pub(crate)`, `pub(super)`, `pub(in …)`) and
    /// qualifiers.
    fn declared_fn(line: &str) -> Option<String> {
        let mut rest = line.trim();
        if let Some(after) = rest.strip_prefix("pub") {
            rest = match after.strip_prefix('(') {
                Some(scoped) => scoped.split_once(')')?.1,
                None => after,
            };
            rest = rest.trim_start();
        }
        for qualifier in ["const ", "async ", "unsafe "] {
            rest = rest.strip_prefix(qualifier).unwrap_or(rest);
        }
        let name: String = rest
            .strip_prefix("fn ")?
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect();
        Some(name)
    }

    /// One file's `*_from_env` readers (`file: name`), and the lines that
    /// read the environment some other way: by a name the check cannot
    /// see (an imported `var`, an alias, a glob), or by `env::var` with
    /// anything but a reader's lookup passed on (`env::var(var)`) or
    /// `HOME`.
    fn env_reads(file: &str, code: &str) -> (Vec<String>, Vec<String>) {
        let mut readers = Vec::new();
        let mut unchecked = Vec::new();
        for line in code.lines() {
            let line = line.trim();
            if let Some(name) = declared_fn(line)
                && name.ends_with("_from_env")
            {
                readers.push(format!("{file}: {name}"));
            }
            // `use std::env;` keeps every read spelled `env::var`, which
            // the check below sees; anything else imported from it would
            // not be.
            let import = line.starts_with("use ") || line.starts_with("pub use ");
            if import && line.contains("std::env") && !line.ends_with("use std::env;") {
                unchecked.push(line.to_string());
                continue;
            }
            for (at, _) in line.match_indices("env::var") {
                let call = &line[at..];
                if call.starts_with("env::vars") {
                    // Every variable at once (`without_secrets`), none by name.
                    continue;
                }
                let passed_on = call.starts_with("env::var(var)");
                let home = call.starts_with("env::var_os(\"HOME\")");
                if !(passed_on || home) {
                    unchecked.push(line.to_string());
                }
            }
        }
        (readers, unchecked)
    }

    #[test]
    fn the_env_read_scan_sees_every_reader_and_every_read() {
        let code = "pub fn a_from_env(lookup: L) {}
            pub(crate) fn b_from_env() {}
            pub(super) async fn c_from_env() {}
            pub(in crate::core) fn d_from_env() {}
            fn e_from_env() {}
            fn not_a_reader() {}
            use std::env::var;
            let token = var(\"TOKEN\");
            use std::env::{self, var_os};
            use std::env as e;
            use std::{env::var, path::Path};
            use std::env;
            std::env::var(\"TOKEN\")
            lookup(|var| std::env::var(var).ok())
            std::env::var_os(\"HOME\")
            for (var, _) in std::env::vars_os() {}";
        let (readers, unchecked) = env_reads("f.rs", code);
        assert_eq!(
            readers,
            [
                "f.rs: a_from_env",
                "f.rs: b_from_env",
                "f.rs: c_from_env",
                "f.rs: d_from_env",
                "f.rs: e_from_env"
            ]
        );
        assert_eq!(
            unchecked,
            [
                "use std::env::var;",
                "use std::env::{self, var_os};",
                "use std::env as e;",
                "use std::{env::var, path::Path};",
                "std::env::var(\"TOKEN\")"
            ]
        );
    }

    /// Every `*_from_env` reader is one the test above calls, and every
    /// other environment read is either such a reader's lookup passed on
    /// (`std::env::var(var)`) or `HOME` ([`env_reads`]).
    #[test]
    fn every_env_read_is_checked_here() {
        let mut readers = Vec::new();
        for (file, code) in production_sources() {
            let (found, unchecked) = env_reads(&file, &code);
            readers.extend(found);
            assert!(
                unchecked.is_empty(),
                "{file}: {unchecked:?} reads the environment; read a credential through a \
                 `*_from_env` reader, declare its variable in the module's SECRET_ENV and add \
                 the reader to the test above"
            );
        }
        readers.sort();
        let mut checked = CHECKED_READERS.to_vec();
        checked.sort();
        assert_eq!(
            readers, checked,
            "a `*_from_env` reader the test above does not call"
        );
    }

    #[test]
    fn child_processes_do_not_see_any_bot_token() {
        let env: Vec<(&str, &str)> = secret_env_vars()
            .chain(PREFIXED_TEST_VARS.iter().copied())
            .map(|var| (var, "secret-token"))
            .collect();
        let probe =
            crate::test_support::probe::run("core::secrets::env_tests::probe_child_env", &env);
        assert!(
            probe.passed,
            "a token leaked to a child process\n{}\n{}",
            probe.stdout, probe.stderr
        );
    }
}
