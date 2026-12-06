//! Where something sits in the config file, and TOML errors that name that
//! place but never a value.

/// Where something sits in the config file, for error messages that must
/// name a place but never a value: a token pasted into the wrong field must
/// not reach the log.
pub(crate) struct Locator<'a> {
    lines: Vec<&'a str>,
}

impl<'a> Locator<'a> {
    pub(super) fn new(text: &'a str) -> Self {
        Self {
            lines: text.lines().collect(),
        }
    }

    /// `table[index].key (line N)`; the line where the file shows it plainly.
    pub(crate) fn at(&self, table: &str, index: Option<usize>, key: &str) -> String {
        let mut name = match index {
            Some(i) => format!("{table}[{i}]"),
            None => table.to_string(),
        };
        if !key.is_empty() {
            if !name.is_empty() {
                name.push('.');
            }
            name.push_str(key);
        }
        match self.line(table, index, key) {
            Some(line) => format!("{name} (line {line})"),
            None => name,
        }
    }

    fn line(&self, table: &str, index: Option<usize>, key: &str) -> Option<usize> {
        let plain = |line: &str| line.split('#').next().unwrap_or("").trim().to_string();
        let start = if table.is_empty() {
            0
        } else {
            let header = match index {
                Some(_) => format!("[[{table}]]"),
                None => format!("[{table}]"),
            };
            let mut headers = self
                .lines
                .iter()
                .enumerate()
                .filter(|(_, line)| plain(line) == header)
                .map(|(i, _)| i);
            match index {
                Some(i) => headers.nth(i)?,
                None => headers.next()?,
            }
        };
        if key.is_empty() {
            return Some(start + 1);
        }
        let body = if table.is_empty() { start } else { start + 1 };
        self.lines[body..]
            .iter()
            .take_while(|line| !plain(line).starts_with('['))
            .position(|line| key_of(line) == Some(key))
            .map(|i| body + i + 1)
            .or((!table.is_empty()).then_some(start + 1))
    }

    /// The `[table]` a line falls under.
    fn table_of(&self, line: usize) -> Option<String> {
        self.lines[..line.min(self.lines.len())]
            .iter()
            .rev()
            .map(|line| line.split('#').next().unwrap_or("").trim())
            .find(|line| line.starts_with('['))
            .map(|line| line.trim_matches(['[', ']']).trim().to_string())
    }
}

/// The bare key a `key = value` line sets, if it is one.
fn key_of(line: &str) -> Option<&str> {
    let key = line.split_once('=')?.0.trim();
    (!key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-.".contains(c)))
    .then_some(key)
}

/// Every table of the config file, as error messages may name them.
const TABLES: &[&str] = &[
    "discord",
    "discord.channels",
    "discord.auto_register",
    "schedules",
    "executors.t3",
    "executors.claude",
    "follow_ups",
    "github",
    "github.watch",
    "sentry",
    "sentry.watch",
    "posthog",
    "posthog.watch",
    "slack",
    "slack.channels",
    "cookout",
    "cookout.agent",
    "mailbox",
];

/// Every key of the config file, as error messages may name them.
const KEYS: &[&str] = &[
    "state_path",
    "prompt_template",
    "allowed_user_ids",
    "channels",
    "channel_id",
    "conversation",
    "project",
    "executor",
    "worktree",
    "auto_register",
    "guild_id",
    "projects_root",
    "category_id",
    "name",
    "at",
    "every_minutes",
    "weekdays",
    "quiet_hours",
    "prompt",
    "command",
    "provider",
    "model",
    "timeout_secs",
    "permission_mode",
    "enabled",
    "max_per_day",
    "min_delay_minutes",
    "max_delay_hours",
    "watch",
    "repo",
    "events",
    "branches",
    "poll_secs",
    "max_runs_per_hour",
    "base_url",
    "org",
    "environment",
    "min_level",
    "team_id",
    "slack_channel_id",
    "project_id",
    "min_occurrences",
    "min_users",
    "window_hours",
    "require_mention",
    "url",
    "allowed_humans",
    "agent",
    "key_env",
    "cookout_agent",
    "cookout_channel",
    "token_env",
    "conversations",
];

/// The values a key with a fixed set of choices accepts.
fn allowed_values(key: &str) -> Option<&'static str> {
    Some(match key {
        "executor" => "`t3` or `claude`",
        "conversation" => "`continue` or `fresh`",
        "require_mention" => "`true` or `false`",
        "permission_mode" => {
            "`acceptEdits`, `auto`, `bypassPermissions`, `manual`, `dontAsk` or `plan`"
        }
        "events" => "`ci_failure` or `issue_opened`",
        "min_level" => "`warning`, `error` or `fatal`",
        "weekdays" => "`mon` … `sun`",
        "at" => "a time of day as HH:MM",
        "quiet_hours" => "a time range as HH:MM-HH:MM",
        _ => return None,
    })
}

/// What an entry of a table with its own checks must satisfy.
fn table_rule(table: &str) -> Option<&'static str> {
    Some(match table {
        "schedules" => {
            "an entry needs a plain `name`, exactly one of `channel_id` (Discord), \
             `slack_channel_id` (Slack) and `cookout_agent` with `cookout_channel` (cookout), \
             exactly one of `at` (HH:MM) and `every_minutes`, \
             weekdays `mon` … `sun`, `quiet_hours` as HH:MM-HH:MM and a `prompt`"
        }
        "follow_ups" => {
            "`max_per_day` 1-24, `min_delay_minutes` at least 1, `max_delay_hours` 1-168 and \
             not shorter than `min_delay_minutes`, `quiet_hours` as HH:MM-HH:MM"
        }
        _ => return None,
    })
}

/// A TOML error built only from fixed parts: the kind of mistake, the table
/// and key (when they are among the config's own names), the line, and what
/// the key accepts. Nothing of the parser's message or of the file's text is
/// copied, so a token pasted into the config cannot reach the log.
pub(super) fn toml_error(text: &str, err: &toml::de::Error) -> anyhow::Error {
    let message = err.message();
    let kind = if message.starts_with("unknown field") {
        "unknown key"
    } else if message.starts_with("unknown variant") {
        "not one of the allowed values"
    } else if message.starts_with("invalid type") {
        "wrong type"
    } else if message.starts_with("missing field") {
        "a required key is missing"
    } else if message.starts_with("invalid value") || message.starts_with("invalid length") {
        "value out of range"
    } else if message.contains("duplicate key") {
        "key set twice"
    } else {
        "value or syntax not accepted"
    };
    // A missing key is named only if it is one of ours.
    let missing = message
        .starts_with("missing field")
        .then(|| message.split('`').nth(1))
        .flatten()
        .and_then(|name| KEYS.iter().find(|key| **key == name).copied());
    let Some(mut line) = err
        .span()
        .map(|span| text[..span.start.min(text.len())].matches('\n').count() + 1)
    else {
        return anyhow::anyhow!("config: {kind}");
    };
    let locator = Locator::new(text);
    // A whole table's span starts at the blank line before its header.
    while locator
        .lines
        .get(line - 1)
        .is_some_and(|l| l.trim().is_empty())
    {
        line += 1;
    }
    let key = missing.or_else(|| {
        let found = locator.lines.get(line - 1).and_then(|l| key_of(l))?;
        KEYS.iter().find(|key| **key == found).copied()
    });
    let table = locator
        .table_of(line)
        .and_then(|found| TABLES.iter().find(|table| **table == found).copied());
    let place = match (table, key) {
        (Some(table), Some(key)) => format!("{table}.{key}"),
        (None, Some(key)) => key.to_string(),
        (Some(table), None) => format!("[{table}]"),
        (None, None) => "config".to_string(),
    };
    let allowed = key
        .and_then(allowed_values)
        .map(|values| format!("; accepted: {values}"))
        .or_else(|| {
            (key.is_none() && kind == "value or syntax not accepted")
                .then(|| table.and_then(table_rule))
                .flatten()
                .map(|rule| format!("; {rule}"))
        })
        .unwrap_or_default();
    anyhow::anyhow!("line {line}, {place}: {kind}{allowed}")
}
