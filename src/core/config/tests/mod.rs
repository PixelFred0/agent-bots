//! The config tests, by topic; the fixtures they share are here.

mod cookout;
mod destination;
mod discord;
mod github;
mod locate;
mod mailbox;
mod posthog;
mod read_only;
mod root;
mod schedules;
mod sentry;
mod slack;

use super::*;
use crate::executors::claude::config::PermissionMode;

fn repo_dir() -> &'static str {
    env!("CARGO_MANIFEST_DIR")
}

/// Every table, every string field (and every number, written as a
/// string), set in a config that is otherwise valid.
fn full_config() -> String {
    format!(
        r#"state_path = "/tmp/agent-bots-test/state.db"
prompt_template = "From chat: {{task}}"

[discord]
allowed_user_ids = [111]

[[discord.channels]]
channel_id = 1001
conversation = "continue"
project = "{dir}"
executor = "t3"
worktree = "main"

[[discord.channels]]
channel_id = 1002
project = "{dir}"
executor = "claude"

[discord.auto_register]
guild_id = 5
projects_root = "{dir}"
executor = "t3"
worktree = "main"
category_id = 6

[[schedules]]
name = "morning"
channel_id = 1001
at = "08:00"
weekdays = ["mon", "tue"]
quiet_hours = "22:00-06:00"
prompt = "check"

[[schedules]]
name = "evening"
slack_channel_id = "C012ABCDEF"
every_minutes = 60
prompt = "check"

[executors.t3]
command = "t3"
provider = "codex"
model = "gpt"
timeout_secs = 60

[executors.claude]
command = "claude"
permission_mode = "plan"
model = "sonnet"
timeout_secs = 60

[follow_ups]
enabled = true
max_per_day = 3
min_delay_minutes = 5
max_delay_hours = 24
quiet_hours = "22:00-06:00"

[github]
command = "gh"

[[github.watch]]
repo = "owner/name"
channel_id = 1002
events = ["ci_failure", "issue_opened"]
branches = ["main"]
poll_secs = 120
max_runs_per_hour = 2

[sentry]
base_url = "https://sentry.io"

[[sentry.watch]]
org = "example-org"
project = "example-project"
channel_id = 1002
environment = "production"
min_level = "error"
poll_secs = 120
max_runs_per_hour = 2

[slack]
allowed_user_ids = ["U012ABCDEF"]
team_id = "T012ABCDEF"

[[slack.channels]]
channel_id = "C012ABCDEF"
conversation = "fresh"
project = "{dir}"
executor = "t3"
worktree = "main"

[mailbox]
url = "http://127.0.0.1:8700"
token_env = "MAILBOX_TOKEN"
conversations = ["owner", "family"]
"#,
        dir = repo_dir()
    )
}

fn sample() -> String {
    format!(
        r#"
prompt_template = "From Discord:\n{{task}}"

[discord]
allowed_user_ids = [111, 222]

[[discord.channels]]
channel_id = 1001
project = "{dir}"
executor = "t3"
worktree = "main"

[[discord.channels]]
channel_id = 1002
project = "{dir}"
executor = "claude"

[executors.claude]
permission_mode = "plan"
model = "sonnet"
"#,
        dir = repo_dir()
    )
}

fn with_github(body: &str) -> String {
    format!("{}\n{body}\n", sample())
}

fn with_slack(body: &str) -> String {
    format!("{}\n{body}\n", sample())
}

fn slack_channel(id: &str, extra: &str) -> String {
    format!(
        "[[slack.channels]]\nchannel_id = \"{id}\"\nproject = \"{}\"\nexecutor = \"t3\"\n{extra}\n",
        repo_dir()
    )
}

fn cookout_agent(name: &str, key_env: &str, extra: &str) -> String {
    format!(
        "[[cookout.agent]]\nname = \"{name}\"\nkey_env = \"{key_env}\"\nproject = \"{}\"\nexecutor = \"t3\"\n{extra}\n",
        repo_dir()
    )
}
