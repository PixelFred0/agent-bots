//! `[mailbox]`: where the assistant's mailbox listens, the variable holding
//! its token, and the conversations the bridge carries.

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use anyhow::bail;
use serde::Deserialize;

use crate::core::config::locate::Locator;

/// `[mailbox]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MailboxConfig {
    /// `http://127.0.0.1:<port>` or `http://[::1]:<port>`, nothing else.
    pub url: String,
    /// The environment variable holding the bearer token, when the
    /// assistant wants one. It must start with [`TOKEN_ENV_PREFIX`].
    #[serde(default)]
    pub token_env: Option<String>,
    /// The conversation names the bridge carries, as the assistant names
    /// them.
    pub conversations: Vec<String>,
}

/// The prefix every `token_env` must have: child processes never see a
/// variable that starts with it (`super::SECRET_ENV`).
pub const TOKEN_ENV_PREFIX: &str = "MAILBOX_";

impl MailboxConfig {
    /// The mailbox's address. Only a config [`validate_mailbox`] accepted
    /// reaches the bridge, so this fails only for one that skipped it.
    pub fn address(&self) -> anyhow::Result<SocketAddr> {
        loopback_address(&self.url).ok_or_else(|| anyhow::anyhow!("mailbox.url is not loopback"))
    }

    pub fn carries(&self, conversation: &str) -> bool {
        self.conversations.iter().any(|name| name == conversation)
    }
}

/// The address in `url` when it is exactly `http://127.0.0.1:<port>` or
/// `http://[::1]:<port>`, with an optional trailing `/`: no other host (not
/// `localhost`, whose name a hosts file can point anywhere), no user, path,
/// query or fragment, and the port written plainly (1-65535, no leading
/// zero).
pub fn loopback_address(url: &str) -> Option<SocketAddr> {
    let rest = url.strip_prefix("http://")?;
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    let (ip, port) = match (rest.strip_prefix("127.0.0.1:"), rest.strip_prefix("[::1]:")) {
        (Some(port), _) => (IpAddr::V4(Ipv4Addr::LOCALHOST), port),
        (None, Some(port)) => (IpAddr::V6(Ipv6Addr::LOCALHOST), port),
        (None, None) => return None,
    };
    let number: u16 = port.parse().ok()?;
    (number != 0 && number.to_string() == port).then_some(SocketAddr::new(ip, number))
}

/// A conversation name as the mailbox takes it: 1 to 128 ASCII letters,
/// digits and `- _ . : ; @ + = / # ~ ,`, and not a dot segment (see
/// [`dot_segment`]).
pub fn valid_conversation(name: &str) -> bool {
    (1..=128).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:;@+=/#~,".contains(&b))
        && !dot_segment(name)
}

/// `.` and `..`: a URL path drops them (and their percent-encoded forms),
/// so a post for such a conversation would go to another route.
fn dot_segment(name: &str) -> bool {
    name == "." || name == ".."
}

pub(crate) fn validate_mailbox(mailbox: &MailboxConfig, at: &Locator) -> anyhow::Result<()> {
    if loopback_address(&mailbox.url).is_none() {
        bail!(
            "{} must be http://127.0.0.1:<port> or http://[::1]:<port>: the assistant mailbox \
             is reached on this machine only",
            at.at("mailbox", None, "url")
        );
    }
    if let Some(var) = &mailbox.token_env {
        let suffix = var.strip_prefix(TOKEN_ENV_PREFIX).unwrap_or("");
        if suffix.is_empty()
            || !suffix
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        {
            bail!(
                "{} must be a variable name starting with {TOKEN_ENV_PREFIX} (uppercase \
                 letters, digits and `_`)",
                at.at("mailbox", None, "token_env")
            );
        }
    }
    if mailbox.conversations.is_empty() {
        bail!(
            "{} needs at least one conversation",
            at.at("mailbox", None, "conversations")
        );
    }
    let mut seen = HashSet::new();
    for name in &mailbox.conversations {
        if dot_segment(name) {
            bail!(
                "{}: `.` and `..` cannot be conversation names: a URL path drops them",
                at.at("mailbox", None, "conversations")
            );
        }
        if !valid_conversation(name) {
            bail!(
                "{}: an entry is not a conversation name (1-128 ASCII letters, digits and \
                 `- _ . : ; @ + = / # ~ ,`)",
                at.at("mailbox", None, "conversations")
            );
        }
        if !seen.insert(name.as_str()) {
            bail!(
                "{}: a conversation is listed twice",
                at.at("mailbox", None, "conversations")
            );
        }
    }
    Ok(())
}
