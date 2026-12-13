//! Slack: messages and threads from the channels the bot is in.
//!
//! Each thread (or standalone message) becomes one document. Permissions:
//! a public channel is open to the workspace's full members
//! (`group:slack:<team>:members`, guests excluded); a private channel, read
//! only when `include_private` is on, is open to its members
//! (`group:slack:<channel>`). People are matched by the email on their Slack
//! profile, which needs the `users:read.email` scope.
//!
//! A run is several batches: first the directory (people, channels and
//! memberships), then one batch per channel. The cursor keeps the newest
//! message time per channel; each run re-reads a lookback window so replies to
//! recent threads are picked up.
//!
//! Bot token scopes: `channels:read`, `channels:history`, `users:read`,
//! `users:read.email`, and for private channels `groups:read`, `groups:history`.

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

use super::http::{client, get_json};
use super::{Batch, Connector, Event};
use crate::acl;
use crate::engine::IncomingDocument;

#[derive(Deserialize)]
struct SlackConfig {
    /// A secret reference such as `env:SLACK_BOT_TOKEN`.
    token: String,
    #[serde(default)]
    include_private: bool,
    /// Limit to these channel ids or names.
    #[serde(default)]
    channels: Option<Vec<String>>,
    #[serde(default = "default_api_base")]
    api_base: String,
    #[serde(default = "default_lookback")]
    lookback_days: i64,
    #[serde(default = "default_max_history")]
    max_history_days: i64,
}

fn default_api_base() -> String {
    "https://slack.com/api".into()
}
fn default_lookback() -> i64 {
    7
}
fn default_max_history() -> i64 {
    365
}

pub struct SlackConnector {
    config: SlackConfig,
    http: reqwest::Client,
}

#[derive(Default, Serialize, Deserialize)]
struct SlackCursor {
    /// Newest message time indexed, per channel.
    #[serde(default)]
    latest: BTreeMap<String, String>,
    /// Channels still to read in the current run.
    #[serde(default)]
    pending: Vec<PendingChannel>,
    /// Facts from the directory batch the channel batches need.
    #[serde(default)]
    team_id: String,
    #[serde(default)]
    team_url: String,
    #[serde(default)]
    names: HashMap<String, String>,
}

#[derive(Clone, Serialize, Deserialize)]
struct PendingChannel {
    id: String,
    name: String,
    private: bool,
}

#[derive(Deserialize)]
struct Envelope {
    ok: bool,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Default, Deserialize)]
struct Meta {
    #[serde(default)]
    next_cursor: String,
}

#[derive(Deserialize)]
struct AuthTest {
    #[serde(default)]
    url: String,
    #[serde(default)]
    team_id: String,
}

#[derive(Deserialize)]
struct UsersList {
    #[serde(default)]
    members: Vec<SlackUser>,
    #[serde(default)]
    response_metadata: Meta,
}

#[derive(Deserialize)]
struct SlackUser {
    id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    deleted: bool,
    #[serde(default)]
    is_bot: bool,
    #[serde(default)]
    is_restricted: bool,
    #[serde(default)]
    is_ultra_restricted: bool,
    #[serde(default)]
    profile: Profile,
}

#[derive(Default, Deserialize)]
struct Profile {
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    real_name: Option<String>,
}

#[derive(Deserialize)]
struct ConversationsList {
    #[serde(default)]
    channels: Vec<Channel>,
    #[serde(default)]
    response_metadata: Meta,
}

#[derive(Deserialize)]
struct Channel {
    id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    is_private: bool,
    #[serde(default)]
    is_member: bool,
}

#[derive(Deserialize)]
struct Members {
    #[serde(default)]
    members: Vec<String>,
    #[serde(default)]
    response_metadata: Meta,
}

#[derive(Deserialize)]
struct History {
    #[serde(default)]
    messages: Vec<Message>,
    #[serde(default)]
    response_metadata: Meta,
}

#[derive(Clone, Deserialize)]
struct Message {
    ts: String,
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    text: String,
    #[serde(default)]
    thread_ts: Option<String>,
    #[serde(default)]
    reply_count: u32,
    #[serde(default)]
    subtype: Option<String>,
}

const SKIP_SUBTYPES: &[&str] = &[
    "channel_join",
    "channel_leave",
    "channel_topic",
    "channel_purpose",
    "channel_name",
    "bot_add",
    "bot_remove",
];

impl SlackConnector {
    pub fn from_config(config: &serde_json::Value) -> Result<Self> {
        let config: SlackConfig =
            serde_json::from_value(config.clone()).context("slack source config")?;
        Ok(SlackConnector {
            config,
            http: client()?,
        })
    }

    async fn call<T: DeserializeOwned>(&self, method: &str, query: &[(&str, String)]) -> Result<T> {
        let token = crate::secrets::resolve(&self.config.token)?;
        let url = format!("{}/{}", self.config.api_base.trim_end_matches('/'), method);
        let value: serde_json::Value = get_json(&self.http, &url, &token, query).await?;
        let env: Envelope = serde_json::from_value(value.clone())?;
        if !env.ok {
            bail!(
                "slack {method} failed: {}",
                env.error.unwrap_or_else(|| "unknown error".into())
            );
        }
        serde_json::from_value(value).with_context(|| format!("decode slack {method}"))
    }

    /// Follow `next_cursor` until the last page.
    async fn paged<T, F>(&self, method: &str, base: &[(&str, String)], mut take: F) -> Result<()>
    where
        T: DeserializeOwned,
        F: FnMut(T) -> String,
    {
        let mut cursor = String::new();
        loop {
            let mut q: Vec<(&str, String)> = base.to_vec();
            q.push(("limit", "200".into()));
            if !cursor.is_empty() {
                q.push(("cursor", cursor.clone()));
            }
            let page: T = self.call(method, &q).await?;
            cursor = take(page);
            if cursor.is_empty() {
                return Ok(());
            }
        }
    }

    fn wanted(&self, c: &Channel) -> bool {
        if c.is_private && !self.config.include_private {
            return false;
        }
        match &self.config.channels {
            Some(list) => list
                .iter()
                .any(|w| w == &c.id || w.trim_start_matches('#') == c.name),
            None => true,
        }
    }

    async fn directory(&self, state: &mut SlackCursor) -> Result<Vec<Event>> {
        let auth: AuthTest = self.call("auth.test", &[]).await?;
        state.team_id = auth.team_id;
        state.team_url = auth.url;

        let mut users = Vec::new();
        self.paged("users.list", &[], |p: UsersList| {
            users.extend(p.members);
            p.response_metadata.next_cursor
        })
        .await?;
        let mut events = Vec::new();
        let mut emails: HashMap<String, String> = HashMap::new();
        let mut full_members = Vec::new();
        state.names.clear();
        for u in &users {
            let display = u
                .profile
                .real_name
                .clone()
                .filter(|n| !n.is_empty())
                .unwrap_or_else(|| u.name.clone());
            state.names.insert(u.id.clone(), display.clone());
            let Some(email) = u
                .profile
                .email
                .as_ref()
                .map(|e| e.trim().to_lowercase())
                .filter(|e| !e.is_empty())
            else {
                continue;
            };
            if u.deleted || u.is_bot {
                continue;
            }
            emails.insert(u.id.clone(), email.clone());
            events.push(Event::Person {
                email: email.clone(),
                name: Some(display),
            });
            if !u.is_restricted && !u.is_ultra_restricted {
                full_members.push(email);
            }
        }
        events.push(Event::Group {
            group: members_group(&state.team_id),
            members: full_members,
        });

        let types = if self.config.include_private {
            "public_channel,private_channel"
        } else {
            "public_channel"
        };
        let mut channels = Vec::new();
        self.paged(
            "conversations.list",
            &[("types", types.into()), ("exclude_archived", "true".into())],
            |p: ConversationsList| {
                channels.extend(p.channels);
                p.response_metadata.next_cursor
            },
        )
        .await?;

        state.pending.clear();
        for c in channels.iter().filter(|c| c.is_member && self.wanted(c)) {
            if c.is_private {
                let mut ids = Vec::new();
                self.paged(
                    "conversations.members",
                    &[("channel", c.id.clone())],
                    |p: Members| {
                        ids.extend(p.members);
                        p.response_metadata.next_cursor
                    },
                )
                .await?;
                let members = ids
                    .iter()
                    .filter_map(|id| emails.get(id).cloned())
                    .collect();
                events.push(Event::Group {
                    group: acl::group("slack", &c.id),
                    members,
                });
            }
            state.pending.push(PendingChannel {
                id: c.id.clone(),
                name: c.name.clone(),
                private: c.is_private,
            });
        }
        // Channels no longer synced (left, archived, deleted, or now filtered
        // out): drop what was indexed from them.
        let kept: HashSet<&str> = state.pending.iter().map(|c| c.id.as_str()).collect();
        let gone: Vec<String> = state
            .latest
            .keys()
            .filter(|id| !kept.contains(id.as_str()))
            .cloned()
            .collect();
        for id in gone {
            state.latest.remove(&id);
            events.push(Event::RetainRange {
                from: format!("{id}/"),
                to: Some(format!("{id}/~")),
                keep: Vec::new(),
            });
        }
        Ok(events)
    }

    async fn channel(&self, state: &mut SlackCursor, ch: &PendingChannel) -> Result<Vec<Event>> {
        let now = chrono::Utc::now().timestamp();
        let floor = now - self.config.max_history_days * 86_400;
        let oldest = match state.latest.get(&ch.id).and_then(|ts| ts_secs(ts)) {
            Some(latest) => (latest - self.config.lookback_days * 86_400).max(floor),
            None => floor,
        };
        let mut messages = Vec::new();
        self.paged(
            "conversations.history",
            &[
                ("channel", ch.id.clone()),
                ("oldest", oldest.to_string()),
                ("inclusive", "true".into()),
            ],
            |p: History| {
                messages.extend(p.messages);
                p.response_metadata.next_cursor
            },
        )
        .await?;

        let acl_tokens = if ch.private {
            vec![acl::group("slack", &ch.id)]
        } else {
            vec![members_group(&state.team_id)]
        };
        let mut events = Vec::new();
        let mut newest = state.latest.get(&ch.id).cloned();
        for m in messages.iter().filter(|m| is_root(m)) {
            let thread = if m.reply_count > 0 {
                let mut replies = Vec::new();
                self.paged(
                    "conversations.replies",
                    &[("channel", ch.id.clone()), ("ts", m.ts.clone())],
                    |p: History| {
                        replies.extend(p.messages);
                        p.response_metadata.next_cursor
                    },
                )
                .await?;
                if replies.is_empty() {
                    vec![m.clone()]
                } else {
                    replies
                }
            } else {
                vec![m.clone()]
            };
            let thread: Vec<&Message> = thread.iter().filter(|r| !skip(r)).collect();
            let Some(first) = thread.first() else {
                continue;
            };
            let lines: Vec<String> = thread
                .iter()
                .map(|r| {
                    let who = r
                        .user
                        .as_ref()
                        .and_then(|u| state.names.get(u))
                        .cloned()
                        .unwrap_or_else(|| "someone".into());
                    format!("{who}: {}", self.render(&r.text, &state.names))
                })
                .collect();
            let last_ts = thread
                .iter()
                .map(|r| r.ts.as_str())
                .max_by(|a, b| ts_cmp(a, b))
                .unwrap_or(&m.ts)
                .to_string();
            if newest
                .as_deref()
                .is_none_or(|n| ts_cmp(&last_ts, n).is_gt())
            {
                newest = Some(last_ts.clone());
            }
            let summary: String = self
                .render(&first.text, &state.names)
                .chars()
                .take(80)
                .collect();
            events.push(Event::Upsert(IncomingDocument {
                external_id: format!("{}/{}", ch.id, m.ts),
                title: format!("#{}: {}", ch.name, summary.trim()),
                text: lines.join("\n"),
                url: permalink(&state.team_url, &ch.id, &m.ts),
                author: first
                    .user
                    .as_ref()
                    .and_then(|u| state.names.get(u))
                    .cloned(),
                updated_at: ts_secs(&last_ts),
                acl: acl_tokens.clone(),
                file: None,
            }));
        }
        // Every thread that started in the window was just read, so one that
        // is missing was deleted.
        let keep = events
            .iter()
            .filter_map(|e| match e {
                Event::Upsert(d) => Some(d.external_id.clone()),
                _ => None,
            })
            .collect();
        events.push(Event::RetainRange {
            from: format!("{}/{}", ch.id, oldest),
            to: Some(format!("{}/~", ch.id)),
            keep,
        });
        // Remember the channel even when it is empty, so its removal is seen.
        state.latest.insert(
            ch.id.clone(),
            newest.unwrap_or_else(|| format!("{oldest}.000000")),
        );
        Ok(events)
    }

    /// Turn `<@U123>` into `@Name` and `<url|label>` into `label (url)`.
    fn render(&self, text: &str, names: &HashMap<String, String>) -> String {
        let mut out = String::with_capacity(text.len());
        let mut rest = text;
        while let Some(start) = rest.find('<') {
            out.push_str(&rest[..start]);
            let Some(end) = rest[start..].find('>') else {
                out.push_str(&rest[start..]);
                return out;
            };
            let inner = &rest[start + 1..start + end];
            if let Some(id) = inner.strip_prefix('@') {
                let id = id.split('|').next().unwrap_or(id);
                out.push('@');
                out.push_str(names.get(id).map(String::as_str).unwrap_or(id));
            } else if let Some((url, label)) = inner.split_once('|') {
                out.push_str(&format!("{label} ({url})"));
            } else {
                out.push_str(inner);
            }
            rest = &rest[start + end + 1..];
        }
        out.push_str(rest);
        out
    }
}

#[async_trait]
impl Connector for SlackConnector {
    async fn next_batch(&self, cursor: Option<&str>) -> Result<Batch> {
        let mut state: SlackCursor = cursor
            .and_then(|c| serde_json::from_str(c).ok())
            .unwrap_or_default();
        let events = if state.pending.is_empty() {
            self.directory(&mut state).await?
        } else {
            let ch = state.pending.remove(0);
            self.channel(&mut state, &ch).await?
        };
        let more = !state.pending.is_empty();
        Ok(Batch {
            events,
            cursor: Some(serde_json::to_string(&state)?),
            more,
        })
    }
}

pub fn members_group(team_id: &str) -> String {
    acl::group("slack", &format!("{team_id}:members"))
}

fn is_root(m: &Message) -> bool {
    !skip(m) && m.thread_ts.as_deref().is_none_or(|t| t == m.ts)
}

fn skip(m: &Message) -> bool {
    m.subtype
        .as_deref()
        .is_some_and(|s| SKIP_SUBTYPES.contains(&s))
}

fn ts_secs(ts: &str) -> Option<i64> {
    ts.split('.').next()?.parse().ok()
}

fn ts_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    let parse = |s: &str| {
        let (sec, frac) = s.split_once('.').unwrap_or((s, "0"));
        (
            sec.parse::<i64>().unwrap_or(0),
            frac.parse::<i64>().unwrap_or(0),
        )
    };
    parse(a).cmp(&parse(b))
}

fn permalink(team_url: &str, channel: &str, ts: &str) -> Option<String> {
    if team_url.is_empty() {
        return None;
    }
    Some(format!(
        "{}/archives/{}/p{}",
        team_url.trim_end_matches('/'),
        channel,
        ts.replace('.', "")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_mentions_and_links() {
        let c = SlackConnector::from_config(&serde_json::json!({"token": "x"})).unwrap();
        let names = HashMap::from([("U1".to_string(), "Ana".to_string())]);
        assert_eq!(
            c.render("hi <@U1>, see <https://x.io|the doc>", &names),
            "hi @Ana, see the doc (https://x.io)"
        );
        assert_eq!(c.render("a < b", &names), "a < b");
    }

    #[test]
    fn timestamps_compare_numerically() {
        assert!(ts_cmp("1700000010.000002", "1700000009.999999").is_gt());
        assert_eq!(
            permalink("https://acme.slack.com/", "C1", "1700.0001").unwrap(),
            "https://acme.slack.com/archives/C1/p17000001"
        );
    }
}
