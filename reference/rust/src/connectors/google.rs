//! Google Workspace: Drive files and Groups memberships.
//!
//! Auth is either a service account with domain-wide delegation (the usual
//! self-hosted setup: Quarry impersonates each user it crawls), or an access
//! token the platform already holds for one user (`access_token`).
//!
//! **Drive** (`google_drive`) crawls each listed user's files (or every user
//! in the domain with `all_users`), exporting Docs, Sheets and Slides as text
//! and parsing PDFs and Office files. Each file's ACL comes from its Drive
//! permissions: `user:`, `group:google:<group email>`, `domain:`, and
//! `public` for "anyone with the link". The user it was found through is
//! always included. After the first crawl, each user's Changes feed drives
//! incremental sync; a file is deleted when it is trashed, or when no crawled
//! user can open it any more.
//!
//! **Groups** (`google_groups`) is an identity source: it emits each group's
//! members (nested groups expanded by Google) so `group:google:` tokens
//! resolve to people.
//!
//! Scopes to grant the service account: `drive.readonly`, and for `all_users`
//! or Groups, `admin.directory.user.readonly` and
//! `admin.directory.group.readonly`.

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Mutex;

use super::http::{client, get, get_bytes, get_json, get_json_opt};
use super::{Batch, Connector, Event};
use crate::acl;
use crate::engine::IncomingDocument;

pub const DRIVE_SCOPE: &str = "https://www.googleapis.com/auth/drive.readonly";
pub const USERS_SCOPE: &str = "https://www.googleapis.com/auth/admin.directory.user.readonly";
pub const GROUPS_SCOPE: &str = "https://www.googleapis.com/auth/admin.directory.group.readonly";

const FILE_FIELDS: &str = "id,name,mimeType,modifiedTime,webViewLink,size,trashed,owners(emailAddress,displayName),permissions(type,emailAddress,domain)";

#[derive(Deserialize)]
struct ServiceAccount {
    client_email: String,
    private_key: String,
    #[serde(default = "default_token_uri")]
    token_uri: String,
}

fn default_token_uri() -> String {
    "https://oauth2.googleapis.com/token".into()
}

/// Mints access tokens, cached per impersonated user and scope set.
pub struct GoogleAuth {
    http: reqwest::Client,
    service_account: Option<ServiceAccount>,
    access_token: Option<String>,
    cache: Mutex<HashMap<(String, String), (String, i64)>>,
}

impl GoogleAuth {
    /// From a source config: `service_account` (the JSON key, inline or as
    /// a resolved reference) or `access_token`.
    pub fn from_config(config: &serde_json::Value) -> Result<Self> {
        let service_account = match config.get("service_account") {
            Some(serde_json::Value::String(s)) => {
                let json = crate::secrets::resolve(s)?;
                Some(
                    serde_json::from_str(&json)
                        .context("service_account is not a service account JSON key")?,
                )
            }
            Some(v @ serde_json::Value::Object(_)) => {
                Some(serde_json::from_value(v.clone()).context("service_account")?)
            }
            _ => None,
        };
        let access_token = config
            .get("access_token")
            .and_then(|v| v.as_str())
            .map(crate::secrets::resolve)
            .transpose()?;
        if service_account.is_none() && access_token.is_none() {
            bail!("google sources need service_account or access_token");
        }
        Ok(GoogleAuth {
            http: client()?,
            service_account,
            access_token,
            cache: Mutex::new(HashMap::new()),
        })
    }

    pub fn impersonates(&self) -> bool {
        self.service_account.is_some()
    }

    pub async fn token(&self, subject: &str, scopes: &[&str]) -> Result<String> {
        let Some(sa) = &self.service_account else {
            return Ok(self.access_token.clone().expect("checked in from_config"));
        };
        let scope = scopes.join(" ");
        let key = (subject.to_string(), scope.clone());
        let now = chrono::Utc::now().timestamp();
        if let Some((tok, exp)) = self.cache.lock().expect("token cache").get(&key)
            && *exp > now + 60
        {
            return Ok(tok.clone());
        }
        #[derive(Serialize)]
        struct Claims<'a> {
            iss: &'a str,
            sub: &'a str,
            scope: &'a str,
            aud: &'a str,
            iat: i64,
            exp: i64,
        }
        let claims = Claims {
            iss: &sa.client_email,
            sub: subject,
            scope: &scope,
            aud: &sa.token_uri,
            iat: now,
            exp: now + 3600,
        };
        let key_pem = jsonwebtoken::EncodingKey::from_rsa_pem(sa.private_key.as_bytes())
            .context("service account private_key")?;
        let assertion = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
            &claims,
            &key_pem,
        )?;
        #[derive(Deserialize)]
        struct TokenResponse {
            access_token: String,
            #[serde(default = "default_expiry")]
            expires_in: i64,
        }
        fn default_expiry() -> i64 {
            3600
        }
        let resp = self
            .http
            .post(&sa.token_uri)
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                ("assertion", assertion.as_str()),
            ])
            .send()
            .await
            .context("google token request")?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!(
                "google token endpoint returned {status} for {subject}: {}",
                crate::util::truncate_bytes(&body, 300)
            );
        }
        let t: TokenResponse = resp.json().await?;
        self.cache
            .lock()
            .expect("token cache")
            .insert(key, (t.access_token.clone(), now + t.expires_in));
        Ok(t.access_token)
    }
}

// ---------------------------------------------------------------- Drive

#[derive(Deserialize)]
struct DriveConfig {
    /// Users to crawl (impersonated with a service account).
    #[serde(default)]
    users: Vec<String>,
    /// Crawl every user in the domain; needs `admin` to list them.
    #[serde(default)]
    all_users: bool,
    /// The admin to impersonate for the Directory API.
    #[serde(default)]
    admin: Option<String>,
    #[serde(default = "default_api")]
    api_base: String,
}

fn default_api() -> String {
    "https://www.googleapis.com".into()
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveFile {
    id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    mime_type: String,
    #[serde(default)]
    modified_time: Option<String>,
    #[serde(default)]
    web_view_link: Option<String>,
    #[serde(default)]
    size: Option<String>,
    #[serde(default)]
    trashed: bool,
    #[serde(default)]
    owners: Vec<Owner>,
    #[serde(default)]
    permissions: Option<Vec<Permission>>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Owner {
    #[serde(default)]
    email_address: Option<String>,
    #[serde(default)]
    display_name: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Permission {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    email_address: Option<String>,
    #[serde(default)]
    domain: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileList {
    #[serde(default)]
    files: Vec<DriveFile>,
    #[serde(default)]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChangeList {
    #[serde(default)]
    changes: Vec<Change>,
    #[serde(default)]
    next_page_token: Option<String>,
    #[serde(default)]
    new_start_page_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Change {
    file_id: String,
    #[serde(default)]
    removed: bool,
    #[serde(default)]
    file: Option<DriveFile>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PermissionList {
    #[serde(default)]
    permissions: Vec<Permission>,
}

#[derive(Default, Serialize, Deserialize)]
struct DriveCursor {
    /// Changes page token per crawled user; absent until their first crawl.
    #[serde(default)]
    tokens: BTreeMap<String, String>,
    /// Users still to process in this run.
    #[serde(default)]
    pending: Vec<String>,
}

pub struct DriveConnector {
    config: DriveConfig,
    auth: GoogleAuth,
    http: reqwest::Client,
}

impl DriveConnector {
    pub fn from_config(config: &serde_json::Value) -> Result<Self> {
        let parsed: DriveConfig =
            serde_json::from_value(config.clone()).context("google_drive source config")?;
        let auth = GoogleAuth::from_config(config)?;
        if parsed.all_users && parsed.admin.is_none() {
            bail!("all_users needs admin, the account to list users as");
        }
        if auth.impersonates() && parsed.users.is_empty() && !parsed.all_users {
            bail!("list the users to crawl, or set all_users");
        }
        Ok(DriveConnector {
            config: parsed,
            auth,
            http: client()?,
        })
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.config.api_base.trim_end_matches('/'), path)
    }

    /// Who to crawl as. With an access token, the token's own user.
    async fn subjects(&self) -> Result<Vec<String>> {
        if !self.auth.impersonates() {
            return Ok(vec!["me".into()]);
        }
        let mut users: Vec<String> = self
            .config
            .users
            .iter()
            .map(|u| u.trim().to_lowercase())
            .collect();
        if self.config.all_users {
            let admin = self
                .config
                .admin
                .as_deref()
                .expect("checked in from_config");
            let token = self.auth.token(admin, &[USERS_SCOPE]).await?;
            let mut page: Option<String> = None;
            loop {
                #[derive(Deserialize)]
                #[serde(rename_all = "camelCase")]
                struct Users {
                    #[serde(default)]
                    users: Vec<DirUser>,
                    #[serde(default)]
                    next_page_token: Option<String>,
                }
                #[derive(Deserialize)]
                #[serde(rename_all = "camelCase")]
                struct DirUser {
                    primary_email: String,
                    #[serde(default)]
                    suspended: bool,
                }
                let mut q = vec![
                    ("customer", "my_customer".to_string()),
                    ("maxResults", "500".to_string()),
                ];
                if let Some(p) = &page {
                    q.push(("pageToken", p.clone()));
                }
                let r: Users = get_json(
                    &self.http,
                    &self.url("/admin/directory/v1/users"),
                    &token,
                    &q,
                )
                .await?;
                users.extend(
                    r.users
                        .into_iter()
                        .filter(|u| !u.suspended)
                        .map(|u| u.primary_email.to_lowercase()),
                );
                match r.next_page_token {
                    Some(p) if !p.is_empty() => page = Some(p),
                    _ => break,
                }
            }
        }
        users.sort();
        users.dedup();
        Ok(users)
    }

    async fn token_for(&self, subject: &str) -> Result<String> {
        self.auth.token(subject, &[DRIVE_SCOPE]).await
    }

    /// The file's ACL from its permissions. Only people who can share a
    /// file may read its permissions; when none could be read, the crawling
    /// user is the one person known to have access.
    fn acl_for(&self, subject: &str, perms: &[Permission]) -> Vec<String> {
        let mut out = Vec::new();
        for p in perms {
            match p.kind.as_str() {
                "user" => out.extend(p.email_address.as_deref().map(acl::user)),
                "group" => out.extend(
                    p.email_address
                        .as_deref()
                        .map(|e| acl::group("google", &e.to_lowercase())),
                ),
                "domain" => out.extend(p.domain.as_deref().map(acl::domain)),
                "anyone" => out.push(acl::PUBLIC.to_string()),
                _ => {}
            }
        }
        if out.is_empty() && subject != "me" {
            out.push(acl::user(subject));
        }
        out
    }

    /// A file's permissions: from the listing, else the permissions
    /// endpoint as the crawling user, else (with a service account) as the
    /// file's owner, who can always read them.
    async fn permissions(
        &self,
        subject: &str,
        token: &str,
        file: &DriveFile,
    ) -> Result<Vec<Permission>> {
        if let Some(p) = file.permissions.as_ref().filter(|p| !p.is_empty()) {
            return Ok(p.clone());
        }
        let url = self.url(&format!("/drive/v3/files/{}/permissions", file.id));
        let q = [
            ("supportsAllDrives", "true".to_string()),
            (
                "fields",
                "permissions(type,emailAddress,domain)".to_string(),
            ),
        ];
        if let Some(l) = get_json_opt::<PermissionList>(&self.http, &url, token, &q).await?
            && !l.permissions.is_empty()
        {
            return Ok(l.permissions);
        }
        let owner = file
            .owners
            .first()
            .and_then(|o| o.email_address.as_deref())
            .map(str::to_lowercase);
        if let Some(owner) = owner
            && self.auth.impersonates()
            && owner != subject
        {
            match self.token_for(&owner).await {
                Ok(t) => {
                    if let Some(l) =
                        get_json_opt::<PermissionList>(&self.http, &url, &t, &q).await?
                    {
                        return Ok(l.permissions);
                    }
                }
                // The owner may be outside the domain the service account covers.
                Err(e) => {
                    tracing::debug!(file = %file.id, error = %format!("{e:#}"), "could not act as the file owner")
                }
            }
        }
        Ok(Vec::new())
    }

    async fn text(&self, token: &str, file: &DriveFile) -> Result<String> {
        let export = match file.mime_type.as_str() {
            "application/vnd.google-apps.document" | "application/vnd.google-apps.presentation" => {
                Some("text/plain")
            }
            "application/vnd.google-apps.spreadsheet" => Some("text/csv"),
            m if m.starts_with("application/vnd.google-apps.") => return Ok(String::new()),
            _ => None,
        };
        if let Some(mime) = export {
            let url = self.url(&format!("/drive/v3/files/{}/export", file.id));
            let bytes =
                get_bytes(&self.http, &url, token, &[("mimeType", mime.to_string())]).await?;
            return Ok(String::from_utf8_lossy(&bytes).into_owned());
        }
        let too_big = file
            .size
            .as_deref()
            .and_then(|s| s.parse::<usize>().ok())
            .is_some_and(|s| s > crate::parse::MAX_FILE_BYTES);
        if too_big || !crate::parse::supported(&file.name) {
            return Ok(String::new()); // indexed by title only
        }
        let url = self.url(&format!("/drive/v3/files/{}", file.id));
        let bytes = get_bytes(
            &self.http,
            &url,
            token,
            &[
                ("alt", "media".to_string()),
                ("supportsAllDrives", "true".to_string()),
            ],
        )
        .await?;
        match crate::parse::extract(&file.name, &bytes) {
            Ok(Some(t)) => Ok(t),
            Ok(None) => Ok(String::new()),
            Err(e) => {
                tracing::warn!(file = %file.name, error = %format!("{e:#}"), "could not read a Drive file; indexing its title only");
                Ok(String::new())
            }
        }
    }

    async fn document(
        &self,
        subject: &str,
        token: &str,
        file: &DriveFile,
    ) -> Result<Option<IncomingDocument>> {
        if file.trashed || file.mime_type == "application/vnd.google-apps.folder" {
            return Ok(None);
        }
        let perms = self.permissions(subject, token, file).await?;
        Ok(Some(IncomingDocument {
            external_id: file.id.clone(),
            title: file.name.clone(),
            text: self.text(token, file).await?,
            url: file.web_view_link.clone(),
            author: file
                .owners
                .first()
                .and_then(|o| o.display_name.clone().or_else(|| o.email_address.clone())),
            updated_at: file
                .modified_time
                .as_deref()
                .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
                .map(|t| t.timestamp()),
            acl: self.acl_for(subject, &perms),
            file: None,
        }))
    }

    async fn start_token(&self, token: &str) -> Result<String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Start {
            start_page_token: String,
        }
        let s: Start = get_json(
            &self.http,
            &self.url("/drive/v3/changes/startPageToken"),
            token,
            &[("supportsAllDrives", "true".to_string())],
        )
        .await?;
        Ok(s.start_page_token)
    }

    /// The first crawl of one user: every file they can open.
    async fn crawl(&self, subject: &str) -> Result<(Vec<Event>, String)> {
        let token = self.token_for(subject).await?;
        // Take the changes token first, so edits during the crawl are replayed.
        let start = self.start_token(&token).await?;
        let mut events = Vec::new();
        let mut page: Option<String> = None;
        loop {
            let mut q = vec![
                ("q", "trashed = false".to_string()),
                ("pageSize", "200".to_string()),
                ("fields", format!("nextPageToken,files({FILE_FIELDS})")),
                ("supportsAllDrives", "true".to_string()),
                ("includeItemsFromAllDrives", "true".to_string()),
                ("corpora", "allDrives".to_string()),
            ];
            if let Some(p) = &page {
                q.push(("pageToken", p.clone()));
            }
            let list: FileList =
                get_json(&self.http, &self.url("/drive/v3/files"), &token, &q).await?;
            for f in &list.files {
                if let Some(d) = self.document(subject, &token, f).await? {
                    events.push(Event::Upsert(d));
                }
            }
            match list.next_page_token {
                Some(p) if !p.is_empty() => page = Some(p),
                _ => break,
            }
        }
        Ok((events, start))
    }

    /// Whether any crawled user can still open a file.
    async fn visible_to_anyone(
        &self,
        file_id: &str,
        subjects: &[String],
    ) -> Result<Option<(String, String, DriveFile)>> {
        for s in subjects {
            let token = self.token_for(s).await?;
            let url = self.url(&format!("/drive/v3/files/{file_id}"));
            let q = [
                ("fields", FILE_FIELDS.to_string()),
                ("supportsAllDrives", "true".to_string()),
            ];
            if let Some(f) = get_json_opt::<DriveFile>(&self.http, &url, &token, &q).await?
                && !f.trashed
            {
                return Ok(Some((s.clone(), token, f)));
            }
        }
        Ok(None)
    }

    /// Changes since the user's last token.
    async fn changes(
        &self,
        subject: &str,
        from: &str,
        subjects: &[String],
    ) -> Result<(Vec<Event>, String)> {
        let token = self.token_for(subject).await?;
        let mut events = Vec::new();
        let mut page = from.to_string();
        loop {
            let q = vec![
                ("pageToken", page.clone()),
                ("pageSize", "200".to_string()),
                (
                    "fields",
                    format!(
                        "nextPageToken,newStartPageToken,changes(fileId,removed,file({FILE_FIELDS}))"
                    ),
                ),
                ("supportsAllDrives", "true".to_string()),
                ("includeItemsFromAllDrives", "true".to_string()),
            ];
            let list: ChangeList =
                get_json(&self.http, &self.url("/drive/v3/changes"), &token, &q).await?;
            for c in list.changes {
                match c.file {
                    Some(f) if !c.removed && !f.trashed => {
                        if let Some(d) = self.document(subject, &token, &f).await? {
                            events.push(Event::Upsert(d));
                        }
                    }
                    Some(f) if f.trashed => events.push(Event::Delete(c.file_id)),
                    _ => {
                        // This user lost access; someone else may still have it.
                        match self.visible_to_anyone(&c.file_id, subjects).await? {
                            Some((s, t, f)) => {
                                if let Some(d) = self.document(&s, &t, &f).await? {
                                    events.push(Event::Upsert(d));
                                }
                            }
                            None => events.push(Event::Delete(c.file_id)),
                        }
                    }
                }
            }
            if let Some(next) = list.new_start_page_token {
                return Ok((events, next));
            }
            match list.next_page_token {
                Some(p) if !p.is_empty() => page = p,
                _ => bail!("Drive changes ended without a new start token"),
            }
        }
    }
}

#[async_trait]
impl Connector for DriveConnector {
    async fn next_batch(&self, cursor: Option<&str>) -> Result<Batch> {
        let mut state: DriveCursor = cursor
            .and_then(|c| serde_json::from_str(c).ok())
            .unwrap_or_default();
        let subjects = self.subjects().await?;
        if state.pending.is_empty() {
            state.pending = subjects.clone();
            state.tokens.retain(|s, _| subjects.contains(s));
            if state.pending.is_empty() {
                return Ok(Batch {
                    events: Vec::new(),
                    cursor: Some(serde_json::to_string(&state)?),
                    more: false,
                });
            }
        }
        let subject = state.pending.remove(0);
        let (events, token) = match state.tokens.get(&subject).cloned() {
            Some(from) => self.changes(&subject, &from, &subjects).await?,
            None => self.crawl(&subject).await?,
        };
        state.tokens.insert(subject, token);
        let more = !state.pending.is_empty();
        Ok(Batch {
            events,
            cursor: Some(serde_json::to_string(&state)?),
            more,
        })
    }
}

// ---------------------------------------------------------------- Groups

#[derive(Deserialize)]
struct GroupsConfig {
    admin: String,
    #[serde(default = "default_customer")]
    customer: String,
    #[serde(default = "default_api")]
    api_base: String,
}

fn default_customer() -> String {
    "my_customer".into()
}

pub struct GroupsConnector {
    config: GroupsConfig,
    auth: GoogleAuth,
    http: reqwest::Client,
}

impl GroupsConnector {
    pub fn from_config(config: &serde_json::Value) -> Result<Self> {
        let parsed: GroupsConfig =
            serde_json::from_value(config.clone()).context("google_groups source config")?;
        let auth = GoogleAuth::from_config(config)?;
        if !auth.impersonates() {
            bail!("google_groups needs a service_account with domain-wide delegation");
        }
        Ok(GroupsConnector {
            config: parsed,
            auth,
            http: client()?,
        })
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.config.api_base.trim_end_matches('/'), path)
    }
}

#[async_trait]
impl Connector for GroupsConnector {
    async fn next_batch(&self, _cursor: Option<&str>) -> Result<Batch> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Groups {
            #[serde(default)]
            groups: Vec<Group>,
            #[serde(default)]
            next_page_token: Option<String>,
        }
        #[derive(Deserialize)]
        struct Group {
            email: String,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Members {
            #[serde(default)]
            members: Vec<Member>,
            #[serde(default)]
            next_page_token: Option<String>,
        }
        #[derive(Deserialize)]
        struct Member {
            #[serde(default)]
            email: Option<String>,
            #[serde(rename = "type", default)]
            kind: String,
            #[serde(default)]
            status: Option<String>,
        }

        let token = self.auth.token(&self.config.admin, &[GROUPS_SCOPE]).await?;
        let mut groups = Vec::new();
        let mut page: Option<String> = None;
        loop {
            let mut q = vec![
                ("customer", self.config.customer.clone()),
                ("maxResults", "200".to_string()),
            ];
            if let Some(p) = &page {
                q.push(("pageToken", p.clone()));
            }
            let r: Groups = get_json(
                &self.http,
                &self.url("/admin/directory/v1/groups"),
                &token,
                &q,
            )
            .await?;
            groups.extend(r.groups);
            match r.next_page_token {
                Some(p) if !p.is_empty() => page = Some(p),
                _ => break,
            }
        }
        let mut events = Vec::new();
        for g in groups {
            let mut members: HashSet<String> = HashSet::new();
            let mut page: Option<String> = None;
            loop {
                let mut q = vec![
                    ("maxResults", "200".to_string()),
                    ("includeDerivedMembership", "true".to_string()),
                ];
                if let Some(p) = &page {
                    q.push(("pageToken", p.clone()));
                }
                let url = self.url(&format!("/admin/directory/v1/groups/{}/members", g.email));
                let resp = get(&self.http, &url, &token, &q).await?;
                if !resp.status().is_success() {
                    return Err(anyhow!(
                        "listing members of {} returned {}",
                        g.email,
                        resp.status()
                    ));
                }
                let r: Members = resp.json().await?;
                for m in r.members {
                    if m.kind == "USER" && m.status.as_deref().is_none_or(|s| s == "ACTIVE") {
                        members.extend(m.email.map(|e| e.to_lowercase()));
                    }
                }
                match r.next_page_token {
                    Some(p) if !p.is_empty() => page = Some(p),
                    _ => break,
                }
            }
            let mut members: Vec<String> = members.into_iter().collect();
            members.sort();
            events.push(Event::Group {
                group: acl::group("google", &g.email.to_lowercase()),
                members,
            });
        }
        Ok(Batch {
            events,
            cursor: None,
            more: false,
        })
    }
}
