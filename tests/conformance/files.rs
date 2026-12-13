//! The files connector: each document is a Markdown file in its own folder,
//! with a `.quarry-acl` beside it. A folder of files has no teams of its
//! own, so team members are set the way a deployment would without a
//! directory connector: as group memberships from outside.

use async_trait::async_trait;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use crate::common::TestServer;
use crate::model::*;
use crate::{Adapter, Synced};
use quarry::model::Source;

#[derive(Default)]
pub struct Files {
    dir: Option<tempfile::TempDir>,
    source: Option<Source>,
}

fn acl(audience: &Audience) -> String {
    match audience {
        Audience::Everyone => "public\n".into(),
        Audience::People(p) => p.iter().map(|e| format!("user:{e}\n")).collect(),
        Audience::Team(t) => format!("group:files:{t}\n"),
    }
}

/// Write `content` only when it differs, with a modification time from the
/// model's sequence so every change is newer than the last sync.
fn write(path: &Path, content: &str, seq: u64) {
    if std::fs::read_to_string(path).ok().as_deref() == Some(content) {
        return;
    }
    std::fs::write(path, content).unwrap();
    let base = SystemTime::now() - Duration::from_secs(86_400);
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(base + Duration::from_secs(seq * 10))
        .unwrap();
}

#[async_trait]
impl Adapter for Files {
    async fn setup(&mut self, server: &TestServer, _model: &Shared) {
        let dir = tempfile::tempdir().unwrap();
        let source = server
            .engine
            .store
            .create_source(
                &server.tenant,
                "files",
                "shared-drive",
                &serde_json::json!({ "path": dir.path() }),
            )
            .await
            .unwrap();
        self.dir = Some(dir);
        self.source = Some(source);
    }

    async fn sync(&mut self, server: &TestServer, model: &Shared) -> Synced {
        let root: PathBuf = self.dir.as_ref().unwrap().path().to_path_buf();
        let source = self.source.clone().unwrap();
        let teams = {
            let m = model.lock().unwrap();
            for d in m.docs.values() {
                let folder = root.join(&d.key);
                std::fs::create_dir_all(&folder).unwrap();
                write(&folder.join(".quarry-acl"), &acl(&d.audience), m.seq);
                write(
                    &folder.join(format!("{}.md", d.key)),
                    &format!("# {}\n\n{}\n", d.title, d.body),
                    m.seq,
                );
            }
            for entry in std::fs::read_dir(&root).unwrap() {
                let entry = entry.unwrap();
                let name = entry.file_name().to_string_lossy().to_string();
                if !m.docs.contains_key(&name) {
                    std::fs::remove_dir_all(entry.path()).unwrap();
                }
            }
            m.teams.clone()
        };
        {
            for (team, members) in &teams {
                server
                    .engine
                    .store
                    .replace_group_members(
                        &server.tenant,
                        &format!("group:files:{team}"),
                        members,
                        "directory",
                    )
                    .await
                    .unwrap();
            }
        }
        quarry::sync::sync_source(&server.engine, &source)
            .await
            .unwrap()
            .into()
    }
}
