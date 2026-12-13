//! The source system every adapter serves: documents with an audience, and
//! teams. A step of the scenario changes this model; each adapter's fake (or
//! push script) shows the change in its own system's terms.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub const DOMAIN: &str = "acme.com";
pub const ALICE: &str = "alice@acme.com";
pub const BOB: &str = "bob@acme.com";
pub const CAROL: &str = "carol@acme.com";
pub const DAVE: &str = "dave@acme.com";
pub const PEOPLE: [&str; 4] = [ALICE, BOB, CAROL, DAVE];

/// Who may open a document, in the source system's own terms.
#[derive(Clone, Debug, PartialEq)]
pub enum Audience {
    /// Everyone in the workspace.
    Everyone,
    /// These people, named one by one.
    People(Vec<String>),
    /// The members of a team (a group, a channel, a mailing list).
    Team(String),
}

pub fn people(list: &[&str]) -> Audience {
    Audience::People(list.iter().map(|s| s.to_string()).collect())
}

#[derive(Clone, Debug)]
pub struct Doc {
    pub key: String,
    pub title: String,
    pub body: String,
    pub audience: Audience,
    /// Order of creation, for systems that key documents by time.
    pub created: u64,
    /// The model's sequence number at the last change.
    pub updated: u64,
}

#[derive(Default)]
pub struct Model {
    pub docs: BTreeMap<String, Doc>,
    pub teams: BTreeMap<String, Vec<String>>,
    /// Bumped on every change.
    pub seq: u64,
    /// (sequence, document key) for every change to a document, deletions included.
    pub log: Vec<(u64, String)>,
}

pub type Shared = Arc<Mutex<Model>>;

impl Model {
    fn tick(&mut self, key: Option<&str>) -> u64 {
        self.seq += 1;
        if let Some(k) = key {
            self.log.push((self.seq, k.to_string()));
        }
        self.seq
    }

    pub fn add(&mut self, key: &str, title: &str, body: &str, audience: Audience) {
        let seq = self.tick(Some(key));
        self.docs.insert(
            key.into(),
            Doc {
                key: key.into(),
                title: title.into(),
                body: body.into(),
                audience,
                created: seq,
                updated: seq,
            },
        );
    }

    pub fn edit(&mut self, key: &str, body: &str) {
        let seq = self.tick(Some(key));
        let d = self.docs.get_mut(key).expect("doc");
        d.body = body.into();
        d.updated = seq;
    }

    pub fn share(&mut self, key: &str, audience: Audience) {
        let seq = self.tick(Some(key));
        let d = self.docs.get_mut(key).expect("doc");
        d.audience = audience;
        d.updated = seq;
    }

    pub fn remove(&mut self, key: &str) {
        self.tick(Some(key));
        self.docs.remove(key).expect("doc");
    }

    pub fn set_team(&mut self, team: &str, members: &[&str]) {
        self.tick(None);
        self.teams
            .insert(team.into(), members.iter().map(|s| s.to_string()).collect());
    }

    pub fn team(&self, team: &str) -> Vec<String> {
        self.teams.get(team).cloned().unwrap_or_default()
    }

    /// The people who can open a document.
    pub fn audience_of(&self, audience: &Audience) -> Vec<String> {
        match audience {
            Audience::Everyone => PEOPLE.iter().map(|s| s.to_string()).collect(),
            Audience::People(p) => p.clone(),
            Audience::Team(t) => self.team(t),
        }
    }

    pub fn can_open(&self, doc: &Doc, person: &str) -> bool {
        self.audience_of(&doc.audience).iter().any(|p| p == person)
    }

    /// Documents changed after `seq`, with whether each still exists.
    pub fn changed_since(&self, seq: u64) -> Vec<String> {
        let mut keys: Vec<String> = Vec::new();
        for (s, k) in &self.log {
            if *s > seq && !keys.contains(k) {
                keys.push(k.clone());
            }
        }
        keys
    }
}
