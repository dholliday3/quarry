pub mod keyword;
pub mod vector;

/// What both indexes need to know about one passage.
#[derive(Clone, Debug)]
pub struct PassageEntry {
    pub chunk_id: i64,
    pub document_id: String,
    pub source_id: String,
    pub title: String,
    pub text: String,
    pub updated_at: Option<i64>,
    pub acl: Vec<String>,
}

/// Filters every search applies before ranking.
#[derive(Clone, Debug, Default)]
pub struct Filter {
    /// The caller's permission tokens. A passage is kept only if its ACL
    /// shares one. An empty set matches nothing.
    pub acl_tokens: Vec<String>,
    /// Only these sources, when set.
    pub sources: Option<Vec<String>>,
    /// Only documents updated at or after this Unix time.
    pub updated_after: Option<i64>,
}
