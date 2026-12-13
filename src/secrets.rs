//! Source credentials are stored as references, never as values.
//!
//! `env:NAME` reads the environment variable `NAME` when a sync runs, so a
//! self-hoster keeps tokens in their own secret manager. A literal value is
//! accepted for local trials only.

use anyhow::{Context, Result, bail};

pub fn resolve(reference: &str) -> Result<String> {
    if let Some(name) = reference.strip_prefix("env:") {
        let value = std::env::var(name)
            .with_context(|| format!("environment variable {name} is not set"))?;
        if value.is_empty() {
            bail!("environment variable {name} is empty");
        }
        return Ok(value);
    }
    if reference.is_empty() {
        bail!("empty secret reference");
    }
    Ok(reference.to_string())
}
