//! Permission tokens.
//!
//! A document's ACL is a list of tokens; a person is expanded to the tokens
//! they hold. A document is visible when the two sets share a token.
//!
//! - `public`: everyone in the workspace (tenant).
//! - `user:<email>`: one person.
//! - `domain:<example.com>`: everyone with a verified email at that domain.
//! - `group:<source>:<id>`: a group a source reports, such as a Slack channel.

use std::collections::HashSet;

pub const PUBLIC: &str = "public";

pub fn user(email: &str) -> String {
    format!("user:{}", email.trim().to_lowercase())
}

pub fn domain(domain: &str) -> String {
    format!("domain:{}", domain.trim().to_lowercase())
}

pub fn group(source: &str, id: &str) -> String {
    format!("group:{source}:{id}")
}

/// Normalise an ACL list: trim, lowercase the email part of `user:` and
/// `domain:` tokens, drop empties and duplicates, keep order.
pub fn normalize(tokens: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for t in tokens {
        let t = t.trim();
        if t.is_empty() {
            continue;
        }
        let t = if let Some(rest) = t.strip_prefix("user:") {
            user(rest)
        } else if let Some(rest) = t.strip_prefix("domain:") {
            domain(rest)
        } else {
            t.to_string()
        };
        if seen.insert(t.clone()) {
            out.push(t);
        }
    }
    out
}

/// Who a request acts for, already expanded to the tokens they hold.
#[derive(Clone, Debug, Default)]
pub struct Principal {
    pub email: Option<String>,
    pub tokens: HashSet<String>,
}

impl Principal {
    /// Someone the service cannot identify: sees only workspace-wide documents.
    pub fn anonymous() -> Self {
        Principal {
            email: None,
            tokens: HashSet::from([PUBLIC.to_string()]),
        }
    }

    /// The base tokens for an email, before group memberships are added.
    pub fn for_email(email: &str) -> Self {
        let email = email.trim().to_lowercase();
        let mut tokens = HashSet::from([PUBLIC.to_string(), user(&email)]);
        if let Some((_, d)) = email.rsplit_once('@') {
            tokens.insert(domain(d));
        }
        Principal {
            email: Some(email),
            tokens,
        }
    }

    pub fn can_see(&self, acl: &[String]) -> bool {
        acl.iter().any(|t| self.tokens.contains(t))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn email_expands_to_user_and_domain() {
        let p = Principal::for_email(" Alice@Example.com ");
        assert!(p.tokens.contains("user:alice@example.com"));
        assert!(p.tokens.contains("domain:example.com"));
        assert!(p.tokens.contains("public"));
    }

    #[test]
    fn visibility_needs_a_shared_token() {
        let p = Principal::for_email("bob@example.com");
        assert!(!p.can_see(&["user:alice@example.com".into()]));
        assert!(p.can_see(&["domain:example.com".into()]));
        assert!(!Principal::anonymous().can_see(&["group:slack:C1".into()]));
    }

    #[test]
    fn normalize_dedupes_and_lowercases() {
        let acl = normalize(&[
            "user:A@X.com".into(),
            "user:a@x.com".into(),
            " ".into(),
            "group:slack:C1".into(),
        ]);
        assert_eq!(acl, vec!["user:a@x.com", "group:slack:C1"]);
    }
}
