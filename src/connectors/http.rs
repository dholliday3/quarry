//! Shared HTTP helpers for connectors: GETs with retries, honouring
//! `Retry-After` on 429 and backing off on server errors and transport
//! failures.

use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;
use std::time::Duration;

pub const MAX_ATTEMPTS: u32 = 5;

pub fn client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .user_agent(concat!("quarry/", env!("CARGO_PKG_VERSION")))
        .build()?)
}

/// GET with retries. Returns the final response, which may be any status
/// other than 429 or 5xx (those are retried until attempts run out).
pub async fn get(
    client: &reqwest::Client,
    url: &str,
    bearer: &str,
    query: &[(&str, String)],
) -> Result<reqwest::Response> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        let resp = match client
            .get(url)
            .bearer_auth(bearer)
            .query(query)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) if attempt < MAX_ATTEMPTS => {
                tracing::debug!(error = %e, url, "request failed; retrying");
                tokio::time::sleep(backoff(attempt)).await;
                continue;
            }
            Err(e) => return Err(e).with_context(|| format!("GET {url}")),
        };
        let status = resp.status();
        if status.as_u16() == 429 && attempt < MAX_ATTEMPTS {
            let wait = retry_after(&resp).unwrap_or_else(|| backoff(attempt));
            tracing::info!(url, wait_secs = wait.as_secs(), "rate limited; waiting");
            tokio::time::sleep(wait).await;
            continue;
        }
        if status.is_server_error() && attempt < MAX_ATTEMPTS {
            tokio::time::sleep(backoff(attempt)).await;
            continue;
        }
        return Ok(resp);
    }
}

async fn ensure_ok(url: &str, resp: reqwest::Response) -> Result<reqwest::Response> {
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        bail!(
            "GET {url} returned {status}: {}",
            crate::util::truncate_bytes(&body, 300)
        );
    }
    Ok(resp)
}

/// GET `url` and decode JSON, failing on any non-success status.
pub async fn get_json<T: DeserializeOwned>(
    client: &reqwest::Client,
    url: &str,
    bearer: &str,
    query: &[(&str, String)],
) -> Result<T> {
    let resp = ensure_ok(url, get(client, url, bearer, query).await?).await?;
    resp.json::<T>()
        .await
        .with_context(|| format!("decode {url}"))
}

/// Like [`get_json`], but `Ok(None)` for 403 and 404.
pub async fn get_json_opt<T: DeserializeOwned>(
    client: &reqwest::Client,
    url: &str,
    bearer: &str,
    query: &[(&str, String)],
) -> Result<Option<T>> {
    let resp = get(client, url, bearer, query).await?;
    if matches!(resp.status().as_u16(), 403 | 404) {
        return Ok(None);
    }
    let resp = ensure_ok(url, resp).await?;
    Ok(Some(
        resp.json::<T>()
            .await
            .with_context(|| format!("decode {url}"))?,
    ))
}

/// GET raw bytes, failing on any non-success status.
pub async fn get_bytes(
    client: &reqwest::Client,
    url: &str,
    bearer: &str,
    query: &[(&str, String)],
) -> Result<Vec<u8>> {
    let resp = ensure_ok(url, get(client, url, bearer, query).await?).await?;
    Ok(resp
        .bytes()
        .await
        .with_context(|| format!("read {url}"))?
        .to_vec())
}

pub fn retry_after(resp: &reqwest::Response) -> Option<Duration> {
    resp.headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(|s| Duration::from_secs(s.min(120)))
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_millis(250 * 2u64.pow(attempt.min(6)))
}
