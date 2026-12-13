//! Shared HTTP helpers for connectors: JSON GETs with retries, honouring
//! `Retry-After` on 429 and backing off on server errors.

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

/// GET `url` with `query`, retrying rate limits and server errors.
pub async fn get_json<T: DeserializeOwned>(
    client: &reqwest::Client,
    url: &str,
    bearer: &str,
    query: &[(&str, String)],
) -> Result<T> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        let resp = client
            .get(url)
            .bearer_auth(bearer)
            .query(query)
            .send()
            .await;
        let resp = match resp {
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
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!(
                "GET {url} returned {status}: {}",
                crate::util::truncate_bytes(&body, 300)
            );
        }
        return resp
            .json::<T>()
            .await
            .with_context(|| format!("decode {url}"));
    }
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
