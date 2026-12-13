//! Postgres connections, shared by the Postgres store and search index.

use anyhow::{Context, Result};
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use std::sync::Arc;
use tokio_postgres::config::SslMode;

/// A connection pool for `url`. TLS is used unless the URL says
/// `sslmode=disable`; server certificates are checked against the Mozilla
/// root store. Extra settings ride in the URL, such as
/// `options=-c%20search_path%3Dquarry,public` for a schema of its own.
pub fn connect(url: &str, max_connections: usize) -> Result<Pool> {
    let config: tokio_postgres::Config = url.parse().context("QUARRY_DATABASE_URL")?;
    let mgr_config = ManagerConfig {
        recycling_method: RecyclingMethod::Fast,
    };
    let manager = if config.get_ssl_mode() == SslMode::Disable {
        Manager::from_config(config, tokio_postgres::NoTls, mgr_config)
    } else {
        let roots = rustls::RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
        Manager::from_config(
            config,
            tokio_postgres_rustls::MakeRustlsConnect::new(tls),
            mgr_config,
        )
    };
    Ok(Pool::builder(manager).max_size(max_connections).build()?)
}

/// Run `ddl` once at a time across every process sharing the database.
pub async fn migrate(pool: &Pool, lock_key: i64, ddl: &str) -> Result<()> {
    let mut client = pool.get().await.context("connect to Postgres")?;
    let tx = client.transaction().await?;
    tx.execute("SELECT pg_advisory_xact_lock($1)", &[&lock_key])
        .await?;
    tx.batch_execute(ddl).await?;
    tx.commit().await?;
    Ok(())
}
