use anyhow::{Context, Result, anyhow};
use clap::{Parser, Subcommand};
use std::sync::Arc;

use quarry::config::Config;
use quarry::model::TokenKind;
use quarry::search::SearchRequest;
use quarry::{Engine, api, sync};

/// Quarry: a permission-aware knowledge layer for agents, in one binary.
///
/// Settings come from QUARRY_* environment variables: QUARRY_DATA (data
/// folder, default ./data), QUARRY_ADDR (default 127.0.0.1:7700),
/// QUARRY_SYNC_INTERVAL_SECS (default 900), QUARRY_EMBEDDINGS_URL,
/// QUARRY_EMBEDDINGS_MODEL and QUARRY_EMBEDDINGS_KEY.
#[derive(Parser)]
#[command(name = "quarry", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Serve the HTTP API, MCP and httpMemory, and sync sources on a schedule.
    Serve {
        #[arg(long)]
        addr: Option<String>,
    },
    /// Create a workspace and print its first admin token.
    TenantCreate { name: String },
    /// Create an API token.
    TokenCreate {
        #[arg(long)]
        tenant: String,
        /// admin, service or user.
        #[arg(long, default_value = "service")]
        kind: String,
        /// The person a user token is bound to.
        #[arg(long)]
        principal: Option<String>,
        #[arg(long)]
        label: Option<String>,
    },
    /// Connect a source: files, slack or push.
    SourceAdd {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        kind: String,
        #[arg(long)]
        name: String,
        /// JSON config, such as '{"path":"./docs"}' or '{"token":"env:SLACK_BOT_TOKEN"}'.
        #[arg(long, default_value = "{}")]
        config: String,
    },
    /// Sync one source now and print what changed.
    Sync {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        source: String,
    },
    /// Search as a person (or as nobody, which sees workspace-wide documents).
    Search {
        #[arg(long)]
        tenant: String,
        #[arg(long = "as")]
        as_email: Option<String>,
        #[arg(long, default_value_t = 5)]
        limit: usize,
        query: String,
    },
}

async fn tenant_id(engine: &Engine, id_or_name: &str) -> Result<String> {
    Ok(engine
        .store
        .find_tenant(id_or_name)
        .await?
        .ok_or_else(|| anyhow!("no workspace {id_or_name}"))?
        .id)
}

/// Create the first workspace and its admin token on an empty store. When
/// several processes start at once, one creates it and the rest find it.
async fn first_start(engine: &Engine, admin_token: Option<&str>) -> Result<()> {
    if !engine.store.list_tenants().await?.is_empty() {
        return Ok(());
    }
    let t = match engine.store.create_tenant("default").await {
        Ok(t) => t,
        Err(_) if engine.store.find_tenant("default").await?.is_some() => return Ok(()),
        Err(e) => return Err(e),
    };
    match admin_token {
        Some(token) => {
            engine
                .store
                .import_token(
                    &t.id,
                    token,
                    TokenKind::Admin,
                    None,
                    Some("QUARRY_ADMIN_TOKEN"),
                )
                .await?;
            println!("Created workspace \"default\" with the admin token from QUARRY_ADMIN_TOKEN.");
        }
        None => {
            let token = engine
                .store
                .create_token(&t.id, TokenKind::Admin, None, Some("first start"))
                .await?;
            println!("Created workspace \"default\". Admin token (shown once): {token}");
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("QUARRY_LOG")
                .unwrap_or_else(|_| "quarry=info".into()),
        )
        // Logs go to stderr, so a command's output (a token, a report) can be piped.
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    let mut config = Config::from_env();
    if let Command::Serve { addr: Some(a) } = &cli.command {
        config.addr = a.clone();
    }
    let engine = Engine::open(&config).await?;

    match cli.command {
        Command::Serve { .. } => {
            first_start(&engine, config.admin_token.as_deref()).await?;
            tokio::spawn(sync::scheduler(Arc::clone(&engine)));
            api::serve(engine, &config.addr).await?;
        }
        Command::TenantCreate { name } => {
            let t = engine.store.create_tenant(&name).await?;
            let token = engine
                .store
                .create_token(&t.id, TokenKind::Admin, None, Some("created with tenant"))
                .await?;
            println!(
                "workspace: {} ({})\nadmin token (shown once): {token}",
                t.name, t.id
            );
        }
        Command::TokenCreate {
            tenant,
            kind,
            principal,
            label,
        } => {
            let tid = tenant_id(&engine, &tenant).await?;
            let token = engine
                .store
                .create_token(
                    &tid,
                    TokenKind::parse(&kind)?,
                    principal.as_deref(),
                    label.as_deref(),
                )
                .await?;
            println!("{token}");
        }
        Command::SourceAdd {
            tenant,
            kind,
            name,
            config,
        } => {
            let tid = tenant_id(&engine, &tenant).await?;
            let config: serde_json::Value =
                serde_json::from_str(&config).context("--config must be JSON")?;
            let s = engine
                .store
                .create_source(&tid, &kind, &name, &config)
                .await?;
            quarry::connectors::build(&s)?;
            println!("source: {} ({})", s.name, s.id);
        }
        Command::Sync { tenant, source } => {
            let tid = tenant_id(&engine, &tenant).await?;
            let s = engine
                .store
                .get_source(&tid, &source)
                .await?
                .ok_or_else(|| anyhow!("no source {source}"))?;
            let report = sync::sync_source(&engine, &s).await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Command::Search {
            tenant,
            as_email,
            limit,
            query,
        } => {
            let tid = tenant_id(&engine, &tenant).await?;
            let principal = engine.principal(&tid, as_email.as_deref()).await?;
            let hits = engine
                .search(
                    &tid,
                    &principal,
                    &SearchRequest {
                        query,
                        limit: Some(limit),
                        ..Default::default()
                    },
                )
                .await?;
            for (i, h) in hits.iter().enumerate() {
                println!(
                    "{}. {} [{}]\n   {}\n   {}\n",
                    i + 1,
                    h.title,
                    h.source_name,
                    h.url.as_deref().unwrap_or(&h.document_id),
                    h.snippet.replace('\n', " ")
                );
            }
            if hits.is_empty() {
                println!("No results.");
            }
        }
    }
    Ok(())
}
