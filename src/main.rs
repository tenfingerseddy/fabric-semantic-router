use anyhow::Result;
use clap::{Parser, Subcommand};
use fabric_semantic_router::auth::AuthProvider;
use fabric_semantic_router::cache::shared_cache;
use fabric_semantic_router::engine::{RouterEngine, SingleQuerySpec};
use fabric_semantic_router::fabric::FabricClient;
use fabric_semantic_router::mcp::serve_stdio;

#[derive(Parser)]
#[command(
    name = "fabric-semantic-router",
    version,
    about = "Blazing-fast single-binary live MCP server across Microsoft Fabric Semantic Models."
)]
struct Cli {
    /// Optional workspace name or ID filter.
    #[arg(long, global = true)]
    workspace: Option<String>,

    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(Subcommand)]
enum Cmd {
    /// Sign in once with your Microsoft work account (zero Azure app registration).
    Login {
        #[arg(long, default_value = "organizations")]
        tenant: String,
    },
    /// Discover live workspaces, Semantic Models, measures, shared keys, and KPI conflicts.
    Discover {
        query: Option<String>,
        #[arg(long)]
        refresh: bool,
    },
    /// Peek at real distinct values in a live column before querying.
    Peek {
        model: String,
        table: String,
        column: String,
        #[arg(long)]
        search: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Run a read-only DAX query or structured measure slice live.
    Query {
        model: String,
        #[arg(long)]
        dax: Option<String>,
        #[arg(long = "measure")]
        measures: Vec<String>,
        #[arg(long = "group-by")]
        group_by: Vec<String>,
        #[arg(long)]
        top: Option<usize>,
    },
    /// Explain what drove a measure or why a cell is blank.
    Explain {
        model: String,
        measure: String,
        #[arg(long = "by")]
        decompose_by: Option<String>,
        #[arg(long, default_value_t = 5)]
        top_k: usize,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let http = FabricClient::build_http_client()?;
    let auth = AuthProvider::new(http.clone());

    if let Some(Cmd::Login { tenant }) = &cli.cmd {
        return auth.device_code_login(tenant).await;
    }

    let fabric = FabricClient::new(http, auth);
    let cache = shared_cache(None)?;
    let engine = RouterEngine::new(fabric, cache, cli.workspace.clone());

    match cli.cmd {
        None => serve_stdio(engine).await,
        Some(Cmd::Discover { query, refresh }) => {
            let out = engine
                .discover(query.as_deref(), cli.workspace.as_deref(), refresh)
                .await?;
            println!("{}", serde_json::to_string_pretty(&out)?);
            Ok(())
        }
        Some(Cmd::Peek {
            model,
            table,
            column,
            search,
            limit,
        }) => {
            let out = engine
                .peek(&model, &table, &column, search.as_deref(), limit)
                .await?;
            println!("{}", serde_json::to_string_pretty(&out)?);
            Ok(())
        }
        Some(Cmd::Query {
            model,
            dax,
            measures,
            group_by,
            top,
        }) => {
            let spec = SingleQuerySpec {
                model,
                dax,
                measures,
                group_by,
                top,
                ..Default::default()
            };
            let out = engine.query_batch(vec![spec]).await?;
            println!("{}", serde_json::to_string_pretty(&out)?);
            Ok(())
        }
        Some(Cmd::Explain {
            model,
            measure,
            decompose_by,
            top_k,
        }) => {
            let out = engine
                .explain(&model, &measure, vec![], vec![], decompose_by.as_deref(), top_k)
                .await?;
            println!("{}", serde_json::to_string_pretty(&out)?);
            Ok(())
        }
        Some(Cmd::Login { .. }) => unreachable!(),
    }
}
