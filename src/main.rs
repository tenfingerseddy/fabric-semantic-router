use anyhow::{bail, Result};
use clap::{Parser, Subcommand};
use open_fabric_ontology::auth::AuthProvider;
use open_fabric_ontology::cache::shared_cache;
use open_fabric_ontology::engine::{RouterEngine, SingleQuerySpec};
use open_fabric_ontology::fabric::FabricClient;
use open_fabric_ontology::http::serve_http;
use open_fabric_ontology::mcp::serve_stdio;
use open_fabric_ontology::onelake::{
    load_ontology_from_source, publish_validated_ontology_file_with_options, OntologySource,
};
use open_fabric_ontology::ontology;
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "open-fabric-ontology",
    version,
    about = "Open portable OneLake ontology + blazing-fast single-binary live MCP server across Microsoft Fabric Semantic Models."
)]
struct Cli {
    /// Optional workspace name or ID filter.
    #[arg(long, global = true)]
    workspace: Option<String>,

    /// Optional Virtual Ontology source: local JSON path, OneLake URI
    /// (`onelake://<Workspace>/<Lakehouse>.Lakehouse/Files/ontology/v1`), or `https://...` URL.
    #[arg(long, global = true)]
    ontology: Option<String>,

    /// Optional local HTTP JSON sidecar address (e.g. 127.0.0.1:8787) instead of stdio MCP.
    #[arg(long, global = true)]
    http: Option<String>,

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
        /// Write auto-drafted ontology.v1.json and gaps.v1.json into this local directory.
        #[arg(long = "draft-ontology")]
        draft_ontology: Option<PathBuf>,
        /// Draft (preserving certified items) and atomically publish to a shared OneLake folder
        /// (`onelake://<Workspace>/<Lakehouse>.Lakehouse/Files/ontology/v1`).
        #[arg(long = "publish-ontology")]
        publish_ontology: Option<String>,
    },
    /// Export the Virtual Ontology or a model Vector Spotlight index (stateless, zero raw rows).
    Export {
        /// Target format: ossie (Apache Ossie YAML) or spotlight (open-fabric-ontology.spotlight.v1 JSON).
        #[arg(long, default_value = "ossie")]
        format: String,
        /// Model name (required when --format spotlight).
        #[arg(long)]
        model: Option<String>,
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
    /// Atomically roll back a shared OneLake Virtual Ontology (`Files/ontology/v1/`) to its previous or named snapshot.
    Rollback {
        /// OneLake base URI (e.g. `onelake://<Workspace>/<Lakehouse>.Lakehouse/Files/ontology/v1`).
        target: String,
        /// Optional snapshot version to restore (defaults to `current.json`'s `previousVersion`).
        #[arg(long = "to-version")]
        to_version: Option<String>,
    },
    /// Validate an Open Fabric Ontology JSON file, OneLake store, or HTTPS URL (CI gate; exits non-zero on errors).
    Validate {
        /// Local JSON path, `onelake://...`, or `https://...` URL.
        source: String,
    },
    /// Diff two Open Fabric Ontology versions (local, OneLake, or HTTPS) and flag breaking changes to certified items.
    Diff {
        /// Baseline ontology (local JSON path, `onelake://...`, or `https://...`).
        old: String,
        /// Candidate ontology (local JSON path, `onelake://...`, or `https://...`).
        new: String,
        /// Exit non-zero if any breaking change to a certified model, concept, metric, or link is detected.
        #[arg(long)]
        fail_on_breaking: bool,
    },
    /// Terraform-style change plan between two ontology versions: blast radius, risk score (0-100),
    /// locked certified ID checks, and a verifiable SHA-256 plan receipt (CI gate).
    Plan {
        /// Baseline ontology (local JSON path, `onelake://...`, or `https://...`).
        old: String,
        /// Candidate ontology (local JSON path, `onelake://...`, or `https://...`).
        new: String,
        /// Exit non-zero if any breaking change or locked ID violation is detected.
        #[arg(long)]
        fail_on_breaking: bool,
        /// Optional maximum allowed risk score (0-100); exits non-zero if exceeded.
        #[arg(long)]
        max_risk: Option<usize>,
    },
    /// Validate a reviewed local ontology JSON file and atomically publish it to a shared OneLake store (GitOps CI).
    Publish {
        /// Local reviewed `ontology.v1.json` file path.
        file: PathBuf,
        /// Target OneLake base URI (e.g. `onelake://<Workspace>/<Lakehouse>.Lakehouse/Files/ontology/v1`).
        target: String,
        /// Explicitly allow modifying or removing items marked `locked: true` in the live OneLake ontology.
        #[arg(long)]
        force_locked: bool,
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
    if let Some(Cmd::Validate { source }) = &cli.cmd {
        let src = OntologySource::parse(source)?;
        let ont = load_ontology_from_source(&http, &auth, &src).await?;
        let report = ontology::validate_ontology(&ont);
        println!("{}", serde_json::to_string_pretty(&report)?);
        if !report.ok {
            bail!("Ontology validation failed with {} error(s)", report.errors.len());
        }
        return Ok(());
    }
    if let Some(Cmd::Publish {
        file,
        target,
        force_locked,
    }) = &cli.cmd
    {
        let receipt = publish_validated_ontology_file_with_options(
            &http,
            &auth,
            file,
            target,
            "open-fabric-ontology-ci",
            *force_locked,
        )
        .await?;
        println!("{}", serde_json::to_string_pretty(&receipt)?);
        return Ok(());
    }
    if let Some(Cmd::Plan {
        old,
        new,
        fail_on_breaking,
        max_risk,
    }) = &cli.cmd
    {
        let old_src = OntologySource::parse(old)?;
        let new_src = OntologySource::parse(new)?;
        let old_ont = load_ontology_from_source(&http, &auth, &old_src).await?;
        let new_ont = load_ontology_from_source(&http, &auth, &new_src).await?;
        let plan = ontology::plan_ontology_change(&old_ont, &new_ont);
        println!("{}", serde_json::to_string_pretty(&plan)?);
        let safe = plan["safe_to_apply"].as_bool().unwrap_or(false);
        if *fail_on_breaking && !safe {
            bail!(
                "Ontology plan blocked: {} breaking change(s), {} locked violation(s)",
                plan["summary"]["breaking_count"].as_u64().unwrap_or(0),
                plan["summary"]["locked_violation_count"].as_u64().unwrap_or(0)
            );
        }
        if let Some(cap) = max_risk {
            let score = plan["risk_score"].as_u64().unwrap_or(100) as usize;
            if score > *cap {
                bail!("Ontology plan risk_score {score} exceeds --max-risk {cap}");
            }
        }
        return Ok(());
    }
    if let Some(Cmd::Diff {
        old,
        new,
        fail_on_breaking,
    }) = &cli.cmd
    {
        let old_src = OntologySource::parse(old)?;
        let new_src = OntologySource::parse(new)?;
        let old_ont = load_ontology_from_source(&http, &auth, &old_src).await?;
        let new_ont = load_ontology_from_source(&http, &auth, &new_src).await?;
        let report = ontology::diff_ontologies(&old_ont, &new_ont);
        println!("{}", serde_json::to_string_pretty(&report)?);
        if *fail_on_breaking && report["has_breaking_changes"].as_bool().unwrap_or(false) {
            bail!("Ontology diff detected breaking changes to certified definitions");
        }
        return Ok(());
    }

    let fabric = FabricClient::new(http, auth);
    let cache = shared_cache(None)?;
    let ont_source = cli
        .ontology
        .as_deref()
        .map(OntologySource::parse)
        .transpose()?;
    let engine = RouterEngine::new(fabric, cache, cli.workspace.clone())
        .with_ontology_source(ont_source);

    match cli.cmd {
        None => {
            if let Some(addr) = cli.http.as_deref() {
                serve_http(engine, addr).await
            } else {
                serve_stdio(engine).await
            }
        }
        Some(Cmd::Discover {
            query,
            refresh,
            draft_ontology,
            publish_ontology,
        }) => {
            if let Some(target) = publish_ontology {
                let receipt = engine.publish_ontology(&target, refresh).await?;
                println!("{}", serde_json::to_string_pretty(&receipt)?);
                return Ok(());
            }
            if let Some(out_dir) = draft_ontology {
                std::fs::create_dir_all(&out_dir)?;
                let drafted = engine.draft_ontology(refresh).await?;
                let ont_path = out_dir.join("ontology.v1.json");
                let gaps_path = out_dir.join("gaps.v1.json");
                std::fs::write(&ont_path, serde_json::to_string_pretty(&drafted["ontology"])?)?;
                std::fs::write(&gaps_path, serde_json::to_string_pretty(&drafted["gaps"])?)?;
                let summary = serde_json::json!({
                    "ontology_path": ont_path,
                    "gaps_path": gaps_path,
                    "models": drafted["ontology"]["models"].as_array().map(|a| a.len()).unwrap_or(0),
                    "concepts": drafted["ontology"]["concepts"].as_array().map(|a| a.len()).unwrap_or(0),
                    "metrics": drafted["ontology"]["metrics"].as_array().map(|a| a.len()).unwrap_or(0),
                    "links": drafted["ontology"]["links"].as_array().map(|a| a.len()).unwrap_or(0),
                    "gaps": drafted["gaps"]["gaps"].as_array().map(|a| a.len()).unwrap_or(0),
                    "elapsed_ms": drafted["elapsed_ms"],
                });
                println!("{}", serde_json::to_string_pretty(&summary)?);
                return Ok(());
            }
            let out = engine
                .discover(query.as_deref(), cli.workspace.as_deref(), refresh)
                .await?;
            println!("{}", serde_json::to_string_pretty(&out)?);
            Ok(())
        }
        Some(Cmd::Export { format, model, refresh }) => {
            if format.eq_ignore_ascii_case("spotlight") {
                let m = model.ok_or_else(|| anyhow::anyhow!("--model <NAME> is required for --format spotlight"))?;
                if refresh {
                    let _ = engine.ensure_catalog(true, cli.workspace.as_deref()).await?;
                }
                let out = engine.export_spotlight(&m).await?;
                println!("{}", serde_json::to_string(&out)?);
                return Ok(());
            }
            if !format.eq_ignore_ascii_case("ossie") {
                bail!("Unsupported export format '{format}'. Supported formats: ossie, spotlight");
            }
            let ont = engine.current_ontology(refresh).await?;
            print!("{}", ontology::export_ossie_yaml(&ont));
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
        Some(Cmd::Rollback { target, to_version }) => {
            let receipt = engine
                .rollback_ontology(&target, to_version.as_deref())
                .await?;
            println!("{}", serde_json::to_string_pretty(&receipt)?);
            Ok(())
        }
        Some(Cmd::Login { .. })
        | Some(Cmd::Validate { .. })
        | Some(Cmd::Diff { .. })
        | Some(Cmd::Plan { .. })
        | Some(Cmd::Publish { .. }) => unreachable!(),
    }
}
