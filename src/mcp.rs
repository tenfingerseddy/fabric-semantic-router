//! Spec-compliant JSON-RPC 2.0 stdio MCP server exposing 7 read-only tools:
//! `discover`, `peek`, `query`, `explain`, `ontology_search`, `ontology_resolve`, `ontology_lineage`.

use crate::dax::FilterSpec;
use crate::engine::{RouterEngine, SingleQuerySpec};
use anyhow::Result;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

pub fn tool_definitions() -> Value {
    json!([
        {
            "name": "discover",
            "description": "Search all live Microsoft Fabric workspaces and Semantic Models (<2 ms local SQLite FTS5). Returns models, measures (with auto-detected additive/ratio safety), auto-linked shared keys, parent chains, and cross-model KPI formula conflicts.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Optional search words (e.g. 'margin', 'cost', 'customer')." },
                    "workspace": { "type": "string", "description": "Optional workspace name or ID filter." },
                    "refresh": { "type": "boolean", "default": false, "description": "Set true to re-sync live metadata from Fabric." }
                }
            }
        },
        {
            "name": "peek",
            "description": "Inspect real distinct values, min/max, and nulls of a live column before querying so filters never guess spellings. Cached per user and model refresh.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "model": { "type": "string" },
                    "table": { "type": "string" },
                    "column": { "type": "string" },
                    "search": { "type": "string", "description": "Optional substring filter on real column values." },
                    "limit": { "type": "integer", "default": 50 }
                },
                "required": ["model", "table", "column"]
            }
        },
        {
            "name": "query",
            "description": "Run 1 or a parallel batch (queries: [...]) of safe, read-only queries across live Semantic Models over warm HTTP/2. Supports structured slices (measures, group_by, filters, top, sort_by) OR full read-only EVALUATE DAX. Enforces native VertiPaq RLS, blocks illegal ratio SUMs, checks active joins, dedupes in-flight calls, and caches per user+refresh.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "model": { "type": "string" },
                    "dax": { "type": "string", "description": "Optional raw read-only EVALUATE/DEFINE DAX query." },
                    "measures": { "type": "array", "items": { "type": "string" } },
                    "group_by": { "type": "array", "items": { "type": "string" } },
                    "filters": { "type": "array", "items": { "type": "object" } },
                    "cross_model_filter": {
                        "type": "object",
                        "description": "Optional cross-model key join or cyclic-safe multi-hop chain expansion (from_model, table, key_column, target_column, optional parent_column + start_id + max_hops) pushed via TREATAS."
                    },
                    "top": { "type": "integer" },
                    "sort_by": { "type": "string" },
                    "descending": { "type": "boolean", "default": true },
                    "max_rows": { "type": "integer", "default": 500 },
                    "queries": {
                        "type": "array",
                        "description": "Optional batch of up to 12 queries executed concurrently across models.",
                        "items": { "type": "object" }
                    }
                }
            }
        },
        {
            "name": "explain",
            "description": "Single-shot parallel root-cause explanation of a live measure: ranks top additive drivers (or period-over-period variance drivers when compare_filters is passed), refuses non-additive splits (by DAX, name, or sum-of-parts math), and diagnoses why a cell is blank.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "model": { "type": "string" },
                    "measure": { "type": "string" },
                    "filters": { "type": "array", "items": { "type": "object" }, "description": "Current period or slice filters (supports is, is_not, from, after, up_to, before, between, contains, starts_with, is_blank, is_not_blank)." },
                    "compare_filters": { "type": "array", "items": { "type": "object" }, "description": "Optional baseline period filters to compute period-over-period variance drivers in one parallel call." },
                    "decompose_by": { "type": "string", "description": "Optional specific 'Table'[Column] to break down by." },
                    "top_k": { "type": "integer", "default": 5 }
                },
                "required": ["model", "measure"]
            }
        },
        {
            "name": "ontology_search",
            "description": "Search the open Virtual Ontology (models, concepts, metrics, links) and synonyms in < 2 ms via local SQLite FTS5.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Business term, synonym, or concept to search." },
                    "kind": { "type": "string", "enum": ["model", "concept", "metric", "link"], "description": "Optional filter by ontology collection." },
                    "limit": { "type": "integer", "default": 20 }
                }
            }
        },
        {
            "name": "ontology_resolve",
            "description": "Deterministically resolve a business term or synonym to its canonical Virtual Ontology metric or concept, preferring certified items and flagging conflicts.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "term": { "type": "string", "description": "Business term or synonym to resolve." },
                    "kind": { "type": "string", "enum": ["metric", "concept"], "description": "Optional filter by metric or concept." }
                },
                "required": ["term"]
            }
        },
        {
            "name": "ontology_lineage",
            "description": "Inspect full provenance, model bindings, DAX/schema hashes, additivity safety, and verified cross-model links for any Virtual Ontology metric or concept.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id_or_name": { "type": "string", "description": "Ontology ID (e.g. 'metric.net_revenue') or display name." }
                },
                "required": ["id_or_name"]
            }
        }
    ])
}

pub async fn handle_rpc(engine: &RouterEngine, req: &Value) -> Option<Value> {
    let method = req["method"].as_str().unwrap_or("");
    let id = req.get("id").cloned();
    if method == "notifications/initialized" || id.is_none() {
        return None;
    }
    let id = id.unwrap();
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    let resp = match method {
        "initialize" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": { "tools": {} },
                "serverInfo": {
                    "name": "fabric-semantic-router",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }
        }),
        "ping" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "tools": tool_definitions() }
        }),
        "tools/call" => {
            let name = params["name"].as_str().unwrap_or("");
            let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            match dispatch_tool(engine, name, args).await {
                Ok(payload) => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "content": [{
                            "type": "text",
                            "text": serde_json::to_string_pretty(&payload).unwrap_or_default()
                        }]
                    }
                }),
                Err(e) => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32000, "message": e.to_string() }
                }),
            }
        }
        other => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": format!("Unknown method: {other}") }
        }),
    };
    Some(resp)
}

async fn dispatch_tool(engine: &RouterEngine, name: &str, args: Value) -> Result<Value> {
    match name {
        "discover" => {
            engine
                .discover(
                    args["query"].as_str(),
                    args["workspace"].as_str(),
                    args["refresh"].as_bool().unwrap_or(false),
                )
                .await
        }
        "peek" => {
            let model = args["model"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing 'model'"))?;
            let table = args["table"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing 'table'"))?;
            let column = args["column"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing 'column'"))?;
            let limit = args["limit"].as_u64().unwrap_or(50) as usize;
            engine
                .peek(model, table, column, args["search"].as_str(), limit)
                .await
        }
        "query" => {
            let specs: Vec<SingleQuerySpec> = if let Some(arr) = args.get("queries") {
                serde_json::from_value(arr.clone())?
            } else {
                vec![serde_json::from_value(args)?]
            };
            engine.query_batch(specs).await
        }
        "explain" => {
            let model = args["model"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing 'model'"))?;
            let measure = args["measure"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing 'measure'"))?;
            let filters: Vec<FilterSpec> = args
                .get("filters")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default();
            let compare_filters: Vec<FilterSpec> = args
                .get("compare_filters")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default();
            let top_k = args["top_k"].as_u64().unwrap_or(5) as usize;
            engine
                .explain(model, measure, filters, compare_filters, args["decompose_by"].as_str(), top_k)
                .await
        }
        "ontology_search" => {
            let q = args["query"].as_str().unwrap_or("");
            let limit = args["limit"].as_u64().unwrap_or(20) as usize;
            engine
                .ontology_search(q, args["kind"].as_str(), limit)
                .await
        }
        "ontology_resolve" => {
            let term = args["term"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing 'term'"))?;
            engine.ontology_resolve(term, args["kind"].as_str()).await
        }
        "ontology_lineage" => {
            let id_or_name = args["id_or_name"]
                .as_str()
                .or_else(|| args["name"].as_str())
                .ok_or_else(|| anyhow::anyhow!("missing 'id_or_name'"))?;
            engine.ontology_lineage(id_or_name).await
        }
        other => anyhow::bail!("Unknown tool: {other}"),
    }
}

pub async fn serve_stdio(engine: RouterEngine) -> Result<()> {
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut lines = BufReader::new(stdin).lines();
    while let Some(line) = lines.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                let err = json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("Parse error: {e}") }
                });
                stdout.write_all(err.to_string().as_bytes()).await?;
                stdout.write_all(b"\n").await?;
                stdout.flush().await?;
                continue;
            }
        };
        if let Some(resp) = handle_rpc(&engine, &req).await {
            stdout.write_all(resp.to_string().as_bytes()).await?;
            stdout.write_all(b"\n").await?;
            stdout.flush().await?;
        }
    }
    Ok(())
}
