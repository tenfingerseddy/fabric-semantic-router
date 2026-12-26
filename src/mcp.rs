//! Spec-compliant JSON-RPC 2.0 stdio MCP server exposing 7 read-only tools:
//! `discover`, `peek`, `query`, `explain`, `ontology_search`, `ontology_resolve`, `ontology_lineage`.

use crate::dax::FilterSpec;
use crate::engine::{RouterEngine, SingleQuerySpec};
use anyhow::Result;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

pub const LATEST_PROTOCOL_VERSION: &str = "2025-06-18";
const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];

fn negotiate_protocol_version(requested: Option<&str>) -> &'static str {
    if let Some(req) = requested {
        for &v in SUPPORTED_PROTOCOL_VERSIONS {
            if v == req {
                return v;
            }
        }
    }
    LATEST_PROTOCOL_VERSION
}

fn readonly_annotations(title: &str, open_world: bool) -> Value {
    json!({
        "title": title,
        "readOnlyHint": true,
        "destructiveHint": false,
        "idempotentHint": true,
        "openWorldHint": open_world
    })
}

pub fn tool_definitions() -> Value {
    json!([
        {
            "name": "discover",
            "description": "Search live Fabric models, tables, columns, and measures (<2 ms). Use query to prune wide schemas.",
            "annotations": readonly_annotations("Discover Models", true),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string" },
                    "workspace": { "type": "string" },
                    "model": { "type": "string" },
                    "refresh": { "type": "boolean" }
                }
            }
        },
        {
            "name": "peek",
            "description": "List real distinct values of a column (server-side search on high-cardinality columns).",
            "annotations": readonly_annotations("Peek Values", true),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "model": { "type": "string" },
                    "table": { "type": "string" },
                    "column": { "type": "string" },
                    "search": { "type": "string" },
                    "limit": { "type": "integer" }
                },
                "required": ["model", "table", "column"]
            }
        },
        {
            "name": "query",
            "description": "Run 1-12 parallel read-only queries (structured or EVALUATE DAX). Omit model on structured queries to auto-route certified KPIs/synonyms directly; returns rows, owning model, and additive row totals.",
            "annotations": readonly_annotations("Query Models", true),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "model": { "type": "string" },
                    "dax": { "type": "string" },
                    "measures": { "type": "array", "items": { "type": "string" } },
                    "group_by": { "type": "array", "items": { "type": "string" } },
                    "filters": { "type": "array", "items": { "type": "object" }, "description": "ops: is, is_not, from, after, up_to, before, between, contains, not_contains, starts_with, ends_with, is_blank, is_not_blank" },
                    "cross_model_filter": { "type": "object" },
                    "top": { "type": "integer" },
                    "sort_by": { "type": "string" },
                    "descending": { "type": "boolean" },
                    "max_rows": { "type": "integer" },
                    "queries": { "type": "array", "items": { "type": "object" } }
                }
            }
        },
        {
            "name": "explain",
            "description": "1-shot top drivers (+other_dimensions), YoY variance (compare_filters), or blank root-cause (+valid_values). Omit model to auto-route certified KPIs/synonyms.",
            "annotations": readonly_annotations("Explain Metric", true),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "model": { "type": "string" },
                    "measure": { "type": "string" },
                    "filters": { "type": "array", "items": { "type": "object" } },
                    "compare_filters": { "type": "array", "items": { "type": "object" } },
                    "decompose_by": { "type": "string" },
                    "top_k": { "type": "integer" }
                },
                "required": ["measure"]
            }
        },
        {
            "name": "ontology_search",
            "description": "Search Virtual Ontology models, concepts, metrics, links, and synonyms (<2 ms).",
            "annotations": readonly_annotations("Search Ontology", false),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string" },
                    "kind": { "type": "string", "enum": ["model", "concept", "metric", "link"] },
                    "limit": { "type": "integer" }
                }
            }
        },
        {
            "name": "ontology_resolve",
            "description": "Resolve a business term or synonym to its certified metric/concept with owning modelName and modelStatus.",
            "annotations": readonly_annotations("Resolve Term", false),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "term": { "type": "string" },
                    "kind": { "type": "string", "enum": ["metric", "concept"] }
                },
                "required": ["term"]
            }
        },
        {
            "name": "ontology_lineage",
            "description": "Inspect provenance, bindings, safety, and links for an ontology metric or concept.",
            "annotations": readonly_annotations("Inspect Lineage", false),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id_or_name": { "type": "string" }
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
        "initialize" => {
            let negotiated = negotiate_protocol_version(params["protocolVersion"].as_str());
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": negotiated,
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": "open-fabric-ontology",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }
            })
        }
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
                            "text": serde_json::to_string(&payload).unwrap_or_default()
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
                .discover_filtered(
                    args["query"].as_str(),
                    args["workspace"].as_str(),
                    args["model"].as_str(),
                    args["refresh"].as_bool().unwrap_or(false),
                )
                .await
        }
        "peek" => {
            let model = args["model"].as_str().unwrap_or("");
            let table = args["table"].as_str().unwrap_or("");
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
            let model = args["model"].as_str().unwrap_or("");
            let measure = args["measure"]
                .as_str()
                .or_else(|| {
                    args.get("measures")
                        .and_then(|v| v.as_array())
                        .and_then(|a| a.first())
                        .and_then(|v| v.as_str())
                })
                .ok_or_else(|| anyhow::anyhow!("missing 'measure'"))?;
            let filters: Vec<FilterSpec> = args
                .get("filters")
                .or_else(|| args.get("filter"))
                .cloned()
                .map(crate::engine::parse_filters_value)
                .transpose()?
                .unwrap_or_default();
            let compare_filters: Vec<FilterSpec> = args
                .get("compare_filters")
                .cloned()
                .map(crate::engine::parse_filters_value)
                .transpose()?
                .unwrap_or_default();
            let top_k = args["top_k"].as_u64().unwrap_or(5) as usize;
            engine
                .explain(model, measure, filters, compare_filters, args["decompose_by"].as_str(), top_k)
                .await
        }
        "ontology_search" => {
            let q = args["query"].as_str().unwrap_or("");
            let limit = args["limit"].as_u64().unwrap_or(10) as usize;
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
