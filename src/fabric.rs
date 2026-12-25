//! Warm HTTP/2 Microsoft Fabric & Power BI REST client.
//! Uses parallel `INFO.VIEW.*` DMV queries so even Read-only business users can discover live models.

use crate::auth::{AuthProvider, FABRIC_RESOURCE, PBI_RESOURCE};
use anyhow::{anyhow, bail, Context, Result};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::time::Duration;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Workspace {
    pub id: String,
    pub display_name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SemanticModelRef {
    pub id: String,
    pub display_name: String,
    pub workspace_id: String,
    pub workspace_name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TableMeta {
    pub name: String,
    pub description: String,
    pub is_hidden: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ColumnMeta {
    pub table: String,
    pub name: String,
    pub data_type: String,
    pub description: String,
    pub is_hidden: bool,
    pub is_key: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MeasureMeta {
    pub table: String,
    pub name: String,
    pub expression: String,
    pub format_string: String,
    pub description: String,
    pub display_folder: String,
    pub is_hidden: bool,
    pub additive: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RelationshipMeta {
    pub from_table: String,
    pub from_column: String,
    pub to_table: String,
    pub to_column: String,
    pub is_active: bool,
    pub cross_filtering: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelSchema {
    pub workspace_id: String,
    pub workspace_name: String,
    pub model_id: String,
    pub model_name: String,
    pub refresh_gen: String,
    pub tables: Vec<TableMeta>,
    pub columns: Vec<ColumnMeta>,
    pub measures: Vec<MeasureMeta>,
    pub relationships: Vec<RelationshipMeta>,
}

#[derive(Clone)]
pub struct FabricClient {
    http: Client,
    auth: AuthProvider,
    fabric_base: String,
    pbi_base: String,
}

impl FabricClient {
    pub fn build_http_client() -> Result<Client> {
        Ok(Client::builder()
            .http2_adaptive_window(true)
            .pool_max_idle_per_host(16)
            .tcp_nodelay(true)
            .timeout(Duration::from_secs(45))
            .build()?)
    }

    pub fn new(http: Client, auth: AuthProvider) -> Self {
        let fabric_base = std::env::var("FABRIC_API_BASE")
            .unwrap_or_else(|_| "https://api.fabric.microsoft.com/v1".to_string());
        let pbi_base = std::env::var("PBI_API_BASE")
            .unwrap_or_else(|_| "https://api.powerbi.com/v1.0/myorg".to_string());
        Self {
            http,
            auth,
            fabric_base: fabric_base.trim_end_matches('/').to_string(),
            pbi_base: pbi_base.trim_end_matches('/').to_string(),
        }
    }

    pub fn with_bases(http: Client, auth: AuthProvider, fabric_base: &str, pbi_base: &str) -> Self {
        Self {
            http,
            auth,
            fabric_base: fabric_base.trim_end_matches('/').to_string(),
            pbi_base: pbi_base.trim_end_matches('/').to_string(),
        }
    }

    pub fn auth(&self) -> &AuthProvider {
        &self.auth
    }

    pub fn http(&self) -> &Client {
        &self.http
    }

    /// Clone this client sharing the warm HTTP/2 pool, scoped to a delegated per-request Bearer token.
    pub fn with_bearer_token(&self, bearer: &str) -> Self {
        Self {
            http: self.http.clone(),
            auth: AuthProvider::with_bearer_token(self.http.clone(), bearer),
            fabric_base: self.fabric_base.clone(),
            pbi_base: self.pbi_base.clone(),
        }
    }

    /// Execute a Fabric/Power BI HTTP request with bounded retry on transient 429/502/503/504
    /// and transient connect/timeout errors, honoring `Retry-After` (capped cleanly) so capacity
    /// throttling or brief network blips do not break agent bursts.
    async fn send_with_retry<F>(&self, mut make_req: F) -> Result<reqwest::Response>
    where
        F: FnMut() -> reqwest::RequestBuilder,
    {
        const MAX_ATTEMPTS: usize = 3;
        let mut last_resp = None;
        for attempt in 0..MAX_ATTEMPTS {
            let resp = match make_req().send().await {
                Ok(r) => r,
                Err(e) if (e.is_timeout() || e.is_connect()) && attempt + 1 < MAX_ATTEMPTS => {
                    let wait_ms = if attempt == 0 { 60 } else { 180 };
                    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            let code = resp.status().as_u16();
            let retryable = matches!(code, 429 | 502 | 503 | 504);
            if !retryable || attempt + 1 == MAX_ATTEMPTS {
                return Ok(resp);
            }
            let wait_ms = resp
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok())
                .map(|secs| secs.min(5) * 1000)
                .unwrap_or_else(|| if attempt == 0 { 60 } else { 180 });
            last_resp = Some(resp);
            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
        }
        Ok(last_resp.unwrap())
    }

    pub async fn list_workspaces(&self) -> Result<Vec<Workspace>> {
        let tok = self.auth.token(FABRIC_RESOURCE).await?;
        let mut next_url = Some(format!("{}/workspaces", self.fabric_base));
        let mut out = Vec::new();
        for _ in 0..50 {
            let Some(url) = next_url.take() else { break };
            let resp = self
                .send_with_retry(|| self.http.get(&url).bearer_auth(&tok))
                .await?;
            if !resp.status().is_success() {
                bail!(
                    "GET workspaces failed ({}): {}",
                    resp.status(),
                    resp.text().await.unwrap_or_default()
                );
            }
            let v: Value = resp.json().await?;
            let items = v["value"].as_array().cloned().unwrap_or_default();
            for w in items {
                if let (Some(id), Some(name)) = (
                    w["id"].as_str(),
                    w["displayName"].as_str().or_else(|| w["name"].as_str()),
                ) {
                    out.push(Workspace {
                        id: id.to_string(),
                        display_name: name.to_string(),
                    });
                }
            }
            next_url = next_continuation_url(&v, &format!("{}/workspaces", self.fabric_base));
        }
        Ok(out)
    }

    pub async fn list_semantic_models(&self, ws: &Workspace) -> Result<Vec<SemanticModelRef>> {
        let tok = self.auth.token(FABRIC_RESOURCE).await?;
        let base_url = format!("{}/workspaces/{}/semanticModels", self.fabric_base, ws.id);
        let mut next_url = Some(base_url.clone());
        let mut out = Vec::new();
        for _ in 0..50 {
            let Some(url) = next_url.take() else { break };
            let resp = self
                .send_with_retry(|| self.http.get(&url).bearer_auth(&tok))
                .await?;
            if !resp.status().is_success() {
                bail!(
                    "GET semanticModels for '{}' failed ({})",
                    ws.display_name,
                    resp.status()
                );
            }
            let v: Value = resp.json().await?;
            let items = v["value"].as_array().cloned().unwrap_or_default();
            for m in items {
                if let (Some(id), Some(name)) = (
                    m["id"].as_str(),
                    m["displayName"].as_str().or_else(|| m["name"].as_str()),
                ) {
                    out.push(SemanticModelRef {
                        id: id.to_string(),
                        display_name: name.to_string(),
                        workspace_id: ws.id.clone(),
                        workspace_name: ws.display_name.clone(),
                    });
                }
            }
            next_url = next_continuation_url(&v, &base_url);
        }
        Ok(out)
    }

    pub async fn get_refresh_generation(&self, ws_id: &str, model_id: &str) -> String {
        let Ok(tok) = self.auth.token(PBI_RESOURCE).await else {
            return "live".to_string();
        };
        let url = format!(
            "{}/groups/{}/datasets/{}/refreshes?$top=1",
            self.pbi_base, ws_id, model_id
        );
        let Ok(resp) = self
            .send_with_retry(|| self.http.get(&url).bearer_auth(&tok))
            .await
        else {
            return "live".to_string();
        };
        if !resp.status().is_success() {
            return "live".to_string();
        }
        let Ok(v) = resp.json::<Value>().await else {
            return "live".to_string();
        };
        v["value"]
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(|r| {
                r["endTime"]
                    .as_str()
                    .or_else(|| r["requestId"].as_str())
                    .or_else(|| r["startTime"].as_str())
            })
            .unwrap_or("live")
            .to_string()
    }

    /// Execute one read-only DAX query over Power BI REST `executeQueries` (exact Decimal + native RLS).
    pub async fn execute_dax(
        &self,
        ws_id: &str,
        model_id: &str,
        dax: &str,
    ) -> Result<Vec<Map<String, Value>>> {
        let tok = self.auth.token(PBI_RESOURCE).await?;
        let url = format!(
            "{}/groups/{}/datasets/{}/executeQueries",
            self.pbi_base, ws_id, model_id
        );
        let body = json!({
            "queries": [{ "query": dax }],
            "serializerSettings": { "includeNulls": true }
        });
        let resp = self
            .send_with_retry(|| self.http.post(&url).bearer_auth(&tok).json(&body))
            .await
            .context("Power BI executeQueries request failed")?;
        if !resp.status().is_success() {
            let status = resp.status();
            let err_text = resp.text().await.unwrap_or_default();
            let clean = extract_pbi_error_message(&err_text);
            bail!("executeQueries failed (HTTP {status}): {clean}");
        }
        let payload: Value = resp.json().await?;
        if let Some(err) = payload
            .pointer("/results/0/error/message")
            .and_then(|v| v.as_str())
        {
            bail!("DAX error: {err}");
        }
        let raw_rows = payload
            .pointer("/results/0/tables/0/rows")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();

        // Normalize bracketed Power BI column names "Table[Col]" -> "Col", keeping BOTH keys
        // qualified symmetrically whenever two tables share the same short column name (e.g. Customer[Name] + Product[Name]).
        let mut out = Vec::with_capacity(raw_rows.len());
        for r in raw_rows {
            if let Some(obj) = r.as_object() {
                out.push(normalize_dax_row(obj));
            }
        }
        Ok(out)
    }

    /// Fetch full live model metadata via 4 concurrent `INFO.VIEW.*` DMV queries + refresh generation.
    pub async fn fetch_model_schema(&self, m: &SemanticModelRef) -> Result<ModelSchema> {
        let (t_res, c_res, m_res, r_res, refresh_gen) = tokio::join!(
            self.execute_dax(&m.workspace_id, &m.id, "EVALUATE INFO.VIEW.TABLES()"),
            self.execute_dax(&m.workspace_id, &m.id, "EVALUATE INFO.VIEW.COLUMNS()"),
            self.execute_dax(&m.workspace_id, &m.id, "EVALUATE INFO.VIEW.MEASURES()"),
            self.execute_dax(&m.workspace_id, &m.id, "EVALUATE INFO.VIEW.RELATIONSHIPS()"),
            self.get_refresh_generation(&m.workspace_id, &m.id),
        );

        let tables: Vec<TableMeta> = t_res?
            .into_iter()
            .filter_map(|r| {
                let name = str_field(&r, &["Name"])?;
                Some(TableMeta {
                    name,
                    description: str_field(&r, &["Description"]).unwrap_or_default(),
                    is_hidden: bool_field(&r, &["IsHidden"]),
                })
            })
            .collect();

        let columns: Vec<ColumnMeta> = c_res?
            .into_iter()
            .filter_map(|r| {
                let table = str_field(&r, &["Table"])?;
                let name = str_field(&r, &["Name"])?;
                Some(ColumnMeta {
                    table,
                    name,
                    data_type: str_field(&r, &["DataType"]).unwrap_or_else(|| "String".to_string()),
                    description: str_field(&r, &["Description"]).unwrap_or_default(),
                    is_hidden: bool_field(&r, &["IsHidden"]),
                    is_key: bool_field(&r, &["IsKey"]),
                })
            })
            .collect();

        let measures: Vec<MeasureMeta> = m_res
            .unwrap_or_default()
            .into_iter()
            .filter_map(|r| {
                let table = str_field(&r, &["Table"])?;
                let name = str_field(&r, &["Name"])?;
                let expression = str_field(&r, &["Expression"]).unwrap_or_default();
                let format_string = str_field(&r, &["FormatString"]).unwrap_or_default();
                let description = str_field(&r, &["Description"]).unwrap_or_default();
                let additive = !crate::dax::is_non_additive_with_desc(
                    &name,
                    &expression,
                    &format_string,
                    &description,
                );
                Some(MeasureMeta {
                    table,
                    name,
                    expression,
                    format_string,
                    description,
                    display_folder: str_field(&r, &["DisplayFolder"]).unwrap_or_default(),
                    is_hidden: bool_field(&r, &["IsHidden"]),
                    additive,
                })
            })
            .collect();

        let relationships: Vec<RelationshipMeta> = r_res
            .unwrap_or_default()
            .into_iter()
            .filter_map(|r| {
                Some(RelationshipMeta {
                    from_table: str_field(&r, &["FromTable"])?,
                    from_column: str_field(&r, &["FromColumn"])?,
                    to_table: str_field(&r, &["ToTable"])?,
                    to_column: str_field(&r, &["ToColumn"])?,
                    is_active: !r
                        .get("IsActive")
                        .and_then(|v| v.as_bool())
                        .map(|b| !b)
                        .unwrap_or(false),
                    cross_filtering: str_field(&r, &["CrossFilteringBehavior"])
                        .unwrap_or_else(|| "OneDirection".to_string()),
                })
            })
            .collect();

        if tables.is_empty() && measures.is_empty() {
            return Err(anyhow!("No readable tables or measures in '{}'", m.display_name));
        }

        Ok(ModelSchema {
            workspace_id: m.workspace_id.clone(),
            workspace_name: m.workspace_name.clone(),
            model_id: m.id.clone(),
            model_name: m.display_name.clone(),
            refresh_gen,
            tables,
            columns,
            measures,
            relationships,
        })
    }
}

fn str_field(row: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(s) = row.get(*k).and_then(|v| v.as_str()) {
            return Some(s.to_string());
        }
    }
    None
}

/// Normalize bracketed Power BI column keys (`Table[Col]` -> `Col`) while preserving
/// symmetric qualified keys whenever two columns in the same row share a short name.
pub fn normalize_dax_row(obj: &Map<String, Value>) -> Map<String, Value> {
    let mut short_counts: std::collections::HashMap<&str, usize> =
        std::collections::HashMap::with_capacity(obj.len());
    for k in obj.keys() {
        let short = short_key(k);
        *short_counts.entry(short).or_insert(0) += 1;
    }
    let mut clean = Map::with_capacity(obj.len());
    for (k, v) in obj {
        let short = short_key(k);
        let out_key = if short_counts.get(short).copied().unwrap_or(0) > 1 {
            k.clone()
        } else {
            short.to_string()
        };
        clean.insert(out_key, v.clone());
    }
    clean
}

fn short_key(k: &str) -> &str {
    if let Some(idx) = k.find('[') {
        k[idx + 1..].trim_end_matches(']')
    } else {
        k
    }
}

fn percent_encode_query_value(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 16);
    for b in input.bytes() {
        let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~');
        if unreserved {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub fn next_continuation_url(v: &Value, base_url: &str) -> Option<String> {
    if let Some(uri) = v["continuationUri"].as_str().filter(|s| !s.trim().is_empty()) {
        return Some(uri.to_string());
    }
    if let Some(tok) = v["continuationToken"].as_str().filter(|s| !s.trim().is_empty()) {
        let sep = if base_url.contains('?') { '&' } else { '?' };
        let encoded = percent_encode_query_value(tok);
        return Some(format!("{base_url}{sep}continuationToken={encoded}"));
    }
    None
}

/// Strip Power BI internal diagnostic XML tags (`<oii>`, `<pii>`, `<ccon>`) from REST error text.
fn strip_pbi_diag_tags(s: &str) -> String {
    let mut out = s.to_string();
    for tag in ["<oii>", "</oii>", "<pii>", "</pii>", "<ccon>", "</ccon>"] {
        if out.contains(tag) {
            out = out.replace(tag, "");
        }
    }
    out
}

/// Extract a crisp human-readable error from Power BI's nested `pbi.error` JSON envelope.
pub fn extract_pbi_error_message(raw: &str) -> String {
    let Ok(v) = serde_json::from_str::<Value>(raw) else {
        return strip_pbi_diag_tags(raw.trim()).chars().take(400).collect();
    };
    let mut parts: Vec<String> = Vec::new();
    if let Some(details) = v.pointer("/error/pbi.error/details").and_then(|d| d.as_array()) {
        for item in details {
            if let Some(val) = item.pointer("/detail/value").and_then(|x| x.as_str()) {
                let t = strip_pbi_diag_tags(val.trim());
                if !t.is_empty() && !parts.iter().any(|p| p == &t) {
                    parts.push(t);
                }
            }
        }
    }
    if !parts.is_empty() {
        return parts.join(" | ");
    }
    if let Some(msg) = v
        .pointer("/error/message")
        .or_else(|| v.pointer("/error/pbi.error/code"))
        .or_else(|| v.pointer("/message"))
        .and_then(|x| x.as_str())
    {
        return strip_pbi_diag_tags(msg.trim());
    }
    strip_pbi_diag_tags(raw.trim()).chars().take(400).collect()
}

fn bool_field(row: &Map<String, Value>, keys: &[&str]) -> bool {
    for k in keys {
        if let Some(b) = row.get(*k).and_then(|v| v.as_bool()) {
            return b;
        }
    }
    false
}
