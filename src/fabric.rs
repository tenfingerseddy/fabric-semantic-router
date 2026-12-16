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

    /// Clone this client sharing the warm HTTP/2 pool, scoped to a delegated per-request Bearer token.
    pub fn with_bearer_token(&self, bearer: &str) -> Self {
        Self {
            http: self.http.clone(),
            auth: AuthProvider::with_bearer_token(self.http.clone(), bearer),
            fabric_base: self.fabric_base.clone(),
            pbi_base: self.pbi_base.clone(),
        }
    }

    pub async fn list_workspaces(&self) -> Result<Vec<Workspace>> {
        let tok = self.auth.token(FABRIC_RESOURCE).await?;
        let url = format!("{}/workspaces", self.fabric_base);
        let resp = self.http.get(&url).bearer_auth(&tok).send().await?;
        if !resp.status().is_success() {
            bail!(
                "GET workspaces failed ({}): {}",
                resp.status(),
                resp.text().await.unwrap_or_default()
            );
        }
        let v: Value = resp.json().await?;
        let items = v["value"].as_array().cloned().unwrap_or_default();
        Ok(items
            .into_iter()
            .filter_map(|w| {
                Some(Workspace {
                    id: w["id"].as_str()?.to_string(),
                    display_name: w["displayName"]
                        .as_str()
                        .or_else(|| w["name"].as_str())?
                        .to_string(),
                })
            })
            .collect())
    }

    pub async fn list_semantic_models(&self, ws: &Workspace) -> Result<Vec<SemanticModelRef>> {
        let tok = self.auth.token(FABRIC_RESOURCE).await?;
        let url = format!("{}/workspaces/{}/semanticModels", self.fabric_base, ws.id);
        let resp = self.http.get(&url).bearer_auth(&tok).send().await?;
        if !resp.status().is_success() {
            bail!(
                "GET semanticModels for '{}' failed ({})",
                ws.display_name,
                resp.status()
            );
        }
        let v: Value = resp.json().await?;
        let items = v["value"].as_array().cloned().unwrap_or_default();
        Ok(items
            .into_iter()
            .filter_map(|m| {
                Some(SemanticModelRef {
                    id: m["id"].as_str()?.to_string(),
                    display_name: m["displayName"]
                        .as_str()
                        .or_else(|| m["name"].as_str())?
                        .to_string(),
                    workspace_id: ws.id.clone(),
                    workspace_name: ws.display_name.clone(),
                })
            })
            .collect())
    }

    pub async fn get_refresh_generation(&self, ws_id: &str, model_id: &str) -> String {
        let Ok(tok) = self.auth.token(PBI_RESOURCE).await else {
            return "live".to_string();
        };
        let url = format!(
            "{}/groups/{}/datasets/{}/refreshes?$top=1",
            self.pbi_base, ws_id, model_id
        );
        let Ok(resp) = self.http.get(&url).bearer_auth(&tok).send().await else {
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
            .http
            .post(&url)
            .bearer_auth(&tok)
            .json(&body)
            .send()
            .await
            .context("Power BI executeQueries request failed")?;
        if !resp.status().is_success() {
            let status = resp.status();
            let err_text = resp.text().await.unwrap_or_default();
            bail!("executeQueries failed (HTTP {status}): {err_text}");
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

        // Normalize bracketed Power BI column names "Table[Col]" -> "Col" (keep unique when colliding)
        let mut out = Vec::with_capacity(raw_rows.len());
        for r in raw_rows {
            let Some(obj) = r.as_object() else {
                continue;
            };
            let mut clean = Map::with_capacity(obj.len());
            for (k, v) in obj {
                let short = if let Some(idx) = k.find('[') {
                    k[idx + 1..].trim_end_matches(']').to_string()
                } else {
                    k.clone()
                };
                if clean.contains_key(&short) {
                    clean.insert(k.clone(), v.clone());
                } else {
                    clean.insert(short, v.clone());
                }
            }
            out.push(clean);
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

        let measures: Vec<MeasureMeta> = m_res?
            .into_iter()
            .filter_map(|r| {
                let table = str_field(&r, &["Table"])?;
                let name = str_field(&r, &["Name"])?;
                let expression = str_field(&r, &["Expression"]).unwrap_or_default();
                let format_string = str_field(&r, &["FormatString"]).unwrap_or_default();
                let additive = !crate::dax::is_non_additive(&name, &expression, &format_string);
                Some(MeasureMeta {
                    table,
                    name,
                    expression,
                    format_string,
                    description: str_field(&r, &["Description"]).unwrap_or_default(),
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

fn bool_field(row: &Map<String, Value>, keys: &[&str]) -> bool {
    for k in keys {
        if let Some(b) = row.get(*k).and_then(|v| v.as_bool()) {
            return b;
        }
    }
    false
}
