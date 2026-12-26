//! Core 4-tool live business-user engine: `discover`, `peek`, `query`, `explain`.

use crate::auth::sha256_hex;
use crate::cache::LocalCache;
use crate::dax::{
    build_filter_expr, build_structured_dax, check_reachability, detect_kpi_conflicts,
    discover_parent_chains, discover_shared_keys, quote_dax_str, quote_table, split_table_column,
    validate_readonly_dax, FilterSpec,
};
use crate::fabric::{FabricClient, ModelSchema};
use crate::onelake::{self, OntologySource, RemoteOntologyRead};
use crate::ontology::{self, MetricSafety, VirtualOntology};
use crate::vector;
use anyhow::{anyhow, bail, Result};
use futures::future::join_all;
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Instant, SystemTime};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CrossModelFilter {
    pub from_model: String,
    #[serde(default)]
    pub table: String,
    #[serde(default)]
    pub key_column: String,
    #[serde(default)]
    pub target_column: String,
    #[serde(default)]
    pub filters: Vec<FilterSpec>,
    #[serde(default)]
    pub parent_column: Option<String>,
    #[serde(default)]
    pub start_id: Option<String>,
    #[serde(default = "default_max_hops")]
    pub max_hops: usize,
}

fn default_max_hops() -> usize {
    4
}

fn deserialize_string_or_vec<'de, D>(deserializer: D) -> std::result::Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    match val {
        Value::Null => Ok(Vec::new()),
        Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![s])
            }
        }
        Value::Array(arr) => Ok(arr
            .into_iter()
            .filter_map(|v| v.as_str().map(ToString::to_string))
            .collect()),
        other => Err(serde::de::Error::custom(format!(
            "expected string or array of strings, got {other}"
        ))),
    }
}

pub fn deserialize_filters_or_one<'de, D>(
    deserializer: D,
) -> std::result::Result<Vec<FilterSpec>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    parse_filters_value(val).map_err(serde::de::Error::custom)
}

/// Accept a JSON array of `FilterSpec`, a single `FilterSpec` object, or `null` so LLM tool calls
/// passing `"filters": {"column": ..., "values": ...}` succeed on Turn 1 without a retry.
pub fn parse_filters_value(val: Value) -> Result<Vec<FilterSpec>> {
    match val {
        Value::Null => Ok(Vec::new()),
        Value::Array(_) => Ok(serde_json::from_value(val)?),
        Value::Object(_) => Ok(vec![serde_json::from_value(val)?]),
        other => bail!("expected filter object or array of filters, got {other}"),
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SingleQuerySpec {
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub dax: Option<String>,
    #[serde(default, alias = "measure", deserialize_with = "deserialize_string_or_vec")]
    pub measures: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_string_or_vec")]
    pub group_by: Vec<String>,
    #[serde(default, alias = "filter", deserialize_with = "deserialize_filters_or_one")]
    pub filters: Vec<FilterSpec>,
    #[serde(default)]
    pub cross_model_filter: Option<CrossModelFilter>,
    #[serde(default)]
    pub top: Option<usize>,
    #[serde(default)]
    pub sort_by: Option<String>,
    #[serde(default = "default_true")]
    pub descending: bool,
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
}

fn default_true() -> bool {
    true
}
fn default_max_rows() -> usize {
    500
}

#[derive(Clone, Debug)]
struct CachedOntologyEntry {
    ontology: VirtualOntology,
    mtime: Option<SystemTime>,
    etag: Option<String>,
    version: String,
    checked_at: Instant,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SkippedModel {
    pub workspace: String,
    pub model: String,
    pub error: String,
}

type OntologyCache =
    Arc<tokio::sync::RwLock<std::collections::HashMap<String, CachedOntologyEntry>>>;
type SpotlightCacheKey = (String, String, String, u64);
type SpotlightCache = Arc<tokio::sync::RwLock<std::collections::HashMap<SpotlightCacheKey, Arc<vector::CompiledSpotlight>>>>;
type SkippedModelsCache = Arc<tokio::sync::RwLock<std::collections::HashMap<String, Vec<SkippedModel>>>>;

#[derive(Clone)]
pub struct RouterEngine {
    fabric: FabricClient,
    cache: Arc<LocalCache>,
    workspace_filter: Option<String>,
    ontology_source: Option<OntologySource>,
    ontology_state: OntologyCache,
    spotlight_cache: SpotlightCache,
    last_skipped: SkippedModelsCache,
}

impl RouterEngine {
    pub fn new(
        fabric: FabricClient,
        cache: Arc<LocalCache>,
        workspace_filter: Option<String>,
    ) -> Self {
        Self {
            fabric,
            cache,
            workspace_filter,
            ontology_source: None,
            ontology_state: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
            spotlight_cache: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
            last_skipped: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
        }
    }

    pub fn with_ontology_path(mut self, path: Option<PathBuf>) -> Self {
        self.ontology_source = path.map(OntologySource::LocalFile);
        self
    }

    pub fn with_ontology_source(mut self, source: Option<OntologySource>) -> Self {
        self.ontology_source = source;
        self
    }

    /// Derive a lightweight per-request engine sharing the warm HTTP/2 pool, SQLite cache,
    /// hot-reloading ontology state, and user-keyed compiled Vector Spotlight cache,
    /// strictly scoped to the caller's delegated OBO Bearer token.
    pub fn with_bearer_token(&self, bearer: &str) -> Self {
        Self {
            fabric: self.fabric.with_bearer_token(bearer),
            cache: self.cache.clone(),
            workspace_filter: self.workspace_filter.clone(),
            ontology_source: self.ontology_source.clone(),
            ontology_state: self.ontology_state.clone(),
            spotlight_cache: self.spotlight_cache.clone(),
            last_skipped: self.last_skipped.clone(),
        }
    }

    /// Return a cached pre-compiled `CompiledSpotlight` for `(user_hash, model_id, refresh_gen, overlay_fp)`
    /// so repeated `discover(query)` calls execute pure integer dot products with zero re-tokenization
    /// and strict per-user metadata isolation.
    async fn get_compiled_spotlight(
        &self,
        user_hash: &str,
        schema: &ModelSchema,
        ont: Option<&VirtualOntology>,
        overlay_fp: u64,
    ) -> Arc<vector::CompiledSpotlight> {
        let key = (
            user_hash.to_string(),
            schema.model_id.clone(),
            schema.refresh_gen.clone(),
            overlay_fp,
        );
        if let Some(hit) = self.spotlight_cache.read().await.get(&key) {
            return hit.clone();
        }
        let compiled = Arc::new(vector::CompiledSpotlight::compile(schema, ont));
        let mut guard = self.spotlight_cache.write().await;
        if guard.len() >= 512 {
            guard.clear();
        }
        guard.insert(key, compiled.clone());
        compiled
    }

    async fn ontology_scope_key(&self) -> Result<String> {
        if self.ontology_source.is_some() {
            Ok("shared".to_string())
        } else {
            self.fabric.auth().user_hash().await
        }
    }

    async fn cached_ontology(&self) -> Option<VirtualOntology> {
        if self.ontology_source.is_some() {
            return self.current_ontology(false).await.ok();
        }
        let scope = self.fabric.auth().user_hash().await.ok()?;
        self.ontology_state
            .read()
            .await
            .get(&scope)
            .map(|e| e.ontology.clone())
    }

    /// Load or hot-reload the Virtual Ontology overlay (local file, shared OneLake `Files/ontology/v1/`,
    /// single OneLake/HTTPS JSON with `ETag` 304 caching, or auto-drafted per OBO user),
    /// keeping SQLite FTS5 `ontology_fts` in sync for < 2 ms search.
    pub async fn current_ontology(&self, refresh: bool) -> Result<VirtualOntology> {
        if let Some(source) = &self.ontology_source {
            match source {
                OntologySource::LocalFile(path) => {
                    let mtime = std::fs::metadata(path).ok().and_then(|m| m.modified().ok());
                    if !refresh {
                        let guard = self.ontology_state.read().await;
                        if let Some(entry) = guard.get("shared") {
                            if entry.mtime == mtime {
                                return Ok(entry.ontology.clone());
                            }
                        }
                    }
                    let ont = ontology::load_ontology_file(path)?;
                    self.cache.index_ontology_scoped("shared", &ont)?;
                    self.ontology_state.write().await.insert(
                        "shared".to_string(),
                        CachedOntologyEntry {
                            version: ont.version.clone(),
                            ontology: ont.clone(),
                            mtime,
                            etag: None,
                            checked_at: Instant::now(),
                        },
                    );
                    return Ok(ont);
                }
                OntologySource::OneLakeBase { base_url } => {
                    let cached = self.ontology_state.read().await.get("shared").cloned();
                    if !refresh {
                        if let Some(ref entry) = cached {
                            if entry.checked_at.elapsed().as_secs() < 15 {
                                return Ok(entry.ontology.clone());
                            }
                        }
                    }
                    let res = onelake::read_onelake_v1(
                        self.fabric.http(),
                        self.fabric.auth(),
                        base_url,
                        cached.as_ref().and_then(|e| e.etag.as_deref()),
                        cached.as_ref().map(|e| e.version.as_str()),
                    )
                    .await?;
                    match res {
                        Some(RemoteOntologyRead::NotModified { etag }) => {
                            if let Some(mut entry) = cached {
                                entry.checked_at = Instant::now();
                                if etag.is_some() {
                                    entry.etag = etag;
                                }
                                let ont = entry.ontology.clone();
                                self.ontology_state
                                    .write()
                                    .await
                                    .insert("shared".to_string(), entry);
                                return Ok(ont);
                            }
                            bail!("OneLake returned 304 Not Modified without a cached ontology");
                        }
                        Some(RemoteOntologyRead::Loaded {
                            ontology: ont_box,
                            etag,
                            version,
                        }) => {
                            let ont = *ont_box;
                            self.cache.index_ontology_scoped("shared", &ont)?;
                            self.ontology_state.write().await.insert(
                                "shared".to_string(),
                                CachedOntologyEntry {
                                    ontology: ont.clone(),
                                    mtime: None,
                                    etag,
                                    version,
                                    checked_at: Instant::now(),
                                },
                            );
                            return Ok(ont);
                        }
                        None => {
                            bail!(
                                "No shared ontology published yet at '{base_url}/current.json'. Run `discover --publish-ontology <onelake://...>` first."
                            );
                        }
                    }
                }
                OntologySource::OneLakeFile { url } | OntologySource::HttpJson { url } => {
                    let attach_storage = matches!(source, OntologySource::OneLakeFile { .. });
                    let cached = self.ontology_state.read().await.get("shared").cloned();
                    if !refresh {
                        if let Some(ref entry) = cached {
                            if entry.checked_at.elapsed().as_secs() < 15 {
                                return Ok(entry.ontology.clone());
                            }
                        }
                    }
                    match onelake::read_remote_json(
                        self.fabric.http(),
                        self.fabric.auth(),
                        url,
                        attach_storage,
                        cached.as_ref().and_then(|e| e.etag.as_deref()),
                    )
                    .await?
                    {
                        RemoteOntologyRead::NotModified { etag } => {
                            if let Some(mut entry) = cached {
                                entry.checked_at = Instant::now();
                                if etag.is_some() {
                                    entry.etag = etag;
                                }
                                let ont = entry.ontology.clone();
                                self.ontology_state
                                    .write()
                                    .await
                                    .insert("shared".to_string(), entry);
                                return Ok(ont);
                            }
                            bail!("Remote ontology returned 304 Not Modified without a cached copy");
                        }
                        RemoteOntologyRead::Loaded {
                            ontology: ont_box,
                            etag,
                            version,
                        } => {
                            let ont = *ont_box;
                            self.cache.index_ontology_scoped("shared", &ont)?;
                            self.ontology_state.write().await.insert(
                                "shared".to_string(),
                                CachedOntologyEntry {
                                    ontology: ont.clone(),
                                    mtime: None,
                                    etag,
                                    version,
                                    checked_at: Instant::now(),
                                },
                            );
                            return Ok(ont);
                        }
                    }
                }
            }
        }

        let scope = self.fabric.auth().user_hash().await?;
        if !refresh {
            let guard = self.ontology_state.read().await;
            if let Some(entry) = guard.get(&scope) {
                return Ok(entry.ontology.clone());
            }
        }
        let models = self.ensure_catalog(refresh, None).await?;
        let (ont, _) = ontology::draft_from_models(&models, None);
        self.cache.index_ontology_scoped(&scope, &ont)?;
        self.ontology_state.write().await.insert(
            scope,
            CachedOntologyEntry {
                version: ont.version.clone(),
                ontology: ont.clone(),
                mtime: None,
                etag: None,
                checked_at: Instant::now(),
            },
        );
        Ok(ont)
    }

    async fn ontology_metric_safety(&self, model_id: &str, measure_name: &str) -> Option<MetricSafety> {
        let ont = self.cached_ontology().await?;
        ont.metrics
            .iter()
            .find(|m| {
                m.bindings.iter().any(|b| {
                    b.model_id.eq_ignore_ascii_case(model_id)
                        && b.measure.eq_ignore_ascii_case(measure_name)
                }) || m.name.eq_ignore_ascii_case(measure_name)
            })
            .map(|m| m.safety.clone())
    }

    /// Resolve a requested measure name (including DAX-style `[Measure]` or `Table[Measure]` /
    /// `'Table'[Measure]`) or unambiguous Virtual Ontology synonym to the exact measure name on `schema`.
    async fn resolve_measure_name(&self, schema: &ModelSchema, requested: &str) -> Option<String> {
        let trimmed = requested.trim();
        if let Some(m) = schema
            .measures
            .iter()
            .find(|m| m.name.eq_ignore_ascii_case(trimmed))
        {
            return Some(m.name.clone());
        }
        let (tbl_hint, bare) = normalize_measure_ref(trimmed);
        if let Some(th) = tbl_hint.as_deref() {
            if let Some(m) = schema
                .measures
                .iter()
                .find(|m| m.table.eq_ignore_ascii_case(th) && m.name.eq_ignore_ascii_case(&bare))
            {
                return Some(m.name.clone());
            }
        }
        if bare != trimmed {
            if let Some(m) = schema
                .measures
                .iter()
                .find(|m| m.name.eq_ignore_ascii_case(&bare))
            {
                return Some(m.name.clone());
            }
        }
        let ont = self.cached_ontology().await?;
        let resolved = ontology::resolve_term(&ont, &bare, Some("metric"));
        if resolved["ambiguous"].as_bool().unwrap_or(true) {
            return None;
        }
        let bindings = resolved["resolved"]["bindings"].as_array()?;
        for b in bindings {
            let b_mid = b["modelId"].as_str().unwrap_or("");
            let b_mea = b["measure"].as_str().unwrap_or("");
            if b_mid.eq_ignore_ascii_case(&schema.model_id) {
                if let Some(m) = schema
                    .measures
                    .iter()
                    .find(|m| m.name.eq_ignore_ascii_case(b_mea))
                {
                    return Some(m.name.clone());
                }
            }
        }
        None
    }

    pub async fn ensure_catalog(&self, force_refresh: bool, ws_override: Option<&str>) -> Result<Vec<ModelSchema>> {
        let user_hash = self.fabric.auth().user_hash().await?;
        let ws_filter = ws_override.or(self.workspace_filter.as_deref());
        if !force_refresh {
            let cached = self.cache.load_models(&user_hash)?;
            let filtered = filter_by_ws(cached.clone(), ws_filter);
            if !filtered.is_empty() || (ws_filter.is_none() && !cached.is_empty()) {
                return Ok(filtered);
            }
            if ws_filter.is_some() {
                let has_skipped = self
                    .last_skipped
                    .read()
                    .await
                    .get(&user_hash)
                    .map(|list| list.iter().any(|s| ws_name_matches(&s.workspace, ws_filter)))
                    .unwrap_or(false);
                if has_skipped {
                    return Ok(filtered);
                }
            }
        }

        let all_ws = self.fabric.list_workspaces().await?;
        let workspaces: Vec<_> = all_ws
            .into_iter()
            .filter(|w| match ws_filter {
                Some(f) if !f.trim().is_empty() => {
                    w.id.eq_ignore_ascii_case(f)
                        || w.display_name.to_lowercase().contains(&f.to_lowercase())
                }
                _ => true,
            })
            .collect();

        // Fetch model lists across matching workspaces with bounded concurrency (max 8 in-flight)
        let mut model_refs = Vec::new();
        let mut skipped: Vec<SkippedModel> = Vec::new();
        let ws_results: Vec<_> = stream::iter(workspaces)
            .map(|w| async move {
                let res = self.fabric.list_semantic_models(&w).await;
                (w, res)
            })
            .buffer_unordered(8)
            .collect()
            .await;
        for (w, res) in ws_results {
            match res {
                Ok(ms) => model_refs.extend(ms),
                Err(e) => skipped.push(SkippedModel {
                    workspace: w.display_name,
                    model: "(workspace)".to_string(),
                    error: compact_error_line(&e),
                }),
            }
        }

        // Fetch live INFO.VIEW.* schemas with bounded concurrency (max 8 models in-flight)
        // so 50+ model enterprise tenants stay fast without triggering Power BI HTTP 429 storms
        let schema_results: Vec<_> = stream::iter(model_refs)
            .map(|m| async move {
                let res = self.fabric.fetch_model_schema(&m).await;
                (m, res)
            })
            .buffer_unordered(8)
            .collect()
            .await;
        let mut schemas = Vec::new();
        for (m, res) in schema_results {
            match res {
                Ok(schema) => {
                    let _ = self.cache.upsert_model(&user_hash, &schema);
                    schemas.push(schema);
                }
                Err(e) => skipped.push(SkippedModel {
                    workspace: m.workspace_name,
                    model: m.display_name,
                    error: compact_error_line(&e),
                }),
            }
        }
        skipped.sort_by(|a, b| (&a.workspace, &a.model).cmp(&(&b.workspace, &b.model)));
        {
            let mut guard = self.last_skipped.write().await;
            let entry = guard.entry(user_hash.clone()).or_default();
            if ws_filter.is_some() {
                entry.retain(|s| !ws_name_matches(&s.workspace, ws_filter));
                entry.extend(skipped);
            } else {
                *entry = skipped;
            }
            if entry.is_empty() {
                guard.remove(&user_hash);
            }
        }
        // Prune deleted or revoked models from this user's local catalog/FTS5/cache on live refresh
        let active_ids: Vec<String> = schemas.iter().map(|s| s.model_id.clone()).collect();
        let _ = self.cache.prune_missing_models(&user_hash, &active_ids, ws_filter);
        schemas.sort_by(|a, b| (&a.workspace_name, &a.model_name).cmp(&(&b.workspace_name, &b.model_name)));
        Ok(schemas)
    }

    async fn ontology_model_status(&self, model_id: &str) -> Option<String> {
        let ont = self.cached_ontology().await?;
        ont.models
            .iter()
            .find(|m| m.model_id.eq_ignore_ascii_case(model_id))
            .map(|m| m.status.clone())
    }

    /// Auto-route an omitted `model` for structured `query` or `explain` calls using
    /// the caller's live accessible catalog (RLS-safe) and Virtual Ontology governance
    /// (certified metric binding > certified model > ontology auto > unique schema/catalog match).
    /// Refuses to guess silently when multiple models tie at the top governance tier.
    async fn resolve_model_for_measures(
        &self,
        measures: &[String],
        group_by: &[String],
        filters: &[FilterSpec],
    ) -> Result<(ModelSchema, String)> {
        if measures.is_empty() {
            bail!("At least one measure is required when 'model' is omitted.");
        }
        let models = self.ensure_catalog(false, None).await?;
        if models.is_empty() {
            bail!("No accessible Fabric Semantic Models found.");
        }
        let ont = self.cached_ontology().await;

        struct MetricHint {
            state: String,
            owner_model_id: Option<String>,
            bindings: Vec<(String, String, String)>, // (model_id, measure, role)
        }
        let hints: Vec<Option<MetricHint>> = measures
            .iter()
            .map(|req| {
                let (_, bare) = normalize_measure_ref(req);
                let o = ont.as_ref()?;
                let r = ontology::resolve_term(o, &bare, Some("metric"));
                if r["ambiguous"].as_bool().unwrap_or(true) {
                    return None;
                }
                let res = r.get("resolved").filter(|v| v.is_object())?;
                let state = res["state"].as_str().unwrap_or("").to_string();
                let owner_model_id = res["ownerModelId"].as_str().map(ToString::to_string);
                let bindings = res["bindings"]
                    .as_array()?
                    .iter()
                    .filter_map(|b| {
                        Some((
                            b["modelId"].as_str()?.to_string(),
                            b["measure"].as_str()?.to_string(),
                            b["role"].as_str().unwrap_or("").to_string(),
                        ))
                    })
                    .collect();
                Some(MetricHint {
                    state,
                    owner_model_id,
                    bindings,
                })
            })
            .collect();

        let model_status_rank = |model_id: &str| -> u8 {
            ont.as_ref()
                .and_then(|o| o.models.iter().find(|om| om.model_id.eq_ignore_ascii_case(model_id)))
                .map(|om| match om.status.as_str() {
                    "certified" => 0,
                    "promoted" => 1,
                    "working" => 2,
                    "deprecated" => 3,
                    _ => 2,
                })
                .unwrap_or(2)
        };

        struct Candidate<'a> {
            col_mismatch: usize,
            metric_tier_sum: usize,
            model_tier: u8,
            all_cert_metric: bool,
            all_ont_auto: bool,
            schema: &'a ModelSchema,
        }

        let mut candidates: Vec<Candidate<'_>> = Vec::new();
        for m in &models {
            let mut metric_tier_sum = 0usize;
            let mut all_cert_metric = true;
            let mut all_ont_auto = true;
            let mut matched_all = true;

            for (req, hint_opt) in measures.iter().zip(hints.iter()) {
                let mut best_for_req: Option<usize> = None;
                if let Some(hint) = hint_opt {
                    for (b_mid, b_mea, b_role) in &hint.bindings {
                        if b_mid.eq_ignore_ascii_case(&m.model_id)
                            && m.measures.iter().any(|mm| mm.name.eq_ignore_ascii_case(b_mea))
                        {
                            let tier = if hint.state == "certified"
                                && (b_role.eq_ignore_ascii_case("canonical")
                                    || hint
                                        .owner_model_id
                                        .as_deref()
                                        .map(|oid| oid.eq_ignore_ascii_case(&m.model_id))
                                        .unwrap_or(false))
                            {
                                0
                            } else if hint.state == "certified" {
                                1
                            } else {
                                2
                            };
                            best_for_req = Some(best_for_req.map_or(tier, |prev| prev.min(tier)));
                        }
                    }
                }
                if best_for_req.is_none() {
                    let (tbl_hint, bare) = normalize_measure_ref(req);
                    let direct_hit = if let Some(th) = tbl_hint.as_deref() {
                        m.measures
                            .iter()
                            .any(|mm| mm.table.eq_ignore_ascii_case(th) && mm.name.eq_ignore_ascii_case(&bare))
                            || m.measures.iter().any(|mm| mm.name.eq_ignore_ascii_case(&bare))
                    } else {
                        m.measures.iter().any(|mm| mm.name.eq_ignore_ascii_case(&bare))
                    };
                    if direct_hit {
                        best_for_req = Some(3);
                    }
                }
                match best_for_req {
                    Some(t) => {
                        metric_tier_sum += t;
                        if t != 0 {
                            all_cert_metric = false;
                        }
                        if t > 2 {
                            all_ont_auto = false;
                        }
                    }
                    None => {
                        matched_all = false;
                        break;
                    }
                }
            }
            if !matched_all {
                continue;
            }

            let mut col_mismatch = 0usize;
            for col_spec in group_by
                .iter()
                .map(String::as_str)
                .chain(filters.iter().map(|f| f.column.as_str()))
            {
                if resolve_column_spec(m, col_spec).is_err() {
                    col_mismatch += 1;
                }
            }

            candidates.push(Candidate {
                col_mismatch,
                metric_tier_sum,
                model_tier: model_status_rank(&m.model_id),
                all_cert_metric,
                all_ont_auto,
                schema: m,
            });
        }

        if candidates.is_empty() {
            let mut avail: Vec<&str> = Vec::new();
            for m in &models {
                for mm in &m.measures {
                    if !mm.is_hidden && !avail.contains(&mm.name.as_str()) {
                        avail.push(mm.name.as_str());
                    }
                }
            }
            bail!(
                "{}",
                format_not_found("Measure", &measures[0], "any accessible model", &avail)
            );
        }

        candidates.sort_by(|a, b| {
            (a.col_mismatch, a.metric_tier_sum, a.model_tier)
                .cmp(&(b.col_mismatch, b.metric_tier_sum, b.model_tier))
                .then((&a.schema.workspace_name, &a.schema.model_name).cmp(&(
                    &b.schema.workspace_name,
                    &b.schema.model_name,
                )))
        });

        if candidates.len() > 1 {
            let top = (
                candidates[0].col_mismatch,
                candidates[0].metric_tier_sum,
                candidates[0].model_tier,
            );
            let second = (
                candidates[1].col_mismatch,
                candidates[1].metric_tier_sum,
                candidates[1].model_tier,
            );
            if top == second {
                let tied: Vec<&str> = candidates
                    .iter()
                    .take_while(|c| (c.col_mismatch, c.metric_tier_sum, c.model_tier) == top)
                    .map(|c| c.schema.model_name.as_str())
                    .collect();
                bail!(
                    "Ambiguous measure(s) [{}]: matches multiple models equally ({}). Specify 'model' or certify a canonical model or metric in the Virtual Ontology.",
                    measures.join(", "),
                    tied.join(", ")
                );
            }
        }

        let best = &candidates[0];
        let via = if best.all_cert_metric {
            "ontology:certified_metric"
        } else if best.model_tier == 0 {
            "ontology:certified_model"
        } else if best.all_ont_auto {
            "ontology:auto"
        } else if candidates.len() > 1 && best.col_mismatch < candidates[1].col_mismatch {
            "catalog:schema_match"
        } else {
            "catalog:unique"
        };
        Ok((best.schema.clone(), via.to_string()))
    }

    async fn resolve_model(&self, model_name: &str) -> Result<ModelSchema> {
        let models = self.ensure_catalog(false, None).await?;
        let needle = model_name.trim().to_lowercase();
        if needle.is_empty() {
            if models.len() == 1 {
                return Ok(models[0].clone());
            }
            if models.is_empty() {
                bail!("No accessible Fabric Semantic Models found.");
            }
            let avail: Vec<&str> = models.iter().map(|m| m.model_name.as_str()).take(15).collect();
            bail!(
                "Model is required when multiple models are accessible. Available live models: {}",
                avail.join(", ")
            );
        }
        if let Some(m) = models
            .iter()
            .find(|m| m.model_name.to_lowercase() == needle || m.model_id.to_lowercase() == needle)
        {
            return Ok(m.clone());
        }
        let mut partial: Vec<&ModelSchema> = models
            .iter()
            .filter(|m| m.model_name.to_lowercase().contains(&needle))
            .collect();
        if !partial.is_empty() {
            if partial.len() > 1 {
                if let Some(ont) = self.cached_ontology().await {
                    let rank = |mid: &str| -> u8 {
                        ont.models
                            .iter()
                            .find(|om| om.model_id.eq_ignore_ascii_case(mid))
                            .map(|om| match om.status.as_str() {
                                "certified" => 0,
                                "promoted" => 1,
                                "working" => 2,
                                "deprecated" => 3,
                                _ => 2,
                            })
                            .unwrap_or(2)
                    };
                    partial.sort_by(|a, b| {
                        rank(&a.model_id)
                            .cmp(&rank(&b.model_id))
                            .then((&a.workspace_name, &a.model_name).cmp(&(&b.workspace_name, &b.model_name)))
                    });
                }
            }
            return Ok(partial[0].clone());
        }
        let avail: Vec<&str> = models.iter().map(|m| m.model_name.as_str()).collect();
        bail!("{}", format_not_found("Model", model_name, "live models", &avail))
    }

    /// Tool 1: `discover` — < 2 ms local FTS5 search across all live workspaces, auto-links, and KPI conflict radar.
    pub async fn discover(
        &self,
        query: Option<&str>,
        workspace: Option<&str>,
        refresh: bool,
    ) -> Result<Value> {
        self.discover_filtered(query, workspace, None, refresh).await
    }

    /// Filtered `discover` supporting optional `model` narrowing and compact `columns_by_table`
    /// so AI agents see visible table/column names on Turn 1 without extra `INFO.VIEW.COLUMNS()` calls.
    pub async fn discover_filtered(
        &self,
        query: Option<&str>,
        workspace: Option<&str>,
        model_filter: Option<&str>,
        refresh: bool,
    ) -> Result<Value> {
        let t0 = Instant::now();
        let user_hash = self.fabric.auth().user_hash().await?;
        let mut models = self.ensure_catalog(refresh, workspace).await?;
        let overlay = if self.ontology_source.is_some() {
            Some(self.current_ontology(refresh).await?)
        } else {
            None
        };

        if let Some(ont) = &overlay {
            let status_rank = |model_id: &str| -> u8 {
                ont.models
                    .iter()
                    .find(|om| om.model_id.eq_ignore_ascii_case(model_id))
                    .map(|om| match om.status.as_str() {
                        "certified" => 0,
                        "promoted" => 1,
                        "working" => 2,
                        "deprecated" => 3,
                        _ => 2,
                    })
                    .unwrap_or(2)
            };
            models.sort_by(|a, b| {
                status_rank(&a.model_id)
                    .cmp(&status_rank(&b.model_id))
                    .then((&a.workspace_name, &a.model_name).cmp(&(&b.workspace_name, &b.model_name)))
            });
        }

        let shared_keys = discover_shared_keys(&models);
        let parent_chains = discover_parent_chains(&models);
        let kpi_conflicts = detect_kpi_conflicts(&models);

        let model_needle = model_filter.map(str::trim).filter(|s| !s.is_empty()).map(str::to_lowercase);
        let mut display_models: Vec<&ModelSchema> = models
            .iter()
            .filter(|m| match &model_needle {
                Some(n) => m.model_name.to_lowercase().contains(n) || m.model_id.to_lowercase() == *n,
                None => true,
            })
            .collect();
        let col_cap = if model_needle.is_some() || display_models.len() == 1 { 64 } else { 14 };

        let query_clean = query.map(str::trim).filter(|s| !s.is_empty());
        let compact_desc = |s: &str| -> String {
            let trimmed = s.trim();
            if trimmed.chars().count() <= 96 {
                trimmed.to_string()
            } else {
                let mut out: String = trimmed.chars().take(93).collect();
                out.push_str("...");
                out
            }
        };
        let allowed_model_ids: Vec<&str> = display_models.iter().map(|m| m.model_id.as_str()).collect();
        let mut hits: Vec<Value> = if let Some(q) = query_clean {
            if allowed_model_ids.is_empty() {
                Vec::new()
            } else {
                self.cache
                    .search_fts_scoped(&user_hash, q, Some(&allowed_model_ids), 8)?
                    .into_iter()
                    .map(|h| {
                        let mut obj = json!({
                            "model_name": h.model_name,
                            "object_kind": h.object_kind,
                            "table_name": h.table_name,
                            "object_name": h.object_name,
                        });
                        if !h.description.trim().is_empty() {
                            obj["description"] = json!(compact_desc(&h.description));
                        }
                        obj
                    })
                    .collect()
            }
        } else {
            Vec::new()
        };
        let ontology_matches: Vec<Value> = if overlay.is_some() {
            if let Some(q) = query_clean {
                self.cache
                    .search_ontology_fts_scoped("shared", q, None, 5)?
                    .into_iter()
                    .map(|mut v| {
                        if let Some(obj) = v.as_object_mut() {
                            obj.remove("modelIds");
                            if let Some(d) = obj.get("description").and_then(|x| x.as_str()) {
                                if d.trim().is_empty() {
                                    obj.remove("description");
                                } else {
                                    obj.insert("description".into(), json!(compact_desc(d)));
                                }
                            }
                            if obj
                                .get("synonyms")
                                .and_then(|x| x.as_str())
                                .map(|s| s.trim().is_empty())
                                .unwrap_or(false)
                            {
                                obj.remove("synonyms");
                            }
                        }
                        v
                    })
                    .collect()
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };

        // Hybrid FTS5 + Cached Vector Spotlight: prune schemas to top matching measures/columns,
        // score each model for query relevance, and recover typo/morph hits in sub-millisecond time
        let mut seen_hit_keys: std::collections::HashSet<String> = hits
            .iter()
            .map(|h| {
                format!(
                    "{}|{}|{}",
                    h["model_name"].as_str().unwrap_or("").to_lowercase(),
                    h["table_name"].as_str().unwrap_or("").to_lowercase(),
                    h["object_name"].as_str().unwrap_or("").to_lowercase()
                )
            })
            .collect();
        let mut vector_hits: Vec<vector::SpotlightHit> = Vec::new();
        let mut pruned_by_model: std::collections::HashMap<String, vector::PrunedModelView> =
            std::collections::HashMap::new();
        if let Some(q) = query_clean {
            let overlay_fp = vector::overlay_fingerprint(overlay.as_ref());
            for m in &display_models {
                let compiled = self
                    .get_compiled_spotlight(&user_hash, m, overlay.as_ref(), overlay_fp)
                    .await;
                let (pruned, vhits) = compiled.prune(q, 6, 12);
                pruned_by_model.insert(m.model_id.clone(), pruned);
                vector_hits.extend(vhits);
            }
            // Rank models by governance tier (when --ontology is active) then Vector Spotlight relevance descending
            let status_rank = |model_id: &str| -> u8 {
                overlay
                    .as_ref()
                    .and_then(|ont| ont.models.iter().find(|om| om.model_id.eq_ignore_ascii_case(model_id)))
                    .map(|om| match om.status.as_str() {
                        "certified" => 0,
                        "promoted" => 1,
                        "working" => 2,
                        "deprecated" => 3,
                        _ => 2,
                    })
                    .unwrap_or(2)
            };
            display_models.sort_by(|a, b| {
                let sa = pruned_by_model.get(&a.model_id).map(|p| p.top_score).unwrap_or(0.0);
                let sb = pruned_by_model.get(&b.model_id).map(|p| p.top_score).unwrap_or(0.0);
                status_rank(&a.model_id)
                    .cmp(&status_rank(&b.model_id))
                    .then_with(|| sb.partial_cmp(&sa).unwrap_or(std::cmp::Ordering::Equal))
                    .then((&a.workspace_name, &a.model_name).cmp(&(&b.workspace_name, &b.model_name)))
            });
            vector_hits.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap_or(std::cmp::Ordering::Equal));
            for vh in vector_hits.into_iter().take(8) {
                if hits.len() >= 8 {
                    break;
                }
                let key = format!(
                    "{}|{}|{}",
                    vh.model_name.to_lowercase(),
                    vh.table_name.to_lowercase(),
                    vh.object_name.to_lowercase()
                );
                if seen_hit_keys.insert(key) {
                    let mut obj = json!({
                        "model_name": vh.model_name,
                        "object_kind": vh.object_kind,
                        "table_name": vh.table_name,
                        "object_name": vh.object_name,
                        "matched_by": "vector_spotlight",
                        "score": vh.score,
                    });
                    if !vh.description.trim().is_empty() {
                        obj["description"] = json!(compact_desc(&vh.description));
                    }
                    hits.push(obj);
                }
            }
        }

        let include_cols = model_needle.is_some() || query_clean.is_some() || display_models.len() == 1;
        let multi_unfiltered =
            query_clean.is_none() && model_needle.is_none() && display_models.len() > 1;
        let single_unfiltered =
            query_clean.is_none() && model_needle.is_none() && display_models.len() == 1;
        let measure_preview_cap: Option<usize> = if multi_unfiltered {
            Some(15)
        } else if single_unfiltered {
            Some(40)
        } else {
            None
        };
        let top_model_score = display_models
            .first()
            .and_then(|m| pruned_by_model.get(&m.model_id))
            .map(|p| p.top_score)
            .unwrap_or(0.0);
        let compact_models: Vec<Value> = display_models
            .iter()
            .enumerate()
            .map(|(idx, m)| {
                let om_opt = overlay
                    .as_ref()
                    .and_then(|o| o.models.iter().find(|om| om.model_id.eq_ignore_ascii_case(&m.model_id)));
                let pruned_opt = pruned_by_model.get(&m.model_id);
                let visible_tables: Vec<&str> = m
                    .tables
                    .iter()
                    .filter(|t| !t.is_hidden)
                    .map(|t| t.name.as_str())
                    .collect();
                let total_visible_measures = m.measures.iter().filter(|x| !x.is_hidden).count();
                let m_score = pruned_opt.map(|p| p.top_score).unwrap_or(0.0);
                let is_low_relevance_stub = query_clean.is_some()
                    && display_models.len() > 3
                    && (idx >= 3 || (idx > 0 && top_model_score > 0.0 && m_score < top_model_score * 0.25));
                if is_low_relevance_stub {
                    let mut stub = json!({
                        "model": m.model_name,
                        "workspace": m.workspace_name,
                        "table_count": visible_tables.len(),
                        "measure_count": total_visible_measures,
                        "relationship_count": m.relationships.len(),
                        "spotlight_score": m_score,
                    });
                    if let Some(om) = om_opt {
                        stub["status"] = json!(om.status);
                    }
                    return stub;
                }
                let mut cols_by_table: std::collections::BTreeMap<String, Vec<String>> =
                    std::collections::BTreeMap::new();
                let huge_unfiltered_single =
                    single_unfiltered && visible_tables.len() > 20;
                let effective_col_cap = if visible_tables.len() > 20 { col_cap.min(12) } else { col_cap };
                if include_cols && !huge_unfiltered_single {
                    if let Some(pruned) = pruned_opt {
                        for cid in &pruned.pruned_columns {
                            if let Ok((t, c)) = split_table_column(cid) {
                                cols_by_table.entry(t).or_default().push(c);
                            }
                        }
                    } else {
                        for c in &m.columns {
                            if c.is_hidden || c.name.starts_with("RowNumber-") {
                                continue;
                            }
                            let entry = cols_by_table.entry(c.table.clone()).or_default();
                            if entry.len() < effective_col_cap {
                                entry.push(c.name.clone());
                            }
                        }
                    }
                }
                let pruned_m_set: Option<std::collections::HashSet<String>> = pruned_opt.map(|p| {
                    p.pruned_measures.iter().map(|s| s.to_lowercase()).collect()
                });
                let mut visible_measures: Vec<Value> = m
                    .measures
                    .iter()
                    .filter(|x| {
                        !x.is_hidden
                            && pruned_m_set
                                .as_ref()
                                .map(|s| s.contains(&x.name.to_lowercase()))
                                .unwrap_or(true)
                    })
                    .map(|x| {
                        let ov_safety = overlay.as_ref().and_then(|o| {
                            o.metrics.iter().find(|om| {
                                om.bindings.iter().any(|b| {
                                    b.model_id.eq_ignore_ascii_case(&m.model_id)
                                        && b.measure.eq_ignore_ascii_case(&x.name)
                                })
                            })
                        });
                        let effective_additive = ov_safety
                            .map(|om| om.safety.additivity == "additive")
                            .unwrap_or_else(|| crate::dax::is_measure_additive(x));
                        let mut mobj = json!({
                            "name": x.name,
                            "table": x.table,
                            "additive": effective_additive,
                        });
                        if !x.description.trim().is_empty() {
                            mobj["description"] = json!(compact_desc(&x.description));
                        }
                        mobj
                    })
                    .collect();
                let mut measures_truncated = false;
                let measure_count = if let Some(cap) = measure_preview_cap {
                    if visible_measures.len() > cap {
                        visible_measures.truncate(cap);
                        measures_truncated = true;
                    }
                    total_visible_measures
                } else {
                    visible_measures.len()
                };
                let total_visible_tables = visible_tables.len();
                let (out_tables, tables_pruned): (Vec<&str>, bool) =
                    if pruned_opt.is_some() && total_visible_tables > 20 {
                        let mut rel_t: std::collections::HashSet<String> = cols_by_table
                            .keys()
                            .map(|k| k.to_lowercase())
                            .collect();
                        for vm in &visible_measures {
                            if let Some(t) = vm["table"].as_str() {
                                rel_t.insert(t.to_lowercase());
                            }
                        }
                        let narrowed: Vec<&str> = visible_tables
                            .iter()
                            .copied()
                            .filter(|t| rel_t.contains(&t.to_lowercase()))
                            .collect();
                        if !narrowed.is_empty() && narrowed.len() < total_visible_tables {
                            (narrowed, true)
                        } else {
                            (visible_tables, false)
                        }
                    } else {
                        (visible_tables, false)
                    };
                let mut item = json!({
                    "model": m.model_name,
                    "workspace": m.workspace_name,
                    "refresh_gen": m.refresh_gen,
                    "tables": out_tables,
                    "measure_count": measure_count,
                    "measures": visible_measures,
                    "relationship_count": m.relationships.len(),
                });
                if tables_pruned {
                    item["table_count"] = json!(total_visible_tables);
                    item["tables_pruned"] = json!(true);
                }
                if huge_unfiltered_single {
                    item["columns_omitted"] = json!(true);
                }
                if measures_truncated {
                    item["measures_truncated"] = json!(true);
                }
                if !cols_by_table.is_empty() {
                    item["columns_by_table"] = json!(cols_by_table);
                }
                if let Some(pruned) = pruned_opt {
                    item["spotlight_pruned"] = json!(true);
                    item["spotlight_score"] = json!(pruned.top_score);
                    item["token_reduction_pct"] = json!(pruned.token_reduction_pct);
                    if let Some(da) = &pruned.date_axis {
                        item["date_axis"] = json!(da);
                    }
                }
                if let Some(om) = om_opt {
                    item["status"] = json!(om.status);
                    if let Some(dc) = &om.default_date_column {
                        item["default_date_column"] = json!(dc);
                    }
                }
                item
            })
            .collect();

        let ws_filter = workspace.or(self.workspace_filter.as_deref());
        let skipped_models: Vec<SkippedModel> = self
            .last_skipped
            .read()
            .await
            .get(&user_hash)
            .map(|list| {
                list.iter()
                    .filter(|s| {
                        ws_name_matches(&s.workspace, ws_filter)
                            && match &model_needle {
                                Some(n) => s.model.to_lowercase().contains(n),
                                None => true,
                            }
                    })
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();

        let mut out = json!({
            "model_count": compact_models.len(),
            "ontology_loaded": overlay.is_some(),
            "models": compact_models,
            "elapsed_ms": elapsed_ms(t0),
        });
        if !skipped_models.is_empty() {
            out["skipped_models"] = json!(skipped_models);
        }
        if !hits.is_empty() {
            out["matches"] = json!(hits);
        }
        if !ontology_matches.is_empty() {
            out["ontology_matches"] = json!(ontology_matches);
        }
        if !shared_keys.is_empty() && model_needle.is_none() {
            out["auto_shared_keys"] = json!(shared_keys);
        }
        if !parent_chains.is_empty() && model_needle.is_none() {
            out["auto_parent_chains"] = json!(parent_chains);
        }
        if !kpi_conflicts.is_empty() && model_needle.is_none() {
            out["kpi_conflicts"] = json!(kpi_conflicts);
        }
        Ok(out)
    }

    /// Tool 2: `peek` — inspect real live column values, exact min/max range, and distinct count
    /// (user/refresh cached), with pre-flight schema validation and server-side CONTAINSSTRING pushdown.
    pub async fn peek(
        &self,
        model_name: &str,
        table: &str,
        column: &str,
        search: Option<&str>,
        limit: usize,
    ) -> Result<Value> {
        self.peek_inner(model_name, table, column, search, limit, true)
            .await
    }

    async fn peek_inner(
        &self,
        model_name: &str,
        table: &str,
        column: &str,
        search: Option<&str>,
        limit: usize,
        include_full_bounds: bool,
    ) -> Result<Value> {
        let t0 = Instant::now();
        let user_hash = self.fabric.auth().user_hash().await?;
        let (schema, routed_via) = if model_name.trim().is_empty() {
            let models = self.ensure_catalog(false, None).await?;
            if models.len() == 1 {
                (models[0].clone(), Some("catalog:single_model"))
            } else if models.is_empty() {
                bail!("No accessible Fabric Semantic Models found.");
            } else {
                let matching: Vec<&ModelSchema> = models
                    .iter()
                    .filter(|m| {
                        let res = if column.contains('[') || table.trim().is_empty() {
                            resolve_column_spec(m, column)
                        } else if table.contains('[') {
                            let (t, _) = split_table_column(table)
                                .unwrap_or_else(|_| (table.to_string(), String::new()));
                            resolve_schema_column(m, &t, column)
                        } else {
                            resolve_schema_column(m, table, column)
                        };
                        res.is_ok()
                    })
                    .collect();
                if matching.len() == 1 {
                    (matching[0].clone(), Some("catalog:unique_column"))
                } else if matching.len() > 1 {
                    let names: Vec<&str> = matching.iter().map(|m| m.model_name.as_str()).collect();
                    bail!(
                        "Column '{}' matches multiple models ({}). Specify 'model'.",
                        if table.trim().is_empty() { column.to_string() } else { format!("{table}[{column}]") },
                        names.join(", ")
                    );
                } else {
                    let avail: Vec<&str> = models.iter().map(|m| m.model_name.as_str()).take(15).collect();
                    bail!(
                        "Column '{}' not found in any accessible model. Specify 'model' from: {}",
                        if table.trim().is_empty() { column.to_string() } else { format!("{table}[{column}]") },
                        avail.join(", ")
                    );
                }
            }
        } else {
            (self.resolve_model(model_name).await?, None)
        };
        let cap = limit.clamp(1, 200);

        // Pre-flight table/column validation + case canonicalization (< 0.1 ms, zero wasted Fabric HTTP calls)
        // Also gracefully accepts Table[Column] in `column` or `table`, or bare unique column when `table` is empty.
        let (canon_table, canon_col) = if column.contains('[') || table.trim().is_empty() {
            resolve_column_spec(&schema, column)?
        } else if table.contains('[') {
            let (t, _) = split_table_column(table).unwrap_or_else(|_| (table.to_string(), String::new()));
            resolve_schema_column(&schema, &t, column)?
        } else {
            resolve_schema_column(&schema, table, column)?
        };
        let is_bool_col = schema
            .columns
            .iter()
            .find(|c| c.table.eq_ignore_ascii_case(&canon_table) && c.name.eq_ignore_ascii_case(&canon_col))
            .map(|c| {
                let dl = c.data_type.to_lowercase();
                matches!(dl.as_str(), "boolean" | "bool" | "true/false")
            })
            .unwrap_or(false);

        let needle_opt = search.map(str::trim).filter(|s| !s.is_empty());

        // Serve from user/refresh-scoped dimension cache when no search is given OR cached profile is complete (not truncated)
        if let Some(mut cached) = self.cache.get_dim_profile(
            &user_hash,
            &schema.model_id,
            &schema.refresh_gen,
            &canon_table,
            &canon_col,
        ) {
            let is_truncated = cached["truncated"].as_bool().unwrap_or(false);
            let cached_len = cached["values"].as_array().map(|a| a.len()).unwrap_or(0);
            let needs_bounds_upgrade = include_full_bounds
                && is_truncated
                && !is_bool_col
                && cached.get("total_distinct_count").is_none();
            if let Some(needle) = needle_opt {
                if !is_truncated {
                    let nl = needle.to_lowercase();
                    if let Some(vals) = cached["values"].as_array() {
                        let mut filtered: Vec<Value> = vals
                            .iter()
                            .filter(|v| v.to_string().to_lowercase().contains(&nl))
                            .cloned()
                            .collect();
                        sort_peek_values(&mut filtered);
                        filtered.truncate(cap);
                        cached["distinct_sample_count"] = json!(filtered.len());
                        cached["min"] = filtered.first().cloned().unwrap_or(Value::Null);
                        cached["max"] = filtered.last().cloned().unwrap_or(Value::Null);
                        cached["values"] = Value::Array(filtered);
                    }
                    cached["cached"] = json!(true);
                    cached["pushed_search"] = json!(false);
                    if let Some(via) = routed_via {
                        cached["routed_model_via"] = json!(via);
                    }
                    cached["elapsed_ms"] = json!(elapsed_ms(t0));
                    return Ok(cached);
                }
                // High-cardinality (truncated) column with a search term -> fall through to server-side CONTAINSSTRING pushdown!
            } else if (!is_truncated || cached_len >= cap) && !needs_bounds_upgrade {
                if let Some(vals) = cached["values"].as_array().cloned() {
                    let mut sorted = vals;
                    sort_peek_values(&mut sorted);
                    if !is_truncated {
                        cached["min"] = sorted.first().cloned().unwrap_or(Value::Null);
                        cached["max"] = sorted.last().cloned().unwrap_or(Value::Null);
                    }
                    if sorted.len() > cap {
                        sorted.truncate(cap);
                        cached["distinct_sample_count"] = json!(sorted.len());
                    }
                    cached["values"] = Value::Array(sorted);
                }
                cached["cached"] = json!(true);
                cached["pushed_search"] = json!(false);
                if let Some(via) = routed_via {
                    cached["routed_model_via"] = json!(via);
                }
                cached["elapsed_ms"] = json!(elapsed_ms(t0));
                return Ok(cached);
            }
        }

        let qt = quote_table(&canon_table);
        let (dax, pushed_search) = if let Some(needle) = needle_opt {
            (
                format!(
                    "EVALUATE TOPN({cap}, FILTER(VALUES({qt}[{canon_col}]), CONTAINSSTRING({qt}[{canon_col}], {})), {qt}[{canon_col}], ASC) ORDER BY {qt}[{canon_col}] ASC",
                    quote_dax_str(needle)
                ),
                true,
            )
        } else {
            (
                format!(
                    "EVALUATE TOPN({cap}, SUMMARIZE({qt}, {qt}[{canon_col}]), {qt}[{canon_col}], ASC) ORDER BY {qt}[{canon_col}] ASC"
                ),
                false,
            )
        };

        let dax_hash = sha256_hex(&dax);
        let (rows, from_qcache) = if let Some(cached_rows) =
            self.cache
                .get_query_rows(&user_hash, &schema.model_id, &schema.refresh_gen, &dax_hash)
        {
            (cached_rows, true)
        } else {
            let fetched = self
                .fabric
                .execute_dax(&schema.workspace_id, &schema.model_id, &dax)
                .await?;
            let _ = self.cache.put_query_rows(
                &user_hash,
                &schema.model_id,
                &schema.refresh_gen,
                &dax_hash,
                &fetched,
            );
            (fetched, false)
        };

        let mut values: Vec<Value> = Vec::with_capacity(rows.len());
        let mut null_count = 0usize;
        for r in &rows {
            let v = r.values().next().cloned().unwrap_or(Value::Null);
            if v.is_null() {
                null_count += 1;
            } else {
                values.push(v);
            }
        }
        sort_peek_values(&mut values);
        let truncated = rows.len() >= cap;

        let mut col_min = values.first().cloned().unwrap_or(Value::Null);
        let mut col_max = values.last().cloned().unwrap_or(Value::Null);
        let mut total_distinct_count: Option<u64> = None;

        // When a non-search peek is truncated (e.g. Date[Date] or high-cardinality City),
        // fetch exact full-column min, max, and distinct_count once (cached in dim_cache)
        // so date/numeric ranges are never truncated to the TOPN sample window.
        if include_full_bounds && truncated && !pushed_search && !is_bool_col {
            let bounds_dax = format!(
                "EVALUATE ROW(\"min\", MIN({qt}[{canon_col}]), \"max\", MAX({qt}[{canon_col}]), \"distinct_count\", DISTINCTCOUNT({qt}[{canon_col}]))"
            );
            let b_hash = sha256_hex(&bounds_dax);
            let b_rows = if let Some(cr) = self.cache.get_query_rows(
                &user_hash,
                &schema.model_id,
                &schema.refresh_gen,
                &b_hash,
            ) {
                Some(cr)
            } else if let Ok(fetched) = self
                .fabric
                .execute_dax(&schema.workspace_id, &schema.model_id, &bounds_dax)
                .await
            {
                let _ = self.cache.put_query_rows(
                    &user_hash,
                    &schema.model_id,
                    &schema.refresh_gen,
                    &b_hash,
                    &fetched,
                );
                Some(fetched)
            } else {
                None
            };
            if let Some(row) = b_rows.and_then(|mut rs| rs.drain(..).next()) {
                if let Some(v) = find_dax_col(&row, "min").filter(|v| !v.is_null()) {
                    col_min = v;
                }
                if let Some(v) = find_dax_col(&row, "max").filter(|v| !v.is_null()) {
                    col_max = v;
                }
                if let Some(dc) = find_dax_col(&row, "distinct_count").and_then(|v| v.as_u64()) {
                    total_distinct_count = Some(dc);
                }
            }
        }

        let mut profile = json!({
            "model": schema.model_name,
            "table": canon_table,
            "column": canon_col,
            "distinct_sample_count": values.len(),
            "truncated": truncated,
            "pushed_search": pushed_search,
            "has_nulls": null_count > 0,
            "min": col_min,
            "max": col_max,
            "values": values,
            "cached": from_qcache,
            "elapsed_ms": elapsed_ms(t0),
        });
        if let Some(dc) = total_distinct_count {
            profile["total_distinct_count"] = json!(dc);
        }
        if let Some(via) = routed_via {
            profile["routed_model_via"] = json!(via);
        }

        // Only store full (non-search) profiles in dim_cache so filtered subsets never pollute full column profiles
        if !pushed_search {
            let _ = self.cache.put_dim_profile(
                &user_hash,
                &schema.model_id,
                &schema.refresh_gen,
                &canon_table,
                &canon_col,
                &profile,
            );
        }

        Ok(profile)
    }

    /// Tool 3: `query` — execute 1 or many read-only DAX queries in parallel over warm HTTP/2
    /// with automatic same-grain DAX query fusion, in-flight dedupe, and refresh-keyed caching.
    pub async fn query_batch(&self, mut specs: Vec<SingleQuerySpec>) -> Result<Value> {
        let t0 = Instant::now();
        if specs.is_empty() {
            bail!("At least one query specification is required.");
        }
        if specs.len() > 12 {
            bail!("Batch size capped at 12 concurrent queries per call.");
        }
        let all_models = self.ensure_catalog(false, None).await?;
        let conflicts = detect_kpi_conflicts(&all_models);

        let n = specs.len();
        if n == 1 {
            return Ok(self
                .run_one_query(specs.into_iter().next().unwrap(), &conflicts, None)
                .await);
        }

        // Pre-resolve any omitted `model` names before fusion grouping so two model-less slots
        // targeting the same certified/owning model at the same grain fuse into 1 Fabric HTTP call!
        let mut routed_by_idx: std::collections::HashMap<usize, String> =
            std::collections::HashMap::new();
        for (idx, spec) in specs.iter_mut().enumerate() {
            if spec.model.trim().is_empty() && spec.dax.is_none() && !spec.measures.is_empty() {
                if let Ok((schema, via)) = self
                    .resolve_model_for_measures(&spec.measures, &spec.group_by, &spec.filters)
                    .await
                {
                    spec.model = schema.model_name;
                    routed_by_idx.insert(idx, via);
                }
            }
        }

        // Group same-grain, non-TOPN structured queries on the same model so they fuse into 1 HTTP call
        // Canonicalize quotes, casing, bare/shorthand column names, group_by ordering, and filter ordering
        // so semantically identical slices fuse cleanly even when one slot uses shorthand ("Year", "Category").
        let mut groups: std::collections::BTreeMap<String, Vec<(usize, SingleQuerySpec)>> =
            std::collections::BTreeMap::new();
        let mut singles: Vec<(usize, SingleQuerySpec)> = Vec::new();
        for (idx, mut spec) in specs.into_iter().enumerate() {
            if spec.dax.is_none()
                && !spec.measures.is_empty()
                && spec.top.is_none()
                && spec.cross_model_filter.is_none()
            {
                let m_needle = spec.model.trim().to_lowercase();
                let schema_opt = all_models
                    .iter()
                    .find(|m| m.model_name.to_lowercase() == m_needle || m.model_id.to_lowercase() == m_needle);
                if let Some(schema) = schema_opt {
                    for m in &mut spec.measures {
                        if let Some(exact) = self.resolve_measure_name(schema, m).await {
                            *m = exact;
                        }
                    }
                    dedup_ci(&mut spec.measures);
                    for g in &mut spec.group_by {
                        if let Ok((ct, cc)) = resolve_column_spec(schema, g) {
                            *g = format!("{ct}[{cc}]");
                        }
                    }
                    dedup_ci(&mut spec.group_by);
                    for f in &mut spec.filters {
                        if let Ok((ct, cc)) = resolve_column_spec(schema, &f.column) {
                            f.column = format!("{ct}[{cc}]");
                        }
                    }
                    if let Some(sb) = spec.sort_by.as_mut() {
                        if let Some(exact) = self.resolve_measure_name(schema, sb).await {
                            *sb = exact;
                        } else if let Ok((ct, cc)) = resolve_column_spec(schema, sb) {
                            *sb = format!("{ct}[{cc}]");
                        }
                    }
                }
                let mut f_canon: Vec<(String, String, Vec<String>)> = spec
                    .filters
                    .iter()
                    .map(|f| {
                        let col_norm = split_table_column(&f.column)
                            .map(|(t, c)| format!("{}[{}]", t.to_lowercase(), c.to_lowercase()))
                            .unwrap_or_else(|_| f.column.trim().to_lowercase());
                        let op_norm = {
                            let o = f.op.trim().to_lowercase();
                            if o.is_empty() { "is".to_string() } else { o }
                        };
                        let mut vals = f.values.clone();
                        if matches!(op_norm.as_str(), "is" | "is_not") {
                            vals.sort();
                        }
                        (col_norm, op_norm, vals)
                    })
                    .collect();
                f_canon.sort();
                let mut g_canon: Vec<String> = spec
                    .group_by
                    .iter()
                    .map(|g| {
                        split_table_column(g)
                            .map(|(t, c)| format!("{}[{}]", t.to_lowercase(), c.to_lowercase()))
                            .unwrap_or_else(|_| g.trim().to_lowercase())
                    })
                    .collect();
                g_canon.sort();
                let sort_canon = spec.sort_by.as_deref().map(|sb| {
                    split_table_column(sb)
                        .map(|(t, c)| format!("{}[{}]", t.to_lowercase(), c.to_lowercase()))
                        .unwrap_or_else(|_| sb.trim().to_lowercase())
                });
                let key = format!(
                    "{}|{}|{}|{:?}|{}|{}",
                    spec.model.trim().to_lowercase(),
                    g_canon.join(","),
                    serde_json::to_string(&f_canon).unwrap_or_default(),
                    sort_canon,
                    spec.descending,
                    spec.max_rows
                );
                groups.entry(key).or_default().push((idx, spec));
            } else {
                singles.push((idx, spec));
            }
        }

        let mut fused_groups: Vec<Vec<(usize, SingleQuerySpec)>> = Vec::new();
        for (_, mut g) in groups {
            if g.len() >= 2 {
                fused_groups.push(g);
            } else if let Some(item) = g.pop() {
                singles.push(item);
            }
        }

        let conflicts_ref = &conflicts;
        let routed_ref = &routed_by_idx;
        let single_futs = singles.into_iter().map(|(idx, spec)| async move {
            let via = routed_ref.get(&idx).cloned();
            (0usize, vec![(idx, self.run_one_query(spec, conflicts_ref, via).await)])
        });
        let fused_futs = fused_groups.into_iter().map(|group| async move {
            let group_len = group.len();
            let mut merged = group[0].1.clone();
            let mut seen: std::collections::HashSet<String> =
                merged.measures.iter().map(|m| m.to_lowercase()).collect();
            for (_, s) in group.iter().skip(1) {
                for m in &s.measures {
                    if seen.insert(m.to_lowercase()) {
                        merged.measures.push(m.clone());
                    }
                }
            }
            let base = self.run_one_query(merged, conflicts_ref, None).await;
            // Safe partial-failure isolation: if a merged call fails (e.g. one slot had a typo),
            // re-run each slot individually in parallel so valid sibling queries still succeed!
            if !base["ok"].as_bool().unwrap_or(false) {
                let fallback_futs = group.into_iter().map(|(idx, orig)| async move {
                    let via = routed_ref.get(&idx).cloned();
                    (idx, self.run_one_query(orig, conflicts_ref, via).await)
                });
                return (0usize, join_all(fallback_futs).await);
            }
            // Map any resolved ontology synonym ("opex" -> "Total Annual Cost") so projection keeps the resolved column
            let mut syn_map: std::collections::HashMap<String, String> = std::collections::HashMap::new();
            if let Some(rms) = base["resolved_measures"].as_array() {
                for rm in rms {
                    if let (Some(from), Some(to)) = (rm["from"].as_str(), rm["to"].as_str()) {
                        syn_map.insert(from.to_lowercase(), to.to_string());
                    }
                }
            }
            let projected_slots = group
                .into_iter()
                .map(|(idx, orig)| {
                    let mut proj = base.clone();
                    // Project only the columns and measures requested by this slot (case-insensitive + resolved synonyms)
                    let mut keep_lower: std::collections::HashSet<String> = orig
                        .measures
                        .iter()
                        .map(|m| m.to_lowercase())
                        .collect();
                    for m in &orig.measures {
                        if let Some(resolved) = syn_map.get(&m.to_lowercase()) {
                            keep_lower.insert(resolved.to_lowercase());
                        }
                    }
                    for gcol in &orig.group_by {
                        if let Ok((_, c)) = split_table_column(gcol) {
                            keep_lower.insert(c.to_lowercase());
                        }
                        keep_lower.insert(gcol.to_lowercase());
                    }
                    if let Some(rows) = proj["rows"].as_array() {
                        let projected: Vec<Value> = rows
                            .iter()
                            .map(|r| {
                                let Some(obj) = r.as_object() else { return r.clone() };
                                let mut out = Map::new();
                                for (k, v) in obj {
                                    if keep_lower.contains(&k.to_lowercase()) {
                                        out.insert(k.clone(), v.clone());
                                    }
                                }
                                Value::Object(out)
                            })
                            .collect();
                        proj["row_count"] = json!(projected.len());
                        proj["rows"] = Value::Array(projected);
                    }
                    if let Some(sums) = proj.get("returned_rows_sum").and_then(|v| v.as_object()) {
                        let filtered: Map<String, Value> = sums
                            .iter()
                            .filter(|(k, _)| keep_lower.contains(&k.to_lowercase()))
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        if filtered.is_empty() {
                            if let Some(obj) = proj.as_object_mut() {
                                obj.remove("returned_rows_sum");
                            }
                        } else {
                            proj["returned_rows_sum"] = Value::Object(filtered);
                        }
                    }
                    proj["fused"] = json!(true);
                    proj["fused_count"] = json!(group_len);
                    if let Some(via) = routed_ref.get(&idx) {
                        proj["routed_model_via"] = json!(via);
                    }
                    (idx, proj)
                })
                .collect::<Vec<_>>();
            (group_len.saturating_sub(1), projected_slots)
        });

        let (single_out, fused_out) = tokio::join!(join_all(single_futs), join_all(fused_futs));
        let mut results = vec![Value::Null; n];
        let mut fused_calls_saved = 0usize;
        for (saved, batch) in single_out.into_iter().chain(fused_out) {
            fused_calls_saved += saved;
            for (idx, val) in batch {
                results[idx] = val;
            }
        }

        Ok(json!({
            "batch_count": results.len(),
            "fused_calls_saved": fused_calls_saved,
            "elapsed_ms": elapsed_ms(t0),
            "results": results,
        }))
    }

    /// Resolve cross-model keys (with optional cyclic-safe multi-hop parent-chain BFS) into a TREATAS filter.
    /// Auto-resolves omitted `table`/`key_column`/`target_column` from verified `safe_treatas` ontology links
    /// (blocking `steward_only` links) or live shared keys, and auto-detects `parent_column` when `start_id` is set.
    async fn resolve_cross_model_filter(
        &self,
        cmf: &CrossModelFilter,
        target_model: &str,
    ) -> Result<(FilterSpec, Option<String>)> {
        let src = self.resolve_model(&cmf.from_model).await?;
        let dst = self.resolve_model(target_model).await?;
        let user_hash = self.fabric.auth().user_hash().await?;

        let mut table_in = cmf.table.trim().to_string();
        let mut key_in = cmf.key_column.trim().to_string();
        let mut target_in = cmf.target_column.trim().to_string();
        let mut bridged_via: Option<String> = None;

        if table_in.is_empty() || key_in.is_empty() || target_in.is_empty() {
            let mut resolved_bridge: Option<(String, String, String, String)> = None;
            if let Some(ont) = self.cached_ontology().await {
                let mut safe_links: Vec<(&crate::ontology::OntologyLink, &crate::ontology::ColumnRef, &crate::ontology::ColumnRef)> =
                    Vec::new();
                let mut blocked_links: Vec<&crate::ontology::OntologyLink> = Vec::new();
                for l in &ont.links {
                    let pair = if l.from.model_id.eq_ignore_ascii_case(&src.model_id)
                        && l.to.model_id.eq_ignore_ascii_case(&dst.model_id)
                    {
                        Some((&l.from, &l.to))
                    } else if l.to.model_id.eq_ignore_ascii_case(&src.model_id)
                        && l.from.model_id.eq_ignore_ascii_case(&dst.model_id)
                    {
                        Some((&l.to, &l.from))
                    } else {
                        None
                    };
                    if let Some((s_ref, d_ref)) = pair {
                        if l.join_safety == "safe_treatas" {
                            safe_links.push((l, s_ref, d_ref));
                        } else {
                            blocked_links.push(l);
                        }
                    }
                }
                if !safe_links.is_empty() {
                    safe_links.sort_by(|a, b| {
                        let rank = |st: &str| match st {
                            "certified" => 0u8,
                            "auto" => 1u8,
                            _ => 2u8,
                        };
                        rank(&a.0.state).cmp(&rank(&b.0.state)).then_with(|| {
                            b.0.verification
                                .overlap_pct
                                .partial_cmp(&a.0.verification.overlap_pct)
                                .unwrap_or(std::cmp::Ordering::Equal)
                        })
                    });
                    let (best_link, s_ref, d_ref) = safe_links[0];
                    resolved_bridge = Some((
                        s_ref.table.clone(),
                        s_ref.column.clone(),
                        format!("{}[{}]", d_ref.table, d_ref.column),
                        format!("ontology:{}:{}", best_link.state, best_link.join_safety),
                    ));
                } else if !blocked_links.is_empty() {
                    bail!(
                        "Blocked unsafe cross-model join between '{}' and '{}': ontology link '{}' is marked '{}' (cannot auto-bridge safely). Certify the link or provide explicit verified columns.",
                        src.model_name,
                        dst.model_name,
                        blocked_links[0].id,
                        blocked_links[0].join_safety
                    );
                }
            }
            if resolved_bridge.is_none() {
                let shared = discover_shared_keys(&[src.clone(), dst.clone()]);
                if let Some((shared_col, _)) = shared.into_iter().next() {
                    let s_col = src
                        .columns
                        .iter()
                        .find(|c| !c.is_hidden && c.name.eq_ignore_ascii_case(&shared_col));
                    let d_col = dst
                        .columns
                        .iter()
                        .find(|c| !c.is_hidden && c.name.eq_ignore_ascii_case(&shared_col));
                    if let (Some(sc), Some(dc)) = (s_col, d_col) {
                        resolved_bridge = Some((
                            sc.table.clone(),
                            sc.name.clone(),
                            format!("{}[{}]", dc.table, dc.name),
                            "auto_shared_key".to_string(),
                        ));
                    }
                }
            }
            let Some((bt, bk, btarget, via)) = resolved_bridge else {
                bail!(
                    "No verified ontology link or shared key found between '{}' and '{}'. Specify table, key_column, and target_column explicitly.",
                    src.model_name,
                    dst.model_name
                );
            };
            if table_in.is_empty() {
                table_in = bt;
            }
            if key_in.is_empty() {
                key_in = bk;
            }
            if target_in.is_empty() {
                target_in = btarget;
            }
            bridged_via = Some(format!(
                "{}:{}[{}] -> {}:{} ({via})",
                src.model_name, table_in, key_in, dst.model_name, target_in
            ));
        }

        let (canon_table, canon_key) = resolve_schema_column(&src, &table_in, &key_in)?;
        let canon_parent = if let Some(pcol) = cmf.parent_column.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let (_, cp) = resolve_schema_column(&src, &canon_table, pcol)?;
            Some(cp)
        } else if cmf.start_id.as_deref().map(str::trim).filter(|s| !s.is_empty()).is_some() {
            discover_parent_chains(std::slice::from_ref(&src))
                .into_iter()
                .find(|pc| {
                    pc.table.eq_ignore_ascii_case(&canon_table)
                        && pc.key_column.eq_ignore_ascii_case(&canon_key)
                })
                .map(|pc| pc.parent_column)
        } else {
            None
        };
        let mut canon_filters = cmf.filters.clone();
        for f in &mut canon_filters {
            let (ft, fc) = split_table_column(&f.column)?;
            let (ct, cc) = resolve_schema_column(&src, &ft, &fc)?;
            f.column = format!("{ct}[{cc}]");
        }

        let qt = quote_table(&canon_table);
        let dax = if let Some(pcol) = canon_parent.as_deref() {
            format!("EVALUATE SUMMARIZE({qt}, {qt}[{canon_key}], {qt}[{pcol}])")
        } else {
            let mut fargs: Vec<String> = Vec::new();
            for f in &canon_filters {
                if let Some(expr) = build_filter_expr(&src, f)? {
                    fargs.push(expr);
                }
            }
            if fargs.is_empty() {
                format!("EVALUATE SUMMARIZE({qt}, {qt}[{canon_key}])")
            } else {
                format!(
                    "EVALUATE SUMMARIZECOLUMNS({qt}[{canon_key}], {})",
                    fargs.join(", ")
                )
            }
        };

        let dax_hash = sha256_hex(&dax);
        let rows = if let Some(cached) =
            self.cache
                .get_query_rows(&user_hash, &src.model_id, &src.refresh_gen, &dax_hash)
        {
            cached
        } else {
            let fetched = self
                .fabric
                .execute_dax(&src.workspace_id, &src.model_id, &dax)
                .await?;
            let _ = self
                .cache
                .put_query_rows(&user_hash, &src.model_id, &src.refresh_gen, &dax_hash, &fetched);
            fetched
        };

        let resolved: Vec<String> = if let (Some(pcol), Some(start)) =
            (canon_parent.as_deref(), cmf.start_id.as_deref())
        {
            let edges: Vec<(String, String)> = rows
                .iter()
                .filter_map(|r| {
                    let child = val_as_key(r.get(&canon_key)?)?;
                    let parent = val_as_key(r.get(pcol)?)?;
                    Some((parent, child))
                })
                .collect();
            bfs_chain_ids(&edges, start, cmf.max_hops.clamp(1, 12))
        } else {
            let mut set = std::collections::BTreeSet::new();
            for r in &rows {
                if let Some(k) = r.get(&canon_key).and_then(val_as_key) {
                    set.insert(k);
                }
            }
            set.into_iter().collect()
        };

        Ok((
            FilterSpec {
                column: target_in,
                values: resolved,
                op: "is".to_string(),
            },
            bridged_via,
        ))
    }

    async fn run_one_query(
        &self,
        mut spec: SingleQuerySpec,
        conflicts: &[crate::dax::KpiConflict],
        mut routed_model_via: Option<String>,
    ) -> Value {
        let t0 = Instant::now();
        if spec.model.trim().is_empty() {
            if spec.dax.is_some() {
                return json!({
                    "ok": false,
                    "model": "",
                    "error": "Raw DAX queries require 'model' to be specified.",
                    "elapsed_ms": elapsed_ms(t0),
                });
            }
            match self
                .resolve_model_for_measures(&spec.measures, &spec.group_by, &spec.filters)
                .await
            {
                Ok((schema, via)) => {
                    spec.model = schema.model_name;
                    routed_model_via = Some(via);
                }
                Err(e) => {
                    return json!({
                        "ok": false,
                        "model": "",
                        "error": e.to_string(),
                        "elapsed_ms": elapsed_ms(t0),
                    });
                }
            }
        }
        let mut bridged_from: Option<String> = None;
        let mut bridged_via: Option<String> = None;
        if let Some(cmf) = spec.cross_model_filter.clone() {
            match self.resolve_cross_model_filter(&cmf, &spec.model).await {
                Ok((fspec, via)) => {
                    bridged_from = Some(cmf.from_model.clone());
                    bridged_via = via;
                    // Empty cross-model key intersection MUST return 0 rows instead of silently dropping the filter!
                    if fspec.values.is_empty() {
                        let target_name = self
                            .resolve_model(&spec.model)
                            .await
                            .map(|s| s.model_name)
                            .unwrap_or_else(|_| spec.model.clone());
                        let mut empty_resp = json!({
                            "ok": true,
                            "blocked": false,
                            "model": target_name,
                            "bridged_from": bridged_from,
                            "statement": format!(
                                "Cross-model filter from {} matched 0 keys for {}; returned 0 rows safely without querying unfiltered totals.",
                                cmf.from_model, fspec.column
                            ),
                            "cached": false,
                            "deduped": false,
                            "row_count": 0,
                            "rows": [],
                            "resolved_filters": [],
                            "resolved_measures": [],
                            "warnings": [],
                            "elapsed_ms": elapsed_ms(t0),
                        });
                        if let Some(bv) = bridged_via {
                            empty_resp["bridged_via"] = json!(bv);
                        }
                        if let Some(rv) = routed_model_via {
                            empty_resp["routed_model_via"] = json!(rv);
                        }
                        return empty_resp;
                    }
                    spec.filters.push(fspec);
                }
                Err(e) => {
                    return json!({
                        "ok": false,
                        "model": spec.model,
                        "error": format!("cross_model_filter failed: {e}"),
                        "elapsed_ms": elapsed_ms(t0),
                    })
                }
            }
        }
        let schema = match self.resolve_model(&spec.model).await {
            Ok(s) => s,
            Err(e) => return json!({ "ok": false, "model": spec.model, "error": e.to_string() }),
        };
        let user_hash = match self.fabric.auth().user_hash().await {
            Ok(h) => h,
            Err(e) => return json!({ "ok": false, "model": schema.model_name, "error": e.to_string() }),
        };

        let mut warnings = Vec::new();
        let mut group_by_disconnected = false;
        if let Some(status) = self.ontology_model_status(&schema.model_id).await {
            if status == "deprecated" {
                warnings.push(format!(
                    "Model '{}' is marked deprecated in the Virtual Ontology; prefer a certified model if available.",
                    schema.model_name
                ));
            }
        }
        let mut resolved_filters: Vec<Value> = Vec::new();
        let mut resolved_measures: Vec<Value> = Vec::new();
        let (dax, statement) = if let Some(raw_dax) = spec.dax.as_deref() {
            if let Err(e) = validate_readonly_dax(raw_dax, &schema) {
                return json!({
                    "ok": false,
                    "blocked": true,
                    "model": schema.model_name,
                    "error": e.to_string(),
                    "elapsed_ms": elapsed_ms(t0),
                });
            }
            // Enforce certified/overlay non_additive SUM/SUMX blocks even if model DAX was hidden
            if self.ontology_source.is_some() {
                let upper = raw_dax.to_uppercase();
                if upper.contains("SUM(") || upper.contains("SUMX(") {
                    for m in &schema.measures {
                        let bracket = format!("[{}]", m.name.to_uppercase());
                        if upper.contains(&bracket) {
                            if let Some(safety) = self.ontology_metric_safety(&schema.model_id, &m.name).await {
                                if safety.additivity == "non_additive" {
                                    return json!({
                                        "ok": false,
                                        "blocked": true,
                                        "model": schema.model_name,
                                        "error": format!(
                                            "Blocked by ontology safety: '{}' is marked non_additive ({}), so SUM/SUMX is refused.",
                                            m.name, safety.detected_by
                                        ),
                                        "elapsed_ms": elapsed_ms(t0),
                                    });
                                }
                            }
                        }
                    }
                }
            }
            (raw_dax.trim().to_string(), format!("Executed read-only DAX against {}.", schema.model_name))
        } else {
            // Auto-resolve exact casing or unambiguous Virtual Ontology metric synonyms (e.g. "opex" -> "Total Annual Cost")
            // and fail fast (< 0.1 ms, 0 HTTP calls) on unknown measures or columns!
            for m in &mut spec.measures {
                if let Some(exact) = self.resolve_measure_name(&schema, m).await {
                    if exact != *m {
                        resolved_measures.push(json!({ "from": m.clone(), "to": exact.clone() }));
                        if spec.sort_by.as_deref().map(|s| s.eq_ignore_ascii_case(m)).unwrap_or(false) {
                            spec.sort_by = Some(exact.clone());
                        }
                        *m = exact;
                    }
                } else if !schema.measures.is_empty() {
                    let avail: Vec<&str> = schema
                        .measures
                        .iter()
                        .filter(|x| !x.is_hidden)
                        .map(|x| x.name.as_str())
                        .collect();
                    return json!({
                        "ok": false,
                        "model": schema.model_name,
                        "error": format_not_found("Measure", m, &schema.model_name, &avail),
                        "elapsed_ms": elapsed_ms(t0),
                    });
                }
            }
            // Deduplicate canonicalized measures (e.g. ["Sales", "sales"] or synonym + exact name)
            // so SUMMARIZECOLUMNS never fails with HTTP 400 duplicate column name!
            dedup_ci(&mut spec.measures);

            // Pre-flight validate & case-canonicalize group_by and filter columns (supports Table[Column]
            // as well as unambiguous bare column or 'Table Column' shorthand) so fuzzy dim_cache lookups
            // and DAX always match exact schema casing with 0 wasted Fabric HTTP calls
            for g in &mut spec.group_by {
                match resolve_column_spec(&schema, g) {
                    Ok((ct, cc)) => *g = format!("{ct}[{cc}]"),
                    Err(e) => {
                        return json!({
                            "ok": false,
                            "model": schema.model_name,
                            "error": e.to_string(),
                            "elapsed_ms": elapsed_ms(t0),
                        });
                    }
                }
            }
            dedup_ci(&mut spec.group_by);
            for f in &mut spec.filters {
                match resolve_column_spec(&schema, &f.column) {
                    Ok((ct, cc)) => f.column = format!("{ct}[{cc}]"),
                    Err(e) => {
                        return json!({
                            "ok": false,
                            "model": schema.model_name,
                            "error": e.to_string(),
                            "elapsed_ms": elapsed_ms(t0),
                        });
                    }
                }
            }
            if let Some(sb) = spec.sort_by.as_mut() {
                if let Some(exact) = self.resolve_measure_name(&schema, sb).await {
                    *sb = exact;
                } else if let Ok((ct, cc)) = resolve_column_spec(&schema, sb) {
                    *sb = format!("{ct}[{cc}]");
                }
            }

            // Auto-resolve fuzzy string filter spellings against user-scoped dim_cache (<0.1ms, zero extra calls)
            for f in &mut spec.filters {
                if !matches!(f.op.to_lowercase().as_str(), "is" | "is_not") {
                    continue;
                }
                let Ok((ft, fc)) = split_table_column(&f.column) else { continue };
                let Some(prof) = self.cache.get_dim_profile(&user_hash, &schema.model_id, &schema.refresh_gen, &ft, &fc) else {
                    continue;
                };
                let Some(real_vals) = prof["values"].as_array() else { continue };
                let real_strs: Vec<&str> = real_vals.iter().filter_map(|v| v.as_str()).collect();
                for v in &mut f.values {
                    if let Some(mval) = match_filter_value(v, &real_strs) {
                        resolved_filters.push(json!({ "column": f.column, "from": v.clone(), "to": mval }));
                        *v = mval.to_string();
                    }
                }
            }

            // Check active relationship reachability BEFORE hitting Fabric
            let group_reach_warnings = check_reachability(&schema, &spec.measures, &spec.group_by);
            group_by_disconnected = !group_reach_warnings.is_empty();
            let filter_cols: Vec<String> = spec.filters.iter().map(|f| f.column.clone()).collect();
            warnings.extend(group_reach_warnings);
            warnings.extend(check_reachability(&schema, &spec.measures, &filter_cols));

            // Warn if grouping a semi_additive_time measure across a time axis
            let time_groups: Vec<&str> = spec
                .group_by
                .iter()
                .filter(|g| is_time_column(&schema, g))
                .map(String::as_str)
                .collect();
            if !time_groups.is_empty() {
                for mname in &spec.measures {
                    if let Some(safety) = self.ontology_metric_safety(&schema.model_id, mname).await {
                        if safety.additivity == "semi_additive_time" {
                            warnings.push(format!(
                                "Semi-additive over time: '{}' ({}) should not be summed across {}.",
                                mname,
                                safety.detected_by,
                                time_groups.join(", ")
                            ));
                        }
                    }
                }
            }

            // Flag cross-model KPI conflicts so agents never guess silently
            for mname in &spec.measures {
                if let Some(c) = conflicts
                    .iter()
                    .find(|c| c.measure_name.eq_ignore_ascii_case(mname))
                {
                    let others: Vec<_> = c
                        .definitions
                        .iter()
                        .filter(|d| !d.model.eq_ignore_ascii_case(&schema.model_name))
                        .map(|d| format!("{} ({})", d.model, d.expression))
                        .collect();
                    if !others.is_empty() {
                        warnings.push(format!(
                            "KPI conflict: '{}' is also defined differently in {}.",
                            mname,
                            others.join("; ")
                        ));
                    }
                }
            }

            match build_structured_dax(
                &schema,
                &spec.measures,
                &spec.group_by,
                &spec.filters,
                spec.top,
                spec.sort_by.as_deref(),
                spec.descending,
                spec.max_rows,
            ) {
                Ok(pair) => pair,
                Err(e) => return json!({ "ok": false, "model": schema.model_name, "error": e.to_string() }),
            }
        };

        let norm_dax = dax.split_whitespace().collect::<Vec<_>>().join(" ");
        let dax_hash = sha256_hex(&norm_dax);

        // Pre-compute strictly-additive measure names for `returned_rows_sum` (never sums ratios,
        // disconnected tables, or Calculation Groups like Current + YTD + PY + YoY %!)
        let group_by_unsafe_to_sum = spec.dax.is_none()
            && (group_by_disconnected
                || spec.group_by.iter().any(|g| {
                    let tl = split_table_column(g)
                        .map(|(t, _)| t.to_lowercase())
                        .unwrap_or_default();
                    tl.contains("time intelligence")
                        || tl.contains("calculation group")
                        || tl.contains("calc group")
                }));
        let mut additive_measures: Vec<String> = Vec::new();
        if spec.dax.is_none() && !group_by_unsafe_to_sum {
            for mname in &spec.measures {
                let schema_add = schema
                    .measures
                    .iter()
                    .find(|m| m.name.eq_ignore_ascii_case(mname))
                    .map(crate::dax::is_measure_additive)
                    .unwrap_or(false);
                if !schema_add {
                    continue;
                }
                let ont_blocks = self
                    .ontology_metric_safety(&schema.model_id, mname)
                    .await
                    .map(|s| s.additivity != "additive")
                    .unwrap_or(false);
                if !ont_blocks {
                    additive_measures.push(mname.clone());
                }
            }
        }
        let compute_row_sums = |rows: &[Map<String, Value>]| -> Option<Map<String, Value>> {
            if rows.len() <= 1 || additive_measures.is_empty() {
                return None;
            }
            let mut sums = Map::new();
            for mname in &additive_measures {
                let mut total = 0.0f64;
                let mut count = 0usize;
                for r in rows {
                    if let Some(v) = r.get(mname).and_then(|x| x.as_f64()) {
                        total += v;
                        count += 1;
                    }
                }
                if count > 0 {
                    let rounded = (total * 1_000_000.0).round() / 1_000_000.0;
                    sums.insert(mname.clone(), json!(rounded));
                }
            }
            if sums.is_empty() { None } else { Some(sums) }
        };

        let max_rows_cap = spec.max_rows.clamp(1, 10_000);
        let effective_cap = spec.top.unwrap_or(max_rows_cap).clamp(1, 10_000);
        // 1. Check user+model+refresh-scoped cache (< 1 ms hit!)
        if let Some(mut rows) =
            self.cache
                .get_query_rows(&user_hash, &schema.model_id, &schema.refresh_gen, &dax_hash)
        {
            let raw_len = rows.len();
            let raw_dax_truncated = spec.dax.is_some() && raw_len > max_rows_cap;
            if raw_dax_truncated {
                rows.truncate(max_rows_cap);
                warnings.push(format!(
                    "Raw DAX returned {raw_len} rows, truncated to max_rows ({max_rows_cap}). Add TOPN/ORDER BY in DAX or raise max_rows."
                ));
            }
            let row_sums = compute_row_sums(&rows);
            let grouped_truncated = spec.dax.is_none()
                && !spec.group_by.is_empty()
                && rows.len() >= effective_cap;
            if grouped_truncated && spec.top.is_none() {
                warnings.push(format!(
                    "Result hit max_rows cap ({effective_cap}); additional rows were omitted, so returned_rows_sum covers only the returned rows, not the full grand total. Pass top or filters to narrow, or omit group_by for the exact total."
                ));
            }
            let is_truncated = raw_dax_truncated || grouped_truncated;
            let mut resp = json!({
                "ok": true,
                "model": schema.model_name,
                "workspace": schema.workspace_name,
                "refresh_gen": schema.refresh_gen,
                "statement": statement,
                "dax": compact_dax_preview(&norm_dax),
                "cached": true,
                "row_count": rows.len(),
                "rows": rows,
                "elapsed_ms": elapsed_ms(t0),
            });
            if is_truncated {
                resp["truncated"] = json!(true);
            }
            if rows.is_empty()
                && spec.dax.is_none()
                && spec.cross_model_filter.is_none()
                && !spec.filters.is_empty()
            {
                let hints = self.cached_empty_filter_hints(&user_hash, &schema, &spec.filters);
                if !hints.is_empty() {
                    resp["filter_hints"] = json!(hints);
                }
            }
            if let Some(sums) = row_sums {
                resp["returned_rows_sum"] = Value::Object(sums);
            }
            if let Some(bf) = bridged_from {
                resp["bridged_from"] = json!(bf);
            }
            if let Some(bv) = bridged_via {
                resp["bridged_via"] = json!(bv);
            }
            if let Some(rv) = routed_model_via {
                resp["routed_model_via"] = json!(rv);
            }
            if !resolved_filters.is_empty() {
                resp["resolved_filters"] = json!(resolved_filters);
            }
            if !resolved_measures.is_empty() {
                resp["resolved_measures"] = json!(resolved_measures);
            }
            if !warnings.is_empty() {
                resp["warnings"] = json!(warnings);
            }
            return resp;
        }

        // 2. Live execution with in-flight deduplication
        let inflight_key = format!("{}:{}:{}:{}", user_hash, schema.model_id, schema.refresh_gen, dax_hash);
        let fabric = self.fabric.clone();
        let ws_id = schema.workspace_id.clone();
        let model_id = schema.model_id.clone();
        let dax_run = dax.clone();

        let (rows, deduped) = match self
            .cache
            .run_deduped(inflight_key, move || async move {
                fabric.execute_dax(&ws_id, &model_id, &dax_run).await
            })
            .await
        {
            Ok(v) => v,
            Err(e) => {
                return json!({
                    "ok": false,
                    "model": schema.model_name,
                    "dax": compact_dax_preview(&norm_dax),
                    "error": e.to_string(),
                    "warnings": warnings,
                    "elapsed_ms": elapsed_ms(t0),
                })
            }
        };

        // Keep full rows (up to hard 10,000 safety cap) for raw DAX cache storage so a small
        // `max_rows` call (e.g. max_rows=3) never poisons query_cache for later larger `max_rows` calls.
        let cacheable_rows: Vec<Map<String, Value>> = if spec.dax.is_some() {
            rows.into_iter().take(10_000).collect()
        } else {
            rows.into_iter().take(max_rows_cap).collect()
        };
        let raw_len = cacheable_rows.len();
        let raw_dax_truncated = spec.dax.is_some() && raw_len > max_rows_cap;
        let mut capped: Vec<Map<String, Value>> = if raw_dax_truncated {
            cacheable_rows.iter().take(max_rows_cap).cloned().collect()
        } else {
            cacheable_rows.clone()
        };
        let mut final_statement = statement;
        let mut final_norm_dax = norm_dax;
        let mut filter_hints: Vec<Value> = Vec::new();
        let mut healed_from_empty = false;

        // 2b. Lazy zero-row filter recovery (0 overhead when rows > 0):
        //     If a structured filtered query returns 0 rows on a cold dim_cache, peek the string
        //     `is` filter column(s) once (warming dim_cache): auto-heal unique matches like
        //     "2009" -> "CY 2009" or "Cameras" -> "Cameras and camcorders" on Turn 1, or attach
        //     compact `filter_hints` with valid_values when no unique match exists.
        if capped.is_empty()
            && spec.dax.is_none()
            && spec.cross_model_filter.is_none()
            && !spec.filters.is_empty()
        {
            let (healed_filters, new_resolved, hints) = self
                .try_recover_empty_filters(&user_hash, &schema, &spec.filters)
                .await;
            if !new_resolved.is_empty() {
                if let Ok((healed_dax, healed_stmt)) = build_structured_dax(
                    &schema,
                    &spec.measures,
                    &spec.group_by,
                    &healed_filters,
                    spec.top,
                    spec.sort_by.as_deref(),
                    spec.descending,
                    spec.max_rows,
                ) {
                    let h_norm = healed_dax.split_whitespace().collect::<Vec<_>>().join(" ");
                    let h_hash = sha256_hex(&h_norm);
                    let h_rows_opt = if let Some(c_rows) = self.cache.get_query_rows(
                        &user_hash,
                        &schema.model_id,
                        &schema.refresh_gen,
                        &h_hash,
                    ) {
                        Some(c_rows)
                    } else if let Ok(live_rows) = self
                        .fabric
                        .execute_dax(&schema.workspace_id, &schema.model_id, &healed_dax)
                        .await
                    {
                        let h_capped: Vec<Map<String, Value>> = live_rows
                            .into_iter()
                            .take(spec.max_rows.clamp(1, 10_000))
                            .collect();
                        let _ = self.cache.put_query_rows(
                            &user_hash,
                            &schema.model_id,
                            &schema.refresh_gen,
                            &h_hash,
                            &h_capped,
                        );
                        Some(h_capped)
                    } else {
                        None
                    };
                    if let Some(h_capped) = h_rows_opt {
                        capped = h_capped;
                        final_statement = healed_stmt;
                        final_norm_dax = h_norm;
                        resolved_filters.extend(new_resolved);
                        healed_from_empty = true;
                    }
                }
            } else {
                filter_hints = hints;
            }
        }

        if !healed_from_empty {
            let to_store = if spec.dax.is_some() {
                &cacheable_rows
            } else {
                &capped
            };
            let _ = self.cache.put_query_rows(
                &user_hash,
                &schema.model_id,
                &schema.refresh_gen,
                &dax_hash,
                to_store,
            );
        }
        let row_sums = compute_row_sums(&capped);
        if raw_dax_truncated {
            warnings.push(format!(
                "Raw DAX returned {raw_len} rows, truncated to max_rows ({max_rows_cap}). Add TOPN/ORDER BY in DAX or raise max_rows."
            ));
        }
        let grouped_truncated = spec.dax.is_none()
            && !spec.group_by.is_empty()
            && capped.len() >= effective_cap;
        if grouped_truncated && spec.top.is_none() {
            warnings.push(format!(
                "Result hit max_rows cap ({effective_cap}); additional rows were omitted, so returned_rows_sum covers only the returned rows, not the full grand total. Pass top or filters to narrow, or omit group_by for the exact total."
            ));
        }
        let is_truncated = raw_dax_truncated || grouped_truncated;

        let mut resp = json!({
            "ok": true,
            "model": schema.model_name,
            "workspace": schema.workspace_name,
            "refresh_gen": schema.refresh_gen,
            "statement": final_statement,
            "dax": compact_dax_preview(&final_norm_dax),
            "cached": false,
            "row_count": capped.len(),
            "rows": capped,
            "elapsed_ms": elapsed_ms(t0),
        });
        if is_truncated {
            resp["truncated"] = json!(true);
        }
        if deduped {
            resp["deduped"] = json!(true);
        }
        if let Some(sums) = row_sums {
            resp["returned_rows_sum"] = Value::Object(sums);
        }
        if !filter_hints.is_empty() {
            resp["filter_hints"] = json!(filter_hints);
        }
        if let Some(bf) = bridged_from {
            resp["bridged_from"] = json!(bf);
        }
        if let Some(bv) = bridged_via {
            resp["bridged_via"] = json!(bv);
        }
        if let Some(rv) = routed_model_via {
            resp["routed_model_via"] = json!(rv);
        }
        if !resolved_filters.is_empty() {
            resp["resolved_filters"] = json!(resolved_filters);
        }
        if !resolved_measures.is_empty() {
            resp["resolved_measures"] = json!(resolved_measures);
        }
        if !warnings.is_empty() {
            resp["warnings"] = json!(warnings);
        }
        resp
    }

    fn cached_empty_filter_hints(
        &self,
        user_hash: &str,
        schema: &ModelSchema,
        filters: &[FilterSpec],
    ) -> Vec<Value> {
        let mut hints = Vec::new();
        for f in filters.iter().take(3) {
            if !f.op.eq_ignore_ascii_case("is") {
                continue;
            }
            let Ok((ft, fc)) = split_table_column(&f.column) else { continue };
            let Some(prof) = self
                .cache
                .get_dim_profile(user_hash, &schema.model_id, &schema.refresh_gen, &ft, &fc)
            else {
                continue;
            };
            if prof["truncated"].as_bool().unwrap_or(false) {
                continue;
            }
            let Some(vals) = prof["values"].as_array() else { continue };
            let real_strs: Vec<&str> = vals.iter().filter_map(|v| v.as_str()).collect();
            let unmatched: Vec<&String> = f
                .values
                .iter()
                .filter(|v| !real_strs.contains(&v.as_str()))
                .collect();
            if !unmatched.is_empty() && !real_strs.is_empty() {
                hints.push(json!({
                    "column": f.column,
                    "unmatched": unmatched,
                    "valid_values": real_strs.into_iter().take(15).collect::<Vec<_>>(),
                }));
            }
        }
        hints
    }

    async fn try_recover_empty_filters(
        &self,
        user_hash: &str,
        schema: &ModelSchema,
        filters: &[FilterSpec],
    ) -> (Vec<FilterSpec>, Vec<Value>, Vec<Value>) {
        let mut healed = filters.to_vec();
        let mut resolved = Vec::new();
        let mut hints = Vec::new();

        for f in healed.iter_mut().take(3) {
            if !f.op.eq_ignore_ascii_case("is") {
                continue;
            }
            let Ok((ft, fc)) = split_table_column(&f.column) else { continue };
            let is_str_col = schema
                .columns
                .iter()
                .find(|c| c.table.eq_ignore_ascii_case(&ft) && c.name.eq_ignore_ascii_case(&fc))
                .map(|c| matches!(c.data_type.to_lowercase().as_str(), "string" | "text"))
                .unwrap_or(false);
            if !is_str_col {
                continue;
            }
            let prof = if let Some(cached) = self
                .cache
                .get_dim_profile(user_hash, &schema.model_id, &schema.refresh_gen, &ft, &fc)
            {
                cached
            } else {
                match self.peek_inner(&schema.model_name, &ft, &fc, None, 50, false).await {
                    Ok(p) => p,
                    Err(_) => continue,
                }
            };
            let truncated = prof["truncated"].as_bool().unwrap_or(false);
            let real_strs: Vec<String> = prof["values"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToString::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let real_refs: Vec<&str> = real_strs.iter().map(String::as_str).collect();
            let mut unmatched: Vec<String> = Vec::new();
            let mut suggested: Vec<String> = Vec::new();

            for v in &mut f.values {
                if real_refs.contains(&v.as_str()) {
                    continue;
                }
                if !truncated {
                    if let Some(mval) = match_filter_value(v, &real_refs) {
                        resolved.push(json!({ "column": f.column, "from": v.clone(), "to": mval }));
                        *v = mval.to_string();
                        continue;
                    }
                    unmatched.push(v.clone());
                } else {
                    // High-cardinality column: run bounded server-side CONTAINSSTRING peek
                    if let Ok(sp) = self.peek_inner(&schema.model_name, &ft, &fc, Some(v), 15, false).await {
                        let svals: Vec<String> = sp["values"]
                            .as_array()
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(|x| x.as_str().map(ToString::to_string))
                                    .collect()
                            })
                            .unwrap_or_default();
                        if svals.len() == 1 {
                            resolved.push(json!({ "column": f.column, "from": v.clone(), "to": svals[0] }));
                            *v = svals[0].clone();
                            continue;
                        }
                        if !svals.is_empty() {
                            unmatched.push(v.clone());
                            for sv in svals.into_iter().take(10) {
                                if !suggested.contains(&sv) {
                                    suggested.push(sv);
                                }
                            }
                            continue;
                        }
                    }
                    unmatched.push(v.clone());
                }
            }
            if !unmatched.is_empty() {
                let valid = if !suggested.is_empty() {
                    suggested
                } else {
                    real_strs.into_iter().take(15).collect()
                };
                if !valid.is_empty() {
                    hints.push(json!({
                        "column": f.column,
                        "unmatched": unmatched,
                        "valid_values": valid,
                    }));
                }
            }
        }
        (healed, resolved, hints)
    }

    /// Tool 4: `explain` — single-shot parallel top-drivers breakdown, period-over-period variance
    /// attribution (`compare_filters`), non-additive guard (+ math check), and why-is-this-blank diagnosis.
    pub async fn explain(
        &self,
        model_name: &str,
        measure_name: &str,
        mut filters: Vec<FilterSpec>,
        mut compare_filters: Vec<FilterSpec>,
        decompose_by: Option<&str>,
        top_k: usize,
    ) -> Result<Value> {
        let t0 = Instant::now();
        let (schema, routed_model_via) = if model_name.trim().is_empty() {
            let group_slice: Vec<String> = decompose_by
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .into_iter()
                .collect();
            let mut all_f = filters.clone();
            all_f.extend(compare_filters.iter().cloned());
            let (s, via) = self
                .resolve_model_for_measures(
                    &[measure_name.to_string()],
                    &group_slice,
                    &all_f,
                )
                .await?;
            (s, Some(via))
        } else {
            (self.resolve_model(model_name).await?, None)
        };
        let target_name = self
            .resolve_measure_name(&schema, measure_name)
            .await
            .unwrap_or_else(|| measure_name.to_string());
        let measure = schema
            .measures
            .iter()
            .find(|m| m.name.eq_ignore_ascii_case(&target_name))
            .ok_or_else(|| {
                let avail: Vec<&str> = schema
                    .measures
                    .iter()
                    .filter(|x| !x.is_hidden)
                    .map(|x| x.name.as_str())
                    .collect();
                anyhow!("{}", format_not_found("Measure", measure_name, &schema.model_name, &avail))
            })?
            .clone();

        // Pre-flight validate & case-canonicalize filters, compare_filters, and decompose_by (0 wasted HTTP calls on typos)
        for f in filters.iter_mut().chain(compare_filters.iter_mut()) {
            let (ct, cc) = resolve_column_spec(&schema, &f.column)?;
            f.column = format!("{ct}[{cc}]");
        }
        let canon_decompose = if let Some(col) = decompose_by.map(str::trim).filter(|s| !s.is_empty()) {
            let (ct, cc) = resolve_column_spec(&schema, col)?;
            Some(format!("{}[{}]", quote_table(&ct), cc))
        } else {
            None
        };

        // 1. Re-derive current (and optional comparison) cell value in parallel
        let cell_spec = SingleQuerySpec {
            model: schema.model_name.clone(),
            measures: vec![measure.name.clone()],
            filters: filters.clone(),
            ..Default::default()
        };
        let (cell_res, prev_res_opt) = if compare_filters.is_empty() {
            (self.run_one_query(cell_spec, &[], None).await, None)
        } else {
            let prev_spec = SingleQuerySpec {
                model: schema.model_name.clone(),
                measures: vec![measure.name.clone()],
                filters: compare_filters.clone(),
                ..Default::default()
            };
            let (c, p) = tokio::join!(
                self.run_one_query(cell_spec, &[], None),
                self.run_one_query(prev_spec, &[], None)
            );
            (c, Some(p))
        };
        let cell_val = cell_res["rows"]
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(|r| r.as_object())
            .and_then(|o| o.values().next())
            .cloned()
            .unwrap_or(Value::Null);
        let prev_val = prev_res_opt
            .as_ref()
            .and_then(|r| r["rows"].as_array())
            .and_then(|arr| arr.first())
            .and_then(|r| r.as_object())
            .and_then(|o| o.values().next())
            .cloned()
            .unwrap_or(Value::Null);

        let mut explain_resolved_filters: Vec<Value> = Vec::new();
        for src in std::iter::once(&cell_res).chain(prev_res_opt.iter()) {
            if let Some(arr) = src["resolved_filters"].as_array() {
                for item in arr {
                    if !explain_resolved_filters.contains(item) {
                        explain_resolved_filters.push(item.clone());
                    }
                }
            }
        }
        let attach_route = |mut v: Value| -> Value {
            if let Some(ref via) = routed_model_via {
                v["routed_model_via"] = json!(via);
            }
            if !explain_resolved_filters.is_empty() {
                v["resolved_filters"] = json!(explain_resolved_filters);
            }
            v
        };

        // 2. If blank/null, run parallel leave-one-out why-is-this-blank diagnosis!
        if cell_val.is_null() {
            let filter_cols: Vec<String> = filters.iter().map(|f| f.column.clone()).collect();
            let reach_warnings = check_reachability(&schema, std::slice::from_ref(&measure.name), &filter_cols);
            let mut checks = Vec::new();
            checks.push(json!({
                "check": "relationship_path",
                "status": if reach_warnings.is_empty() { "ok" } else { "likely_cause" },
                "finding": if reach_warnings.is_empty() {
                    "All filter tables have active relationship paths to this measure.".to_string()
                } else {
                    reach_warnings.join(" ")
                }
            }));

            let mut culprit_filters: Vec<Value> = Vec::new();
            if filters.is_empty() {
                checks.push(json!({
                    "check": "filters_remove_all_rows",
                    "status": "ok",
                    "finding": "No explicit filters were applied; the underlying table may be empty or filtered by RLS."
                }));
            } else {
                // Fire unfiltered baseline + leave-one-out probes concurrently in one parallel wave
                let base_spec = SingleQuerySpec {
                    model: schema.model_name.clone(),
                    measures: vec![measure.name.clone()],
                    ..Default::default()
                };
                let loo_futs = (0..filters.len().min(6)).map(|drop_idx| {
                    let reduced: Vec<FilterSpec> = filters
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| *i != drop_idx)
                        .map(|(_, f)| f.clone())
                        .collect();
                    let spec = SingleQuerySpec {
                        model: schema.model_name.clone(),
                        measures: vec![measure.name.clone()],
                        filters: reduced,
                        ..Default::default()
                    };
                    async move { (drop_idx, self.run_one_query(spec, &[], None).await) }
                });
                let (base_res, loo_results) = if filters.len() >= 2 {
                    tokio::join!(self.run_one_query(base_spec, &[], None), join_all(loo_futs))
                } else {
                    (self.run_one_query(base_spec, &[], None).await, Vec::new())
                };
                let base_val = first_cell_value(&base_res);

                if base_val.is_null() {
                    checks.push(json!({
                        "check": "filters_remove_all_rows",
                        "status": "ok",
                        "unfiltered_value": Value::Null,
                        "finding": "Measure is still blank even with all filters removed; underlying fact rows may be empty or restricted by RLS."
                    }));
                } else if filters.len() == 1 {
                    let f = &filters[0];
                    culprit_filters.push(json!({
                        "column": f.column,
                        "op": f.op,
                        "values": f.values,
                        "restored_value": base_val,
                    }));
                    checks.push(json!({
                        "check": "filters_remove_all_rows",
                        "status": "likely_cause",
                        "unfiltered_value": base_val,
                        "finding": format!(
                            "Filter '{} {} [{}]' removed all rows; removing it restores {}. Check exact spellings with `peek`.",
                            f.column,
                            f.op,
                            f.values.join(", "),
                            base_val
                        )
                    }));
                } else {
                    for (idx, res) in loo_results {
                        let v = first_cell_value(&res);
                        if !v.is_null() {
                            let f = &filters[idx];
                            culprit_filters.push(json!({
                                "column": f.column,
                                "op": f.op,
                                "values": f.values,
                                "restored_value": v,
                            }));
                        }
                    }
                    let finding = if culprit_filters.is_empty() {
                        format!(
                            "Unfiltered total is {}, so the combination of {} filters has no overlapping rows.",
                            base_val,
                            filters.len()
                        )
                    } else {
                        let cols_str: Vec<String> = culprit_filters
                            .iter()
                            .filter_map(|c| c["column"].as_str().map(ToString::to_string))
                            .collect();
                        format!(
                            "Removing filter(s) [{}] restores a non-blank value (unfiltered total: {}). Check exact spellings with `peek`.",
                            cols_str.join(", "),
                            base_val
                        )
                    };
                    checks.push(json!({
                        "check": "filters_remove_all_rows",
                        "status": "likely_cause",
                        "unfiltered_value": base_val,
                        "finding": finding,
                    }));
                }
            }
            // Enrich culprit_filters with up to 12 real valid_values in parallel (from user-scoped cache or 1 fast peek)
            // so AI agents never need an extra turn calling `peek` to explain valid spellings!
            if !culprit_filters.is_empty() {
                let peek_futs = culprit_filters.iter().enumerate().map(|(i, cf)| {
                    let col = cf["column"].as_str().unwrap_or("").to_string();
                    let mname = schema.model_name.clone();
                    async move {
                        let vals = if let Ok((t, c)) = split_table_column(&col) {
                            self.peek_inner(&mname, &t, &c, None, 12, false)
                                .await
                                .ok()
                                .and_then(|p| p.get("values").cloned())
                        } else {
                            None
                        };
                        (i, vals)
                    }
                });
                for (i, vals_opt) in join_all(peek_futs).await {
                    if let Some(vals) = vals_opt {
                        culprit_filters[i]["valid_values"] = vals;
                    }
                }
            }
            checks.push(json!({
                "check": "rls_advisory",
                "status": "info",
                "finding": "Query ran live under your Microsoft Entra identity, so Row-Level Security filters apply automatically."
            }));
            return Ok(attach_route(json!({
                "model": schema.model_name,
                "measure": measure.name,
                "expression": measure.expression,
                "additive": crate::dax::is_measure_additive(&measure),
                "value": Value::Null,
                "culprit_filters": culprit_filters,
                "blank_diagnosis": checks,
                "elapsed_ms": elapsed_ms(t0),
            })));
        }

        // 2b. Short-circuit non-numeric text/date/boolean measures (0 wasted breakdown HTTP calls)
        if !cell_val.is_number() {
            return Ok(attach_route(json!({
                "model": schema.model_name,
                "measure": measure.name,
                "expression": measure.expression,
                "additive": false,
                "value": cell_val,
                "contributors": {
                    "skipped": true,
                    "reason": format!(
                        "'{}' returned a non-numeric value; driver share decomposition only applies to numeric measures.",
                        measure.name
                    )
                },
                "elapsed_ms": elapsed_ms(t0),
            })));
        }

        // 3. Refuse misleading sum-of-parts breakdown on non-additive ratios/distinct counts (model OR ontology overlay)
        //    and block time-axis breakdown on semi_additive_time measures!
        let ont_safety = self.ontology_metric_safety(&schema.model_id, &measure.name).await;
        let overlay_non_additive = ont_safety
            .as_ref()
            .map(|s| s.additivity == "non_additive")
            .unwrap_or(false);
        let overlay_semi_additive_time = ont_safety
            .as_ref()
            .map(|s| s.additivity == "semi_additive_time")
            .unwrap_or(false);
        if overlay_semi_additive_time {
            if let Some(col) = canon_decompose.as_deref() {
                if is_time_column(&schema, col) {
                    return Ok(attach_route(json!({
                        "model": schema.model_name,
                        "measure": measure.name,
                        "expression": measure.expression,
                        "additive": false,
                        "additivity": "semi_additive_time",
                        "value": cell_val,
                        "contributors": {
                            "skipped": true,
                            "additive_check": "semi_additive_time_axis",
                            "reason": format!(
                                "'{}' is semi_additive_time ({}). Breakdown shares across time column '{}' are refused; break down by an entity dimension instead.",
                                measure.name,
                                ont_safety.as_ref().map(|s| s.detected_by.as_str()).unwrap_or("steward"),
                                col
                            )
                        },
                        "elapsed_ms": elapsed_ms(t0),
                    })));
                }
            }
        }
        if !crate::dax::is_measure_additive(&measure) || overlay_non_additive {
            let reason = if overlay_non_additive {
                format!(
                    "'{}' is marked non_additive in the Virtual Ontology ({}). Parts do not sum to the total, so driver shares are refused.",
                    measure.name,
                    ont_safety.as_ref().map(|s| s.detected_by.as_str()).unwrap_or("steward")
                )
            } else {
                let source = if measure.expression.trim().is_empty() {
                    "auto-detected from measure name/description".to_string()
                } else {
                    format!("auto-detected from DAX: {}", measure.expression)
                };
                format!(
                    "'{}' is non-additive ({}). Parts do not sum to the total, so driver shares are refused to prevent misleading numbers.",
                    measure.name, source
                )
            };
            let mut out = json!({
                "model": schema.model_name,
                "measure": measure.name,
                "expression": measure.expression,
                "additive": false,
                "value": cell_val,
                "contributors": {
                    "skipped": true,
                    "reason": reason
                },
                "elapsed_ms": elapsed_ms(t0),
            });
            if !compare_filters.is_empty() {
                let (cur, prev) = (cell_val.as_f64().unwrap_or(0.0), prev_val.as_f64().unwrap_or(0.0));
                out["comparison"] = json!({
                    "previous_value": prev_val,
                    "delta": ((cur - prev) * 10000.0).round() / 10000.0,
                });
            }
            return Ok(attach_route(out));
        }

        // 4. Single-shot parallel top-driver fan-out across candidate dimensions!
        let k = top_k.clamp(1, 25);
        let explicit_decompose = canon_decompose.is_some();
        let candidates: Vec<String> = if let Some(col) = canon_decompose {
            vec![col]
        } else {
            // Skip columns already pinned to a single value by `filters` (they would only echo 1 row at 100%!)
            let pinned_cols: std::collections::HashSet<String> = filters
                .iter()
                .filter(|f| {
                    let op = f.op.trim().to_lowercase();
                    (op.is_empty() || op == "is") && f.values.len() == 1
                })
                .filter(|f| {
                    if compare_filters.is_empty() {
                        true
                    } else {
                        compare_filters.iter().any(|cf| {
                            let cop = cf.op.trim().to_lowercase();
                            (cop.is_empty() || cop == "is")
                                && cf.column.eq_ignore_ascii_case(&f.column)
                                && cf.values.len() == 1
                                && cf.values[0].eq_ignore_ascii_case(&f.values[0])
                        })
                    }
                })
                .map(|f| f.column.to_lowercase())
                .collect();
            // Star-schema topology: conformed dimension tables sit on the `to_table` ("one") side
            // of active relationships (`in_degree > 0`), whereas fact/simulation tables have `in_degree == 0`.
            let mut in_degree: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
            for r in &schema.relationships {
                if r.is_active {
                    *in_degree.entry(r.to_table.to_lowercase()).or_insert(0) += 1;
                }
            }
            let has_non_time_star_dims = schema.columns.iter().any(|c| {
                let dl = c.data_type.to_lowercase();
                if c.is_hidden || c.is_key || !(dl == "string" || dl == "text") {
                    return false;
                }
                let tl = c.table.to_lowercase();
                in_degree.get(&tl).copied().unwrap_or(0) > 0
                    && !is_time_column(&schema, &format!("{}[{}]", quote_table(&c.table), c.name))
            });
            let mut ranked: Vec<(u8, usize, String, String, String)> = schema
                .columns
                .iter()
                .filter(|c| {
                    let dl = c.data_type.to_lowercase();
                    let nl = c.name.to_lowercase();
                    let is_noisy_text = [
                        "note", "audit", "comment", "desc", "log", "memo", "email", "phone",
                        "url", "uri", "address", "json", "xml", "hash", "guid", "uuid", "token",
                        "path", "batch",
                    ]
                    .iter()
                    .any(|kw| nl.contains(kw));
                    !c.is_hidden
                        && !c.is_key
                        && !is_noisy_text
                        && (dl == "string" || dl == "text")
                        && !nl.ends_with("id")
                        && !nl.ends_with("identifier")
                        && !nl.ends_with("key")
                        && !nl.ends_with("code")
                        && !nl.ends_with("number")
                        && !pinned_cols.contains(&format!("{}[{}]", c.table, c.name).to_lowercase())
                })
                .filter_map(|c| {
                    let col = format!("{}[{}]", quote_table(&c.table), c.name);
                    let is_time = is_time_column(&schema, &col);
                    if (overlay_semi_additive_time || !compare_filters.is_empty()) && is_time {
                        return None;
                    }
                    if !check_reachability(&schema, std::slice::from_ref(&measure.name), std::slice::from_ref(&col)).is_empty() {
                        return None;
                    }
                    let tl = c.table.to_lowercase();
                    let nl = c.name.to_lowercase();
                    let tbl_in_deg = in_degree.get(&tl).copied().unwrap_or(0);
                    let is_dim = !c.table.eq_ignore_ascii_case(&measure.table)
                        && (!has_non_time_star_dims || tbl_in_deg > 0);
                    let is_primary_exec = matches!(nl.as_str(), "region" | "category" | "segment" | "department")
                        || nl.ends_with(" category")
                        || nl.ends_with("_category")
                        || nl.ends_with(" category name")
                        || nl.ends_with(" region")
                        || nl.ends_with(" segment")
                        || nl.ends_with(" department");
                    let is_secondary_exec = matches!(
                        nl.as_str(),
                        "channel"
                            | "country"
                            | "state"
                            | "brand"
                            | "subcategory"
                            | "division"
                            | "type"
                            | "kind"
                            | "sku"
                            | "status"
                            | "group"
                            | "group_name"
                            | "vendor"
                            | "merchant"
                            | "supplier"
                            | "product"
                            | "store"
                            | "territory"
                            | "team"
                            | "location"
                            | "continent"
                            | "class"
                            | "cost center"
                            | "cost_center"
                            | "expense type"
                            | "expense_type"
                            | "business unit"
                            | "business_unit"
                            | "workspace name"
                            | "capacity name"
                            | "operation name"
                    ) || nl.ends_with(" type")
                        || nl.ends_with("_type")
                        || nl.ends_with(" type name")
                        || nl.ends_with(" kind")
                        || nl.ends_with("_kind")
                        || nl.ends_with(" state")
                        || nl.ends_with(" state name")
                        || nl.ends_with(" status")
                        || nl.ends_with(" status name")
                        || nl.ends_with(" group")
                        || nl.ends_with(" brand");
                    let is_high_card_name = nl.ends_with("name")
                        && !is_primary_exec
                        && !is_secondary_exec
                        && !nl.contains("month")
                        && !nl.contains("day");
                    let prio = if is_time {
                        6
                    } else {
                        match (is_dim, is_primary_exec, is_secondary_exec, is_high_card_name) {
                            (true, true, _, _) => 0,
                            (true, false, true, _) => 1,
                            (true, false, false, false) => 2,
                            (false, true, _, _) | (false, false, true, _) => 3,
                            (true, false, false, true) => 4,
                            _ => 5,
                        }
                    };
                    Some((prio, tbl_in_deg, tl, dim_concept(&c.name), col))
                })
                .collect();
            ranked.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)).then(a.4.cmp(&b.4)));
            // Never let time columns (e.g. Dates[Day Name]) hijack single-period driver explains
            // when any non-time business dimension exists
            let ranked: Vec<(u8, usize, String, String, String)> = if ranked.iter().any(|r| r.0 < 6) {
                ranked.into_iter().filter(|r| r.0 < 6).collect()
            } else {
                ranked
            };
            // Pick 1 executive dimension (prio <= 1) per distinct table AND distinct concept first
            // (so 3-4 duplicate Region columns across tables never starve Workspace/Item/SKU/Category),
            // then remaining executive dimensions with distinct concepts, before falling back.
            let mut cols: Vec<String> = Vec::with_capacity(4);
            let mut used_tables: std::collections::HashSet<String> = std::collections::HashSet::new();
            let mut used_concepts: std::collections::HashSet<String> = std::collections::HashSet::new();
            for (prio, _, tbl, concept, col) in &ranked {
                if cols.len() >= 4 || *prio > 1 {
                    break;
                }
                if !used_tables.contains(tbl) && !used_concepts.contains(concept) {
                    used_tables.insert(tbl.clone());
                    used_concepts.insert(concept.clone());
                    cols.push(col.clone());
                }
            }
            for (prio, _, tbl, concept, col) in &ranked {
                if cols.len() >= 4 || *prio > 1 {
                    break;
                }
                if !cols.contains(col) && used_concepts.insert(concept.clone()) {
                    used_tables.insert(tbl.clone());
                    cols.push(col.clone());
                }
            }
            for (_, _, tbl, concept, col) in &ranked {
                if cols.len() >= 4 {
                    break;
                }
                if !cols.contains(col) && !used_tables.contains(tbl) && !used_concepts.contains(concept) {
                    used_tables.insert(tbl.clone());
                    used_concepts.insert(concept.clone());
                    cols.push(col.clone());
                }
            }
            for (_, _, _, _, col) in ranked {
                if cols.len() >= 4 {
                    break;
                }
                if !cols.contains(&col) {
                    cols.push(col);
                }
            }
            if cols.is_empty() {
                if let Some(c) = schema.columns.iter().find(|c| !c.is_hidden) {
                    cols.push(format!("{}[{}]", quote_table(&c.table), c.name));
                }
            }
            cols
        };

        let total_num = cell_val.as_f64().unwrap_or(0.0);

        // 4a. Period-over-period variance driver attribution when `compare_filters` is provided!
        if !compare_filters.is_empty() {
            let prev_is_blank = prev_val.is_null();
            let prev_num = prev_val.as_f64().unwrap_or(0.0);
            let total_delta = total_num - prev_num;
            let total_delta_pct = if prev_num.abs() > 1e-9 {
                Some(((total_delta / prev_num) * 1000.0).round() / 10.0)
            } else {
                None
            };
            let var_cap = (k * 4).clamp(20, 100);
            let var_futs = candidates.iter().map(|dim| {
                let s_cur = SingleQuerySpec {
                    model: schema.model_name.clone(),
                    measures: vec![measure.name.clone()],
                    group_by: vec![dim.clone()],
                    filters: filters.clone(),
                    top: Some(var_cap),
                    sort_by: Some(measure.name.clone()),
                    descending: total_num >= 0.0,
                    max_rows: var_cap,
                    ..Default::default()
                };
                let s_prev = SingleQuerySpec {
                    model: schema.model_name.clone(),
                    measures: vec![measure.name.clone()],
                    group_by: vec![dim.clone()],
                    filters: compare_filters.clone(),
                    top: Some(var_cap),
                    sort_by: Some(measure.name.clone()),
                    descending: prev_num >= 0.0,
                    max_rows: var_cap,
                    ..Default::default()
                };
                async move {
                    if prev_is_blank {
                        // Comparison total is already blank/null: skip wasted per-dimension comparison queries
                        let rc = self.run_one_query(s_cur, &[], None).await;
                        (dim.clone(), rc, json!({ "ok": true, "rows": [] }))
                    } else {
                        let (rc, rp) = tokio::join!(
                            self.run_one_query(s_cur, &[], None),
                            self.run_one_query(s_prev, &[], None)
                        );
                        (dim.clone(), rc, rp)
                    }
                }
            });
            let var_results = join_all(var_futs).await;

            let mut best_dim = String::new();
            let mut best_abs_cov = -1.0f64;
            let mut best_drivers: Vec<Value> = Vec::new();
            let mut alternatives: Vec<String> = Vec::new();
            let mut all_dims: Vec<(f64, String, Vec<Value>)> = Vec::new();

            for (dim, rc, rp) in var_results {
                if !rc["ok"].as_bool().unwrap_or(false) && !rp["ok"].as_bool().unwrap_or(false) {
                    continue;
                }
                let (_, col_only) = split_table_column(&dim).unwrap_or_else(|_| (String::new(), dim.clone()));
                let mut map: std::collections::BTreeMap<String, (f64, f64)> = std::collections::BTreeMap::new();
                if let Some(rows) = rc["rows"].as_array() {
                    for r in rows {
                        let key = r.get(&col_only).and_then(val_as_key).unwrap_or_else(|| "(Blank)".into());
                        let v = r.get(&measure.name).and_then(|x| x.as_f64()).unwrap_or(0.0);
                        map.entry(key).or_insert((0.0, 0.0)).0 += v;
                    }
                }
                if let Some(rows) = rp["rows"].as_array() {
                    for r in rows {
                        let key = r.get(&col_only).and_then(val_as_key).unwrap_or_else(|| "(Blank)".into());
                        let v = r.get(&measure.name).and_then(|x| x.as_f64()).unwrap_or(0.0);
                        map.entry(key).or_insert((0.0, 0.0)).1 += v;
                    }
                }
                if map.is_empty() {
                    continue;
                }
                // Skip filter-insensitive dimensions (e.g. CALCULATE-overwritten Status/State columns
                // that repeat the exact grand total on every row) so they never hijack YoY explain!
                if !explicit_decompose && map.len() >= 2 && (total_num.abs() > 1e-9 || prev_num.abs() > 1e-9) {
                    let repeats_both = map.values().all(|&(cur, prev)| {
                        let cur_same = total_num.abs() <= 1e-9
                            || ((cur - total_num).abs() / total_num.abs()) <= 0.001;
                        let prev_same = prev_num.abs() <= 1e-9
                            || ((prev - prev_num).abs() / prev_num.abs()) <= 0.001;
                        cur_same && prev_same
                    });
                    if repeats_both {
                        continue;
                    }
                }
                let mut rows_v: Vec<(f64, Value)> = map
                    .into_iter()
                    .map(|(member, (cur, prev))| {
                        let d = ((cur - prev) * 100.0).round() / 100.0;
                        let dpct = if prev.abs() > 1e-9 {
                            Some(((d / prev) * 1000.0).round() / 10.0)
                        } else {
                            None
                        };
                        let contrib = if total_delta.abs() > 1e-9 {
                            ((d / total_delta) * 1000.0).round() / 10.0
                        } else {
                            0.0
                        };
                        (
                            d.abs(),
                            json!({
                                "member": member,
                                "current": (cur * 100.0).round() / 100.0,
                                "previous": (prev * 100.0).round() / 100.0,
                                "delta": d,
                                "delta_pct": dpct,
                                "contribution_to_change_pct": contrib,
                            }),
                        )
                    })
                    .collect();
                rows_v.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
                let top_sum: f64 = rows_v.iter().take(k).map(|x| x.0).sum();
                let cov = top_sum / total_delta.abs().max(1.0)
                    + if rows_v.len() >= 2 && rows_v.len() <= 12 {
                        0.2
                    } else if rows_v.len() == 1 {
                        -0.5
                    } else {
                        0.0
                    };
                let top_rows: Vec<Value> = rows_v.into_iter().take(k).map(|x| x.1).collect();
                alternatives.push(dim.clone());
                all_dims.push((cov, dim.clone(), top_rows.clone()));
                if cov > best_abs_cov {
                    best_abs_cov = cov;
                    best_dim = dim;
                    best_drivers = top_rows;
                }
            }
            alternatives.retain(|d| d != &best_dim);
            all_dims.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
            let other_dimensions: Vec<Value> = all_dims
                .into_iter()
                .filter(|(_, d, _)| d != &best_dim)
                .take(3)
                .map(|(_, d, rs)| json!({ "dimension": d, "top_rows": rs.into_iter().take(3).collect::<Vec<_>>() }))
                .collect();

            let mut vd = json!({
                "dimension": best_dim,
                "rows": best_drivers,
                "alternatives": alternatives,
            });
            if !other_dimensions.is_empty() {
                vd["other_dimensions"] = json!(other_dimensions);
            }
            let mut out = json!({
                "model": schema.model_name,
                "measure": measure.name,
                "expression": measure.expression,
                "additive": true,
                "current_value": cell_val,
                "previous_value": prev_val,
                "delta": (total_delta * 100.0).round() / 100.0,
                "delta_pct": total_delta_pct,
                "variance_drivers": vd,
                "elapsed_ms": elapsed_ms(t0),
            });
            if prev_is_blank {
                let desc: Vec<String> = compare_filters
                    .iter()
                    .map(|f| format!("{} {} [{}]", f.column, f.op, f.values.join(", ")))
                    .collect();
                out["comparison_warning"] = json!(format!(
                    "Comparison period ({}) returned blank/no data, so delta equals current_value; check compare_filters values or date coverage.",
                    desc.join(" AND ")
                ));
                if let Some(hints) = prev_res_opt
                    .as_ref()
                    .and_then(|r| r.get("filter_hints"))
                    .filter(|v| v.as_array().map(|a| !a.is_empty()).unwrap_or(false))
                {
                    out["comparison_filter_hints"] = hints.clone();
                }
            }
            return Ok(attach_route(out));
        }

        // 4b. Single-period parallel top-driver fan-out + mathematical sum-of-parts additivity check
        // Fetch up to `fetch_k` (>= 25) rows so complete breakdowns on typical 6-24 member executive
        // dimensions (e.g. Category, Region, Department) prove sum-of-parts additivity exactly
        // (catching hidden-DAX DISTINCTCOUNT measures) while still returning only `top_k` rows.
        let fetch_k = (k * 4).clamp(25, 100);
        let fan_futs = candidates.iter().map(|dim| {
            let spec = SingleQuerySpec {
                model: schema.model_name.clone(),
                measures: vec![measure.name.clone()],
                group_by: vec![dim.clone()],
                filters: filters.clone(),
                cross_model_filter: None,
                top: Some(fetch_k),
                sort_by: Some(measure.name.clone()),
                descending: total_num >= 0.0,
                max_rows: fetch_k,
                dax: None,
            };
            async move { (dim.clone(), self.run_one_query(spec, &[], None).await) }
        });
        let fan_results = join_all(fan_futs).await;

        let mut best_dim = String::new();
        let mut best_score = -1.0f64;
        let mut best_rows: Vec<Value> = Vec::new();
        let mut alternatives: Vec<String> = Vec::new();
        let mut all_dims: Vec<(f64, String, Vec<Value>)> = Vec::new();
        let mut skipped_insensitive: Vec<String> = Vec::new();

        for (dim, res) in fan_results {
            if !res["ok"].as_bool().unwrap_or(false) {
                continue;
            }
            let Some(rows) = res["rows"].as_array() else {
                continue;
            };
            if rows.is_empty() {
                continue;
            }
            // Detect filter-insensitive dimensions (e.g. CALCULATE(..., State = "Open") repeating
            // the exact grand total on every row): skip on auto-pick so valid additive dimensions win!
            let all_repeat_total = rows.len() >= 2
                && total_num.abs() > 1e-9
                && rows.iter().all(|r| {
                    let v = r.get(&measure.name).and_then(|x| x.as_f64()).unwrap_or(0.0);
                    ((v - total_num).abs() / total_num.abs()) <= 0.001
                });
            if all_repeat_total {
                if explicit_decompose {
                    return Ok(attach_route(json!({
                        "model": schema.model_name,
                        "measure": measure.name,
                        "expression": measure.expression,
                        "additive": true,
                        "value": cell_val,
                        "contributors": {
                            "skipped": true,
                            "additive_check": "filter_insensitive",
                            "reason": format!(
                                "Column '{}' repeats total ({:.2}) on every row (likely overwritten by CALCULATE/ALL in the measure); choose a different decompose_by column.",
                                dim, total_num
                            )
                        },
                        "elapsed_ms": elapsed_ms(t0),
                    })));
                }
                skipped_insensitive.push(dim);
                continue;
            }
            // Mathematical sum-of-parts check: if a complete breakdown (rows < fetch_k) disagrees with total > 5%, flag non-additive!
            let signed_sum: f64 = rows
                .iter()
                .map(|r| r.get(&measure.name).and_then(|x| x.as_f64()).unwrap_or(0.0))
                .sum();
            if rows.len() < fetch_k
                && total_num.abs() > 1e-9
                && ((signed_sum - total_num).abs() / total_num.abs()) > 0.05
            {
                return Ok(attach_route(json!({
                    "model": schema.model_name,
                    "measure": measure.name,
                    "expression": measure.expression,
                    "additive": false,
                    "value": cell_val,
                    "contributors": {
                        "skipped": true,
                        "additive_check": "failed_sum_of_parts",
                        "reason": format!(
                            "Sum of parts across '{}' ({:.2}) does not match total ({:.2}); refusing misleading driver shares.",
                            dim, signed_sum, total_num
                        )
                    },
                    "elapsed_ms": elapsed_ms(t0),
                })));
            }
            let mut formatted = Vec::new();
            let mut covered = 0.0f64;
            let (_, col_only) = split_table_column(&dim).unwrap_or_else(|_| (String::new(), dim.clone()));
            for r in rows.iter().take(k) {
                let member = r.get(&col_only).cloned().unwrap_or(Value::Null);
                let val_v = r.get(&measure.name).cloned().unwrap_or(Value::Null);
                let num = val_v.as_f64().unwrap_or(0.0);
                let share = if total_num.abs() > 1e-9 {
                    (num / total_num * 1000.0).round() / 10.0
                } else {
                    0.0
                };
                covered += num.abs();
                formatted.push(json!({ "member": member, "value": val_v, "share_pct": share }));
            }
            // Score: concentration in top-K with bonus for concise dimensions
            let coverage = if total_num.abs() > 1e-9 {
                (covered / total_num.abs()).min(1.0)
            } else {
                0.0
            };
            let score = coverage
                + if rows.len() >= 2 && rows.len() <= 10 {
                    0.2
                } else if rows.len() == 1 {
                    -0.5
                } else {
                    0.0
                };
            alternatives.push(dim.clone());
            all_dims.push((score, dim.clone(), formatted.clone()));
            if score > best_score {
                best_score = score;
                best_dim = dim;
                best_rows = formatted;
            }
        }
        if best_dim.is_empty() && !skipped_insensitive.is_empty() {
            return Ok(attach_route(json!({
                "model": schema.model_name,
                "measure": measure.name,
                "expression": measure.expression,
                "additive": true,
                "value": cell_val,
                "contributors": {
                    "skipped": true,
                    "additive_check": "filter_insensitive",
                    "reason": format!(
                        "All tested candidate dimensions ({}) repeated total ({:.2}) on every row (likely overwritten by CALCULATE/ALL); specify a different decompose_by column.",
                        skipped_insensitive.join(", "),
                        total_num
                    )
                },
                "elapsed_ms": elapsed_ms(t0),
            })));
        }
        alternatives.retain(|d| d != &best_dim);
        all_dims.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        let other_dimensions: Vec<Value> = all_dims
            .into_iter()
            .filter(|(_, d, _)| d != &best_dim)
            .take(3)
            .map(|(_, d, rs)| json!({ "dimension": d, "top_rows": rs.into_iter().take(3).collect::<Vec<_>>() }))
            .collect();

        let mut contrib = json!({
            "dimension": best_dim,
            "rows": best_rows,
            "alternatives": alternatives,
        });
        if !other_dimensions.is_empty() {
            contrib["other_dimensions"] = json!(other_dimensions);
        }
        Ok(attach_route(json!({
            "model": schema.model_name,
            "measure": measure.name,
            "expression": measure.expression,
            "additive": true,
            "value": cell_val,
            "contributors": contrib,
            "elapsed_ms": elapsed_ms(t0),
        })))
    }

    /// Auto-draft a schema-valid Virtual Ontology + companion Gap Queue from live models,
    /// preserving any existing human-certified items from `--ontology` (local file, OneLake, or HTTPS).
    pub async fn draft_ontology(&self, refresh: bool) -> Result<Value> {
        let t0 = Instant::now();
        let existing = if self.ontology_source.is_some() {
            self.current_ontology(false).await.ok()
        } else {
            None
        };
        let models = self.ensure_catalog(refresh, None).await?;
        let (ont, gaps) = ontology::draft_from_models(&models, existing.as_ref());
        let scope = self.ontology_scope_key().await?;
        self.cache.index_ontology_scoped(&scope, &ont)?;
        self.ontology_state.write().await.insert(
            scope,
            CachedOntologyEntry {
                version: ont.version.clone(),
                ontology: ont.clone(),
                mtime: None,
                etag: None,
                checked_at: Instant::now(),
            },
        );
        Ok(json!({
            "ontology": ont,
            "gaps": gaps,
            "elapsed_ms": elapsed_ms(t0),
        }))
    }

    /// Draft from live Fabric models (preserving any existing human-certified definitions already stored
    /// at the target OneLake store or configured `--ontology`) and atomically publish a versioned snapshot
    /// + `current.json` pointer + audit event to shared OneLake `Files/ontology/v1/`.
    pub async fn publish_ontology(&self, target: &str, refresh: bool) -> Result<Value> {
        let t0 = Instant::now();
        let src = OntologySource::parse(target)?;
        let base_url = match src {
            OntologySource::OneLakeBase { base_url } => base_url,
            other => bail!(
                "publish_ontology target must be a OneLake base folder (e.g. onelake://<Workspace>/<Lakehouse>.Lakehouse/Files/ontology/v1), got '{}'",
                other.display_label()
            ),
        };
        // Load existing certified definitions from target OneLake store first (fallback to configured source)
        let existing = match onelake::read_onelake_v1(
            self.fabric.http(),
            self.fabric.auth(),
            &base_url,
            None,
            None,
        )
        .await
        .ok()
        .flatten()
        {
            Some(RemoteOntologyRead::Loaded { ontology, .. }) => Some(*ontology),
            _ => {
                if self.ontology_source.is_some() {
                    self.current_ontology(false).await.ok()
                } else {
                    None
                }
            }
        };

        let models = self.ensure_catalog(refresh, None).await?;
        let (mut ont, gaps) = ontology::draft_from_models(&models, existing.as_ref());
        // Ensure each published snapshot gets a distinct immutable version string
        if existing.as_ref().map(|e| e.version.as_str()) == Some(ont.version.as_str()) {
            ont.version = format!(
                "{}-{}",
                ont.version,
                chrono::Utc::now().format("%Y%m%d%H%M%S")
            );
        }

        let mut receipt = onelake::publish_onelake_v1(
            self.fabric.http(),
            self.fabric.auth(),
            &base_url,
            &ont,
            Some(&gaps),
            "open-fabric-ontology",
        )
        .await?;

        self.cache.index_ontology_scoped("shared", &ont)?;
        self.ontology_state.write().await.insert(
            "shared".to_string(),
            CachedOntologyEntry {
                version: ont.version.clone(),
                ontology: ont,
                mtime: None,
                etag: receipt["etag"].as_str().map(ToString::to_string),
                checked_at: Instant::now(),
            },
        );
        receipt["elapsed_ms"] = json!(elapsed_ms(t0));
        Ok(receipt)
    }

    /// Atomically roll back a shared OneLake `Files/ontology/v1/` store to `to_version`
    /// (or `previousVersion` when omitted), append a rollback audit event, and refresh local FTS5.
    pub async fn rollback_ontology(
        &self,
        target: &str,
        to_version: Option<&str>,
    ) -> Result<Value> {
        let t0 = Instant::now();
        let src = OntologySource::parse(target)?;
        let base_url = match src {
            OntologySource::OneLakeBase { base_url } => base_url,
            other => bail!(
                "rollback_ontology target must be a OneLake base folder (e.g. onelake://<Workspace>/<Lakehouse>.Lakehouse/Files/ontology/v1), got '{}'",
                other.display_label()
            ),
        };
        let (restored, mut receipt) = onelake::rollback_onelake_v1(
            self.fabric.http(),
            self.fabric.auth(),
            &base_url,
            to_version,
            "open-fabric-ontology",
        )
        .await?;
        self.cache.index_ontology_scoped("shared", &restored)?;
        self.ontology_state.write().await.insert(
            "shared".to_string(),
            CachedOntologyEntry {
                version: restored.version.clone(),
                ontology: restored,
                mtime: None,
                etag: receipt["etag"].as_str().map(ToString::to_string),
                checked_at: Instant::now(),
            },
        );
        receipt["elapsed_ms"] = json!(elapsed_ms(t0));
        Ok(receipt)
    }

    /// Tool 5: `ontology_search` — < 2 ms FTS5 search across Virtual Ontology collections and synonyms.
    pub async fn ontology_search(
        &self,
        query: &str,
        kind: Option<&str>,
        limit: usize,
    ) -> Result<Value> {
        let t0 = Instant::now();
        let ont = self.current_ontology(false).await?;
        let scope = self.ontology_scope_key().await?;
        let matches = self.cache.search_ontology_fts_scoped(&scope, query, kind, limit)?;
        Ok(json!({
            "query": query,
            "kind": kind,
            "ontology_version": ont.version,
            "count": matches.len(),
            "matches": matches,
            "elapsed_ms": elapsed_ms(t0),
        }))
    }

    /// Tool 6: `ontology_resolve` — deterministic business-term resolution preferring certified items.
    pub async fn ontology_resolve(&self, term: &str, kind: Option<&str>) -> Result<Value> {
        let t0 = Instant::now();
        let ont = self.current_ontology(false).await?;
        let mut res = ontology::resolve_term(&ont, term, kind);
        res["ontology_version"] = json!(ont.version);
        res["elapsed_ms"] = json!(elapsed_ms(t0));
        Ok(res)
    }

    /// Export a compact `open-fabric-ontology.spotlight.v1` JSON index for a live model.
    pub async fn export_spotlight(&self, model_name: &str) -> Result<Value> {
        let schema = self.resolve_model(model_name).await?;
        let ont = self.cached_ontology().await;
        Ok(vector::export_spotlight_json(&schema, ont.as_ref()))
    }

    /// Tool 7: `ontology_lineage` — full provenance, model bindings, hashes, and verified links.
    pub async fn ontology_lineage(&self, id_or_name: &str) -> Result<Value> {
        let t0 = Instant::now();
        let ont = self.current_ontology(false).await?;
        let mut res = ontology::get_lineage(&ont, id_or_name);
        res["ontology_version"] = json!(ont.version);
        res["elapsed_ms"] = json!(elapsed_ms(t0));
        Ok(res)
    }
}

/// Normalize DAX-style bracketed (`[Sales Amount]`) or table-qualified (`'Key Measures'[Sales Amount]`,
/// `Key Measures[Sales Amount]`) measure references into `(optional_table_hint, bare_measure_name)`.
fn normalize_measure_ref(raw: &str) -> (Option<String>, String) {
    let trimmed = raw.trim();
    if let Some(inner) = trimmed.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        let name = inner.trim();
        if !name.is_empty() && !name.contains('[') {
            return (None, name.to_string());
        }
    }
    if trimmed.contains('[') && trimmed.ends_with(']') {
        if let Ok((tbl, col)) = split_table_column(trimmed) {
            if !tbl.is_empty() && !col.is_empty() {
                return (Some(tbl), col);
            }
        }
    }
    (None, trimmed.to_string())
}

/// Case-insensitive in-place deduplication preserving first occurrence order.
fn dedup_ci(items: &mut Vec<String>) {
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::with_capacity(items.len());
    items.retain(|s| seen.insert(s.to_lowercase()));
}

/// Resolve `Table[Column]`, `'Table'[Column]`, `Table.Column`, `Table Column`, or an unambiguous
/// bare column name (`Year` -> `Date[Year]`) against `schema`, preventing unnecessary `discover` turns.
fn resolve_column_spec(schema: &ModelSchema, spec: &str) -> Result<(String, String)> {
    let trimmed = spec.trim();
    if trimmed.contains('[') {
        let (t, c) = split_table_column(trimmed)?;
        return resolve_schema_column(schema, &t, &c);
    }
    if schema.columns.is_empty() {
        bail!("Column '{spec}' must use Table[Column] format.");
    }
    let visible: Vec<&crate::fabric::ColumnMeta> = schema
        .columns
        .iter()
        .filter(|c| !c.is_hidden && !c.name.starts_with("RowNumber-"))
        .collect();
    // 1. Exact `Table.Column` or `Table Column` match
    let combined_hits: Vec<(&str, &str)> = visible
        .iter()
        .filter(|c| {
            let dot = format!("{}.{}", c.table, c.name);
            let sp = format!("{} {}", c.table, c.name);
            dot.eq_ignore_ascii_case(trimmed) || sp.eq_ignore_ascii_case(trimmed)
        })
        .map(|c| (c.table.as_str(), c.name.as_str()))
        .collect();
    if combined_hits.len() == 1 {
        return Ok((combined_hits[0].0.to_string(), combined_hits[0].1.to_string()));
    }
    // 2. Unambiguous bare column name (`Year` -> `Date[Year]`, `Category` -> `Product[Category]`)
    let bare_hits: Vec<(&str, &str)> = visible
        .iter()
        .filter(|c| c.name.eq_ignore_ascii_case(trimmed))
        .map(|c| (c.table.as_str(), c.name.as_str()))
        .collect();
    if bare_hits.len() == 1 {
        return Ok((bare_hits[0].0.to_string(), bare_hits[0].1.to_string()));
    }
    if bare_hits.len() > 1 {
        let opts: Vec<String> = bare_hits
            .iter()
            .map(|(t, c)| format!("{}[{c}]", quote_table(t)))
            .collect();
        bail!(
            "Column '{trimmed}' is ambiguous in '{}': specify one of {}.",
            schema.model_name,
            opts.join(", ")
        );
    }
    let avail: Vec<String> = visible
        .iter()
        .map(|c| format!("{}[{}]", c.table, c.name))
        .collect();
    let avail_refs: Vec<&str> = avail.iter().map(String::as_str).collect();
    bail!(
        "{}",
        format_not_found("Column", trimmed, &schema.model_name, &avail_refs)
    )
}

fn resolve_schema_column(schema: &ModelSchema, table: &str, column: &str) -> Result<(String, String)> {
    if schema.columns.is_empty() {
        return Ok((table.trim().to_string(), column.trim().to_string()));
    }
    if let Some(cm) = schema
        .columns
        .iter()
        .find(|c| c.table.eq_ignore_ascii_case(table.trim()) && c.name.eq_ignore_ascii_case(column.trim()))
    {
        return Ok((cm.table.clone(), cm.name.clone()));
    }
    let table_cols: Vec<&str> = schema
        .columns
        .iter()
        .filter(|c| !c.is_hidden && c.table.eq_ignore_ascii_case(table.trim()))
        .map(|c| c.name.as_str())
        .collect();
    if !table_cols.is_empty() {
        let ctx = format!("table '{}' of '{}'", table, schema.model_name);
        bail!("{}", format_not_found("Column", column, &ctx, &table_cols));
    }
    let avail_tables: Vec<&str> = schema
        .tables
        .iter()
        .filter(|t| !t.is_hidden)
        .map(|t| t.name.as_str())
        .collect();
    bail!("{}", format_not_found("Table", table, &schema.model_name, &avail_tables));
}

fn format_not_found(kind: &str, requested: &str, scope: &str, candidates: &[&str]) -> String {
    let suggestions = vector::suggest_similar(requested, candidates, 3);
    let has_suggestions = !suggestions.is_empty();
    let hint = if !has_suggestions {
        String::new()
    } else {
        let quoted: Vec<String> = suggestions.into_iter().map(|s| format!("'{s}'")).collect();
        format!(" Did you mean: {}?", quoted.join(", "))
    };
    let label = match kind {
        "Model" => "live models",
        "Measure" => "measures",
        "Column" => "columns",
        "Table" => "tables",
        _ => "options",
    };
    let cap = if has_suggestions { 10usize } else { 25usize };
    let listed = if candidates.len() > cap {
        format!("{}, ... (+{} more)", candidates[..cap].join(", "), candidates.len() - cap)
    } else {
        candidates.join(", ")
    };
    if kind == "Model" {
        format!("Model '{requested}' not found.{hint} Available {label}: {listed}")
    } else if kind == "Column" {
        format!("Column '{requested}' not found in {scope}.{hint} Available {label}: {listed}")
    } else {
        format!("{kind} '{requested}' not found in '{scope}'.{hint} Available {label}: {listed}")
    }
}

fn match_filter_value<'a>(v: &str, real_strs: &[&'a str]) -> Option<&'a str> {
    if real_strs.contains(&v) {
        return None;
    }
    let vl = v.to_lowercase();
    // 1. Unique case-insensitive exact match ("north" -> "North")
    let exact_ci: Vec<&str> = real_strs
        .iter()
        .copied()
        .filter(|r| r.to_lowercase() == vl)
        .collect();
    if exact_ci.len() == 1 {
        return Some(exact_ci[0]);
    }
    // 2. Unique substring match ("2009" -> "CY 2009", "cameras" -> "Cameras and camcorders")
    let sub: Vec<&str> = real_strs
        .iter()
        .copied()
        .filter(|r| r.to_lowercase().contains(&vl))
        .collect();
    if sub.len() == 1 {
        return Some(sub[0]);
    }
    // 3. Vector Spotlight trigram fuzzy match ("regin-a" -> "Region-A", strictly user-scoped RLS cache)
    vector::best_vector_value_match(v, real_strs)
}

fn ws_name_matches(workspace_name: &str, ws_filter: Option<&str>) -> bool {
    match ws_filter.filter(|s| !s.trim().is_empty()) {
        Some(f) => workspace_name.to_lowercase().contains(&f.to_lowercase()),
        None => true,
    }
}

fn compact_error_line(e: &anyhow::Error) -> String {
    let flat: String = e.to_string().split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() <= 220 {
        flat
    } else {
        let mut out: String = flat.chars().take(217).collect();
        out.push_str("...");
        out
    }
}

fn filter_by_ws(models: Vec<ModelSchema>, ws_filter: Option<&str>) -> Vec<ModelSchema> {
    match ws_filter.filter(|s| !s.trim().is_empty()) {
        Some(f) => {
            let fl = f.to_lowercase();
            models
                .into_iter()
                .filter(|m| m.workspace_id.to_lowercase() == fl || m.workspace_name.to_lowercase().contains(&fl))
                .collect()
        }
        None => models,
    }
}

/// Canonical business concept for deduplicating auto-picked `explain` dimensions across tables
/// (e.g. `Cost Region`, `F0 Region`, `Region without default` all map to `"region"`).
fn dim_concept(col_name: &str) -> String {
    let tokens: Vec<String> = col_name
        .to_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(ToString::to_string)
        .collect();
    if tokens.is_empty() {
        return col_name.to_lowercase();
    }
    let head = if tokens.len() >= 2 && tokens.last().map(String::as_str) == Some("name") {
        &tokens[..tokens.len() - 1]
    } else {
        &tokens[..]
    };
    for concept in [
        "region",
        "country",
        "state",
        "continent",
        "city",
        "category",
        "subcategory",
        "segment",
        "department",
        "channel",
        "brand",
        "status",
        "sku",
        "workspace",
        "operation",
        "capacity",
    ] {
        if head.last().map(String::as_str) == Some(concept)
            || head.first().map(String::as_str) == Some(concept)
        {
            return concept.to_string();
        }
    }
    if matches!(head.last().map(String::as_str), Some("type" | "kind")) {
        return head.join(" ");
    }
    head.join(" ")
}

/// Deterministic ascending sort for `peek` values (numeric order for numbers, lexicographical otherwise)
/// so `values`, `min`, and `max` are always ordered cleanly even when VertiPaq returns dictionary order.
fn sort_peek_values(values: &mut [Value]) {
    values.sort_by(|a, b| match (a.as_f64(), b.as_f64()) {
        (Some(na), Some(nb)) => na.partial_cmp(&nb).unwrap_or(std::cmp::Ordering::Equal),
        _ => {
            let sa = a.as_str().map(str::to_string).unwrap_or_else(|| a.to_string());
            let sb = b.as_str().map(str::to_string).unwrap_or_else(|| b.to_string());
            sa.cmp(&sb)
        }
    });
}

/// Look up a column value in a DAX `ROW(...)` result accepting either bare (`"min"`) or bracketed (`"[min]"`) keys.
fn find_dax_col(row: &Map<String, Value>, name: &str) -> Option<Value> {
    let bracketed = format!("[{name}]");
    for (k, v) in row {
        if k.eq_ignore_ascii_case(name) || k.eq_ignore_ascii_case(&bracketed) {
            return Some(v.clone());
        }
    }
    None
}

/// Compact huge `TREATAS({...})` literal lists in returned JSON `"dax"` previews (never altering
/// the executed DAX or cache hash!) so cross-model filters with hundreds of bridged keys do not
/// blow 40KB+ into an AI agent's context window.
fn compact_dax_preview(dax: &str) -> String {
    if dax.len() <= 800 || !dax.contains("TREATAS({") {
        return dax.to_string();
    }
    let mut out = String::with_capacity(dax.len().min(1024));
    let mut rest = dax;
    while let Some(pos) = rest.find("TREATAS({") {
        let head_end = pos + "TREATAS({".len();
        out.push_str(&rest[..head_end]);
        let after = &rest[head_end..];
        let mut depth = 0usize;
        let mut in_str = false;
        let mut close_idx: Option<usize> = None;
        let mut item_ends: Vec<usize> = Vec::new();
        let bytes = after.as_bytes();
        let mut i = 0usize;
        while i < bytes.len() {
            let b = bytes[i];
            if in_str {
                if b == b'"' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        i += 2;
                        continue;
                    }
                    in_str = false;
                }
            } else {
                match b {
                    b'"' => in_str = true,
                    b'(' => depth += 1,
                    b')' => depth = depth.saturating_sub(1),
                    b',' if depth == 0 => item_ends.push(i),
                    b'}' if depth == 0 => {
                        close_idx = Some(i);
                        break;
                    }
                    _ => {}
                }
            }
            i += 1;
        }
        if let Some(cidx) = close_idx {
            let total_items = item_ends.len() + 1;
            if total_items > 6 {
                let cut = item_ends[4];
                out.push_str(&after[..cut]);
                out.push_str(&format!(", /* ... +{} more */ }}", total_items - 5));
            } else {
                out.push_str(&after[..=cidx]);
            }
            rest = &after[cidx + 1..];
        } else {
            out.push_str(after);
            rest = "";
            break;
        }
    }
    out.push_str(rest);
    out
}

fn elapsed_ms(t0: Instant) -> f64 {
    (t0.elapsed().as_secs_f64() * 10000.0).round() / 10.0
}

fn val_as_key(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn first_cell_value(res: &Value) -> Value {
    res["rows"]
        .as_array()
        .and_then(|arr| arr.first())
        .and_then(|r| r.as_object())
        .and_then(|o| o.values().next())
        .cloned()
        .unwrap_or(Value::Null)
}

fn is_time_column(schema: &ModelSchema, col_spec: &str) -> bool {
    let Ok((tbl, col)) = split_table_column(col_spec) else {
        return false;
    };
    if let Some(cm) = schema
        .columns
        .iter()
        .find(|c| c.table.eq_ignore_ascii_case(&tbl) && c.name.eq_ignore_ascii_case(&col))
    {
        let dt = cm.data_type.to_lowercase();
        if dt.contains("date") || dt.contains("time") {
            return true;
        }
    }
    let tl = tbl.to_lowercase();
    let cl = col.to_lowercase();
    tl.contains("date")
        || tl.contains("calendar")
        || tl.contains("time")
        || matches!(
            cl.as_str(),
            "date"
                | "year"
                | "quarter"
                | "month"
                | "monthname"
                | "month name"
                | "month_name"
                | "day name"
                | "day_name"
                | "weekday"
                | "yearmonth"
                | "year month"
                | "year_month"
                | "week"
                | "period"
        )
        || cl.ends_with("date")
        || cl.ends_with("month")
        || cl.ends_with("quarter")
        || cl.starts_with("fiscal ")
        || cl.starts_with("fiscal_")
}

/// Cyclic-safe multi-hop BFS over `(parent, child)` edges returning sorted descendant IDs within `max_hops`.
/// Uses a fast frontier scan (skipping SipHash overhead on small frontiers).
pub fn bfs_chain_ids(edges: &[(String, String)], start_id: &str, max_hops: usize) -> Vec<String> {
    let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::with_capacity(64);
    let mut frontier: Vec<&str> = vec![start_id];
    let mut out: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    seen.insert(start_id);

    for _ in 0..max_hops {
        if frontier.is_empty() {
            break;
        }
        let mut next: Vec<&str> = Vec::new();
        if frontier.len() <= 16 {
            for (p, c) in edges {
                let ps = p.as_str();
                if frontier.contains(&ps) && seen.insert(c.as_str()) {
                    out.insert(c.clone());
                    next.push(c.as_str());
                }
            }
        } else {
            let fset: std::collections::HashSet<&str> = frontier.iter().copied().collect();
            for (p, c) in edges {
                if fset.contains(p.as_str()) && seen.insert(c.as_str()) {
                    out.insert(c.clone());
                    next.push(c.as_str());
                }
            }
        }
        frontier = next;
    }
    out.into_iter().collect()
}
