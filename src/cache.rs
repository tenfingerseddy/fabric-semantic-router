//! Local SQLite FTS5 catalog + user/refresh-keyed result & dimension cache + in-flight deduper.
//! Every single cache row is scoped to `(user_hash, model_id, refresh_gen)` so RLS never leaks.

use crate::fabric::ModelSchema;
use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FtsHit {
    pub model_name: String,
    pub workspace_name: String,
    pub object_kind: String,
    pub table_name: String,
    pub object_name: String,
    pub expression: String,
    pub description: String,
}

type InflightTx = broadcast::Sender<Result<Vec<Map<String, Value>>, String>>;

pub struct LocalCache {
    conn: Mutex<Connection>,
    inflight: tokio::sync::Mutex<HashMap<String, InflightTx>>,
}

impl LocalCache {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(p) = path.parent() {
            std::fs::create_dir_all(p)?;
        }
        let conn = Connection::open(path)?;
        Self::init(conn)
    }

    pub fn open_memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             CREATE TABLE IF NOT EXISTS models_meta (
                user_hash TEXT NOT NULL,
                model_id TEXT NOT NULL,
                workspace_id TEXT NOT NULL,
                workspace_name TEXT NOT NULL,
                model_name TEXT NOT NULL,
                refresh_gen TEXT NOT NULL,
                schema_json TEXT NOT NULL,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY (user_hash, model_id)
             );
             CREATE VIRTUAL TABLE IF NOT EXISTS catalog_fts USING fts5(
                user_hash UNINDEXED,
                model_id UNINDEXED,
                model_name,
                workspace_name,
                object_kind,
                table_name,
                object_name,
                expression,
                description
             );
             CREATE TABLE IF NOT EXISTS dim_cache (
                user_hash TEXT NOT NULL,
                model_id TEXT NOT NULL,
                refresh_gen TEXT NOT NULL,
                table_name TEXT NOT NULL,
                column_name TEXT NOT NULL,
                profile_json TEXT NOT NULL,
                PRIMARY KEY (user_hash, model_id, refresh_gen, table_name, column_name)
             );
             CREATE TABLE IF NOT EXISTS query_cache (
                user_hash TEXT NOT NULL,
                model_id TEXT NOT NULL,
                refresh_gen TEXT NOT NULL,
                dax_hash TEXT NOT NULL,
                rows_json TEXT NOT NULL,
                PRIMARY KEY (user_hash, model_id, refresh_gen, dax_hash)
             );",
        )?;
        // Upgrade older on-disk ontology_fts tables that predate per-user `scope_key` isolation
        let has_scope_col = conn
            .prepare("PRAGMA table_info(ontology_fts)")
            .and_then(|mut s| {
                let names: Vec<String> = s
                    .query_map([], |r| r.get::<_, String>(1))?
                    .filter_map(|r| r.ok())
                    .collect();
                Ok(names.iter().any(|n| n == "scope_key"))
            })
            .unwrap_or(false);
        if !has_scope_col {
            let _ = conn.execute("DROP TABLE IF EXISTS ontology_fts", []);
        }
        conn.execute_batch(
            "CREATE VIRTUAL TABLE IF NOT EXISTS ontology_fts USING fts5(
                scope_key UNINDEXED,
                kind,
                obj_id UNINDEXED,
                name,
                state UNINDEXED,
                model_ids UNINDEXED,
                synonyms,
                description
             );",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
            inflight: tokio::sync::Mutex::new(HashMap::new()),
        })
    }

    pub fn upsert_model(&self, user_hash: &str, schema: &ModelSchema) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let now = chrono::Utc::now().timestamp();
        tx.execute(
            "INSERT OR REPLACE INTO models_meta
             (user_hash, model_id, workspace_id, workspace_name, model_name, refresh_gen, schema_json, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                user_hash,
                schema.model_id,
                schema.workspace_id,
                schema.workspace_name,
                schema.model_name,
                schema.refresh_gen,
                serde_json::to_string(schema)?,
                now
            ],
        )?;
        tx.execute(
            "DELETE FROM catalog_fts WHERE user_hash = ?1 AND model_id = ?2",
            params![user_hash, schema.model_id],
        )?;
        // Evict stale prior refresh_gen cache entries so local SQLite storage stays bounded across daily refreshes
        tx.execute(
            "DELETE FROM dim_cache WHERE user_hash = ?1 AND model_id = ?2 AND refresh_gen != ?3",
            params![user_hash, schema.model_id, schema.refresh_gen],
        )?;
        tx.execute(
            "DELETE FROM query_cache WHERE user_hash = ?1 AND model_id = ?2 AND refresh_gen != ?3",
            params![user_hash, schema.model_id, schema.refresh_gen],
        )?;
        for t in &schema.tables {
            if t.is_hidden {
                continue;
            }
            tx.execute(
                "INSERT INTO catalog_fts VALUES (?1,?2,?3,?4,'table',?5,?6,'',?7)",
                params![
                    user_hash,
                    schema.model_id,
                    schema.model_name,
                    schema.workspace_name,
                    t.name,
                    t.name,
                    t.description
                ],
            )?;
        }
        for m in &schema.measures {
            if m.is_hidden {
                continue;
            }
            tx.execute(
                "INSERT INTO catalog_fts VALUES (?1,?2,?3,?4,'measure',?5,?6,?7,?8)",
                params![
                    user_hash,
                    schema.model_id,
                    schema.model_name,
                    schema.workspace_name,
                    m.table,
                    m.name,
                    m.expression,
                    format!("{} {}", m.display_folder, m.description).trim()
                ],
            )?;
        }
        for c in &schema.columns {
            if c.is_hidden {
                continue;
            }
            tx.execute(
                "INSERT INTO catalog_fts VALUES (?1,?2,?3,?4,'column',?5,?6,?7,?8)",
                params![
                    user_hash,
                    schema.model_id,
                    schema.model_name,
                    schema.workspace_name,
                    c.table,
                    c.name,
                    c.data_type,
                    c.description
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Prune models that were deleted or revoked from `user_hash` during a live `discover(refresh=true)`.
    /// When `ws_filter` is set, only prunes cached models inside matching workspaces.
    pub fn prune_missing_models(
        &self,
        user_hash: &str,
        active_model_ids: &[String],
        ws_filter: Option<&str>,
    ) -> Result<usize> {
        let active: std::collections::HashSet<&str> = active_model_ids.iter().map(String::as_str).collect();
        let ws_needle = ws_filter.map(str::trim).filter(|s| !s.is_empty()).map(str::to_lowercase);
        let mut conn = self.conn.lock().unwrap();
        let existing: Vec<(String, String, String)> = {
            let mut stmt = conn.prepare(
                "SELECT model_id, workspace_id, workspace_name FROM models_meta WHERE user_hash = ?1",
            )?;
            let rows = stmt.query_map(params![user_hash], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            rows.filter_map(|r| r.ok()).collect()
        };
        let to_remove: Vec<String> = existing
            .into_iter()
            .filter(|(mid, wid, wname)| {
                let in_scope = match &ws_needle {
                    Some(n) => wid.to_lowercase() == *n || wname.to_lowercase().contains(n),
                    None => true,
                };
                in_scope && !active.contains(mid.as_str())
            })
            .map(|(mid, _, _)| mid)
            .collect();
        if to_remove.is_empty() {
            return Ok(0);
        }
        let tx = conn.transaction()?;
        for mid in &to_remove {
            tx.execute(
                "DELETE FROM models_meta WHERE user_hash = ?1 AND model_id = ?2",
                params![user_hash, mid],
            )?;
            tx.execute(
                "DELETE FROM catalog_fts WHERE user_hash = ?1 AND model_id = ?2",
                params![user_hash, mid],
            )?;
            tx.execute(
                "DELETE FROM dim_cache WHERE user_hash = ?1 AND model_id = ?2",
                params![user_hash, mid],
            )?;
            tx.execute(
                "DELETE FROM query_cache WHERE user_hash = ?1 AND model_id = ?2",
                params![user_hash, mid],
            )?;
        }
        tx.commit()?;
        Ok(to_remove.len())
    }

    pub fn load_models(&self, user_hash: &str) -> Result<Vec<ModelSchema>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT schema_json FROM models_meta WHERE user_hash = ?1 ORDER BY workspace_name, model_name",
        )?;
        let rows = stmt.query_map(params![user_hash], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for r in rows {
            if let Ok(m) = serde_json::from_str::<ModelSchema>(&r?) {
                out.push(m);
            }
        }
        Ok(out)
    }

    /// Sub-millisecond full-text search across all indexed workspaces/models for this user.
    /// Strips noisy English stopwords ("what", "is", "by") unless the query consists only of stopwords.
    pub fn search_fts(&self, user_hash: &str, query: &str, limit: usize) -> Result<Vec<FtsHit>> {
        self.search_fts_scoped(user_hash, query, None, limit)
    }

    /// Scoped sub-millisecond full-text search optionally restricted to `model_ids` inside SQLite
    /// (preventing cross-workspace `LIMIT` starvation) with exact/prefix `object_name` priority and
    /// column-weighted BM25 (`object_name: 10.0`, `table_name: 3.0`, `model_name: 2.0`, `description: 1.0`).
    pub fn search_fts_scoped(
        &self,
        user_hash: &str,
        query: &str,
        model_ids: Option<&[&str]>,
        limit: usize,
    ) -> Result<Vec<FtsHit>> {
        let terms = fts_query_terms(query);
        if terms.is_empty() {
            return Ok(Vec::new());
        }
        if let Some(ids) = model_ids {
            if ids.is_empty() {
                return Ok(Vec::new());
            }
        }
        let fts_expr = terms.join(" OR ");
        let raw_q = query.trim().to_string();
        let prefix_like = format!("{raw_q}%");
        let conn = self.conn.lock().unwrap();

        let mut sql = String::from(
            "SELECT model_name, workspace_name, object_kind, table_name, object_name, expression, description
             FROM catalog_fts
             WHERE user_hash = ?1 AND catalog_fts MATCH ?2",
        );
        let mut bind_vals: Vec<rusqlite::types::Value> = vec![
            rusqlite::types::Value::Text(user_hash.to_string()),
            rusqlite::types::Value::Text(fts_expr),
        ];
        if let Some(ids) = model_ids {
            sql.push_str(" AND model_id IN (");
            for (idx, mid) in ids.iter().enumerate() {
                if idx > 0 {
                    sql.push(',');
                }
                bind_vals.push(rusqlite::types::Value::Text((*mid).to_string()));
                sql.push_str(&format!("?{}", bind_vals.len()));
            }
            sql.push(')');
        }
        bind_vals.push(rusqlite::types::Value::Text(raw_q));
        let p_exact = bind_vals.len();
        bind_vals.push(rusqlite::types::Value::Text(prefix_like));
        let p_prefix = bind_vals.len();
        bind_vals.push(rusqlite::types::Value::Integer(limit as i64));
        let p_limit = bind_vals.len();

        sql.push_str(&format!(
            " ORDER BY
                CASE
                  WHEN lower(object_name) = lower(?{p_exact}) THEN 0
                  WHEN lower(object_name) LIKE lower(?{p_prefix}) THEN 1
                  ELSE 2
                END,
                bm25(catalog_fts, 0.0, 0.0, 2.0, 0.5, 0.5, 3.0, 10.0, 0.5, 1.0)
              LIMIT ?{p_limit}"
        ));

        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(bind_vals), |r| {
            Ok(FtsHit {
                model_name: r.get(0)?,
                workspace_name: r.get(1)?,
                object_kind: r.get(2)?,
                table_name: r.get(3)?,
                object_name: r.get(4)?,
                expression: r.get(5)?,
                description: r.get(6)?,
            })
        })?;
        let mut hits = Vec::new();
        for r in rows {
            hits.push(r?);
        }
        Ok(hits)
    }

    /// Atomically index a Virtual Ontology into local SQLite FTS5 for < 2 ms search (shared scope).
    pub fn index_ontology(&self, ont: &crate::ontology::VirtualOntology) -> Result<()> {
        self.index_ontology_scoped("shared", ont)
    }

    /// Atomically index a Virtual Ontology into local SQLite FTS5 scoped by `scope_key`
    /// (`"shared"` for `--ontology <file>` overlays; `user_hash` for per-user OBO auto-drafts).
    pub fn index_ontology_scoped(
        &self,
        scope_key: &str,
        ont: &crate::ontology::VirtualOntology,
    ) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM ontology_fts WHERE scope_key = ?1", params![scope_key])?;
        for m in &ont.models {
            let syns = format!("{} {}", m.workspace_name, m.domain);
            let desc = m.default_date_column.as_deref().unwrap_or("");
            tx.execute(
                "INSERT INTO ontology_fts VALUES (?1, 'model', ?2, ?3, ?4, ?5, ?6, ?7)",
                params![scope_key, m.model_id, m.name, m.status, m.model_id, syns.trim(), desc],
            )?;
        }
        for c in &ont.concepts {
            let mids: Vec<&str> = c.bindings.iter().map(|b| b.model_id.as_str()).collect();
            tx.execute(
                "INSERT INTO ontology_fts VALUES (?1, 'concept', ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    scope_key,
                    c.id,
                    c.name,
                    c.state,
                    mids.join(","),
                    c.synonyms.join(" "),
                    c.description
                ],
            )?;
        }
        for m in &ont.metrics {
            let mids: Vec<&str> = m.bindings.iter().map(|b| b.model_id.as_str()).collect();
            tx.execute(
                "INSERT INTO ontology_fts VALUES (?1, 'metric', ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    scope_key,
                    m.id,
                    m.name,
                    m.state,
                    mids.join(","),
                    m.synonyms.join(" "),
                    m.description
                ],
            )?;
        }
        for l in &ont.links {
            let label = format!("{}.{} -> {}.{}", l.from.table, l.from.column, l.to.table, l.to.column);
            let mids = format!("{},{}", l.from.model_id, l.to.model_id);
            let syns = format!("{} {}", l.concept_id, l.join_safety);
            tx.execute(
                "INSERT INTO ontology_fts VALUES (?1, 'link', ?2, ?3, ?4, ?5, ?6, ?7)",
                params![scope_key, l.id, label, l.state, mids, syns, l.cardinality],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Sub-millisecond full-text search across the shared indexed Virtual Ontology.
    pub fn search_ontology_fts(
        &self,
        query: &str,
        kind: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Value>> {
        self.search_ontology_fts_scoped("shared", query, kind, limit)
    }

    /// Sub-millisecond full-text search across a scoped Virtual Ontology (`"shared"` or `user_hash`).
    pub fn search_ontology_fts_scoped(
        &self,
        scope_key: &str,
        query: &str,
        kind: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Value>> {
        let terms = fts_query_terms(query);
        let conn = self.conn.lock().unwrap();
        let mut out = Vec::new();
        let cap = limit.clamp(1, 100) as i64;
        let kind_clean = kind.map(str::trim).filter(|s| !s.is_empty());

        let row_to_val = |r: &rusqlite::Row<'_>| -> rusqlite::Result<Value> {
            let mids_raw: String = r.get(4)?;
            let mids: Vec<&str> = mids_raw.split(',').filter(|s| !s.is_empty()).collect();
            Ok(serde_json::json!({
                "kind": r.get::<_, String>(0)?,
                "id": r.get::<_, String>(1)?,
                "name": r.get::<_, String>(2)?,
                "state": r.get::<_, String>(3)?,
                "modelIds": mids,
                "synonyms": r.get::<_, String>(5)?,
                "description": r.get::<_, String>(6)?,
            }))
        };

        if terms.is_empty() {
            if let Some(k) = kind_clean {
                let mut stmt = conn.prepare(
                    "SELECT kind, obj_id, name, state, model_ids, synonyms, description
                     FROM ontology_fts WHERE scope_key = ?1 AND kind = ?2 LIMIT ?3",
                )?;
                for r in stmt.query_map(params![scope_key, k, cap], row_to_val)? {
                    out.push(r?);
                }
            } else {
                let mut stmt = conn.prepare(
                    "SELECT kind, obj_id, name, state, model_ids, synonyms, description
                     FROM ontology_fts WHERE scope_key = ?1 LIMIT ?2",
                )?;
                for r in stmt.query_map(params![scope_key, cap], row_to_val)? {
                    out.push(r?);
                }
            }
            return Ok(out);
        }

        let fts_expr = terms.join(" OR ");
        let raw_q = query.trim();
        let prefix_like = format!("{raw_q}%");
        if let Some(k) = kind_clean {
            let mut stmt = conn.prepare(
                "SELECT kind, obj_id, name, state, model_ids, synonyms, description
                 FROM ontology_fts
                 WHERE scope_key = ?1 AND ontology_fts MATCH ?2 AND kind = ?3
                 ORDER BY
                   CASE
                     WHEN lower(name) = lower(?4) THEN 0
                     WHEN lower(name) LIKE lower(?5) THEN 1
                     ELSE 2
                   END,
                   bm25(ontology_fts, 0.0, 0.5, 0.0, 10.0, 0.0, 0.0, 5.0, 1.0)
                 LIMIT ?6",
            )?;
            for r in stmt.query_map(params![scope_key, fts_expr, k, raw_q, prefix_like, cap], row_to_val)? {
                out.push(r?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT kind, obj_id, name, state, model_ids, synonyms, description
                 FROM ontology_fts
                 WHERE scope_key = ?1 AND ontology_fts MATCH ?2
                 ORDER BY
                   CASE
                     WHEN lower(name) = lower(?3) THEN 0
                     WHEN lower(name) LIKE lower(?4) THEN 1
                     ELSE 2
                   END,
                   bm25(ontology_fts, 0.0, 0.5, 0.0, 10.0, 0.0, 0.0, 5.0, 1.0)
                 LIMIT ?5",
            )?;
            for r in stmt.query_map(params![scope_key, fts_expr, raw_q, prefix_like, cap], row_to_val)? {
                out.push(r?);
            }
        }
        Ok(out)
    }

    pub fn get_dim_profile(
        &self,
        user_hash: &str,
        model_id: &str,
        refresh_gen: &str,
        table: &str,
        column: &str,
    ) -> Option<Value> {
        let conn = self.conn.lock().unwrap();
        let raw: Option<String> = conn
            .query_row(
                "SELECT profile_json FROM dim_cache WHERE user_hash=?1 AND model_id=?2 AND refresh_gen=?3 AND table_name=?4 AND column_name=?5",
                params![user_hash, model_id, refresh_gen, table, column],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        raw.and_then(|s| serde_json::from_str(&s).ok())
    }

    pub fn put_dim_profile(
        &self,
        user_hash: &str,
        model_id: &str,
        refresh_gen: &str,
        table: &str,
        column: &str,
        profile: &Value,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO dim_cache VALUES (?1,?2,?3,?4,?5,?6)",
            params![
                user_hash,
                model_id,
                refresh_gen,
                table,
                column,
                serde_json::to_string(profile)?
            ],
        )?;
        Ok(())
    }

    pub fn get_query_rows(
        &self,
        user_hash: &str,
        model_id: &str,
        refresh_gen: &str,
        dax_hash: &str,
    ) -> Option<Vec<Map<String, Value>>> {
        let conn = self.conn.lock().unwrap();
        let raw: Option<String> = conn
            .query_row(
                "SELECT rows_json FROM query_cache WHERE user_hash=?1 AND model_id=?2 AND refresh_gen=?3 AND dax_hash=?4",
                params![user_hash, model_id, refresh_gen, dax_hash],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        raw.and_then(|s| serde_json::from_str(&s).ok())
    }

    pub fn put_query_rows(
        &self,
        user_hash: &str,
        model_id: &str,
        refresh_gen: &str,
        dax_hash: &str,
        rows: &[Map<String, Value>],
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO query_cache VALUES (?1,?2,?3,?4,?5)",
            params![
                user_hash,
                model_id,
                refresh_gen,
                dax_hash,
                serde_json::to_string(rows)?
            ],
        )?;
        Ok(())
    }

    /// Execute an async fetcher with in-flight deduplication per `(user, model, refresh, dax_hash)`.
    pub async fn run_deduped<F, Fut>(&self, key: String, fetcher: F) -> Result<(Vec<Map<String, Value>>, bool)>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Vec<Map<String, Value>>>>,
    {
        let mut rx_opt = None;
        let tx_owned = {
            let mut map = self.inflight.lock().await;
            if let Some(existing) = map.get(&key) {
                rx_opt = Some(existing.subscribe());
                None
            } else {
                let (tx, _) = broadcast::channel(4);
                map.insert(key.clone(), tx.clone());
                Some(tx)
            }
        };

        if let Some(mut rx) = rx_opt {
            return match rx.recv().await {
                Ok(Ok(rows)) => Ok((rows, true)),
                Ok(Err(msg)) => Err(anyhow::anyhow!(msg)),
                Err(e) => Err(anyhow::anyhow!("in-flight dedupe recv error: {e}")),
            };
        }

        let res = fetcher().await;
        self.inflight.lock().await.remove(&key);
        if let Some(tx) = tx_owned {
            let broadcast_val = res.as_ref().map(Clone::clone).map_err(|e| e.to_string());
            let _ = tx.send(broadcast_val);
        }
        Ok((res?, false))
    }
}

pub fn default_cache_path() -> std::path::PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    std::path::PathBuf::from(home)
        .join(".cache")
        .join("open-fabric-ontology")
        .join("index.db")
}

pub fn shared_cache(path: Option<&Path>) -> Result<Arc<LocalCache>> {
    match path {
        Some(p) => Ok(Arc::new(LocalCache::open(p)?)),
        None => Ok(Arc::new(LocalCache::open(&default_cache_path())?)),
    }
}

const FTS_STOPWORDS: &[&str] = &[
    "a", "an", "and", "are", "as", "at", "be", "by", "did", "do", "for", "from", "get", "give",
    "how", "in", "is", "it", "me", "of", "on", "or", "our", "per", "show", "the", "to", "vs",
    "was", "we", "what", "whats", "when", "where", "which", "who", "with",
];

/// Extract FTS5 prefix terms while stripping noisy English stopwords ("what", "is", "by"),
/// falling back to raw terms only when the entire query consists of stopwords.
fn fts_query_terms(query: &str) -> Vec<String> {
    let raw: Vec<String> = query
        .split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(|t| t.replace('"', ""))
        .collect();
    let filtered: Vec<String> = raw
        .iter()
        .filter(|t| {
            let low = t.to_lowercase();
            FTS_STOPWORDS.binary_search(&low.as_str()).is_err()
        })
        .map(|t| format!("\"{t}\"*"))
        .collect();
    if !filtered.is_empty() {
        filtered
    } else {
        raw.into_iter().map(|t| format!("\"{t}\"*")).collect()
    }
}
