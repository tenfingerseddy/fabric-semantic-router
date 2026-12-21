//! Shared portable OneLake (`onelake://`) & HTTPS Virtual Ontology store.
//! Wire-compatible with the versioned OneLake Lakehouse `Files/ontology/v1/` layout:
//! - `<base>/current.json` (atomic pointer with `ETag` / `If-None-Match` 304 caching)
//! - `<base>/snapshots/<version>/ontology.json` (immutable metadata-only snapshot)
//! - `<base>/snapshots/<version>/gaps.json` (optional companion Gap Queue)
//! - `<base>/events/<event_id>.json` (append-only steward/router audit log)
//!
//! Authenticates to OneLake DFS using `https://storage.azure.com/.default` (OneLake rejects
//! `api.fabric.microsoft.com` tokens) and performs staged ADLS Gen2 3-step writes + atomic rename
//! (`PUT ?resource=file` -> `PATCH append` -> `PATCH flush` -> `PUT` with `x-ms-rename-source` + `If-Match`).

use crate::auth::{AuthProvider, STORAGE_RESOURCE};
use crate::ontology::{GapQueue, VirtualOntology};
use anyhow::{anyhow, bail, Context, Result};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const ONELAKE_DFS_HOST: &str = "https://onelake.dfs.fabric.microsoft.com";
const FORBIDDEN_DATA_KEYS: &[&str] = &["rawDax", "rows", "cells", "sampleValues", "distinctValues"];
static WRITE_NONCE: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OntologySource {
    /// Local JSON file path (hot-reloaded on filesystem mtime).
    LocalFile(PathBuf),
    /// Shared OneLake versioned store base URL ending at e.g. `.../Files/ontology/v1`
    /// (reads `current.json` + `snapshots/<version>/ontology.json` using `https://storage.azure.com`).
    OneLakeBase { base_url: String },
    /// Single JSON file stored in OneLake (uses `https://storage.azure.com` + `ETag` 304 caching).
    OneLakeFile { url: String },
    /// Generic `https://` (or `http://`) JSON overlay URL (e.g. Git raw URL, `ETag` 304 cached).
    HttpJson { url: String },
}

impl OntologySource {
    /// Parse a local path, `onelake://<Workspace>/<Lakehouse>.Lakehouse/Files/...`, or `https://...` URL.
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            bail!("Ontology source cannot be empty");
        }
        if let Some(rest) = trimmed
            .strip_prefix("onelake://")
            .or_else(|| trimmed.strip_prefix("ONELAKE://"))
        {
            let clean = rest.trim_matches('/');
            if clean.is_empty() || !clean.contains('/') {
                bail!(
                    "Invalid onelake:// URI '{trimmed}'. Expected onelake://<Workspace>/<Lakehouse>.Lakehouse/Files/ontology/v1"
                );
            }
            let encoded_path = encode_url_path(clean);
            let full = format!("{ONELAKE_DFS_HOST}/{encoded_path}");
            return if full.to_lowercase().ends_with(".json") {
                Ok(Self::OneLakeFile { url: full })
            } else {
                Ok(Self::OneLakeBase { base_url: full })
            };
        }
        if trimmed.starts_with("https://") || trimmed.starts_with("http://") {
            let no_trail = trimmed.trim_end_matches('/').to_string();
            let is_onelake_host = is_onelake_url(&no_trail);
            if no_trail.to_lowercase().ends_with(".json") {
                return if is_onelake_host {
                    Ok(Self::OneLakeFile { url: no_trail })
                } else {
                    Ok(Self::HttpJson { url: no_trail })
                };
            }
            return Ok(Self::OneLakeBase { base_url: no_trail });
        }
        Ok(Self::LocalFile(PathBuf::from(trimmed)))
    }

    pub fn display_label(&self) -> String {
        match self {
            Self::LocalFile(p) => p.display().to_string(),
            Self::OneLakeBase { base_url } => base_url.clone(),
            Self::OneLakeFile { url } => url.clone(),
            Self::HttpJson { url } => url.clone(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OntologyPointer {
    pub schema_version: String,
    pub current_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_version: Option<String>,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promotion_source: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OntologyAuditEvent {
    pub id: String,
    pub kind: String, // promote | rollback | gap_decision
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_version: Option<String>,
    pub actor: String,
    pub at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promotion_source: Option<String>,
    pub summary: String,
}

#[derive(Clone, Debug)]
pub enum RemoteOntologyRead {
    NotModified {
        etag: Option<String>,
    },
    Loaded {
        ontology: Box<VirtualOntology>,
        etag: Option<String>,
        version: String,
    },
}

/// Guardrail: reject any forbidden raw data keys (`rawDax`, `rows`, `cells`, `sampleValues`, `distinctValues`)
/// anywhere inside an ontology JSON payload so shared OneLake files remain 100% metadata-only.
pub fn assert_metadata_only(value: &Value) -> Result<()> {
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                if FORBIDDEN_DATA_KEYS.contains(&k.as_str()) {
                    bail!("Metadata-only guardrail blocked forbidden data field '{k}' in shared ontology payload");
                }
                assert_metadata_only(v)?;
            }
        }
        Value::Array(arr) => {
            for item in arr {
                assert_metadata_only(item)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Bounded retry on transient OneLake DFS / HTTPS throttling (`429/502/503/504`) and network blips.
async fn onelake_send_with_retry<F>(mut make_req: F) -> Result<reqwest::Response>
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

/// Read the shared versioned OneLake `v1` store (`<base_url>/current.json` -> `snapshots/<ver>/ontology.json`)
/// using `https://storage.azure.com` auth, bounded `429/503` retry, and `If-None-Match` ETag 304 caching.
pub async fn read_onelake_v1(
    http: &Client,
    auth: &AuthProvider,
    base_url: &str,
    cached_etag: Option<&str>,
    cached_version: Option<&str>,
) -> Result<Option<RemoteOntologyRead>> {
    let base = base_url.trim_end_matches('/');
    let tok = auth
        .token(STORAGE_RESOURCE)
        .await
        .context("Failed to acquire Azure Storage token (https://storage.azure.com/.default) for OneLake")?;
    let ptr_url = format!("{base}/current.json");
    let etag_hdr = cached_etag.filter(|s| !s.trim().is_empty()).map(ToString::to_string);
    let resp = onelake_send_with_retry(|| {
        let mut req = http.get(&ptr_url).bearer_auth(&tok);
        if let Some(ref et) = etag_hdr {
            req = req.header("If-None-Match", et);
        }
        req
    })
    .await
    .context("OneLake GET current.json failed")?;
    let status = resp.status().as_u16();
    if status == 404 {
        return Ok(None);
    }
    if status == 304 {
        let etag = resp
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string)
            .or_else(|| cached_etag.map(ToString::to_string));
        return Ok(Some(RemoteOntologyRead::NotModified { etag }));
    }
    if !resp.status().is_success() {
        bail!("OneLake read current.json failed with HTTP {status}");
    }
    let etag = resp
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let pointer: OntologyPointer = resp
        .json()
        .await
        .context("Invalid current.json pointer payload in OneLake")?;
    if let Some(cv) = cached_version {
        if cv == pointer.current_version {
            return Ok(Some(RemoteOntologyRead::NotModified { etag }));
        }
    }

    let safe_ver = encode_component(&pointer.current_version);
    let snap_url = format!("{base}/snapshots/{safe_ver}/ontology.json");
    let snap_resp = onelake_send_with_retry(|| http.get(&snap_url).bearer_auth(&tok))
        .await
        .context("OneLake GET snapshot ontology.json failed")?;
    if !snap_resp.status().is_success() {
        bail!(
            "OneLake read snapshot '{}' failed with HTTP {}",
            pointer.current_version,
            snap_resp.status()
        );
    }
    let raw_val: Value = snap_resp
        .json()
        .await
        .context("Invalid snapshot JSON in OneLake")?;
    assert_metadata_only(&raw_val)?;
    let ont: VirtualOntology = serde_json::from_value(raw_val)?;
    Ok(Some(RemoteOntologyRead::Loaded {
        version: ont.version.clone(),
        ontology: Box::new(ont),
        etag,
    }))
}

/// Read a single remote JSON ontology file (either OneLake file with `STORAGE_RESOURCE` auth or public/Git HTTPS)
/// with bounded `429/503` retry and `If-None-Match` ETag 304 caching.
pub async fn read_remote_json(
    http: &Client,
    auth: &AuthProvider,
    url: &str,
    attach_storage_auth: bool,
    cached_etag: Option<&str>,
) -> Result<RemoteOntologyRead> {
    let tok_opt = if attach_storage_auth {
        Some(
            auth.token(STORAGE_RESOURCE)
                .await
                .context("Failed to acquire Azure Storage token (https://storage.azure.com/.default) for OneLake")?,
        )
    } else {
        None
    };
    let etag_hdr = cached_etag.filter(|s| !s.trim().is_empty()).map(ToString::to_string);
    let resp = onelake_send_with_retry(|| {
        let mut req = http.get(url);
        if let Some(ref tok) = tok_opt {
            req = req.bearer_auth(tok);
        }
        if let Some(ref et) = etag_hdr {
            req = req.header("If-None-Match", et);
        }
        req
    })
    .await
    .with_context(|| format!("GET {url} failed"))?;
    let status = resp.status().as_u16();
    if status == 304 {
        let etag = resp
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string)
            .or_else(|| cached_etag.map(ToString::to_string));
        return Ok(RemoteOntologyRead::NotModified { etag });
    }
    if !resp.status().is_success() {
        bail!("Remote ontology GET '{url}' failed with HTTP {status}");
    }
    let etag = resp
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let raw_val: Value = resp
        .json()
        .await
        .with_context(|| format!("Invalid JSON from remote ontology '{url}'"))?;
    assert_metadata_only(&raw_val)?;
    let ont: VirtualOntology = serde_json::from_value(raw_val)?;
    Ok(RemoteOntologyRead::Loaded {
        version: ont.version.clone(),
        ontology: Box::new(ont),
        etag,
    })
}

/// Safely write a JSON document to OneLake DFS using staged ADLS Gen2 3-step writes + atomic rename:
/// 1. Stage complete JSON to sibling `<url>.tmp-<nonce>` (`PUT ?resource=file` -> `PATCH append` -> `PATCH flush`).
/// 2. Atomically replace `<url>` via `PUT <url>` with `x-ms-rename-source` and `If-Match` / `If-None-Match: *`.
///
/// Cleans up the staged temp file best-effort on any failure so live files are never truncated.
pub async fn put_onelake_adls_json(
    http: &Client,
    url: &str,
    bearer_token: &str,
    payload: &Value,
    expected_etag: Option<Option<&str>>,
    label: &str,
) -> Result<Option<String>> {
    assert_metadata_only(payload)?;
    let raw = serde_json::to_vec(payload)?;
    let nonce = WRITE_NONCE.fetch_add(1, Ordering::Relaxed);
    let ts_ms = chrono::Utc::now().timestamp_millis();
    let tmp_url = format!("{url}.tmp-{ts_ms:x}-{nonce:x}");
    let rename_source_path = url_pathname(&tmp_url)?;

    let create_res = http
        .put(format!("{tmp_url}?resource=file"))
        .bearer_auth(bearer_token)
        .header("Content-Length", "0")
        .header("If-None-Match", "*")
        .send()
        .await
        .with_context(|| format!("OneLake write {label} create request failed"))?;
    if !create_res.status().is_success() {
        bail!(
            "OneLake write {label} create failed with HTTP {}",
            create_res.status()
        );
    }

    let stage_result: Result<Option<String>> = async {
        let append_res = http
            .patch(format!("{tmp_url}?action=append&position=0"))
            .bearer_auth(bearer_token)
            .header("Content-Length", raw.len().to_string())
            .body(raw.clone())
            .send()
            .await
            .with_context(|| format!("OneLake write {label} append request failed"))?;
        if !append_res.status().is_success() {
            bail!(
                "OneLake write {label} append failed with HTTP {}",
                append_res.status()
            );
        }

        let flush_res = http
            .patch(format!("{tmp_url}?action=flush&position={}", raw.len()))
            .bearer_auth(bearer_token)
            .header("Content-Length", "0")
            .header("Content-Type", "application/json")
            .send()
            .await
            .with_context(|| format!("OneLake write {label} flush request failed"))?;
        if !flush_res.status().is_success() {
            bail!(
                "OneLake write {label} flush failed with HTTP {}",
                flush_res.status()
            );
        }
        let flush_etag = flush_res
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string);

        let mut rename_req = http
            .put(url)
            .bearer_auth(bearer_token)
            .header("Content-Length", "0")
            .header("x-ms-rename-source", rename_source_path);
        match expected_etag {
            Some(Some(etag)) if !etag.is_empty() => {
                rename_req = rename_req.header("If-Match", etag);
            }
            Some(None) => {
                rename_req = rename_req.header("If-None-Match", "*");
            }
            _ => {}
        }
        let rename_res = rename_req
            .send()
            .await
            .with_context(|| format!("OneLake write {label} rename request failed"))?;
        if !rename_res.status().is_success() {
            bail!(
                "OneLake write {label} rename failed with HTTP {}",
                rename_res.status()
            );
        }
        let rename_etag = rename_res
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string);
        Ok(rename_etag.or(flush_etag))
    }
    .await;

    if stage_result.is_err() {
        let _ = http.delete(&tmp_url).bearer_auth(bearer_token).send().await;
    }
    stage_result
}

/// Publish an immutable `VirtualOntology` snapshot (+ optional companion Gap Queue),
/// atomically promote `current.json` using optimistic ETag concurrency, and append an audit event
/// in the shared OneLake `Files/ontology/v1/` layout.
pub async fn publish_onelake_v1(
    http: &Client,
    auth: &AuthProvider,
    base_url: &str,
    ont: &VirtualOntology,
    gaps: Option<&GapQueue>,
    actor: &str,
) -> Result<Value> {
    let base = base_url.trim_end_matches('/');
    let tok = auth
        .token(STORAGE_RESOURCE)
        .await
        .context("Failed to acquire Azure Storage token (https://storage.azure.com/.default) for OneLake publish")?;

    // Check existing current.json for optimistic concurrency (ETag) & previousVersion chain
    let ptr_url = format!("{base}/current.json");
    let prev_resp = http.get(&ptr_url).bearer_auth(&tok).send().await?;
    let (prev_version, expected_etag): (Option<String>, Option<Option<String>>) =
        if prev_resp.status().as_u16() == 404 {
            (None, Some(None))
        } else if prev_resp.status().is_success() {
            let etag = prev_resp
                .headers()
                .get(reqwest::header::ETAG)
                .and_then(|v| v.to_str().ok())
                .map(ToString::to_string);
            let prev_ptr: OntologyPointer = prev_resp.json().await?;
            (Some(prev_ptr.current_version), etag.map(Some))
        } else {
            bail!(
                "OneLake pre-publish read current.json failed with HTTP {}",
                prev_resp.status()
            );
        };

    let safe_ver = encode_component(&ont.version);
    let snap_url = format!("{base}/snapshots/{safe_ver}/ontology.json");
    let ont_val = serde_json::to_value(ont)?;
    put_onelake_adls_json(http, &snap_url, &tok, &ont_val, None, "snapshot ontology.json").await?;

    let mut gaps_url_out: Option<String> = None;
    if let Some(gq) = gaps {
        let g_url = format!("{base}/snapshots/{safe_ver}/gaps.json");
        let g_val = serde_json::to_value(gq)?;
        put_onelake_adls_json(http, &g_url, &tok, &g_val, None, "snapshot gaps.json").await?;
        gaps_url_out = Some(g_url);
    }

    let now = chrono::Utc::now().to_rfc3339();
    let pointer = OntologyPointer {
        schema_version: ont.schema_version.clone(),
        current_version: ont.version.clone(),
        previous_version: prev_version.clone(),
        updated_at: now.clone(),
        promotion_source: Some("router_publish".to_string()),
    };
    let ptr_val = serde_json::to_value(&pointer)?;
    let etag_ref = expected_etag.as_ref().map(|inner| inner.as_deref());
    let new_etag =
        put_onelake_adls_json(http, &ptr_url, &tok, &ptr_val, etag_ref, "current.json").await?;

    let ev_id = format!(
        "evt-{:x}-{}",
        chrono::Utc::now().timestamp_millis(),
        WRITE_NONCE.fetch_add(1, Ordering::Relaxed)
    );
    let audit = OntologyAuditEvent {
        id: ev_id.clone(),
        kind: "promote".to_string(),
        version: ont.version.clone(),
        previous_version: prev_version.clone(),
        actor: actor.to_string(),
        at: now,
        promotion_source: Some("router_publish".to_string()),
        summary: format!(
            "Published shared Virtual Ontology {} ({} models, {} concepts, {} metrics, {} links)",
            ont.version,
            ont.models.len(),
            ont.concepts.len(),
            ont.metrics.len(),
            ont.links.len()
        ),
    };
    let ev_url = format!("{base}/events/{}.json", encode_component(&ev_id));
    let _ = put_onelake_adls_json(
        http,
        &ev_url,
        &tok,
        &serde_json::to_value(&audit)?,
        None,
        "audit event",
    )
    .await;

    Ok(json!({
        "ok": true,
        "base_url": base,
        "pointer_url": ptr_url,
        "snapshot_url": snap_url,
        "gaps_url": gaps_url_out,
        "event_url": ev_url,
        "version": ont.version,
        "previous_version": prev_version,
        "etag": new_etag,
        "models": ont.models.len(),
        "concepts": ont.concepts.len(),
        "metrics": ont.metrics.len(),
        "links": ont.links.len(),
        "gaps": gaps.map(|g| g.gaps.len()).unwrap_or(0),
    }))
}

/// Atomically roll back `current.json` in a shared OneLake `Files/ontology/v1/` store to
/// `to_version` (or `pointer.previous_version` when omitted), verifying the target immutable
/// snapshot exists and is metadata-only before flipping `current.json` with `If-Match` concurrency.
pub async fn rollback_onelake_v1(
    http: &Client,
    auth: &AuthProvider,
    base_url: &str,
    to_version: Option<&str>,
    actor: &str,
) -> Result<(VirtualOntology, Value)> {
    let base = base_url.trim_end_matches('/');
    let tok = auth
        .token(STORAGE_RESOURCE)
        .await
        .context("Failed to acquire Azure Storage token (https://storage.azure.com/.default) for OneLake rollback")?;

    let ptr_url = format!("{base}/current.json");
    let cur_resp = onelake_send_with_retry(|| http.get(&ptr_url).bearer_auth(&tok)).await?;
    if cur_resp.status().as_u16() == 404 {
        bail!("No current.json pointer found at '{base}'; nothing to roll back.");
    }
    if !cur_resp.status().is_success() {
        bail!(
            "OneLake rollback read current.json failed with HTTP {}",
            cur_resp.status()
        );
    }
    let cur_etag = cur_resp
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let cur_ptr: OntologyPointer = cur_resp.json().await?;

    let target_ver = match to_version.map(str::trim).filter(|s| !s.is_empty()) {
        Some(v) => v.to_string(),
        None => cur_ptr
            .previous_version
            .clone()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                anyhow!(
                    "Cannot roll back '{}': current.json has no previousVersion (pass --to-version to pick a snapshot).",
                    cur_ptr.current_version
                )
            })?,
    };
    if target_ver == cur_ptr.current_version {
        bail!("Shared ontology is already at version '{target_ver}'.");
    }

    // Verify target snapshot exists and passes metadata-only + schema validation BEFORE flipping current.json
    let safe_ver = encode_component(&target_ver);
    let snap_url = format!("{base}/snapshots/{safe_ver}/ontology.json");
    let snap_resp = onelake_send_with_retry(|| http.get(&snap_url).bearer_auth(&tok)).await?;
    if !snap_resp.status().is_success() {
        bail!(
            "Rollback aborted: target snapshot '{target_ver}' not readable at '{snap_url}' (HTTP {}).",
            snap_resp.status()
        );
    }
    let raw_snap: Value = snap_resp.json().await?;
    assert_metadata_only(&raw_snap)?;
    let restored: VirtualOntology = serde_json::from_value(raw_snap)?;

    let now = chrono::Utc::now().to_rfc3339();
    let new_ptr = OntologyPointer {
        schema_version: restored.schema_version.clone(),
        current_version: target_ver.clone(),
        previous_version: Some(cur_ptr.current_version.clone()),
        updated_at: now.clone(),
        promotion_source: Some("router_rollback".to_string()),
    };
    let expected = cur_etag.as_deref().map(Some);
    let new_etag = put_onelake_adls_json(
        http,
        &ptr_url,
        &tok,
        &serde_json::to_value(&new_ptr)?,
        expected,
        "current.json rollback",
    )
    .await?;

    let ev_id = format!(
        "evt-{:x}-{}",
        chrono::Utc::now().timestamp_millis(),
        WRITE_NONCE.fetch_add(1, Ordering::Relaxed)
    );
    let audit = OntologyAuditEvent {
        id: ev_id.clone(),
        kind: "rollback".to_string(),
        version: target_ver.clone(),
        previous_version: Some(cur_ptr.current_version.clone()),
        actor: actor.to_string(),
        at: now,
        promotion_source: Some("router_rollback".to_string()),
        summary: format!(
            "Rolled back shared Virtual Ontology from {} to {}",
            cur_ptr.current_version, target_ver
        ),
    };
    let ev_url = format!("{base}/events/{}.json", encode_component(&ev_id));
    let _ = put_onelake_adls_json(
        http,
        &ev_url,
        &tok,
        &serde_json::to_value(&audit)?,
        None,
        "rollback audit event",
    )
    .await;

    let receipt = json!({
        "ok": true,
        "base_url": base,
        "pointer_url": ptr_url,
        "snapshot_url": snap_url,
        "event_url": ev_url,
        "rolled_back_from": cur_ptr.current_version,
        "current_version": target_ver,
        "etag": new_etag,
    });
    Ok((restored, receipt))
}

/// Load a `VirtualOntology` directly from any `OntologySource` (local file, OneLake v1 store, or HTTPS JSON).
pub async fn load_ontology_from_source(
    http: &Client,
    auth: &AuthProvider,
    source: &OntologySource,
) -> Result<VirtualOntology> {
    match source {
        OntologySource::LocalFile(path) => crate::ontology::load_ontology_file(path),
        OntologySource::OneLakeBase { base_url } => {
            match read_onelake_v1(http, auth, base_url, None, None).await? {
                Some(RemoteOntologyRead::Loaded { ontology, .. }) => Ok(*ontology),
                _ => bail!("No ontology snapshot found at '{base_url}/current.json'"),
            }
        }
        OntologySource::OneLakeFile { url } => {
            match read_remote_json(http, auth, url, true, None).await? {
                RemoteOntologyRead::Loaded { ontology, .. } => Ok(*ontology),
                RemoteOntologyRead::NotModified { .. } => bail!("Unexpected 304 without cached copy"),
            }
        }
        OntologySource::HttpJson { url } => {
            match read_remote_json(http, auth, url, false, None).await? {
                RemoteOntologyRead::Loaded { ontology, .. } => Ok(*ontology),
                RemoteOntologyRead::NotModified { .. } => bail!("Unexpected 304 without cached copy"),
            }
        }
    }
}

/// GitOps publisher: load a local reviewed `ontology.v1.json`, enforce `assert_metadata_only`,
/// full `validate_ontology` structural/enum checks, and `locked` item protection against the
/// currently published OneLake snapshot BEFORE touching OneLake, then atomically publish with
/// `If-Match` concurrency, audit logging, and a verifiable `plan_sha256` receipt.
pub async fn publish_validated_ontology_file(
    http: &Client,
    auth: &AuthProvider,
    local_path: &std::path::Path,
    target: &str,
    actor: &str,
) -> Result<Value> {
    publish_validated_ontology_file_with_options(http, auth, local_path, target, actor, false).await
}

pub async fn publish_validated_ontology_file_with_options(
    http: &Client,
    auth: &AuthProvider,
    local_path: &std::path::Path,
    target: &str,
    actor: &str,
    force_locked: bool,
) -> Result<Value> {
    let src = OntologySource::parse(target)?;
    let base_url = match src {
        OntologySource::OneLakeBase { base_url } => base_url,
        other => bail!(
            "Publish target must be a OneLake base folder (e.g. onelake://<Workspace>/<Lakehouse>.Lakehouse/Files/ontology/v1), got '{}'",
            other.display_label()
        ),
    };
    let ont = crate::ontology::load_ontology_file(local_path)?;
    let report = crate::ontology::validate_ontology(&ont);
    if !report.ok {
        bail!(
            "Refused to publish invalid ontology '{}': {}",
            local_path.display(),
            report.errors.join("; ")
        );
    }

    let plan_opt = match read_onelake_v1(http, auth, &base_url, None, None)
        .await
        .ok()
        .flatten()
    {
        Some(RemoteOntologyRead::Loaded { ontology: cur, .. }) => {
            let plan = crate::ontology::plan_ontology_change(&cur, &ont);
            let locked_v = plan["locked_violations"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(ToString::to_string))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            if !force_locked && !locked_v.is_empty() {
                bail!(
                    "Refused to publish: {} locked item(s) modified or removed: {}. Pass --force-locked to override.",
                    locked_v.len(),
                    locked_v.join("; ")
                );
            }
            Some(plan)
        }
        _ => None,
    };

    let mut receipt = publish_onelake_v1(http, auth, &base_url, &ont, None, actor).await?;
    if let Some(plan) = plan_opt {
        receipt["plan_risk_score"] = plan["risk_score"].clone();
        receipt["plan_risk_level"] = plan["risk_level"].clone();
        receipt["plan_sha256"] = plan["plan_sha256"].clone();
    }
    Ok(receipt)
}

fn is_onelake_url(url: &str) -> bool {
    let lower = url.to_lowercase();
    lower.contains(".dfs.fabric.microsoft.com/") || lower.contains(".onelake.fabric.microsoft.com/")
}

fn encode_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 8);
    for b in input.bytes() {
        let ok = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~');
        if ok {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn encode_url_path(path: &str) -> String {
    path.split('/')
        .filter(|seg| !seg.is_empty())
        .map(encode_component)
        .collect::<Vec<_>>()
        .join("/")
}

fn url_pathname(url: &str) -> Result<String> {
    let after_scheme = url
        .find("://")
        .map(|i| &url[i + 3..])
        .ok_or_else(|| anyhow!("Invalid URL '{url}'"))?;
    let path_start = after_scheme
        .find('/')
        .ok_or_else(|| anyhow!("URL '{url}' missing path"))?;
    let path_and_q = &after_scheme[path_start..];
    Ok(path_and_q.split('?').next().unwrap_or(path_and_q).to_string())
}
