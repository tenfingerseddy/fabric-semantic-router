//! Zero-admin Entra ID authentication (Device Code, Service Principal, az CLI, raw token)
//! with in-memory token caching and per-user SHA-256 identity isolation for RLS-safe caching.

use anyhow::{anyhow, bail, Context, Result};
use base64::Engine;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;

pub const FABRIC_RESOURCE: &str = "https://api.fabric.microsoft.com";
pub const PBI_RESOURCE: &str = "https://analysis.windows.net/powerbi/api";
pub const STORAGE_RESOURCE: &str = "https://storage.azure.com";

/// Microsoft first-party public client ("Power Query for Excel"), pre-consented across Entra tenants.
const FIRST_PARTY_CLIENT_ID: &str = "a672d62c-fc7b-4e81-a576-e60dc46e951d";

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CachedToken {
    access_token: String,
    expires_at: u64,
    #[serde(default)]
    refresh_token: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct DiskTokenStore {
    tokens: HashMap<String, CachedToken>,
}

#[derive(Clone)]
pub struct AuthProvider {
    http: Client,
    mem: Arc<RwLock<HashMap<String, CachedToken>>>,
    static_user_hash: Option<String>,
}

impl AuthProvider {
    pub fn new(http: Client) -> Self {
        Self {
            http,
            mem: Arc::new(RwLock::new(HashMap::new())),
            static_user_hash: None,
        }
    }

    /// Create an auth provider seeded with a fixed token and user hash (for offline mock tests).
    pub fn with_static_token(http: Client, token: &str, user_id: &str) -> Self {
        let mut map = HashMap::new();
        let entry = CachedToken {
            access_token: token.to_string(),
            expires_at: u64::MAX,
            refresh_token: None,
        };
        map.insert(FABRIC_RESOURCE.to_string(), entry.clone());
        map.insert(PBI_RESOURCE.to_string(), entry.clone());
        map.insert(STORAGE_RESOURCE.to_string(), entry);
        Self {
            http,
            mem: Arc::new(RwLock::new(map)),
            static_user_hash: Some(sha256_hex(user_id)),
        }
    }

    /// Create an auth provider scoped to a single delegated OBO Bearer token (e.g. from HTTP sidecar).
    /// Extracts JWT `oid`/`upn`/`sub` when present so RLS cache keys stay strictly per-user.
    pub fn with_bearer_token(http: Client, bearer: &str) -> Self {
        let trimmed = bearer.trim();
        let principal = jwt_claim_identity(trimmed)
            .unwrap_or_else(|| format!("bearer:{}", sha256_hex(trimmed)));
        Self::with_static_token(http, trimmed, &principal)
    }

    pub async fn token(&self, resource: &str) -> Result<String> {
        let now = now_unix();
        {
            let guard = self.mem.read().await;
            if let Some(t) = guard.get(resource) {
                if t.expires_at > now.saturating_add(300) {
                    return Ok(t.access_token.clone());
                }
            }
        }

        let fresh = self.acquire_fresh(resource).await?;
        let tok = fresh.access_token.clone();
        self.mem.write().await.insert(resource.to_string(), fresh);
        Ok(tok)
    }

    /// Stable SHA-256 hash of the signed-in principal (`oid` / `upn` / `sub`) so RLS caches never cross users.
    pub async fn user_hash(&self) -> Result<String> {
        if let Some(h) = &self.static_user_hash {
            return Ok(h.clone());
        }
        let tok = self.token(PBI_RESOURCE).await?;
        let principal = jwt_claim_identity(&tok).unwrap_or_else(|| "unknown-principal".to_string());
        Ok(sha256_hex(&principal))
    }

    async fn acquire_fresh(&self, resource: &str) -> Result<CachedToken> {
        // 1. Direct env token (CI or custom host)
        if resource == FABRIC_RESOURCE {
            if let Ok(raw) = std::env::var("FABRIC_ACCESS_TOKEN") {
                if !raw.trim().is_empty() {
                    return Ok(token_from_raw(raw.trim()));
                }
            }
        }
        if resource == PBI_RESOURCE {
            if let Ok(raw) = std::env::var("PBI_ACCESS_TOKEN") {
                if !raw.trim().is_empty() {
                    return Ok(token_from_raw(raw.trim()));
                }
            }
        }
        if resource == STORAGE_RESOURCE {
            if let Ok(raw) = std::env::var("ONELAKE_ACCESS_TOKEN")
                .or_else(|_| std::env::var("STORAGE_ACCESS_TOKEN"))
            {
                if !raw.trim().is_empty() {
                    return Ok(token_from_raw(raw.trim()));
                }
            }
        }

        // 2. Service Principal client credentials (works where Fabric Ontology MCP fails)
        if let (Ok(cid), Ok(sec), Ok(tid)) = (
            std::env::var("FABRIC_CLIENT_ID").or_else(|_| std::env::var("AZURE_CLIENT_ID")),
            std::env::var("FABRIC_CLIENT_SECRET").or_else(|_| std::env::var("AZURE_CLIENT_SECRET")),
            std::env::var("FABRIC_TENANT_ID").or_else(|_| std::env::var("AZURE_TENANT_ID")),
        ) {
            if !cid.trim().is_empty() && !sec.trim().is_empty() && !tid.trim().is_empty() {
                return self
                    .acquire_service_principal(&tid, &cid, &sec, resource)
                    .await;
            }
        }

        // 3. Saved disk refresh token from `fabric-semantic-router login`
        if let Some(tok) = self.try_disk_refresh(resource).await? {
            return Ok(tok);
        }

        // 4. Existing `az login` session (honors AZURE_CONFIG_DIR)
        self.acquire_az_cli(resource)
    }

    async fn acquire_service_principal(
        &self,
        tenant_id: &str,
        client_id: &str,
        client_secret: &str,
        resource: &str,
    ) -> Result<CachedToken> {
        let url = format!(
            "https://login.microsoftonline.com/{}/oauth2/v2.0/token",
            tenant_id.trim()
        );
        let scope = format!("{resource}/.default");
        let resp = self
            .http
            .post(&url)
            .form(&[
                ("grant_type", "client_credentials"),
                ("client_id", client_id.trim()),
                ("client_secret", client_secret.trim()),
                ("scope", scope.as_str()),
            ])
            .send()
            .await
            .context("Entra SPN token request failed")?;
        if !resp.status().is_success() {
            bail!("Entra SPN auth failed with HTTP {}", resp.status());
        }
        let body: serde_json::Value = resp.json().await?;
        let access_token = body["access_token"]
            .as_str()
            .ok_or_else(|| anyhow!("missing access_token in SPN response"))?
            .to_string();
        let expires_in = body["expires_in"].as_u64().unwrap_or(3600);
        Ok(CachedToken {
            expires_at: jwt_exp(&access_token).unwrap_or_else(|| now_unix() + expires_in),
            access_token,
            refresh_token: None,
        })
    }

    /// Zero-admin interactive device-code sign-in for business users (cached locally with 0600 perms).
    pub async fn device_code_login(&self, tenant: &str) -> Result<()> {
        let client_id = std::env::var("FABRIC_ROUTER_CLIENT_ID")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| FIRST_PARTY_CLIENT_ID.to_string());
        let dc_url = format!(
            "https://login.microsoftonline.com/{}/oauth2/v2.0/devicecode",
            tenant.trim()
        );
        let scope = format!("{PBI_RESOURCE}/.default offline_access");
        let resp = self
            .http
            .post(&dc_url)
            .form(&[("client_id", client_id.as_str()), ("scope", scope.as_str())])
            .send()
            .await?;
        let body: serde_json::Value = resp.json().await?;
        let msg = body["message"]
            .as_str()
            .ok_or_else(|| anyhow!("Entra device code response missing message: {body}"))?;
        eprintln!("{msg}");
        let device_code = body["device_code"]
            .as_str()
            .ok_or_else(|| anyhow!("missing device_code"))?;
        let interval = body["interval"].as_u64().unwrap_or(5);

        let tok_url = format!(
            "https://login.microsoftonline.com/{}/oauth2/v2.0/token",
            tenant.trim()
        );
        for _ in 0..120 {
            tokio::time::sleep(std::time::Duration::from_secs(interval)).await;
            let r = self
                .http
                .post(&tok_url)
                .form(&[
                    ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                    ("client_id", client_id.as_str()),
                    ("device_code", device_code),
                ])
                .send()
                .await?;
            let v: serde_json::Value = r.json().await?;
            if let Some(at) = v["access_token"].as_str() {
                let mut store = load_disk_store().unwrap_or_default();
                let ct = CachedToken {
                    access_token: at.to_string(),
                    expires_at: jwt_exp(at)
                        .unwrap_or_else(|| now_unix() + v["expires_in"].as_u64().unwrap_or(3600)),
                    refresh_token: v["refresh_token"].as_str().map(ToString::to_string),
                };
                store.tokens.insert(PBI_RESOURCE.to_string(), ct.clone());
                if let Some(rt) = &ct.refresh_token {
                    if let Ok(fab) = self
                        .redeem_refresh(&client_id, tenant, rt, FABRIC_RESOURCE)
                        .await
                    {
                        store.tokens.insert(FABRIC_RESOURCE.to_string(), fab);
                    }
                    if let Ok(stor) = self
                        .redeem_refresh(&client_id, tenant, rt, STORAGE_RESOURCE)
                        .await
                    {
                        store.tokens.insert(STORAGE_RESOURCE.to_string(), stor);
                    }
                }
                save_disk_store(&store)?;
                eprintln!("Signed in cleanly. Token cached at {}", token_store_path().display());
                return Ok(());
            }
            match v["error"].as_str() {
                Some("authorization_pending") | Some("slow_down") => continue,
                other => bail!("Sign-in failed: {:?}", other),
            }
        }
        bail!("Sign-in timed out before completion")
    }

    async fn try_disk_refresh(&self, resource: &str) -> Result<Option<CachedToken>> {
        let mut store = match load_disk_store() {
            Some(s) => s,
            None => return Ok(None),
        };
        let now = now_unix();
        if let Some(tok) = store.tokens.get(resource) {
            if tok.expires_at > now.saturating_add(300) {
                return Ok(Some(tok.clone()));
            }
        }
        let rt = store
            .tokens
            .get(resource)
            .and_then(|t| t.refresh_token.clone())
            .or_else(|| {
                store
                    .tokens
                    .values()
                    .find_map(|t| t.refresh_token.clone())
            });
        let Some(rt) = rt else { return Ok(None) };
        let client_id = std::env::var("FABRIC_ROUTER_CLIENT_ID")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| FIRST_PARTY_CLIENT_ID.to_string());
        if let Ok(fresh) = self
            .redeem_refresh(&client_id, "organizations", &rt, resource)
            .await
        {
            store.tokens.insert(resource.to_string(), fresh.clone());
            let _ = save_disk_store(&store);
            return Ok(Some(fresh));
        }
        Ok(None)
    }

    async fn redeem_refresh(
        &self,
        client_id: &str,
        tenant: &str,
        refresh_token: &str,
        resource: &str,
    ) -> Result<CachedToken> {
        let url = format!(
            "https://login.microsoftonline.com/{}/oauth2/v2.0/token",
            tenant.trim()
        );
        let scope = format!("{resource}/.default offline_access");
        let resp = self
            .http
            .post(&url)
            .form(&[
                ("grant_type", "refresh_token"),
                ("client_id", client_id),
                ("refresh_token", refresh_token),
                ("scope", scope.as_str()),
            ])
            .send()
            .await?;
        if !resp.status().is_success() {
            bail!("Refresh token failed with HTTP {}", resp.status());
        }
        let v: serde_json::Value = resp.json().await?;
        let at = v["access_token"]
            .as_str()
            .ok_or_else(|| anyhow!("missing access_token"))?
            .to_string();
        Ok(CachedToken {
            expires_at: jwt_exp(&at)
                .unwrap_or_else(|| now_unix() + v["expires_in"].as_u64().unwrap_or(3600)),
            access_token: at,
            refresh_token: v["refresh_token"]
                .as_str()
                .map(ToString::to_string)
                .or_else(|| Some(refresh_token.to_string())),
        })
    }

    fn acquire_az_cli(&self, resource: &str) -> Result<CachedToken> {
        let out = Command::new("az")
            .args([
                "account",
                "get-access-token",
                "--resource",
                resource,
                "--query",
                "accessToken",
                "-o",
                "tsv",
            ])
            .output()
            .context("Failed to run `az`. Run `fabric-semantic-router login` or set FABRIC_CLIENT_ID/SECRET/TENANT_ID.")?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            bail!(
                "Not signed in to Fabric ({}). Run `fabric-semantic-router login` or `az login`.",
                err.lines().next().unwrap_or("az failed")
            );
        }
        let raw = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if raw.is_empty() {
            bail!("Empty token returned by az CLI");
        }
        let tok = token_from_raw(&raw);
        let mut store = load_disk_store().unwrap_or_default();
        store.tokens.insert(resource.to_string(), tok.clone());
        let _ = save_disk_store(&store);
        Ok(tok)
    }
}

fn token_from_raw(raw: &str) -> CachedToken {
    CachedToken {
        access_token: raw.to_string(),
        expires_at: jwt_exp(raw).unwrap_or_else(|| now_unix() + 1800),
        refresh_token: None,
    }
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn sha256_hex(input: &str) -> String {
    let mut h = Sha256::new();
    h.update(input.as_bytes());
    format!("{:x}", h.finalize())
}

fn decode_jwt_payload(tok: &str) -> Option<serde_json::Value> {
    let part = tok.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(part)
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn jwt_exp(tok: &str) -> Option<u64> {
    decode_jwt_payload(tok)?.get("exp")?.as_u64()
}

fn jwt_claim_identity(tok: &str) -> Option<String> {
    let p = decode_jwt_payload(tok)?;
    for k in ["oid", "upn", "preferred_username", "appid", "sub"] {
        if let Some(s) = p.get(k).and_then(|v| v.as_str()) {
            if !s.trim().is_empty() {
                return Some(s.trim().to_lowercase());
            }
        }
    }
    None
}

fn token_store_path() -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home)
        .join(".cache")
        .join("fabric-semantic-router")
        .join("tokens.json")
}

fn load_disk_store() -> Option<DiskTokenStore> {
    let text = std::fs::read_to_string(token_store_path()).ok()?;
    serde_json::from_str(&text).ok()
}

fn save_disk_store(store: &DiskTokenStore) -> Result<()> {
    let p = token_store_path();
    if let Some(parent) = p.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&p, serde_json::to_string_pretty(store)?)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}
