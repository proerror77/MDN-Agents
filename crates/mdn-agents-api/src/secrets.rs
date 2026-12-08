use std::{
    collections::HashMap,
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use reqwest::{
    StatusCode,
    header::{HeaderMap, HeaderValue},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;

use crate::AppError;

#[derive(Clone, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) struct SecretProviderConfig {
    pub(crate) vault_addr: String,
    pub(crate) namespace: Option<String>,
    pub(crate) mount: String,
    pub(crate) token: Option<String>,
    pub(crate) token_file: Option<PathBuf>,
    pub(crate) env_json_file: Option<PathBuf>,
    pub(crate) approle_mount: String,
    pub(crate) approle_role_id: Option<String>,
    pub(crate) approle_secret_id: Option<String>,
    pub(crate) approle_role_id_file: Option<PathBuf>,
    pub(crate) approle_secret_id_file: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) enum SecretProviderKind {
    Reserved,
    Vault,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[allow(dead_code)]
pub(crate) struct SecretRef {
    pub(crate) path: String,
    pub(crate) key: String,
}

#[derive(Clone, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) struct SecretValue {
    value: String,
}

impl fmt::Debug for SecretProviderConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SecretProviderConfig")
            .field("vault_addr", &self.vault_addr)
            .field("namespace", &self.namespace)
            .field("mount", &self.mount)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("token_file", &self.token_file)
            .field("env_json_file", &self.env_json_file)
            .field("approle_mount", &self.approle_mount)
            .field(
                "approle_role_id",
                &self.approle_role_id.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "approle_secret_id",
                &self.approle_secret_id.as_ref().map(|_| "<redacted>"),
            )
            .field("approle_role_id_file", &self.approle_role_id_file)
            .field("approle_secret_id_file", &self.approle_secret_id_file)
            .finish()
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SecretValue")
            .field("value", &"<redacted>")
            .finish()
    }
}

#[allow(dead_code)]
pub(crate) fn secret_provider_from_env() -> Result<Box<dyn SecretProvider>, AppError> {
    secret_provider_from_lookup(&|key| std::env::var(key).ok())
}

#[allow(dead_code)]
pub(crate) fn secret_provider_from_lookup<F>(
    lookup: &F,
) -> Result<Box<dyn SecretProvider>, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    match SecretProviderKind::from_lookup(lookup)? {
        SecretProviderKind::Reserved => Ok(Box::new(ReservedSecretProvider)),
        SecretProviderKind::Vault => Ok(Box::new(VaultSecretProvider::new()?)),
    }
}

#[async_trait]
#[allow(dead_code)]
pub(crate) trait SecretProvider: Send + Sync {
    async fn health_check(&self, config: &SecretProviderConfig) -> Result<(), AppError>;

    async fn read_secret(
        &self,
        config: &SecretProviderConfig,
        secret_ref: &SecretRef,
    ) -> Result<SecretValue, AppError>;

    async fn write_secret(
        &self,
        config: &SecretProviderConfig,
        secret_ref: &SecretRef,
        value: &SecretValue,
    ) -> Result<(), AppError>;
}

#[allow(dead_code)]
impl SecretProviderConfig {
    pub(crate) fn from_env() -> Result<Self, AppError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    pub(crate) fn from_lookup<F>(lookup: F) -> Result<Self, AppError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let vault_addr = lookup("MDN_AGENTS_VAULT_ADDR")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| AppError::bad_request("MDN_AGENTS_VAULT_ADDR is required"))?;
        let namespace = lookup("MDN_AGENTS_VAULT_NAMESPACE")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let mount = lookup("MDN_AGENTS_VAULT_MOUNT")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "secret".to_string());
        validate_secret_component("mount", mount.trim_matches('/'))?;
        let token = lookup("MDN_AGENTS_VAULT_TOKEN")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let token_file = lookup("MDN_AGENTS_VAULT_TOKEN_FILE")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from);
        let env_json_file = lookup("MDN_AGENTS_VAULT_ENV_JSON")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from);
        let approle_mount = lookup("MDN_AGENTS_VAULT_APPROLE_MOUNT")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "approle".to_string());
        validate_secret_component("approle mount", approle_mount.trim_matches('/'))?;
        let approle_role_id = lookup("MDN_AGENTS_VAULT_ROLE_ID")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let approle_secret_id = lookup("MDN_AGENTS_VAULT_SECRET_ID")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let approle_role_id_file = lookup("MDN_AGENTS_VAULT_ROLE_ID_FILE")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from);
        let approle_secret_id_file = lookup("MDN_AGENTS_VAULT_SECRET_ID_FILE")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from);

        Ok(Self {
            vault_addr,
            namespace,
            mount,
            token,
            token_file,
            env_json_file,
            approle_mount,
            approle_role_id,
            approle_secret_id,
            approle_role_id_file,
            approle_secret_id_file,
        })
    }

    pub(crate) fn has_approle_configured(&self) -> bool {
        (self.approle_role_id.is_some() || self.approle_role_id_file.is_some())
            && (self.approle_secret_id.is_some() || self.approle_secret_id_file.is_some())
    }

    pub(crate) fn has_dynamic_token_source(&self) -> bool {
        self.token_file.is_some() || self.env_json_file.is_some() || self.has_approle_configured()
    }

    pub(crate) fn has_auth_configured(&self) -> bool {
        self.token.is_some() || self.has_dynamic_token_source()
    }

    fn normalized_vault_addr(&self) -> String {
        self.vault_addr.trim_end_matches('/').to_string()
    }

    fn normalized_mount(&self) -> String {
        self.mount.trim_matches('/').to_string()
    }

    fn normalized_approle_mount(&self) -> String {
        self.approle_mount.trim_matches('/').to_string()
    }
}

#[allow(dead_code)]
impl SecretProviderKind {
    pub(crate) fn from_lookup<F>(lookup: &F) -> Result<Self, AppError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let kind = lookup("MDN_AGENTS_SECRET_PROVIDER")
            .map(|value| value.trim().to_ascii_lowercase())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "reserved".to_string());
        match kind.as_str() {
            "reserved" => Ok(Self::Reserved),
            "vault" => Ok(Self::Vault),
            _ => Err(AppError::bad_request(format!(
                "unsupported MDN_AGENTS_SECRET_PROVIDER '{kind}'"
            ))),
        }
    }
}

#[allow(dead_code)]
impl SecretRef {
    pub(crate) fn new(path: impl Into<String>, key: impl Into<String>) -> Result<Self, AppError> {
        let path = path.into();
        let key = key.into();
        validate_secret_component("path", &path)?;
        validate_secret_component("key", &key)?;
        Ok(Self { path, key })
    }
}

#[allow(dead_code)]
impl SecretValue {
    pub(crate) fn from_plaintext(value: impl Into<String>) -> Self {
        Self {
            value: value.into(),
        }
    }

    pub(crate) fn expose_for_provider_use(&self) -> &str {
        &self.value
    }
}

#[allow(dead_code)]
pub(crate) struct ReservedSecretProvider;

#[async_trait]
impl SecretProvider for ReservedSecretProvider {
    async fn health_check(&self, _config: &SecretProviderConfig) -> Result<(), AppError> {
        Err(AppError::bad_request(
            "secret provider health check is reserved but not implemented",
        ))
    }

    async fn read_secret(
        &self,
        _config: &SecretProviderConfig,
        _secret_ref: &SecretRef,
    ) -> Result<SecretValue, AppError> {
        Err(AppError::forbidden(
            "secret reads are disabled until a production secret provider is implemented",
        ))
    }

    async fn write_secret(
        &self,
        _config: &SecretProviderConfig,
        _secret_ref: &SecretRef,
        _value: &SecretValue,
    ) -> Result<(), AppError> {
        Err(AppError::forbidden(
            "secret writes are disabled until a production secret provider is implemented",
        ))
    }
}

const VAULT_SECRET_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(10);
const VAULT_SECRET_CACHE_MAX_ENTRIES: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct VaultSecretCacheKey {
    vault_addr: String,
    mount: String,
    namespace: Option<String>,
    token_fingerprint: [u8; 32],
    path: String,
    key: String,
}

impl VaultSecretCacheKey {
    fn new(config: &SecretProviderConfig, active_token: &str, secret_ref: &SecretRef) -> Self {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(active_token.as_bytes());
        let digest = hasher.finalize();
        let mut token_fingerprint = [0u8; 32];
        token_fingerprint.copy_from_slice(&digest);
        Self {
            vault_addr: config.normalized_vault_addr(),
            mount: config.normalized_mount(),
            namespace: config.namespace.clone(),
            token_fingerprint,
            path: secret_ref.path.trim_matches('/').to_string(),
            key: secret_ref.key.clone(),
        }
    }
}

struct CachedVaultSecretEntry {
    value: String,
    cached_at: std::time::Instant,
}

fn vault_secret_cache()
-> &'static std::sync::Mutex<std::collections::HashMap<VaultSecretCacheKey, CachedVaultSecretEntry>>
{
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<VaultSecretCacheKey, CachedVaultSecretEntry>>,
    > = std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn shared_vault_http_client() -> Result<reqwest::Client, AppError> {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    if let Some(client) = CLIENT.get() {
        return Ok(client.clone());
    }
    let built = reqwest::Client::builder()
        .pool_idle_timeout(std::time::Duration::from_secs(90))
        .timeout(std::time::Duration::from_secs(15))
        .build()?;
    let _ = CLIENT.set(built.clone());
    Ok(built)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct VaultTokenCacheKey {
    vault_addr: String,
    namespace: Option<String>,
    token_file: Option<PathBuf>,
    env_json_file: Option<PathBuf>,
    approle_mount: String,
    approle_role_id_fingerprint: Option<[u8; 32]>,
    approle_role_id_file: Option<PathBuf>,
    approle_secret_id_file: Option<PathBuf>,
}

impl VaultTokenCacheKey {
    fn from_config(config: &SecretProviderConfig) -> Self {
        use sha2::{Digest, Sha256};
        let approle_role_id_fingerprint = config.approle_role_id.as_deref().map(|role_id| {
            let digest = Sha256::digest(role_id.as_bytes());
            let mut out = [0u8; 32];
            out.copy_from_slice(&digest);
            out
        });
        Self {
            vault_addr: config.normalized_vault_addr(),
            namespace: config.namespace.clone(),
            token_file: config.token_file.clone(),
            env_json_file: config.env_json_file.clone(),
            approle_mount: config.normalized_approle_mount(),
            approle_role_id_fingerprint,
            approle_role_id_file: config.approle_role_id_file.clone(),
            approle_secret_id_file: config.approle_secret_id_file.clone(),
        }
    }
}

#[derive(Clone)]
struct CachedVaultToken {
    token: String,
    source_mtime: Option<SystemTime>,
}

type VaultTokenStore = Arc<RwLock<HashMap<VaultTokenCacheKey, CachedVaultToken>>>;

fn shared_vault_token_store() -> VaultTokenStore {
    static STORE: std::sync::OnceLock<VaultTokenStore> = std::sync::OnceLock::new();
    STORE
        .get_or_init(|| Arc::new(RwLock::new(HashMap::new())))
        .clone()
}

fn read_trimmed_file(path: &Path, label: &str) -> Result<String, AppError> {
    let raw = std::fs::read_to_string(path).map_err(|_| {
        AppError::forbidden(format!("failed to read {label} from '{}'", path.display()))
    })?;
    let trimmed = raw.trim().to_string();
    if trimmed.is_empty() {
        return Err(AppError::forbidden(format!(
            "{label} file '{}' is empty",
            path.display()
        )));
    }
    Ok(trimmed)
}

fn read_token_from_env_json(path: &Path) -> Result<String, AppError> {
    let raw = std::fs::read_to_string(path).map_err(|_| {
        AppError::forbidden(format!(
            "failed to read MDN_AGENTS_VAULT_ENV_JSON from '{}'",
            path.display()
        ))
    })?;
    let parsed: Value = serde_json::from_str(&raw).map_err(|_| {
        AppError::bad_request(format!(
            "MDN_AGENTS_VAULT_ENV_JSON file '{}' is not valid JSON",
            path.display()
        ))
    })?;
    let candidate = parsed
        .get("MDN_AGENTS_VAULT_TOKEN")
        .or_else(|| parsed.get("VAULT_TOKEN"))
        .or_else(|| parsed.get("vault_token"))
        .or_else(|| parsed.get("client_token"))
        .or_else(|| parsed.get("token"))
        .or_else(|| parsed.pointer("/auth/client_token"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(ToString::to_string);
    candidate.ok_or_else(|| {
        AppError::forbidden(format!(
            "MDN_AGENTS_VAULT_ENV_JSON file '{}' does not contain a Vault token",
            path.display()
        ))
    })
}

fn file_mtime(path: &Path) -> Option<SystemTime> {
    std::fs::metadata(path)
        .ok()
        .and_then(|meta| meta.modified().ok())
}

#[allow(dead_code)]
pub(crate) struct VaultSecretProvider {
    client: reqwest::Client,
    active_tokens: VaultTokenStore,
}

#[allow(dead_code)]
impl VaultSecretProvider {
    pub(crate) fn new() -> Result<Self, AppError> {
        Ok(Self {
            client: shared_vault_http_client()?,
            active_tokens: shared_vault_token_store(),
        })
    }

    fn health_url(config: &SecretProviderConfig) -> String {
        format!("{}/v1/sys/health", config.normalized_vault_addr())
    }

    fn token_lookup_self_url(config: &SecretProviderConfig) -> String {
        format!(
            "{}/v1/auth/token/lookup-self",
            config.normalized_vault_addr()
        )
    }

    fn approle_login_url(config: &SecretProviderConfig) -> String {
        format!(
            "{}/v1/auth/{}/login",
            config.normalized_vault_addr(),
            config.normalized_approle_mount()
        )
    }

    fn kv_read_url(config: &SecretProviderConfig, secret_ref: &SecretRef) -> String {
        format!(
            "{}/v1/{}/data/{}",
            config.normalized_vault_addr(),
            config.normalized_mount(),
            secret_ref.path.trim_matches('/')
        )
    }

    fn kv_write_url(config: &SecretProviderConfig, secret_ref: &SecretRef) -> String {
        Self::kv_read_url(config, secret_ref)
    }

    fn headers_for_token(
        config: &SecretProviderConfig,
        token: &str,
    ) -> Result<HeaderMap, AppError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            "X-Vault-Token",
            HeaderValue::from_str(token)
                .map_err(|_| AppError::bad_request("invalid MDN_AGENTS_VAULT_TOKEN"))?,
        );
        if let Some(namespace) = config.namespace.as_deref() {
            headers.insert(
                "X-Vault-Namespace",
                HeaderValue::from_str(namespace)
                    .map_err(|_| AppError::bad_request("invalid MDN_AGENTS_VAULT_NAMESPACE"))?,
            );
        }
        Ok(headers)
    }

    fn headers(config: &SecretProviderConfig) -> Result<HeaderMap, AppError> {
        let token = config
            .token
            .as_deref()
            .ok_or_else(|| AppError::forbidden("MDN_AGENTS_VAULT_TOKEN is required"))?;
        Self::headers_for_token(config, token)
    }

    fn load_token_from_configured_file(
        config: &SecretProviderConfig,
    ) -> Result<Option<(String, Option<SystemTime>)>, AppError> {
        if let Some(ref path) = config.token_file {
            let mtime = file_mtime(path);
            let token = read_trimmed_file(path, "MDN_AGENTS_VAULT_TOKEN_FILE")?;
            return Ok(Some((token, mtime)));
        }
        if let Some(ref path) = config.env_json_file {
            let mtime = file_mtime(path);
            let token = read_token_from_env_json(path)?;
            return Ok(Some((token, mtime)));
        }
        Ok(None)
    }

    fn configured_file_mtime(config: &SecretProviderConfig) -> Option<SystemTime> {
        config
            .token_file
            .as_deref()
            .or(config.env_json_file.as_deref())
            .and_then(file_mtime)
    }

    async fn login_approle(&self, config: &SecretProviderConfig) -> Result<String, AppError> {
        let role_id = if let Some(ref path) = config.approle_role_id_file {
            read_trimmed_file(path, "MDN_AGENTS_VAULT_ROLE_ID_FILE")?
        } else if let Some(ref role_id) = config.approle_role_id {
            role_id.clone()
        } else {
            return Err(AppError::forbidden(
                "MDN_AGENTS_VAULT_ROLE_ID is required for Vault AppRole login",
            ));
        };
        let secret_id = if let Some(ref path) = config.approle_secret_id_file {
            read_trimmed_file(path, "MDN_AGENTS_VAULT_SECRET_ID_FILE")?
        } else if let Some(ref secret_id) = config.approle_secret_id {
            secret_id.clone()
        } else {
            return Err(AppError::forbidden(
                "MDN_AGENTS_VAULT_SECRET_ID is required for Vault AppRole login",
            ));
        };

        let mut request = self
            .client
            .post(Self::approle_login_url(config))
            .json(&json!({
                "role_id": role_id,
                "secret_id": secret_id,
            }));
        if let Some(namespace) = config.namespace.as_deref() {
            request = request.header(
                "X-Vault-Namespace",
                HeaderValue::from_str(namespace)
                    .map_err(|_| AppError::bad_request("invalid MDN_AGENTS_VAULT_NAMESPACE"))?,
            );
        }
        let response = request.send().await?;
        let status = response.status();
        if !status.is_success() {
            return Err(AppError::forbidden(format!(
                "vault AppRole login failed with status {status}"
            )));
        }
        let body: Value = response.json().await?;
        body.pointer("/auth/client_token")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToString::to_string)
            .ok_or_else(|| {
                AppError::bad_request("vault AppRole login response missing auth.client_token")
            })
    }

    async fn resolve_active_token(
        &self,
        config: &SecretProviderConfig,
    ) -> Result<String, AppError> {
        let key = VaultTokenCacheKey::from_config(config);

        if config.token_file.is_some() || config.env_json_file.is_some() {
            let current_mtime = Self::configured_file_mtime(config);
            {
                let guard = self.active_tokens.read().await;
                if let Some(entry) = guard.get(&key)
                    && current_mtime.is_some()
                    && entry.source_mtime == current_mtime
                {
                    return Ok(entry.token.clone());
                }
            }
            let mut guard = self.active_tokens.write().await;
            let refreshed_mtime = Self::configured_file_mtime(config);
            if let Some(entry) = guard.get(&key)
                && refreshed_mtime.is_some()
                && entry.source_mtime == refreshed_mtime
            {
                return Ok(entry.token.clone());
            }
            match Self::load_token_from_configured_file(config) {
                Ok(Some((token, mtime))) => {
                    guard.insert(
                        key,
                        CachedVaultToken {
                            token: token.clone(),
                            source_mtime: mtime,
                        },
                    );
                    return Ok(token);
                }
                Ok(None) => {}
                Err(file_err) => {
                    if config.has_approle_configured() {
                        let token = self.login_approle(config).await?;
                        guard.insert(
                            key,
                            CachedVaultToken {
                                token: token.clone(),
                                source_mtime: None,
                            },
                        );
                        return Ok(token);
                    }
                    if let Some(ref static_token) = config.token {
                        guard.insert(
                            key,
                            CachedVaultToken {
                                token: static_token.clone(),
                                source_mtime: None,
                            },
                        );
                        return Ok(static_token.clone());
                    }
                    return Err(file_err);
                }
            }
        }

        if config.has_approle_configured() {
            {
                let guard = self.active_tokens.read().await;
                if let Some(entry) = guard.get(&key) {
                    return Ok(entry.token.clone());
                }
            }
            let mut guard = self.active_tokens.write().await;
            if let Some(entry) = guard.get(&key) {
                return Ok(entry.token.clone());
            }
            let token = self.login_approle(config).await?;
            guard.insert(
                key,
                CachedVaultToken {
                    token: token.clone(),
                    source_mtime: None,
                },
            );
            return Ok(token);
        }

        config
            .token
            .clone()
            .ok_or_else(|| AppError::forbidden("MDN_AGENTS_VAULT_TOKEN is required"))
    }

    async fn reload_token_after_auth_failure(
        &self,
        config: &SecretProviderConfig,
        failed_token: &str,
    ) -> Result<Option<String>, AppError> {
        if !config.has_dynamic_token_source() {
            return Ok(None);
        }
        let key = VaultTokenCacheKey::from_config(config);
        let mut guard = self.active_tokens.write().await;

        // If another concurrent request already rotated the active token, reuse it immediately.
        if let Some(entry) = guard.get(&key)
            && entry.token != failed_token
        {
            return Ok(Some(entry.token.clone()));
        }

        if config.token_file.is_some() || config.env_json_file.is_some() {
            match Self::load_token_from_configured_file(config) {
                Ok(Some((token, mtime))) => {
                    let rotated = token != failed_token;
                    guard.insert(
                        key.clone(),
                        CachedVaultToken {
                            token: token.clone(),
                            source_mtime: mtime,
                        },
                    );
                    if rotated {
                        return Ok(Some(token));
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    if !config.has_approle_configured() {
                        return Err(err);
                    }
                }
            }
        }

        if config.has_approle_configured() {
            let token = self.login_approle(config).await?;
            guard.insert(
                key,
                CachedVaultToken {
                    token: token.clone(),
                    source_mtime: None,
                },
            );
            return Ok(Some(token));
        }

        Ok(None)
    }

    fn is_auth_retry_status(status: StatusCode) -> bool {
        status == StatusCode::FORBIDDEN || status == StatusCode::UNAUTHORIZED
    }

    pub(crate) async fn verify_readiness(
        &self,
        config: &SecretProviderConfig,
        timeout: Duration,
    ) -> Result<(), AppError> {
        let mut active_token = self.resolve_active_token(config).await?;

        // 1. Verify Vault is reachable and unsealed via /v1/sys/health.
        let health_response = self
            .client
            .get(Self::health_url(config))
            .headers(Self::headers_for_token(config, &active_token)?)
            .timeout(timeout)
            .send()
            .await
            .map_err(|_| AppError::bad_request("vault health endpoint is unreachable"))?;
        let health_status = health_response.status();
        // Vault /v1/sys/health returns 200 (active), 429 (unsealed standby), 472/473 (DR/perf standby),
        // 501 (uninitialized), 503 (sealed).
        if !(health_status.is_success() || health_status == StatusCode::TOO_MANY_REQUESTS) {
            return Err(AppError::bad_request(format!(
                "vault sys/health check failed with status {health_status}"
            )));
        }

        // 2. Verify active Vault token is accepted via /v1/auth/token/lookup-self (with reload-on-403).
        let mut lookup_response = self
            .client
            .get(Self::token_lookup_self_url(config))
            .headers(Self::headers_for_token(config, &active_token)?)
            .timeout(timeout)
            .send()
            .await
            .map_err(|_| AppError::bad_request("vault token lookup endpoint is unreachable"))?;
        if Self::is_auth_retry_status(lookup_response.status())
            && let Some(refreshed) = self
                .reload_token_after_auth_failure(config, &active_token)
                .await?
        {
            active_token = refreshed;
            lookup_response = self
                .client
                .get(Self::token_lookup_self_url(config))
                .headers(Self::headers_for_token(config, &active_token)?)
                .timeout(timeout)
                .send()
                .await
                .map_err(|_| AppError::bad_request("vault token lookup endpoint is unreachable"))?;
        }
        let lookup_status = lookup_response.status();
        if !lookup_status.is_success() {
            return Err(AppError::bad_request(format!(
                "vault token verification failed with status {lookup_status}"
            )));
        }
        Ok(())
    }

    fn parse_kv_v2_secret(value: Value, secret_ref: &SecretRef) -> Result<SecretValue, AppError> {
        let secret_value = value
            .get("data")
            .and_then(|data| data.get("data"))
            .and_then(|data| data.get(&secret_ref.key))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                AppError::bad_request(format!("vault secret key '{}' is missing", secret_ref.key))
            })?;
        Ok(SecretValue {
            value: secret_value.to_string(),
        })
    }
}

#[async_trait]
impl SecretProvider for VaultSecretProvider {
    async fn health_check(&self, config: &SecretProviderConfig) -> Result<(), AppError> {
        let active_token = self.resolve_active_token(config).await?;
        let mut response = self
            .client
            .get(Self::health_url(config))
            .headers(Self::headers_for_token(config, &active_token)?)
            .send()
            .await?;
        if Self::is_auth_retry_status(response.status())
            && let Some(refreshed) = self
                .reload_token_after_auth_failure(config, &active_token)
                .await?
        {
            response = self
                .client
                .get(Self::health_url(config))
                .headers(Self::headers_for_token(config, &refreshed)?)
                .send()
                .await?;
        }
        if response.status().is_success() {
            return Ok(());
        }
        Err(AppError::bad_request(format!(
            "vault health check failed with status {}",
            response.status()
        )))
    }

    async fn read_secret(
        &self,
        config: &SecretProviderConfig,
        secret_ref: &SecretRef,
    ) -> Result<SecretValue, AppError> {
        let mut active_token = self.resolve_active_token(config).await?;
        let mut cache_key = VaultSecretCacheKey::new(config, &active_token, secret_ref);
        if let Some(cached_val) = {
            let mut cache = vault_secret_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.retain(|_, entry| entry.cached_at.elapsed() < VAULT_SECRET_CACHE_TTL);
            cache.get(&cache_key).map(|entry| entry.value.clone())
        } {
            return Ok(SecretValue { value: cached_val });
        }

        let mut response = self
            .client
            .get(Self::kv_read_url(config, secret_ref))
            .headers(Self::headers_for_token(config, &active_token)?)
            .send()
            .await?;
        if Self::is_auth_retry_status(response.status())
            && let Some(refreshed) = self
                .reload_token_after_auth_failure(config, &active_token)
                .await?
        {
            active_token = refreshed;
            cache_key = VaultSecretCacheKey::new(config, &active_token, secret_ref);
            response = self
                .client
                .get(Self::kv_read_url(config, secret_ref))
                .headers(Self::headers_for_token(config, &active_token)?)
                .send()
                .await?;
        }
        let status = response.status();
        if !status.is_success() {
            return Err(AppError::bad_request(format!(
                "vault secret read failed with status {status}"
            )));
        }
        let value: Value = response.json().await?;
        let parsed = Self::parse_kv_v2_secret(value, secret_ref)?;
        {
            let mut cache = vault_secret_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if cache.len() >= VAULT_SECRET_CACHE_MAX_ENTRIES
                && let Some(oldest) = cache
                    .iter()
                    .min_by_key(|(_, entry)| entry.cached_at)
                    .map(|(k, _)| k.clone())
            {
                cache.remove(&oldest);
            }
            cache.insert(
                cache_key,
                CachedVaultSecretEntry {
                    value: parsed.value.clone(),
                    cached_at: std::time::Instant::now(),
                },
            );
        }
        Ok(parsed)
    }

    async fn write_secret(
        &self,
        config: &SecretProviderConfig,
        secret_ref: &SecretRef,
        value: &SecretValue,
    ) -> Result<(), AppError> {
        let active_token = self.resolve_active_token(config).await?;
        let payload = serde_json::json!({
            "data": {
                (secret_ref.key.clone()): value.expose_for_provider_use()
            }
        });
        let mut response = self
            .client
            .post(Self::kv_write_url(config, secret_ref))
            .headers(Self::headers_for_token(config, &active_token)?)
            .json(&payload)
            .send()
            .await?;
        if Self::is_auth_retry_status(response.status())
            && let Some(refreshed) = self
                .reload_token_after_auth_failure(config, &active_token)
                .await?
        {
            response = self
                .client
                .post(Self::kv_write_url(config, secret_ref))
                .headers(Self::headers_for_token(config, &refreshed)?)
                .json(&payload)
                .send()
                .await?;
        }
        let status = response.status();
        if status.is_success() {
            let mut cache = vault_secret_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let target_addr = config.normalized_vault_addr();
            let target_mount = config.normalized_mount();
            let target_path = secret_ref.path.trim_matches('/');
            cache.retain(|k, _| {
                !(k.vault_addr == target_addr
                    && k.mount == target_mount
                    && k.namespace == config.namespace
                    && k.path == target_path
                    && k.key == secret_ref.key)
            });
            return Ok(());
        }
        Err(AppError::bad_request(format!(
            "vault secret write failed with status {status}"
        )))
    }
}

fn validate_secret_component(label: &str, value: &str) -> Result<(), AppError> {
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed.contains("..")
        || trimmed.starts_with('/')
        || trimmed.contains('#')
        || trimmed.contains('?')
        || trimmed.chars().any(char::is_whitespace)
    {
        return Err(AppError::bad_request(format!("invalid secret {label}")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        ReservedSecretProvider, SecretProvider, SecretProviderConfig, SecretProviderKind,
        SecretRef, VaultSecretProvider, secret_provider_from_lookup, validate_secret_component,
    };
    use axum::{
        Json, Router,
        extract::State,
        http::{HeaderMap as AxumHeaderMap, StatusCode},
        routing::{get, post},
    };
    use serde_json::json;

    #[derive(Clone)]
    struct VaultMockState {
        token: String,
        namespace: String,
    }

    async fn mock_vault_kv(
        State(state): State<VaultMockState>,
        headers: AxumHeaderMap,
    ) -> Result<Json<serde_json::Value>, StatusCode> {
        let token = headers
            .get("x-vault-token")
            .and_then(|value| value.to_str().ok());
        let namespace = headers
            .get("x-vault-namespace")
            .and_then(|value| value.to_str().ok());
        if token != Some(state.token.as_str()) || namespace != Some(state.namespace.as_str()) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        Ok(Json(json!({
            "data": {
                "data": {
                    "api_key": "mock-vault-key"
                }
            }
        })))
    }

    async fn mock_vault_kv_write(
        State(state): State<VaultMockState>,
        headers: AxumHeaderMap,
        Json(body): Json<serde_json::Value>,
    ) -> Result<StatusCode, StatusCode> {
        let token = headers
            .get("x-vault-token")
            .and_then(|value| value.to_str().ok());
        let namespace = headers
            .get("x-vault-namespace")
            .and_then(|value| value.to_str().ok());
        if token != Some(state.token.as_str()) || namespace != Some(state.namespace.as_str()) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        if body["data"]["api_key"] != "rotated-vault-key" {
            return Err(StatusCode::BAD_REQUEST);
        }
        Ok(StatusCode::NO_CONTENT)
    }

    #[test]
    fn secret_provider_config_requires_vault_addr() {
        assert!(SecretProviderConfig::from_lookup(|_| None).is_err());
    }

    #[test]
    fn secret_provider_kind_defaults_to_reserved() {
        let kind = SecretProviderKind::from_lookup(&|_| None).expect("kind");

        assert_eq!(kind, SecretProviderKind::Reserved);
    }

    #[test]
    fn secret_provider_kind_allows_explicit_vault() {
        let kind = SecretProviderKind::from_lookup(&|key| match key {
            "MDN_AGENTS_SECRET_PROVIDER" => Some(" vault ".to_string()),
            _ => None,
        })
        .expect("kind");

        assert_eq!(kind, SecretProviderKind::Vault);
    }

    #[test]
    fn secret_provider_kind_rejects_unknown_values() {
        assert!(
            SecretProviderKind::from_lookup(&|key| match key {
                "MDN_AGENTS_SECRET_PROVIDER" => Some("file".to_string()),
                _ => None,
            })
            .is_err()
        );
    }

    #[tokio::test]
    async fn secret_provider_selector_keeps_reserved_as_default() {
        let provider = secret_provider_from_lookup(&|_| None).expect("provider");
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some("http://vault:8200".to_string()),
            _ => None,
        })
        .expect("vault config");
        let secret_ref = SecretRef::new("providers/openai", "api_key").expect("secret ref");

        assert!(provider.read_secret(&config, &secret_ref).await.is_err());
    }

    #[tokio::test]
    async fn secret_provider_selector_allows_explicit_vault() {
        let provider = secret_provider_from_lookup(&|key| match key {
            "MDN_AGENTS_SECRET_PROVIDER" => Some("vault".to_string()),
            _ => None,
        })
        .expect("provider");
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some("http://vault:8200".to_string()),
            _ => None,
        })
        .expect("vault config");

        let error = provider
            .health_check(&config)
            .await
            .expect_err("vault token");

        assert_eq!(error.status, StatusCode::FORBIDDEN);
        assert_eq!(error.message, "MDN_AGENTS_VAULT_TOKEN is required");
    }

    #[test]
    fn secret_provider_config_defaults_mount() {
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some("http://vault:8200".to_string()),
            _ => None,
        })
        .expect("vault config");

        assert_eq!(config.vault_addr, "http://vault:8200");
        assert_eq!(config.mount, "secret");
        assert_eq!(config.namespace, None);
        assert_eq!(config.token, None);
    }

    #[test]
    fn secret_provider_config_allows_namespace_mount_and_token() {
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some("http://vault:8200".to_string()),
            "MDN_AGENTS_VAULT_NAMESPACE" => Some("agent-os".to_string()),
            "MDN_AGENTS_VAULT_MOUNT" => Some("kv".to_string()),
            "MDN_AGENTS_VAULT_TOKEN" => Some("dev-token".to_string()),
            _ => None,
        })
        .expect("vault config");

        assert_eq!(config.namespace.as_deref(), Some("agent-os"));
        assert_eq!(config.mount, "kv");
        assert_eq!(config.token.as_deref(), Some("dev-token"));
    }

    #[test]
    fn secret_debug_output_redacts_sensitive_values() {
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some("http://vault:8200".to_string()),
            "MDN_AGENTS_VAULT_TOKEN" => Some("dev-token".to_string()),
            _ => None,
        })
        .expect("vault config");
        let secret = super::SecretValue {
            value: "resolved-key".to_string(),
        };

        assert!(!format!("{config:?}").contains("dev-token"));
        assert!(!format!("{secret:?}").contains("resolved-key"));
    }

    #[test]
    fn secret_refs_reject_absolute_or_parent_paths() {
        assert!(SecretRef::new("providers/openai", "api_key").is_ok());
        assert!(SecretRef::new("/providers/openai", "api_key").is_err());
        assert!(SecretRef::new("../providers/openai", "api_key").is_err());
        assert!(validate_secret_component("key", "").is_err());
    }

    #[tokio::test]
    async fn reserved_secret_provider_fails_closed() {
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some("http://vault:8200".to_string()),
            _ => None,
        })
        .expect("vault config");
        let secret_ref = SecretRef::new("providers/openai", "api_key").expect("secret ref");
        let provider = ReservedSecretProvider;

        assert!(provider.health_check(&config).await.is_err());
        assert!(provider.read_secret(&config, &secret_ref).await.is_err());
        assert!(
            provider
                .write_secret(
                    &config,
                    &secret_ref,
                    &super::SecretValue::from_plaintext("secret")
                )
                .await
                .is_err()
        );
    }

    #[test]
    fn vault_secret_provider_builds_kv_v2_urls_with_trimmed_slashes() {
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some("http://vault:8200/".to_string()),
            "MDN_AGENTS_VAULT_MOUNT" => Some("/kv/".to_string()),
            "MDN_AGENTS_VAULT_TOKEN" => Some("dev-token".to_string()),
            _ => None,
        })
        .expect("vault config");
        let secret_ref = SecretRef::new("providers/openai", "api_key").expect("secret ref");

        assert_eq!(
            VaultSecretProvider::health_url(&config),
            "http://vault:8200/v1/sys/health"
        );
        assert_eq!(
            VaultSecretProvider::kv_read_url(&config, &secret_ref),
            "http://vault:8200/v1/kv/data/providers/openai"
        );
    }

    #[test]
    fn vault_secret_provider_sets_optional_namespace_header() {
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some("http://vault:8200".to_string()),
            "MDN_AGENTS_VAULT_NAMESPACE" => Some("agent-os".to_string()),
            "MDN_AGENTS_VAULT_TOKEN" => Some("dev-token".to_string()),
            _ => None,
        })
        .expect("vault config");

        let headers = VaultSecretProvider::headers(&config).expect("headers");

        assert_eq!(headers["X-Vault-Token"], "dev-token");
        assert_eq!(headers["X-Vault-Namespace"], "agent-os");
    }

    #[test]
    fn vault_secret_provider_requires_token_before_network_io() {
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some("http://vault:8200".to_string()),
            _ => None,
        })
        .expect("vault config");

        assert!(VaultSecretProvider::headers(&config).is_err());
    }

    #[test]
    fn vault_secret_provider_parses_kv_v2_secret_values() {
        let secret_ref = SecretRef::new("providers/openai", "api_key").expect("secret ref");
        let secret = VaultSecretProvider::parse_kv_v2_secret(
            json!({"data": {"data": {"api_key": "resolved-key"}}}),
            &secret_ref,
        )
        .expect("secret");

        assert_eq!(secret.expose_for_provider_use(), "resolved-key");
        assert!(
            VaultSecretProvider::parse_kv_v2_secret(json!({"data": {"data": {}}}), &secret_ref)
                .is_err()
        );
    }

    #[tokio::test]
    async fn vault_secret_provider_reads_kv_v2_secret_over_http() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let addr = listener.local_addr().expect("local addr");
        let app = Router::new()
            .route("/v1/kv/data/providers/openai", get(mock_vault_kv))
            .with_state(VaultMockState {
                token: "dev-token".to_string(),
                namespace: "agent-os".to_string(),
            });
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("mock vault");
        });
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some(format!("http://{addr}/")),
            "MDN_AGENTS_VAULT_MOUNT" => Some("/kv/".to_string()),
            "MDN_AGENTS_VAULT_NAMESPACE" => Some("agent-os".to_string()),
            "MDN_AGENTS_VAULT_TOKEN" => Some("dev-token".to_string()),
            _ => None,
        })
        .expect("vault config");
        let secret_ref = SecretRef::new("providers/openai", "api_key").expect("secret ref");
        let provider = VaultSecretProvider::new().expect("provider");

        let secret = provider
            .read_secret(&config, &secret_ref)
            .await
            .expect("secret");

        server.abort();
        assert_eq!(secret.expose_for_provider_use(), "mock-vault-key");
    }

    #[tokio::test]
    async fn vault_secret_provider_writes_kv_v2_secret_over_http() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let addr = listener.local_addr().expect("addr");
        let router = Router::new()
            .route("/v1/kv/data/providers/openai", post(mock_vault_kv_write))
            .with_state(VaultMockState {
                token: "test-token".to_string(),
                namespace: "agent-os".to_string(),
            });
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.expect("mock vault");
        });
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some(format!("http://{addr}")),
            "MDN_AGENTS_VAULT_MOUNT" => Some("kv".to_string()),
            "MDN_AGENTS_VAULT_NAMESPACE" => Some("agent-os".to_string()),
            "MDN_AGENTS_VAULT_TOKEN" => Some("test-token".to_string()),
            _ => None,
        })
        .expect("vault config");
        let secret_ref = SecretRef::new("providers/openai", "api_key").expect("secret ref");
        let provider = VaultSecretProvider::new().expect("provider");

        provider
            .write_secret(
                &config,
                &secret_ref,
                &super::SecretValue::from_plaintext("rotated-vault-key"),
            )
            .await
            .expect("write secret");

        server.abort();
    }

    #[test]
    fn secret_debug_output_redacts_approle_credentials() {
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some("http://vault:8200".to_string()),
            "MDN_AGENTS_VAULT_ROLE_ID" => Some("secret-role-id-123".to_string()),
            "MDN_AGENTS_VAULT_SECRET_ID" => Some("secret-id-456".to_string()),
            _ => None,
        })
        .expect("vault config");

        let rendered = format!("{config:?}");
        assert!(!rendered.contains("secret-role-id-123"));
        assert!(!rendered.contains("secret-id-456"));
        assert!(config.has_approle_configured());
        assert!(config.has_dynamic_token_source());
        assert!(config.has_auth_configured());
    }

    #[tokio::test]
    async fn vault_secret_provider_reloads_rotated_token_file_after_403() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tokio::sync::RwLock;

        #[derive(Clone)]
        struct RotatingVaultState {
            accepted_token: Arc<RwLock<String>>,
            forbidden_count: Arc<AtomicUsize>,
            success_count: Arc<AtomicUsize>,
        }

        async fn rotating_kv(
            State(state): State<RotatingVaultState>,
            headers: AxumHeaderMap,
        ) -> Result<Json<serde_json::Value>, StatusCode> {
            let provided = headers
                .get("x-vault-token")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default();
            let expected = state.accepted_token.read().await.clone();
            if provided != expected {
                state.forbidden_count.fetch_add(1, Ordering::SeqCst);
                return Err(StatusCode::FORBIDDEN);
            }
            state.success_count.fetch_add(1, Ordering::SeqCst);
            Ok(Json(json!({
                "data": {
                    "data": {
                        "api_key": format!("secret-for-{expected}")
                    }
                }
            })))
        }

        let token_path = std::env::temp_dir().join(format!(
            "mdn-agents-vault-token-{}.txt",
            uuid::Uuid::new_v4()
        ));
        std::fs::write(&token_path, "vault-token-v1\n").expect("write initial token");

        let mock_state = RotatingVaultState {
            accepted_token: Arc::new(RwLock::new("vault-token-v1".to_string())),
            forbidden_count: Arc::new(AtomicUsize::new(0)),
            success_count: Arc::new(AtomicUsize::new(0)),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let addr = listener.local_addr().expect("addr");
        let router = Router::new()
            .route("/v1/kv/data/providers/openai", get(rotating_kv))
            .route("/v1/kv/data/providers/anthropic", get(rotating_kv))
            .with_state(mock_state.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.expect("mock vault");
        });

        let token_file_str = token_path.to_string_lossy().to_string();
        let config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some(format!("http://{addr}")),
            "MDN_AGENTS_VAULT_MOUNT" => Some("kv".to_string()),
            "MDN_AGENTS_VAULT_TOKEN_FILE" => Some(token_file_str.clone()),
            _ => None,
        })
        .expect("vault config");

        let provider = VaultSecretProvider::new().expect("provider");
        let ref1 = SecretRef::new("providers/openai", "api_key").expect("secret ref 1");
        let first = provider
            .read_secret(&config, &ref1)
            .await
            .expect("initial read");
        assert_eq!(first.expose_for_provider_use(), "secret-for-vault-token-v1");

        // Rotate token on Vault and write new token to file WITHOUT advancing mtime by pinning the
        // cached entry's mtime to match the file, forcing the 403 -> reload -> 200 path!
        *mock_state.accepted_token.write().await = "vault-token-v2".to_string();
        std::fs::write(&token_path, "vault-token-v2\n").expect("write rotated token");
        {
            let key = super::VaultTokenCacheKey::from_config(&config);
            let mut guard = provider.active_tokens.write().await;
            if let Some(entry) = guard.get_mut(&key) {
                entry.source_mtime = super::file_mtime(&token_path);
            }
        }

        let ref2 = SecretRef::new("providers/anthropic", "api_key").expect("secret ref 2");
        let second = provider
            .read_secret(&config, &ref2)
            .await
            .expect("recovered read after 403");
        assert_eq!(
            second.expose_for_provider_use(),
            "secret-for-vault-token-v2"
        );
        assert_eq!(mock_state.forbidden_count.load(Ordering::SeqCst), 1);
        assert_eq!(mock_state.success_count.load(Ordering::SeqCst), 2);

        server.abort();
        let _ = std::fs::remove_file(&token_path);
    }

    #[tokio::test]
    async fn vault_secret_provider_reloads_env_json_and_approle_after_403() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tokio::sync::RwLock;

        // 1. Verify MDN_AGENTS_VAULT_ENV_JSON rotation.
        let env_json_path = std::env::temp_dir().join(format!(
            "mdn-agents-vault-env-{}.json",
            uuid::Uuid::new_v4()
        ));
        std::fs::write(
            &env_json_path,
            serde_json::to_string(&json!({ "VAULT_TOKEN": "env-token-v1" })).unwrap(),
        )
        .expect("write env json v1");

        #[derive(Clone)]
        struct AppRoleMockState {
            accepted_token: Arc<RwLock<String>>,
            approle_logins: Arc<AtomicUsize>,
            forbidden_count: Arc<AtomicUsize>,
        }

        async fn mock_approle_login(
            State(state): State<AppRoleMockState>,
            Json(body): Json<serde_json::Value>,
        ) -> Result<Json<serde_json::Value>, StatusCode> {
            if body["role_id"] != "role-1" || body["secret_id"] != "secret-1" {
                return Err(StatusCode::FORBIDDEN);
            }
            let n = state.approle_logins.fetch_add(1, Ordering::SeqCst) + 1;
            let issued = format!("approle-token-v{n}");
            *state.accepted_token.write().await = issued.clone();
            Ok(Json(json!({ "auth": { "client_token": issued } })))
        }

        async fn mock_kv_read(
            State(state): State<AppRoleMockState>,
            headers: AxumHeaderMap,
        ) -> Result<Json<serde_json::Value>, StatusCode> {
            let provided = headers
                .get("x-vault-token")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default();
            let expected = state.accepted_token.read().await.clone();
            if provided != expected {
                state.forbidden_count.fetch_add(1, Ordering::SeqCst);
                return Err(StatusCode::FORBIDDEN);
            }
            Ok(Json(json!({
                "data": { "data": { "api_key": format!("val-{expected}") } }
            })))
        }

        async fn mock_sys_health() -> StatusCode {
            StatusCode::OK
        }

        async fn mock_lookup_self(
            State(state): State<AppRoleMockState>,
            headers: AxumHeaderMap,
        ) -> StatusCode {
            let provided = headers
                .get("x-vault-token")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default();
            if provided == *state.accepted_token.read().await {
                StatusCode::OK
            } else {
                state.forbidden_count.fetch_add(1, Ordering::SeqCst);
                StatusCode::FORBIDDEN
            }
        }

        let mock_state = AppRoleMockState {
            accepted_token: Arc::new(RwLock::new("env-token-v1".to_string())),
            approle_logins: Arc::new(AtomicUsize::new(0)),
            forbidden_count: Arc::new(AtomicUsize::new(0)),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let addr = listener.local_addr().expect("addr");
        let router = Router::new()
            .route("/v1/auth/approle/login", post(mock_approle_login))
            .route("/v1/sys/health", get(mock_sys_health))
            .route("/v1/auth/token/lookup-self", get(mock_lookup_self))
            .route("/v1/kv/data/providers/p1", get(mock_kv_read))
            .route("/v1/kv/data/providers/p2", get(mock_kv_read))
            .with_state(mock_state.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.expect("mock vault");
        });

        let env_json_str = env_json_path.to_string_lossy().to_string();
        let env_config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some(format!("http://{addr}")),
            "MDN_AGENTS_VAULT_MOUNT" => Some("kv".to_string()),
            "MDN_AGENTS_VAULT_ENV_JSON" => Some(env_json_str.clone()),
            _ => None,
        })
        .expect("env json config");

        let provider = VaultSecretProvider::new().expect("provider");
        let secret1 = provider
            .read_secret(
                &env_config,
                &SecretRef::new("providers/p1", "api_key").unwrap(),
            )
            .await
            .expect("read via env json");
        assert_eq!(secret1.expose_for_provider_use(), "val-env-token-v1");

        // Rotate env json token and verify verify_readiness recovers cleanly on 403.
        *mock_state.accepted_token.write().await = "env-token-v2".to_string();
        std::fs::write(
            &env_json_path,
            serde_json::to_string(&json!({ "MDN_AGENTS_VAULT_TOKEN": "env-token-v2" })).unwrap(),
        )
        .expect("write env json v2");
        {
            let key = super::VaultTokenCacheKey::from_config(&env_config);
            let mut guard = provider.active_tokens.write().await;
            if let Some(entry) = guard.get_mut(&key) {
                entry.source_mtime = super::file_mtime(&env_json_path);
            }
        }
        provider
            .verify_readiness(&env_config, std::time::Duration::from_secs(2))
            .await
            .expect("verify_readiness should recover after env json rotation");

        // 2. Verify AppRole login + re-login on 403.
        let approle_config = SecretProviderConfig::from_lookup(|key| match key {
            "MDN_AGENTS_VAULT_ADDR" => Some(format!("http://{addr}")),
            "MDN_AGENTS_VAULT_MOUNT" => Some("kv".to_string()),
            "MDN_AGENTS_VAULT_ROLE_ID" => Some("role-1".to_string()),
            "MDN_AGENTS_VAULT_SECRET_ID" => Some("secret-1".to_string()),
            _ => None,
        })
        .expect("approle config");

        let ar1 = provider
            .read_secret(
                &approle_config,
                &SecretRef::new("providers/p1", "api_key").unwrap(),
            )
            .await
            .expect("initial approle read");
        assert_eq!(ar1.expose_for_provider_use(), "val-approle-token-v1");
        assert_eq!(mock_state.approle_logins.load(Ordering::SeqCst), 1);

        // Expire approle-token-v1 on Vault; next read should 403 -> re-login -> 200 with v2.
        *mock_state.accepted_token.write().await = "expired-placeholder".to_string();
        let ar2 = provider
            .read_secret(
                &approle_config,
                &SecretRef::new("providers/p2", "api_key").unwrap(),
            )
            .await
            .expect("recovered approle read");
        assert_eq!(ar2.expose_for_provider_use(), "val-approle-token-v2");
        assert_eq!(mock_state.approle_logins.load(Ordering::SeqCst), 2);

        server.abort();
        let _ = std::fs::remove_file(&env_json_path);
    }
}
