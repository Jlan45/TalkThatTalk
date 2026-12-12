use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD as BASE64, URL_SAFE_NO_PAD};
use rand::RngCore;
use rusqlite::{Connection, OptionalExtension, params};
use ttt_auth::{StoredOAuthToken, TokenStore};
use ttt_core::{
    ClientKeyConfig, GatewayError, OAuthStorageConfig, ProxyConfig, QuotaSnapshot, StreamFailure,
    UpstreamConfig,
};

use crate::metrics::{MetricsStore, RequestLogEntry};
use crate::payload_archive::PayloadLocation;

const REQUEST_LOGS_NEWEST_FIRST: &str =
    "SELECT req_id, user_id, timestamp_secs, upstream, model, path, status, ttft_ms,
            duration_ms, total_bytes, input_tokens, output_tokens, total_tokens,
            cache_read_tokens, cache_write_tokens, COALESCE(log.username, users.username),
            is_stream, ttft_measured, stream_failure, upstream_id,
            EXISTS(SELECT 1 FROM request_payload_index AS p WHERE p.req_id = log.req_id)
     FROM request_logs AS log
     LEFT JOIN users ON users.id = log.user_id
     ORDER BY log.id DESC
     LIMIT ?1";

pub type OwnedClientKey = (ClientKeyConfig, Option<i64>, Option<String>);

#[derive(Debug, Clone)]
pub struct UserRecord {
    pub id: i64,
    pub username: String,
    pub password_hash: String,
    pub role: String,
    pub enabled: bool,
    pub allow_private_upstreams: bool,
    pub restrict_upstreams: bool,
    pub allowed_upstreams: Vec<String>,
    pub restrict_models: bool,
    pub allowed_models: Vec<String>,
    pub created_at: u64,
    pub updated_at: u64,
}

/// Embedded SQLite store (WAL mode) persisting upstreams (AES-256-GCM encrypted),
/// scoped client API keys, and request logs.
pub struct GatewayDb {
    conn: Mutex<Connection>,
    master_key: [u8; 32],
}

impl GatewayDb {
    pub fn open_from_config(cfg: &OAuthStorageConfig) -> Result<Self, GatewayError> {
        let db_path = PathBuf::from(&cfg.db_path);
        let key = resolve_or_create_master_key(&db_path, &cfg.master_key_env)?;
        Self::open(&db_path, key)
    }

    pub fn open(db_path: &Path, master_key: [u8; 32]) -> Result<Self, GatewayError> {
        if let Some(parent) = db_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)
                .map_err(|e| GatewayError::Config(format!("failed to create db dir: {e}")))?;
        }

        let conn = Connection::open(db_path)
            .map_err(|e| GatewayError::Config(format!("failed to open SQLite db: {e}")))?;
        init_schema(&conn, &master_key)?;

        Ok(Self {
            conn: Mutex::new(conn),
            master_key,
        })
    }

    pub fn open_in_memory(master_key: [u8; 32]) -> Result<Self, GatewayError> {
        let conn = Connection::open_in_memory()
            .map_err(|e| GatewayError::Config(format!("failed to open in-memory SQLite: {e}")))?;
        init_schema(&conn, &master_key)?;
        Ok(Self {
            conn: Mutex::new(conn),
            master_key,
        })
    }

    // =========================================================================
    // Upstreams (AES-256-GCM encrypted JSON blobs)
    // =========================================================================

    pub fn new_upstream_id() -> String {
        let mut bytes = [0; 16];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        format!("up_{}", URL_SAFE_NO_PAD.encode(bytes))
    }

    pub fn list_upstreams(&self) -> Result<Vec<UpstreamConfig>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let mut stmt = conn
            .prepare("SELECT id, nonce, ciphertext FROM upstreams ORDER BY created_at, name, id")
            .map_err(db_err)?;

        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            })
            .map_err(db_err)?;

        let mut out = Vec::new();
        for row in rows {
            let (id, nonce, ct) = row.map_err(db_err)?;
            let plain = decrypt_bytes(&self.master_key, &nonce, &ct)?;
            let mut up: UpstreamConfig = serde_json::from_slice(&plain).map_err(|e| {
                GatewayError::Internal(format!("corrupted upstream record in db: {e}"))
            })?;
            up.id = id;
            out.push(up);
        }
        Ok(out)
    }

    pub fn upsert_upstream(&self, up: &UpstreamConfig) -> Result<(), GatewayError> {
        if up.id.is_empty() {
            return Err(GatewayError::Config("missing upstream ID".into()));
        }
        let plain = serde_json::to_vec(up)
            .map_err(|e| GatewayError::Internal(format!("failed to encode upstream: {e}")))?;
        let (nonce, ct) = encrypt_bytes(&self.master_key, &plain)?;
        let now = now_secs() as i64;

        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.execute(
            "INSERT INTO upstreams (id, name, nonce, ciphertext, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?5)
             ON CONFLICT(id) DO UPDATE SET
               name = excluded.name,
               nonce = excluded.nonce,
               ciphertext = excluded.ciphertext,
               updated_at = excluded.updated_at",
            params![up.id, up.name, nonce, ct, now],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn delete_upstream(&self, id: &str) -> Result<bool, GatewayError> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let tx = conn.transaction().map_err(db_err)?;
        let affected = tx
            .execute("DELETE FROM upstreams WHERE id = ?1", params![id])
            .map_err(db_err)?;
        if affected > 0 {
            tx.execute("DELETE FROM quota_snapshots WHERE upstream_id = ?1", [id])
                .map_err(db_err)?;
            tx.execute(
                "DELETE FROM oauth_tokens WHERE account_id GLOB 'upstream:*' AND substr(account_id, -length(?1) - 1) = ':' || ?1",
                [id],
            ).map_err(db_err)?;
        }
        tx.commit().map_err(db_err)?;
        Ok(affected > 0)
    }

    // =========================================================================
    // Outbound Proxies (AES-256-GCM encrypted JSON blobs)
    // =========================================================================

    pub fn list_proxies(&self) -> Result<Vec<ProxyConfig>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let mut stmt = conn
            .prepare("SELECT nonce, ciphertext FROM proxies ORDER BY created_at ASC, name ASC")
            .map_err(db_err)?;

        let rows = stmt
            .query_map([], |row| {
                let nonce: Vec<u8> = row.get(0)?;
                let ct: Vec<u8> = row.get(1)?;
                Ok((nonce, ct))
            })
            .map_err(db_err)?;

        let mut out = Vec::new();
        for row in rows {
            let (nonce, ct) = row.map_err(db_err)?;
            let plain = decrypt_bytes(&self.master_key, &nonce, &ct)?;
            let proxy: ProxyConfig = serde_json::from_slice(&plain).map_err(|e| {
                GatewayError::Internal(format!("corrupted proxy record in db: {e}"))
            })?;
            out.push(proxy);
        }
        Ok(out)
    }

    pub fn upsert_proxy(&self, proxy: &ProxyConfig) -> Result<(), GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        self.write_proxy(&conn, proxy, true)
    }

    pub(crate) fn insert_proxies(&self, proxies: &[&ProxyConfig]) -> Result<(), GatewayError> {
        if proxies.is_empty() {
            return Ok(());
        }
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let tx = conn.transaction().map_err(db_err)?;
        for proxy in proxies {
            self.write_proxy(&tx, proxy, false)?;
        }
        tx.commit().map_err(db_err)
    }

    fn write_proxy(
        &self,
        conn: &Connection,
        proxy: &ProxyConfig,
        overwrite: bool,
    ) -> Result<(), GatewayError> {
        let plain = serde_json::to_vec(proxy)
            .map_err(|e| GatewayError::Internal(format!("failed to encode proxy: {e}")))?;
        let (nonce, ct) = encrypt_bytes(&self.master_key, &plain)?;
        let written = conn
            .execute(
                "INSERT INTO proxies (name, nonce, ciphertext, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?4)
             ON CONFLICT(name) DO UPDATE SET
               nonce = excluded.nonce,
               ciphertext = excluded.ciphertext,
               updated_at = excluded.updated_at
             WHERE ?5",
                params![proxy.name, nonce, ct, now_secs() as i64, overwrite],
            )
            .map_err(db_err)?;
        if written == 0 {
            return Err(GatewayError::Internal("代理名称在导入期间被占用".into()));
        }
        Ok(())
    }

    pub fn delete_proxy(&self, name: &str) -> Result<bool, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let affected = conn
            .execute("DELETE FROM proxies WHERE name = ?1", params![name])
            .map_err(db_err)?;
        Ok(affected > 0)
    }

    // =========================================================================
    // Client API Keys (with Provider & Model restriction switches)
    // =========================================================================

    /// Load all client keys with their effective runtime policies inherited from their owning user.
    pub fn list_client_keys(&self) -> Result<Vec<ClientKeyConfig>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let mut stmt = conn
            .prepare(
                "SELECT ck.key, ck.name, ck.enabled, ck.restrict_upstreams, ck.allowed_upstreams,
                        ck.restrict_models, ck.allowed_models, ck.owner_user_id,
                        u.enabled, u.role, u.restrict_upstreams, u.allowed_upstreams,
                        u.restrict_models, u.allowed_models
                 FROM client_keys ck
                 LEFT JOIN users u ON u.id = ck.owner_user_id
                 ORDER BY ck.created_at ASC, ck.key ASC",
            )
            .map_err(db_err)?;

        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)? != 0,
                    row.get::<_, i64>(3)? != 0,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)? != 0,
                    row.get::<_, String>(6)?,
                    row.get::<_, Option<i64>>(7)?,
                    row.get::<_, Option<i64>>(8)?,
                    row.get::<_, Option<String>>(9)?,
                    row.get::<_, Option<i64>>(10)?,
                    row.get::<_, Option<String>>(11)?,
                    row.get::<_, Option<i64>>(12)?,
                    row.get::<_, Option<String>>(13)?,
                ))
            })
            .map_err(db_err)?;

        let mut out = Vec::new();
        for row in rows {
            let (
                key,
                name,
                key_enabled,
                k_ru,
                k_au_json,
                k_rm,
                k_am_json,
                owner_user_id,
                u_enabled,
                u_role,
                u_ru,
                u_au_json,
                u_rm,
                u_am_json,
            ) = row.map_err(db_err)?;

            // When owned by a user, enforce user-level enabled/provider/model restrictions.
            let (enabled, ru, au_json, rm, am_json) = if let Some(ue) = u_enabled {
                let is_admin = u_role.as_deref() == Some("admin");
                if is_admin {
                    (
                        key_enabled && ue != 0,
                        false,
                        "[]".to_string(),
                        false,
                        "[]".to_string(),
                    )
                } else {
                    (
                        key_enabled && ue != 0,
                        u_ru.unwrap_or(0) != 0,
                        u_au_json.unwrap_or_else(|| "[]".to_string()),
                        u_rm.unwrap_or(0) != 0,
                        u_am_json.unwrap_or_else(|| "[]".to_string()),
                    )
                }
            } else {
                (key_enabled, k_ru, k_au_json, k_rm, k_am_json)
            };

            let allowed_upstreams: Vec<String> = serde_json::from_str(&au_json).unwrap_or_default();
            let allowed_models: Vec<String> = serde_json::from_str(&am_json).unwrap_or_default();
            out.push(ClientKeyConfig {
                key,
                name,
                enabled,
                restrict_upstreams: ru,
                allowed_upstreams,
                restrict_models: rm,
                allowed_models,
                owner_user_id,
            });
        }
        Ok(out)
    }

    pub fn upsert_client_key(&self, item: &ClientKeyConfig) -> Result<(), GatewayError> {
        self.upsert_client_key_with_owner(item, None)
    }

    pub fn upsert_client_key_with_owner(
        &self,
        item: &ClientKeyConfig,
        owner_user_id: Option<i64>,
    ) -> Result<(), GatewayError> {
        let au = serde_json::to_string(&item.allowed_upstreams).unwrap_or_else(|_| "[]".into());
        let am = serde_json::to_string(&item.allowed_models).unwrap_or_else(|_| "[]".into());
        let now = now_secs() as i64;

        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.execute(
            "INSERT INTO client_keys
               (key, name, enabled, restrict_upstreams, allowed_upstreams, restrict_models, allowed_models, owner_user_id, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9)
             ON CONFLICT(key) DO UPDATE SET
               name = excluded.name,
               enabled = excluded.enabled,
               restrict_upstreams = excluded.restrict_upstreams,
               allowed_upstreams = excluded.allowed_upstreams,
               restrict_models = excluded.restrict_models,
               allowed_models = excluded.allowed_models,
               owner_user_id = COALESCE(client_keys.owner_user_id, excluded.owner_user_id),
               updated_at = excluded.updated_at",
            params![
                item.key,
                item.name,
                i64::from(item.enabled),
                i64::from(item.restrict_upstreams),
                au,
                i64::from(item.restrict_models),
                am,
                owner_user_id,
                now
            ],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn list_client_keys_with_owner(&self) -> Result<Vec<OwnedClientKey>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let mut stmt = conn
            .prepare(
                "SELECT ck.key, ck.name, ck.enabled, ck.restrict_upstreams, ck.allowed_upstreams,
                        ck.restrict_models, ck.allowed_models, ck.owner_user_id, u.username
                 FROM client_keys ck
                 LEFT JOIN users u ON u.id = ck.owner_user_id
                 ORDER BY ck.created_at ASC, ck.key ASC",
            )
            .map_err(db_err)?;

        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)? != 0,
                    row.get::<_, i64>(3)? != 0,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)? != 0,
                    row.get::<_, String>(6)?,
                    row.get::<_, Option<i64>>(7)?,
                    row.get::<_, Option<String>>(8)?,
                ))
            })
            .map_err(db_err)?;

        let mut out = Vec::new();
        for row in rows {
            let (key, name, enabled, ru, au_json, rm, am_json, owner_id, owner_name) =
                row.map_err(db_err)?;
            let allowed_upstreams: Vec<String> = serde_json::from_str(&au_json).unwrap_or_default();
            let allowed_models: Vec<String> = serde_json::from_str(&am_json).unwrap_or_default();
            out.push((
                ClientKeyConfig {
                    key,
                    name,
                    enabled,
                    restrict_upstreams: ru,
                    allowed_upstreams,
                    restrict_models: rm,
                    allowed_models,
                    owner_user_id: owner_id,
                },
                owner_id,
                owner_name,
            ));
        }
        Ok(out)
    }

    pub fn get_client_key_owner(&self, key: &str) -> Result<Option<i64>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let res = conn
            .query_row(
                "SELECT owner_user_id FROM client_keys WHERE key = ?1",
                params![key],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()
            .map_err(db_err)?;
        Ok(res.flatten())
    }

    pub fn delete_client_key(&self, key: &str) -> Result<bool, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let affected = conn
            .execute("DELETE FROM client_keys WHERE key = ?1", params![key])
            .map_err(db_err)?;
        Ok(affected > 0)
    }

    // =========================================================================
    // Request Logs (async Tap worker persistence)
    // =========================================================================

    pub fn insert_request_log(&self, entry: &RequestLogEntry) -> Result<(), GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.execute(
            "INSERT OR REPLACE INTO request_logs
               (req_id, user_id, timestamp_secs, upstream, model, path, status, ttft_ms, duration_ms,
                total_bytes, input_tokens, output_tokens, total_tokens, cache_read_tokens,
                cache_write_tokens, username, is_stream, ttft_measured, stream_failure, upstream_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20)",
            params![
                entry.req_id,
                entry.user_id,
                entry.timestamp_secs as i64,
                entry.upstream,
                entry.model,
                entry.path,
                i64::from(entry.status),
                entry.ttft_ms as i64,
                entry.duration_ms as i64,
                entry.total_bytes as i64,
                entry.input_tokens as i64,
                entry.output_tokens as i64,
                entry.total_tokens as i64,
                entry.cache_read_tokens as i64,
                entry.cache_write_tokens as i64,
                entry.username,
                entry.is_stream,
                entry.ttft_measured,
                entry.stream_failure.map(StreamFailure::as_str),
                entry.upstream_id,
            ],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn load_recent_logs(&self, limit: usize) -> Result<Vec<RequestLogEntry>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let mut stmt = conn.prepare(REQUEST_LOGS_NEWEST_FIRST).map_err(db_err)?;

        let rows = stmt
            .query_map(params![limit as i64], read_request_log)
            .map_err(db_err)?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(db_err)?);
        }
        Ok(out)
    }

    /// Restore the global counters and return the highest persisted request identifier.
    pub fn restore_request_metrics(&self, metrics: &MetricsStore) -> Result<u64, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        use crate::metrics::{MAX_RECENT_LOGS, RequestTotals};
        // The log is append-only. Cache the last restored prefix, replay new rows
        // in insertion order, and load the live archive flags separately.
        let tx = conn.unchecked_transaction().map_err(db_err)?;
        let cached = tx
            .query_row(
                "SELECT log_id,max_request,totals FROM metrics_checkpoint WHERE singleton=1",
                [],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, u64>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                },
            )
            .optional()
            .map_err(db_err)?;
        let (cursor, mut max_request, mut totals) = cached
            .and_then(|(id, max, json)| {
                serde_json::from_str::<RequestTotals>(&json)
                    .ok()
                    .map(|t| (id, max, t))
            })
            .unwrap_or_default();
        let last: i64 = tx
            .query_row("SELECT COALESCE(MAX(id),0) FROM request_logs", [], |r| {
                r.get(0)
            })
            .map_err(db_err)?;
        if last > cursor {
            let mut stmt=tx.prepare("SELECT req_id,user_id,timestamp_secs,upstream,model,path,status,ttft_ms,
                duration_ms,total_bytes,input_tokens,output_tokens,total_tokens,cache_read_tokens,cache_write_tokens,
                username,is_stream,ttft_measured,stream_failure,upstream_id,0
                FROM request_logs WHERE id>?1 ORDER BY id").map_err(db_err)?;
            for row in stmt.query_map([cursor], read_request_log).map_err(db_err)? {
                let entry = row.map_err(db_err)?;
                if let Some(id) = entry
                    .req_id
                    .strip_prefix("req-")
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    max_request = max_request.max(id);
                }
                totals.record(&entry);
            }
            let json = serde_json::to_string(&totals)
                .map_err(|e| GatewayError::Internal(e.to_string()))?;
            tx.execute(
                "INSERT OR REPLACE INTO metrics_checkpoint VALUES (1,?1,?2,?3)",
                params![last, max_request, json],
            )
            .map_err(db_err)?;
        }
        let recent = tx
            .prepare(REQUEST_LOGS_NEWEST_FIRST)
            .map_err(db_err)?
            .query_map([MAX_RECENT_LOGS], read_request_log)
            .map_err(db_err)?
            .collect::<Result<_, _>>()
            .map_err(db_err)?;
        tx.commit().map_err(db_err)?;
        metrics.install_history(totals, recent);
        Ok(max_request)
    }

    pub fn load_recent_logs_for_user(
        &self,
        user_id: i64,
        limit: usize,
    ) -> Result<Vec<RequestLogEntry>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let mut stmt = conn
            .prepare(
                "SELECT req_id, user_id, timestamp_secs, upstream, model, path, status, ttft_ms,
                        duration_ms, total_bytes, input_tokens, output_tokens, total_tokens,
                        cache_read_tokens, cache_write_tokens, COALESCE(log.username, users.username),
                        is_stream, ttft_measured, stream_failure, upstream_id,
                        0
                 FROM request_logs AS log
                 LEFT JOIN users ON users.id = log.user_id
                 WHERE log.user_id = ?1
                 ORDER BY log.id DESC
                 LIMIT ?2",
            )
            .map_err(db_err)?;

        let rows = stmt
            .query_map(params![user_id, limit as i64], read_request_log)
            .map_err(db_err)?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(db_err)?);
        }
        Ok(out)
    }

    /// Called by the sole archive writer. Keep today and the previous days in UTC.
    pub fn expire_archives(
        &self,
        archive: &crate::PayloadArchive,
        days: u32,
    ) -> Result<Option<u64>, GatewayError> {
        if days == 0 {
            return Ok(None);
        }
        let first_day = (now_secs() / 86400).saturating_sub(u64::from(days - 1)) * 86400;
        let cutoff = crate::payload_archive::daily_file_name(first_day);
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let mut stmt = conn.prepare(
            "SELECT DISTINCT file_name FROM request_payload_index
             WHERE file_name < ?1 AND file_name GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9].jsonl'"
        ).map_err(db_err)?;
        let files = stmt
            .query_map([cutoff], |r| r.get::<_, String>(0))
            .map_err(db_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_err)?;
        for file in files {
            match fs::remove_file(archive.dir().join(&file)) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(GatewayError::Internal(format!(
                        "failed to expire {file}: {e}"
                    )));
                }
            }
            conn.execute(
                "DELETE FROM request_payload_index WHERE file_name=?1",
                [file],
            )
            .map_err(db_err)?;
        }
        Ok(Some(first_day))
    }

    pub fn upsert_payload_location(
        &self,
        req_id: &str,
        loc: &PayloadLocation,
    ) -> Result<(), GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.execute(
            "INSERT OR REPLACE INTO request_payload_index
               (req_id, file_name, byte_offset, byte_len, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                req_id,
                loc.file_name,
                loc.byte_offset as i64,
                loc.byte_len as i64,
                now_secs() as i64,
            ],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn get_payload_location(
        &self,
        req_id: &str,
    ) -> Result<Option<PayloadLocation>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.query_row(
            "SELECT file_name, byte_offset, byte_len FROM request_payload_index WHERE req_id = ?1",
            params![req_id],
            |row| {
                Ok(PayloadLocation {
                    file_name: row.get(0)?,
                    byte_offset: row.get::<_, i64>(1)?.max(0) as u64,
                    byte_len: row.get::<_, i64>(2)?.max(0) as u64,
                })
            },
        )
        .optional()
        .map_err(db_err)
    }

    /// Paginated admin query across all persisted request logs.
    pub fn list_request_logs_admin(
        &self,
        limit: usize,
        offset: usize,
        query: Option<&str>,
        status_filter: Option<&str>,
    ) -> Result<(Vec<RequestLogEntry>, usize), GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let trimmed = query.map(str::trim).filter(|q| !q.is_empty());
        let like = trimmed.map(|q| format!("%{}%", q.to_lowercase()));
        let status_clause = match status_filter {
            Some("ok") => {
                " AND (log.status >= 200 AND log.status < 400 AND log.stream_failure IS NULL)"
            }
            Some("err") => {
                " AND (log.status < 200 OR log.status >= 400 OR log.stream_failure IS NOT NULL)"
            }
            _ => "",
        };
        let search_clause = if like.is_some() {
            " AND (
                LOWER(log.req_id) LIKE ?1
                OR LOWER(COALESCE(log.username, users.username, '')) LIKE ?1
                OR LOWER(log.upstream) LIKE ?1
                OR LOWER(COALESCE(log.model, '')) LIKE ?1
                OR LOWER(log.path) LIKE ?1
                OR ('#' || COALESCE(CAST(log.user_id AS TEXT), '')) LIKE ?1
            )"
        } else {
            ""
        };

        let count_sql = format!(
            "SELECT COUNT(*)
             FROM request_logs AS log
             LEFT JOIN users ON users.id = log.user_id
             WHERE 1=1{status_clause}{search_clause}"
        );
        let total: i64 = if let Some(ref pattern) = like {
            conn.query_row(&count_sql, params![pattern], |row| row.get(0))
                .map_err(db_err)?
        } else {
            conn.query_row(&count_sql, [], |row| row.get(0))
                .map_err(db_err)?
        };

        let select_sql = if like.is_some() {
            format!(
                "SELECT log.req_id, log.user_id, log.timestamp_secs, log.upstream, log.model, log.path,
                        log.status, log.ttft_ms, log.duration_ms, log.total_bytes, log.input_tokens,
                        log.output_tokens, log.total_tokens, log.cache_read_tokens, log.cache_write_tokens,
                        COALESCE(log.username, users.username), log.is_stream, log.ttft_measured,
                        log.stream_failure, log.upstream_id,
                        EXISTS(SELECT 1 FROM request_payload_index AS p WHERE p.req_id = log.req_id)
                 FROM request_logs AS log
                 LEFT JOIN users ON users.id = log.user_id
                 WHERE 1=1{status_clause}{search_clause}
                 ORDER BY log.id DESC
                 LIMIT ?2 OFFSET ?3"
            )
        } else {
            format!(
                "SELECT log.req_id, log.user_id, log.timestamp_secs, log.upstream, log.model, log.path,
                        log.status, log.ttft_ms, log.duration_ms, log.total_bytes, log.input_tokens,
                        log.output_tokens, log.total_tokens, log.cache_read_tokens, log.cache_write_tokens,
                        COALESCE(log.username, users.username), log.is_stream, log.ttft_measured,
                        log.stream_failure, log.upstream_id,
                        EXISTS(SELECT 1 FROM request_payload_index AS p WHERE p.req_id = log.req_id)
                 FROM request_logs AS log
                 LEFT JOIN users ON users.id = log.user_id
                 WHERE 1=1{status_clause}
                 ORDER BY log.id DESC
                 LIMIT ?1 OFFSET ?2"
            )
        };
        let mut stmt = conn.prepare(&select_sql).map_err(db_err)?;
        let rows = if let Some(ref pattern) = like {
            stmt.query_map(
                params![pattern, limit as i64, offset as i64],
                read_request_log,
            )
            .map_err(db_err)?
        } else {
            stmt.query_map(params![limit as i64, offset as i64], read_request_log)
                .map_err(db_err)?
        };

        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(db_err)?);
        }
        Ok((out, total.max(0) as usize))
    }

    // =========================================================================
    // Settings (key-value store in SQLite)
    // =========================================================================

    pub fn get_setting(&self, key: &str) -> Result<Option<String>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.query_row(
            "SELECT value FROM settings WHERE key = ?1",
            params![key],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(db_err)
    }

    pub fn set_setting(&self, key: &str, value: Option<&str>) -> Result<(), GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        match value {
            Some(v) if !v.is_empty() => {
                conn.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?1, ?2, ?3)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                    params![key, v, now_secs() as i64],
                )
                .map_err(db_err)?;
            }
            _ => {
                conn.execute("DELETE FROM settings WHERE key = ?1", params![key])
                    .map_err(db_err)?;
            }
        }
        Ok(())
    }

    // =========================================================================
    // Users (multi-user RBAC: 'admin' | 'user')
    // =========================================================================

    pub fn count_users(&self) -> Result<usize, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM users", [], |row| row.get(0))
            .map_err(db_err)?;
        Ok(cnt.max(0) as usize)
    }

    pub fn count_enabled_admins(&self) -> Result<usize, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let cnt: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM users WHERE role = 'admin' AND enabled = 1",
                [],
                |row| row.get(0),
            )
            .map_err(db_err)?;
        Ok(cnt.max(0) as usize)
    }

    pub fn list_users(&self) -> Result<Vec<(UserRecord, usize)>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let mut stmt = conn
            .prepare(
                "SELECT u.id, u.username, u.password_hash, u.role, u.enabled, u.allow_private_upstreams,
                        u.restrict_upstreams, u.allowed_upstreams, u.restrict_models, u.allowed_models,
                        u.created_at, u.updated_at,
                        (SELECT COUNT(*) FROM client_keys ck WHERE ck.owner_user_id = u.id) AS key_cnt
                 FROM users u
                 ORDER BY u.id ASC",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], |row| {
                let au_json: String = row.get(7)?;
                let am_json: String = row.get(9)?;
                Ok((
                    UserRecord {
                        id: row.get(0)?,
                        username: row.get(1)?,
                        password_hash: row.get(2)?,
                        role: row.get(3)?,
                        enabled: row.get::<_, i64>(4)? != 0,
                        allow_private_upstreams: row.get::<_, i64>(5)? != 0,
                        restrict_upstreams: row.get::<_, i64>(6)? != 0,
                        allowed_upstreams: serde_json::from_str(&au_json).unwrap_or_default(),
                        restrict_models: row.get::<_, i64>(8)? != 0,
                        allowed_models: serde_json::from_str(&am_json).unwrap_or_default(),
                        created_at: row.get::<_, i64>(10)? as u64,
                        updated_at: row.get::<_, i64>(11)? as u64,
                    },
                    row.get::<_, i64>(12)?.max(0) as usize,
                ))
            })
            .map_err(db_err)?;

        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(db_err)?);
        }
        Ok(out)
    }

    pub fn get_user_by_username(&self, username: &str) -> Result<Option<UserRecord>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.query_row(
            "SELECT id, username, password_hash, role, enabled, allow_private_upstreams,
                    restrict_upstreams, allowed_upstreams, restrict_models, allowed_models,
                    created_at, updated_at
             FROM users WHERE username = ?1",
            params![username],
            |row| {
                let au_json: String = row.get(7)?;
                let am_json: String = row.get(9)?;
                Ok(UserRecord {
                    id: row.get(0)?,
                    username: row.get(1)?,
                    password_hash: row.get(2)?,
                    role: row.get(3)?,
                    enabled: row.get::<_, i64>(4)? != 0,
                    allow_private_upstreams: row.get::<_, i64>(5)? != 0,
                    restrict_upstreams: row.get::<_, i64>(6)? != 0,
                    allowed_upstreams: serde_json::from_str(&au_json).unwrap_or_default(),
                    restrict_models: row.get::<_, i64>(8)? != 0,
                    allowed_models: serde_json::from_str(&am_json).unwrap_or_default(),
                    created_at: row.get::<_, i64>(10)? as u64,
                    updated_at: row.get::<_, i64>(11)? as u64,
                })
            },
        )
        .optional()
        .map_err(db_err)
    }

    pub fn get_user_by_id(&self, id: i64) -> Result<Option<UserRecord>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.query_row(
            "SELECT id, username, password_hash, role, enabled, allow_private_upstreams,
                    restrict_upstreams, allowed_upstreams, restrict_models, allowed_models,
                    created_at, updated_at
             FROM users WHERE id = ?1",
            params![id],
            |row| {
                let au_json: String = row.get(7)?;
                let am_json: String = row.get(9)?;
                Ok(UserRecord {
                    id: row.get(0)?,
                    username: row.get(1)?,
                    password_hash: row.get(2)?,
                    role: row.get(3)?,
                    enabled: row.get::<_, i64>(4)? != 0,
                    allow_private_upstreams: row.get::<_, i64>(5)? != 0,
                    restrict_upstreams: row.get::<_, i64>(6)? != 0,
                    allowed_upstreams: serde_json::from_str(&au_json).unwrap_or_default(),
                    restrict_models: row.get::<_, i64>(8)? != 0,
                    allowed_models: serde_json::from_str(&am_json).unwrap_or_default(),
                    created_at: row.get::<_, i64>(10)? as u64,
                    updated_at: row.get::<_, i64>(11)? as u64,
                })
            },
        )
        .optional()
        .map_err(db_err)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_user(
        &self,
        username: &str,
        password_hash: &str,
        role: &str,
        enabled: bool,
        allow_private_upstreams: bool,
        restrict_upstreams: bool,
        allowed_upstreams: &[String],
        restrict_models: bool,
        allowed_models: &[String],
    ) -> Result<UserRecord, GatewayError> {
        let now = now_secs() as i64;
        let au = serde_json::to_string(allowed_upstreams).unwrap_or_else(|_| "[]".into());
        let am = serde_json::to_string(allowed_models).unwrap_or_else(|_| "[]".into());
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.execute(
            "INSERT INTO users
               (username, password_hash, role, enabled, allow_private_upstreams,
                restrict_upstreams, allowed_upstreams, restrict_models, allowed_models,
                created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?10)",
            params![
                username,
                password_hash,
                role,
                i64::from(enabled),
                i64::from(allow_private_upstreams),
                i64::from(restrict_upstreams),
                au,
                i64::from(restrict_models),
                am,
                now
            ],
        )
        .map_err(db_err)?;
        let id = conn.last_insert_rowid();
        Ok(UserRecord {
            id,
            username: username.to_string(),
            password_hash: password_hash.to_string(),
            role: role.to_string(),
            enabled,
            allow_private_upstreams,
            restrict_upstreams,
            allowed_upstreams: allowed_upstreams.to_vec(),
            restrict_models,
            allowed_models: allowed_models.to_vec(),
            created_at: now as u64,
            updated_at: now as u64,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_user(
        &self,
        id: i64,
        role: &str,
        enabled: bool,
        allow_private_upstreams: bool,
        restrict_upstreams: bool,
        allowed_upstreams: &[String],
        restrict_models: bool,
        allowed_models: &[String],
        new_password_hash: Option<&str>,
    ) -> Result<bool, GatewayError> {
        let now = now_secs() as i64;
        let au = serde_json::to_string(allowed_upstreams).unwrap_or_else(|_| "[]".into());
        let am = serde_json::to_string(allowed_models).unwrap_or_else(|_| "[]".into());
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let affected = if let Some(hash) = new_password_hash {
            conn.execute(
                "UPDATE users
                 SET role = ?1, enabled = ?2, allow_private_upstreams = ?3,
                     restrict_upstreams = ?4, allowed_upstreams = ?5,
                     restrict_models = ?6, allowed_models = ?7,
                     password_hash = ?8, updated_at = ?9
                 WHERE id = ?10",
                params![
                    role,
                    i64::from(enabled),
                    i64::from(allow_private_upstreams),
                    i64::from(restrict_upstreams),
                    au,
                    i64::from(restrict_models),
                    am,
                    hash,
                    now,
                    id
                ],
            )
            .map_err(db_err)?
        } else {
            conn.execute(
                "UPDATE users
                 SET role = ?1, enabled = ?2, allow_private_upstreams = ?3,
                     restrict_upstreams = ?4, allowed_upstreams = ?5,
                     restrict_models = ?6, allowed_models = ?7,
                     updated_at = ?8
                 WHERE id = ?9",
                params![
                    role,
                    i64::from(enabled),
                    i64::from(allow_private_upstreams),
                    i64::from(restrict_upstreams),
                    au,
                    i64::from(restrict_models),
                    am,
                    now,
                    id
                ],
            )
            .map_err(db_err)?
        };
        Ok(affected > 0)
    }

    pub fn update_user_password(
        &self,
        id: i64,
        new_password_hash: &str,
    ) -> Result<bool, GatewayError> {
        let now = now_secs() as i64;
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let affected = conn
            .execute(
                "UPDATE users SET password_hash = ?1, updated_at = ?2 WHERE id = ?3",
                params![new_password_hash, now, id],
            )
            .map_err(db_err)?;
        Ok(affected > 0)
    }

    pub fn delete_user(&self, id: i64) -> Result<bool, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let _ = conn.execute(
            "DELETE FROM client_keys WHERE owner_user_id = ?1",
            params![id],
        );
        let affected = conn
            .execute("DELETE FROM users WHERE id = ?1", params![id])
            .map_err(db_err)?;
        Ok(affected > 0)
    }

    pub fn upsert_quota_snapshot(
        &self,
        upstream_id: &str,
        snap: &QuotaSnapshot,
    ) -> Result<(), GatewayError> {
        let json = serde_json::to_string(snap)
            .map_err(|e| GatewayError::Internal(format!("failed to encode quota snapshot: {e}")))?;
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.execute(
            "INSERT INTO quota_snapshots (upstream_id, payload_json, fetched_at)
             SELECT ?1, ?2, ?3 WHERE EXISTS (SELECT 1 FROM upstreams WHERE id = ?1)
             ON CONFLICT(upstream_id) DO UPDATE SET
               payload_json = excluded.payload_json,
               fetched_at = excluded.fetched_at",
            params![upstream_id, json, snap.fetched_at],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn list_quota_snapshots(&self) -> Result<HashMap<String, QuotaSnapshot>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let mut stmt = conn
            .prepare("SELECT upstream_id, payload_json FROM quota_snapshots")
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(db_err)?;
        let mut map = HashMap::new();
        for row in rows {
            let (name, json) = row.map_err(db_err)?;
            if let Ok(snap) = serde_json::from_str::<QuotaSnapshot>(&json) {
                map.insert(name, snap);
            }
        }
        Ok(map)
    }

    pub fn delete_quota_snapshot(&self, upstream: &str) -> Result<(), GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.execute(
            "DELETE FROM quota_snapshots WHERE upstream_id = ?1",
            params![upstream],
        )
        .map_err(db_err)?;
        Ok(())
    }
}

/// Implement `ttt_auth::TokenStore` directly on SQLite (`oauth_tokens` table, AES-256-GCM encrypted).
impl TokenStore for GatewayDb {
    fn get(&self, account_id: &str) -> Result<Option<StoredOAuthToken>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let row: Option<(Vec<u8>, Vec<u8>)> = conn
            .query_row(
                "SELECT nonce, ciphertext FROM oauth_tokens WHERE account_id = ?1",
                params![account_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(db_err)?;

        match row {
            Some((nonce, ct)) => {
                let plain = decrypt_bytes(&self.master_key, &nonce, &ct)?;
                let tok: StoredOAuthToken = serde_json::from_slice(&plain).map_err(|e| {
                    GatewayError::Auth(format!("corrupted oauth token in SQLite: {e}"))
                })?;
                Ok(Some(tok))
            }
            None => Ok(None),
        }
    }

    fn list(&self) -> Result<HashMap<String, StoredOAuthToken>, GatewayError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        let mut stmt = conn
            .prepare("SELECT account_id, nonce, ciphertext FROM oauth_tokens")
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Vec<u8>>(1)?,
                    r.get::<_, Vec<u8>>(2)?,
                ))
            })
            .map_err(db_err)?;

        let mut map = HashMap::new();
        for row in rows {
            let (acct, nonce, ct) = row.map_err(db_err)?;
            let plain = decrypt_bytes(&self.master_key, &nonce, &ct)?;
            let tok: StoredOAuthToken = serde_json::from_slice(&plain)
                .map_err(|e| GatewayError::Auth(format!("corrupted oauth token in SQLite: {e}")))?;
            map.insert(acct, tok);
        }
        Ok(map)
    }

    fn put(&self, account_id: &str, token: StoredOAuthToken) -> Result<(), GatewayError> {
        let plain = serde_json::to_vec(&token)
            .map_err(|e| GatewayError::Internal(format!("failed to encode oauth token: {e}")))?;
        let (nonce, ct) = encrypt_bytes(&self.master_key, &plain)?;
        let now = now_secs() as i64;

        let conn = self
            .conn
            .lock()
            .map_err(|_| GatewayError::Internal("db mutex poisoned".into()))?;
        conn.execute(
            "INSERT INTO oauth_tokens (account_id, nonce, ciphertext, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(account_id) DO UPDATE SET
               nonce = excluded.nonce,
               ciphertext = excluded.ciphertext,
               updated_at = excluded.updated_at",
            params![account_id, nonce, ct, now],
        )
        .map_err(db_err)?;
        Ok(())
    }
}

fn init_schema(conn: &Connection, master_key: &[u8; 32]) -> Result<(), GatewayError> {
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;

         CREATE TABLE IF NOT EXISTS upstreams (
             id TEXT NOT NULL PRIMARY KEY,
             name TEXT NOT NULL,
             nonce BLOB NOT NULL,
             ciphertext BLOB NOT NULL,
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS proxies (
             name TEXT PRIMARY KEY,
             nonce BLOB NOT NULL,
             ciphertext BLOB NOT NULL,
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS oauth_tokens (
             account_id TEXT PRIMARY KEY,
             nonce BLOB NOT NULL,
             ciphertext BLOB NOT NULL,
             updated_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS settings (
             key TEXT PRIMARY KEY,
             value TEXT NOT NULL,
             updated_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS users (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             username TEXT NOT NULL UNIQUE,
             password_hash TEXT NOT NULL,
             role TEXT NOT NULL DEFAULT 'user',
             enabled INTEGER NOT NULL DEFAULT 1,
             allow_private_upstreams INTEGER NOT NULL DEFAULT 1,
             restrict_upstreams INTEGER NOT NULL DEFAULT 0,
             allowed_upstreams TEXT NOT NULL DEFAULT '[]',
             restrict_models INTEGER NOT NULL DEFAULT 0,
             allowed_models TEXT NOT NULL DEFAULT '[]',
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS client_keys (
             key TEXT PRIMARY KEY,
             name TEXT NOT NULL DEFAULT '',
             enabled INTEGER NOT NULL DEFAULT 1,
             restrict_upstreams INTEGER NOT NULL DEFAULT 0,
             allowed_upstreams TEXT NOT NULL DEFAULT '[]',
             restrict_models INTEGER NOT NULL DEFAULT 0,
             allowed_models TEXT NOT NULL DEFAULT '[]',
             owner_user_id INTEGER,
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS request_logs (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             req_id TEXT NOT NULL,
             user_id INTEGER,
             timestamp_secs INTEGER NOT NULL,
             upstream TEXT NOT NULL,
             upstream_id TEXT,
             model TEXT,
             path TEXT NOT NULL,
             status INTEGER NOT NULL,
             ttft_ms INTEGER NOT NULL,
             ttft_measured INTEGER NOT NULL DEFAULT 0,
             duration_ms INTEGER NOT NULL,
             total_bytes INTEGER NOT NULL,
             input_tokens INTEGER NOT NULL,
             output_tokens INTEGER NOT NULL,
             total_tokens INTEGER NOT NULL,
             cache_read_tokens INTEGER NOT NULL DEFAULT 0,
             cache_write_tokens INTEGER NOT NULL DEFAULT 0,
             username TEXT,
             is_stream INTEGER,
             stream_failure TEXT
         );

         CREATE TABLE IF NOT EXISTS metrics_checkpoint (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            log_id INTEGER NOT NULL, max_request INTEGER NOT NULL, totals TEXT NOT NULL
         );
         CREATE TRIGGER IF NOT EXISTS metrics_invalidate_update AFTER UPDATE ON request_logs
            BEGIN DELETE FROM metrics_checkpoint; END;
         CREATE TRIGGER IF NOT EXISTS metrics_invalidate_delete AFTER DELETE ON request_logs
            BEGIN DELETE FROM metrics_checkpoint; END;

         CREATE TABLE IF NOT EXISTS quota_snapshots (
             upstream_id TEXT NOT NULL PRIMARY KEY,
             payload_json TEXT NOT NULL,
             fetched_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS request_payload_index (
             req_id TEXT NOT NULL PRIMARY KEY,
             file_name TEXT NOT NULL,
             byte_offset INTEGER NOT NULL,
             byte_len INTEGER NOT NULL,
             created_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS payload_file ON request_payload_index(file_name);",
    )
    .map_err(db_err)?;

    // Idempotent migrations for existing databases.
    let _ = conn.execute(
        "ALTER TABLE client_keys ADD COLUMN owner_user_id INTEGER",
        [],
    );
    let _ = conn.execute(
        "ALTER TABLE users ADD COLUMN allow_private_upstreams INTEGER NOT NULL DEFAULT 1",
        [],
    );
    let _ = conn.execute(
        "ALTER TABLE users ADD COLUMN restrict_upstreams INTEGER NOT NULL DEFAULT 0",
        [],
    );
    let _ = conn.execute(
        "ALTER TABLE users ADD COLUMN allowed_upstreams TEXT NOT NULL DEFAULT '[]'",
        [],
    );
    let _ = conn.execute(
        "ALTER TABLE users ADD COLUMN restrict_models INTEGER NOT NULL DEFAULT 0",
        [],
    );
    let _ = conn.execute(
        "ALTER TABLE users ADD COLUMN allowed_models TEXT NOT NULL DEFAULT '[]'",
        [],
    );
    let _ = conn.execute("ALTER TABLE request_logs ADD COLUMN user_id INTEGER", []);
    let _ = conn.execute(
        "ALTER TABLE request_logs ADD COLUMN cache_read_tokens INTEGER NOT NULL DEFAULT 0",
        [],
    );
    let _ = conn.execute(
        "ALTER TABLE request_logs ADD COLUMN cache_write_tokens INTEGER NOT NULL DEFAULT 0",
        [],
    );
    let _ = conn.execute("ALTER TABLE request_logs ADD COLUMN username TEXT", []);
    let _ = conn.execute("ALTER TABLE request_logs ADD COLUMN is_stream INTEGER", []);
    if let Err(err) = conn.execute(
        "ALTER TABLE request_logs ADD COLUMN ttft_measured INTEGER NOT NULL DEFAULT 0",
        [],
    ) && conn
        .prepare("SELECT ttft_measured FROM request_logs LIMIT 0")
        .is_err()
    {
        return Err(db_err(err));
    }
    if let Err(err) = conn.execute(
        "ALTER TABLE request_logs ADD COLUMN stream_failure TEXT",
        [],
    ) && conn
        .prepare("SELECT stream_failure FROM request_logs LIMIT 0")
        .is_err()
    {
        return Err(db_err(err));
    }
    migrate_upstream_ids(conn, master_key)
}

fn migrate_upstream_ids(conn: &Connection, master_key: &[u8; 32]) -> Result<(), GatewayError> {
    let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)
        .map_err(db_err)?;
    if tx
        .prepare("SELECT upstream_id FROM request_logs LIMIT 0")
        .is_err()
    {
        tx.execute("ALTER TABLE request_logs ADD COLUMN upstream_id TEXT", [])
            .map_err(db_err)?;
    }
    if tx.prepare("SELECT id FROM upstreams LIMIT 0").is_ok() {
        tx.execute(
            "CREATE INDEX IF NOT EXISTS upstreams_display_name ON upstreams(name)",
            [],
        )
        .map_err(db_err)?;
        return tx.commit().map_err(db_err);
    }

    let records = {
        let mut query = tx
            .prepare("SELECT name, nonce, ciphertext FROM upstreams")
            .map_err(db_err)?;
        let rows = query
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            })
            .map_err(db_err)?;
        let mut configs = Vec::new();
        for row in rows {
            let (name, nonce, ciphertext) = row.map_err(db_err)?;
            let mut cfg: UpstreamConfig =
                serde_json::from_slice(&decrypt_bytes(master_key, &nonce, &ciphertext)?).map_err(
                    |err| {
                        GatewayError::Internal(format!("invalid upstream during migration: {err}"))
                    },
                )?;
            cfg.name = name;
            cfg.id = GatewayDb::new_upstream_id();
            configs.push(cfg);
        }
        configs
    };

    let mut account_counts = HashMap::<&str, usize>::new();
    for account in records
        .iter()
        .filter_map(UpstreamConfig::legacy_oauth_account)
    {
        *account_counts.entry(account).or_default() += 1;
    }
    tx.execute_batch(
        "ALTER TABLE upstreams RENAME TO upstreams_by_name;
         CREATE TABLE upstreams (
            id TEXT NOT NULL PRIMARY KEY, name TEXT NOT NULL, nonce BLOB NOT NULL,
            ciphertext BLOB NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
         );
         CREATE INDEX upstreams_display_name ON upstreams(name);",
    )
    .map_err(db_err)?;
    let legacy_quota = tx
        .prepare("SELECT upstream FROM quota_snapshots LIMIT 0")
        .is_ok();
    if legacy_quota {
        tx.execute(
            "ALTER TABLE quota_snapshots RENAME COLUMN upstream TO upstream_id",
            [],
        )
        .map_err(db_err)?;
    }
    for cfg in &records {
        tx.execute(
            "INSERT INTO upstreams (id, name, nonce, ciphertext, created_at, updated_at)
             SELECT ?1, name, nonce, ciphertext, created_at, updated_at FROM upstreams_by_name WHERE name = ?2",
            params![cfg.id, cfg.name],
        ).map_err(db_err)?;
        if let Some(account) = cfg.legacy_oauth_account()
            && account_counts[account] == 1
        {
            tx.execute(
                "INSERT INTO oauth_tokens (account_id, nonce, ciphertext, updated_at)
                 SELECT ?1, nonce, ciphertext, updated_at FROM oauth_tokens WHERE account_id = ?2",
                params![cfg.oauth_storage_key(), account],
            )
            .map_err(db_err)?;
        }
    }
    tx.execute_batch(
        "UPDATE users SET allowed_upstreams = (
             SELECT json_group_array(u.id) FROM json_each(users.allowed_upstreams) AS entry
             JOIN upstreams AS u ON u.name = entry.value
         ) WHERE json_valid(allowed_upstreams);
         UPDATE client_keys SET allowed_upstreams = (
             SELECT json_group_array(u.id) FROM json_each(client_keys.allowed_upstreams) AS entry
             JOIN upstreams AS u ON u.name = entry.value
         ) WHERE json_valid(allowed_upstreams);
         UPDATE settings SET value = (
             SELECT json_group_array(u.id) FROM json_each(settings.value) AS entry
             JOIN upstreams AS u ON u.name = entry.value
         ) WHERE key = 'default_user_allowed_upstreams' AND json_valid(value);
         UPDATE request_logs SET upstream_id = (SELECT u.id FROM upstreams AS u WHERE u.name = request_logs.upstream);
         DROP TABLE upstreams_by_name;",
    ).map_err(db_err)?;
    if legacy_quota {
        tx.execute_batch(
            "DELETE FROM quota_snapshots WHERE NOT EXISTS (SELECT 1 FROM upstreams AS u WHERE u.name = upstream_id);
             UPDATE quota_snapshots SET upstream_id = (SELECT u.id FROM upstreams AS u WHERE u.name = upstream_id);",
        ).map_err(db_err)?;
    }
    tx.commit().map_err(db_err)
}

fn read_request_log(row: &rusqlite::Row<'_>) -> rusqlite::Result<RequestLogEntry> {
    let ttft_measured = row.get(17)?;
    Ok(RequestLogEntry {
        req_id: row.get(0)?,
        user_id: row.get(1)?,
        timestamp_secs: row.get::<_, i64>(2)? as u64,
        upstream: row.get(3)?,
        upstream_id: row.get(19)?,
        model: row.get(4)?,
        path: row.get(5)?,
        status: row.get::<_, i64>(6)? as u16,
        ttft_ms: if ttft_measured {
            row.get::<_, i64>(7)? as u64
        } else {
            0
        },
        ttft_measured,
        duration_ms: row.get::<_, i64>(8)? as u64,
        total_bytes: row.get::<_, i64>(9)? as u64,
        input_tokens: row.get::<_, i64>(10)? as u64,
        output_tokens: row.get::<_, i64>(11)? as u64,
        total_tokens: row.get::<_, i64>(12)? as u64,
        cache_read_tokens: row.get::<_, i64>(13)? as u64,
        cache_write_tokens: row.get::<_, i64>(14)? as u64,
        username: row.get(15)?,
        is_stream: row.get(16)?,
        stream_failure: row
            .get::<_, Option<String>>(18)?
            .as_deref()
            .and_then(StreamFailure::from_stored),
        has_payload: row.get::<_, i64>(20)? != 0,
    })
}

fn encrypt_bytes(key: &[u8; 32], plaintext: &[u8]) -> Result<(Vec<u8>, Vec<u8>), GatewayError> {
    let mut nonce_bytes = [0u8; 12];
    rand::thread_rng().fill_bytes(&mut nonce_bytes);
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let ct = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), plaintext)
        .map_err(|_| GatewayError::Internal("AES-256-GCM encryption failed".into()))?;
    Ok((nonce_bytes.to_vec(), ct))
}

fn decrypt_bytes(key: &[u8; 32], nonce: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>, GatewayError> {
    if nonce.len() != 12 {
        return Err(GatewayError::Internal(
            "invalid AES-GCM nonce length".into(),
        ));
    }
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    cipher
        .decrypt(Nonce::from_slice(nonce), ciphertext)
        .map_err(|_| {
            GatewayError::Config(
                "failed to decrypt upstream record from SQLite (check master key)".into(),
            )
        })
}

fn resolve_or_create_master_key(
    store_path: &Path,
    env_name: &str,
) -> Result<[u8; 32], GatewayError> {
    if !env_name.is_empty()
        && let Ok(val) = std::env::var(env_name)
    {
        return decode_32_byte_key(&val, env_name);
    }

    let key_path = PathBuf::from(format!("{}.key", store_path.display()));
    if key_path.exists() {
        let raw = fs::read_to_string(&key_path)
            .map_err(|e| GatewayError::Config(format!("failed to read master key file: {e}")))?;
        return decode_32_byte_key(raw.trim(), &key_path.display().to_string());
    }

    let mut key = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut key);
    if let Some(parent) = key_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .map_err(|e| GatewayError::Config(format!("failed to create key dir: {e}")))?;
    }
    fs::write(&key_path, BASE64.encode(key))
        .map_err(|e| GatewayError::Config(format!("failed to write master key file: {e}")))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600));
    }
    Ok(key)
}

fn decode_32_byte_key(b64: &str, source: &str) -> Result<[u8; 32], GatewayError> {
    let bytes = BASE64
        .decode(b64.trim())
        .map_err(|e| GatewayError::Config(format!("invalid base64 master key in {source}: {e}")))?;
    if bytes.len() != 32 {
        return Err(GatewayError::Config(format!(
            "master key in {source} must decode to 32 bytes (got {})",
            bytes.len()
        )));
    }
    let mut key = [0u8; 32];
    key.copy_from_slice(&bytes);
    Ok(key)
}

fn db_err(e: rusqlite::Error) -> GatewayError {
    GatewayError::Internal(format!("SQLite error: {e}"))
}

#[inline]
fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migrates_channel_ids_without_sharing_ambiguous_oauth_tokens() {
        let key = [41; 32];
        let db = GatewayDb::open_in_memory(key).unwrap();
        let legacy_config = |name: &str, owner: i64, account: &str| {
            serde_json::from_value::<UpstreamConfig>(serde_json::json!({
                "name": name, "owner_user_id": owner, "base_url": "https://api.anthropic.com",
                "protocol": "anthropic", "auth": {"type":"oauth", "preset":"claude_code", "account_id":account},
            })).unwrap()
        };
        {
            let conn = db.conn.lock().unwrap();
            conn.execute_batch(
                "DROP TABLE upstreams;
                 CREATE TABLE upstreams (name TEXT PRIMARY KEY, nonce BLOB NOT NULL, ciphertext BLOB NOT NULL,
                 created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
                 ALTER TABLE quota_snapshots RENAME COLUMN upstream_id TO upstream;",
            ).unwrap();
            for up in [
                legacy_config("work", 1, "single"),
                legacy_config("a", 1, "shared"),
                legacy_config("b", 2, "shared"),
            ] {
                let (nonce, ct) = encrypt_bytes(&key, &serde_json::to_vec(&up).unwrap()).unwrap();
                conn.execute(
                    "INSERT INTO upstreams VALUES (?1, ?2, ?3, 1, 1)",
                    params![up.name, nonce, ct],
                )
                .unwrap();
            }
            conn.execute("INSERT INTO settings VALUES ('default_user_allowed_upstreams', '[\"work\",\"missing\"]', 0)", []).unwrap();
            conn.execute(
                "INSERT INTO quota_snapshots VALUES ('work', ?1, 1)",
                params![
                    r#"{"upstream":"work","probe":"claude_code","status":"healthy","fetched_at":1}"#
                ],
            )
            .unwrap();
        }
        for account in ["single", "shared"] {
            db.put(
                account,
                StoredOAuthToken {
                    access_token: format!("token-{account}"),
                    refresh_token: None,
                    expires_at: None,
                    token_type: None,
                    scope: None,
                    extra: HashMap::new(),
                },
            )
            .unwrap();
        }
        db.upsert_client_key(&ClientKeyConfig {
            key: "legacy-key".into(),
            name: String::new(),
            enabled: true,
            restrict_upstreams: true,
            allowed_upstreams: vec!["work".into(), "missing".into()],
            restrict_models: false,
            allowed_models: Vec::new(),
            owner_user_id: None,
        })
        .unwrap();
        {
            let conn = db.conn.lock().unwrap();
            migrate_upstream_ids(&conn, &key).unwrap();
            migrate_upstream_ids(&conn, &key).unwrap();
        }
        let upstreams = db.list_upstreams().unwrap();
        let work = upstreams.iter().find(|up| up.name == "work").unwrap();
        assert_ne!(work.id, work.name);
        assert_eq!(
            db.get(&work.oauth_storage_key())
                .unwrap()
                .unwrap()
                .access_token,
            "token-single"
        );
        for up in upstreams.iter().filter(|up| up.id != work.id) {
            assert!(db.get(&up.oauth_storage_key()).unwrap().is_none());
        }
        assert_eq!(
            db.list_client_keys().unwrap()[0].allowed_upstreams,
            std::slice::from_ref(&work.id)
        );
        let setting = db
            .get_setting("default_user_allowed_upstreams")
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Vec<String>>(&setting).unwrap(),
            std::slice::from_ref(&work.id)
        );
        assert!(db.list_quota_snapshots().unwrap().contains_key(&work.id));

        let mut renamed = work.clone();
        renamed.name = "b".into();
        db.upsert_upstream(&renamed).unwrap();
        assert_eq!(
            db.list_upstreams()
                .unwrap()
                .iter()
                .filter(|up| up.name == "b")
                .count(),
            2
        );
        assert_eq!(renamed.oauth_storage_key(), work.oauth_storage_key());
        db.delete_upstream(&renamed.id).unwrap();
        assert!(db.get(&renamed.oauth_storage_key()).unwrap().is_none());
        assert_eq!(
            db.list_upstreams()
                .unwrap()
                .iter()
                .filter(|up| up.name == "b")
                .count(),
            1
        );
    }
    use std::collections::HashMap;
    use ttt_core::{ProtocolFamily, UpstreamAuthConfig};

    #[test]
    fn restores_totals_and_request_sequence_beyond_the_recent_log_window() {
        let db = GatewayDb::open_in_memory([11u8; 32]).unwrap();
        db.conn
            .lock()
            .unwrap()
            .execute_batch(
                "WITH RECURSIVE sequence(n) AS (
                 VALUES(1)
                 UNION ALL
                 SELECT n + 1 FROM sequence WHERE n < 150
             )
             INSERT INTO request_logs
                 (req_id, timestamp_secs, upstream, model, path, status, ttft_ms,
                  ttft_measured, duration_ms, total_bytes, input_tokens, output_tokens,
                  total_tokens, cache_read_tokens, stream_failure)
             SELECT 'req-' || CASE WHEN n = 1 THEN 900 ELSE n END,
                    n, 'upstream', 'model', '/v1/messages', 200, 40, n = 1,
                    50, 10, 20, 5, 25, 15, CASE WHEN n = 1 THEN 'incomplete' END
             FROM sequence;",
            )
            .unwrap();

        let metrics = MetricsStore::new();
        assert_eq!(db.restore_request_metrics(&metrics).unwrap(), 900);
        let stats = metrics.snapshot();
        assert_eq!(stats.total_requests, 150);
        assert_eq!(stats.success_requests, 149);
        assert_eq!(stats.error_requests, 1);
        assert_eq!(stats.total_tokens, 3750);
        assert_eq!(stats.cache_hit_rate, 75.0);
        assert_eq!(stats.ttft_sample_count, 1);
        assert_eq!(stats.avg_ttft_ms, 40);
        assert_eq!(stats.by_upstream["upstream"].requests, 150);
        assert_eq!(stats.by_model["model"], 150);
        assert_eq!(stats.recent_requests.len(), 100);
        assert_eq!(stats.recent_requests.first().unwrap().req_id, "req-150");
        assert_eq!(stats.recent_requests.last().unwrap().req_id, "req-51");
    }

    #[test]
    fn sqlite_crud_for_encrypted_upstreams_keys_and_logs() {
        let db = GatewayDb::open_in_memory([11u8; 32]).unwrap();

        let up = UpstreamConfig {
            id: "up_deepseek".into(),
            name: "deepseek".into(),
            base_url: "https://api.deepseek.com/v1".into(),
            protocol: ProtocolFamily::OpenAi,
            protocol_endpoints: HashMap::new(),
            auth: UpstreamAuthConfig::ApiKey {
                keys: vec!["sk-secret-1".into()],
                header_name: "authorization".into(),
                prefix: Some("Bearer ".into()),
            },
            models: vec!["deepseek-chat".into()],
            model_mapping: HashMap::new(),
            extra_headers: HashMap::new(),
            protocol_headers: HashMap::new(),
            weight: 1,
            default_cooldown_secs: 30,
            max_retries: 1,
            owner_user_id: None,
            proxy: None,
            quota: None,
            session_header_out: None,
            strip_other_session_headers: false,
            prompt_cache_mode: Default::default(),
        };
        db.upsert_upstream(&up).unwrap();
        let list = db.list_upstreams().unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].name, "deepseek");
        assert!(db.delete_upstream(&up.id).unwrap());
        assert!(db.list_upstreams().unwrap().is_empty());

        let key = ClientKeyConfig {
            key: "sk-ttt-1".into(),
            name: "prod".into(),
            enabled: true,
            restrict_upstreams: true,
            allowed_upstreams: vec!["deepseek".into()],
            restrict_models: true,
            allowed_models: vec!["deepseek-chat".into()],
            owner_user_id: None,
        };
        db.upsert_client_key(&key).unwrap();
        let keys = db.list_client_keys().unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].allowed_models, vec!["deepseek-chat"]);
        assert!(db.delete_client_key("sk-ttt-1").unwrap());

        // Verify encrypted OAuth TokenStore on SQLite
        TokenStore::put(
            &db,
            "codex-main",
            StoredOAuthToken {
                access_token: "at-123".into(),
                refresh_token: Some("rt-456".into()),
                expires_at: Some(2_000_000_000),
                token_type: Some("Bearer".into()),
                scope: None,
                extra: HashMap::new(),
            },
        )
        .unwrap();
        let tok = TokenStore::get(&db, "codex-main").unwrap().unwrap();
        assert_eq!(tok.access_token, "at-123");
        assert_eq!(tok.refresh_token.as_deref(), Some("rt-456"));

        // Verify SQLite settings table
        db.set_setting("admin_api_key", Some("secret-admin"))
            .unwrap();
        assert_eq!(
            db.get_setting("admin_api_key").unwrap().as_deref(),
            Some("secret-admin")
        );

        // Verify request log persistence
        db.insert_request_log(&RequestLogEntry {
            req_id: "req-cache-1".into(),
            user_id: Some(7),
            username: Some("alice".into()),
            timestamp_secs: 1_700_000_000,
            upstream: "deepseek".into(),
            upstream_id: None,
            model: Some("deepseek-chat".into()),
            path: "/v1/chat/completions".into(),
            status: 200,
            is_stream: Some(true),
            stream_failure: Some(StreamFailure::Incomplete),
            ttft_ms: 95,
            ttft_measured: true,
            duration_ms: 420,
            total_bytes: 512,
            input_tokens: 10_000,
            output_tokens: 200,
            total_tokens: 10_200,
            cache_read_tokens: 8_000,
            cache_write_tokens: 500,
            has_payload: false,
        })
        .unwrap();
        let logs = db.load_recent_logs_for_user(7, 10).unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].username.as_deref(), Some("alice"));
        assert_eq!(logs[0].is_stream, Some(true));
        assert_eq!(logs[0].stream_failure, Some(StreamFailure::Incomplete));
        assert_eq!(logs[0].ttft_ms, 95);
        assert!(logs[0].ttft_measured);
        assert_eq!(logs[0].cache_read_tokens, 8_000);
        assert_eq!(logs[0].cache_write_tokens, 500);
        assert!(db.load_recent_logs_for_user(8, 10).unwrap().is_empty());
    }

    #[test]
    fn migrates_legacy_request_logs_without_mixing_ttft_measurements() {
        let db = GatewayDb::open_in_memory([11u8; 32]).unwrap();
        let user = db
            .create_user("alice", "hash", "user", true, true, false, &[], false, &[])
            .unwrap();
        {
            let conn = db.conn.lock().unwrap();
            conn.execute_batch(
                "ALTER TABLE request_logs DROP COLUMN username;
                 ALTER TABLE request_logs DROP COLUMN is_stream;
                 ALTER TABLE request_logs DROP COLUMN ttft_measured;
                 ALTER TABLE request_logs DROP COLUMN stream_failure;",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO request_logs
                   (req_id, user_id, timestamp_secs, upstream, path, status, ttft_ms, duration_ms,
                    total_bytes, input_tokens, output_tokens, total_tokens)
                 VALUES ('req-legacy', ?1, 0, 'upstream', '/v1/messages', 200, 123, 0, 0, 0, 0, 0)",
                [user.id],
            )
            .unwrap();
            init_schema(&conn, &[9_u8; 32]).unwrap();
        }

        let logs = db.load_recent_logs(10).unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].user_id, Some(user.id));
        assert_eq!(logs[0].username.as_deref(), Some("alice"));
        assert_eq!(logs[0].is_stream, None);
        assert_eq!(logs[0].stream_failure, None);
        assert!(!logs[0].ttft_measured);
    }

    #[test]
    fn indexes_payload_locations_and_queries_admin_logs_with_pagination() {
        let db = GatewayDb::open_in_memory([12u8; 32]).unwrap();
        let entry1 = RequestLogEntry {
            req_id: "req-101".into(),
            user_id: Some(1),
            username: Some("alice".into()),
            timestamp_secs: 1_700_000_001,
            upstream: "openai".into(),
            upstream_id: Some("up_1".into()),
            model: Some("gpt-4o".into()),
            path: "/v1/chat/completions".into(),
            status: 200,
            is_stream: Some(false),
            stream_failure: None,
            ttft_ms: 80,
            ttft_measured: true,
            duration_ms: 200,
            total_bytes: 120,
            input_tokens: 10,
            output_tokens: 20,
            total_tokens: 30,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            has_payload: false,
        };
        let mut entry2 = entry1.clone();
        entry2.req_id = "req-102".into();
        entry2.status = 500;
        entry2.model = Some("claude-sonnet".into());
        db.insert_request_log(&entry1).unwrap();
        let metrics = MetricsStore::new();
        assert_eq!(db.restore_request_metrics(&metrics).unwrap(), 101);
        db.insert_request_log(&entry2).unwrap();
        for _ in 0..2 {
            assert_eq!(db.restore_request_metrics(&metrics).unwrap(), 102);
            assert_eq!(metrics.snapshot().total_requests, 2);
        }

        let loc = PayloadLocation {
            file_name: "2023-11-14.jsonl".into(),
            byte_offset: 512,
            byte_len: 256,
        };
        db.upsert_payload_location("req-102", &loc).unwrap();
        assert_eq!(db.get_payload_location("req-102").unwrap(), Some(loc));
        assert_eq!(db.get_payload_location("req-101").unwrap(), None);

        let (all, total) = db.list_request_logs_admin(10, 0, None, None).unwrap();
        assert_eq!(total, 2);
        assert_eq!(all[0].req_id, "req-102");
        assert!(all[0].has_payload);
        assert_eq!(all[1].req_id, "req-101");
        assert!(!all[1].has_payload);

        let (errs, err_total) = db
            .list_request_logs_admin(10, 0, Some("claude"), Some("err"))
            .unwrap();
        assert_eq!(err_total, 1);
        assert_eq!(errs.len(), 1);
        assert_eq!(errs[0].req_id, "req-102");

        let dir = std::env::temp_dir().join(format!("ttt-expire-{}", std::process::id()));
        let archive = crate::PayloadArchive::open(dir.clone()).unwrap();
        let path = dir.join("2023-11-14.jsonl");
        fs::write(&path, b"test").unwrap();
        db.expire_archives(&archive, 0).unwrap();
        assert!(path.exists());
        db.expire_archives(&archive, 1).unwrap();
        assert!(!path.exists());
        assert!(db.get_payload_location("req-102").unwrap().is_none());
        fs::remove_dir(dir).unwrap();
        db.conn
            .lock()
            .unwrap()
            .execute("DELETE FROM request_logs WHERE req_id='req-102'", [])
            .unwrap();
        assert_eq!(db.restore_request_metrics(&metrics).unwrap(), 101);
        assert_eq!(metrics.snapshot().total_requests, 1);
    }
}
