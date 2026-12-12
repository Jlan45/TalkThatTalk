use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use ttt_core::{GatewayError, ProtocolFamily};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BodyEncoding {
    Utf8,
    Base64,
}

pub fn encode_body_bytes(bytes: &[u8]) -> (String, BodyEncoding) {
    match std::str::from_utf8(bytes) {
        Ok(text) => (text.to_owned(), BodyEncoding::Utf8),
        Err(_) => (BASE64.encode(bytes), BodyEncoding::Base64),
    }
}

/// Complete archived model request & response record stored as a single JSONL line.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestPayloadRecord {
    pub req_id: String,
    pub timestamp_secs: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    pub upstream: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub method: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ingress_protocol: Option<ProtocolFamily>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_protocol: Option<ProtocolFamily>,
    pub status: u16,
    pub is_stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_failure: Option<String>,
    pub ttft_ms: u64,
    pub ttft_measured: bool,
    pub duration_ms: u64,
    pub total_bytes: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    #[serde(default)]
    pub request_headers: Vec<(String, String)>,
    pub request_body: String,
    pub request_body_encoding: BodyEncoding,
    pub request_body_bytes: usize,
    #[serde(default)]
    pub response_headers: Vec<(String, String)>,
    pub response_body: String,
    pub response_body_encoding: BodyEncoding,
    pub response_body_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_request_body: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_request_body_encoding: Option<BodyEncoding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_response_body: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_response_body_encoding: Option<BodyEncoding>,
}

/// File offset index pointing to a single JSONL line inside `PayloadArchive`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PayloadLocation {
    pub file_name: String,
    pub byte_offset: u64,
    pub byte_len: u64,
}

/// Append-only daily JSONL archive (`YYYY-MM-DD.jsonl`) with O(1) indexed reads.
pub struct PayloadArchive {
    dir: PathBuf,
    write_lock: Mutex<()>,
}

impl PayloadArchive {
    pub fn open(dir: PathBuf) -> Result<Self, GatewayError> {
        fs::create_dir_all(&dir).map_err(|e| {
            GatewayError::Config(format!(
                "failed to create payload archive directory '{}': {e}",
                dir.display()
            ))
        })?;
        Ok(Self {
            dir,
            write_lock: Mutex::new(()),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn append(&self, record: &RequestPayloadRecord) -> Result<PayloadLocation, GatewayError> {
        let mut line = serde_json::to_vec(record).map_err(|e| {
            GatewayError::Internal(format!("failed to serialize payload record: {e}"))
        })?;
        line.push(b'\n');

        let file_name = daily_file_name(record.timestamp_secs);
        let path = self.dir.join(&file_name);

        let _guard = self
            .write_lock
            .lock()
            .map_err(|_| GatewayError::Internal("payload archive mutex poisoned".into()))?;

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|e| {
                GatewayError::Internal(format!(
                    "failed to open payload archive '{}': {e}",
                    path.display()
                ))
            })?;

        let byte_offset = file
            .metadata()
            .map_err(|e| GatewayError::Internal(format!("failed to stat payload archive: {e}")))?
            .len();

        file.write_all(&line)
            .and_then(|_| file.flush())
            .map_err(|e| {
                GatewayError::Internal(format!(
                    "failed to write payload archive '{}': {e}",
                    path.display()
                ))
            })?;

        Ok(PayloadLocation {
            file_name,
            byte_offset,
            byte_len: line.len() as u64,
        })
    }

    pub fn read(&self, loc: &PayloadLocation) -> Result<RequestPayloadRecord, GatewayError> {
        if loc.file_name.is_empty()
            || loc.file_name.contains('/')
            || loc.file_name.contains('\\')
            || loc.file_name.contains("..")
        {
            return Err(GatewayError::Internal(
                "invalid payload archive file name".into(),
            ));
        }
        let path = self.dir.join(&loc.file_name);
        let mut file = File::open(&path).map_err(|e| {
            GatewayError::Internal(format!(
                "failed to open payload archive '{}': {e}",
                path.display()
            ))
        })?;
        file.seek(SeekFrom::Start(loc.byte_offset))
            .map_err(|e| GatewayError::Internal(format!("failed to seek payload archive: {e}")))?;
        let mut buf = vec![0u8; loc.byte_len as usize];
        file.read_exact(&mut buf)
            .map_err(|e| GatewayError::Internal(format!("failed to read payload record: {e}")))?;

        serde_json::from_slice(&buf).map_err(|e| {
            GatewayError::Internal(format!("failed to parse archived payload JSON: {e}"))
        })
    }
}

pub(crate) fn daily_file_name(timestamp_secs: u64) -> String {
    let (year, month, day) = unix_secs_to_ymd(timestamp_secs);
    format!("{year:04}-{month:02}-{day:02}.jsonl")
}

/// Howard Hinnant's civil-from-days algorithm (UTC).
fn unix_secs_to_ymd(secs: u64) -> (i64, u32, u32) {
    let z = (secs / 86_400) as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (year, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_unix_timestamps_to_utc_dates() {
        assert_eq!(unix_secs_to_ymd(0), (1970, 1, 1));
        assert_eq!(unix_secs_to_ymd(1_700_000_000), (2023, 11, 14));
        assert_eq!(unix_secs_to_ymd(1_709_164_800), (2024, 2, 29));
    }

    #[test]
    fn appends_and_reads_jsonl_records_by_offset() {
        let dir = std::env::temp_dir().join(format!(
            "ttt-payload-archive-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let archive = PayloadArchive::open(dir.clone()).unwrap();

        let rec1 = RequestPayloadRecord {
            req_id: "req-1".into(),
            timestamp_secs: 1_700_000_000,
            user_id: Some(1),
            username: Some("admin".into()),
            upstream: "openai".into(),
            upstream_id: Some("up_1".into()),
            model: Some("gpt-4o".into()),
            method: "POST".into(),
            path: "/v1/chat/completions".into(),
            upstream_path: None,
            ingress_protocol: Some(ProtocolFamily::OpenAi),
            upstream_protocol: Some(ProtocolFamily::OpenAi),
            status: 200,
            is_stream: false,
            stream_failure: None,
            ttft_ms: 120,
            ttft_measured: true,
            duration_ms: 450,
            total_bytes: 42,
            input_tokens: 10,
            output_tokens: 5,
            total_tokens: 15,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            request_headers: vec![("authorization".into(), "[REDACTED]".into())],
            request_body: r#"{"model":"gpt-4o","messages":[]}"#.into(),
            request_body_encoding: BodyEncoding::Utf8,
            request_body_bytes: 32,
            response_headers: vec![("content-type".into(), "application/json".into())],
            response_body: r#"{"id":"chatcmpl-1"}"#.into(),
            response_body_encoding: BodyEncoding::Utf8,
            response_body_bytes: 19,
            upstream_request_body: None,
            upstream_request_body_encoding: None,
            upstream_response_body: None,
            upstream_response_body_encoding: None,
        };

        let (bin_body, bin_enc) = encode_body_bytes(&[0xff, 0x00, 0xfe]);
        assert_eq!(bin_enc, BodyEncoding::Base64);
        let mut rec2 = rec1.clone();
        rec2.req_id = "req-2".into();
        rec2.response_body = bin_body;
        rec2.response_body_encoding = bin_enc;

        let loc1 = archive.append(&rec1).unwrap();
        let loc2 = archive.append(&rec2).unwrap();
        assert_eq!(loc1.file_name, "2023-11-14.jsonl");
        assert_eq!(loc2.file_name, "2023-11-14.jsonl");
        assert!(loc2.byte_offset >= loc1.byte_len);

        let loaded1 = archive.read(&loc1).unwrap();
        let loaded2 = archive.read(&loc2).unwrap();
        assert_eq!(loaded1.req_id, "req-1");
        assert_eq!(loaded1.request_body, rec1.request_body);
        assert_eq!(loaded2.req_id, "req-2");
        assert_eq!(loaded2.response_body_encoding, BodyEncoding::Base64);

        let _ = fs::remove_dir_all(&dir);
    }
}
