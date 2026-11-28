use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http::{Request, header};
use http_body_util::Empty;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};

const REPOSITORY: &str = "/Jlan45/TalkThatTalk/releases";
const RELEASE_URL: &str = "https://github.com/Jlan45/TalkThatTalk/releases/latest";
const CURRENT_VERSION: &str = concat!("v", env!("CARGO_PKG_VERSION"));
const UPGRADE_SOCKET: &str = "/run/talkthattalk-upgrade.sock";
const UPGRADE_STATUS: &str = "/var/lib/talkthattalk-upgrade/status.json";

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Stage {
    Downloading,
    Restarting,
    Succeeded,
    Failed,
}

#[derive(Deserialize, Serialize)]
struct UpgradeJob {
    version: String,
    stage: Stage,
    updated_at: u64,
    error: Option<String>,
}

#[derive(Serialize)]
pub(crate) struct UpgradeStatus {
    current_version: &'static str,
    pub(crate) managed: bool,
    latest_version: Option<String>,
    update_available: bool,
    check_failed: bool,
    job: Option<UpgradeJob>,
}

pub(crate) struct Updater {
    client: Client<HttpsConnector<HttpConnector>, Empty<Bytes>>,
}

impl Updater {
    pub(crate) fn new() -> Self {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let connector = HttpsConnectorBuilder::new()
            .with_webpki_roots()
            .https_only()
            .enable_http1()
            .build();
        Self {
            client: Client::builder(TokioExecutor::new()).build(connector),
        }
    }

    pub(crate) fn status(&self) -> UpgradeStatus {
        let managed = managed_install();
        let mut job: Option<UpgradeJob> = managed
            .then(|| serde_json::from_slice(&std::fs::read(UPGRADE_STATUS).ok()?).ok())
            .flatten();
        if let Some(job) = &mut job
            && matches!(job.stage, Stage::Downloading | Stage::Restarting)
            && SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
                .saturating_sub(job.updated_at)
                > 780
        {
            job.stage = Stage::Failed;
            job.error = Some("interrupted".into());
        }
        UpgradeStatus {
            current_version: CURRENT_VERSION,
            managed,
            latest_version: None,
            update_available: false,
            check_failed: false,
            job,
        }
    }

    pub(crate) async fn check(&self) -> UpgradeStatus {
        let request = Request::head(RELEASE_URL)
            .header(
                header::USER_AGENT,
                concat!("TalkThatTalk/", env!("CARGO_PKG_VERSION")),
            )
            .body(Empty::new())
            .expect("static GitHub release URL");
        let latest = match tokio::time::timeout(
            Duration::from_secs(8),
            self.client.request(request),
        )
        .await
        {
            Ok(Ok(response)) if response.status().is_redirection() => response
                .headers()
                .get(header::LOCATION)
                .and_then(|location| location.to_str().ok())
                .and_then(release_tag)
                .map(str::to_owned),
            _ => None,
        };
        let mut status = self.status();
        status.update_available = latest.as_deref().is_some_and(is_newer);
        status.check_failed = latest.is_none();
        status.latest_version = latest;
        status
    }
}

fn release_tag(location: &str) -> Option<&str> {
    let path = location
        .strip_prefix("https://github.com")
        .unwrap_or(location);
    let tag = path.strip_prefix(REPOSITORY)?.strip_prefix("/tag/")?;
    parse_version(tag)?;
    Some(tag)
}

fn parse_version(version: &str) -> Option<[u32; 3]> {
    let mut parts = version.strip_prefix('v')?.split('.');
    let mut parsed = [0; 3];
    for value in &mut parsed {
        let part = parts.next()?;
        if part.is_empty()
            || part.len() > 9
            || !part.bytes().all(|byte| byte.is_ascii_digit())
            || (part.len() > 1 && part.starts_with('0'))
        {
            return None;
        }
        *value = part.parse().ok()?;
    }
    parts.next().is_none().then_some(parsed)
}

pub(crate) fn is_newer(version: &str) -> bool {
    matches!((parse_version(version), parse_version(CURRENT_VERSION)), (Some(next), Some(current)) if next > current)
}

#[cfg(target_os = "linux")]
fn managed_install() -> bool {
    use std::os::unix::fs::FileTypeExt;
    std::fs::symlink_metadata(UPGRADE_SOCKET).is_ok_and(|metadata| metadata.file_type().is_socket())
}

#[cfg(not(target_os = "linux"))]
fn managed_install() -> bool {
    false
}

pub(crate) enum QueueError {
    Busy,
    Rejected,
    Unavailable,
}

#[cfg(target_os = "linux")]
pub(crate) async fn request_upgrade(version: &str) -> Result<(), QueueError> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    if !is_newer(version) {
        return Err(QueueError::Rejected);
    }
    let reply = tokio::time::timeout(Duration::from_secs(6), async {
        let mut stream = UnixStream::connect(UPGRADE_SOCKET).await?;
        stream.write_all(format!("{version}\n").as_bytes()).await?;
        stream.shutdown().await?;
        let mut reply = Vec::new();
        BufReader::new(stream.take(24))
            .read_until(b'\n', &mut reply)
            .await?;
        Ok::<_, std::io::Error>(reply)
    })
    .await
    .map_err(|_| QueueError::Unavailable)?
    .map_err(|_| QueueError::Unavailable)?;
    match reply.as_slice() {
        b"accepted\n" => Ok(()),
        b"busy\n" => Err(QueueError::Busy),
        b"rejected\n" => Err(QueueError::Rejected),
        _ => Err(QueueError::Unavailable),
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn request_upgrade(_version: &str) -> Result<(), QueueError> {
    Err(QueueError::Unavailable)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_stable_tags_from_the_project_and_compares_numerically() {
        assert_eq!(
            release_tag("https://github.com/Jlan45/TalkThatTalk/releases/tag/v0.10.0"),
            Some("v0.10.0")
        );
        assert_eq!(parse_version("v0.10.0"), Some([0, 10, 0]));
        assert!(parse_version("v0.10.0") > parse_version("v0.9.9"));
        for tag in [
            "v0.01.0",
            "v0.10.0-rc.1",
            "v0.10.0/extra",
            "v0.10.0?x=1",
            "v0.+10.0",
        ] {
            assert_eq!(release_tag(&format!("{REPOSITORY}/tag/{tag}")), None);
        }
        assert_eq!(
            release_tag("https://example.org/Jlan45/TalkThatTalk/releases/tag/v0.10.0"),
            None
        );
        assert!(!is_newer(CURRENT_VERSION));
    }
}
