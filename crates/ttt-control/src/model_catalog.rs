use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http::{StatusCode, Uri};
use http_body_util::{BodyExt, Empty, Limited};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;
use ttt_core::{GatewayError, ProtocolFamily};
use ttt_proxy::{AccessPolicy, ParsedEndpoint, Router, UpstreamNode};

const MODELS_DEV_URL: &str = "https://models.dev/api.json?type=all";
const OPENCODE_GO_URL: &str = "https://opencode.ai/inference/go/v1/models";
pub(crate) const INGRESS_PROTOCOLS: [ProtocolFamily; 6] = [
    ProtocolFamily::OpenAi,
    ProtocolFamily::OpenAiResponses,
    ProtocolFamily::Anthropic,
    ProtocolFamily::Gemini,
    ProtocolFamily::SystemOne,
    ProtocolFamily::OpenAiDecisions,
];

type Providers = HashMap<String, Provider>;

#[derive(Deserialize)]
struct Provider {
    name: String,
    #[serde(default, deserialize_with = "deserialize_api_uri")]
    api: Option<Uri>,
    models: HashMap<String, PublicModel>,
}

fn deserialize_api_uri<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Uri>, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?.and_then(|url| url.parse().ok()))
}

#[derive(Deserialize)]
struct PublicModel {
    name: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    status: Option<String>,
    #[serde(default)]
    modalities: Modalities,
    #[serde(default)]
    limit: Value,
    #[serde(default)]
    cost: Value,
}

#[derive(Clone, Default, Deserialize, Serialize)]
struct Modalities {
    #[serde(default)]
    input: Vec<String>,
    #[serde(default)]
    output: Vec<String>,
}

#[derive(Clone, Serialize)]
struct TokenLimit {
    context: Option<u64>,
    input: Option<u64>,
    output: Option<u64>,
}

impl TokenLimit {
    fn from_catalog(limit: &Value) -> Option<Self> {
        let count = |key| limit.get(key).and_then(Value::as_u64).filter(|n| *n > 0);
        let parsed = Self {
            context: count("context"),
            input: count("input"),
            output: count("output"),
        };
        (parsed.context.is_some() || parsed.input.is_some() || parsed.output.is_some())
            .then_some(parsed)
    }
}

#[derive(Serialize)]
struct TokenPrice {
    input: Option<f64>,
    output: Option<f64>,
    cache_read: Option<f64>,
    cache_write: Option<f64>,
}

impl TokenPrice {
    fn from_catalog(cost: &Value) -> Option<Self> {
        let number = |path| {
            cost.pointer(path)
                .and_then(Value::as_f64)
                .filter(|n| *n >= 0.0)
        };
        let price = Self {
            input: number("/input").or_else(|| number("/text/input/price")),
            output: number("/output").or_else(|| number("/text/output/price")),
            cache_read: number("/cache_read").or_else(|| number("/text/input/cache/read")),
            cache_write: number("/cache_write")
                .or_else(|| number("/text/input/cache/write"))
                .or_else(|| number("/text/input/cache/write/30m")),
        };
        (price.input.is_some() || price.output.is_some()).then_some(price)
    }
}

#[derive(Serialize)]
struct ModelMetadata {
    name: Option<String>,
    kind: Option<String>,
    provider: String,
    source: &'static str,
    modalities: Modalities,
    limit: Option<TokenLimit>,
    price: Option<TokenPrice>,
}

#[derive(Serialize)]
struct ChannelModel<'a> {
    id: &'a str,
    name: &'a str,
    target_model: &'a str,
    wildcard: bool,
    metadata: Option<ModelMetadata>,
}

#[derive(Serialize)]
struct CatalogModel<'a> {
    id: &'a str,
    channels: Vec<ChannelModel<'a>>,
}

#[derive(Serialize)]
struct Inventory<'a> {
    models: Vec<CatalogModel<'a>>,
    wildcard_channels: usize,
}

#[derive(Serialize)]
struct PreviewCandidate<'a> {
    #[serde(flatten)]
    channel: ChannelModel<'a>,
    protocol: ProtocolFamily,
    native: bool,
    weight: u32,
    cooling_down: bool,
    quota_degraded: bool,
    reauthorization_required: bool,
}

#[derive(Serialize)]
struct RoutePreview<'a> {
    model: &'a str,
    protocol: Option<ProtocolFamily>,
    available_protocols: Vec<ProtocolFamily>,
    max_attempts: usize,
    candidates: Vec<PreviewCandidate<'a>>,
}

#[derive(Default)]
struct CachedProviders {
    refresh_at: Option<Instant>,
    providers: Arc<Providers>,
}

pub(crate) struct ModelCatalog {
    client: Client<HttpsConnector<HttpConnector>, Empty<Bytes>>,
    models_dev: Mutex<CachedProviders>,
    opencode_go: Mutex<CachedProviders>,
}

impl ModelCatalog {
    pub(crate) fn new() -> Self {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let connector = HttpsConnectorBuilder::new()
            .with_webpki_roots()
            .https_only()
            .enable_http1()
            .build();
        Self {
            client: Client::builder(TokioExecutor::new()).build(connector),
            models_dev: Mutex::default(),
            opencode_go: Mutex::default(),
        }
    }

    pub(crate) async fn inventory(&self, router: &Router, policy: &AccessPolicy) -> Value {
        let mut nodes = router.all_nodes();
        nodes.retain(|node| policy.can_access_node(node));
        nodes.sort_by(|a, b| a.name.cmp(&b.name).then(a.id.cmp(&b.id)));
        let directory = self.directory(&nodes).await;
        let wildcard: Vec<_> = nodes.iter().filter(|node| lists_model(node, "*")).collect();
        let mut ids = BTreeSet::new();
        for node in &nodes {
            ids.extend(
                node.models
                    .iter()
                    .map(String::as_str)
                    .filter(|id| *id != "*"),
            );
        }
        for node in &wildcard {
            ids.extend(node.model_mapping.keys().map(String::as_str));
            for endpoint in node.endpoints.values() {
                if let Some((provider, _)) = directory.provider(endpoint) {
                    ids.extend(provider.models.iter().filter_map(|(id, model)| {
                        let can_route = match model.kind.as_deref() {
                            Some("decision") => {
                                node.endpoints.keys().copied().any(is_decision_protocol)
                            }
                            Some("chat") | None => node
                                .endpoints
                                .keys()
                                .copied()
                                .any(|proto| !is_decision_protocol(proto)),
                            _ => false,
                        };
                        (can_route && model.status.as_deref() != Some("deprecated"))
                            .then_some(id.as_str())
                    }));
                }
            }
        }
        if !wildcard.is_empty()
            && let Some(allowed) = &policy.allowed_models
        {
            ids.extend(allowed.iter().map(String::as_str));
        }

        let models = ids
            .into_iter()
            .filter(|id| !id.is_empty() && *id != "*" && policy.allows_model(Some(id)))
            .map(|id| CatalogModel {
                id,
                channels: nodes
                    .iter()
                    .filter(|node| lists_model(node, id) || lists_model(node, "*"))
                    .map(|node| directory.channel(node, id, None))
                    .collect(),
            })
            .collect();
        serde_json::to_value(Inventory {
            models,
            wildcard_channels: wildcard.len(),
        })
        .expect("catalog view is JSON serializable")
    }

    pub(crate) async fn preview(
        &self,
        router: &Router,
        policy: &AccessPolicy,
        model: &str,
        requested_protocol: Option<ProtocolFamily>,
    ) -> Value {
        let broad = router.preview_route(model, None, policy);
        let directory = self.directory(&broad.candidates).await;
        let broad = router.preview_route(model, None, policy);
        let available_protocols: Vec<_> = INGRESS_PROTOCOLS
            .into_iter()
            .filter(|protocol| {
                broad
                    .candidates
                    .iter()
                    .any(|node| node.can_handle_protocol(Some(*protocol)))
            })
            .collect();
        let decision_model = broad.candidates.iter().any(|node| {
            directory
                .channel(node, model, None)
                .metadata
                .and_then(|metadata| metadata.kind)
                .as_deref()
                == Some("decision")
        });
        let protocol = requested_protocol.or_else(|| {
            if decision_model {
                return available_protocols
                    .iter()
                    .copied()
                    .find(|protocol| is_decision_protocol(*protocol))
                    .or_else(|| available_protocols.first().copied());
            }
            available_protocols.first().copied()
        });
        let plan = router.preview_route(model, protocol, policy);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let quota_aware = router.routing_config().quota_aware;
        let candidates =
            plan.candidates
                .iter()
                .map(|node| {
                    let cooling_down = node.is_cooling_down(now);
                    PreviewCandidate {
                        channel: directory.channel(node, model, protocol),
                        protocol: node.resolve_endpoint(protocol).0,
                        native: protocol.is_none_or(|ingress| node.supports_protocol(ingress)),
                        weight: node.weight,
                        cooling_down,
                        quota_degraded: !cooling_down && node.is_degraded(now, quota_aware),
                        reauthorization_required: node.auth.oauth_manager().is_some_and(
                            |manager| manager.current_state().reauthorization_required,
                        ),
                    }
                })
                .collect();
        serde_json::to_value(RoutePreview {
            model,
            protocol,
            available_protocols,
            max_attempts: plan.max_attempts(),
            candidates,
        })
        .expect("route preview is JSON serializable")
    }

    async fn directory(&self, nodes: &[Arc<UpstreamNode>]) -> Directory {
        if !nodes
            .iter()
            .any(|node| node.endpoints.values().any(is_public_https))
        {
            return Directory::default();
        }
        let dev = self.refresh(&self.models_dev, MODELS_DEV_URL);
        if nodes
            .iter()
            .any(|node| node.endpoints.values().any(is_opencode_go))
        {
            let (dev, go) = tokio::join!(dev, self.refresh(&self.opencode_go, OPENCODE_GO_URL));
            Directory { dev, go }
        } else {
            Directory {
                dev: dev.await,
                ..Directory::default()
            }
        }
    }

    async fn refresh(&self, cache: &Mutex<CachedProviders>, url: &'static str) -> Arc<Providers> {
        let mut state = cache.lock().await;
        if state
            .refresh_at
            .is_none_or(|deadline| Instant::now() >= deadline)
        {
            let result = tokio::time::timeout(Duration::from_secs(5), self.fetch(url)).await;
            let delay = match result {
                Ok(Ok(providers)) => {
                    state.providers = Arc::new(providers);
                    Duration::from_secs(3600)
                }
                Ok(Err(error)) => {
                    tracing::debug!(url, %error, "model catalog fetch failed");
                    Duration::from_secs(60)
                }
                Err(error) => {
                    tracing::debug!(url, %error, "model catalog fetch timed out");
                    Duration::from_secs(60)
                }
            };
            state.refresh_at = Some(Instant::now() + delay);
        }
        Arc::clone(&state.providers)
    }

    async fn fetch(&self, url: &'static str) -> Result<Providers, GatewayError> {
        let response = self
            .client
            .get(Uri::from_static(url))
            .await
            .map_err(|err| GatewayError::UpstreamConnect(err.to_string()))?;
        if response.status() != StatusCode::OK {
            return Err(GatewayError::UpstreamConnect(format!(
                "catalog HTTP {}",
                response.status()
            )));
        }
        let bytes = Limited::new(response.into_body(), 24 * 1024 * 1024)
            .collect()
            .await
            .map_err(|err| GatewayError::UpstreamConnect(err.to_string()))?
            .to_bytes();
        let decode_error = |err: serde_json::Error| GatewayError::UpstreamConnect(err.to_string());
        if url == OPENCODE_GO_URL {
            #[derive(Deserialize)]
            struct GoList {
                data: Vec<GoModel>,
            }
            #[derive(Deserialize)]
            struct GoModel {
                id: String,
                #[serde(flatten)]
                model: PublicModel,
            }
            let list: GoList = serde_json::from_slice(&bytes).map_err(decode_error)?;
            Ok(HashMap::from([(
                "opencode-go".into(),
                Provider {
                    name: "OpenCode Go".into(),
                    api: None,
                    models: list
                        .data
                        .into_iter()
                        .map(|entry| (entry.id, entry.model))
                        .collect(),
                },
            )]))
        } else {
            serde_json::from_slice(&bytes).map_err(decode_error)
        }
    }
}

#[derive(Default)]
struct Directory {
    dev: Arc<Providers>,
    go: Arc<Providers>,
}

impl Directory {
    fn provider(&self, endpoint: &ParsedEndpoint) -> Option<(&Provider, &'static str)> {
        if !is_public_https(endpoint) {
            return None;
        }
        if is_opencode_go(endpoint)
            && let Some(go) = self.go.get("opencode-go")
        {
            return Some((go, "opencode_go"));
        }
        let host = endpoint.base_authority.host();
        let path = endpoint.base_path_prefix.as_str();
        let known_id = match host {
            "opencode.ai" if is_opencode_go(endpoint) => Some("opencode-go"),
            "opencode.ai" if at_path(path, "/zen") || at_path(path, "/inference") => {
                Some("opencode")
            }
            "api.openai.com" => Some("openai"),
            "chatgpt.com" if at_path(path, "/backend-api/codex") => Some("openai"),
            "api.anthropic.com" => Some("anthropic"),
            "generativelanguage.googleapis.com" => Some("google"),
            "api.x.ai" => Some("xai"),
            _ => None,
        };
        let provider = if let Some(id) = known_id {
            self.dev.get(id)
        } else {
            let mut best = None;
            let mut best_len = None;
            for provider in self.dev.values() {
                let Some(api) = provider.api.as_ref() else {
                    continue;
                };
                let prefix = api.path().trim_end_matches('/');
                if api.host() == Some(host) && at_path(path, prefix) {
                    if best_len.is_none_or(|len| prefix.len() > len) {
                        best = Some(provider);
                        best_len = Some(prefix.len());
                    } else if best_len == Some(prefix.len()) {
                        best = None;
                    }
                }
            }
            best
        }?;
        Some((provider, "models_dev"))
    }

    fn channel<'a>(
        &self,
        node: &'a UpstreamNode,
        model: &'a str,
        protocol: Option<ProtocolFamily>,
    ) -> ChannelModel<'a> {
        let target_model = node.mapped_model(model).unwrap_or(model);
        let (target_protocol, endpoint) = node.resolve_endpoint(protocol);
        let metadata_for = |target_protocol, endpoint| {
            self.provider(endpoint).and_then(|(provider, source)| {
                let public = provider.models.get(target_model)?;
                let decision_model = public.kind.as_deref() == Some("decision");
                if is_decision_protocol(target_protocol) != decision_model {
                    return None;
                }
                Some(ModelMetadata {
                    name: public.name.clone(),
                    kind: public.kind.clone(),
                    provider: provider.name.clone(),
                    source,
                    modalities: public.modalities.clone(),
                    limit: TokenLimit::from_catalog(&public.limit),
                    price: node
                        .auth
                        .oauth_manager()
                        .is_none()
                        .then(|| TokenPrice::from_catalog(&public.cost))
                        .flatten(),
                })
            })
        };
        let metadata = metadata_for(target_protocol, endpoint).or_else(|| {
            if protocol.is_some() {
                return None;
            }
            INGRESS_PROTOCOLS
                .into_iter()
                .find_map(|family| metadata_for(family, node.endpoints.get(&family)?))
        });
        ChannelModel {
            id: &node.id,
            name: &node.name,
            target_model,
            wildcard: !lists_model(node, model),
            metadata,
        }
    }
}

fn lists_model(node: &UpstreamNode, model: &str) -> bool {
    node.models.iter().any(|id| id == model)
}

fn at_path(path: &str, prefix: &str) -> bool {
    path.strip_prefix(prefix)
        .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('/'))
}

fn is_opencode_go(endpoint: &ParsedEndpoint) -> bool {
    endpoint.base_authority.host() == "opencode.ai"
        && ["/inference/go", "/zen/go"]
            .iter()
            .any(|path| at_path(&endpoint.base_path_prefix, path))
}

fn is_public_https(endpoint: &ParsedEndpoint) -> bool {
    endpoint.base_scheme.as_str() == "https"
        && endpoint
            .base_authority
            .port_u16()
            .is_none_or(|port| port == 443)
}

fn is_decision_protocol(protocol: ProtocolFamily) -> bool {
    matches!(
        protocol,
        ProtocolFamily::SystemOne | ProtocolFamily::OpenAiDecisions
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use ttt_core::UpstreamConfig;

    #[test]
    fn token_limit_extracts_positive_context_input_and_output() {
        let limit = TokenLimit::from_catalog(&serde_json::json!({
            "context": 1000000,
            "input": 900000,
            "output": 384000,
        }))
        .expect("limit should be parsed");
        assert_eq!(limit.context, Some(1_000_000));
        assert_eq!(limit.input, Some(900_000));
        assert_eq!(limit.output, Some(384_000));

        assert!(TokenLimit::from_catalog(&serde_json::json!({ "context": 0 })).is_none());
        assert!(TokenLimit::from_catalog(&Value::Null).is_none());
    }

    #[test]
    fn directory_channel_populates_model_limit_from_catalog() {
        let cfg: UpstreamConfig = serde_json::from_value(serde_json::json!({
            "id": "openai-main",
            "name": "OpenAI",
            "base_url": "https://api.openai.com/v1",
            "protocol": "openai",
            "models": ["gpt-5"],
            "auth": {
                "type": "api_key",
                "keys": ["sk-test"]
            }
        }))
        .unwrap();
        let node = UpstreamNode::from_config(&cfg, None).unwrap();
        let providers: Providers = serde_json::from_value(serde_json::json!({
            "openai": {
                "name": "OpenAI",
                "models": {
                    "gpt-5": {
                        "name": "GPT-5",
                        "limit": { "context": 400000, "output": 128000 },
                        "cost": { "input": 1.25, "output": 10.0 }
                    }
                }
            }
        }))
        .unwrap();
        let directory = Directory {
            dev: Arc::new(providers),
            go: Arc::default(),
        };

        let channel = directory.channel(&node, "gpt-5", Some(ProtocolFamily::OpenAi));
        let limit = channel
            .metadata
            .expect("metadata should exist")
            .limit
            .expect("limit should exist");
        assert_eq!(limit.context, Some(400_000));
        assert_eq!(limit.input, None);
        assert_eq!(limit.output, Some(128_000));
    }
}
