use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use bytes::Bytes;
use http::header::{self, HeaderMap, HeaderName, HeaderValue};
use http::{Method, Request, Response, StatusCode, Uri};
use http_body_util::{BodyExt, Limited};
use hyper::body::Incoming;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};
use ttt_auth::{CredentialHandle, TokenStore};
use ttt_core::{
    ANTIGRAVITY_USER_AGENT, ClientKeyConfig, GatewayConfig, GatewayError, PromptCacheMode,
    ProtocolFamily, ProxyConfig, RequestId, TapEvent,
};
use ttt_protocol::openai_antigravity::openai_to_antigravity_session_request;
use ttt_protocol::{
    NativeSse, create_sse_translator, detect_ingress_protocol, is_anthropic_count_tokens,
    json_response_to_sse, needs_translation, translate_request_with_session,
    translate_response_json,
};

use crate::affinity::{AffinityContext, AffinityExtractor};
use crate::body::IdleBody;
use crate::body::{ProxyBody, SegmentedBody, UploadTiming, UpstreamBody, upstream_ttft_ms};
use crate::clash_manager::ClashProxyManager;
use crate::client::{UpstreamHttpClient, build_upstream_client};
use crate::model_extract::{ModelSpan, find_model_span};
pub use crate::router::AccessPolicy;
use crate::router::{ParsedEndpoint, Router, UpstreamNode};

static HEADER_X_TTT_MODEL: HeaderName = HeaderName::from_static("x-ttt-model");
static HEADER_X_TTT_PREFERRED_UPSTREAM: HeaderName =
    HeaderName::from_static("x-ttt-preferred-upstream");
static HEADER_X_TTT_SESSION_ID: HeaderName = HeaderName::from_static("x-ttt-session-id");
static HEADER_X_TTT_REQUEST_ID: HeaderName = HeaderName::from_static("x-ttt-request-id");
static HEADER_X_TTT_UPSTREAM_ID: HeaderName = HeaderName::from_static("x-ttt-upstream-id");
static HEADER_X_TTT_UPSTREAM: HeaderName = HeaderName::from_static("x-ttt-upstream");
static HEADER_X_TTT_AFFINITY_SOURCE: HeaderName = HeaderName::from_static("x-ttt-affinity-source");
static HEADER_X_API_KEY: HeaderName = HeaderName::from_static("x-api-key");
static HEADER_X_ACCEL_BUFFERING: HeaderName = HeaderName::from_static("x-accel-buffering");

#[derive(Debug, Clone)]
struct CompiledClientKey {
    enabled: bool,
    policy: AccessPolicy,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct PlaygroundChat {
    model: String,
    messages: Vec<serde_json::Value>,
    #[serde(default)]
    stream: bool,
}

struct RequestTelemetry {
    req_id: RequestId,
    started_at: Instant,
    lifetime: Option<Arc<Instant>>,
}

/// High-performance zero-copy AI gateway data-plane engine.
pub struct ProxyEngine {
    client: UpstreamHttpClient,
    clash_manager: ClashProxyManager,
    router: Router,
    affinity_extractor: AffinityExtractor,
    client_keys: ArcSwap<HashMap<String, CompiledClientKey>>,
    max_inspect_body_bytes: usize,
    header_timeout: Duration,
    idle_timeout: Duration,
    tap_tx: Option<mpsc::Sender<TapEvent>>,
}

impl ProxyEngine {
    pub fn new(
        cfg: &GatewayConfig,
        tap_tx: Option<mpsc::Sender<TapEvent>>,
        token_store: Option<Arc<dyn TokenStore>>,
    ) -> Result<Self, GatewayError> {
        let client = build_upstream_client(&cfg.pool)?;
        let router = Router::with_config(&cfg.upstreams, token_store, cfg.routing.clone())?;
        let affinity_extractor = AffinityExtractor::from_config(&cfg.routing);
        let compiled = compile_client_keys(&cfg.server.effective_client_keys());

        Ok(Self {
            client,
            clash_manager: ClashProxyManager::new(cfg.pool.clone())?,
            router,
            affinity_extractor,
            client_keys: ArcSwap::from_pointee(compiled),
            max_inspect_body_bytes: cfg.server.max_inspect_body_bytes,
            header_timeout: Duration::from_secs(cfg.pool.response_header_timeout_secs.max(1)),
            idle_timeout: Duration::from_secs(cfg.pool.response_idle_timeout_secs.max(1)),
            tap_tx,
        })
    }

    pub fn clash_manager(&self) -> &ClashProxyManager {
        &self.clash_manager
    }

    /// Restore saved outbound proxies and their client pools.
    pub fn reload_proxies(&self, proxies: &[ProxyConfig]) -> Result<(), GatewayError> {
        self.clash_manager.reload(proxies)
    }

    /// Send an upstream HTTP request directly or via its assigned proxy.
    async fn send_upstream_request(
        &self,
        node: &UpstreamNode,
        req: Request<ProxyBody>,
        tap_request_id: Option<RequestId>,
    ) -> Result<(Response<IdleBody<Incoming>>, Option<UploadTiming>), GatewayError> {
        let upload_timing = self.tap_tx.as_ref().map(|_| UploadTiming::default());
        let request_tap =
            tap_request_id.and_then(|req_id| self.tap_tx.as_ref().map(|tx| (req_id, tx.clone())));
        let req = req.map(|body| UpstreamBody::new(body, upload_timing.clone(), request_tap));
        let send = async {
            if let Some(ref proxy_name) = node.proxy {
                let client = self.clash_manager.get_client(proxy_name).ok_or_else(|| {
                    GatewayError::UpstreamConnect(format!(
                        "{}: configured proxy '{}' is not active or disabled",
                        node.name, proxy_name
                    ))
                })?;
                client.request(req).await.map_err(|e| {
                    GatewayError::UpstreamConnect(format!(
                        "{} (via {}): {e}",
                        node.name, proxy_name
                    ))
                })
            } else {
                self.client
                    .request(req)
                    .await
                    .map_err(|e| GatewayError::UpstreamConnect(format!("{}: {e}", node.name)))
            }
        };
        let response = tokio::time::timeout(self.header_timeout, send)
            .await
            .map_err(|_| GatewayError::UpstreamTimeout)??;
        Ok((
            response.map(|body| IdleBody::new(body, self.idle_timeout)),
            upload_timing,
        ))
    }

    /// Atomically replace the active client API key policies without interrupting hot-path traffic.
    pub fn reload_client_keys(&self, keys: &[ClientKeyConfig]) {
        self.client_keys.store(Arc::new(compile_client_keys(keys)));
    }

    /// Spawn a background task that proactively refreshes expiring OAuth tokens
    /// before they hit 401 on the hot path.
    pub fn spawn_proactive_oauth_refresher(
        self: &Arc<Self>,
        poll_interval: Duration,
    ) -> tokio::task::JoinHandle<()> {
        let engine = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(poll_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                for node in engine.router.all_nodes() {
                    if let Some(mgr) = node.auth.oauth_manager()
                        && mgr.needs_proactive_refresh()
                    {
                        let (gen_before, _) = mgr.acquire();
                        match mgr.refresh_via_http(gen_before).await {
                            Ok(_) => {
                                info!(
                                    upstream = %node.name,
                                    account_id = %mgr.client_meta().account_id,
                                    "proactively refreshed OAuth token"
                                );
                            }
                            Err(err) => {
                                warn!(
                                    upstream = %node.name,
                                    account_id = %mgr.client_meta().account_id,
                                    error = %err,
                                    "proactive OAuth refresh failed"
                                );
                            }
                        }
                    }
                }
            }
        })
    }

    pub fn router(&self) -> &Router {
        &self.router
    }

    /// Main HTTP entrypoint invoked per incoming request.
    pub async fn handle(
        self: Arc<Self>,
        req: Request<Incoming>,
    ) -> Result<Response<ProxyBody>, std::convert::Infallible> {
        let path = req.uri().path();
        if req.method() == Method::HEAD && path == "/api/hello" {
            return Ok(Response::builder()
                .status(StatusCode::NO_CONTENT)
                .body(ProxyBody::empty())
                .unwrap());
        }
        if req.method() == Method::GET && (path == "/healthz" || path == "/readyz") {
            return Ok(health_response());
        }

        Ok(self.dispatch(req, None).await)
    }

    /// Called by the control plane after authenticating the console session.
    pub async fn handle_playground(
        &self,
        mut req: Request<Incoming>,
        policy: AccessPolicy,
    ) -> Response<ProxyBody> {
        let target = if req.method() == Method::GET {
            "/v1/models"
        } else {
            "/v1/chat/completions"
        };
        *req.uri_mut() = Uri::from_static(target);
        req.headers_mut().clear();
        req.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        self.dispatch(req, Some(policy)).await
    }

    async fn dispatch(
        &self,
        req: Request<Incoming>,
        policy: Option<AccessPolicy>,
    ) -> Response<ProxyBody> {
        let req_id = RequestId::next();
        let started_at = Instant::now();

        let ingress = detect_ingress_protocol(req.uri().path());
        let mut telemetry = RequestTelemetry {
            req_id,
            started_at,
            lifetime: None,
        };
        match self.forward(req, &mut telemetry, policy).await {
            Ok(resp) => resp,
            Err(err) => {
                if let (Some(tx), Some(lifetime)) = (&self.tap_tx, telemetry.lifetime) {
                    let _ = tx
                        .send(TapEvent::ResponseEnd {
                            req_id,
                            lifetime: Some(lifetime),
                            status: err.status_code(),
                            is_stream: false,
                            stream_failure: None,
                            total_bytes: 0,
                            ttft_ms: None,
                            duration_ms: started_at.elapsed().as_millis() as u64,
                            await_client_end: false,
                        })
                        .await;
                }
                error_response(&err, req_id, ingress)
            }
        }
    }

    async fn forward(
        &self,
        req: Request<Incoming>,
        telemetry: &mut RequestTelemetry,
        session_policy: Option<AccessPolicy>,
    ) -> Result<Response<ProxyBody>, GatewayError> {
        let is_playground = session_policy.is_some();
        let active_policy = if is_playground {
            session_policy
        } else {
            let keys = self.client_keys.load();
            if keys.is_empty() {
                None
            } else {
                Some(resolve_client_policy(&keys, req.headers()).ok_or_else(|| {
                    GatewayError::Unauthorized(
                        "missing, invalid, or disabled gateway API key".into(),
                    )
                })?)
            }
        };

        // OpenAI-compatible model discovery endpoint filtered by the active token policy.
        if req.method() == Method::GET && req.uri().path() == "/v1/models" {
            let models: Vec<String> = self
                .router
                .list_models()
                .into_iter()
                .filter(|m| {
                    if let Some(pol) = &active_policy {
                        pol.allows_model(Some(m)) && self.router.has_accessible_node(m, Some(pol))
                    } else {
                        self.router.has_accessible_node(m, None)
                    }
                })
                .collect();
            return Ok(models_list_response(&models));
        }

        let (parts, incoming_body) = req.into_parts();
        let path_and_query = parts
            .uri
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or("/");

        let header_model = parts
            .headers
            .get(&HEADER_X_TTT_MODEL)
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);

        // 2. Decide between pure streaming zero-copy fast path vs lightweight JSON model scan.
        let ingress_proto = detect_ingress_protocol(parts.uri.path());
        let gemini = gemini_model(parts.uri.path());
        let can_pure_stream = !is_playground
            && !active_policy
                .as_ref()
                .is_some_and(|p| p.allowed_models.is_some())
            && ((ingress_proto == Some(ProtocolFamily::OpenAi) && self.router.can_stream_chat())
                || (ingress_proto.is_none()
                    && (!self.router.needs_body_inspection()
                        || matches!(
                            parts.method,
                            Method::GET | Method::HEAD | Method::DELETE | Method::OPTIONS
                        )
                        || !parts
                            .headers
                            .get(header::CONTENT_TYPE)
                            .and_then(|h| h.to_str().ok())
                            .is_some_and(|v| v.contains("json")))));

        if can_pure_stream {
            return self
                .forward_pure_stream(
                    parts.method,
                    &parts.headers,
                    path_and_query,
                    ingress_proto,
                    header_model.as_deref(),
                    active_policy.as_ref(),
                    incoming_body,
                    telemetry,
                )
                .await;
        }

        // 3. Lightweight inspect path: buffer bounded body once, scan `"model"` with memchr2
        //    (no full JSON DOM deserialization), enable zero-copy slice rewrite + pre-first-byte retry.
        let limited = Limited::new(incoming_body, self.max_inspect_body_bytes);
        let raw_body = limited
            .collect()
            .await
            .map_err(|e| {
                if e.downcast_ref::<http_body_util::LengthLimitError>()
                    .is_some()
                {
                    GatewayError::RequestTooLarge
                } else {
                    GatewayError::InvalidRequest(format!("failed to read request body: {e}"))
                }
            })?
            .to_bytes();
        let raw_body = if is_playground {
            let chat: PlaygroundChat = serde_json::from_slice(&raw_body).map_err(|err| {
                GatewayError::InvalidRequest(format!("invalid Playground request: {err}"))
            })?;
            let encoded = serde_json::to_vec(&chat).map_err(|err| {
                GatewayError::Internal(format!("failed to encode Playground request: {err}"))
            })?;
            Bytes::from(encoded)
        } else {
            raw_body
        };

        let model_span = find_model_span(&raw_body);
        let extracted_model = gemini.map(str::to_owned).or_else(|| {
            model_span
                .as_ref()
                .and_then(|s| s.as_str(&raw_body))
                .map(ToOwned::to_owned)
                .or(header_model)
        });

        if let Some(pol) = &active_policy
            && !pol.allows_model(extracted_model.as_deref())
        {
            return Err(GatewayError::Forbidden(format!(
                "API key is not permitted to access model '{}'",
                extracted_model.as_deref().unwrap_or("<unspecified>")
            )));
        }

        self.forward_buffered_with_retry(
            parts.method,
            &parts.headers,
            path_and_query,
            ingress_proto,
            extracted_model.as_deref(),
            active_policy.as_ref(),
            raw_body,
            model_span,
            telemetry,
        )
        .await
    }

    /// Pure zero-copy streaming path: forwards `hyper::body::Incoming` directly to upstream
    /// without buffering or parsing the request payload.
    #[allow(clippy::too_many_arguments)]
    async fn forward_pure_stream(
        &self,
        method: Method,
        incoming_headers: &HeaderMap,
        path_and_query: &str,
        ingress_proto: Option<ProtocolFamily>,
        model: Option<&str>,
        policy: Option<&AccessPolicy>,
        body: Incoming,
        telemetry: &mut RequestTelemetry,
    ) -> Result<Response<ProxyBody>, GatewayError> {
        let req_id = telemetry.req_id;
        let affinity = if self.router.needs_affinity_extraction(model, policy) {
            self.affinity_extractor.extract_headers_only(
                incoming_headers,
                policy.and_then(|p| p.owner_user_id),
                model,
            )
        } else {
            None
        };
        let affinity_hash = affinity.as_ref().map(|a| a.hash);
        let affinity_source = affinity.as_ref().map(|a| a.source.as_str());

        let mut plan = self
            .router
            .plan_route(model, ingress_proto, policy, affinity_hash);
        if let Some(preferred) = preferred_upstream(incoming_headers) {
            self.router
                .prefer_upstream(&mut plan, preferred, ingress_proto);
        }
        if plan.blocked_by_policy {
            return Err(GatewayError::Forbidden(format!(
                "API key is not permitted to access any upstream for model '{}'",
                model.unwrap_or("<default>")
            )));
        }
        let node = plan
            .candidates
            .first()
            .ok_or_else(|| GatewayError::NoRoute(model.unwrap_or("<default>").to_string()))?;

        let (target_proto, endpoint) = node.resolve_endpoint(ingress_proto);
        self.emit_start(
            telemetry,
            policy.and_then(|p| p.owner_user_id),
            node,
            model,
            &method,
            path_and_query,
            None,
            ingress_proto,
            Some(target_proto),
            incoming_headers,
        )
        .await;

        let (cred_handle, upstream_req) = self.build_upstream_request(
            node,
            target_proto,
            endpoint,
            method,
            incoming_headers,
            path_and_query,
            ProxyBody::incoming(body),
            None,
            affinity.as_ref(),
            req_id,
        )?;

        let (upstream_resp, upload_timing) = match self
            .send_upstream_request(node, upstream_req, Some(req_id))
            .await
        {
            Ok(result) => result,
            Err(err) => {
                node.record_transient_failure(
                    self.router.routing_config().failure_cooldown_base_secs,
                );
                return Err(err);
            }
        };

        let status = upstream_resp.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let cooldown =
                parse_retry_after(upstream_resp.headers()).unwrap_or(node.default_cooldown_secs);
            if node.auth.on_rate_limited(cred_handle, cooldown) {
                node.mark_cooldown(cooldown);
            }
        } else if is_retryable_status(status) {
            node.record_transient_failure(self.router.routing_config().failure_cooldown_base_secs);
        } else {
            node.record_success();
        }

        Ok(self
            .wrap_upstream_response(
                upstream_resp,
                node,
                affinity_source,
                path_and_query,
                telemetry,
                upload_timing,
                target_proto,
            )
            .await)
    }

    /// Buffered lightweight-inspect path with zero-copy model rewriting, cross-protocol
    /// translation when `ingress_proto != node.protocol`, and pre-first-byte retry.
    #[allow(clippy::too_many_arguments)]
    async fn forward_buffered_with_retry(
        &self,
        method: Method,
        incoming_headers: &HeaderMap,
        path_and_query: &str,
        ingress_proto: Option<ProtocolFamily>,
        model: Option<&str>,
        policy: Option<&AccessPolicy>,
        raw_body: Bytes,
        model_span: Option<ModelSpan>,
        telemetry: &mut RequestTelemetry,
    ) -> Result<Response<ProxyBody>, GatewayError> {
        let req_id = telemetry.req_id;
        let affinity: Option<AffinityContext> =
            if self.router.needs_affinity_extraction(model, policy) {
                self.affinity_extractor.extract(
                    incoming_headers,
                    &raw_body,
                    ingress_proto,
                    policy.and_then(|p| p.owner_user_id),
                    model,
                )
            } else {
                None
            };
        let affinity_hash = affinity.as_ref().map(|a| a.hash);
        let affinity_source = affinity.as_ref().map(|a| a.source.as_str());

        let mut plan = self
            .router
            .plan_route(model, ingress_proto, policy, affinity_hash);
        let is_count =
            is_anthropic_count_tokens(path_and_query.split('?').next().unwrap_or_default());
        if is_count {
            plan.candidates
                .retain(|node| node.supports_protocol(ProtocolFamily::Anthropic));
        }
        let preferred_applied = preferred_upstream(incoming_headers)
            .is_some_and(|preferred| self.router.prefer_upstream(&mut plan, preferred, None));
        if plan.blocked_by_policy {
            return Err(GatewayError::Forbidden(format!(
                "API key is not permitted to access any upstream for model '{}'",
                model.unwrap_or("<default>")
            )));
        }
        if plan.candidates.is_empty() {
            if is_count {
                return Err(GatewayError::NotImplemented(
                    "Token counting is unavailable for this model".into(),
                ));
            }
            return Err(GatewayError::NoRoute(
                model.unwrap_or("<default>").to_string(),
            ));
        }

        let candidates = &plan.candidates;
        let max_attempts = plan.max_attempts();

        let mut last_err: Option<GatewayError> = None;

        for (attempt, node) in candidates.iter().take(max_attempts).enumerate() {
            let has_more_attempts = attempt + 1 < max_attempts;

            // Resolve best endpoint on this node: zero-copy native protocol if supported,
            // otherwise fall back to node's primary protocol with translation.
            let (target_proto, endpoint) = node.resolve_endpoint(ingress_proto);
            let cross_proto = ingress_proto.filter(|&in_p| needs_translation(in_p, target_proto));
            self.emit_start(
                telemetry,
                policy.and_then(|p| p.owner_user_id),
                node,
                model,
                &method,
                path_and_query,
                None,
                ingress_proto,
                Some(target_proto),
                incoming_headers,
            )
            .await;
            if !raw_body.is_empty()
                && let Some(tx) = &self.tap_tx
            {
                let _ = tx
                    .send(TapEvent::RequestChunk {
                        req_id,
                        data: raw_body.clone(),
                    })
                    .await;
            }
            let antigravity_session_hint = affinity
                .as_ref()
                .filter(|aff| {
                    target_proto == ProtocolFamily::Antigravity && aff.source != "prefix_hash"
                })
                .map(|aff| format!("{}:{:016x}", node.id, aff.hash));

            if node
                .auth
                .oauth_manager()
                .is_some_and(|mgr| mgr.current_state().reauthorization_required)
            {
                last_err = Some(GatewayError::OAuthReauthorizationRequired);
                continue;
            }
            let mut oauth_refreshed_on_node = false;

            loop {
                let antigravity_session = if cross_proto == Some(ProtocolFamily::OpenAi)
                    && target_proto == ProtocolFamily::Antigravity
                    && let Some(mgr) = node.auth.oauth_manager()
                {
                    let origin = format!("{}://{}", endpoint.base_scheme, endpoint.base_authority);
                    match mgr.antigravity_session(&origin).await {
                        Ok(session) => Some(session),
                        Err(err) => {
                            last_err = Some(err);
                            break;
                        }
                    }
                } else {
                    None
                };

                // Fast Path (same protocol): zero-copy slice rewrite or O(1) Bytes::clone.
                // Cross-Protocol Path (L1 framework): translate request + path + headers.
                let (
                    target_path,
                    body,
                    content_length_override,
                    proto_headers,
                    effective_model,
                    translated_is_stream,
                    upstream_body_for_tap,
                ) = if let Some(in_p) = cross_proto {
                    let mapped = model.and_then(|m| node.mapped_model(m));
                    let project = antigravity_session
                        .as_ref()
                        .and_then(|session| session.antigravity_project_id.as_deref());
                    let tr = if (in_p, target_proto)
                        == (ProtocolFamily::OpenAi, ProtocolFamily::Antigravity)
                    {
                        openai_to_antigravity_session_request(
                            &raw_body,
                            mapped,
                            project.unwrap_or_default(),
                            antigravity_session_hint.as_deref(),
                        )?
                    } else {
                        translate_request_with_session(
                            in_p,
                            target_proto,
                            &raw_body,
                            mapped,
                            affinity.as_ref().map(|a| a.session_id.as_str()),
                        )?
                    };
                    let len = tr.body.len() as u64;
                    let tap_body = self.tap_tx.is_some().then(|| tr.body.clone());
                    (
                        tr.target_path_and_query,
                        ProxyBody::full(tr.body),
                        Some(len),
                        tr.extra_headers,
                        tr.model,
                        tr.is_stream,
                        tap_body,
                    )
                } else {
                    let mapped_model = model.and_then(|m| node.mapped_model(m));
                    let native_path = if target_proto == ProtocolFamily::Gemini {
                        rewrite_gemini_path(path_and_query, mapped_model)?
                    } else {
                        path_and_query.to_string()
                    };
                    if let Some(cleaned) = strip_openai_cache_fields_if_present(
                        &raw_body,
                        mapped_model,
                        node.effective_cache_mode,
                    ) {
                        let len = cleaned.len() as u64;
                        let tap_body = self.tap_tx.is_some().then(|| cleaned.clone());
                        (
                            native_path,
                            ProxyBody::full(cleaned),
                            Some(len),
                            Vec::new(),
                            model.unwrap_or("").to_string(),
                            false,
                            tap_body,
                        )
                    } else {
                        let (body, cl, rewritten_for_tap) = build_rewritten_or_cloned_body(
                            &raw_body,
                            model_span.as_ref(),
                            model,
                            node,
                            self.tap_tx.is_some(),
                        );
                        (
                            native_path,
                            body,
                            cl,
                            Vec::new(),
                            model.unwrap_or("").to_string(),
                            false,
                            rewritten_for_tap,
                        )
                    }
                };

                if let Some(tx) = &self.tap_tx {
                    if target_path != path_and_query {
                        self.emit_start(
                            telemetry,
                            policy.and_then(|p| p.owner_user_id),
                            node,
                            model,
                            &method,
                            path_and_query,
                            Some(&target_path),
                            ingress_proto,
                            Some(target_proto),
                            incoming_headers,
                        )
                        .await;
                        if !raw_body.is_empty() {
                            let _ = tx
                                .send(TapEvent::RequestChunk {
                                    req_id,
                                    data: raw_body.clone(),
                                })
                                .await;
                        }
                    }
                    if let Some(up_body) = upstream_body_for_tap {
                        let _ = tx
                            .send(TapEvent::UpstreamRequestBody {
                                req_id,
                                data: up_body,
                            })
                            .await;
                    }
                }

                let (cred_handle, mut upstream_req) = self.build_upstream_request(
                    node,
                    target_proto,
                    endpoint,
                    method.clone(),
                    incoming_headers,
                    &target_path,
                    body,
                    content_length_override,
                    affinity.as_ref(),
                    req_id,
                )?;
                if let Some(session) = antigravity_session
                    && !matches!(cred_handle, CredentialHandle::OAuthGeneration(generation) if generation == session.generation)
                {
                    continue;
                }

                if cross_proto.is_some() {
                    // Request uncompressed payload so we can parse/translate JSON or SSE cleanly.
                    upstream_req.headers_mut().insert(
                        header::ACCEPT_ENCODING,
                        HeaderValue::from_static("identity"),
                    );
                    if translated_is_stream {
                        upstream_req.headers_mut().insert(
                            header::ACCEPT,
                            HeaderValue::from_static("text/event-stream"),
                        );
                    }
                }

                for (k, v) in proto_headers {
                    if let (Ok(hn), Ok(hv)) = (
                        HeaderName::from_bytes(k.as_bytes()),
                        HeaderValue::from_str(&v),
                    ) {
                        upstream_req.headers_mut().entry(hn).or_insert(hv);
                    }
                }

                match self.send_upstream_request(node, upstream_req, None).await {
                    Ok((resp, upload_timing)) => {
                        let status = resp.status();

                        // Native OAuth 401 Singleflight refresh + transparent in-place retry.
                        if status == StatusCode::UNAUTHORIZED
                            && !oauth_refreshed_on_node
                            && let CredentialHandle::OAuthGeneration(failed_gen) = cred_handle
                            && let Some(mgr) = node.auth.oauth_manager()
                            && mgr.can_refresh()
                        {
                            oauth_refreshed_on_node = true;
                            match mgr.refresh_via_http(failed_gen).await {
                                Ok(_) => {
                                    info!(
                                        %req_id,
                                        upstream = %node.name,
                                        "OAuth token refreshed after 401, retrying request transparently"
                                    );
                                    continue;
                                }
                                Err(err) => {
                                    warn!(
                                        %req_id,
                                        upstream = %node.name,
                                        error = %err,
                                        "OAuth Singleflight refresh after 401 failed"
                                    );
                                }
                            }
                        }

                        let upstream_disallows_retry = resp
                            .headers()
                            .get("x-should-retry")
                            .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"false"));
                        if status == StatusCode::TOO_MANY_REQUESTS {
                            let cooldown = parse_retry_after(resp.headers())
                                .unwrap_or(node.default_cooldown_secs);
                            if node.auth.on_rate_limited(cred_handle, cooldown) {
                                node.mark_cooldown(cooldown);
                            }
                            if has_more_attempts && !upstream_disallows_retry {
                                warn!(
                                    %req_id,
                                    upstream = %node.name,
                                    cooldown_secs = cooldown,
                                    "upstream rate-limited (429), retrying next candidate"
                                );
                                break;
                            }
                        } else if is_retryable_status(status) && !upstream_disallows_retry {
                            node.record_transient_failure(
                                self.router.routing_config().failure_cooldown_base_secs,
                            );
                            if has_more_attempts {
                                warn!(
                                    %req_id,
                                    upstream = %node.name,
                                    %status,
                                    "transient upstream status before first byte, retrying next candidate"
                                );
                                break;
                            }
                        } else if status != StatusCode::UNAUTHORIZED {
                            node.record_success();
                        }

                        if status.is_success()
                            && !preferred_applied
                            && let Some(aff) = affinity.as_ref()
                            && (plan.primary_hrw_node.as_deref() != Some(node.id.as_str())
                                || plan.sticky_hit)
                        {
                            self.router.record_failover_success(aff.hash, &node.id);
                        }

                        if let Some(in_p) = cross_proto
                            && status.is_success()
                        {
                            return self
                                .wrap_translated_response(
                                    resp,
                                    in_p,
                                    target_proto,
                                    &effective_model,
                                    node,
                                    affinity_source,
                                    translated_is_stream,
                                    telemetry,
                                    upload_timing,
                                )
                                .await;
                        }

                        let response = self
                            .wrap_upstream_response(
                                resp,
                                node,
                                affinity_source,
                                path_and_query,
                                telemetry,
                                upload_timing,
                                target_proto,
                            )
                            .await;
                        if cross_proto == Some(ProtocolFamily::Anthropic) && !status.is_success() {
                            return Ok(translate_anthropic_error(response, req_id).await);
                        }
                        return Ok(response);
                    }
                    Err(err) => {
                        node.record_transient_failure(
                            self.router.routing_config().failure_cooldown_base_secs,
                        );
                        warn!(
                            %req_id,
                            upstream = %node.name,
                            attempt = attempt + 1,
                            error = %err,
                            "upstream request failed before first byte"
                        );
                        last_err = Some(err);
                        break;
                    }
                }
            }
        }

        Err(last_err
            .unwrap_or_else(|| GatewayError::Internal("exhausted upstream candidates".into())))
    }

    #[allow(clippy::too_many_arguments)]
    fn build_upstream_request(
        &self,
        node: &UpstreamNode,
        target_proto: ProtocolFamily,
        endpoint: &ParsedEndpoint,
        method: Method,
        incoming_headers: &HeaderMap,
        path_and_query: &str,
        body: ProxyBody,
        content_length_override: Option<u64>,
        affinity: Option<&AffinityContext>,
        req_id: RequestId,
    ) -> Result<(ttt_auth::CredentialHandle, Request<ProxyBody>), GatewayError> {
        let target_uri = endpoint.build_target_uri(path_and_query)?;
        let mut builder = Request::builder().method(method).uri(target_uri);

        let headers = builder
            .headers_mut()
            .ok_or_else(|| GatewayError::Internal("failed to access request headers".into()))?;

        copy_filtered_request_headers(incoming_headers, headers);
        if target_proto == ProtocolFamily::Antigravity {
            headers.insert(
                header::USER_AGENT,
                HeaderValue::from_static(ANTIGRAVITY_USER_AGENT),
            );
        }

        // Outbound session header mapping & optional cleanup of heterogeneous agent headers.
        let out_session_header = node.resolve_outbound_session_header(target_proto);
        if node.strip_other_session_headers {
            let to_remove: Vec<HeaderName> = headers
                .keys()
                .filter(|k| {
                    self.affinity_extractor.is_session_header(k)
                        && Some(*k) != out_session_header.as_ref()
                })
                .cloned()
                .collect();
            for k in to_remove {
                headers.remove(&k);
            }
        }
        if let Some(target_hdr) = out_session_header
            && !headers.contains_key(&target_hdr)
        {
            if let Some(aff) = affinity
                && let Ok(hv) = HeaderValue::from_str(&aff.session_id)
            {
                headers.insert(target_hdr, hv);
            } else if node.effective_cache_mode == PromptCacheMode::OpenCode
                && let Ok(hv) = HeaderValue::from_str(&format!("ses_ttt-{req_id}"))
            {
                headers.insert(target_hdr, hv);
            }
        }

        // Update Content-Length if zero-copy model rewrite changed payload length.
        if let Some(len) = content_length_override {
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
        }

        // Inject global extra headers, then protocol-scoped headers, then upstream auth credential.
        for (k, v) in &node.extra_headers {
            if k.as_str() == "anthropic-beta"
                && let Ok(s) = v.to_str()
            {
                merge_comma_header(headers, k, s);
            } else {
                headers.insert(k.clone(), v.clone());
            }
        }
        if let Some(scoped) = node.protocol_headers.get(&target_proto) {
            for (k, v) in scoped {
                if k.as_str() == "anthropic-beta"
                    && let Ok(s) = v.to_str()
                {
                    merge_comma_header(headers, k, s);
                } else {
                    headers.insert(k.clone(), v.clone());
                }
            }
        }

        if target_proto == ProtocolFamily::Anthropic {
            headers
                .entry(HeaderName::from_static("anthropic-version"))
                .or_insert(HeaderValue::from_static("2023-06-01"));
        }

        if node
            .auth
            .oauth_manager()
            .is_some_and(|mgr| mgr.current_state().reauthorization_required)
        {
            return Err(GatewayError::OAuthReauthorizationRequired);
        }
        let (cred_handle, cred) = node.auth.acquire_with_affinity(affinity.map(|a| a.hash));
        headers.insert(cred.header_name, cred.header_value);

        debug!(
            upstream = %node.name,
            auth_mode = node.auth.mode_name(),
            "forwarding request to upstream"
        );

        let req = builder.body(body).map_err(|e| {
            GatewayError::Internal(format!("failed to build upstream request: {e}"))
        })?;
        Ok((cred_handle, req))
    }

    #[allow(clippy::too_many_arguments)]
    async fn wrap_upstream_response(
        &self,
        upstream_resp: Response<IdleBody<Incoming>>,
        node: &UpstreamNode,
        affinity_source: Option<&str>,
        path_and_query: &str,
        telemetry: &mut RequestTelemetry,
        upload_timing: Option<UploadTiming>,
        target_proto: ProtocolFamily,
    ) -> Response<ProxyBody> {
        let req_id = telemetry.req_id;
        let started_at = telemetry.started_at;
        let lifetime = telemetry.lifetime.clone();
        let (parts, body) = upstream_resp.into_parts();
        let status = parts.status;
        let is_sse = is_event_stream(&parts.headers);
        let path = path_and_query.split('?').next().unwrap_or_default();
        let is_stream = is_sse || (status.is_success() && path.ends_with(":streamGenerateContent"));
        let native_sse = if is_sse
            && status.is_success()
            && detect_ingress_protocol(path) == Some(target_proto)
            && parts
                .headers
                .get(header::CONTENT_ENCODING)
                .is_none_or(|encoding| encoding.as_bytes().eq_ignore_ascii_case(b"identity"))
        {
            NativeSse::new(target_proto)
        } else {
            None
        };

        let mut builder = Response::builder().status(status);
        if let Some(headers) = builder.headers_mut() {
            copy_filtered_response_headers(&parts.headers, headers);
            if native_sse.is_some() {
                // An incomplete response may need one extra SSE error event.
                headers.remove(header::CONTENT_LENGTH);
            }

            if let Ok(hv) = HeaderValue::from_str(&req_id.to_string()) {
                headers.insert(HEADER_X_TTT_REQUEST_ID.clone(), hv);
            }
            if let Ok(hv) = HeaderValue::from_str(&encode_header_value(&node.name)) {
                headers.insert(HEADER_X_TTT_UPSTREAM.clone(), hv);
            }
            if let Ok(hv) = HeaderValue::from_str(&encode_header_value(&node.id)) {
                headers.insert(HEADER_X_TTT_UPSTREAM_ID.clone(), hv);
            }
            if let Ok(hv) = HeaderValue::from_str(affinity_source.unwrap_or("none")) {
                headers.insert(HEADER_X_TTT_AFFINITY_SOURCE.clone(), hv);
            }

            // Ensure reverse proxies in front of TalkThatTalk do not buffer SSE chunks.
            if is_sse {
                headers.insert(
                    HEADER_X_ACCEL_BUFFERING.clone(),
                    HeaderValue::from_static("no"),
                );
                headers
                    .entry(header::CACHE_CONTROL)
                    .or_insert_with(|| HeaderValue::from_static("no-cache"));
            }

            if let Some(tx) = &self.tap_tx {
                let _ = tx
                    .send(TapEvent::ResponseHeaders {
                        req_id,
                        headers: sanitize_headers(headers),
                    })
                    .await;
            }
        }

        let tapped = ProxyBody::tap(
            body,
            req_id,
            lifetime,
            status,
            is_stream,
            started_at,
            upload_timing,
            self.tap_tx.clone(),
            native_sse,
        );
        builder
            .body(tapped)
            .unwrap_or_else(|_| Response::new(ProxyBody::empty()))
    }

    #[allow(clippy::too_many_arguments)]
    async fn wrap_translated_response(
        &self,
        upstream_resp: Response<IdleBody<Incoming>>,
        ingress_proto: ProtocolFamily,
        upstream_proto: ProtocolFamily,
        model: &str,
        node: &UpstreamNode,
        affinity_source: Option<&str>,
        client_wants_stream: bool,
        telemetry: &mut RequestTelemetry,
        upload_timing: Option<UploadTiming>,
    ) -> Result<Response<ProxyBody>, GatewayError> {
        let req_id = telemetry.req_id;
        let started_at = telemetry.started_at;
        let lifetime = telemetry.lifetime.clone();
        let (parts, body) = upstream_resp.into_parts();
        let status = parts.status;
        let explicit_json = parts
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json"));
        let is_sse = is_event_stream(&parts.headers) || (client_wants_stream && !explicit_json);
        let collect_completed_responses =
            is_sse && !client_wants_stream && upstream_proto == ProtocolFamily::OpenAiResponses;

        let mut builder = Response::builder().status(status);
        if let Some(headers) = builder.headers_mut() {
            copy_filtered_response_headers(&parts.headers, headers);
            // Translated body length & encoding differ from upstream.
            headers.remove(header::CONTENT_LENGTH);
            headers.remove(header::CONTENT_ENCODING);

            if let Ok(hv) = HeaderValue::from_str(&req_id.to_string()) {
                headers.insert(HEADER_X_TTT_REQUEST_ID.clone(), hv);
            }
            if let Ok(hv) = HeaderValue::from_str(&encode_header_value(&node.name)) {
                headers.insert(HEADER_X_TTT_UPSTREAM.clone(), hv);
            }
            if let Ok(hv) = HeaderValue::from_str(&encode_header_value(&node.id)) {
                headers.insert(HEADER_X_TTT_UPSTREAM_ID.clone(), hv);
            }
            if let Ok(hv) = HeaderValue::from_str(affinity_source.unwrap_or("none")) {
                headers.insert(HEADER_X_TTT_AFFINITY_SOURCE.clone(), hv);
            }

            if !collect_completed_responses && (is_sse || client_wants_stream) {
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream; charset=utf-8"),
                );
                headers.insert(
                    HEADER_X_ACCEL_BUFFERING.clone(),
                    HeaderValue::from_static("no"),
                );
                headers
                    .entry(header::CACHE_CONTROL)
                    .or_insert_with(|| HeaderValue::from_static("no-cache"));
            } else {
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
            }

            if let Some(tx) = &self.tap_tx {
                let _ = tx
                    .send(TapEvent::ResponseHeaders {
                        req_id,
                        headers: sanitize_headers(headers),
                    })
                    .await;
            }
        }

        if is_sse && !collect_completed_responses {
            let translator =
                create_sse_translator(ingress_proto, upstream_proto, model.to_string())?;
            let stream_body = ProxyBody::translated(
                body,
                translator,
                ingress_proto == ProtocolFamily::Anthropic,
                req_id,
                lifetime,
                status,
                started_at,
                upload_timing,
                self.tap_tx.clone(),
            );
            return Ok(builder
                .body(stream_body)
                .unwrap_or_else(|_| Response::new(ProxyBody::empty())));
        }

        // Translate a complete upstream JSON response before constructing the downstream body.
        let mut upload_timing = upload_timing;
        let mut ttft_ms = None;
        let upstream_bytes = body
            .map_frame(|frame| {
                if upload_timing.is_some() && frame.data_ref().is_some_and(|data| !data.is_empty())
                {
                    ttft_ms = upstream_ttft_ms(upload_timing.take().as_ref());
                }
                frame
            })
            .collect()
            .await
            .map_err(|e| {
                if e.kind() == std::io::ErrorKind::TimedOut {
                    GatewayError::UpstreamTimeout
                } else {
                    GatewayError::UpstreamConnect(format!("{}: {e}", node.name))
                }
            })?
            .to_bytes();

        if explicit_json || client_wants_stream {
            let payload: serde_json::Value =
                serde_json::from_slice(&upstream_bytes).map_err(|err| {
                    GatewayError::UpstreamConnect(format!(
                        "{}: invalid JSON response: {err}",
                        node.name
                    ))
                })?;
            if let Some(error) = payload
                .get("error")
                .filter(|error| error.is_object() || error.is_string())
            {
                let message = error
                    .get("message")
                    .and_then(serde_json::Value::as_str)
                    .or_else(|| error.as_str())
                    .unwrap_or("upstream returned an error response");
                return Err(GatewayError::UpstreamConnect(format!(
                    "{}: {message}",
                    node.name
                )));
            }
        }

        let translated =
            translate_response_json(ingress_proto, upstream_proto, &upstream_bytes, model)?;
        let translated = if client_wants_stream {
            json_response_to_sse(ingress_proto, &translated)?
        } else {
            translated
        };
        if let Some(tx) = &self.tap_tx {
            let elapsed = started_at.elapsed().as_millis() as u64;
            let _ = tx
                .send(TapEvent::ResponseChunk {
                    req_id,
                    data: upstream_bytes.clone(),
                })
                .await;
            let _ = tx
                .send(TapEvent::ClientResponseChunk {
                    req_id,
                    data: translated.clone(),
                })
                .await;
            let _ = tx
                .send(TapEvent::ResponseEnd {
                    req_id,
                    lifetime,
                    status,
                    is_stream: client_wants_stream,
                    stream_failure: None,
                    total_bytes: upstream_bytes.len() as u64,
                    ttft_ms,
                    duration_ms: elapsed,
                    await_client_end: false,
                })
                .await;
        }
        if let Some(headers) = builder.headers_mut() {
            headers.insert(
                header::CONTENT_LENGTH,
                HeaderValue::from(translated.len() as u64),
            );
        }

        Ok(builder
            .body(ProxyBody::full(translated))
            .unwrap_or_else(|_| Response::new(ProxyBody::empty())))
    }

    #[allow(clippy::too_many_arguments)]
    async fn emit_start(
        &self,
        telemetry: &mut RequestTelemetry,
        user_id: Option<i64>,
        upstream: &UpstreamNode,
        model: Option<&str>,
        method: &Method,
        path: &str,
        upstream_path: Option<&str>,
        ingress_protocol: Option<ProtocolFamily>,
        upstream_protocol: Option<ProtocolFamily>,
        incoming_headers: &HeaderMap,
    ) {
        if let Some(tx) = &self.tap_tx {
            let lifetime = telemetry
                .lifetime
                .get_or_insert_with(|| Arc::new(telemetry.started_at));
            let _ = tx
                .send(TapEvent::RequestStart {
                    req_id: telemetry.req_id,
                    lifetime: Arc::downgrade(lifetime),
                    user_id,
                    upstream: upstream.name.clone(),
                    upstream_id: upstream.id.clone(),
                    model: model.map(ToOwned::to_owned),
                    method: method.as_str().to_string(),
                    path: path.to_string(),
                    upstream_path: upstream_path.map(ToOwned::to_owned),
                    ingress_protocol,
                    upstream_protocol,
                    request_headers: sanitize_headers(incoming_headers),
                })
                .await;
        }
    }
}

fn compile_client_keys(keys: &[ClientKeyConfig]) -> HashMap<String, CompiledClientKey> {
    keys.iter()
        .map(|key| {
            (
                key.key.clone(),
                CompiledClientKey {
                    enabled: key.enabled,
                    policy: AccessPolicy::new(
                        key.owner_user_id,
                        key.restrict_upstreams
                            .then(|| key.allowed_upstreams.clone()),
                        key.restrict_models.then(|| key.allowed_models.clone()),
                    ),
                },
            )
        })
        .collect()
}

fn resolve_client_policy(
    allowed_keys: &HashMap<String, CompiledClientKey>,
    headers: &HeaderMap,
) -> Option<AccessPolicy> {
    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        let token = auth.strip_prefix("Bearer ").unwrap_or(auth).trim();
        if let Some(pol) = allowed_keys.get(token)
            && pol.enabled
        {
            return Some(pol.policy.clone());
        }
    }
    if let Some(key) = headers.get(&HEADER_X_API_KEY).and_then(|v| v.to_str().ok())
        && let Some(pol) = allowed_keys.get(key.trim())
        && pol.enabled
    {
        return Some(pol.policy.clone());
    }
    None
}

fn models_list_response(models: &[String]) -> Response<ProxyBody> {
    let data: Vec<serde_json::Value> = models
        .iter()
        .map(|id| {
            serde_json::json!({
                "id": id,
                "object": "model",
                "created": 0,
                "owned_by": "talkthattalk",
            })
        })
        .collect();
    let payload = serde_json::json!({
        "object": "list",
        "data": data,
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(ProxyBody::full(Bytes::from(payload.to_string())))
        .unwrap()
}

fn strip_openai_cache_fields_if_present(
    raw: &[u8],
    mapped_model: Option<&str>,
    cache_mode: PromptCacheMode,
) -> Option<Bytes> {
    let strip_key = match cache_mode {
        PromptCacheMode::StripOpenAiCacheFields => true,
        PromptCacheMode::VolcengineArk => false,
        _ => return None,
    };
    if memchr::memmem::find(raw, b"\"prompt_cache_retention\"").is_none()
        && (!strip_key || memchr::memmem::find(raw, b"\"prompt_cache_key\"").is_none())
    {
        return None;
    }
    let mut val: serde_json::Value = serde_json::from_slice(raw).ok()?;
    let obj = val.as_object_mut()?;
    let removed_key = strip_key && obj.remove("prompt_cache_key").is_some();
    let removed_ret = obj.remove("prompt_cache_retention").is_some();
    if !removed_key && !removed_ret {
        return None;
    }
    if let Some(m) = mapped_model {
        obj.insert(
            "model".to_string(),
            serde_json::Value::String(m.to_string()),
        );
    }
    serde_json::to_vec(&val).ok().map(Bytes::from)
}

fn build_rewritten_or_cloned_body(
    raw_body: &Bytes,
    model_span: Option<&ModelSpan>,
    model: Option<&str>,
    node: &UpstreamNode,
    capture_rewritten: bool,
) -> (ProxyBody, Option<u64>, Option<Bytes>) {
    if let (Some(span), Some(m)) = (model_span, model)
        && let Some(mapped) = node.mapped_model(m)
    {
        let seg = SegmentedBody::from_replacement(
            raw_body,
            span.value_range.start,
            span.value_range.end,
            Bytes::copy_from_slice(mapped.as_bytes()),
        );
        let len = seg.exact_len();
        let captured = capture_rewritten.then(|| seg.to_bytes());
        return (ProxyBody::segmented(seg), Some(len), captured);
    }
    // O(1) zero-copy Bytes::clone()
    (ProxyBody::full(raw_body.clone()), None, None)
}

fn sanitize_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(name, value)| {
            let key = name.as_str();
            let redacted = key.eq_ignore_ascii_case("authorization")
                || key.eq_ignore_ascii_case("proxy-authorization")
                || key.eq_ignore_ascii_case("x-api-key")
                || key.eq_ignore_ascii_case("api-key")
                || key.eq_ignore_ascii_case("x-goog-api-key")
                || key.eq_ignore_ascii_case("cookie")
                || key.eq_ignore_ascii_case("set-cookie")
                || key.eq_ignore_ascii_case("x-admin-key")
                || key.eq_ignore_ascii_case("x-admin-token");
            let val = if redacted {
                "[REDACTED]".to_string()
            } else {
                String::from_utf8_lossy(value.as_bytes()).into_owned()
            };
            (key.to_string(), val)
        })
        .collect()
}

fn gemini_model(path: &str) -> Option<&str> {
    let (_, tail) = path.rsplit_once("/models/")?;
    let (model, action) = tail.rsplit_once(':')?;
    (!model.is_empty() && matches!(action, "generateContent" | "streamGenerateContent"))
        .then_some(model)
}

fn rewrite_gemini_path(uri: &str, mapped: Option<&str>) -> Result<String, GatewayError> {
    let path = uri.split('?').next().unwrap_or_default();
    if let (Some(model), Some(mapped)) = (gemini_model(path), mapped) {
        if mapped.is_empty() || mapped.contains(['?', '#', ':', '/']) {
            return Err(GatewayError::InvalidRequest(
                "invalid Gemini model alias".into(),
            ));
        }
        let start = path.rfind("/models/").unwrap() + "/models/".len();
        return Ok(format!(
            "{}{}{}",
            &uri[..start],
            mapped,
            &uri[start + model.len()..]
        ));
    }
    Ok(uri.to_string())
}

fn preferred_upstream(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(&HEADER_X_TTT_PREFERRED_UPSTREAM)?;
    let name = std::str::from_utf8(value.as_bytes()).ok()?.trim();
    (!name.is_empty()).then_some(name)
}

fn copy_filtered_request_headers(src: &HeaderMap, dst: &mut HeaderMap) {
    let conn_tokens = collect_connection_headers(src);
    for (name, value) in src {
        if is_hop_by_hop(name)
            || *name == header::HOST
            || *name == header::AUTHORIZATION
            || *name == HEADER_X_API_KEY
            || *name == HEADER_X_TTT_MODEL
            || *name == HEADER_X_TTT_PREFERRED_UPSTREAM
            || *name == HEADER_X_TTT_SESSION_ID
            || conn_tokens.contains(name.as_str())
        {
            continue;
        }
        dst.append(name.clone(), value.clone());
    }
}

fn copy_filtered_response_headers(src: &HeaderMap, dst: &mut HeaderMap) {
    let conn_tokens = collect_connection_headers(src);
    for (name, value) in src {
        if is_hop_by_hop(name) || conn_tokens.contains(name.as_str()) {
            continue;
        }
        dst.append(name.clone(), value.clone());
    }
}

fn collect_connection_headers(headers: &HeaderMap) -> HashSet<String> {
    let mut set = HashSet::new();
    for val in headers.get_all(header::CONNECTION) {
        if let Ok(s) = val.to_str() {
            for token in s.split(',') {
                let t = token.trim().to_ascii_lowercase();
                if !t.is_empty() {
                    set.insert(t);
                }
            }
        }
    }
    set
}

#[inline]
fn is_hop_by_hop(name: &HeaderName) -> bool {
    matches!(
        *name,
        header::CONNECTION
            | header::PROXY_AUTHENTICATE
            | header::PROXY_AUTHORIZATION
            | header::TE
            | header::TRAILER
            | header::TRANSFER_ENCODING
            | header::UPGRADE
    ) || name.as_str().eq_ignore_ascii_case("keep-alive")
}

#[inline]
fn is_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.to_ascii_lowercase().contains("text/event-stream"))
        .unwrap_or(false)
}

#[inline]
fn is_retryable_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
    ) || status.as_u16() == 529
}

fn parse_retry_after(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

fn merge_comma_header(headers: &mut HeaderMap, name: &HeaderName, extra_csv: &str) {
    let mut tokens: Vec<String> = Vec::new();
    for val in headers.get_all(name) {
        if let Ok(s) = val.to_str() {
            for part in s.split(',') {
                let t = part.trim();
                if !t.is_empty() && !tokens.iter().any(|x| x.eq_ignore_ascii_case(t)) {
                    tokens.push(t.to_string());
                }
            }
        }
    }
    for part in extra_csv.split(',') {
        let t = part.trim();
        if !t.is_empty() && !tokens.iter().any(|x| x.eq_ignore_ascii_case(t)) {
            tokens.push(t.to_string());
        }
    }
    if let Ok(hv) = HeaderValue::from_str(&tokens.join(",")) {
        headers.insert(name.clone(), hv);
    }
}

fn encode_header_value(s: &str) -> String {
    if s.is_ascii() {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() * 3);
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b' ') {
            out.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

fn health_response() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(ProxyBody::full(Bytes::from_static(
            br#"{"status":"ok","service":"TalkThatTalk"}"#,
        )))
        .unwrap()
}

fn error_response(
    err: &GatewayError,
    req_id: RequestId,
    ingress: Option<ProtocolFamily>,
) -> Response<ProxyBody> {
    let mut builder = Response::builder()
        .status(err.status_code())
        .header(header::CONTENT_TYPE, "application/json");
    if let Ok(hv) = HeaderValue::from_str(&req_id.to_string()) {
        builder = builder.header(HEADER_X_TTT_REQUEST_ID.clone(), hv);
    }
    let body = if ingress == Some(ProtocolFamily::Anthropic) {
        anthropic_error_body(err.status_code(), &err.to_string(), req_id)
    } else {
        err.to_json_bytes()
    };
    builder.body(ProxyBody::full(body)).unwrap()
}

async fn translate_anthropic_error(
    response: Response<ProxyBody>,
    req_id: RequestId,
) -> Response<ProxyBody> {
    let (mut parts, body) = response.into_parts();
    let message = match Limited::new(body, 1024 * 1024).collect().await {
        Ok(body) => serde_json::from_slice::<serde_json::Value>(&body.to_bytes())
            .ok()
            .and_then(|json| {
                json.pointer("/error/message")
                    .or_else(|| json.get("error"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
            }),
        Err(_) => None,
    }
    .unwrap_or_else(|| format!("Upstream returned HTTP {}", parts.status));
    parts.headers.remove(header::CONTENT_LENGTH);
    parts.headers.remove(header::CONTENT_ENCODING);
    parts.headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let body = anthropic_error_body(parts.status, &message, req_id);
    Response::from_parts(parts, ProxyBody::full(body))
}

fn anthropic_error_body(status: StatusCode, message: &str, req_id: RequestId) -> Bytes {
    let kind = match status.as_u16() {
        400 | 422 | 501 => "invalid_request_error",
        401 => "authentication_error",
        403 => "permission_error",
        404 => "not_found_error",
        413 => "request_too_large",
        429 => "rate_limit_error",
        529 => "overloaded_error",
        _ => "api_error",
    };
    Bytes::from(serde_json::json!({
        "type": "error", "error": {"type": kind, "message": message}, "request_id": req_id.to_string(),
    }).to_string())
}
