import { useEffect, useMemo, useState } from "react";
import { gatewayApi } from "../api/client";
import type { BodyEncoding, RequestPayloadRecord } from "../types/gateway";

function formatBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MB`;
}

function tryPrettyJson(raw: string, encoding: BodyEncoding): string {
  if (encoding !== "utf8" || !raw.trim()) return raw;
  try {
    return JSON.stringify(JSON.parse(raw), null, 2);
  } catch {
    return raw;
  }
}

function extractSsePreview(raw: string): string | null {
  const parts: string[] = [];
  const reasoning: string[] = [];
  for (const line of raw.split("\n")) {
    const trimmed = line.trim();
    if (!trimmed.startsWith("data:")) continue;
    const data = trimmed.slice(5).trim();
    if (!data || data === "[DONE]") continue;
    try {
      const obj = JSON.parse(data) as Record<string, unknown>;
      // OpenAI Chat Completions delta
      const choices = obj.choices as Array<Record<string, unknown>> | undefined;
      if (Array.isArray(choices) && choices.length > 0) {
        const delta = choices[0]?.delta as Record<string, unknown> | undefined;
        if (typeof delta?.reasoning_content === "string") reasoning.push(delta.reasoning_content);
        if (typeof delta?.content === "string") parts.push(delta.content);
        continue;
      }
      // OpenAI Responses API delta
      if (obj.type === "response.output_text.delta" && typeof obj.delta === "string") {
        parts.push(obj.delta);
        continue;
      }
      // Anthropic Messages API delta
      if (obj.type === "content_block_delta") {
        const delta = obj.delta as Record<string, unknown> | undefined;
        if (delta?.type === "thinking_delta" && typeof delta.thinking === "string") {
          reasoning.push(delta.thinking);
        } else if (delta?.type === "text_delta" && typeof delta.text === "string") {
          parts.push(delta.text);
        }
        continue;
      }
      // Gemini / Antigravity candidates
      const candidates =
        (obj.candidates as Array<Record<string, unknown>> | undefined) ??
        ((obj.response as Record<string, unknown> | undefined)?.candidates as
          | Array<Record<string, unknown>>
          | undefined);
      if (Array.isArray(candidates) && candidates.length > 0) {
        const content = candidates[0]?.content as Record<string, unknown> | undefined;
        const cParts = content?.parts as Array<Record<string, unknown>> | undefined;
        if (Array.isArray(cParts)) {
          for (const p of cParts) {
            if (typeof p.text === "string") {
              if (p.thought) reasoning.push(p.text);
              else parts.push(p.text);
            }
          }
        }
      }
    } catch {
      // ignore non-JSON data lines
    }
  }
  if (parts.length === 0 && reasoning.length === 0) return null;
  if (reasoning.length > 0 && parts.length > 0) {
    return `[思考过程]\n${reasoning.join("")}\n\n[最终输出]\n${parts.join("")}`;
  }
  return reasoning.length > 0 ? reasoning.join("") : parts.join("");
}

function HeadersSection({ headers }: { headers: [string, string][] }) {
  const [open, setOpen] = useState(false);
  if (headers.length === 0) return null;
  return (
    <div style={{ marginBottom: 12 }}>
      <button
        type="button"
        className="btn btn-ghost btn-sm"
        onClick={() => setOpen((v) => !v)}
        style={{ padding: "4px 8px" }}
      >
        {open ? "▾" : "▸"} Headers ({headers.length})
      </button>
      {open && (
        <pre
          className="code-block"
          style={{
            marginTop: 6,
            padding: 10,
            maxHeight: 200,
            overflow: "auto",
            fontSize: 12,
            borderRadius: 6,
          }}
        >
          {headers.map(([k, v]) => `${k}: ${v}`).join("\n")}
        </pre>
      )}
    </div>
  );
}

function BodyViewer({
  title,
  raw,
  encoding,
  bytes,
  isStream,
}: {
  title: string;
  raw: string;
  encoding: BodyEncoding;
  bytes?: number;
  isStream?: boolean;
}) {
  const [mode, setMode] = useState<"pretty" | "raw" | "sse">("pretty");
  const [copied, setCopied] = useState(false);

  const ssePreview = useMemo(
    () => (isStream && encoding === "utf8" ? extractSsePreview(raw) : null),
    [isStream, encoding, raw]
  );

  const displayText = useMemo(() => {
    if (mode === "sse" && ssePreview != null) return ssePreview;
    if (mode === "pretty") return tryPrettyJson(raw, encoding);
    return raw;
  }, [mode, raw, encoding, ssePreview]);

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(displayText);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1500);
    } catch {
      // ignore clipboard errors
    }
  };

  return (
    <div style={{ marginBottom: 16 }}>
      <div
        style={{
          display: "flex",
          alignItems: "center",
          gap: 8,
          marginBottom: 8,
          flexWrap: "wrap",
        }}
      >
        <strong style={{ fontSize: 13 }}>{title}</strong>
        {bytes != null && <span className="muted tabular">{formatBytes(bytes)}</span>}
        {encoding === "base64" && <span className="chip chip-warn">Base64 二进制</span>}
        <div style={{ marginLeft: "auto", display: "flex", gap: 6 }}>
          {ssePreview != null && (
            <button
              type="button"
              className={`btn btn-sm ${mode === "sse" ? "btn-primary" : "btn-ghost"}`}
              onClick={() => setMode("sse")}
            >
              聚合预览
            </button>
          )}
          <button
            type="button"
            className={`btn btn-sm ${mode === "pretty" ? "btn-primary" : "btn-ghost"}`}
            onClick={() => setMode("pretty")}
          >
            格式化
          </button>
          <button
            type="button"
            className={`btn btn-sm ${mode === "raw" ? "btn-primary" : "btn-ghost"}`}
            onClick={() => setMode("raw")}
          >
            原始
          </button>
          <button type="button" className="btn btn-ghost btn-sm" onClick={() => void handleCopy()}>
            {copied ? "已复制" : "复制"}
          </button>
        </div>
      </div>
      <pre
        className="code-block"
        style={{
          padding: 12,
          maxHeight: 420,
          overflow: "auto",
          fontSize: 12,
          lineHeight: 1.5,
          whiteSpace: "pre-wrap",
          wordBreak: "break-word",
          borderRadius: 6,
          margin: 0,
        }}
      >
        {displayText || <span className="muted">（空）</span>}
      </pre>
    </div>
  );
}

export function PayloadModal({
  reqId,
  onClose,
}: {
  reqId: string;
  onClose: () => void;
}) {
  const [record, setRecord] = useState<RequestPayloadRecord | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [tab, setTab] = useState<"request" | "response" | "upstream">("request");

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setError(null);
    gatewayApi
      .getLogPayload(reqId, controller.signal)
      .then((data) => {
        if (!controller.signal.aborted) {
          setRecord(data);
          setLoading(false);
        }
      })
      .catch((e) => {
        if (!controller.signal.aborted) {
          setError((e as Error).message);
          setLoading(false);
        }
      });
    return () => controller.abort();
  }, [reqId]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") onClose();
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [onClose]);

  const hasUpstreamDiff = Boolean(
    record?.upstream_request_body != null || record?.upstream_response_body != null
  );

  const handleDownload = () => {
    if (!record) return;
    const blob = new Blob([JSON.stringify(record, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `${record.req_id}.json`;
    a.click();
    URL.revokeObjectURL(url);
  };

  return (
    <div
      className="modal-backdrop"
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div
        className="modal"
        style={{ maxWidth: 960, width: "92vw", maxHeight: "90vh", display: "flex", flexDirection: "column" }}
        role="dialog"
        aria-modal="true"
        aria-labelledby="payload-modal-title"
      >
        <div className="modal-header">
          <div>
            <h2 className="modal-title" id="payload-modal-title">
              请求响应报文 · <span className="mono">{reqId}</span>
            </h2>
            {record && (
              <div className="muted" style={{ fontSize: 12, marginTop: 4, display: "flex", gap: 12, flexWrap: "wrap" }}>
                <span>{new Date(record.timestamp_secs * 1000).toLocaleString()}</span>
                <span className="mono">{record.method} {record.path}</span>
                <span>模型: {record.model ?? "—"}</span>
                <span>渠道: {record.upstream}</span>
                {record.ingress_protocol && record.upstream_protocol && (
                  <span>
                    协议: {record.ingress_protocol}
                    {record.ingress_protocol !== record.upstream_protocol
                      ? ` → ${record.upstream_protocol}`
                      : ""}
                  </span>
                )}
                <span>HTTP {record.status}</span>
                <span>
                  Tokens: {record.input_tokens} / {record.output_tokens} / {record.total_tokens}
                </span>
              </div>
            )}
          </div>
          <button type="button" className="btn btn-ghost btn-sm" onClick={onClose}>
            关闭
          </button>
        </div>

        <div className="modal-body" style={{ overflow: "auto", flex: 1 }}>
          {loading && <div className="muted" style={{ padding: 24, textAlign: "center" }}>正在加载报文…</div>}
          {error && <div className="error-banner">{error}</div>}
          {record && !loading && (
            <>
              <div style={{ display: "flex", gap: 8, marginBottom: 14, borderBottom: "1px solid var(--border)", paddingBottom: 10 }}>
                <button
                  type="button"
                  className={`btn btn-sm ${tab === "request" ? "btn-primary" : "btn-ghost"}`}
                  onClick={() => setTab("request")}
                >
                  客户端请求 ({formatBytes(record.request_body_bytes)})
                </button>
                <button
                  type="button"
                  className={`btn btn-sm ${tab === "response" ? "btn-primary" : "btn-ghost"}`}
                  onClick={() => setTab("response")}
                >
                  客户端响应 ({formatBytes(record.response_body_bytes)})
                </button>
                {hasUpstreamDiff && (
                  <button
                    type="button"
                    className={`btn btn-sm ${tab === "upstream" ? "btn-primary" : "btn-ghost"}`}
                    onClick={() => setTab("upstream")}
                  >
                    上游转发报文
                  </button>
                )}
              </div>

              {tab === "request" && (
                <>
                  <HeadersSection headers={record.request_headers} />
                  <BodyViewer
                    title="Request Body"
                    raw={record.request_body}
                    encoding={record.request_body_encoding}
                    bytes={record.request_body_bytes}
                  />
                </>
              )}

              {tab === "response" && (
                <>
                  <HeadersSection headers={record.response_headers} />
                  <BodyViewer
                    title="Response Body"
                    raw={record.response_body}
                    encoding={record.response_body_encoding}
                    bytes={record.response_body_bytes}
                    isStream={record.is_stream}
                  />
                </>
              )}

              {tab === "upstream" && hasUpstreamDiff && (
                <>
                  {record.upstream_path && (
                    <div className="muted mono" style={{ marginBottom: 10, fontSize: 12 }}>
                      上游路径: {record.upstream_path}
                    </div>
                  )}
                  {record.upstream_request_body != null && (
                    <BodyViewer
                      title="Upstream Request Body (转发给上游)"
                      raw={record.upstream_request_body}
                      encoding={record.upstream_request_body_encoding ?? "utf8"}
                    />
                  )}
                  {record.upstream_response_body != null && (
                    <BodyViewer
                      title="Upstream Response Body (上游原始返回)"
                      raw={record.upstream_response_body}
                      encoding={record.upstream_response_body_encoding ?? "utf8"}
                      isStream={record.is_stream}
                    />
                  )}
                </>
              )}
            </>
          )}
        </div>

        <div className="modal-footer">
          {record && (
            <button type="button" className="btn btn-ghost" onClick={handleDownload}>
              下载完整 JSON
            </button>
          )}
          <button type="button" className="btn btn-primary" onClick={onClose}>
            完成
          </button>
        </div>
      </div>
    </div>
  );
}
