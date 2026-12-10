import { useEffect, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { gatewayApi } from "../api/client";
import { IconRefresh } from "../components/Icons";
import { ModalityList, ModelLimit, ModelPrice, ModelSource, PROTOCOL_LABELS } from "../components/ModelMetadata";
import type { ModelRoutePreview, ProtocolFamily, RouteCandidate } from "../types/gateway";

function CandidateStatus({ candidate }: { candidate: RouteCandidate }) {
  return (
    <div className="tag-list">
      {candidate.cooling_down && <span className="chip chip-warn">冷却中</span>}
      {candidate.quota_degraded && <span className="chip chip-warn">额度降级</span>}
      {candidate.reauthorization_required && <span className="chip chip-err">需重新授权</span>}
      {!(candidate.cooling_down || candidate.quota_degraded || candidate.reauthorization_required) && (
        <span className="chip chip-ok">可路由</span>
      )}
    </div>
  );
}

export function ModelRoutePage() {
  const [params, setParams] = useSearchParams();
  const model = params.get("model") ?? "";
  const requestedProtocol = (params.get("protocol") ?? undefined) as ProtocolFamily | undefined;
  const [preview, setPreview] = useState<ModelRoutePreview | null>(null);
  const [revision, setRevision] = useState(0);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!model) return;
    const controller = new AbortController();
    setLoading(true);
    setError(null);
    gatewayApi.previewModelRoute(model, requestedProtocol, controller.signal).then((data) => {
      if (!controller.signal.aborted) setPreview(data);
    }).catch((err: Error) => {
      if (!controller.signal.aborted) setError(err.message);
    }).finally(() => {
      if (!controller.signal.aborted) setLoading(false);
    });
    return () => controller.abort();
  }, [model, requestedProtocol, revision]);

  const protocols = preview?.available_protocols ?? [];
  const activeProtocol = requestedProtocol ?? preview?.protocol;

  return (
    <section className="model-page">
      <Link to="/models" className="model-back">← 返回模型</Link>
      <div className="page-header">
        <div>
          <h1 className="page-title">路由预览</h1>
          {model && <p className="mono model-page-note model-route-id">{model}</p>}
        </div>
        <button className="btn btn-ghost" disabled={!model || loading} onClick={() => setRevision((value) => value + 1)}>
          <IconRefresh width={14} height={14} /> 刷新预览
        </button>
      </div>
      {!model && <div className="card muted">请选择要预览的模型。</div>}
      {error && <div className="error-banner" role="alert">{error}</div>}
      {model && <>
        <div className="toolbar model-toolbar">
          <label className="muted" htmlFor="route-protocol">入口协议</label>
          <select id="route-protocol" className="select" value={activeProtocol ?? ""} disabled={!protocols.length || loading}
            onChange={(event) => setParams({ model, protocol: event.target.value })}>
            <option value="" disabled>{loading ? "读取中…" : "暂无可用协议"}</option>
            {activeProtocol && !protocols.includes(activeProtocol) && Object.hasOwn(PROTOCOL_LABELS, activeProtocol) && (
              <option value={activeProtocol}>{PROTOCOL_LABELS[activeProtocol]}</option>
            )}
            {protocols.map((protocol) => <option key={protocol} value={protocol}>{PROTOCOL_LABELS[protocol]}</option>)}
          </select>
          <span className="muted model-count" role="status">
            {loading ? "正在计算…" : preview && !error ? `${preview.candidates.length} 个候选 · 最多尝试 ${preview.max_attempts} 个渠道` : ""}
          </span>
        </div>
        <div className="card card-flush" aria-busy={loading}>
          <div className="table-wrap">
            <table className="table model-route-table">
              <thead><tr>
                <th scope="col">顺序</th><th scope="col">渠道 / 上游模型</th><th scope="col">转发协议</th><th scope="col">状态</th>
                <th scope="col">权重</th><th scope="col">上下文 / 输出</th><th scope="col">输入 / 输出模态</th><th scope="col">输入 / 输出价格</th>
              </tr></thead>
              <tbody>
                {!loading && !error && preview?.candidates.map((candidate, index) => (
                  <tr key={candidate.id}>
                    <td className="mono">{index + 1}</td>
                    <td>
                      <strong>{candidate.name}</strong>
                      <div className="mono muted model-id">{candidate.target_model}</div>
                      {candidate.metadata && <ModelSource metadata={candidate.metadata} />}
                    </td>
                    <td>
                      <div>{PROTOCOL_LABELS[candidate.protocol]}</div>
                      <div className="tag-list model-route-labels">
                        <span className={`chip ${candidate.native ? "chip-blue" : ""}`}>{candidate.native ? "原生" : "协议转换"}</span>
                        <span className="chip">{candidate.wildcard ? "通配" : "精确"}</span>
                      </div>
                    </td>
                    <td><CandidateStatus candidate={candidate} /></td>
                    <td className="mono">{candidate.weight}</td>
                    <td>
                      <div className="model-pair"><span className="muted">上</span><ModelLimit channels={[candidate]} field="context" /></div>
                      {candidate.metadata?.limit?.output != null && (
                        <div className="model-pair"><span className="muted">出</span><ModelLimit channels={[candidate]} field="output" /></div>
                      )}
                    </td>
                    <td>
                      <div className="model-pair"><span className="muted">入</span><ModalityList values={candidate.metadata?.modalities.input ?? []} /></div>
                      <div className="model-pair"><span className="muted">出</span><ModalityList values={candidate.metadata?.modalities.output ?? []} /></div>
                    </td>
                    <td>
                      <div className="model-pair"><span className="muted">入</span><ModelPrice channels={[candidate]} field="input" /></div>
                      <div className="model-pair"><span className="muted">出</span><ModelPrice channels={[candidate]} field="output" /></div>
                      {candidate.metadata?.price?.cache_read != null && (
                        <div className="model-pair"><span className="muted">缓存读</span><ModelPrice channels={[candidate]} field="cache_read" /></div>
                      )}
                      {candidate.metadata?.price?.cache_write != null && (
                        <div className="model-pair"><span className="muted">缓存写</span><ModelPrice channels={[candidate]} field="cache_write" /></div>
                      )}
                    </td>
                  </tr>
                ))}
                {(loading || error || !preview?.candidates.length) && <tr><td colSpan={8} className="muted model-empty">
                  {loading ? "正在计算候选渠道…" : error ? "预览暂不可用" : "当前入口协议没有匹配的渠道"}
                </td></tr>}
              </tbody>
            </table>
          </div>
        </div>
        <p className="muted model-page-note model-route-note">按无会话绑定、无指定渠道的请求预览。实际顺序会随会话、轮询和渠道状态变化。价格单位为 USD / 百万文本 token。</p>
      </>}
    </section>
  );
}
