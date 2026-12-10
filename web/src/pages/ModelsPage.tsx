import { useEffect, useMemo, useState, type FormEvent } from "react";
import { Link, useNavigate } from "react-router-dom";
import { gatewayApi } from "../api/client";
import { IconRefresh } from "../components/Icons";
import { ModalityList, ModelLimit, ModelPrice, modalityLabel, modalityType } from "../components/ModelMetadata";
import type { ModelInventory } from "../types/gateway";

const PAGE_SIZE = 20;

export function ModelsPage() {
  const navigate = useNavigate();
  const [inventory, setInventory] = useState<ModelInventory | null>(null);
  const [query, setQuery] = useState("");
  const [modality, setModality] = useState("");
  const [page, setPage] = useState(1);
  const [revision, setRevision] = useState(0);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [manualModel, setManualModel] = useState("");

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setError(null);
    gatewayApi.listModels(controller.signal).then((data) => {
      if (!controller.signal.aborted) setInventory(data);
    }).catch((err: Error) => {
      if (!controller.signal.aborted) setError(err.message);
    }).finally(() => {
      if (!controller.signal.aborted) setLoading(false);
    });
    return () => controller.abort();
  }, [revision]);

  const models = useMemo(() => (inventory?.models ?? []).map((model) => ({
    ...model,
    name: model.channels.find((channel) => channel.metadata?.name)?.metadata?.name,
    input: model.channels.flatMap((channel) => channel.metadata?.modalities.input ?? []),
    output: model.channels.flatMap((channel) => channel.metadata?.modalities.output ?? []),
  })), [inventory]);
  const modalities = [...new Set(models.flatMap((model) => model.input.map(modalityType)))].sort();
  const search = query.trim().toLowerCase();
  const filtered = models.filter((model) => (
    (!modality || model.input.some((value) => modalityType(value) === modality))
    && [model.id, model.name, ...model.channels.flatMap((channel) => [channel.name, channel.target_model])]
      .some((value) => value?.toLowerCase().includes(search))
  ));
  const pageCount = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE));
  const currentPage = Math.min(page, pageCount);
  const visible = filtered.slice((currentPage - 1) * PAGE_SIZE, currentPage * PAGE_SIZE);

  const preview = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const model = manualModel.trim();
    if (model) navigate(`/models/route-preview?${new URLSearchParams({ model })}`);
  };

  return (
    <section className="model-page">
      <div className="page-header">
        <div>
          <h1 className="page-title">模型</h1>
          <p className="muted model-page-note">当前账号可用的模型及渠道。价格为每百万文本 token 的美元基础参考价。</p>
        </div>
        <button className="btn btn-ghost" disabled={loading} onClick={() => setRevision((value) => value + 1)}>
          <IconRefresh width={14} height={14} /> 刷新
        </button>
      </div>
      {error && <div className="error-banner" role="alert">{error}</div>}
      <div className="toolbar model-toolbar">
        <input
          type="search" className="input" aria-label="搜索模型或渠道" placeholder="搜索模型 ID、名称或渠道"
          value={query} onChange={(event) => { setQuery(event.target.value); setPage(1); }}
        />
        <select className="select" aria-label="输入模态" value={modality} onChange={(event) => {
          setModality(event.target.value); setPage(1);
        }}>
          <option value="">全部输入模态</option>
          {modalities.map((type) => <option key={type} value={type}>{modalityLabel(type)}</option>)}
        </select>
        <span className="muted model-count" role="status">{loading ? "正在加载模型…" : `${filtered.length} 个模型`}</span>
      </div>

      <div className="card card-flush" aria-busy={loading}>
        <div className="table-wrap">
          <table className="table model-table">
            <thead><tr>
              <th scope="col">模型</th><th scope="col">上下文</th><th scope="col">输入模态</th><th scope="col">输出模态</th>
              <th scope="col">输入价格</th><th scope="col">输出价格</th><th scope="col">渠道</th><th scope="col">路由</th>
            </tr></thead>
            <tbody>
              {visible.map((model) => (
                <tr key={model.id}>
                  <td>
                    <strong>{model.name ?? model.id}</strong>
                    {model.name && model.name !== model.id && <div className="muted mono model-id">{model.id}</div>}
                  </td>
                  <td><ModelLimit channels={model.channels} field="context" /></td>
                  <td><ModalityList values={model.input} /></td>
                  <td><ModalityList values={model.output} /></td>
                  <td><ModelPrice channels={model.channels} field="input" /></td>
                  <td><ModelPrice channels={model.channels} field="output" /></td>
                  <td>
                    <div className="tag-list">
                      {model.channels.slice(0, 2).map((channel) => (
                        <span className="chip" key={channel.id} title={channel.wildcard ? `${channel.name} · 通配候选` : channel.name}>
                          {channel.name}{channel.wildcard ? " · 通配" : ""}
                        </span>
                      ))}
                      {model.channels.length > 2 && <span className="muted">+{model.channels.length - 2}</span>}
                    </div>
                  </td>
                  <td>
                    {model.channels.length > 1 && (
                      <Link className="btn btn-ghost btn-sm model-preview-link" to={`route-preview?${new URLSearchParams({ model: model.id })}`}>
                        预览路由
                      </Link>
                    )}
                  </td>
                </tr>
              ))}
              {!visible.length && <tr><td colSpan={8} className="muted model-empty">
                {loading ? "正在读取渠道和模型目录…" : !inventory ? "模型目录暂不可用" : models.length ? "没有符合筛选条件的模型" : "暂无可列出的模型"}
              </td></tr>}
            </tbody>
          </table>
        </div>
        {pageCount > 1 && <nav className="model-pagination" aria-label="模型分页">
          <button className="btn btn-ghost btn-sm" disabled={currentPage === 1} onClick={() => setPage(currentPage - 1)}>上一页</button>
          <span className="muted tabular">{currentPage} / {pageCount}</span>
          <button className="btn btn-ghost btn-sm" disabled={currentPage === pageCount} onClick={() => setPage(currentPage + 1)}>下一页</button>
        </nav>}
      </div>
      {(inventory?.wildcard_channels ?? 0) > 0 && (
        <form className="card model-wildcard-form" onSubmit={preview}>
          <div>
            <label className="card-title" htmlFor="manual-model">预览通配渠道</label>
            <p className="muted model-page-note">通配模型按公开目录补充。可直接查询目录中未列出的模型 ID。</p>
          </div>
          <div className="actions-row">
            <input className="input mono" id="manual-model" placeholder="模型 ID" value={manualModel} onChange={(event) => setManualModel(event.target.value)} />
            <button className="btn" disabled={!manualModel.trim() || manualModel.trim() === "*"}>预览</button>
          </div>
        </form>
      )}
    </section>
  );
}
