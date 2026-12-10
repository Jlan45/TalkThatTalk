import type { ModelChannel, ModelTokenLimit, ModelTokenPrice, ProtocolFamily } from "../types/gateway";

const MODALITY_LABELS: Record<string, string> = {
  text: "文本", image: "图像", audio: "音频", video: "视频", pdf: "PDF",
  decision: "结构化决策", embedding: "向量", json: "JSON",
};

const usd = new Intl.NumberFormat("en-US", {
  style: "currency", currency: "USD", minimumFractionDigits: 2, maximumFractionDigits: 6,
});

export const PROTOCOL_LABELS: Record<ProtocolFamily, string> = {
  openai: "OpenAI Chat",
  openai_responses: "OpenAI Responses",
  openai_decisions: "OpenAI Decisions",
  systemone: "System One",
  anthropic: "Anthropic Messages",
  gemini: "Google Gemini",
  antigravity: "Antigravity",
};

export function modalityType(value: string) {
  if (value === "application/pdf") return "pdf";
  if (value === "application/json") return "json";
  const category = value.split("/")[0];
  return Object.hasOwn(MODALITY_LABELS, category) ? category : value;
}

export function modalityLabel(value: string) {
  return Object.hasOwn(MODALITY_LABELS, value) ? MODALITY_LABELS[value] : value;
}

export function ModalityList({ values }: { values: string[] }) {
  const groups = new Map<string, Set<string>>();
  for (const value of values) {
    const type = modalityType(value);
    if (!groups.has(type)) groups.set(type, new Set());
    groups.get(type)?.add(value);
  }
  if (!groups.size) return <span className="muted">未知</span>;
  return (
    <div className="tag-list">
      {[...groups].map(([type, formats]) => (
        <span className="chip" key={type} title={[...formats].join(", ")}>{modalityLabel(type)}</span>
      ))}
    </div>
  );
}

function formatTokenCount(value: number): string {
  if (value >= 1_048_576 && value % 1_048_576 === 0) return `${value / 1_048_576}M`;
  if (value >= 1_000_000 && value % 1_000_000 === 0) return `${value / 1_000_000}M`;
  if (value >= 1024 && value % 1024 === 0) return `${value / 1024}K`;
  if (value >= 1000 && value % 1000 === 0) return `${value / 1000}K`;
  if (value >= 1_000_000) return `${(value / 1_000_000).toFixed(1).replace(/\.0$/, "")}M`;
  if (value >= 1000) return `${(value / 1000).toFixed(value >= 10_000 ? 0 : 1).replace(/\.0$/, "")}K`;
  return String(value);
}

export function ModelLimit({ channels, field }: { channels: ModelChannel[]; field: keyof ModelTokenLimit }) {
  const limits = channels.flatMap((channel) => {
    const limit = channel.metadata?.limit?.[field];
    return limit == null ? [] : [limit];
  });
  if (!limits.length) return <span className="muted">未知</span>;
  const min = Math.min(...limits);
  const max = Math.max(...limits);
  const exact = min === max
    ? min.toLocaleString("en-US")
    : `${min.toLocaleString("en-US")}–${max.toLocaleString("en-US")}`;
  return (
    <span className="mono model-limit" title={`${exact} tokens`}>
      {formatTokenCount(min)}{min !== max ? `–${formatTokenCount(max)}` : ""}
      {limits.length < channels.length && <span className="model-partial" title="部分渠道未提供公开上下文限制"> 部分</span>}
    </span>
  );
}

export function ModelPrice({ channels, field }: { channels: ModelChannel[]; field: keyof ModelTokenPrice }) {
  const prices = channels.flatMap((channel) => {
    const price = channel.metadata?.price?.[field];
    return price == null ? [] : [price];
  });
  if (!prices.length) return <span className="muted">未知</span>;
  const min = Math.min(...prices);
  const max = Math.max(...prices);
  return (
    <span className="mono model-price">
      {usd.format(min)}{min !== max ? `–${usd.format(max)}` : ""}
      {prices.length < channels.length && <span className="model-partial" title="部分渠道未提供公开价格"> 部分</span>}
    </span>
  );
}

export function ModelSource({ metadata }: { metadata: NonNullable<ModelChannel["metadata"]> }) {
  const isGo = metadata.source === "opencode_go";
  return (
    <a
      className="model-source"
      href={isGo ? "https://opencode.ai/docs/console/api/models/#inference-model-lists" : "https://models.dev/"}
      target="_blank"
      rel="noreferrer"
    >
      {metadata.provider} · {isGo ? "官方目录" : "Models.dev"}
    </a>
  );
}
