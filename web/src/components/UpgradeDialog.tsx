import { useEffect, useState } from "react";
import { gatewayApi } from "../api/client";
import type { UpgradeStatus } from "../types/gateway";

const FAILURES: Record<string, string> = {
  download: "下载安装包或校验失败。",
  release_changed: "最新发布版本已变化，请重新检查更新。",
  restart: "新版启动失败，已恢复旧版程序。",
  rollback: "新版启动失败，恢复旧版服务时也发生错误。请查看系统日志。",
  interrupted: "升级任务中断，请检查当前版本后重试。",
};

export function UpgradeDialog({ onClose }: { onClose: () => void }) {
  const [status, setStatus] = useState<UpgradeStatus | null>(null);
  const [release, setRelease] = useState<UpgradeStatus | null>(null);
  const [refresh, setRefresh] = useState(0);
  const [checking, setChecking] = useState(true);
  const [submitting, setSubmitting] = useState(false);
  const [disconnected, setDisconnected] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const job = status?.job;
  const running = job?.stage === "downloading" || job?.stage === "restarting";
  const target = release?.update_available && release.latest_version !== status?.current_version
    ? release.latest_version : null;

  useEffect(() => {
    const controller = new AbortController();
    setChecking(true);
    setError(null);
    gatewayApi.checkUpgrade(controller.signal).then((result) => {
      if (!controller.signal.aborted) {
        setStatus(result);
        setRelease(result);
      }
    }).catch((err: Error) => {
      if (!controller.signal.aborted) setError(err.message);
    }).finally(() => {
      if (!controller.signal.aborted) setChecking(false);
    });
    return () => controller.abort();
  }, [refresh]);

  useEffect(() => {
    if (!running) return;
    const controller = new AbortController();
    let timer: number;
    const poll = async () => {
      try {
        const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(6000)]);
        const result = await gatewayApi.getUpgradeStatus(signal);
        if (!controller.signal.aborted) {
          setStatus(result);
          setDisconnected(false);
        }
      } catch {
        if (!controller.signal.aborted) setDisconnected(true);
      } finally {
        if (!controller.signal.aborted) timer = window.setTimeout(() => void poll(), 1500);
      }
    };
    timer = window.setTimeout(() => void poll(), 1000);
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [running]);

  const start = async () => {
    if (!target || submitting || running) return;
    setSubmitting(true);
    setError(null);
    try {
      setStatus(await gatewayApi.startUpgrade(target));
    } catch (err) {
      const current = await gatewayApi.getUpgradeStatus(AbortSignal.timeout(4000)).catch(() => null);
      if (current) setStatus(current);
      if (current?.job?.version !== target || !["downloading", "restarting", "succeeded"].includes(current.job.stage)) {
        setError((err as Error).message);
      }
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal" role="dialog" aria-modal="true" aria-labelledby="upgrade-title"
        style={{ maxWidth: 460 }} onClick={(event) => event.stopPropagation()}>
        <div className="modal-header">
          <h2 className="modal-title" id="upgrade-title">版本升级</h2>
          <button className="btn btn-ghost btn-sm" onClick={onClose}>关闭</button>
        </div>
        <div className="modal-body" aria-busy={checking || submitting}>
          <dl className="upgrade-versions">
            <div><dt className="muted">当前版本</dt><dd className="mono">{status?.current_version ?? "—"}</dd></div>
            <div><dt className="muted">最新版本</dt><dd className="mono">{release?.latest_version ?? "—"}</dd></div>
          </dl>
          {error && <div className="error-banner" role="alert">{error}</div>}
          {checking && <p className="muted" role="status">正在检查新版本…</p>}
          {!checking && release?.check_failed && <p className="muted">暂时无法获取最新版本。</p>}
          {!checking && status && !status.managed && <p className="muted">此部署需要通过安装器启用网页升级。</p>}
          {!checking && status?.managed && target && !running && <p className="muted">升级会重启网关，服务将短暂中断。</p>}
          {!checking && status?.managed && !target && !running && !release?.check_failed && !job && <p>已是最新正式版。</p>}
          {job?.stage === "failed" && <div className="error-banner" role="alert">{job.version} 升级失败。{FAILURES[job.error ?? ""] ?? "请查看系统日志。"}</div>}
          {(submitting || running) && <p role="status">
            {disconnected ? "正在等待网关恢复连接…" : job?.stage === "restarting" ? `正在重启网关以应用 ${job.version}…` : job?.stage === "downloading" ? `正在下载并校验 ${job.version}…` : "正在提交升级任务…"}
          </p>}
          {job?.stage === "succeeded" && status?.current_version === job.version && <p role="status">已升级到 {job.version}。</p>}
        </div>
        <div className="modal-footer">
          <button className="btn btn-ghost" onClick={() => setRefresh((count) => count + 1)} disabled={checking || submitting || running}>检查更新</button>
          {status?.managed && target && (
            <button className="btn" disabled={checking || submitting || running} onClick={() => void start()}>升级到 {target}</button>
          )}
          {!target && job?.stage === "succeeded" && status?.current_version === job.version && (
            <button className="btn" onClick={() => window.location.reload()}>加载新版页面</button>
          )}
        </div>
      </div>
    </div>
  );
}
