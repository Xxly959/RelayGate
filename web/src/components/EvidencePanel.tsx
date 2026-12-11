import React, { useState } from "react";
import {
  HARNESS_ZH,
  SEVERITY_ZH,
  STATE_ZH,
  type NodeRun,
  type RunnerInfo,
  type WorkflowRun,
} from "../types";

interface EvidencePanelProps {
  run: WorkflowRun | null;
  runners: RunnerInfo[];
  onApprove: (nodeKey: string, reason: string) => Promise<void>;
  onReject: (nodeKey: string, reason: string) => Promise<void>;
  onUnknownAction: (nodeKey: string, action: "redispatch" | "mark-failed" | "cancel") => Promise<void>;
  onJumpToFinding?: (file: string, line?: number | null) => void;
}

export const EvidencePanel: React.FC<EvidencePanelProps> = ({
  run,
  runners,
  onApprove,
  onReject,
  onUnknownAction,
  onJumpToFinding,
}) => {
  const [reason, setReason] = useState("");
  const [busy, setBusy] = useState(false);
  const [actionErr, setActionErr] = useState("");

  const reviewNodes = run ? run.nodes.filter((n) => n.node_type === "review") : [];
  const waitingApproval = run?.nodes.find(
    (n) => n.node_type === "approval" && n.state === "waiting_human"
  );
  const unknownNodes = run ? run.nodes.filter((n) => n.state === "unknown") : [];

  const execAction = async (fn: () => Promise<void>) => {
    setBusy(true);
    setActionErr("");
    try {
      await fn();
      setReason("");
    } catch (err) {
      setActionErr(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <aside className="flex h-full min-h-0 flex-col border-l border-slate-200 bg-white">
      <div className="shrink-0 border-b border-slate-200 px-4 py-3">
        <h2 className="text-xs font-semibold tracking-wide text-slate-800">独立复核证据与人工签收</h2>
        <p className="mt-0.5 text-[11px] text-slate-500">
          物理隔离只读结论 · 幂等保护人工审批
        </p>
      </div>

      <div className="flex-1 space-y-3.5 overflow-y-auto bg-slate-50/60 p-4 text-xs">
        {reviewNodes.length === 0 && (
          <div className="rounded-xl border border-dashed border-slate-200 bg-white p-4 text-center text-slate-400">
            选择任务后，将在此展示只读复核节点的结构化证据与人工签收入口。
          </div>
        )}

        {reviewNodes.map((rev: NodeRun) => {
          const verdict = rev.review_verdict_json;
          return (
            <div key={rev.id} className="rounded-xl border border-slate-200 bg-white p-3.5 shadow-sm">
              <div className="flex items-center justify-between gap-2">
                <span className="font-semibold text-slate-800">{rev.name}（{HARNESS_ZH[rev.harness] || rev.harness}）</span>
                <span className={`shrink-0 rounded-full px-2.5 py-0.5 text-[11px] font-semibold ${verdict ? (verdict.verdict === "pass" ? "bg-emerald-50 text-emerald-700 ring-1 ring-emerald-200" : "bg-rose-50 text-rose-700 ring-1 ring-rose-200") : "bg-slate-100 text-slate-600"}`}>
                  {verdict ? (verdict.verdict === "pass" ? "复核通过" : "复核阻断") : STATE_ZH[rev.state] || rev.state}
                </span>
              </div>
              {verdict && (
                <>
                  <p className="mt-2 leading-relaxed text-slate-600">{verdict.summary}</p>
                  {verdict.findings.length > 0 && (
                    <div className="mt-2.5 space-y-2">
                      {verdict.findings.map((f, idx) => (
                        <div key={idx} className="rounded-lg border border-rose-200 bg-rose-50/70 p-2.5">
                          <div className="flex items-center justify-between text-[11px]">
                            <span className="rounded bg-rose-100 px-1.5 py-0.5 font-semibold text-rose-700">{SEVERITY_ZH[f.severity] || f.severity}</span>
                            {f.file && onJumpToFinding ? (
                              <button
                                type="button"
                                onClick={() => onJumpToFinding(f.file, f.line)}
                                title="点击跳转到代码 Diff 对应行"
                                className="mono rounded bg-white/80 px-1.5 py-0.5 text-indigo-700 underline decoration-indigo-300 hover:bg-indigo-50"
                              >
                                {f.file}{f.line ? `:${f.line}` : ""} ↗
                              </button>
                            ) : (
                              <span className="mono text-slate-600">{f.file}{f.line ? `:${f.line}` : ""}</span>
                            )}
                          </div>
                          <div className="mt-1.5 text-slate-800">{f.message}</div>
                          {f.evidence_ref && (
                            <div className="mono mt-1.5 rounded bg-slate-900 px-2 py-1 text-[10px] text-slate-200">
                              [{f.evidence_ref.kind}] {f.evidence_ref.ref}{f.evidence_ref.excerpt ? ` — ${f.evidence_ref.excerpt}` : ""}
                            </div>
                          )}
                        </div>
                      ))}
                    </div>
                  )}
                </>
              )}
            </div>
          );
        })}

        {waitingApproval && (
          <div className="space-y-2.5 rounded-xl border border-amber-300 bg-amber-50/70 p-3.5 shadow-sm">
            <div className="flex items-center justify-between">
              <span className="font-semibold text-amber-900">等待人工签收：{waitingApproval.name}</span>
              <span className="rounded-full bg-amber-100 px-2 py-0.5 text-[10px] font-medium text-amber-800">需决策</span>
            </div>
            <textarea rows={2} value={reason} onChange={(e) => setReason(e.target.value)} placeholder="输入签收意见或驳回返工原因..." className="w-full rounded-lg border border-amber-200 bg-white px-2.5 py-1.5 text-slate-800 focus:border-indigo-500 focus:outline-none" />
            <div className="grid grid-cols-2 gap-2">
              <button type="button" disabled={busy} onClick={() => void execAction(() => onApprove(waitingApproval.node_key, reason || "验收通过"))} className="rounded-lg bg-emerald-600 px-3 py-2 font-medium text-white shadow-sm transition hover:bg-emerald-700 disabled:opacity-50">确认签收</button>
              <button type="button" disabled={busy} onClick={() => void execAction(() => onReject(waitingApproval.node_key, reason || "人工驳回，退回返工"))} className="rounded-lg border border-rose-300 bg-white px-3 py-2 font-medium text-rose-700 transition hover:bg-rose-50 disabled:opacity-50">驳回返工</button>
            </div>
          </div>
        )}

        {unknownNodes.length > 0 && (
          <div className="space-y-2 rounded-xl border border-amber-300 bg-white p-3.5 shadow-sm">
            <div className="font-semibold text-amber-800">Unknown 隔离节点人工接管</div>
            {unknownNodes.map((un) => (
              <div key={un.id} className="flex flex-wrap items-center justify-between gap-2">
                <span className="mono text-slate-700">{un.name}</span>
                <div className="flex gap-1.5">
                  <button type="button" disabled={busy} onClick={() => void execAction(() => onUnknownAction(un.node_key, "redispatch"))} className="rounded-md bg-amber-600 px-2.5 py-1 text-[11px] font-medium text-white hover:bg-amber-700">重派</button>
                  <button type="button" disabled={busy} onClick={() => void execAction(() => onUnknownAction(un.node_key, "cancel"))} className="rounded-md bg-slate-200 px-2.5 py-1 text-[11px] font-medium text-slate-700 hover:bg-slate-300">取消</button>
                </div>
              </div>
            ))}
          </div>
        )}

        {actionErr && <div className="rounded-lg border border-rose-200 bg-rose-50 p-2.5 text-rose-700">{actionErr}</div>}
      </div>

      <div className="shrink-0 border-t border-slate-200 bg-white p-3.5">
        <div className="mb-2 flex items-center justify-between text-[11px] font-semibold text-slate-600">
          <span>在线执行机与底座</span>
          <span className="rounded-full bg-emerald-50 px-2 py-0.5 text-[10px] font-medium text-emerald-700">
            {runners.filter((r) => r.online).length} / {runners.length} 在线
          </span>
        </div>
        <div className="max-h-32 space-y-1.5 overflow-y-auto">
          {runners.map((r) => (
            <div key={r.runner_id} className="flex items-center justify-between rounded-lg border border-slate-200/80 bg-slate-50 px-2.5 py-2 text-[11px]">
              <div className="min-w-0">
                <div className="flex items-center gap-1.5">
                  <span className={`h-2 w-2 shrink-0 rounded-full ${r.online ? "bg-emerald-500" : "bg-slate-300"}`} />
                  <span className="mono truncate font-semibold text-slate-800">{r.runner_id}</span>
                </div>
                <div className="mt-0.5 truncate text-[10px] text-slate-500">
                  {r.harnesses.map((h) => HARNESS_ZH[h] || h).join(" · ")} · {r.sandbox_mode === "docker" ? "Docker 沙箱" : "受控本地"}
                </div>
              </div>
              <span className="mono shrink-0 rounded bg-white px-1.5 py-0.5 text-[10px] text-slate-600 ring-1 ring-slate-200">
                并发 {r.busy}/{r.max_concurrent}
              </span>
            </div>
          ))}
          {runners.length === 0 && <div className="py-2 text-center text-[11px] text-slate-400">等待执行机上线...</div>}
        </div>
      </div>
    </aside>
  );
};
