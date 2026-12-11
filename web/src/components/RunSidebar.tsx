import React, { useState } from "react";
import {
  STATE_ZH,
  TEMPLATE_ZH,
  type CreateRunPayload,
  type HarnessKind,
  type WorkflowRun,
  type WorkflowTemplate,
} from "../types";

interface RunSidebarProps {
  templates: WorkflowTemplate[];
  runs: WorkflowRun[];
  selectedRunId: string;
  onSelectRun: (runId: string) => void;
  onCreateRun: (payload: CreateRunPayload) => Promise<void>;
}

const STATE_BADGE: Record<string, string> = {
  pending: "bg-slate-100 text-slate-600 ring-1 ring-slate-200",
  queued: "bg-indigo-50 text-indigo-700 ring-1 ring-indigo-200",
  running: "bg-sky-50 text-sky-700 ring-1 ring-sky-200",
  unknown: "bg-amber-50 text-amber-800 ring-1 ring-amber-300",
  waiting_human: "bg-amber-50 text-amber-800 ring-1 ring-amber-300",
  succeeded: "bg-emerald-50 text-emerald-700 ring-1 ring-emerald-200",
  failed: "bg-rose-50 text-rose-700 ring-1 ring-rose-200",
  blocked: "bg-orange-50 text-orange-800 ring-1 ring-orange-300",
  cancelled: "bg-slate-100 text-slate-500 ring-1 ring-slate-200",
};

export const RunSidebar: React.FC<RunSidebarProps> = ({
  templates,
  runs,
  selectedRunId,
  onSelectRun,
  onCreateRun,
}) => {
  const [templateKey, setTemplateKey] = useState("standard-delivery:1");
  const [objective, setObjective] = useState("实现可验证的计算交付模块并通过只读复核");
  const [criteriaText, setCriteriaText] = useState(
    "deliverable.py --check 退出码为 0\n无占位 TODO 且通过独立只读复核"
  );
  const [draftHarness, setDraftHarness] = useState<HarnessKind>("mock");
  const [reviewHarness, setReviewHarness] = useState<HarnessKind>("mock");
  const [draftScenario, setDraftScenario] = useState("normal");
  const [submitting, setSubmitting] = useState(false);
  const [formError, setFormError] = useState("");

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!objective.trim() || submitting) return;
    setSubmitting(true);
    setFormError("");
    const [tplName, tplVerRaw] = templateKey.split(":");
    const criteria = criteriaText
      .split("\n")
      .map((s) => s.trim())
      .filter(Boolean);
    const scenarioOverrides: Record<string, string> = {};
    if (draftHarness === "mock" && draftScenario !== "normal") {
      scenarioOverrides.draft = draftScenario;
    }
    if (reviewHarness === "mock") {
      scenarioOverrides.review = "readonly_probe_review";
    }
    try {
      await onCreateRun({
        template_name: tplName || "standard-delivery",
        template_version: Number(tplVerRaw || 1),
        objective: objective.trim(),
        acceptance_criteria: criteria,
        draft_harness: draftHarness,
        review_harness: reviewHarness,
        node_scenario_overrides: scenarioOverrides,
      });
    } catch (err) {
      setFormError(err instanceof Error ? err.message : String(err));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <aside className="flex h-full min-h-0 flex-col border-r border-slate-200 bg-white">
      <form onSubmit={handleSubmit} className="space-y-3 border-b border-slate-200 p-4 text-xs">
        <div className="flex items-center justify-between">
          <h2 className="text-xs font-semibold tracking-wide text-slate-800">新建编排任务</h2>
          <span className="rounded-full bg-indigo-50 px-2 py-0.5 text-[10px] font-medium text-indigo-700">
            DAG 引擎
          </span>
        </div>

        <div>
          <label className="mb-1 block font-medium text-slate-600">工作流模板</label>
          <select
            value={templateKey}
            onChange={(e) => setTemplateKey(e.target.value)}
            className="w-full rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-slate-800 focus:border-indigo-500 focus:bg-white focus:outline-none"
          >
            {templates.map((t) => (
              <option key={t.id} value={`${t.name}:${t.version}`}>
                {TEMPLATE_ZH[t.name] || t.name} (v{t.version})
              </option>
            ))}
          </select>
        </div>

        <div>
          <label className="mb-1 block font-medium text-slate-600">任务目标</label>
          <textarea
            rows={2}
            value={objective}
            onChange={(e) => setObjective(e.target.value)}
            className="w-full rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-slate-800 focus:border-indigo-500 focus:bg-white focus:outline-none"
            placeholder="输入本次编排要交付的目标..."
          />
        </div>

        <div>
          <label className="mb-1 block font-medium text-slate-600">验收标准（每行一条）</label>
          <textarea
            rows={2}
            value={criteriaText}
            onChange={(e) => setCriteriaText(e.target.value)}
            className="w-full rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-slate-800 focus:border-indigo-500 focus:bg-white focus:outline-none"
          />
        </div>

        <div className="grid grid-cols-2 gap-2.5">
          <div>
            <label className="mb-1 block font-medium text-slate-600">执行底座 (Draft)</label>
            <select value={draftHarness} onChange={(e) => setDraftHarness(e.target.value as HarnessKind)} className="w-full rounded-lg border border-slate-200 bg-slate-50 px-2 py-1.5 text-slate-800 focus:border-indigo-500 focus:bg-white focus:outline-none">
              <option value="mock">内置模拟 (Mock)</option>
              <option value="pi">Pi 编码代理</option>
              <option value="dsh">DeepSeek ACP</option>
            </select>
          </div>
          <div>
            <label className="mb-1 block font-medium text-slate-600">复核底座 (Review)</label>
            <select value={reviewHarness} onChange={(e) => setReviewHarness(e.target.value as HarnessKind)} className="w-full rounded-lg border border-slate-200 bg-slate-50 px-2 py-1.5 text-slate-800 focus:border-indigo-500 focus:bg-white focus:outline-none">
              <option value="mock">内置模拟 (Mock)</option>
              <option value="pi">Pi 编码代理</option>
              <option value="dsh">DeepSeek ACP</option>
            </select>
          </div>
        </div>

        {draftHarness === "mock" && (
          <div>
            <label className="mb-1 block font-medium text-slate-600">模拟演练模式</label>
            <select value={draftScenario} onChange={(e) => setDraftScenario(e.target.value)} className="w-full rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-slate-800 focus:border-indigo-500 focus:bg-white focus:outline-none">
              <option value="normal">正常交付（一次通过）</option>
              <option value="fraud_then_fix">首轮造假 → 返工修复（推荐演练）</option>
              <option value="always_fraud">持续造假（触发 3 轮返工上限）</option>
              <option value="slow">慢速流式（便于断网与强刷演练）</option>
            </select>
          </div>
        )}

        {formError && <div className="rounded-lg border border-rose-200 bg-rose-50 p-2 text-rose-700">{formError}</div>}

        <button type="submit" disabled={submitting} className="w-full rounded-lg bg-indigo-600 px-3 py-2 font-medium text-white shadow-sm transition hover:bg-indigo-700 disabled:opacity-50">
          {submitting ? "创建并派发中..." : "创建并启动工作流"}
        </button>
      </form>

      <div className="flex-1 overflow-y-auto bg-slate-50/60 p-3">
        <div className="mb-2 flex items-center justify-between px-1 text-[11px] font-semibold text-slate-500">
          <span>任务列表</span>
          <span className="rounded bg-slate-200/80 px-1.5 py-0.5 text-[10px] text-slate-700">{runs.length}</span>
        </div>
        <div className="space-y-2">
          {runs.map((run) => {
            const active = run.id === selectedRunId;
            return (
              <button key={run.id} type="button" onClick={() => onSelectRun(run.id)} className={`w-full rounded-xl border p-3 text-left transition ${active ? "border-indigo-500 bg-white shadow-sm ring-2 ring-indigo-100" : "border-slate-200/90 bg-white hover:border-slate-300"}`}>
                <div className="flex items-center justify-between gap-2">
                  <span className="mono truncate text-[11px] text-slate-400">{run.id}</span>
                  <span className={`shrink-0 rounded-full px-2 py-0.5 text-[10px] font-medium ${STATE_BADGE[run.state] || "bg-slate-100 text-slate-600"}`}>
                    {STATE_ZH[run.state] || run.state}
                  </span>
                </div>
                <div className="mt-1.5 line-clamp-2 text-xs font-semibold leading-snug text-slate-800">{run.objective}</div>
                <div className="mt-2 flex items-center justify-between text-[11px] text-slate-500">
                  <span>{TEMPLATE_ZH[run.template_name] || run.template_name}</span>
                  <span className="rounded bg-slate-100 px-1.5 py-0.5 text-[10px] text-slate-600">返工 {run.rework_round}/{run.max_rework_rounds}</span>
                </div>
              </button>
            );
          })}
          {runs.length === 0 && <div className="rounded-xl border border-dashed border-slate-200 bg-white px-3 py-8 text-center text-xs text-slate-400">暂无运行记录，请在上方创建一个任务。</div>}
        </div>
      </div>
    </aside>
  );
};
