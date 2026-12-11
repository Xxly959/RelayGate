import React, { useRef } from "react";
import {
  HARNESS_ZH,
  NODE_TYPE_ZH,
  STATE_ZH,
  type AuthMeResponse,
  type NodeRun,
  type RunArtifactsResponse,
  type RunEventFrame,
  type RunUsageResponse,
  type WorkflowRun,
  type WorkflowTemplate,
} from "../types";
import { CostPanel } from "./CostPanel";
import { DagGraph } from "./DagGraph";
import { DiffViewer, type DiffFocusTarget } from "./DiffViewer";

export type CenterTab = "stream" | "dag" | "diff" | "cost";

interface StreamPaneProps {
  run: WorkflowRun | null;
  template: WorkflowTemplate | null;
  events: RunEventFrame[];
  sseStatus: "connecting" | "live" | "reconnecting" | "closed";
  lastEventId: number;
  activeTab: CenterTab;
  onTabChange: (tab: CenterTab) => void;
  usage: RunUsageResponse | null;
  usageLoading: boolean;
  onRefreshUsage: () => void;
  artifacts: RunArtifactsResponse | null;
  artifactsLoading: boolean;
  onRefreshArtifacts: () => void;
  diffFocusTarget: DiffFocusTarget | null;
  authMe: AuthMeResponse | null;
  onUnknownAction: (nodeKey: string, action: "redispatch" | "mark-failed" | "cancel") => Promise<void>;
}

const NODE_BADGE: Record<string, string> = {
  pending: "bg-slate-100 text-slate-600 ring-1 ring-slate-200",
  queued: "bg-indigo-50 text-indigo-700 ring-1 ring-indigo-200",
  running: "bg-sky-50 text-sky-700 ring-1 ring-sky-200",
  unknown: "bg-amber-50 text-amber-800 ring-1 ring-amber-300",
  waiting_human: "bg-amber-50 text-amber-800 ring-1 ring-amber-300",
  succeeded: "bg-emerald-50 text-emerald-700 ring-1 ring-emerald-200",
  failed: "bg-rose-50 text-rose-700 ring-1 ring-rose-200",
  rework: "bg-purple-50 text-purple-700 ring-1 ring-purple-200",
  blocked: "bg-orange-50 text-orange-800 ring-1 ring-orange-300",
  cancelled: "bg-slate-100 text-slate-500 ring-1 ring-slate-200",
};

const STEP_DOT: Record<string, string> = {
  pending: "bg-slate-300",
  queued: "bg-indigo-500",
  running: "bg-sky-500 animate-pulse",
  unknown: "bg-amber-500",
  waiting_human: "bg-amber-500 animate-pulse",
  succeeded: "bg-emerald-500",
  failed: "bg-rose-500",
  rework: "bg-purple-500",
  blocked: "bg-orange-500",
  cancelled: "bg-slate-400",
};

const SSE_ZH: Record<string, string> = {
  connecting: "SSE 连接中",
  live: "SSE 实时已连接",
  reconnecting: "SSE 重连续传中",
  closed: "SSE 未连接",
};

function groupEventsByNode(run: WorkflowRun, events: RunEventFrame[]) {
  const map = new Map<
    string,
    { nodeId: string; text: string; tools: RunEventFrame[]; blocked: RunEventFrame[] }
  >();
  for (const n of run.nodes) {
    map.set(n.id, { nodeId: n.id, text: "", tools: [], blocked: [] });
  }
  for (const ev of events) {
    let bucket = map.get(ev.node_id);
    if (!bucket) {
      bucket = { nodeId: ev.node_id || "run", text: "", tools: [], blocked: [] };
      map.set(bucket.nodeId, bucket);
    }
    if (ev.event_type === "node.text_delta") {
      bucket.text += String(ev.payload.delta || "");
    } else if (ev.event_type === "node.tool_blocked") {
      bucket.blocked.push(ev);
    } else if (ev.event_type === "node.tool_call" || ev.event_type === "node.proxy_call") {
      bucket.tools.push(ev);
    }
  }
  return map;
}

export const StreamPane: React.FC<StreamPaneProps> = ({
  run,
  template,
  events,
  sseStatus,
  lastEventId,
  activeTab,
  onTabChange,
  usage,
  usageLoading,
  onRefreshUsage,
  artifacts,
  artifactsLoading,
  onRefreshArtifacts,
  diffFocusTarget,
  authMe,
  onUnknownAction,
}) => {
  const nodeSectionRefs = useRef<Map<string, HTMLElement>>(new Map());

  const handleJumpToStreamNode = (nodeId: string) => {
    onTabChange("stream");
    setTimeout(() => {
      nodeSectionRefs.current.get(nodeId)?.scrollIntoView({ behavior: "smooth", block: "center" });
    }, 60);
  };

  if (!run) {
    return (
      <main className="flex h-full min-h-0 items-center justify-center bg-[#f6f8fb] p-8">
        <div className="max-w-md rounded-2xl border border-slate-200 bg-white p-8 text-center shadow-sm">
          <div className="mx-auto mb-3 flex h-10 w-10 items-center justify-center rounded-xl bg-indigo-50 text-indigo-600 font-bold">
            RG
          </div>
          <h3 className="text-sm font-semibold text-slate-800">尚未选择编排任务</h3>
          <p className="mt-1.5 text-xs leading-relaxed text-slate-500">
            在左侧选择历史任务或创建一个新的多底座工作流，即可实时追踪各节点的流式输出、校验哈希与独立复核证据。
          </p>
        </div>
      </main>
    );
  }

  const byNodeId = groupEventsByNode(run, events);
  const unknownNodes = run.nodes.filter((n) => n.state === "unknown");
  const fileCount = artifacts?.files.length || 0;
  const totalTokens = usage?.total_tokens || 0;
  const totalFindings = (artifacts?.files || []).reduce((acc, f) => acc + f.findings.length, 0);

  return (
    <main className="flex h-full min-h-0 flex-col bg-[#f6f8fb]">
      <header className="shrink-0 border-b border-slate-200 bg-white px-5 pt-3.5 pb-0">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div className="min-w-0">
            <div className="flex items-center gap-2.5">
              <h2 className="truncate text-sm font-semibold text-slate-900">{run.objective}</h2>
              <span className={`shrink-0 rounded-full px-2.5 py-0.5 text-[11px] font-medium ${NODE_BADGE[run.state] || "bg-slate-100 text-slate-700"}`}>
                {STATE_ZH[run.state] || run.state}
              </span>
            </div>
            <div className="mt-1.5 flex flex-wrap items-center gap-3 text-[11px] text-slate-500">
              <span className="mono rounded bg-slate-100 px-1.5 py-0.5 text-slate-600">{run.id}</span>
              <span>返工轮次：<strong className="font-semibold text-slate-700">{run.rework_round} / {run.max_rework_rounds}</strong></span>
              <span className="mono truncate max-w-sm text-slate-400" title={run.workspace_dir}>工作区：{run.workspace_dir}</span>
            </div>
          </div>

          <div className="flex shrink-0 items-center gap-2 text-[11px]">
            <span className={`inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 font-medium ${sseStatus === "live" ? "bg-emerald-50 text-emerald-700 ring-1 ring-emerald-200" : "bg-amber-50 text-amber-800 ring-1 ring-amber-200"}`}>
              <span className={`h-1.5 w-1.5 rounded-full ${sseStatus === "live" ? "bg-emerald-500" : "bg-amber-500 animate-pulse"}`} />
              {SSE_ZH[sseStatus] || sseStatus}
            </span>
            <span className="mono rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1 text-slate-600">游标 event_id: {lastEventId}</span>
          </div>
        </div>

        {/* View Switcher Tabs */}
        <div className="mt-3 flex flex-wrap items-center justify-between gap-2 border-t border-slate-100 pt-1">
          <div className="flex items-center gap-1 text-xs">
            {(
              [
                { id: "dag", label: "DAG 拓扑图", badge: `${run.nodes.length}` },
                { id: "stream", label: "流式执行日志", badge: events.length > 0 ? `${events.length}` : "" },
                {
                  id: "diff",
                  label: "代码 Diff",
                  badge: fileCount > 0 ? `${fileCount}${totalFindings > 0 ? ` · ${totalFindings}问题` : ""}` : "",
                },
                {
                  id: "cost",
                  label: "Token 成本",
                  badge: totalTokens > 0 ? `${totalTokens.toLocaleString()}` : "",
                },
              ] as Array<{ id: CenterTab; label: string; badge: string }>
            ).map((t) => {
              const isActive = activeTab === t.id;
              return (
                <button
                  key={t.id}
                  type="button"
                  onClick={() => onTabChange(t.id)}
                  className={`relative flex items-center gap-1.5 border-b-2 px-3 py-2 font-medium transition ${
                    isActive
                      ? "border-indigo-600 text-indigo-700"
                      : "border-transparent text-slate-500 hover:text-slate-800"
                  }`}
                >
                  <span>{t.label}</span>
                  {t.badge && (
                    <span
                      className={`mono rounded-full px-1.5 py-0.2 text-[10px] ${
                        isActive
                          ? "bg-indigo-100 text-indigo-700"
                          : "bg-slate-100 text-slate-500"
                      }`}
                    >
                      {t.badge}
                    </span>
                  )}
                </button>
              );
            })}
          </div>

          <div className="hidden xl:flex items-center gap-1.5 pb-1">
            {run.nodes.map((node, idx) => (
              <React.Fragment key={node.id}>
                <button
                  type="button"
                  onClick={() => handleJumpToStreamNode(node.id)}
                  className="flex items-center gap-1 rounded-md border border-slate-200/80 bg-slate-50/90 px-2 py-0.5 text-[10px] hover:border-indigo-300"
                >
                  <span className={`h-1.5 w-1.5 rounded-full ${STEP_DOT[node.state] || "bg-slate-400"}`} />
                  <span className="font-medium text-slate-700">{node.name}</span>
                </button>
                {idx < run.nodes.length - 1 && <span className="text-[10px] text-slate-300">→</span>}
              </React.Fragment>
            ))}
          </div>
        </div>
      </header>

      {unknownNodes.length > 0 && (
        <div className="shrink-0 border-b border-amber-200 bg-amber-50 px-5 py-2.5 text-xs text-amber-900">
          <div className="font-semibold">租约超时或控制面重启：以下节点已转入「未知隔离 (unknown)」，系统绝不自动重跑有副作用任务</div>
          <div className="mt-2 flex flex-wrap gap-2">
            {unknownNodes.map((un) => (
              <div key={un.id} className="flex items-center gap-2 rounded-lg border border-amber-200 bg-white px-3 py-1">
                <span className="mono font-medium text-slate-800">{un.name} (fencing_token={un.fencing_token})</span>
                <button type="button" onClick={() => void onUnknownAction(un.node_key, "redispatch")} className="rounded bg-amber-600 px-2 py-0.5 text-[11px] font-medium text-white hover:bg-amber-700">人工重派</button>
                <button type="button" onClick={() => void onUnknownAction(un.node_key, "mark-failed")} className="rounded bg-rose-600 px-2 py-0.5 text-[11px] font-medium text-white hover:bg-rose-700">标记失败</button>
              </div>
            ))}
          </div>
        </div>
      )}

      {activeTab === "dag" && (
        <div className="min-h-0 flex-1">
          <DagGraph
            run={run}
            template={template}
            usage={usage}
            onJumpToStream={handleJumpToStreamNode}
            onJumpToDiff={() => onTabChange("diff")}
            onUnknownAction={onUnknownAction}
          />
        </div>
      )}

      {activeTab === "diff" && (
        <div className="min-h-0 flex-1">
          <DiffViewer
            artifacts={artifacts}
            loading={artifactsLoading}
            onRefresh={onRefreshArtifacts}
            focusTarget={diffFocusTarget}
          />
        </div>
      )}

      {activeTab === "cost" && (
        <div className="min-h-0 flex-1">
          <CostPanel
            run={run}
            usage={usage}
            authMe={authMe}
            loading={usageLoading}
            onRefresh={onRefreshUsage}
          />
        </div>
      )}

      {activeTab === "stream" && (
      <div className="flex-1 space-y-3.5 overflow-y-auto p-5">
        {run.nodes.map((node: NodeRun) => {
          const stream = byNodeId.get(node.id);
          return (
            <section
              key={node.id}
              ref={(el) => {
                if (el) nodeSectionRefs.current.set(node.id, el);
              }}
              className="rounded-xl border border-slate-200/90 bg-white p-4 shadow-sm"
            >
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="text-xs font-semibold text-slate-900">{node.name}</span>
                  <span className="rounded-md bg-slate-100 px-2 py-0.5 text-[11px] font-medium text-slate-700">
                    {NODE_TYPE_ZH[node.node_type] || node.node_type} · {HARNESS_ZH[node.harness] || node.harness}
                  </span>
                  <span className="mono text-[11px] text-slate-400">
                    第 {node.attempt} 次尝试 · 令牌 #{node.fencing_token}
                  </span>
                </div>
                <span className={`shrink-0 rounded-full px-2.5 py-0.5 text-[11px] font-medium ${NODE_BADGE[node.state] || "bg-slate-100 text-slate-700"}`}>
                  {STATE_ZH[node.state] || node.state}
                </span>
              </div>

              {stream && stream.text && (
                <pre className="mono mt-3 max-h-48 overflow-y-auto whitespace-pre-wrap rounded-lg bg-slate-900 p-3 text-xs leading-relaxed text-slate-100 shadow-inner">
                  {stream.text}
                </pre>
              )}

              {stream && stream.tools.length > 0 && (
                <div className="mt-2.5 flex flex-wrap gap-1.5">
                  {stream.tools.map((t) => (
                    <span key={t.event_id} className="mono rounded-md border border-slate-200 bg-slate-50 px-2 py-0.5 text-[11px] text-slate-700">
                      {t.event_type === "node.proxy_call"
                        ? `模型代理请求 #${String(t.payload.call_index || "")} → HTTP ${String(t.payload.status_code || "")}`
                        : `工具调用 ${String(t.payload.tool || "tool")} (${String(t.payload.status || "完成")})`}
                    </span>
                  ))}
                </div>
              )}

              {stream && stream.blocked.length > 0 && (
                <div className="mt-2.5 space-y-1.5">
                  {stream.blocked.map((b) => (
                    <div key={b.event_id} className="mono rounded-lg border border-amber-200 bg-amber-50 px-3 py-1.5 text-[11px] text-amber-900">
                      只读拦截：已阻止越权操作 {String(b.payload.tool || b.payload.reason || "blocked")}
                      {b.payload.path ? `（目标路径：${String(b.payload.path)}）` : ""}
                    </div>
                  ))}
                </div>
              )}

              {node.verify_results_json && node.verify_results_json.length > 0 && (
                <div className="mt-3 space-y-2">
                  {node.verify_results_json.map((vr, idx) => (
                    <div key={idx} className="rounded-lg border border-slate-200 bg-slate-50 p-3 text-xs">
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <span className="mono font-medium text-slate-800">$ {vr.command}</span>
                        <div className="flex items-center gap-2 text-[11px] font-medium">
                          <span className={`rounded-full px-2 py-0.5 ${vr.artifact_hashes_intact ? "bg-emerald-50 text-emerald-700 ring-1 ring-emerald-200" : "bg-rose-50 text-rose-700 ring-1 ring-rose-200"}`}>
                            {vr.artifact_hashes_intact ? "SHA-256 产物完整" : "警告：产物被污染"}
                          </span>
                          <span className={`rounded-full px-2 py-0.5 ${vr.exit_code === 0 ? "bg-emerald-50 text-emerald-700 ring-1 ring-emerald-200" : "bg-rose-50 text-rose-700 ring-1 ring-rose-200"}`}>
                            退出码 {vr.exit_code}
                          </span>
                        </div>
                      </div>
                      {(vr.stdout_tail || vr.stderr_tail) && (
                        <pre className="mono mt-2 max-h-28 overflow-y-auto whitespace-pre-wrap rounded bg-slate-900 p-2.5 text-[11px] text-slate-200">
                          {vr.stdout_tail}{vr.stderr_tail}
                        </pre>
                      )}
                    </div>
                  ))}
                </div>
              )}

              {node.error && (
                <div className="mt-2.5 rounded-lg border border-rose-200 bg-rose-50 px-3 py-2 text-xs text-rose-800">
                  {node.error}
                </div>
              )}
            </section>
          );
        })}
      </div>
      )}
    </main>
  );
};
