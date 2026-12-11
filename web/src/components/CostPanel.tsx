import React from "react";
import {
  HARNESS_ZH,
  NODE_TYPE_ZH,
  type AuthMeResponse,
  type RunUsageResponse,
  type WorkflowRun,
} from "../types";

interface CostPanelProps {
  run: WorkflowRun;
  usage: RunUsageResponse | null;
  authMe: AuthMeResponse | null;
  loading: boolean;
  onRefresh: () => void;
}

function pct(used: number, max: number): number {
  if (max <= 0) return 0;
  return Math.min(100, Math.round((used / max) * 1000) / 10);
}

function barColor(ratio: number): string {
  if (ratio >= 95) return "bg-rose-500";
  if (ratio >= 75) return "bg-amber-500";
  return "bg-indigo-500";
}

export const CostPanel: React.FC<CostPanelProps> = ({
  run,
  usage,
  authMe,
  loading,
  onRefresh,
}) => {
  const nodes = usage?.nodes || [];
  const totalTokens = usage?.total_tokens || 0;
  const totalEstimated = usage?.total_estimated_tokens || 0;
  const totalRequests = usage?.total_requests || 0;
  const totalBudget = nodes.reduce((acc, n) => acc + (n.max_tokens || 0), 0);
  const overallPct = pct(totalTokens, totalBudget);
  const maxNodeTokens = Math.max(1, ...nodes.map((n) => n.used_tokens));
  const tenantQuota = authMe?.tenant_quota || null;

  const nodeNameById = new Map<string, string>();
  for (const nr of run.nodes) {
    nodeNameById.set(nr.id, nr.name);
  }

  return (
    <div className="flex h-full min-h-0 flex-col overflow-y-auto bg-[#f6f8fb] p-5">
      <div className="mb-3.5 flex items-center justify-between">
        <div>
          <h3 className="text-xs font-semibold text-slate-900">Token 与预算消耗审计</h3>
          <p className="mt-0.5 text-[11px] text-slate-500">
            数据实时聚合自 <span className="mono">proxy_tokens</span> 审计表与 Redis Lua 双层预算计数器
          </p>
        </div>
        <button
          type="button"
          onClick={onRefresh}
          disabled={loading}
          className="rounded-lg border border-slate-200 bg-white px-2.5 py-1 text-[11px] font-medium text-slate-600 shadow-sm hover:bg-slate-50 disabled:opacity-50"
        >
          {loading ? "刷新中..." : "刷新用量"}
        </button>
      </div>

      {/* KPI Summary Cards */}
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <div className="rounded-xl border border-slate-200 bg-white p-3.5 shadow-sm">
          <div className="text-[11px] text-slate-500">总消耗 Tokens</div>
          <div className="mono mt-1 text-lg font-bold text-slate-900">
            {totalTokens.toLocaleString()}
          </div>
          <div className="mt-0.5 text-[10px] text-slate-400">
            预算上限 {totalBudget > 0 ? totalBudget.toLocaleString() : "—"}
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-3.5 shadow-sm">
          <div className="text-[11px] text-slate-500">字符估算回退 Tokens</div>
          <div className="mono mt-1 text-lg font-bold text-indigo-700">
            {totalEstimated.toLocaleString()}
          </div>
          <div className="mt-0.5 text-[10px] text-slate-400">
            上游缺 usage 时按 ceil(chars/3.5)
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-3.5 shadow-sm">
          <div className="text-[11px] text-slate-500">Model Proxy 请求数</div>
          <div className="mono mt-1 text-lg font-bold text-slate-900">
            {totalRequests.toLocaleString()}
          </div>
          <div className="mt-0.5 text-[10px] text-slate-400">
            租户：{usage?.tenant_id || run.tenant_id || "default"}
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-3.5 shadow-sm">
          <div className="text-[11px] text-slate-500">任务预算使用率</div>
          <div className="mono mt-1 text-lg font-bold text-slate-900">
            {totalBudget > 0 ? `${overallPct}%` : "0%"}
          </div>
          <div className="mt-1.5 h-1.5 w-full overflow-hidden rounded-full bg-slate-100">
            <div
              className={`h-full rounded-full transition-all ${barColor(overallPct)}`}
              style={{ width: `${overallPct}%` }}
            />
          </div>
        </div>
      </div>

      {/* Tenant Quota Banner */}
      {tenantQuota && (
        <div className="mt-3.5 rounded-xl border border-indigo-200/80 bg-white p-4 shadow-sm">
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
            <div className="flex items-center gap-2">
              <span className="font-semibold text-slate-800">
                租户配额（{tenantQuota.name} · <span className="mono">{tenantQuota.tenant_id}</span>）
              </span>
              <span
                className={`rounded-full px-2 py-0.5 text-[10px] font-medium ${
                  tenantQuota.enabled
                    ? "bg-emerald-50 text-emerald-700 ring-1 ring-emerald-200"
                    : "bg-rose-50 text-rose-700 ring-1 ring-rose-200"
                }`}
              >
                {tenantQuota.enabled ? "配额生效中" : "已停用"}
              </span>
            </div>
            <span className="mono text-[11px] text-slate-500">
              Tokens {tenantQuota.used_tokens.toLocaleString()} / {tenantQuota.max_tokens.toLocaleString()} ·
              Requests {tenantQuota.used_requests.toLocaleString()} / {tenantQuota.max_requests.toLocaleString()}
            </span>
          </div>
          <div className="mt-2 grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div>
              <div className="mb-1 flex justify-between text-[10px] text-slate-500">
                <span>租户 Token 配额</span>
                <span className="mono">{pct(tenantQuota.used_tokens, tenantQuota.max_tokens)}%</span>
              </div>
              <div className="h-2 w-full overflow-hidden rounded-full bg-slate-100">
                <div
                  className={`h-full rounded-full ${barColor(pct(tenantQuota.used_tokens, tenantQuota.max_tokens))}`}
                  style={{ width: `${pct(tenantQuota.used_tokens, tenantQuota.max_tokens)}%` }}
                />
              </div>
            </div>
            <div>
              <div className="mb-1 flex justify-between text-[10px] text-slate-500">
                <span>租户请求配额</span>
                <span className="mono">{pct(tenantQuota.used_requests, tenantQuota.max_requests)}%</span>
              </div>
              <div className="h-2 w-full overflow-hidden rounded-full bg-slate-100">
                <div
                  className={`h-full rounded-full ${barColor(pct(tenantQuota.used_requests, tenantQuota.max_requests))}`}
                  style={{ width: `${pct(tenantQuota.used_requests, tenantQuota.max_requests)}%` }}
                />
              </div>
            </div>
          </div>
        </div>
      )}

      {/* Per-Node Distribution Bars */}
      <div className="mt-3.5 rounded-xl border border-slate-200 bg-white p-4 shadow-sm">
        <div className="mb-3 flex items-center justify-between">
          <span className="text-xs font-semibold text-slate-800">各节点 Token 分布与预算水位</span>
          <span className="text-[10px] text-slate-400">按节点实际派发（含返工累计）统计</span>
        </div>

        {nodes.length === 0 ? (
          <div className="py-6 text-center text-xs text-slate-400">暂无节点用量记录</div>
        ) : (
          <div className="space-y-3">
            {nodes.map((n) => {
              const share = totalTokens > 0 ? Math.round((n.used_tokens / totalTokens) * 1000) / 10 : 0;
              const relWidth = n.used_tokens > 0 ? Math.max(4, Math.round((n.used_tokens / maxNodeTokens) * 100)) : 0;
              const budgetRatio = pct(n.used_tokens, n.max_tokens);
              const displayName = nodeNameById.get(n.node_id) || n.node_key;

              return (
                <div key={n.node_id} className="rounded-lg border border-slate-100 bg-slate-50/70 p-3">
                  <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
                    <div className="flex items-center gap-2">
                      <span className="font-semibold text-slate-800">{displayName}</span>
                      <span className="rounded bg-white px-1.5 py-0.5 text-[10px] text-slate-500 ring-1 ring-slate-200">
                        {NODE_TYPE_ZH[n.node_type] || n.node_type} · {HARNESS_ZH[n.harness] || n.harness}
                      </span>
                      <span className="mono text-[10px] text-slate-400">派发 {n.dispatches} 次</span>
                    </div>
                    <div className="mono flex items-center gap-2 text-[11px]">
                      <span className="font-semibold text-slate-900">
                        {n.used_tokens.toLocaleString()} tok
                      </span>
                      <span className="text-slate-400">
                        ({share}% · 请求 {n.used_requests}/{n.max_requests || "—"})
                      </span>
                    </div>
                  </div>

                  {/* Relative share bar */}
                  <div className="mt-2 h-2 w-full overflow-hidden rounded-full bg-slate-200/70">
                    <div
                      className={`h-full rounded-full transition-all ${
                        n.node_type === "review"
                          ? "bg-purple-500"
                          : n.node_type === "verify"
                          ? "bg-emerald-500"
                          : "bg-indigo-500"
                      }`}
                      style={{ width: `${relWidth}%` }}
                    />
                  </div>

                  {n.max_tokens > 0 && (
                    <div className="mt-1.5 flex items-center justify-between text-[10px] text-slate-500">
                      <span>预算配额：{n.used_tokens.toLocaleString()} / {n.max_tokens.toLocaleString()}</span>
                      <span className={budgetRatio >= 90 ? "font-semibold text-rose-600" : ""}>
                        已用 {budgetRatio}%
                      </span>
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        )}
      </div>

      {/* Audit Detail Table */}
      {nodes.length > 0 && (
        <div className="mt-3.5 overflow-hidden rounded-xl border border-slate-200 bg-white shadow-sm">
          <table className="w-full text-left text-[11px]">
            <thead className="border-b border-slate-200 bg-slate-50 text-slate-500">
              <tr>
                <th className="px-3.5 py-2 font-medium">节点</th>
                <th className="px-3 py-2 font-medium">底座</th>
                <th className="px-3 py-2 text-right font-medium">派发数</th>
                <th className="px-3 py-2 text-right font-medium">实耗 Tokens</th>
                <th className="px-3 py-2 text-right font-medium">估算 Tokens</th>
                <th className="px-3 py-2 text-right font-medium">请求数 / 上限</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {nodes.map((n) => (
                <tr key={n.node_id} className="hover:bg-slate-50/70">
                  <td className="px-3.5 py-2 font-medium text-slate-800">
                    {nodeNameById.get(n.node_id) || n.node_key}
                  </td>
                  <td className="px-3 py-2 text-slate-600">{HARNESS_ZH[n.harness] || n.harness}</td>
                  <td className="mono px-3 py-2 text-right text-slate-600">{n.dispatches}</td>
                  <td className="mono px-3 py-2 text-right font-semibold text-slate-900">
                    {n.used_tokens.toLocaleString()}
                  </td>
                  <td className="mono px-3 py-2 text-right text-indigo-700">
                    {n.estimated_tokens.toLocaleString()}
                  </td>
                  <td className="mono px-3 py-2 text-right text-slate-600">
                    {n.used_requests} / {n.max_requests || "—"}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
};
