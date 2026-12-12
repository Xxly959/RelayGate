import { useCallback, useEffect, useMemo, useState } from "react";
import {
  clearAuthToken,
  clearStoredEventCursor,
  connectRunEventStream,
  createRun,
  fetchAuthMe,
  fetchRun,
  fetchRunArtifacts,
  fetchRunners,
  fetchRuns,
  fetchRunUsage,
  fetchTemplates,
  loadStoredEventCursor,
  loginAuth,
  postNodeAction,
  saveAuthToken,
} from "./api";
import { AuthModal } from "./components/AuthModal";
import type { DiffFocusTarget } from "./components/DiffViewer";
import { EvidencePanel } from "./components/EvidencePanel";
import { RunSidebar } from "./components/RunSidebar";
import { StreamPane, type CenterTab } from "./components/StreamPane";
import type {
  AuthMeResponse,
  CreateRunPayload,
  RunArtifactsResponse,
  RunEventFrame,
  RunnerInfo,
  RunUsageResponse,
  WorkflowRun,
  WorkflowTemplate,
} from "./types";

export default function App() {
  const [templates, setTemplates] = useState<WorkflowTemplate[]>([]);
  const [runs, setRuns] = useState<WorkflowRun[]>([]);
  const [runners, setRunners] = useState<RunnerInfo[]>([]);
  const [selectedRunId, setSelectedRunId] = useState<string>(() => {
    try {
      return sessionStorage.getItem("rg_selected_run") || "";
    } catch {
      return "";
    }
  });
  const [selectedRun, setSelectedRun] = useState<WorkflowRun | null>(null);
  const [events, setEvents] = useState<RunEventFrame[]>([]);
  const [sseStatus, setSseStatus] = useState<"connecting" | "live" | "reconnecting" | "closed">(
    "closed"
  );
  const [lastEventId, setLastEventId] = useState<number>(0);

  // Full-stack console enhancements: DAG / Diff / Cost tabs + Auth state
  const [activeTab, setActiveTab] = useState<CenterTab>("dag");
  const [usage, setUsage] = useState<RunUsageResponse | null>(null);
  const [usageLoading, setUsageLoading] = useState(false);
  const [artifacts, setArtifacts] = useState<RunArtifactsResponse | null>(null);
  const [artifactsLoading, setArtifactsLoading] = useState(false);
  const [diffFocusTarget, setDiffFocusTarget] = useState<DiffFocusTarget | null>(null);

  const [authMe, setAuthMe] = useState<AuthMeResponse | null>(null);
  const [authRequired, setAuthRequired] = useState(false);

  const refreshAuth = useCallback(async () => {
    try {
      const me = await fetchAuthMe();
      setAuthMe(me);
      setAuthRequired(false);
    } catch (err) {
      const status = (err as Error & { status?: number })?.status;
      if (status === 401) {
        setAuthRequired(true);
      }
    }
  }, []);

  const clearStaleRun = useCallback((staleId: string) => {
    try {
      sessionStorage.removeItem("rg_selected_run");
      sessionStorage.removeItem(`rg_events_${staleId}`);
      clearStoredEventCursor(staleId);
    } catch {
      // ignore
    }
    setSelectedRunId("");
    setSelectedRun(null);
    setEvents([]);
    setLastEventId(0);
    setUsage(null);
    setArtifacts(null);
    setSseStatus("closed");
  }, []);

  const refreshLists = useCallback(async () => {
    if (authRequired) return;
    try {
      const [tpls, runList, runnerList] = await Promise.all([
        fetchTemplates(),
        fetchRuns(),
        fetchRunners(),
      ]);
      setTemplates(tpls);
      setRuns(runList);
      setRunners(runnerList);
      if (selectedRunId && !runList.some((r) => r.id === selectedRunId)) {
        clearStaleRun(selectedRunId);
      } else if (!selectedRunId && runList.length > 0) {
        setSelectedRunId(runList[0].id);
      }
    } catch (err) {
      const status = (err as Error & { status?: number })?.status;
      if (status === 401) {
        setAuthRequired(true);
      }
    }
  }, [selectedRunId, clearStaleRun, authRequired]);

  const refreshRunExtras = useCallback(async (runId: string) => {
    if (!runId) {
      setUsage(null);
      setArtifacts(null);
      return;
    }
    setUsageLoading(true);
    setArtifactsLoading(true);
    try {
      const [u, a] = await Promise.all([
        fetchRunUsage(runId).catch(() => null),
        fetchRunArtifacts(runId).catch(() => null),
      ]);
      setUsage(u);
      setArtifacts(a);
    } finally {
      setUsageLoading(false);
      setArtifactsLoading(false);
    }
  }, []);

  const refreshSelectedRun = useCallback(
    async (runId: string) => {
      if (!runId) {
        setSelectedRun(null);
        return;
      }
      try {
        const detail = await fetchRun(runId);
        setSelectedRun(detail);
        setRuns((prev) => prev.map((r) => (r.id === detail.id ? detail : r)));
        void refreshRunExtras(runId);
      } catch {
        // ignore transient error
      }
    },
    [refreshRunExtras]
  );

  useEffect(() => {
    void refreshAuth();
  }, [refreshAuth]);

  useEffect(() => {
    if (authRequired) return;
    void refreshLists();
    const timer = setInterval(() => void refreshLists(), 2500);
    return () => clearInterval(timer);
  }, [refreshLists, authRequired]);

  useEffect(() => {
    if (!selectedRunId || authRequired) {
      if (!selectedRunId) {
        setSelectedRun(null);
        setEvents([]);
        setLastEventId(0);
        setUsage(null);
        setArtifacts(null);
      }
      setSseStatus("closed");
      return;
    }
    try {
      sessionStorage.setItem("rg_selected_run", selectedRunId);
    } catch {
      // ignore
    }
    const storedCursor = loadStoredEventCursor(selectedRunId);
    setEvents(() => {
      try {
        const cached = sessionStorage.getItem(`rg_events_${selectedRunId}`);
        if (!cached) return [];
        const parsed = JSON.parse(cached) as RunEventFrame[];
        // Keep cached frames only if compatible with per-run run_seq cursor (or legacy migration)
        return Array.isArray(parsed) ? parsed : [];
      } catch {
        return [];
      }
    });
    setLastEventId(storedCursor.runSeq);
    void refreshSelectedRun(selectedRunId);

    const ctrl = new AbortController();
    connectRunEventStream(
      selectedRunId,
      storedCursor,
      {
        onEvent: (frame) => {
          setEvents((prev) => {
            if (
              prev.some((p) =>
                p.run_seq && frame.run_seq
                  ? p.run_seq === frame.run_seq
                  : p.event_id === frame.event_id
              )
            ) {
              return prev;
            }
            const next = [...prev, frame];
            try {
              sessionStorage.setItem(`rg_events_${selectedRunId}`, JSON.stringify(next.slice(-500)));
            } catch {
              // ignore quota error
            }
            return next;
          });
          setLastEventId((cur) => Math.max(cur, frame.run_seq || frame.event_id));
          if (frame.event_type.startsWith("node.") || frame.event_type.startsWith("run.")) {
            void refreshSelectedRun(selectedRunId);
          }
        },
        onStatusChange: (status) => setSseStatus(status),
        onNotFound: () => clearStaleRun(selectedRunId),
      },
      ctrl.signal
    );

    return () => ctrl.abort();
  }, [selectedRunId, refreshSelectedRun, clearStaleRun, authRequired]);

  const handleLogin = async (username: string, password: string) => {
    const res = await loginAuth(username, password);
    saveAuthToken(res.access_token);
    setAuthRequired(false);
    await refreshAuth();
    await refreshLists();
  };

  const handleLogout = () => {
    clearAuthToken();
    setAuthMe(null);
    setAuthRequired(true);
  };

  const handleCreateRun = async (payload: CreateRunPayload) => {
    const created = await createRun(payload);
    setRuns((prev) => [created, ...prev]);
    setSelectedRunId(created.id);
    setSelectedRun(created);
  };

  const handleApprove = async (nodeKey: string, reason: string) => {
    if (!selectedRunId) return;
    const updated = await postNodeAction(selectedRunId, nodeKey, "approve", reason);
    setSelectedRun(updated);
    await refreshLists();
  };

  const handleReject = async (nodeKey: string, reason: string) => {
    if (!selectedRunId) return;
    const updated = await postNodeAction(selectedRunId, nodeKey, "reject", reason);
    setSelectedRun(updated);
    await refreshLists();
  };

  const handleUnknownAction = async (
    nodeKey: string,
    action: "redispatch" | "mark-failed" | "cancel"
  ) => {
    if (!selectedRunId) return;
    const updated = await postNodeAction(selectedRunId, nodeKey, action, `人工操作:${action}`);
    setSelectedRun(updated);
    await refreshLists();
  };

  const handleJumpToFinding = useCallback((file: string, line?: number | null) => {
    setActiveTab("diff");
    setDiffFocusTarget({ file, line: line ?? null, nonce: Date.now() });
  }, []);

  const selectedTemplate = useMemo(() => {
    if (!selectedRun) return null;
    return (
      templates.find((t) => t.id === selectedRun.template_id) ||
      templates.find(
        (t) =>
          t.name === selectedRun.template_name && t.version === selectedRun.template_version
      ) ||
      null
    );
  }, [selectedRun, templates]);

  const onlineCount = runners.filter((r) => r.online).length;

  return (
    <div className="flex h-screen w-screen flex-col overflow-hidden bg-[#f6f8fb] text-slate-900">
      {authRequired && <AuthModal onLogin={handleLogin} />}

      <header className="flex h-13 shrink-0 items-center justify-between border-b border-slate-200 bg-white px-5 py-2.5">
        <div className="flex items-center gap-3">
          <div className="flex h-7 w-7 items-center justify-center rounded-lg bg-indigo-600 text-xs font-bold text-white shadow-sm">
            RG
          </div>
          <div className="flex items-baseline gap-2.5">
            <span className="text-sm font-bold tracking-tight text-slate-900">RelayGate</span>
            <span className="text-xs text-slate-500">分布式多底座 Agent 编排控制台</span>
          </div>
        </div>
        <div className="flex items-center gap-3 text-xs">
          {authMe?.auth_enabled && authMe.authenticated && (
            <div className="flex items-center gap-2 rounded-full border border-indigo-200 bg-indigo-50/70 px-3 py-1 text-[11px] text-indigo-800">
              <span className="font-semibold">{authMe.username}</span>
              <span className="mono text-[10px] text-indigo-600">
                {authMe.role} · {authMe.tenant_id}
              </span>
              <button
                type="button"
                onClick={handleLogout}
                className="ml-1 rounded bg-white px-1.5 py-0.5 text-[10px] font-medium text-slate-600 hover:text-rose-600"
              >
                退出
              </button>
            </div>
          )}
          <span className="inline-flex items-center gap-1.5 rounded-full bg-slate-100 px-3 py-1 font-medium text-slate-700">
            <span className={`h-2 w-2 rounded-full ${onlineCount > 0 ? "bg-emerald-500" : "bg-slate-400"}`} />
            在线执行机：{onlineCount}
          </span>
          <a href="/metrics" target="_blank" rel="noreferrer" className="rounded-lg border border-slate-200 px-2.5 py-1 text-[11px] font-medium text-slate-600 hover:bg-slate-50">
            Prometheus 指标
          </a>
        </div>
      </header>

      <div className="grid min-h-0 flex-1 grid-cols-[316px_1fr_360px] overflow-hidden">
        <RunSidebar
          templates={templates}
          runs={runs}
          selectedRunId={selectedRunId}
          onSelectRun={setSelectedRunId}
          onCreateRun={handleCreateRun}
        />
        <StreamPane
          run={selectedRun}
          template={selectedTemplate}
          events={events}
          sseStatus={sseStatus}
          lastEventId={lastEventId}
          activeTab={activeTab}
          onTabChange={setActiveTab}
          usage={usage}
          usageLoading={usageLoading}
          onRefreshUsage={() => void (selectedRunId && refreshRunExtras(selectedRunId))}
          artifacts={artifacts}
          artifactsLoading={artifactsLoading}
          onRefreshArtifacts={() => void (selectedRunId && refreshRunExtras(selectedRunId))}
          diffFocusTarget={diffFocusTarget}
          authMe={authMe}
          onUnknownAction={handleUnknownAction}
        />
        <EvidencePanel
          run={selectedRun}
          runners={runners}
          onApprove={handleApprove}
          onReject={handleReject}
          onUnknownAction={handleUnknownAction}
          onJumpToFinding={handleJumpToFinding}
        />
      </div>
    </div>
  );
}
