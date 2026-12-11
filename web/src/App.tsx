import { useCallback, useEffect, useState } from "react";
import {
  connectRunEventStream,
  createRun,
  fetchRun,
  fetchRunners,
  fetchRuns,
  fetchTemplates,
  loadStoredEventCursor,
  postNodeAction,
} from "./api";
import { EvidencePanel } from "./components/EvidencePanel";
import { RunSidebar } from "./components/RunSidebar";
import { StreamPane } from "./components/StreamPane";
import type {
  CreateRunPayload,
  RunEventFrame,
  RunnerInfo,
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

  const clearStaleRun = useCallback((staleId: string) => {
    try {
      sessionStorage.removeItem("rg_selected_run");
      sessionStorage.removeItem(`rg_events_${staleId}`);
      sessionStorage.removeItem(`rg_last_event_${staleId}`);
    } catch {
      // ignore
    }
    setSelectedRunId("");
    setSelectedRun(null);
    setEvents([]);
    setLastEventId(0);
    setSseStatus("closed");
  }, []);

  const refreshLists = useCallback(async () => {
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
    } catch {
      // keep polling silently
    }
  }, [selectedRunId, clearStaleRun]);

  const refreshSelectedRun = useCallback(async (runId: string) => {
    if (!runId) {
      setSelectedRun(null);
      return;
    }
    try {
      const detail = await fetchRun(runId);
      setSelectedRun(detail);
      setRuns((prev) => prev.map((r) => (r.id === detail.id ? detail : r)));
    } catch {
      // ignore transient error
    }
  }, []);

  useEffect(() => {
    void refreshLists();
    const timer = setInterval(() => void refreshLists(), 2500);
    return () => clearInterval(timer);
  }, [refreshLists]);

  useEffect(() => {
    if (!selectedRunId) {
      setSelectedRun(null);
      setEvents([]);
      setLastEventId(0);
      setSseStatus("closed");
      return;
    }
    try {
      sessionStorage.setItem("rg_selected_run", selectedRunId);
    } catch {
      // ignore
    }
    setEvents(() => {
      try {
        const cached = sessionStorage.getItem(`rg_events_${selectedRunId}`);
        return cached ? (JSON.parse(cached) as RunEventFrame[]) : [];
      } catch {
        return [];
      }
    });
    const storedCursor = loadStoredEventCursor(selectedRunId);
    setLastEventId(storedCursor);
    void refreshSelectedRun(selectedRunId);

    const ctrl = new AbortController();
    connectRunEventStream(
      selectedRunId,
      storedCursor,
      {
        onEvent: (frame) => {
          setEvents((prev) => {
            if (prev.some((p) => p.event_id === frame.event_id)) return prev;
            const next = [...prev, frame];
            try {
              sessionStorage.setItem(`rg_events_${selectedRunId}`, JSON.stringify(next.slice(-500)));
            } catch {
              // ignore quota error
            }
            return next;
          });
          setLastEventId((cur) => Math.max(cur, frame.event_id));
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
  }, [selectedRunId, refreshSelectedRun, clearStaleRun]);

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

  const onlineCount = runners.filter((r) => r.online).length;

  return (
    <div className="flex h-screen w-screen flex-col overflow-hidden bg-[#f6f8fb] text-slate-900">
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
        <RunSidebar templates={templates} runs={runs} selectedRunId={selectedRunId} onSelectRun={setSelectedRunId} onCreateRun={handleCreateRun} />
        <StreamPane run={selectedRun} events={events} sseStatus={sseStatus} lastEventId={lastEventId} onUnknownAction={handleUnknownAction} />
        <EvidencePanel run={selectedRun} runners={runners} onApprove={handleApprove} onReject={handleReject} onUnknownAction={handleUnknownAction} />
      </div>
    </div>
  );
}
