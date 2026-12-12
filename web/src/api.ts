import type {
  AuthMeResponse,
  CreateRunPayload,
  LoginResponse,
  RunArtifactsResponse,
  RunEventFrame,
  RunnerInfo,
  RunUsageResponse,
  WorkflowRun,
  WorkflowTemplate,
} from "./types";

const AUTH_TOKEN_KEY = "rg_access_token";

export function loadAuthToken(): string {
  try {
    return sessionStorage.getItem(AUTH_TOKEN_KEY) || "";
  } catch {
    return "";
  }
}

export function saveAuthToken(token: string): void {
  try {
    if (token) {
      sessionStorage.setItem(AUTH_TOKEN_KEY, token);
    } else {
      sessionStorage.removeItem(AUTH_TOKEN_KEY);
    }
  } catch {
    // ignore storage errors
  }
}

export function clearAuthToken(): void {
  saveAuthToken("");
}

function withAuthHeaders(headers?: HeadersInit): Record<string, string> {
  const out: Record<string, string> = {};
  if (headers) {
    if (headers instanceof Headers) {
      headers.forEach((v, k) => {
        out[k] = v;
      });
    } else if (Array.isArray(headers)) {
      for (const [k, v] of headers) out[k] = v;
    } else {
      Object.assign(out, headers);
    }
  }
  const tok = loadAuthToken();
  if (tok && !out.Authorization) {
    out.Authorization = `Bearer ${tok}`;
  }
  return out;
}

function newIdempotencyKey(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `idem_${Date.now()}_${Math.random().toString(16).slice(2)}`;
}

async function apiJson<T>(url: string, init?: RequestInit): Promise<T> {
  const resp = await fetch(url, {
    ...init,
    headers: withAuthHeaders(init?.headers),
  });
  if (!resp.ok) {
    let msg = `${resp.status} ${resp.statusText}`;
    try {
      const err = (await resp.json()) as { detail?: unknown };
      if (err?.detail) {
        msg = typeof err.detail === "string" ? err.detail : JSON.stringify(err.detail);
      }
    } catch {
      // ignore parse failure
    }
    const errObj = new Error(msg) as Error & { status?: number };
    errObj.status = resp.status;
    throw errObj;
  }
  return (await resp.json()) as T;
}

export async function fetchAuthMe(): Promise<AuthMeResponse> {
  return apiJson<AuthMeResponse>("/api/auth/me");
}

export async function loginAuth(username: string, password: string): Promise<LoginResponse> {
  return apiJson<LoginResponse>("/api/auth/login", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ username, password }),
  });
}

export async function fetchRunUsage(runId: string): Promise<RunUsageResponse> {
  return apiJson<RunUsageResponse>(`/api/runs/${encodeURIComponent(runId)}/usage`);
}

export async function fetchRunArtifacts(runId: string): Promise<RunArtifactsResponse> {
  return apiJson<RunArtifactsResponse>(`/api/runs/${encodeURIComponent(runId)}/artifacts`);
}

export async function fetchTemplates(): Promise<WorkflowTemplate[]> {
  return apiJson<WorkflowTemplate[]>("/api/templates");
}

export async function fetchRuns(): Promise<WorkflowRun[]> {
  return apiJson<WorkflowRun[]>("/api/runs");
}

export async function fetchRun(runId: string): Promise<WorkflowRun> {
  return apiJson<WorkflowRun>(`/api/runs/${encodeURIComponent(runId)}`);
}

export async function fetchRunners(): Promise<RunnerInfo[]> {
  return apiJson<RunnerInfo[]>("/api/runners");
}

export async function createRun(payload: CreateRunPayload, key?: string): Promise<WorkflowRun> {
  return apiJson<WorkflowRun>("/api/runs", {
    method: "POST",
    headers: { "Content-Type": "application/json", "Idempotency-Key": key || newIdempotencyKey() },
    body: JSON.stringify(payload),
  });
}

export async function postNodeAction(
  runId: string,
  nodeKey: string,
  action: "approve" | "reject" | "redispatch" | "cancel" | "mark-failed",
  reason: string,
  key?: string
): Promise<WorkflowRun> {
  const url = `/api/runs/${encodeURIComponent(runId)}/nodes/${encodeURIComponent(nodeKey)}/${action}`;
  return apiJson<WorkflowRun>(url, {
    method: "POST",
    headers: { "Content-Type": "application/json", "Idempotency-Key": key || newIdempotencyKey() },
    body: JSON.stringify({ reason }),
  });
}

const CURSOR_KEY_PREFIX = "rg_last_cursor_";
const LEGACY_CURSOR_KEY_PREFIX = "rg_last_event_";

export interface StoredEventCursor {
  wire: string;
  runSeq: number;
  isLegacy: boolean;
}

export function formatRunSeqCursor(runSeq: number): string {
  const n = Math.max(0, Math.floor(runSeq));
  return n > 0 ? `rseq:${n}` : "";
}

export function parseCursorRunSeq(raw: string | null | undefined): number {
  if (!raw) return 0;
  const trimmed = raw.trim();
  if (trimmed.startsWith("rseq:")) {
    const parsed = Number(trimmed.slice(5));
    return Number.isFinite(parsed) && parsed > 0 ? Math.floor(parsed) : 0;
  }
  return 0;
}

export function loadStoredEventCursor(runId: string): StoredEventCursor {
  try {
    const v2 = sessionStorage.getItem(`${CURSOR_KEY_PREFIX}${runId}`);
    const v2Seq = parseCursorRunSeq(v2);
    if (v2Seq > 0) {
      return { wire: formatRunSeqCursor(v2Seq), runSeq: v2Seq, isLegacy: false };
    }
    // Migrate legacy global event_id cursor cleanly by tagging as eid:<id> for server-side translation
    const legacyRaw = sessionStorage.getItem(`${LEGACY_CURSOR_KEY_PREFIX}${runId}`);
    const legacyParsed = legacyRaw ? Number(legacyRaw) : 0;
    if (Number.isFinite(legacyParsed) && legacyParsed > 0) {
      return { wire: `eid:${Math.floor(legacyParsed)}`, runSeq: 0, isLegacy: true };
    }
    return { wire: "", runSeq: 0, isLegacy: false };
  } catch {
    return { wire: "", runSeq: 0, isLegacy: false };
  }
}

export function saveStoredEventCursor(runId: string, runSeq: number): void {
  try {
    const wire = formatRunSeqCursor(runSeq);
    if (wire) {
      sessionStorage.setItem(`${CURSOR_KEY_PREFIX}${runId}`, wire);
    }
    sessionStorage.removeItem(`${LEGACY_CURSOR_KEY_PREFIX}${runId}`);
  } catch {
    // ignore storage errors
  }
}

export function clearStoredEventCursor(runId: string): void {
  try {
    sessionStorage.removeItem(`${CURSOR_KEY_PREFIX}${runId}`);
    sessionStorage.removeItem(`${LEGACY_CURSOR_KEY_PREFIX}${runId}`);
  } catch {
    // ignore storage errors
  }
}

export interface StreamHandlers {
  onEvent: (frame: RunEventFrame) => void;
  onStatusChange: (status: "connecting" | "live" | "reconnecting" | "closed") => void;
  onNotFound?: () => void;
  onError?: (err: string) => void;
}

export function connectRunEventStream(
  runId: string,
  initialCursor: StoredEventCursor,
  handlers: StreamHandlers,
  signal: AbortSignal
): void {
  const stored = loadStoredEventCursor(runId);
  let runSeq = Math.max(initialCursor.runSeq, stored.runSeq);
  let wireCursor = runSeq > 0 ? formatRunSeqCursor(runSeq) : initialCursor.wire || stored.wire;

  const parseSseBlock = (block: string) => {
    let headerRunSeq = 0;
    const dataLines: string[] = [];
    for (const line of block.split("\n")) {
      if (!line || line.startsWith(":")) continue;
      if (line.startsWith("id:")) {
        const rawId = line.slice(3).trim();
        const parsedV2 = parseCursorRunSeq(rawId);
        if (parsedV2 > 0) {
          headerRunSeq = parsedV2;
        } else {
          const parsedNum = Number(rawId);
          if (Number.isFinite(parsedNum) && parsedNum > 0) headerRunSeq = Math.floor(parsedNum);
        }
      } else if (line.startsWith("data:")) {
        dataLines.push(line.slice(5).trimStart());
      }
    }
    if (dataLines.length === 0) return;
    try {
      const frame = JSON.parse(dataLines.join("\n")) as RunEventFrame;
      const resolvedSeq = Number(frame.run_seq || headerRunSeq || frame.event_id || 0);
      if (resolvedSeq > runSeq) {
        runSeq = resolvedSeq;
        wireCursor = formatRunSeqCursor(runSeq);
        frame.run_seq = resolvedSeq;
        frame.cursor = wireCursor;
        saveStoredEventCursor(runId, runSeq);
        handlers.onEvent(frame);
      }
    } catch {
      // ignore malformed frame
    }
  };

  const pump = async () => {
    let attempt = 0;
    while (!signal.aborted) {
      handlers.onStatusChange(attempt === 0 ? "connecting" : "reconnecting");
      try {
        const headers: Record<string, string> = withAuthHeaders({ Accept: "text/event-stream" });
        if (wireCursor) headers["Last-Event-ID"] = wireCursor;
        const resp = await fetch(`/api/runs/${encodeURIComponent(runId)}/events`, {
          method: "GET",
          headers,
          signal,
        });
        if (resp.status === 404) {
          handlers.onNotFound?.();
          break;
        }
        if (!resp.ok || !resp.body) throw new Error(`SSE HTTP ${resp.status}`);
        handlers.onStatusChange("live");
        attempt = 0;

        const reader = resp.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        while (!signal.aborted) {
          const { done, value } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true }).replace(/\r\n/g, "\n");
          let splitAt = buffer.indexOf("\n\n");
          while (splitAt !== -1) {
            const block = buffer.slice(0, splitAt);
            buffer = buffer.slice(splitAt + 2);
            parseSseBlock(block);
            splitAt = buffer.indexOf("\n\n");
          }
        }
      } catch (err) {
        if (signal.aborted) break;
        attempt += 1;
        handlers.onError?.(err instanceof Error ? err.message : String(err));
        const waitMs = Math.min(4000, 300 * Math.pow(2, Math.min(attempt, 4)));
        await new Promise((resolve) => setTimeout(resolve, waitMs));
      }
    }
    handlers.onStatusChange("closed");
  };

  void pump();
}
