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

export function loadStoredEventCursor(runId: string): number {
  try {
    const raw = sessionStorage.getItem(`rg_last_event_${runId}`);
    const parsed = raw ? Number(raw) : 0;
    return Number.isFinite(parsed) && parsed > 0 ? parsed : 0;
  } catch {
    return 0;
  }
}

export function saveStoredEventCursor(runId: string, eventId: number): void {
  try {
    sessionStorage.setItem(`rg_last_event_${runId}`, String(eventId));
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
  initialCursor: number,
  handlers: StreamHandlers,
  signal: AbortSignal
): void {
  let cursor = Math.max(initialCursor, loadStoredEventCursor(runId));

  const parseSseBlock = (block: string) => {
    let evId: number | null = null;
    const dataLines: string[] = [];
    for (const line of block.split("\n")) {
      if (!line || line.startsWith(":")) continue;
      if (line.startsWith("id:")) {
        const parsed = Number(line.slice(3).trim());
        if (Number.isFinite(parsed)) evId = parsed;
      } else if (line.startsWith("data:")) {
        dataLines.push(line.slice(5).trimStart());
      }
    }
    if (dataLines.length === 0) return;
    try {
      const frame = JSON.parse(dataLines.join("\n")) as RunEventFrame;
      const resolvedId = Number(frame.event_id || evId || 0);
      if (resolvedId > cursor) {
        cursor = resolvedId;
        saveStoredEventCursor(runId, cursor);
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
        if (cursor > 0) headers["Last-Event-ID"] = String(cursor);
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
