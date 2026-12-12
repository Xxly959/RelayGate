export type HarnessKind = "mock" | "pi" | "dsh";

export interface TemplateNodeSpec {
  key: string;
  type: "agent" | "verify" | "review" | "approval";
  name: string;
  depends_on: string[];
  workdir_subdir: string;
  harness?: string | null;
  rework_target?: string | null;
  max_tokens?: number;
  max_requests?: number;
}

export interface WorkflowTemplate {
  id: string;
  name: string;
  version: number;
  description: string;
  max_rework_rounds: number;
  nodes: TemplateNodeSpec[];
  created_at: string;
}

export interface EvidenceRef {
  kind: "file" | "command" | "artifact" | "hash";
  ref: string;
  line?: number | null;
  fingerprint?: string | null;
  excerpt?: string;
}

export interface ReviewFinding {
  severity: "critical" | "major" | "minor" | "info";
  file: string;
  line?: number | null;
  message: string;
  evidence_ref?: EvidenceRef | null;
}

export interface ReviewVerdict {
  verdict: "pass" | "block";
  summary: string;
  findings: ReviewFinding[];
}

export interface VerifyResultItem {
  command: string;
  exit_code: number;
  stdout_tail: string;
  stderr_tail: string;
  timed_out: boolean;
  artifact_hashes_intact: boolean;
  polluted_artifacts: string[];
}

export interface NodeRun {
  id: string;
  run_id: string;
  node_key: string;
  node_type: "agent" | "verify" | "review" | "approval";
  name: string;
  workdir_subdir: string;
  harness: string;
  state: string;
  attempt: number;
  fencing_token: number;
  active_dispatch_id: string | null;
  lease_owner: string | null;
  lease_expires_at: string | null;
  handoff_in_json: Record<string, unknown> | null;
  output_json: Record<string, unknown> | null;
  review_verdict_json: ReviewVerdict | null;
  verify_results_json: VerifyResultItem[] | null;
  error: string;
  started_at: string | null;
  completed_at: string | null;
  updated_at: string;
}

export interface WorkflowRun {
  id: string;
  tenant_id?: string;
  template_id: string;
  template_name: string;
  template_version: number;
  objective: string;
  acceptance_criteria: string[];
  workspace_dir: string;
  state: string;
  rework_round: number;
  max_rework_rounds: number;
  harness_overrides: Record<string, unknown>;
  error: string;
  created_at: string;
  updated_at: string;
  completed_at: string | null;
  nodes: NodeRun[];
}

export interface RunEventFrame {
  event_id: number;
  run_seq: number;
  cursor?: string;
  run_id: string;
  node_id: string;
  dispatch_id: string;
  seq: number;
  event_type: string;
  payload: Record<string, unknown>;
  created_at: string;
}

export interface RunnerInfo {
  runner_id: string;
  host: string;
  hub_instance_id: string;
  harnesses: string[];
  sandbox_mode: string;
  max_concurrent: number;
  busy: number;
  online: boolean;
  last_heartbeat_at: string;
}

export interface CreateRunPayload {
  template_name: string;
  template_version: number;
  objective: string;
  acceptance_criteria: string[];
  draft_harness: HarnessKind;
  review_harness: HarnessKind;
  node_scenario_overrides?: Record<string, string>;
}

export const STATE_ZH: Record<string, string> = {
  pending: "待执行",
  queued: "排队中",
  running: "执行中",
  unknown: "未知隔离",
  waiting_human: "待人工签收",
  succeeded: "已完成",
  failed: "已失败",
  rework: "返工中",
  blocked: "已阻断",
  cancelled: "已取消",
};

export const NODE_TYPE_ZH: Record<string, string> = {
  agent: "执行节点",
  verify: "确定性校验",
  review: "只读复核",
  approval: "人工签收",
};

export const HARNESS_ZH: Record<string, string> = {
  mock: "内置模拟",
  pi: "Pi 代理",
  dsh: "DeepSeek ACP",
  verify: "校验执行器",
  human: "人工门禁",
  stub: "通信桩",
};

export const TEMPLATE_ZH: Record<string, string> = {
  "standard-delivery": "标准交付流水线",
  "parallel-review": "并行双审流水线",
  "multi-module-delivery": "多模块并行交付",
};

export const SEVERITY_ZH: Record<string, string> = {
  critical: "严重",
  major: "重要",
  minor: "次要",
  info: "提示",
};

export interface NodeUsageItem {
  node_id: string;
  node_key: string;
  node_type: string;
  harness: string;
  used_tokens: number;
  estimated_tokens: number;
  used_requests: number;
  max_tokens: number;
  max_requests: number;
  dispatches: number;
}

export interface RunUsageResponse {
  run_id: string;
  tenant_id: string;
  total_tokens: number;
  total_estimated_tokens: number;
  total_requests: number;
  nodes: NodeUsageItem[];
}

export interface DiffLineItem {
  type: "hunk" | "add" | "del" | "ctx";
  old_line: number | null;
  new_line: number | null;
  text: string;
}

export interface ArtifactFinding {
  reviewer_node: string;
  reviewer_name: string;
  severity: "critical" | "major" | "minor" | "info" | string;
  file: string;
  line?: number | null;
  message: string;
  evidence_ref?: EvidenceRef | null;
}

export interface ArtifactFileItem {
  path: string;
  status: "added" | "modified" | "deleted" | string;
  sha256: string;
  node_key: string;
  node_name: string;
  attempt: number;
  size_bytes: number;
  truncated: boolean;
  content: string | null;
  diff_lines: DiffLineItem[];
  findings: ArtifactFinding[];
}

export interface RunArtifactsResponse {
  run_id: string;
  workspace_dir: string;
  files: ArtifactFileItem[];
}

export interface TenantQuotaInfo {
  tenant_id: string;
  name: string;
  max_tokens: number;
  max_requests: number;
  used_tokens: number;
  used_requests: number;
  enabled: boolean;
}

export interface AuthMeResponse {
  auth_enabled: boolean;
  username: string;
  role: string;
  tenant_id: string;
  authenticated: boolean;
  tenant_quota: TenantQuotaInfo | null;
}

export interface LoginResponse {
  access_token: string;
  token_type: string;
  expires_in: number;
  user: {
    username: string;
    role: string;
    tenant_id: string;
  };
}
