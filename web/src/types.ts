export type HarnessKind = "mock" | "pi" | "dsh";

export interface TemplateNodeSpec {
  key: string;
  type: "agent" | "verify" | "review" | "approval";
  name: string;
  depends_on: string[];
  workdir_subdir: string;
  harness?: string | null;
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
