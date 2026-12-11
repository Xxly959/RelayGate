import React, { useEffect, useMemo, useRef, useState } from "react";
import {
  HARNESS_ZH,
  NODE_TYPE_ZH,
  STATE_ZH,
  type NodeRun,
  type RunUsageResponse,
  type TemplateNodeSpec,
  type WorkflowRun,
  type WorkflowTemplate,
} from "../types";

interface DagGraphProps {
  run: WorkflowRun;
  template: WorkflowTemplate | null;
  usage: RunUsageResponse | null;
  onJumpToStream?: (nodeId: string) => void;
  onJumpToDiff?: () => void;
  onUnknownAction?: (nodeKey: string, action: "redispatch" | "mark-failed" | "cancel") => Promise<void>;
}

interface Point {
  x: number;
  y: number;
}

const NODE_W = 216;
const NODE_H = 104;
const COL_GAP = 72;
const ROW_GAP = 36;
const PAD_X = 44;
const PAD_TOP = 64;

const STATE_CARD_STYLE: Record<
  string,
  { border: string; bg: string; badge: string; dot: string; ring: string }
> = {
  pending: {
    border: "border-slate-200",
    bg: "bg-white",
    badge: "bg-slate-100 text-slate-600",
    dot: "bg-slate-300",
    ring: "",
  },
  queued: {
    border: "border-indigo-300",
    bg: "bg-indigo-50/40",
    badge: "bg-indigo-100 text-indigo-700",
    dot: "bg-indigo-500",
    ring: "",
  },
  running: {
    border: "border-sky-400",
    bg: "bg-sky-50/60",
    badge: "bg-sky-100 text-sky-700",
    dot: "bg-sky-500 animate-pulse",
    ring: "ring-2 ring-sky-200/90 shadow-md shadow-sky-100",
  },
  unknown: {
    border: "border-amber-400",
    bg: "bg-amber-50/70",
    badge: "bg-amber-100 text-amber-800",
    dot: "bg-amber-500 animate-pulse",
    ring: "ring-2 ring-amber-200",
  },
  waiting_human: {
    border: "border-amber-400",
    bg: "bg-amber-50/60",
    badge: "bg-amber-100 text-amber-800",
    dot: "bg-amber-500 animate-pulse",
    ring: "ring-2 ring-amber-200 shadow-md shadow-amber-100",
  },
  succeeded: {
    border: "border-emerald-300",
    bg: "bg-emerald-50/40",
    badge: "bg-emerald-100 text-emerald-700",
    dot: "bg-emerald-500",
    ring: "",
  },
  failed: {
    border: "border-rose-400",
    bg: "bg-rose-50/60",
    badge: "bg-rose-100 text-rose-700",
    dot: "bg-rose-500",
    ring: "ring-2 ring-rose-200",
  },
  rework: {
    border: "border-purple-400",
    bg: "bg-purple-50/70",
    badge: "bg-purple-100 text-purple-700",
    dot: "bg-purple-500 animate-pulse",
    ring: "ring-2 ring-purple-200 shadow-md shadow-purple-100",
  },
  blocked: {
    border: "border-orange-400",
    bg: "bg-orange-50/60",
    badge: "bg-orange-100 text-orange-800",
    dot: "bg-orange-500",
    ring: "ring-2 ring-orange-200",
  },
  cancelled: {
    border: "border-slate-300",
    bg: "bg-slate-50",
    badge: "bg-slate-100 text-slate-500",
    dot: "bg-slate-400",
    ring: "",
  },
};

function findNearestUpstreamAgent(
  startKey: string,
  depsByKey: Map<string, string[]>,
  typeByKey: Map<string, string>
): string | null {
  const queue: string[] = [...(depsByKey.get(startKey) || [])];
  const visited = new Set<string>(queue);
  while (queue.length > 0) {
    const cur = queue.shift()!;
    if (typeByKey.get(cur) === "agent") return cur;
    for (const prev of depsByKey.get(cur) || []) {
      if (!visited.has(prev)) {
        visited.add(prev);
        queue.push(prev);
      }
    }
  }
  return null;
}

export const DagGraph: React.FC<DagGraphProps> = ({
  run,
  template,
  usage,
  onJumpToStream,
  onJumpToDiff,
  onUnknownAction,
}) => {
  const [selectedKey, setSelectedKey] = useState<string>("");
  const [zoom, setZoom] = useState<number>(1);
  const [pan, setPan] = useState<Point>({ x: 0, y: 0 });
  const [nodeOffsets, setNodeOffsets] = useState<Record<string, Point>>({});
  const dragStateRef = useRef<
    | { kind: "pan"; startX: number; startY: number; origPan: Point }
    | { kind: "node"; nodeKey: string; startX: number; startY: number; origOffset: Point }
    | null
  >(null);

  // Reset layout offsets when switching runs
  useEffect(() => {
    setNodeOffsets({});
    setPan({ x: 0, y: 0 });
    setZoom(1);
    setSelectedKey("");
  }, [run.id]);

  const usageByNodeId = useMemo(() => {
    const map = new Map<string, { used_tokens: number; max_tokens: number; used_requests: number }>();
    for (const n of usage?.nodes || []) {
      map.set(n.node_id, {
        used_tokens: n.used_tokens,
        max_tokens: n.max_tokens,
        used_requests: n.used_requests,
      });
    }
    return map;
  }, [usage]);

  const graph = useMemo(() => {
    const nodeByKey = new Map<string, NodeRun>();
    const typeByKey = new Map<string, string>();
    for (const n of run.nodes) {
      nodeByKey.set(n.node_key, n);
      typeByKey.set(n.node_key, n.node_type);
    }

    const specByKey = new Map<string, TemplateNodeSpec>();
    if (template) {
      for (const s of template.nodes) {
        specByKey.set(s.key, s);
      }
    }

    const depsByKey = new Map<string, string[]>();
    run.nodes.forEach((n, idx) => {
      const spec = specByKey.get(n.node_key);
      if (spec) {
        depsByKey.set(
          n.node_key,
          spec.depends_on.filter((d) => nodeByKey.has(d))
        );
      } else {
        depsByKey.set(n.node_key, idx > 0 ? [run.nodes[idx - 1].node_key] : []);
      }
    });

    // Kahn topological layer assignment
    const depth = new Map<string, number>();
    const calcDepth = (key: string, stack: Set<string>): number => {
      if (depth.has(key)) return depth.get(key)!;
      if (stack.has(key)) return 0;
      stack.add(key);
      const deps = depsByKey.get(key) || [];
      let d = 0;
      for (const dep of deps) {
        d = Math.max(d, calcDepth(dep, stack) + 1);
      }
      stack.delete(key);
      depth.set(key, d);
      return d;
    };
    for (const n of run.nodes) {
      calcDepth(n.node_key, new Set());
    }

    const cols = new Map<number, NodeRun[]>();
    for (const n of run.nodes) {
      const col = depth.get(n.node_key) || 0;
      const list = cols.get(col) || [];
      list.push(n);
      cols.set(col, list);
    }

    const maxRows = Math.max(1, ...Array.from(cols.values()).map((c) => c.length));
    const maxCol = Math.max(0, ...Array.from(cols.keys()));
    const totalHeight = PAD_TOP + maxRows * NODE_H + (maxRows - 1) * ROW_GAP + 48;
    const totalWidth = PAD_X * 2 + (maxCol + 1) * NODE_W + maxCol * COL_GAP;

    const basePos = new Map<string, Point>();
    for (const [col, list] of cols.entries()) {
      const colHeight = list.length * NODE_H + (list.length - 1) * ROW_GAP;
      const startY = PAD_TOP + (totalHeight - PAD_TOP - 48 - colHeight) / 2;
      list.forEach((n, rowIdx) => {
        basePos.set(n.node_key, {
          x: PAD_X + col * (NODE_W + COL_GAP),
          y: startY + rowIdx * (NODE_H + ROW_GAP),
        });
      });
    }

    const forwardEdges: Array<{ from: string; to: string }> = [];
    for (const n of run.nodes) {
      for (const dep of depsByKey.get(n.node_key) || []) {
        forwardEdges.push({ from: dep, to: n.node_key });
      }
    }

    // Rework rollback edges from review / approval nodes
    const reworkEdges: Array<{ from: string; to: string; active: boolean }> = [];
    for (const n of run.nodes) {
      if (n.node_type !== "review" && n.node_type !== "approval") continue;
      const spec = specByKey.get(n.node_key);
      const explicitTarget = spec?.rework_target;
      const targetKey =
        explicitTarget && nodeByKey.has(explicitTarget)
          ? explicitTarget
          : findNearestUpstreamAgent(n.node_key, depsByKey, typeByKey);
      if (!targetKey) continue;
      const isBlockedReview =
        n.node_type === "review" && n.review_verdict_json?.verdict === "block";
      const isActive =
        run.rework_round > 0 || n.state === "rework" || isBlockedReview;
      reworkEdges.push({ from: n.node_key, to: targetKey, active: isActive });
    }

    return {
      nodeByKey,
      basePos,
      forwardEdges,
      reworkEdges,
      totalWidth,
      totalHeight,
    };
  }, [run, template]);

  const getPos = (key: string): Point => {
    const base = graph.basePos.get(key) || { x: PAD_X, y: PAD_TOP };
    const off = nodeOffsets[key];
    return off ? { x: base.x + off.x, y: base.y + off.y } : base;
  };

  const handleCanvasMouseDown = (e: React.MouseEvent<HTMLDivElement>) => {
    if (e.button !== 0) return;
    dragStateRef.current = {
      kind: "pan",
      startX: e.clientX,
      startY: e.clientY,
      origPan: { ...pan },
    };
  };

  const handleNodeMouseDown = (e: React.MouseEvent<HTMLDivElement>, nodeKey: string) => {
    e.stopPropagation();
    setSelectedKey(nodeKey);
    const curOff = nodeOffsets[nodeKey] || { x: 0, y: 0 };
    dragStateRef.current = {
      kind: "node",
      nodeKey,
      startX: e.clientX,
      startY: e.clientY,
      origOffset: { ...curOff },
    };
  };

  const handleMouseMove = (e: React.MouseEvent<HTMLDivElement>) => {
    const st = dragStateRef.current;
    if (!st) return;
    const dx = e.clientX - st.startX;
    const dy = e.clientY - st.startY;
    if (st.kind === "pan") {
      setPan({ x: st.origPan.x + dx, y: st.origPan.y + dy });
    } else {
      setNodeOffsets((prev) => ({
        ...prev,
        [st.nodeKey]: {
          x: st.origOffset.x + dx / zoom,
          y: st.origOffset.y + dy / zoom,
        },
      }));
    }
  };

  const handleMouseUp = () => {
    dragStateRef.current = null;
  };

  const handleWheel = (e: React.WheelEvent<HTMLDivElement>) => {
    if (!e.ctrlKey && !e.metaKey) return;
    e.preventDefault();
    const factor = e.deltaY < 0 ? 1.08 : 0.92;
    setZoom((z) => Math.max(0.55, Math.min(1.6, Number((z * factor).toFixed(2)))));
  };

  const selectedNode = selectedKey ? graph.nodeByKey.get(selectedKey) || null : null;

  return (
    <div className="flex h-full min-h-0 flex-col bg-[#f6f8fb]">
      {/* Toolbar */}
      <div className="flex shrink-0 flex-wrap items-center justify-between gap-2 border-b border-slate-200 bg-white px-4 py-2 text-[11px]">
        <div className="flex flex-wrap items-center gap-3 text-slate-600">
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-full bg-sky-500 animate-pulse" /> 执行中
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-full bg-emerald-500" /> 已完成
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-full bg-amber-500" /> 人工/隔离
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-full bg-purple-500" /> 返工回退
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-full bg-rose-500" /> 失败/阻断
          </span>
        </div>

        <div className="flex items-center gap-1.5">
          {run.rework_round > 0 && (
            <span className="rounded-full bg-purple-100 px-2.5 py-0.5 font-semibold text-purple-700 ring-1 ring-purple-200">
              已触发返工 {run.rework_round} / {run.max_rework_rounds} 轮
            </span>
          )}
          <button
            type="button"
            onClick={() => setZoom((z) => Math.max(0.55, Number((z - 0.1).toFixed(2))))}
            className="rounded border border-slate-200 bg-slate-50 px-2 py-0.5 font-medium text-slate-700 hover:bg-slate-100"
          >
            −
          </button>
          <span className="mono w-11 text-center text-slate-600">{Math.round(zoom * 100)}%</span>
          <button
            type="button"
            onClick={() => setZoom((z) => Math.min(1.6, Number((z + 0.1).toFixed(2))))}
            className="rounded border border-slate-200 bg-slate-50 px-2 py-0.5 font-medium text-slate-700 hover:bg-slate-100"
          >
            +
          </button>
          <button
            type="button"
            onClick={() => {
              setZoom(1);
              setPan({ x: 0, y: 0 });
              setNodeOffsets({});
            }}
            className="rounded border border-slate-200 bg-white px-2 py-0.5 font-medium text-slate-600 hover:bg-slate-50"
          >
            重置布局
          </button>
        </div>
      </div>

      {/* Interactive Canvas */}
      <div
        className="relative min-h-0 flex-1 cursor-grab overflow-hidden active:cursor-grabbing"
        style={{
          backgroundImage: "radial-gradient(#cbd5e1 1px, transparent 1px)",
          backgroundSize: "20px 20px",
        }}
        onMouseDown={handleCanvasMouseDown}
        onMouseMove={handleMouseMove}
        onMouseUp={handleMouseUp}
        onMouseLeave={handleMouseUp}
        onWheel={handleWheel}
      >
        <div
          className="relative origin-top-left"
          style={{
            width: Math.max(graph.totalWidth, 840),
            height: Math.max(graph.totalHeight, 360),
            transform: `translate(${pan.x}px, ${pan.y}px) scale(${zoom})`,
          }}
        >
          {/* SVG Edges Layer */}
          <svg
            className="pointer-events-none absolute inset-0 h-full w-full overflow-visible"
            width={Math.max(graph.totalWidth, 840)}
            height={Math.max(graph.totalHeight, 360)}
          >
            <defs>
              <marker id="arrow-slate" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M 0 1 L 10 5 L 0 9 z" fill="#94a3b8" />
              </marker>
              <marker id="arrow-sky" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M 0 1 L 10 5 L 0 9 z" fill="#0ea5e9" />
              </marker>
              <marker id="arrow-emerald" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M 0 1 L 10 5 L 0 9 z" fill="#10b981" />
              </marker>
              <marker id="arrow-purple" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M 0 1 L 10 5 L 0 9 z" fill="#9333ea" />
              </marker>
              <marker id="arrow-purple-muted" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M 0 1 L 10 5 L 0 9 z" fill="#cbd5e1" />
              </marker>
            </defs>

            {/* Forward dependency edges */}
            {graph.forwardEdges.map((edge) => {
              const p1 = getPos(edge.from);
              const p2 = getPos(edge.to);
              const fromNode = graph.nodeByKey.get(edge.from);
              const toNode = graph.nodeByKey.get(edge.to);
              const x1 = p1.x + NODE_W;
              const y1 = p1.y + NODE_H / 2;
              const x2 = p2.x;
              const y2 = p2.y + NODE_H / 2;
              const dx = Math.max(40, Math.abs(x2 - x1) * 0.5);
              const d = `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;

              const isLive = toNode?.state === "running" || toNode?.state === "queued";
              const isDone = fromNode?.state === "succeeded" && toNode?.state === "succeeded";
              const stroke = isLive ? "#0ea5e9" : isDone ? "#10b981" : "#94a3b8";
              const marker = isLive
                ? "url(#arrow-sky)"
                : isDone
                ? "url(#arrow-emerald)"
                : "url(#arrow-slate)";

              return (
                <path
                  key={`${edge.from}->${edge.to}`}
                  d={d}
                  fill="none"
                  stroke={stroke}
                  strokeWidth={isLive ? 2.5 : 2}
                  markerEnd={marker}
                  className={isLive ? "rg-edge-flow" : ""}
                />
              );
            })}

            {/* Rework rollback curved arcs */}
            {graph.reworkEdges.map((edge, idx) => {
              const pFrom = getPos(edge.from);
              const pTo = getPos(edge.to);
              const sx = pFrom.x + NODE_W / 2;
              const sy = pFrom.y;
              const tx = pTo.x + NODE_W / 2;
              const ty = pTo.y;
              const lift = Math.min(sy, ty) - 42 - idx * 18;
              const d = `M ${sx} ${sy} C ${sx} ${lift}, ${tx} ${lift}, ${tx} ${ty - 2}`;
              const midX = (sx + tx) / 2;
              const midY = lift + 6;
              return (
                <g key={`rework-${edge.from}->${edge.to}`}>
                  <path
                    d={d}
                    fill="none"
                    stroke={edge.active ? "#9333ea" : "#cbd5e1"}
                    strokeWidth={edge.active ? 2.5 : 1.5}
                    strokeDasharray={edge.active ? undefined : "4 4"}
                    markerEnd={edge.active ? "url(#arrow-purple)" : "url(#arrow-purple-muted)"}
                    className={edge.active ? "rg-edge-rework" : ""}
                  />
                  {edge.active && (
                    <g transform={`translate(${midX}, ${midY})`}>
                      <rect
                        x={-50}
                        y={-11}
                        width={100}
                        height={20}
                        rx={10}
                        fill="#f3e8ff"
                        stroke="#c084fc"
                        strokeWidth={1}
                      />
                      <text
                        x={0}
                        y={3}
                        textAnchor="middle"
                        fontSize={10}
                        fontWeight={600}
                        fill="#7e22ce"
                      >
                        返工回退 ×{Math.max(1, run.rework_round)}
                      </text>
                    </g>
                  )}
                </g>
              );
            })}
          </svg>

          {/* Draggable Node Cards Layer */}
          {run.nodes.map((node) => {
            const pos = getPos(node.node_key);
            const st = STATE_CARD_STYLE[node.state] || STATE_CARD_STYLE.pending;
            const u = usageByNodeId.get(node.id);
            const isSelected = selectedKey === node.node_key;
            const verdict = node.review_verdict_json;

            return (
              <div
                key={node.id}
                onMouseDown={(e) => handleNodeMouseDown(e, node.node_key)}
                style={{
                  left: pos.x,
                  top: pos.y,
                  width: NODE_W,
                  height: NODE_H,
                }}
                className={`absolute flex cursor-pointer select-none flex-col justify-between rounded-xl border p-3 transition-shadow ${st.border} ${st.bg} ${st.ring} ${
                  isSelected ? "ring-2 ring-indigo-500 shadow-lg" : "shadow-sm hover:shadow-md"
                }`}
              >
                <div className="flex items-start justify-between gap-1.5">
                  <div className="min-w-0">
                    <div className="flex items-center gap-1.5">
                      <span className={`h-2 w-2 shrink-0 rounded-full ${st.dot}`} />
                      <span className="truncate text-xs font-semibold text-slate-900">
                        {node.name}
                      </span>
                    </div>
                    <div className="mt-0.5 truncate text-[10px] text-slate-500">
                      {NODE_TYPE_ZH[node.node_type] || node.node_type} · {HARNESS_ZH[node.harness] || node.harness}
                    </div>
                  </div>
                  <span className={`shrink-0 rounded-full px-2 py-0.5 text-[10px] font-semibold ${st.badge}`}>
                    {STATE_ZH[node.state] || node.state}
                  </span>
                </div>

                <div className="flex items-center justify-between gap-1 text-[10px]">
                  <span className="mono rounded bg-white/80 px-1.5 py-0.5 text-slate-500 ring-1 ring-slate-200/80">
                    try#{node.attempt} · tok#{node.fencing_token}
                  </span>
                  {u && u.used_tokens > 0 ? (
                    <span className="mono rounded bg-indigo-50 px-1.5 py-0.5 font-medium text-indigo-700">
                      {u.used_tokens.toLocaleString()} tok
                    </span>
                  ) : verdict ? (
                    <span
                      className={`rounded px-1.5 py-0.5 font-semibold ${
                        verdict.verdict === "pass"
                          ? "bg-emerald-100 text-emerald-700"
                          : "bg-rose-100 text-rose-700"
                      }`}
                    >
                      {verdict.verdict === "pass" ? "PASS" : "BLOCK"}
                    </span>
                  ) : (
                    <span className="mono text-slate-400">{node.node_key}</span>
                  )}
                </div>
              </div>
            );
          })}
        </div>
      </div>

      {/* Selected Node Inspector Footer */}
      {selectedNode && (
        <div className="flex shrink-0 flex-wrap items-center justify-between gap-2 border-t border-slate-200 bg-white px-4 py-2.5 text-xs">
          <div className="flex min-w-0 flex-wrap items-center gap-2.5">
            <span className="font-semibold text-slate-900">{selectedNode.name}</span>
            <span className="mono text-[11px] text-slate-500">
              key={selectedNode.node_key} · attempt={selectedNode.attempt} · fencing={selectedNode.fencing_token}
            </span>
            {selectedNode.lease_owner && (
              <span className="mono rounded bg-slate-100 px-1.5 py-0.5 text-[10px] text-slate-600">
                runner={selectedNode.lease_owner}
              </span>
            )}
            {selectedNode.error && (
              <span className="truncate max-w-md text-[11px] text-rose-600" title={selectedNode.error}>
                {selectedNode.error}
              </span>
            )}
          </div>
          <div className="flex items-center gap-2">
            {onJumpToStream && (
              <button
                type="button"
                onClick={() => onJumpToStream(selectedNode.id)}
                className="rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1 text-[11px] font-medium text-slate-700 hover:bg-slate-100"
              >
                定位流式日志
              </button>
            )}
            {selectedNode.node_type === "agent" && onJumpToDiff && (
              <button
                type="button"
                onClick={onJumpToDiff}
                className="rounded-lg border border-indigo-200 bg-indigo-50 px-2.5 py-1 text-[11px] font-medium text-indigo-700 hover:bg-indigo-100"
              >
                查看产物 Diff
              </button>
            )}
            {selectedNode.state === "unknown" && onUnknownAction && (
              <button
                type="button"
                onClick={() => void onUnknownAction(selectedNode.node_key, "redispatch")}
                className="rounded-lg bg-amber-600 px-2.5 py-1 text-[11px] font-medium text-white hover:bg-amber-700"
              >
                人工重派
              </button>
            )}
          </div>
        </div>
      )}
    </div>
  );
};
