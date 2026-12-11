import React, { useEffect, useMemo, useRef, useState } from "react";
import {
  SEVERITY_ZH,
  type ArtifactFileItem,
  type ArtifactFinding,
  type RunArtifactsResponse,
} from "../types";

export interface DiffFocusTarget {
  file: string;
  line?: number | null;
  nonce: number;
}

interface DiffViewerProps {
  artifacts: RunArtifactsResponse | null;
  loading: boolean;
  onRefresh: () => void;
  focusTarget?: DiffFocusTarget | null;
}

const STATUS_BADGE: Record<string, { label: string; cls: string }> = {
  added: { label: "A", cls: "bg-emerald-100 text-emerald-700 ring-1 ring-emerald-200" },
  modified: { label: "M", cls: "bg-amber-100 text-amber-800 ring-1 ring-amber-200" },
  deleted: { label: "D", cls: "bg-rose-100 text-rose-700 ring-1 ring-rose-200" },
};

const SEV_STYLE: Record<string, string> = {
  critical: "border-rose-300 bg-rose-50 text-rose-900",
  major: "border-orange-300 bg-orange-50 text-orange-900",
  minor: "border-amber-200 bg-amber-50 text-amber-900",
  info: "border-sky-200 bg-sky-50 text-sky-900",
};

function normFile(p: string): string {
  return p.replace(/\\/g, "/").replace(/^(\.\/)+/, "").replace(/^\/+/, "");
}

export const DiffViewer: React.FC<DiffViewerProps> = ({
  artifacts,
  loading,
  onRefresh,
  focusTarget,
}) => {
  const files = artifacts?.files || [];
  const [selectedPath, setSelectedPath] = useState<string>("");
  const [viewMode, setViewMode] = useState<"diff" | "raw">("diff");
  const [highlightLine, setHighlightLine] = useState<number | null>(null);
  const lineRefs = useRef<Map<number, HTMLDivElement>>(new Map());

  // Sync default selected file when run/artifacts change
  useEffect(() => {
    if (files.length === 0) {
      setSelectedPath("");
      return;
    }
    if (!selectedPath || !files.some((f) => f.path === selectedPath)) {
      const firstWithFinding = files.find((f) => f.findings.length > 0);
      setSelectedPath((firstWithFinding || files[0]).path);
    }
  }, [files, selectedPath]);

  // Jump to focused file/line when clicked from EvidencePanel
  useEffect(() => {
    if (!focusTarget || files.length === 0) return;
    const targetNorm = normFile(focusTarget.file);
    const match =
      files.find((f) => normFile(f.path) === targetNorm) ||
      files.find((f) => normFile(f.path).endsWith(`/${targetNorm}`)) ||
      files.find((f) => f.path.split("/").pop() === targetNorm.split("/").pop());
    if (match) {
      setSelectedPath(match.path);
      setViewMode("diff");
      const ln = focusTarget.line ? Number(focusTarget.line) : null;
      setHighlightLine(ln);
      if (ln) {
        setTimeout(() => {
          const el = lineRefs.current.get(ln);
          el?.scrollIntoView({ behavior: "smooth", block: "center" });
        }, 60);
      }
    }
  }, [focusTarget, files]);

  const activeFile: ArtifactFileItem | null = useMemo(
    () => files.find((f) => f.path === selectedPath) || files[0] || null,
    [files, selectedPath]
  );

  const { findingsByLine, fileLevelFindings } = useMemo(() => {
    const byLine = new Map<number, ArtifactFinding[]>();
    const topLevel: ArtifactFinding[] = [];
    for (const f of activeFile?.findings || []) {
      const ln = typeof f.line === "number" && f.line > 0 ? f.line : null;
      if (ln !== null) {
        const list = byLine.get(ln) || [];
        list.push(f);
        byLine.set(ln, list);
      } else {
        topLevel.push(f);
      }
    }
    return { findingsByLine: byLine, fileLevelFindings: topLevel };
  }, [activeFile]);

  const renderFindingBanner = (f: ArtifactFinding, idx: number) => {
    const sevCls = SEV_STYLE[f.severity] || SEV_STYLE.major;
    return (
      <div
        key={`finding-${idx}-${f.line ?? "file"}`}
        className={`mx-3 my-1.5 rounded-lg border px-3 py-2 text-xs shadow-sm ${sevCls}`}
      >
        <div className="flex flex-wrap items-center justify-between gap-2 text-[11px]">
          <div className="flex items-center gap-2">
            <span className="rounded bg-white/80 px-1.5 py-0.5 font-semibold">
              {SEVERITY_ZH[f.severity] || f.severity}
            </span>
            <span className="font-semibold">
              {f.reviewer_name || f.reviewer_node || "只读复核"}
            </span>
          </div>
          {f.line ? (
            <span className="mono text-[10px] opacity-80">Line {f.line}</span>
          ) : (
            <span className="text-[10px] opacity-80">文件级意见</span>
          )}
        </div>
        <div className="mt-1 leading-relaxed">{f.message}</div>
        {f.evidence_ref && (
          <div className="mono mt-1.5 rounded bg-slate-900 px-2 py-1 text-[10px] text-slate-200">
            [{f.evidence_ref.kind}] {f.evidence_ref.ref}
            {f.evidence_ref.excerpt ? ` — ${f.evidence_ref.excerpt}` : ""}
          </div>
        )}
      </div>
    );
  };

  if (loading && files.length === 0) {
    return (
      <div className="flex h-full items-center justify-center text-xs text-slate-500">
        正在加载工作区变更与 Diff...
      </div>
    );
  }

  if (files.length === 0) {
    return (
      <div className="flex h-full flex-col items-center justify-center p-8 text-center">
        <div className="max-w-sm rounded-2xl border border-dashed border-slate-300 bg-white p-6">
          <div className="text-xs font-semibold text-slate-700">暂无变更产物文件</div>
          <p className="mt-1.5 text-[11px] leading-relaxed text-slate-500">
            当执行节点（Agent）向工作区写入或修改文件后，此处将自动展示 Unified Diff、SHA-256 防篡改摘要及行级 Review 证据定位。
          </p>
          <button
            type="button"
            onClick={onRefresh}
            className="mt-3 rounded-lg border border-slate-200 bg-slate-50 px-3 py-1 text-[11px] font-medium text-slate-700 hover:bg-slate-100"
          >
            刷新产物列表
          </button>
        </div>
      </div>
    );
  }

  lineRefs.current.clear();

  return (
    <div className="grid h-full min-h-0 grid-cols-[240px_1fr] overflow-hidden bg-[#f6f8fb]">
      {/* File Tree Sidebar */}
      <div className="flex min-h-0 flex-col border-r border-slate-200 bg-white">
        <div className="flex shrink-0 items-center justify-between border-b border-slate-200 px-3 py-2 text-[11px]">
          <span className="font-semibold text-slate-700">变更产物（{files.length}）</span>
          <button
            type="button"
            onClick={onRefresh}
            className="rounded border border-slate-200 px-1.5 py-0.5 text-[10px] text-slate-600 hover:bg-slate-50"
          >
            刷新
          </button>
        </div>
        <div className="flex-1 space-y-1 overflow-y-auto p-2">
          {files.map((f) => {
            const st = STATUS_BADGE[f.status] || STATUS_BADGE.modified;
            const isActive = activeFile?.path === f.path;
            return (
              <button
                key={f.path}
                type="button"
                onClick={() => {
                  setSelectedPath(f.path);
                  setHighlightLine(null);
                }}
                className={`w-full rounded-lg border px-2.5 py-2 text-left transition ${
                  isActive
                    ? "border-indigo-300 bg-indigo-50/70 shadow-sm"
                    : "border-transparent bg-white hover:border-slate-200 hover:bg-slate-50"
                }`}
              >
                <div className="flex items-center justify-between gap-1.5">
                  <div className="flex min-w-0 items-center gap-1.5">
                    <span className={`mono inline-flex h-4 w-4 shrink-0 items-center justify-center rounded text-[10px] font-bold ${st.cls}`}>
                      {st.label}
                    </span>
                    <span className="mono truncate text-[11px] font-medium text-slate-800" title={f.path}>
                      {f.path}
                    </span>
                  </div>
                  {f.findings.length > 0 && (
                    <span className="shrink-0 rounded-full bg-rose-100 px-1.5 py-0.5 text-[10px] font-semibold text-rose-700">
                      {f.findings.length}
                    </span>
                  )}
                </div>
                <div className="mt-1 flex items-center justify-between text-[10px] text-slate-400">
                  <span className="truncate">{f.node_name || f.node_key || "workspace"}</span>
                  {f.sha256 && (
                    <span className="mono" title={`SHA-256: ${f.sha256}`}>
                      #{f.sha256.slice(0, 7)}
                    </span>
                  )}
                </div>
              </button>
            );
          })}
        </div>
      </div>

      {/* Diff / Source Pane */}
      {activeFile && (
        <div className="flex min-h-0 flex-col bg-white">
          <div className="flex shrink-0 flex-wrap items-center justify-between gap-2 border-b border-slate-200 bg-slate-50/80 px-4 py-2 text-[11px]">
            <div className="flex min-w-0 flex-wrap items-center gap-2">
              <span className="mono truncate font-semibold text-slate-800">{activeFile.path}</span>
              {activeFile.sha256 && (
                <span
                  className="mono rounded bg-slate-200/70 px-1.5 py-0.5 text-[10px] text-slate-600"
                  title={activeFile.sha256}
                >
                  SHA-256: {activeFile.sha256.slice(0, 12)}…
                </span>
              )}
              <span className="text-[10px] text-slate-500">
                {activeFile.size_bytes.toLocaleString()} B
                {activeFile.truncated ? "（已截断）" : ""}
              </span>
            </div>

            <div className="flex items-center gap-1 rounded-lg border border-slate-200 bg-white p-0.5 text-[10px]">
              <button
                type="button"
                onClick={() => setViewMode("diff")}
                className={`rounded-md px-2 py-0.5 font-medium ${
                  viewMode === "diff"
                    ? "bg-indigo-600 text-white"
                    : "text-slate-600 hover:bg-slate-100"
                }`}
              >
                Unified Diff
              </button>
              <button
                type="button"
                onClick={() => setViewMode("raw")}
                className={`rounded-md px-2 py-0.5 font-medium ${
                  viewMode === "raw"
                    ? "bg-indigo-600 text-white"
                    : "text-slate-600 hover:bg-slate-100"
                }`}
              >
                完整源码
              </button>
            </div>
          </div>

          <div className="min-h-0 flex-1 overflow-auto">
            {fileLevelFindings.length > 0 && (
              <div className="border-b border-slate-200 bg-slate-50/60 py-1.5">
                {fileLevelFindings.map((f, i) => renderFindingBanner(f, i))}
              </div>
            )}

            {viewMode === "diff" ? (
              <div className="mono text-[11.5px] leading-5">
                {activeFile.diff_lines.length === 0 ? (
                  <div className="p-6 text-center text-xs text-slate-400">
                    无文本差异内容（可能为二进制文件或空文件）
                  </div>
                ) : (
                  activeFile.diff_lines.map((line, idx) => {
                    const rowBg =
                      line.type === "hunk"
                        ? "bg-indigo-50/80 text-indigo-700 font-semibold"
                        : line.type === "add"
                        ? "bg-emerald-50/75 text-emerald-950"
                        : line.type === "del"
                        ? "bg-rose-50/80 text-rose-950"
                        : "bg-white text-slate-800";
                    const prefix =
                      line.type === "add"
                        ? "+"
                        : line.type === "del"
                        ? "-"
                        : line.type === "hunk"
                        ? ""
                        : " ";
                    const lineNum = line.new_line;
                    const isHighlighted = lineNum !== null && highlightLine === lineNum;
                    const inlineFindings =
                      lineNum !== null ? findingsByLine.get(lineNum) || [] : [];

                    return (
                      <React.Fragment key={idx}>
                        <div
                          ref={(el) => {
                            if (el && lineNum !== null) {
                              lineRefs.current.set(lineNum, el);
                            }
                          }}
                          className={`flex border-b border-slate-100/70 ${rowBg} ${
                            isHighlighted ? "ring-2 ring-inset ring-amber-400 bg-amber-100/80" : ""
                          }`}
                        >
                          <span className="w-11 shrink-0 select-none border-r border-slate-200/70 px-2 text-right text-[10px] text-slate-400">
                            {line.old_line ?? ""}
                          </span>
                          <span className="w-11 shrink-0 select-none border-r border-slate-200/70 px-2 text-right text-[10px] text-slate-400">
                            {line.new_line ?? ""}
                          </span>
                          <span className="w-5 shrink-0 select-none text-center opacity-70">
                            {prefix}
                          </span>
                          <span className="whitespace-pre pr-4">{line.text}</span>
                        </div>
                        {inlineFindings.map((f, fIdx) => renderFindingBanner(f, fIdx))}
                      </React.Fragment>
                    );
                  })
                )}
              </div>
            ) : (
              <div className="mono text-[11.5px] leading-5">
                {activeFile.content === null ? (
                  <div className="p-6 text-center text-xs text-slate-400">
                    文件已删除或不可读取
                  </div>
                ) : (
                  activeFile.content.split("\n").map((text, idx) => {
                    const ln = idx + 1;
                    const inlineFindings = findingsByLine.get(ln) || [];
                    const isHighlighted = highlightLine === ln;
                    return (
                      <React.Fragment key={ln}>
                        <div
                          ref={(el) => {
                            if (el) lineRefs.current.set(ln, el);
                          }}
                          className={`flex border-b border-slate-100/70 ${
                            isHighlighted ? "bg-amber-100/80 ring-2 ring-inset ring-amber-400" : "hover:bg-slate-50"
                          }`}
                        >
                          <span className="w-12 shrink-0 select-none border-r border-slate-200/70 bg-slate-50 px-2 text-right text-[10px] text-slate-400">
                            {ln}
                          </span>
                          <span className="whitespace-pre px-3 text-slate-800">{text}</span>
                        </div>
                        {inlineFindings.map((f, fIdx) => renderFindingBanner(f, fIdx))}
                      </React.Fragment>
                    );
                  })
                )}
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  );
};
