"""Static DAG validation, workspace write-concurrency rules, and rework graph resolution."""
from __future__ import annotations

import os
import re
from collections import deque
from dataclasses import dataclass

import yaml

from .schemas import NodeSpec, WorkflowTemplateCreate

_NODE_KEY_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")
_WRITABLE_TYPES = {"agent", "verify"}


class DAGValidationError(ValueError):
    """Raised when a workflow template violates DAG, concurrency, or rework invariants."""


def normalize_workdir_subdir(raw: str | None, node_key: str) -> str:
    """Normalize a relative workspace subdirectory and reject path escapes."""
    text = str(raw or ".").strip().replace("\\", "/")
    if not text or text == "./":
        return "."
    if os.path.isabs(text) or text.startswith("/"):
        raise DAGValidationError(f"Node '{node_key}' workdir_subdir must be relative: {raw}")
    parts = [p for p in text.split("/") if p and p != "."]
    if any(p == ".." for p in parts):
        raise DAGValidationError(f"Node '{node_key}' workdir_subdir cannot contain '..': {raw}")
    if not parts:
        return "."
    return "/".join(parts)


def subdirs_overlap(dir_a: str, dir_b: str) -> bool:
    """Return True if two normalized relative subdirs denote overlapping workspace trees."""
    if dir_a == "." or dir_b == ".":
        return True
    if dir_a == dir_b:
        return True
    return dir_a.startswith(dir_b + "/") or dir_b.startswith(dir_a + "/")


@dataclass(frozen=True)
class ValidatedDAG:
    template: WorkflowTemplateCreate
    nodes_by_key: dict[str, NodeSpec]
    topo_order: list[str]
    ancestors: dict[str, set[str]]
    descendants: dict[str, set[str]]
    rework_targets: dict[str, str]


def parse_template_payload(raw_text: str | dict) -> WorkflowTemplateCreate:
    """Parse JSON or YAML template definition into a WorkflowTemplateCreate."""
    if isinstance(raw_text, str):
        loaded = yaml.safe_load(raw_text)
    else:
        loaded = raw_text
    if not isinstance(loaded, dict):
        raise DAGValidationError("Template definition must be a mapping")
    try:
        return WorkflowTemplateCreate.model_validate(loaded)
    except Exception as exc:
        raise DAGValidationError(f"Invalid template schema: {exc}") from exc


def validate_template(template: WorkflowTemplateCreate) -> ValidatedDAG:
    """Validate DAG acyclicity, workspace write concurrency, and rework rules."""
    if template.max_rework_rounds < 0 or template.max_rework_rounds > 5:
        raise DAGValidationError("max_rework_rounds must be between 0 and 5")
    if not template.nodes:
        raise DAGValidationError("Workflow template must contain at least one node")

    nodes_by_key: dict[str, NodeSpec] = {}
    normalized_nodes: list[NodeSpec] = []
    for node in template.nodes:
        if not _NODE_KEY_RE.fullmatch(node.key):
            raise DAGValidationError(f"Invalid node key: {node.key}")
        if node.key in nodes_by_key:
            raise DAGValidationError(f"Duplicate node key: {node.key}")
        norm_subdir = normalize_workdir_subdir(node.workdir_subdir, node.key)
        clean_deps = list(dict.fromkeys(node.depends_on))
        clean_node = node.model_copy(
            update={"workdir_subdir": norm_subdir, "depends_on": clean_deps}
        )
        nodes_by_key[clean_node.key] = clean_node
        normalized_nodes.append(clean_node)

    for node in normalized_nodes:
        for dep in node.depends_on:
            if dep == node.key:
                raise DAGValidationError(f"Node '{node.key}' cannot depend on itself")
            if dep not in nodes_by_key:
                raise DAGValidationError(f"Node '{node.key}' depends on unknown node '{dep}'")

    # Kahn's topological sort
    in_degree: dict[str, int] = {k: len(n.depends_on) for k, n in nodes_by_key.items()}
    children: dict[str, list[str]] = {k: [] for k in nodes_by_key}
    for k, n in nodes_by_key.items():
        for dep in n.depends_on:
            children[dep].append(k)

    queue: deque[str] = deque(k for k, deg in in_degree.items() if deg == 0)
    topo_order: list[str] = []
    while queue:
        cur = queue.popleft()
        topo_order.append(cur)
        for nxt in children[cur]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)

    if len(topo_order) != len(nodes_by_key):
        raise DAGValidationError("Workflow graph contains a cycle; rework must be modeled via rework_target")

    # Compute transitive ancestors & descendants
    ancestors: dict[str, set[str]] = {k: set() for k in nodes_by_key}
    for key in topo_order:
        for dep in nodes_by_key[key].depends_on:
            ancestors[key].add(dep)
            ancestors[key].update(ancestors[dep])

    descendants: dict[str, set[str]] = {k: set() for k in nodes_by_key}
    for key in reversed(topo_order):
        for nxt in children[key]:
            descendants[key].add(nxt)
            descendants[key].update(descendants[nxt])

    # Workspace write-concurrency check:
    # Any pair of nodes without an ancestor/descendant relation can run concurrently.
    # Writable nodes (agent/verify) must NOT overlap in workdir_subdir with any other
    # concurrent node (agent, verify, or review); only readonly reviews may fan out together.
    keys = list(nodes_by_key.keys())
    for i in range(len(keys)):
        for j in range(i + 1, len(keys)):
            ka, kb = keys[i], keys[j]
            if ka in ancestors[kb] or kb in ancestors[ka]:
                continue  # Strictly ordered
            na, nb = nodes_by_key[ka], nodes_by_key[kb]
            a_writes = na.type in _WRITABLE_TYPES
            b_writes = nb.type in _WRITABLE_TYPES
            if not a_writes and not b_writes:
                continue  # Parallel readonly reviews / approvals allowed in same workspace
            # One or both are writable: if the other is agent/verify/review, subdirs must be disjoint
            if na.type != "approval" and nb.type != "approval":
                if subdirs_overlap(na.workdir_subdir, nb.workdir_subdir):
                    raise DAGValidationError(
                        f"Concurrent workspace conflict between '{ka}' ({na.type}, subdir='{na.workdir_subdir}') "
                        f"and '{kb}' ({nb.type}, subdir='{nb.workdir_subdir}'): "
                        "writable nodes require sequential dependency or disjoint workdir_subdir"
                    )

    # Validate & pre-resolve rework targets
    rework_targets: dict[str, str] = {}
    for node in normalized_nodes:
        if node.rework_target is not None:
            target = nodes_by_key.get(node.rework_target)
            if target is None:
                raise DAGValidationError(
                    f"Node '{node.key}' rework_target '{node.rework_target}' does not exist"
                )
            if target.type != "agent":
                raise DAGValidationError(
                    f"Node '{node.key}' rework_target '{target.key}' must be an 'agent' node, got '{target.type}'"
                )
            if target.key not in ancestors[node.key]:
                raise DAGValidationError(
                    f"Node '{node.key}' rework_target '{target.key}' must be an upstream ancestor"
                )
            rework_targets[node.key] = target.key
        elif node.type in {"review", "approval"}:
            target_key = find_nearest_upstream_agent(nodes_by_key, node.key)
            if target_key is not None:
                rework_targets[node.key] = target_key

    clean_template = template.model_copy(update={"nodes": normalized_nodes})
    return ValidatedDAG(
        template=clean_template,
        nodes_by_key=nodes_by_key,
        topo_order=topo_order,
        ancestors=ancestors,
        descendants=descendants,
        rework_targets=rework_targets,
    )


def find_nearest_upstream_agent(nodes_by_key: dict[str, NodeSpec], trigger_key: str) -> str | None:
    """Find the topologically nearest upstream 'agent' node via reverse BFS."""
    visited: set[str] = {trigger_key}
    frontier: list[str] = list(nodes_by_key[trigger_key].depends_on)
    for dep in frontier:
        visited.add(dep)

    while frontier:
        agent_hits = [k for k in frontier if nodes_by_key[k].type == "agent"]
        if len(agent_hits) == 1:
            return agent_hits[0]
        if len(agent_hits) > 1:
            raise DAGValidationError(
                f"Node '{trigger_key}' has multiple equidistant upstream agent nodes {sorted(agent_hits)}; "
                "specify rework_target explicitly"
            )
        next_frontier: list[str] = []
        for k in frontier:
            for dep in nodes_by_key[k].depends_on:
                if dep not in visited:
                    visited.add(dep)
                    next_frontier.append(dep)
        frontier = next_frontier
    return None


def rework_reset_set(dag: ValidatedDAG, target_key: str) -> set[str]:
    """Return target_key and all its downstream descendants that must be reset on rework."""
    return {target_key} | set(dag.descendants.get(target_key, set()))
