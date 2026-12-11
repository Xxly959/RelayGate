"""Built-in immutable workflow templates seeded at Hub startup."""
from __future__ import annotations

import uuid

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from .dag import validate_template
from .models import WorkflowTemplate
from .schemas import NodeSpec, WorkflowTemplateCreate

PRESET_TEMPLATES: list[WorkflowTemplateCreate] = [
    WorkflowTemplateCreate(
        name="standard-delivery",
        version=1,
        description="标准交付流水线：编写交付 → 确定性校验 → 独立只读复核 → 人工签收",
        max_rework_rounds=3,
        nodes=[
            NodeSpec(
                key="draft",
                type="agent",
                name="编写交付",
                depends_on=[],
                harness="mock",
                prompt="Implement the deliverable according to objective and acceptance criteria.",
                declared_artifacts=["deliverable.py"],
            ),
            NodeSpec(
                key="verify",
                type="verify",
                name="确定性校验",
                depends_on=["draft"],
                commands=["python3 -m py_compile deliverable.py && python3 deliverable.py --check"],
                timeout_sec=30,
                declared_artifacts=["deliverable.py"],
            ),
            NodeSpec(
                key="review",
                type="review",
                name="独立只读复核",
                depends_on=["verify"],
                harness="mock",
                prompt="Independently inspect workspace artifacts and verify results in readonly mode.",
            ),
            NodeSpec(
                key="signoff",
                type="approval",
                name="人工签收",
                depends_on=["review"],
            ),
        ],
    ),
    WorkflowTemplateCreate(
        name="parallel-review",
        version=1,
        description="并行双审流水线：编写交付 → 确定性校验 → 并行只读复核（逻辑 + 安全）→ 人工签收",
        max_rework_rounds=3,
        nodes=[
            NodeSpec(
                key="draft",
                type="agent",
                name="编写交付",
                depends_on=[],
                harness="mock",
                declared_artifacts=["deliverable.py"],
            ),
            NodeSpec(
                key="verify",
                type="verify",
                name="确定性校验",
                depends_on=["draft"],
                commands=["python3 -m py_compile deliverable.py && python3 deliverable.py --check"],
                timeout_sec=30,
                declared_artifacts=["deliverable.py"],
            ),
            NodeSpec(
                key="review_logic",
                type="review",
                name="逻辑复核",
                depends_on=["verify"],
                harness="mock",
                rework_target="draft",
            ),
            NodeSpec(
                key="review_security",
                type="review",
                name="安全复核",
                depends_on=["verify"],
                harness="mock",
                rework_target="draft",
            ),
            NodeSpec(
                key="signoff",
                type="approval",
                name="人工签收",
                depends_on=["review_logic", "review_security"],
                rework_target="draft",
            ),
        ],
    ),
    WorkflowTemplateCreate(
        name="multi-module-delivery",
        version=1,
        description="多模块并行交付：独立子目录并行开发（模块 A || 模块 B）→ 校验 → 复核 → 签收",
        max_rework_rounds=3,
        nodes=[
            NodeSpec(
                key="mod_a",
                type="agent",
                name="模块 A 开发",
                workdir_subdir="module_a",
                harness="mock",
                declared_artifacts=["module_a/deliverable.py"],
            ),
            NodeSpec(
                key="mod_b",
                type="agent",
                name="模块 B 开发",
                workdir_subdir="module_b",
                harness="mock",
                declared_artifacts=["module_b/deliverable.py"],
            ),
            NodeSpec(
                key="verify_a",
                type="verify",
                name="模块 A 校验",
                depends_on=["mod_a"],
                workdir_subdir="module_a",
                commands=["python3 -m py_compile deliverable.py"],
                declared_artifacts=["deliverable.py"],
            ),
            NodeSpec(
                key="verify_b",
                type="verify",
                name="模块 B 校验",
                depends_on=["mod_b"],
                workdir_subdir="module_b",
                commands=["python3 -m py_compile deliverable.py"],
                declared_artifacts=["deliverable.py"],
            ),
            NodeSpec(
                key="review",
                type="review",
                name="集成只读复核",
                depends_on=["verify_a", "verify_b"],
                harness="mock",
                rework_target="mod_a",
            ),
            NodeSpec(
                key="signoff",
                type="approval",
                name="人工签收",
                depends_on=["review"],
                rework_target="mod_a",
            ),
        ],
    ),
]


async def seed_preset_templates(session: AsyncSession) -> None:
    """Insert built-in templates idempotently on startup."""
    for tpl in PRESET_TEMPLATES:
        validated = validate_template(tpl)
        existing = await session.scalar(
            select(WorkflowTemplate).where(
                WorkflowTemplate.name == tpl.name,
                WorkflowTemplate.version == tpl.version,
            )
        )
        if existing is not None:
            continue
        row = WorkflowTemplate(
            id=f"tpl_{uuid.uuid4().hex[:12]}",
            name=validated.template.name,
            version=validated.template.version,
            description=validated.template.description,
            max_rework_rounds=validated.template.max_rework_rounds,
            definition_json=validated.template.model_dump(mode="json"),
        )
        session.add(row)
        try:
            await session.commit()
        except IntegrityError:
            await session.rollback()
