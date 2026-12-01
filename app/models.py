"""领域模型：工单、工序、区域。"""
from __future__ import annotations

import enum
import itertools
import time
from dataclasses import dataclass, field
from typing import Optional


class Priority(str, enum.Enum):
    NORMAL = "normal"
    URGENT = "urgent"


class JobStatus(str, enum.Enum):
    QUEUED = "queued"          # 已接单，等待出图
    RUNNING = "running"        # 出图工序已开工
    DONE = "done"              # 已交图
    CANCELLED = "cancelled"    # 已撤回，不交图
    FAILED = "failed"          # 出图工序（或其前置）报错，无法交图


class OpKind(str, enum.Enum):
    CROP = "crop"              # 裁切（区域共享，占共享名额）
    COLOR = "color"            # 校色（区域共享，占共享名额）
    DELIVER = "deliver"        # 缩放成缩略图/预览图（单工单，占出图名额）


class OpStatus(str, enum.Enum):
    PENDING = "pending"        # 等待前置产物
    READY = "ready"            # 前置产物齐全，可派工
    RUNNING = "running"        # 已开工
    DONE = "done"
    SKIPPED = "skipped"        # 无人需要，且尚未开工
    FAILED = "failed"


# 可被派工的终态之外的状态
ACTIVE_JOB_STATUSES = {JobStatus.QUEUED, JobStatus.RUNNING}
FINAL_JOB_STATUSES = {JobStatus.DONE, JobStatus.CANCELLED, JobStatus.FAILED}


_id_counter = itertools.count(1)


def next_id(prefix: str) -> str:
    return f"{prefix}-{next(_id_counter):04d}"


@dataclass
class Op:
    id: str
    kind: OpKind
    region_id: str
    job_id: Optional[str]              # 仅 deliver 工序属于某个工单
    deps: list[str] = field(default_factory=list)
    status: OpStatus = OpStatus.PENDING
    urgent: bool = False
    output_path: Optional[str] = None
    created_mono: float = field(default_factory=time.monotonic)
    ready_mono: Optional[float] = None   # 就绪时刻，用于同级 FIFO
    started_mono: Optional[float] = None
    finished_mono: Optional[float] = None
    start_order: Optional[int] = None    # 实际开工顺序（从 1 开始）
    message: str = ""

    def is_ready(self) -> bool:
        return self.status == OpStatus.READY

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "kind": self.kind.value,
            "region_id": self.region_id,
            "job_id": self.job_id,
            "deps": list(self.deps),
            "status": self.status.value,
            "urgent": self.urgent,
            "output_path": self.output_path,
            "ready_at": self.ready_mono,
            "started_at": self.started_mono,
            "finished_at": self.finished_mono,
            "start_order": self.start_order,
            "message": self.message,
        }


@dataclass
class Job:
    id: str
    region_id: str
    kind: str                            # thumbnail / preview
    priority: Priority
    status: JobStatus = JobStatus.QUEUED
    deliver_op_id: Optional[str] = None
    created_mono: float = field(default_factory=time.monotonic)
    output_path: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "region_id": self.region_id,
            "kind": self.kind,
            "priority": self.priority.value,
            "status": self.status.value,
            "deliver_op_id": self.deliver_op_id,
            "created_at": self.created_mono,
            "output_path": self.output_path,
        }


@dataclass
class Region:
    id: str
    name: str
    # 相对航片的归一化坐标 (x0, y0, x1, y1)
    box: tuple[float, float, float, float]
    crop_op_id: Optional[str] = None
    color_op_id: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "box": list(self.box),
            "crop_op_id": self.crop_op_id,
            "color_op_id": self.color_op_id,
        }
