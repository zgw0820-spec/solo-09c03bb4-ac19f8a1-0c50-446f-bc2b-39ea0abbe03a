"""调度核心：工序依赖、就绪判定、加急传播、撤单重排、并行名额派工。

线程模型：所有状态变更都在 ``StateStore.lock`` 内完成；多个工作器线程通过
``pick_next`` 拿到各自的工序后在锁外用 Pillow 加工，完成后再回锁内提交。

名额模型（见 config）：
- 出图台同时最多跑 ``MAX_CONCURRENT_OPS``（默认 2）道工序，两个名额都可用于出图；
- 裁切/校色是区域共享的准备工序，合计最多占 ``MAX_SHARED_OPS``（默认 1）个名额，
  即准备工序最多跑一道，另一个名额始终留给可并行的出图（deliver）。
每道工序在加工实际结束（完工或报错）后才归还自己占用的名额。
"""
from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field

from . import config
from .models import (
    ACTIVE_JOB_STATUSES, FINAL_JOB_STATUSES, Job, JobStatus, Op, OpKind,
    OpStatus, Priority, Region, next_id,
)


# 准备工序（占用“共享名额”）；deliver 出图工序占用普通名额
SHARED_KINDS = (OpKind.CROP, OpKind.COLOR)


# 内置区域（归一化坐标 x0,y0,x1,y1）
DEFAULT_REGIONS = [
    ("r1", "东区地块 A", (0.05, 0.08, 0.46, 0.52)),
    ("r2", "河道沿岸 B", (0.50, 0.42, 0.95, 0.88)),
    ("r3", "村落居民点 C", (0.18, 0.55, 0.48, 0.92)),
    ("r4", "西区农田 D", (0.55, 0.06, 0.92, 0.38)),
]


@dataclass
class Event:
    seq: int
    ts_mono: float
    level: str          # info / urgent / cancel / done / skip / fail
    message: str

    def to_dict(self) -> dict:
        return {"seq": self.seq, "ts": self.ts_mono,
                "level": self.level, "message": self.message}


@dataclass
class StateStore:
    lock: threading.RLock = field(default_factory=threading.RLock)
    wake: threading.Event = field(default_factory=threading.Event)
    regions: dict[str, Region] = field(default_factory=dict)
    ops: dict[str, Op] = field(default_factory=dict)
    jobs: dict[str, Job] = field(default_factory=dict)
    events: deque[Event] = field(default_factory=lambda: deque(maxlen=300))
    event_seq: int = 0
    start_counter: int = 0
    # 当前正在加工的工序（可能多道并行）；每个元素 (op_id, 是否占用共享名额)
    running: list[tuple[str, bool]] = field(default_factory=list)
    reset_count: int = 0

    # ---- 运行中工序的便捷视图 ------------------------------------------
    def running_op_ids(self) -> set[str]:
        return {oid for oid, _ in self.running}

    def running_shared_count(self) -> int:
        return sum(1 for _, shared in self.running if shared)

    def free_slots(self) -> tuple[int, int]:
        """返回 (剩余总名额, 剩余共享名额)。"""
        used = len(self.running)
        free_total = max(0, config.MAX_CONCURRENT_OPS - used)
        free_shared = max(0, config.MAX_SHARED_OPS - self.running_shared_count())
        return free_total, free_shared

    # ---- 事件 -----------------------------------------------------------
    def log(self, message: str, level: str = "info") -> None:
        self.event_seq += 1
        self.events.append(
            Event(self.event_seq, time.monotonic(), level, message))

    def notify(self) -> None:
        """唤醒工作器（接单/撤单/完成后调用）。"""
        self.wake.set()


class Scheduler:
    def __init__(self, state: StateStore):
        self.state = state

    # ================= 初始化 / 重置 ====================================
    def init_regions(self) -> None:
        with self.state.lock:
            if self.state.regions:
                return
            for rid, name, box in DEFAULT_REGIONS:
                self.state.regions[rid] = Region(rid, name, box)
            self.state.log("底图与 4 个作业区域已就绪")

    def reset(self) -> None:
        """测试用：清空工单与工序（仅在所有工作器空闲时允许）。"""
        with self.state.lock:
            assert not self.state.running, "有工序在运行，不能重置"
            self.state.ops.clear()
            self.state.jobs.clear()
            self.state.events.clear()
            self.state.event_seq = 0
            self.state.start_counter = 0
            self.state.running.clear()
            for r in self.state.regions.values():
                r.crop_op_id = None
                r.color_op_id = None
            self.state.reset_count += 1
            self.state.log("调度状态已重置")
            self.state.notify()

    # ================= 依赖图 / 加急传播 ================================
    def _active_jobs(self) -> list[Job]:
        return [j for j in self.state.jobs.values()
                if j.status in ACTIVE_JOB_STATUSES]

    def _urgent_roots(self) -> set[str]:
        """所有未撤回加急单的 deliver 工序，是加急传播的源头。"""
        roots: set[str] = set()
        for job in self._active_jobs():
            if job.priority == Priority.URGENT and job.deliver_op_id:
                roots.add(job.deliver_op_id)
        return roots

    def recompute_urgency(self) -> None:
        """只要有未撤回加急单（直接或间接）依赖某工序，它就按加急排。

        从加急 deliver 出发，沿依赖边（op.deps）正向追溯所有上游工序，
        被访问到的工序（含源头自身）全部标记为加急。
        """
        urgent_ids: set[str] = set()
        queue = deque(self._urgent_roots())
        while queue:
            oid = queue.popleft()
            if oid in urgent_ids or oid not in self.state.ops:
                continue
            urgent_ids.add(oid)
            for dep in self.state.ops[oid].deps:
                if dep not in urgent_ids:
                    queue.append(dep)
        for oid, op in self.state.ops.items():
            # 已开工/完工工序保留派工时的加急标记（历史事实）；
            # 未开工（含已跳过/失败）工序随当前工单情况动态重算，撤单后加急即解除。
            if op.status in (OpStatus.PENDING, OpStatus.READY,
                             OpStatus.SKIPPED, OpStatus.FAILED):
                op.urgent = oid in urgent_ids

    # ================= 就绪判定 =========================================
    def refresh_readiness(self) -> None:
        """前置产物齐全（依赖工序全部 DONE）才算就绪；记录就绪时刻。

        ready_mono 只在首次就绪时写入，保证同级 FIFO 按“就绪先后”。
        依赖若已 FAILED/SKIPPED，则该工序永远等不到产物，级联标记 FAILED。
        """
        now = time.monotonic()
        for op in self.state.ops.values():
            if op.status != OpStatus.PENDING:
                continue
            deps = [self.state.ops[d] for d in op.deps
                    if d in self.state.ops]
            if any(d.status in (OpStatus.FAILED, OpStatus.SKIPPED)
                   for d in deps):
                self._cascade_fail(op, deps)
                continue
            # 无前置（裁切）或依赖工序全部 DONE，即前置产物齐全
            if len(deps) == len(op.deps) and \
                    all(d.status == OpStatus.DONE for d in deps):
                op.status = OpStatus.READY
                if op.ready_mono is None:
                    op.ready_mono = now

    def _cascade_fail(self, op: Op, deps: list[Op]) -> None:
        """前置工序失败/跳过时，未开工的下游级联失败，相关工单标记失败。"""
        bad = next((d for d in deps
                    if d.status in (OpStatus.FAILED, OpStatus.SKIPPED)), None)
        reason = bad.id if bad else "前置工序"
        op.status = OpStatus.FAILED
        op.message = f"前置工序 {reason} 未产出，无法加工"
        op.finished_mono = time.monotonic()
        self.state.log(
            f"工序 {op.id}（{op.kind.value}）级联失败：{op.message}",
            level="fail")
        if op.kind == OpKind.DELIVER and op.job_id:
            job = self.state.jobs.get(op.job_id)
            if job and job.status in ACTIVE_JOB_STATUSES:
                job.status = JobStatus.FAILED
                job.output_path = None
                self.state.log(f"工单 {job.id} 因前置失败无法交图",
                               level="fail")

    def _reap_orphans(self) -> None:
        """撤单后重排：无人需要且未开工的工序标记 SKIPPED。

        - deliver：所属工单已撤回/完成即无人需要；
        - 区域共享工序（crop/color）：该区域没有任何活跃工单需要即跳过。
        已开工（RUNNING）或已完成的工序不受影响，照常做完/保留。
        跳过会让仍在等待它的下游在 refresh_readiness 中级联失败。
        """
        active_by_region: dict[str, int] = {}
        for job in self._active_jobs():
            active_by_region[job.region_id] = \
                active_by_region.get(job.region_id, 0) + 1

        for op in list(self.state.ops.values()):
            if op.status not in (OpStatus.PENDING, OpStatus.READY):
                continue
            if op.kind == OpKind.DELIVER:
                job = self.state.jobs.get(op.job_id or "")
                if not job or job.status not in ACTIVE_JOB_STATUSES:
                    op.status = OpStatus.SKIPPED
                    op.message = "工单已撤回，无需出图"
                    self.state.log(f"工序 {op.id} 跳过（{op.message}）",
                                   level="skip")
            else:
                if active_by_region.get(op.region_id, 0) == 0:
                    op.status = OpStatus.SKIPPED
                    op.message = f"区域 {op.region_id} 已无有效工单"
                    self.state.log(
                        f"工序 {op.id}（{op.kind.value}）跳过：{op.message}",
                        level="skip")

    # ================= 接单 =============================================
    def _ensure_region_chain(self, region: Region) -> tuple[str, str]:
        """确保区域的 crop -> color 两道共享工序存在；已跳过/失败则按新单重建。

        同一区域的所有工单共用这两道工序，各只做一次。
        """
        crop = (self.state.ops.get(region.crop_op_id)
                if region.crop_op_id else None)
        if crop is None or crop.status in (OpStatus.SKIPPED, OpStatus.FAILED):
            crop = Op(
                id=next_id("op"), kind=OpKind.CROP, region_id=region.id,
                job_id=None,
            )
            self.state.ops[crop.id] = crop
            region.crop_op_id = crop.id
            self.state.log(f"区域 {region.id} 创建裁切工序 {crop.id}")

        color = (self.state.ops.get(region.color_op_id)
                 if region.color_op_id else None)
        # crop 被重建后，color 若依赖旧 crop（已跳过/失败）也要重建
        stale = color is not None and color.status in (
            OpStatus.SKIPPED, OpStatus.FAILED)
        wrong_dep = (color is not None and crop.id not in color.deps)
        if color is None or stale or wrong_dep:
            color = Op(
                id=next_id("op"), kind=OpKind.COLOR, region_id=region.id,
                job_id=None, deps=[crop.id],
            )
            self.state.ops[color.id] = color
            region.color_op_id = color.id
            self.state.log(f"区域 {region.id} 创建校色工序 {color.id}")
        return crop.id, color.id

    def submit_job(self, region_id: str, kind: str,
                   priority: Priority) -> Job:
        kind = kind.strip().lower()
        if kind not in ("thumbnail", "preview"):
            raise ValueError("kind 必须是 thumbnail 或 preview")
        if not isinstance(priority, Priority):
            priority = Priority(priority)
        with self.state.lock:
            region = self.state.regions.get(region_id)
            if region is None:
                raise KeyError(f"未知区域 {region_id}")

            crop_id, color_id = self._ensure_region_chain(region)
            job = Job(id=next_id("job"), region_id=region_id, kind=kind,
                      priority=priority)
            deliver = Op(
                id=next_id("op"), kind=OpKind.DELIVER, region_id=region_id,
                job_id=job.id, deps=[color_id],
            )
            job.deliver_op_id = deliver.id
            self.state.jobs[job.id] = job
            self.state.ops[deliver.id] = deliver

            self.recompute_urgency()
            self.refresh_readiness()
            tag = "加急" if priority == Priority.URGENT else "普通"
            self.state.log(
                f"接单 {job.id}（{tag}，{region.name}，"
                f"{'缩略图' if kind == 'thumbnail' else '预览图'}）"
                f"，出图工序 {deliver.id}",
                level="urgent" if priority == Priority.URGENT else "info")
            self.state.notify()
            return job

    # ================= 撤单 =============================================
    def cancel_job(self, job_id: str) -> Job:
        with self.state.lock:
            job = self.state.jobs.get(job_id)
            if job is None:
                raise KeyError(f"未知工单 {job_id}")
            if job.status in FINAL_JOB_STATUSES:
                raise ValueError(f"工单 {job_id} 已终态（{job.status.value}），不能撤回")
            job.status = JobStatus.CANCELLED
            job.output_path = None
            self.state.log(f"撤单 {job_id}，按剩余工单重新排产",
                           level="cancel")
            # 撤单后重排：加急标志、就绪、孤儿工序全部重算
            self._reap_orphans()
            self.recompute_urgency()
            self.refresh_readiness()
            self.state.notify()
            return job

    # ================= 派工 =============================================
    def pick_next(self) -> Op | None:
        """工作器取下一步并原子认领：只派 READY 工序，受两类名额约束。

        名额规则：总并行数不超过 ``MAX_CONCURRENT_OPS``（默认 2）；
        裁切/校色是准备工序，合计不超过 ``MAX_SHARED_OPS``（默认 1），
        两个总名额都可用于出图（deliver）。每个工作器线程一次只认领一道，
        名额由多个线程经本方法在锁内重复调用来填满：准备名额已满时，
        跳过准备工序继续选出图工序，保证“准备受限时出图仍能占满另一名额”。

        排序键：加急优先 → 就绪先后（ready_mono FIFO）→ 接单先后。
        READY→RUNNING 的翻转在同一把锁内完成，关闭“选中后、开工前被
        撤单跳过”的竞态：撤单只能跳过仍处于 PENDING/READY 的工序。
        """
        with self.state.lock:
            self.recompute_urgency()
            self.refresh_readiness()
            free_total, free_shared = self.state.free_slots()
            if free_total <= 0:
                return None

            candidates = [op for op in self.state.ops.values()
                          if op.status == OpStatus.READY]
            if not candidates:
                return None
            candidates.sort(key=lambda op: (
                0 if op.urgent else 1,
                op.ready_mono if op.ready_mono is not None else float("inf"),
                op.created_mono,
                op.id,
            ))

            for op in candidates:
                is_shared = op.kind in SHARED_KINDS
                if is_shared and free_shared <= 0:
                    continue  # 准备名额已满：跳过它，继续找可并行的出图工序
                self._claim(op, shared=is_shared)
                return op
            return None  # 剩余就绪工序全是准备工序且共享名额已满

    def _claim(self, op: Op, shared: bool) -> None:
        """锁内把 READY 工序翻转为 RUNNING 并登记名额占用。"""
        self.state.start_counter += 1
        op.status = OpStatus.RUNNING
        op.started_mono = time.monotonic()
        op.start_order = self.state.start_counter
        self.state.running.append((op.id, shared))
        if op.kind == OpKind.DELIVER:
            job = self.state.jobs.get(op.job_id or "")
            if job and job.status == JobStatus.QUEUED:
                job.status = JobStatus.RUNNING
        tag = "【加急】" if op.urgent else ""
        slot_tag = "准备名额" if shared else "出图名额"
        self.state.log(
            f"开工 #{op.start_order} {tag}{self._op_label(op)}（占{slot_tag}）",
            level="urgent" if op.urgent else "info")

    def _release_slot(self, op: Op) -> None:
        """工序实际结束（完工/报错）后归还它自己占用的名额。"""
        before = len(self.state.running)
        self.state.running = [(oid, s) for (oid, s) in self.state.running
                              if oid != op.id]
        if len(self.state.running) == before:
            # 兜底：登记缺失时只记日志，不影响后续派工
            self.state.log(f"工序 {op.id} 结束但未找到名额登记",
                           level="fail")

    def mark_done(self, op: Op, output_path: str | None) -> None:
        with self.state.lock:
            op.status = OpStatus.DONE
            op.finished_mono = time.monotonic()
            op.output_path = output_path
            self._release_slot(op)
            label = self._op_label(op)
            self.state.log(f"完工 {label}（名额已归还）")

            if op.kind == OpKind.DELIVER:
                job = self.state.jobs.get(op.job_id or "")
                if job:
                    if job.status == JobStatus.CANCELLED:
                        # 运行期间被撤回：工序照常做完，但不交图
                        self.state.log(
                            f"工单 {job.id} 已撤回，产物不交付",
                            level="cancel")
                    else:
                        job.status = JobStatus.DONE
                        job.output_path = output_path
                        self.state.log(
                            f"工单 {job.id} 交图，可下载成图", level="done")

            # 新产物可能让下游就绪
            self.recompute_urgency()
            self.refresh_readiness()
            self.state.notify()

    def mark_failed(self, op: Op, err: Exception) -> None:
        with self.state.lock:
            op.status = OpStatus.FAILED
            op.message = repr(err)
            op.finished_mono = time.monotonic()
            # 报错也要归还名额，腾出的名额可立即派给其他就绪工序
            self._release_slot(op)
            self.state.log(f"工序 {op.id} 失败：{err!r}（名额已归还）",
                           level="fail")
            if op.kind == OpKind.DELIVER and op.job_id:
                job = self.state.jobs.get(op.job_id)
                if job and job.status in ACTIVE_JOB_STATUSES:
                    job.status = JobStatus.FAILED
                    job.output_path = None
            # 失败可能让下游级联失败、也腾出了名额给其他工序
            self.recompute_urgency()
            self.refresh_readiness()
            self.state.notify()

    def _op_label(self, op: Op) -> str:
        region = self.state.regions.get(op.region_id)
        rname = region.name if region else op.region_id
        if op.kind == OpKind.DELIVER:
            job = self.state.jobs.get(op.job_id or "")
            kname = "缩略图" if (job and job.kind == "thumbnail") else "预览图"
            return f"{op.id}（{rname} 出图/{kname}）"
        kind_name = {OpKind.CROP: "裁切", OpKind.COLOR: "校色"}[op.kind]
        return f"{op.id}（{rname} {kind_name}）"

    # ================= 快照 =============================================
    def snapshot(self) -> dict:
        with self.state.lock:
            self.recompute_urgency()
            self.refresh_readiness()
            running_ids = self.state.running_op_ids()
            running_ops = [self.state.ops[oid] for oid in running_ids
                           if oid in self.state.ops]
            running_ops.sort(key=lambda o: o.start_order or 0)
            free_total, free_shared = self.state.free_slots()
            return {
                "regions": [r.to_dict()
                            for r in self.state.regions.values()],
                "jobs": [j.to_dict() for j in self.state.jobs.values()],
                "ops": sorted(
                    (op.to_dict() for op in self.state.ops.values()),
                    key=lambda d: (d["start_order"] or 10 ** 9,
                                   d["ready_at"] or float("inf"),
                                   d["id"])),
                "events": [e.to_dict() for e in self.state.events],
                "running_op_ids": sorted(running_ids),
                "running_ops": [
                    {"id": o.id, "start_order": o.start_order,
                     "kind": o.kind.value, "region_id": o.region_id,
                     "urgent": o.urgent}
                    for o in running_ops],
                # 兼容旧字段：单工序运行时回填，多个时取最先开工的
                "running_op_id": running_ops[0].id if running_ops else None,
                "running_start_order": (
                    running_ops[0].start_order if running_ops else None),
                "next_start_order": self.state.start_counter + 1,
                "capacity": {
                    "max_concurrent": config.MAX_CONCURRENT_OPS,
                    "max_shared": config.MAX_SHARED_OPS,
                    "running": len(self.state.running),
                    "running_shared": self.state.running_shared_count(),
                    "free_total": free_total,
                    "free_shared": free_shared,
                },
            }
