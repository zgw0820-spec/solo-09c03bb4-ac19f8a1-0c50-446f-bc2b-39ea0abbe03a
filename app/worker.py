"""后台工作器池：线程数等于总名额，每线程只派发已就绪工序，锁外跑 Pillow。

调度名额（总并行 2、准备工序合计 1）由 :class:`~app.scheduler.Scheduler`
在 ``pick_next`` 内统一仲裁；工作器只负责“认领一道 → 锁外加工 → 回锁提交”。
每道工序在加工实际结束（完工或报错）后才由调度器归还名额。
"""
from __future__ import annotations

import os
import threading
import time

from . import config, imaging
from .models import OpKind
from .scheduler import Scheduler, StateStore


class Worker(threading.Thread):
    def __init__(self, scheduler: Scheduler, state: StateStore, index: int):
        super().__init__(name=f"imaging-worker-{index}", daemon=True)
        self.scheduler = scheduler
        self.state = state
        self.index = index
        self._stop_event = threading.Event()

    def stop(self) -> None:
        self._stop_event.set()
        self.state.wake.set()

    def run(self) -> None:
        while not self._stop_event.is_set():
            # pick_next 在锁内原子完成 READY→RUNNING 认领并做名额仲裁
            op = self.scheduler.pick_next()
            if op is None:
                # 等待接单/撤单/完工唤醒，超时后兜底再轮询一次
                self.state.wake.wait(timeout=config.POLL_INTERVAL)
                self.state.wake.clear()
                continue
            try:
                out_path = self._execute(op)
                self.scheduler.mark_done(op, out_path)
            except Exception as exc:  # noqa: BLE001 - 加工失败要落库并归还名额
                self.scheduler.mark_failed(op, exc)

    # ------------------------------------------------------------------
    def _execute(self, op) -> str:
        # 模拟工序耗时，让网页上能观察到“运行中仍可接单/撤单”的调度过程
        if config.OP_DELAY > 0:
            time.sleep(config.OP_DELAY)

        region = self.state.regions[op.region_id]
        if op.kind == OpKind.CROP:
            if config.FAULT_CROP or (
                    config.FAULT_CROP_REGION
                    and config.FAULT_CROP_REGION == op.region_id):
                raise RuntimeError(
                    "故障注入：裁切工序模拟报错"
                    f"（region={op.region_id}）")
            out = os.path.join(config.OUTPUT_DIR, op.id, "crop.jpg")
            imaging.crop_region(config.BASE_IMAGE_PATH, region.box, out)
            return out

        if op.kind == OpKind.COLOR:
            dep = self.state.ops[op.deps[0]]
            if not dep.output_path or not os.path.exists(dep.output_path):
                raise RuntimeError(f"校色缺少裁切产物：{dep.id}")
            out = os.path.join(config.OUTPUT_DIR, op.id, "color.jpg")
            imaging.color_grade(dep.output_path, out)
            return out

        # deliver
        dep = self.state.ops[op.deps[0]]
        if not dep.output_path or not os.path.exists(dep.output_path):
            raise RuntimeError(f"出图缺少校色产物：{dep.id}")
        job = self.state.jobs[op.job_id]
        suffix = "thumb" if job.kind == "thumbnail" else "preview"
        out = os.path.join(config.OUTPUT_DIR, op.id, f"{suffix}.jpg")
        imaging.deliver_image(dep.output_path, out, job.kind)
        return out


class WorkerPool:
    """与总名额等数的工作器线程池（默认 2 个线程）。"""

    def __init__(self, scheduler: Scheduler, state: StateStore,
                 size: int | None = None):
        self.state = state
        self.workers = [
            Worker(scheduler, state, i + 1)
            for i in range(size or config.MAX_CONCURRENT_OPS)
        ]

    def start(self) -> None:
        for w in self.workers:
            w.start()

    def stop(self) -> None:
        for w in self.workers:
            w.stop()
        for w in self.workers:
            w.join(timeout=5)
