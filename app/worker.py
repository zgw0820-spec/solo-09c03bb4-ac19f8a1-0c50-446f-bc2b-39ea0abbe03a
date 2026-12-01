"""单个后台工作器：只派发已就绪工序，锁外跑 Pillow 加工。"""
from __future__ import annotations

import os
import threading
import time

from . import config, imaging
from .models import OpKind
from .scheduler import Scheduler, StateStore


class Worker(threading.Thread):
    def __init__(self, scheduler: Scheduler, state: StateStore):
        super().__init__(name="imaging-worker", daemon=True)
        self.scheduler = scheduler
        self.state = state
        self._stop_event = threading.Event()

    def stop(self) -> None:
        self._stop_event.set()
        self.state.wake.set()

    def run(self) -> None:
        while not self._stop_event.is_set():
            # pick_next 在锁内原子完成 READY→RUNNING 认领
            op = self.scheduler.pick_next()
            if op is None:
                # 等待接单/撤单/完工唤醒，超时后兜底再轮询一次
                self.state.wake.wait(timeout=config.POLL_INTERVAL)
                self.state.wake.clear()
                continue
            try:
                out_path = self._execute(op)
                self.scheduler.mark_done(op, out_path)
            except Exception as exc:  # noqa: BLE001 - 加工失败要落库并继续
                self.scheduler.mark_failed(op, exc)

    # ------------------------------------------------------------------
    def _execute(self, op) -> str:
        # 模拟工序耗时，让网页上能观察到“运行中仍可接单/撤单”的调度过程
        if config.OP_DELAY > 0:
            time.sleep(config.OP_DELAY)

        region = self.state.regions[op.region_id]
        if op.kind == OpKind.CROP:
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
