"""FastAPI 出图调度页入口。"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import config, imaging
from .models import Priority
from .scheduler import Scheduler, StateStore
from .worker import WorkerPool

state = StateStore()
scheduler = Scheduler(state)
worker_pool: WorkerPool | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    os.makedirs(config.DATA_DIR, exist_ok=True)
    os.makedirs(config.OUTPUT_DIR, exist_ok=True)
    imaging.ensure_base_image()
    scheduler.init_regions()
    global worker_pool
    worker_pool = WorkerPool(scheduler, state)
    worker_pool.start()
    yield
    worker_pool.stop()


app = FastAPI(title="航片出图调度", lifespan=lifespan)

STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")


class JobIn(BaseModel):
    region_id: str
    kind: str = Field(pattern="^(thumbnail|preview)$")
    priority: Priority = Priority.NORMAL


@app.get("/api/state")
def get_state():
    return scheduler.snapshot()


@app.post("/api/jobs", status_code=201)
def create_job(body: JobIn):
    try:
        job = scheduler.submit_job(body.region_id, body.kind, body.priority)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return job.to_dict()


@app.post("/api/jobs/{job_id}/cancel")
def cancel_job(job_id: str):
    try:
        job = scheduler.cancel_job(job_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return job.to_dict()


@app.post("/api/reset")
def reset_state():
    try:
        scheduler.reset()
    except AssertionError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"ok": True}


@app.get("/api/base-image")
def base_image():
    return FileResponse(config.BASE_IMAGE_PATH, media_type="image/jpeg")


@app.get("/api/download/{job_id}")
def download(job_id: str):
    with state.lock:
        job = state.jobs.get(job_id)
        if job is None:
            raise HTTPException(404, "工单不存在")
        if job.status.value != "done" or not job.output_path:
            raise HTTPException(409, "工单尚未交图（撤回的工单不交图）")
        path = job.output_path
        kind = "thumb" if job.kind == "thumbnail" else "preview"
        filename = f"{job.id}_{kind}.jpg"
    if not os.path.exists(path):
        raise HTTPException(410, "成图文件已丢失")
    return FileResponse(
        path, media_type="image/jpeg",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'})


# 静态前端（挂载在最后，避免覆盖 /api）
app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="static")
