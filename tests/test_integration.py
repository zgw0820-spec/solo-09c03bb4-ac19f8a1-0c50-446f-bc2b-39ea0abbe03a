"""端到端集成测试：真实后台工作器 + Pillow 加工 + HTTP API。"""
import io
import time

from PIL import Image


def _submit(client, region, kind, priority):
    r = client.post("/api/jobs", json={
        "region_id": region, "kind": kind, "priority": priority})
    assert r.status_code == 201, r.text
    return r.json()


def _wait_job(client, job_id, status, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        s = client.get("/api/state").json()
        job = next(j for j in s["jobs"] if j["id"] == job_id)
        if job["status"] == status:
            return s, job
        time.sleep(0.05)
    raise AssertionError(f"工单 {job_id} 未在 {timeout}s 内到达 {status}")


def _wait_drain(client, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        s = client.get("/api/state").json()
        if s["running_op_id"] is None and not any(
                o["status"] in ("pending", "ready") for o in s["ops"]):
            return s
        time.sleep(0.05)
    raise AssertionError("工序未在超时内全部走完")


def test_full_pipeline_produces_downloadable_images(client):
    j1 = _submit(client, "r1", "thumbnail", "normal")
    j2 = _submit(client, "r1", "preview", "normal")   # 同区域，共享前两道
    s = _wait_drain(client)

    jobs = {j["id"]: j for j in s["jobs"]}
    assert jobs[j1["id"]]["status"] == "done"
    assert jobs[j2["id"]]["status"] == "done"

    # 同区域裁切/校色各只做一次：2 单 -> 4 道工序
    r1_ops = [o for o in s["ops"] if o["region_id"] == "r1"]
    assert sum(o["kind"] == "crop" for o in r1_ops) == 1
    assert sum(o["kind"] == "color" for o in r1_ops) == 1
    assert sum(o["kind"] == "deliver" for o in r1_ops) == 2
    assert len({o["id"] for o in r1_ops if o["status"] == "done"}) == 4

    # 下载产物，用 Pillow 校验尺寸与格式
    r = client.get(f"/api/download/{j1['id']}")
    assert r.status_code == 200
    im = Image.open(io.BytesIO(r.content))
    assert im.format == "JPEG"
    assert max(im.size) <= 320

    r = client.get(f"/api/download/{j2['id']}")
    im = Image.open(io.BytesIO(r.content))
    assert max(im.size) <= 960

    # 底图可访问
    assert client.get("/api/base-image").status_code == 200


def test_urgent_insertion_reorders_dispatch(client):
    # 先铺两张普通单，r1 的裁切会先开工
    j_r1 = _submit(client, "r1", "preview", "normal")
    j_r2 = _submit(client, "r2", "preview", "normal")

    # 等到第一道工序（r1 裁切）真正开工后，插入加急单
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        s = client.get("/api/state").json()
        if s["running_op_id"]:
            break
        time.sleep(0.02)
    else:
        raise AssertionError("工作器未开工")

    j_urg = _submit(client, "r3", "thumbnail", "urgent")

    s = _wait_drain(client)
    urg_deliver = next(
        o for o in s["ops"] if o["job_id"] == j_urg["id"])
    r2_deliver = next(
        o for o in s["ops"] if o["job_id"] == j_r2["id"])
    r1_deliver = next(
        o for o in s["ops"] if o["job_id"] == j_r1["id"])

    # 加急单整条链在 r2 出图之前完成派工
    assert urg_deliver["start_order"] < r2_deliver["start_order"]
    # r1 第一道已先开工（不可抢占），但加急链整体早于 r1 出图
    assert urg_deliver["start_order"] < r1_deliver["start_order"]
    # 加急链所有工序都带加急标志
    urg_chain = [o for o in s["ops"] if o["region_id"] == "r3"]
    assert all(o["urgent"] for o in urg_chain)

    s, job = _wait_job(client, j_urg["id"], "done")
    assert client.get(f"/api/download/{job['id']}").status_code == 200


def test_cancel_urgent_skips_chain_and_no_handover(client):
    j_urg = _submit(client, "r4", "preview", "urgent")
    j_norm = _submit(client, "r2", "thumbnail", "normal")

    # 在加急单的裁切完工前撤回（若已完工也无妨，后续工序会被跳过）
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        s = client.get("/api/state").json()
        r4 = [o for o in s["ops"] if o["region_id"] == "r4"]
        if any(o["status"] == "running" for o in r4):
            break
        time.sleep(0.02)
    client.post(f"/api/jobs/{j_urg['id']}/cancel")

    s, job = _wait_job(client, j_urg["id"], "cancelled")
    assert job["output_path"] is None
    # 撤回工单不能下载
    r = client.get(f"/api/download/{j_urg['id']}")
    assert r.status_code == 409

    # r4 未开工工序全部跳过，已开工的照常做完
    r4_ops = [o for o in s["ops"] if o["region_id"] == "r4"]
    assert all(o["status"] in ("skipped", "done", "running") for o in r4_ops)
    assert any(o["status"] == "skipped" for o in r4_ops)

    # 普通单不受影响，最终正常交图
    s, job2 = _wait_job(client, j_norm["id"], "done")
    assert client.get(f"/api/download/{job2['id']}").status_code == 200

    # 未开工工序的加急已解除；撤单前已开工/完工的工序保留派工时的加急标记
    assert all(not o["urgent"] for o in s["ops"]
               if o["status"] in ("pending", "ready", "skipped"))


def test_cancel_running_job_then_resubmit_same_region(client):
    j1 = _submit(client, "r3", "preview", "normal")
    # 等到有工序开工再撤，覆盖“已开工照常做完、下游跳过”
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        s = client.get("/api/state").json()
        if s["running_op_id"]:
            break
        time.sleep(0.02)
    client.post(f"/api/jobs/{j1['id']}/cancel")
    _wait_job(client, j1["id"], "cancelled")

    # 同区域重新下单：跳过的链路会重建并完整跑通
    j2 = _submit(client, "r3", "thumbnail", "normal")
    s, job = _wait_job(client, j2["id"], "done")
    r = client.get(f"/api/download/{job['id']}")
    assert r.status_code == 200
    im = Image.open(io.BytesIO(r.content))
    assert max(im.size) <= 320

    # 事件流记录了开工顺序与跳过事件
    msgs = " ".join(e["message"] for e in s["events"])
    assert "开工 #1" in msgs
    assert "跳过" in msgs


def test_cancel_terminal_job_rejected(client):
    j1 = _submit(client, "r1", "thumbnail", "normal")
    _wait_job(client, j1["id"], "done")
    r = client.post(f"/api/jobs/{j1['id']}/cancel")
    assert r.status_code == 409
