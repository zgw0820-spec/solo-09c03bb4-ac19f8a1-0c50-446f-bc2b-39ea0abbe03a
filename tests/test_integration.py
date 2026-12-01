"""端到端集成测试：真实双工作器池 + Pillow 加工 + HTTP API。"""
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
        if not s["running_op_ids"] and not any(
                o["status"] in ("pending", "ready") for o in s["ops"]):
            return s
        time.sleep(0.05)
    raise AssertionError("工序未在超时内全部走完")


def _wait_running_count(client, count, timeout=5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        s = client.get("/api/state").json()
        if len(s["running_op_ids"]) == count:
            return s
        time.sleep(0.02)
    raise AssertionError(f"运行中工序数未在 {timeout}s 内到达 {count}")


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


def test_two_ops_run_concurrently_but_shared_prep_serially(client):
    # 四个区域同时下单：四个裁切竞争“唯一的准备名额”
    jobs = [_submit(client, rid, "thumbnail", "normal")
            for rid in ("r1", "r2", "r3", "r4")]

    # 首批最多两道并行，且其中至多一道是裁切/校色
    s = _wait_running_count(client, 2)
    running = [o for o in s["ops"] if o["status"] == "running"]
    shared = [o for o in running if o["kind"] in ("crop", "color")]
    assert len(shared) <= 1
    assert len(running) <= 2
    assert s["capacity"]["running_shared"] <= 1

    s = _wait_drain(client)
    # 每个区域完整跑完 crop -> color -> deliver，全部交图
    for j in jobs:
        job = next(x for x in s["jobs"] if x["id"] == j["id"])
        assert job["status"] == "done"
    for rid in ("r1", "r2", "r3", "r4"):
        chain = [o for o in s["ops"] if o["region_id"] == rid]
        assert {o["kind"] for o in chain} == {"crop", "color", "deliver"}
        assert all(o["status"] == "done" for o in chain)

    # 开工序号连续、唯一
    orders = [o["start_order"] for o in s["ops"]]
    assert sorted(orders) == list(range(1, len(orders) + 1))


def test_deliver_runs_in_parallel_with_prep_and_continues_when_prep_blocked(client):
    # r1 先单独跑完前两道并交图；同区域再下一单，其 deliver 立即就绪
    j1 = _submit(client, "r1", "thumbnail", "normal")
    _wait_job(client, j1["id"], "done")

    # r2 下单产生准备工序（占唯一准备名额）；r1 新单的 deliver 占出图名额
    j2 = _submit(client, "r2", "preview", "normal")
    j3 = _submit(client, "r1", "preview", "normal")

    deadline = time.monotonic() + 5
    saw_parallel_pair = False
    while time.monotonic() < deadline:
        s = client.get("/api/state").json()
        running = [o for o in s["ops"] if o["status"] == "running"]
        kinds = {o["kind"] for o in running}
        if len(running) == 2 and "deliver" in kinds and (
                "crop" in kinds or "color" in kinds):
            saw_parallel_pair = True
            break
        time.sleep(0.02)
    assert saw_parallel_pair, "准备工序占名额时，出图工序应能并行占用另一名额"

    s = _wait_drain(client)
    assert next(j for j in s["jobs"] if j["id"] == j2["id"])["status"] == "done"
    assert next(j for j in s["jobs"] if j["id"] == j3["id"])["status"] == "done"


def test_urgent_insertion_reorders_dispatch(client):
    # 先铺一张普通单，其裁切占住唯一的准备名额
    j_r1 = _submit(client, "r1", "preview", "normal")
    _wait_running_count(client, 1)

    # 再插一张普通单和一张加急单：r2 裁切与 r3 加急裁切都在等准备名额，
    # 名额释放后加急必须插队，排在 r2 普通裁切前面
    j_r2 = _submit(client, "r2", "preview", "normal")
    j_urg = _submit(client, "r3", "thumbnail", "urgent")

    s = _wait_drain(client)
    urg_chain = [o for o in s["ops"] if o["region_id"] == "r3"]
    r2_crop = next(o for o in s["ops"]
                   if o["region_id"] == "r2" and o["kind"] == "crop")
    urg_crop = next(o for o in urg_chain if o["kind"] == "crop")

    # 加急链所有工序都带加急标志
    assert all(o["urgent"] for o in urg_chain)
    # 加急裁切抢在 r2 普通裁切之前开工
    assert urg_crop["start_order"] < r2_crop["start_order"]
    # 加急单出图也早于 r2 普通单出图
    urg_deliver = next(o for o in s["ops"] if o["job_id"] == j_urg["id"])
    r2_deliver = next(o for o in s["ops"] if o["job_id"] == j_r2["id"])
    assert urg_deliver["start_order"] < r2_deliver["start_order"]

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
        if s["running_op_ids"]:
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


def test_failed_op_releases_slot_and_others_continue(client, monkeypatch):
    # 让 r1 的裁切必然报错（按输出路径区分，不影响其他区域）
    from app import imaging

    real_crop = imaging.crop_region

    def boom(base_path, region_box, out_path):
        # r1 的归一化框 x0=0.05（见 scheduler.DEFAULT_REGIONS），只让 r1 报错
        if abs(region_box[0] - 0.05) < 1e-9:
            raise RuntimeError("模拟裁切磁盘故障")
        return real_crop(base_path, region_box, out_path)

    monkeypatch.setattr(imaging, "crop_region", boom)

    j_bad = _submit(client, "r1", "thumbnail", "normal")
    j_ok = _submit(client, "r2", "preview", "normal")

    # r1 整条链失败、工单 failed；r2 不受影响照常交图
    s, bad_job = _wait_job(client, j_bad["id"], "failed", timeout=15)
    assert bad_job["output_path"] is None
    r1_ops = [o for o in s["ops"] if o["region_id"] == "r1"]
    assert any(o["status"] == "failed" for o in r1_ops)
    # 报错后名额归还，r2 最终跑通
    s, ok_job = _wait_job(client, j_ok["id"], "done", timeout=15)
    assert client.get(f"/api/download/{ok_job['id']}").status_code == 200

    # 失败事件与名额归还都有记录
    msgs = " ".join(e["message"] for e in s["events"])
    assert "失败" in msgs and "名额已归还" in msgs


def test_cancel_terminal_job_rejected(client):
    j1 = _submit(client, "r1", "thumbnail", "normal")
    _wait_job(client, j1["id"], "done")
    r = client.post(f"/api/jobs/{j1['id']}/cancel")
    assert r.status_code == 409
