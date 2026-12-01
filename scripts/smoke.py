"""真实服务器冒烟：并行名额、运行中插加急 / 撤单 / 失败归还 / 下载。

用法：python scripts/smoke.py http://127.0.0.1:8011
"""
import io
import sys
import time

import httpx
from PIL import Image

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
c = httpx.Client(base_url=BASE, timeout=10)


def wait(predicate, desc, timeout=20):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        last = c.get("/api/state").json()
        if predicate(last):
            return last
        time.sleep(0.05)
    raise AssertionError(f"等待超时：{desc}")


def submit(region, kind, priority):
    r = c.post("/api/jobs", json={"region_id": region, "kind": kind,
                                  "priority": priority})
    r.raise_for_status()
    return r.json()


def start_order(s, job_id):
    op = next(o for o in s["ops"] if o["job_id"] == job_id)
    return op["start_order"]


def drained(s):
    return not s["running_op_ids"] and not any(
        o["status"] in ("pending", "ready") for o in s["ops"])


def main():
    c.post("/api/reset")

    print("== 1) 四区域同时下单：验证并行名额（总 2、准备合计 1） ==")
    jobs = [submit(rid, "thumbnail", "normal")
            for rid in ("r1", "r2", "r3", "r4")]

    # 抓到一个并行快照：运行中至多 2 道，其中准备工序至多 1 道
    snap = wait(lambda s: len(s["running_op_ids"]) >= 1, "首批工序开工")
    running = [o for o in snap["ops"] if o["status"] == "running"]
    print("   并行快照：", [(o["id"], o["kind"], o["region_id"])
                          for o in running])
    assert len(running) <= 2
    assert sum(o["kind"] in ("crop", "color") for o in running) <= 1
    cap = snap["capacity"]
    print("   名额：", cap)
    assert cap["max_concurrent"] == 2 and cap["max_shared"] == 1

    s = wait(drained, "四单全部走完")
    assert all(j["status"] == "done" for j in s["jobs"])
    print("   ✅ 四单全部交图；开工序号连续：",
          sorted(o["start_order"] for o in s["ops"]))

    print("\n== 2) 准备受限时出图并行：r1 新单 deliver 与 r2 裁切同时跑 ==")
    c.post("/api/reset")
    j1 = submit("r1", "thumbnail", "normal")
    wait(lambda s: next(j for j in s["jobs"]
                        if j["id"] == j1["id"])["status"] == "done",
         "r1 首单交图")
    submit("r2", "preview", "normal")
    j3 = submit("r1", "preview", "normal")

    def parallel_pair(s):
        runs = [o for o in s["ops"] if o["status"] == "running"]
        kinds = {o["kind"] for o in runs}
        return len(runs) == 2 and "deliver" in kinds and (
            "crop" in kinds or "color" in kinds)

    wait(parallel_pair, "出图与准备工序并行")
    print("   ✅ 观察到 deliver 与 crop/color 各占一个名额并行")
    s = wait(drained, "两单走完")
    assert all(j["status"] == "done" for j in s["jobs"])

    print("\n== 3) 加急插队：加急裁切早于同批普通裁切 ==")
    c.post("/api/reset")
    submit("r1", "preview", "normal")
    wait(lambda s: len(s["running_op_ids"]) == 1, "r1 裁切占住准备名额")
    jn = submit("r2", "preview", "normal")
    ju = submit("r3", "thumbnail", "urgent")
    s = wait(drained, "全部走完")
    urg_crop = next(o for o in s["ops"]
                    if o["region_id"] == "r3" and o["kind"] == "crop")
    r2_crop = next(o for o in s["ops"]
                   if o["region_id"] == "r2" and o["kind"] == "crop")
    print(f"   加急裁切 #{urg_crop['start_order']} vs "
          f"r2 普通裁切 #{r2_crop['start_order']}")
    assert urg_crop["start_order"] < r2_crop["start_order"]
    assert start_order(s, ju["id"]) < start_order(s, jn["id"])
    print("   ✅ 加急链路插队成功")

    print("\n== 4) 加急单运行中撤回：已开工做完、未开工跳过、不交图 ==")
    c.post("/api/reset")
    ju2 = submit("r4", "preview", "urgent")
    jn2 = submit("r2", "preview", "normal")
    wait(lambda s: any(o["status"] == "running"
                       for o in s["ops"] if o["region_id"] == "r4"),
         "r4 加急链开工")
    r = c.post(f"/api/jobs/{ju2['id']}/cancel")
    assert r.status_code == 200, r.text
    s = wait(lambda s: next(j for j in s["jobs"]
                            if j["id"] == jn2["id"])["status"] == "done",
             "普通单交图")
    r4 = [o for o in s["ops"] if o["region_id"] == "r4"]
    print("   r4 加急链终态:", {o["kind"]: o["status"] for o in r4})
    assert all(o["status"] in ("skipped", "done") for o in r4)
    assert any(o["status"] == "skipped" for o in r4)
    assert c.get(f"/api/download/{ju2['id']}").status_code == 409
    print("   ✅ 撤单不可下载；已开工照常完工，未开工跳过")

    print("\n== 5) 同区域共享：r1 两单只做一次裁切/校色 ==")
    c.post("/api/reset")
    a = submit("r1", "thumbnail", "normal")
    b = submit("r1", "preview", "normal")
    s = wait(lambda s: all(j["status"] == "done"
                           for j in s["jobs"]), "r1 两单交图")
    r1 = [o for o in s["ops"] if o["region_id"] == "r1"]
    counts = {k: sum(o["kind"] == k for o in r1)
              for k in ("crop", "color", "deliver")}
    print("   工序计数:", counts)
    assert counts == {"crop": 1, "color": 1, "deliver": 2}

    print("\n== 6) 下载普通单成图并校验 ==")
    r = c.get(f"/api/download/{b['id']}")
    r.raise_for_status()
    im = Image.open(io.BytesIO(r.content))
    print(f"   ✅ {b['id']} 成图 {im.format} {im.size}，{len(r.content)} 字节")
    assert im.format == "JPEG" and max(im.size) <= 960

    print("\n全部冒烟断言通过 🎉")


if __name__ == "__main__":
    main()
