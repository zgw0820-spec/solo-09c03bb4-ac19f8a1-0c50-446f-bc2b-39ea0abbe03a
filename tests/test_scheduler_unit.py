"""调度器纯逻辑单元测试：不启动工作器线程，手动驱动工序状态。

覆盖：共享链路、就绪判定、加急传播、撤单重排，以及双名额并行规则——
总并行至多 2、裁切/校色合计至多 1（另一个名额始终可用于出图）、
报错/完工才归还名额、失败级联与失败后继续派工。
"""
import pytest

from app.models import JobStatus, OpKind, OpStatus, Priority
from app.scheduler import Scheduler, StateStore


@pytest.fixture()
def sch():
    state = StateStore()
    s = Scheduler(state)
    s.init_regions()
    return s


def _ops_of(sch, region_id, kind=None):
    out = [op for op in sch.state.ops.values() if op.region_id == region_id]
    if kind:
        out = [op for op in out if op.kind == kind]
    return out


def _claim_all(sch):
    """把当前可用名额全部认领出来，返回被认领的工序（按认领顺序）。"""
    claimed = []
    while True:
        op = sch.pick_next()
        if op is None:
            return claimed
        claimed.append(op)


def test_submit_creates_shared_chain_and_private_deliver(sch):
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    sch.submit_job("r1", "preview", Priority.URGENT)

    crops = _ops_of(sch, "r1", OpKind.CROP)
    colors = _ops_of(sch, "r1", OpKind.COLOR)
    delivers = _ops_of(sch, "r1", OpKind.DELIVER)
    # 同区域两道共享工序各只做一次，两个工单各有一道出图工序
    assert len(crops) == 1
    assert len(colors) == 1
    assert len(delivers) == 2
    assert colors[0].deps == [crops[0].id]
    assert {d.deps[0] for d in delivers} == {colors[0].id}


def test_only_ready_when_prerequisites_complete(sch):
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    crop = _ops_of(sch, "r1", OpKind.CROP)[0]
    color = _ops_of(sch, "r1", OpKind.COLOR)[0]
    deliver = _ops_of(sch, "r1", OpKind.DELIVER)[0]

    # 裁切无前置，立即可派；校色/出图前置产物不齐，不可派
    assert crop.status == OpStatus.READY
    assert color.status == OpStatus.PENDING
    assert deliver.status == OpStatus.PENDING
    assert sch.pick_next() is crop
    sch.mark_done(crop, "/tmp/fake-crop.jpg")
    assert color.status == OpStatus.READY       # 裁切产物齐了
    assert deliver.status == OpStatus.PENDING   # 校色产物仍缺

    assert sch.pick_next() is color
    sch.mark_done(color, "/tmp/fake-color.jpg")
    assert deliver.status == OpStatus.READY     # 前置齐全才算就绪


def test_urgency_propagates_along_deps_and_clears_after_cancel(sch):
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    sch.submit_job("r2", "thumbnail", Priority.NORMAL)
    sch.submit_job("r1", "preview", Priority.URGENT)

    r1_ids = {op.id for op in _ops_of(sch, "r1")}
    r2_ids = {op.id for op in _ops_of(sch, "r2")}
    urgent_job = next(j for j in sch.state.jobs.values()
                      if j.priority == Priority.URGENT)
    urgent_chain = {urgent_job.deliver_op_id,
                    sch.state.regions["r1"].crop_op_id,
                    sch.state.regions["r1"].color_op_id}
    # 加急单的整条依赖链（共享裁切/校色 + 自己的出图）全部加急
    assert all(sch.state.ops[i].urgent for i in urgent_chain)
    # 同区域的普通单出图、以及 r2 全部工序不加急
    normal_r1_deliver = r1_ids - urgent_chain
    assert not any(sch.state.ops[i].urgent for i in normal_r1_deliver)
    assert not any(sch.state.ops[i].urgent for i in r2_ids)

    sch.cancel_job(urgent_job.id)
    # r1 只剩一张普通单，所有未开工工序加急标志解除
    assert not any(sch.state.ops[i].urgent for i in r1_ids)


def test_pick_order_urgent_first_then_ready_fifo(sch):
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    sch.submit_job("r2", "thumbnail", Priority.NORMAL)

    # 两个区域的裁切都已就绪，但裁切是准备工序、合计至多跑一道：
    # 首批只能派出一道裁切，另一个名额为出图保留
    first = sch.pick_next()
    assert first.kind == OpKind.CROP and first.region_id == "r1"
    assert sch.pick_next() is None

    # 完成 r1 裁切：r1 校色就绪；同时插入加急单，其裁切应抢在普通校色前
    sch.mark_done(first, "/tmp/c1.jpg")
    sch.submit_job("r3", "thumbnail", Priority.URGENT)

    nxt = sch.pick_next()
    assert nxt.region_id == "r3" and nxt.kind == OpKind.CROP
    assert nxt.urgent is True


def test_two_slots_both_usable_by_deliver_but_shared_uses_only_one(sch):
    # 两个不同区域各下一单，串行把两条链跑到 deliver 就绪
    for rid in ("r1", "r2"):
        sch.submit_job(rid, "thumbnail", Priority.NORMAL)
    crops = [op for op in sch.state.ops.values() if op.kind == OpKind.CROP]
    for crop in crops:                       # 准备工序一次只能跑一道
        assert sch.pick_next() is crop
        sch.mark_done(crop, f"/tmp/{crop.id}.jpg")
    colors = [op for op in sch.state.ops.values() if op.kind == OpKind.COLOR]
    for color in colors:
        assert sch.pick_next() is color
        sch.mark_done(color, f"/tmp/{color.id}.jpg")

    delivers = [op for op in sch.state.ops.values()
                if op.kind == OpKind.DELIVER]
    assert all(op.status == OpStatus.READY for op in delivers)

    # 两个出图工序可同时占用两个名额并行
    running = _claim_all(sch)
    assert len(running) == 2
    assert all(op.kind == OpKind.DELIVER for op in running)
    assert len(sch.state.running) == 2
    assert sch.state.running_shared_count() == 0
    assert sch.pick_next() is None


def test_shared_prep_ops_limited_to_one_concurrent(sch):
    # 四个区域各下一单 -> 四个裁切同时就绪
    for rid in ("r1", "r2", "r3", "r4"):
        sch.submit_job(rid, "thumbnail", Priority.NORMAL)

    first = sch.pick_next()
    assert first.kind == OpKind.CROP
    # 只剩 1 个总名额，但准备工序（裁切/校色）合计至多 1 道：
    # 其余裁切全部不能派，名额为出图保留
    assert sch.pick_next() is None
    assert sch.state.running_shared_count() == 1
    assert len(sch.state.running) == 1

    # 裁切完工归还名额后，下一道裁切才能开工
    sch.mark_done(first, f"/tmp/{first.id}.jpg")
    nxt = sch.pick_next()
    assert nxt.kind == OpKind.CROP
    assert nxt.id != first.id


def test_deliver_runs_in_parallel_with_shared_prep_op(sch):
    # r1 跑完裁切+校色（准备工序串行），让它的 deliver 就绪
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    r1_crop = _ops_of(sch, "r1", OpKind.CROP)[0]
    assert sch.pick_next() is r1_crop
    sch.mark_done(r1_crop, "/tmp/r1-crop.jpg")
    r1_color = _ops_of(sch, "r1", OpKind.COLOR)[0]
    assert sch.pick_next() is r1_color
    sch.mark_done(r1_color, "/tmp/r1-color.jpg")
    r1_deliver = _ops_of(sch, "r1", OpKind.DELIVER)[0]
    assert r1_deliver.status == OpStatus.READY

    # r2 再下单，其裁切就绪：准备工序与出图应能各占一个名额并行
    sch.submit_job("r2", "preview", Priority.NORMAL)
    r2_crop = _ops_of(sch, "r2", OpKind.CROP)[0]

    running = _claim_all(sch)
    kinds = sorted(op.kind for op in running)
    assert kinds == ["crop", "deliver"]
    assert {op.region_id for op in running} == {"r1", "r2"}
    assert sch.state.running_shared_count() == 1
    # 名额已满，第二道准备工序仍不能派
    assert sch.pick_next() is None

    # 出图完工只归还出图名额；准备名额仍被 r2 裁切占着
    sch.mark_done(r1_deliver, "/tmp/r1-d.jpg")
    assert sch.state.running_shared_count() == 1
    assert len(sch.state.running) == 1
    assert sch.pick_next() is None  # 剩下的都是准备工序，共享名额仍满


def test_slot_released_only_after_actual_finish(sch):
    # r1 跑完整链使其 deliver 就绪，与 r2 的裁切同时竞争两个名额
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    r1_crop = _ops_of(sch, "r1", OpKind.CROP)[0]
    assert sch.pick_next() is r1_crop
    sch.mark_done(r1_crop, "/tmp/c0.jpg")
    r1_color = _ops_of(sch, "r1", OpKind.COLOR)[0]
    assert sch.pick_next() is r1_color
    sch.mark_done(r1_color, "/tmp/g0.jpg")
    r1_deliver = _ops_of(sch, "r1", OpKind.DELIVER)[0]

    sch.submit_job("r2", "thumbnail", Priority.NORMAL)
    r2_crop = _ops_of(sch, "r2", OpKind.CROP)[0]

    first = sch.pick_next()
    second = sch.pick_next()
    assert {first.id, second.id} == {r1_deliver.id, r2_crop.id}
    assert len(sch.state.running) == 2
    # 两道都在加工（未结束），没有名额可再派
    assert sch.pick_next() is None

    # 第一道实际完工后才归还名额；此时若有就绪工序即可补位
    sch.mark_done(first, f"/tmp/{first.id}.jpg")
    assert len(sch.state.running) == 1


def test_failure_releases_slot_and_dispatch_continues(sch):
    # r1 跑完整链使其 deliver 就绪；r2、r3 各下一单，裁切排队等共享名额
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    r1_crop = _ops_of(sch, "r1", OpKind.CROP)[0]
    assert sch.pick_next() is r1_crop
    sch.mark_done(r1_crop, "/tmp/c0.jpg")
    r1_color = _ops_of(sch, "r1", OpKind.COLOR)[0]
    assert sch.pick_next() is r1_color
    sch.mark_done(r1_color, "/tmp/g0.jpg")
    r1_deliver = _ops_of(sch, "r1", OpKind.DELIVER)[0]

    sch.submit_job("r2", "thumbnail", Priority.NORMAL)
    sch.submit_job("r3", "thumbnail", Priority.NORMAL)
    r2_crop = _ops_of(sch, "r2", OpKind.CROP)[0]
    r3_crop = _ops_of(sch, "r3", OpKind.CROP)[0]

    # 两名额：r1 出图 + r2 裁切并行；r3 裁切因共享名额已满在排队
    running = _claim_all(sch)
    assert {op.id for op in running} == {r1_deliver.id, r2_crop.id}
    assert sch.pick_next() is None

    # r2 裁切报错：共享名额必须归还，排队的 r3 裁切立即补位
    sch.mark_failed(r2_crop, RuntimeError("磁盘满了"))
    assert r2_crop.status == OpStatus.FAILED
    third = sch.pick_next()
    assert third is r3_crop


def test_failure_cascades_to_downstream_and_job(sch):
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    job = next(iter(sch.state.jobs.values()))
    crop = _ops_of(sch, "r1", OpKind.CROP)[0]
    color = _ops_of(sch, "r1", OpKind.COLOR)[0]
    deliver = _ops_of(sch, "r1", OpKind.DELIVER)[0]

    sch.pick_next()
    sch.mark_failed(crop, RuntimeError("裁切爆炸"))
    # 下游校色、出图级联失败；工单标记失败且不可交图
    assert color.status == OpStatus.FAILED
    assert deliver.status == OpStatus.FAILED
    assert job.status == JobStatus.FAILED
    assert job.output_path is None
    # 没有可派工序
    assert sch.pick_next() is None


def test_resubmit_after_failure_rebuilds_chain(sch):
    j1 = sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    crop = _ops_of(sch, "r1", OpKind.CROP)[0]
    sch.pick_next()
    sch.mark_failed(crop, RuntimeError("boom"))
    assert j1.status == JobStatus.FAILED

    j2 = sch.submit_job("r1", "preview", Priority.NORMAL)
    new_crop = sch.state.ops[sch.state.regions["r1"].crop_op_id]
    new_color = sch.state.ops[sch.state.regions["r1"].color_op_id]
    new_deliver = sch.state.ops[j2.deliver_op_id]
    assert new_crop.id != crop.id
    assert new_crop.status == OpStatus.READY
    assert new_color.status == OpStatus.PENDING
    assert new_deliver.deps == [new_color.id]

    # 手动跑完整条新链，工单应正常交图
    assert sch.pick_next() is new_crop
    sch.mark_done(new_crop, "/tmp/c.jpg")
    assert sch.pick_next() is new_color
    sch.mark_done(new_color, "/tmp/g.jpg")
    assert sch.pick_next() is new_deliver
    sch.mark_done(new_deliver, "/tmp/d.jpg")
    assert j2.status == JobStatus.DONE
    assert j2.output_path == "/tmp/d.jpg"


def test_cancel_skips_unstarted_orphans(sch):
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    sch.submit_job("r2", "thumbnail", Priority.NORMAL)
    job_r1 = [j for j in sch.state.jobs.values() if j.region_id == "r1"][0]

    sch.cancel_job(job_r1.id)
    assert job_r1.status == JobStatus.CANCELLED
    for op in _ops_of(sch, "r1"):
        assert op.status == OpStatus.SKIPPED      # 未开工且无人需要
    # r2 不受影响，裁切仍可派
    r2_crop = _ops_of(sch, "r2", OpKind.CROP)[0]
    assert r2_crop.status == OpStatus.READY


def test_running_op_is_not_skipped_and_finishes(sch):
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    job = next(iter(sch.state.jobs.values()))
    crop = _ops_of(sch, "r1", OpKind.CROP)[0]
    color = _ops_of(sch, "r1", OpKind.COLOR)[0]
    deliver = _ops_of(sch, "r1", OpKind.DELIVER)[0]

    assert sch.pick_next() is crop
    sch.cancel_job(job.id)
    # 已开工的照常做完；未开工的下游跳过
    assert crop.status == OpStatus.RUNNING
    assert color.status == OpStatus.SKIPPED
    assert deliver.status == OpStatus.SKIPPED

    sch.mark_done(crop, "/tmp/crop.jpg")
    assert crop.status == OpStatus.DONE
    assert sch.pick_next() is None               # 已无可派工序


def test_resubmit_recreates_skipped_chain(sch):
    j1 = sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    sch.cancel_job(j1.id)
    assert all(op.status == OpStatus.SKIPPED for op in _ops_of(sch, "r1"))

    j2 = sch.submit_job("r1", "preview", Priority.NORMAL)
    crop = sch.state.ops[sch.state.regions["r1"].crop_op_id]
    color = sch.state.ops[sch.state.regions["r1"].color_op_id]
    deliver = sch.state.ops[j2.deliver_op_id]
    assert crop.status == OpStatus.READY
    assert color.status == OpStatus.PENDING
    assert deliver.deps == [color.id]

    # 手动跑完整条链，工单应正常交图
    assert sch.pick_next() is crop
    sch.mark_done(crop, "/tmp/c.jpg")
    assert sch.pick_next() is color
    sch.mark_done(color, "/tmp/g.jpg")
    assert sch.pick_next() is deliver
    sch.mark_done(deliver, "/tmp/d.jpg")
    assert j2.status == JobStatus.DONE
    assert j2.output_path == "/tmp/d.jpg"


def test_cancel_during_deliver_does_not_handover(sch):
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    job = next(iter(sch.state.jobs.values()))
    crop = _ops_of(sch, "r1", OpKind.CROP)[0]
    color = _ops_of(sch, "r1", OpKind.COLOR)[0]
    deliver = _ops_of(sch, "r1", OpKind.DELIVER)[0]

    assert sch.pick_next() is crop
    sch.mark_done(crop, "/tmp/c.jpg")
    assert sch.pick_next() is color
    sch.mark_done(color, "/tmp/g.jpg")
    assert sch.pick_next() is deliver
    sch.cancel_job(job.id)                       # 出图途中撤单
    assert job.status == JobStatus.CANCELLED

    sch.mark_done(deliver, "/tmp/d.jpg")        # 工序照常做完
    assert job.status == JobStatus.CANCELLED    # 但不交图
    assert job.output_path is None


def test_snapshot_reports_capacity_and_running_ops(sch):
    # 准备一道就绪 deliver（r1）和一道就绪裁切（r2），正好占满两个名额
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    r1_crop = _ops_of(sch, "r1", OpKind.CROP)[0]
    assert sch.pick_next() is r1_crop
    sch.mark_done(r1_crop, "/tmp/c0.jpg")
    r1_color = _ops_of(sch, "r1", OpKind.COLOR)[0]
    assert sch.pick_next() is r1_color
    sch.mark_done(r1_color, "/tmp/g0.jpg")

    sch.submit_job("r2", "thumbnail", Priority.NORMAL)
    sch.pick_next()
    sch.pick_next()
    snap = sch.snapshot()
    cap = snap["capacity"]
    assert cap["max_concurrent"] == 2
    assert cap["max_shared"] == 1
    assert cap["running"] == 2
    assert cap["running_shared"] == 1
    assert cap["free_total"] == 0
    assert cap["free_shared"] == 0
    assert len(snap["running_op_ids"]) == 2
    assert len(snap["running_ops"]) == 2
