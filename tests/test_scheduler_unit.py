"""调度器纯逻辑单元测试：不启动工作器线程，手动驱动工序状态。"""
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

    first = sch.pick_next()
    assert first.region_id == "r1" and first.kind == OpKind.CROP
    sch.mark_done(first, "/tmp/c1.jpg")

    # 此刻 r2 裁切（接单时就绪）比 r1 校色（刚就绪）更早就绪
    second = sch.pick_next()
    assert second.region_id == "r2" and second.kind == OpKind.CROP
    sch.mark_done(second, "/tmp/c2.jpg")

    # 插入加急单：其裁切立即插到队首（此时 r1/r2 校色为普通就绪）
    sch.submit_job("r3", "thumbnail", Priority.URGENT)
    third = sch.pick_next()
    assert third.region_id == "r3"
    assert third.urgent is True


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
    assert sch.pick_next() is crop; sch.mark_done(crop, "/tmp/c.jpg")
    assert sch.pick_next() is color; sch.mark_done(color, "/tmp/g.jpg")
    assert sch.pick_next() is deliver; sch.mark_done(deliver, "/tmp/d.jpg")
    assert j2.status == JobStatus.DONE
    assert j2.output_path == "/tmp/d.jpg"


def test_cancel_during_deliver_does_not_handover(sch):
    sch.submit_job("r1", "thumbnail", Priority.NORMAL)
    job = next(iter(sch.state.jobs.values()))
    crop = _ops_of(sch, "r1", OpKind.CROP)[0]
    color = _ops_of(sch, "r1", OpKind.COLOR)[0]
    deliver = _ops_of(sch, "r1", OpKind.DELIVER)[0]

    assert sch.pick_next() is crop; sch.mark_done(crop, "/tmp/c.jpg")
    assert sch.pick_next() is color; sch.mark_done(color, "/tmp/g.jpg")
    assert sch.pick_next() is deliver
    sch.cancel_job(job.id)                       # 出图途中撤单
    assert job.status == JobStatus.CANCELLED

    sch.mark_done(deliver, "/tmp/d.jpg")        # 工序照常做完
    assert job.status == JobStatus.CANCELLED    # 但不交图
    assert job.output_path is None
