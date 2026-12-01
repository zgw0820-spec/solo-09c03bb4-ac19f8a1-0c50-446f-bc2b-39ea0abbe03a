"""测试环境：小底图、短工序耗时，数据目录放到临时位置。

必须在 import app 之前设置环境变量（app.config 在导入时读取）。
"""
import os
import tempfile

_tmp = tempfile.mkdtemp(prefix="aerial-test-")
os.environ["DATA_DIR"] = _tmp
os.environ["OP_DELAY"] = "0.12"
os.environ["POLL_INTERVAL"] = "0.05"
os.environ["BASE_WIDTH"] = "800"
os.environ["BASE_HEIGHT"] = "500"

import pytest
from fastapi.testclient import TestClient

from app.main import app


@pytest.fixture()
def client():
    with TestClient(app) as c:
        # 每个用例从干净调度状态开始（上一用例结束时工作器必然空闲）
        r = c.post("/api/reset")
        assert r.status_code in (200, 409), r.text
        yield c
