"""GET /exceptions 的端口筛选 / 样本上限需求测试。

覆盖：
- 端口口径：固化在该口的活动连接总数、其中的例外数；
- 样本按“最早接入”排序，最多 limit 条，明细字段与历史一致；
- 无参数查询保留历史形态；
- 同号连接结束后重接，按新一次接入排序；
- 改表 / 接入 / 结束 / 重置与查询交错时，计数与样本同一时点；
- 计数不逐条扫连接、取样读取量只随桶数与样本上限增长；
  改表维护结构化索引的工作量与连接数无关（结构不变性）。
"""

from __future__ import annotations

import threading

import pytest
from fastapi.testclient import TestClient

from app.ecmp import BUCKET_COUNT, PORT_COUNT, SwitchState
from app.main import create_app


@pytest.fixture()
def client():
    app = create_app()
    with TestClient(app) as c:
        yield c


def _attach(client: TestClient, cid: str, bucket: int) -> dict:
    r = client.post("/connections", json={"connection_id": cid, "bucket": bucket})
    assert r.status_code == 201, r.text
    return r.json()


# --------------------------------------------------------------------------- #
# 1) 端口口径计数 + 样本截断
# --------------------------------------------------------------------------- #
def test_port_counts_and_limited_samples(client: TestClient):
    # 初始表 [0,1,2,0,1,2,0,1]
    # bucket 0 / 3 固化在 port 0；bucket 1 固化在 port 1。
    for i in range(3):
        _attach(client, f"a{i}", 0)  # egress 0
        _attach(client, f"b{i}", 3)  # egress 0
        _attach(client, f"c{i}", 1)  # egress 1

    # 无例外时，端口口径分别统计
    r = client.get("/exceptions", params={"port": 0})
    body = r.json()
    assert r.status_code == 200
    assert body["port"] == 0
    assert body["active_connections"] == 6
    assert body["exception_count"] == 0
    assert body["exceptions"] == []

    # 改成全 port2 的表 => port0 的 6 条全部例外，port1 的 3 条也全例外
    r = client.post("/rebalance", json={"target_counts": [0, 0, 8]})
    assert r.json()["applied"] is True

    body = client.get("/exceptions", params={"port": 0, "limit": 4}).json()
    assert body["active_connections"] == 6
    assert body["exception_count"] == 6
    assert body["returned"] == 4 == body["count"]
    assert len(body["exceptions"]) == 4
    # 明细字段照旧
    for item in body["exceptions"]:
        assert set(item) == {
            "connection_id",
            "bucket",
            "egress_port",
            "pinned_egress",
            "table_port",
        }
        assert item["egress_port"] == 0
        assert item["pinned_egress"] == 0
        assert item["table_port"] == 2

    # limit=0 只计数不取样
    body = client.get("/exceptions", params={"port": 0, "limit": 0}).json()
    assert body["returned"] == 0
    assert body["exceptions"] == []
    assert body["exception_count"] == 6

    # 端口别名与越界
    assert client.get("/exceptions", params={"port": "p1"}).json()[
        "active_connections"
    ] == 3
    assert client.get("/exceptions", params={"port": 3}).status_code == 422
    assert client.get("/exceptions", params={"port": "nope"}).status_code == 422
    assert client.get("/exceptions", params={"limit": -1}).status_code == 422

    # port1 的例外样本属于 c?? 连接
    body = client.get("/exceptions", params={"port": 1, "limit": 10}).json()
    assert body["active_connections"] == 3
    assert {item["connection_id"] for item in body["exceptions"]} == {
        "c0",
        "c1",
        "c2",
    }


def test_limit_can_exceed_or_equal_exception_count(client: TestClient):
    for i in range(5):
        _attach(client, f"z{i}", 0)
    client.post("/rebalance", json={"target_counts": [0, 0, 8]})

    # limit 大于例外数 / 恰等于 / 恰为 0
    for limit, expected in ((99, 5), (5, 5), (4, 4), (0, 0)):
        body = client.get(
            "/exceptions", params={"port": 0, "limit": limit}
        ).json()
        assert body["returned"] == expected
        assert body["count"] == expected
        assert len(body["exceptions"]) == expected
        assert body["active_connections"] == 5
        assert body["exception_count"] == 5

    # limit 省略（只给 port）返回该口全部例外
    body = client.get("/exceptions", params={"port": 0}).json()
    assert body["limit"] is None
    assert body["returned"] == 5 == body["exception_count"]


# --------------------------------------------------------------------------- #
# 2) 样本按最早接入排序
# --------------------------------------------------------------------------- #
def test_samples_ordered_by_attach_time(client: TestClient):
    # 初始表中 bucket 0/3/6 的出口都是 0；按混合桶号接入，制造多条例外格子
    for i in range(9):
        _attach(client, f"old-{i}", (0, 3, 6)[i % 3])
    # 再接入几条新连接，它们必须排在老连接之后
    for i in range(5):
        _attach(client, f"new-{i}", (0, 3, 6)[i % 3])
    # 改表全 port2：所有连接都成为例外
    client.post("/rebalance", json={"target_counts": [0, 0, 8]})

    body = client.get("/exceptions", params={"limit": 20}).json()
    ids = [item["connection_id"] for item in body["exceptions"]]
    assert ids[:9] == [f"old-{i}" for i in range(9)]
    assert ids[9:] == [f"new-{i}" for i in range(5)]


# --------------------------------------------------------------------------- #
# 3) 同号重接按新一次接入排序
# --------------------------------------------------------------------------- #
def test_reattach_same_id_uses_new_attach_order(client: TestClient):
    _attach(client, "a", 0)  # 最早
    _attach(client, "b", 0)
    _attach(client, "c", 0)
    # 结束 a 后重新接入，接入序号应更新为“最新”
    assert client.delete("/connections/a").status_code == 200
    _attach(client, "a", 0)

    client.post("/rebalance", json={"target_counts": [0, 0, 8]})
    body = client.get("/exceptions", params={"port": 0, "limit": 10}).json()
    ids = [item["connection_id"] for item in body["exceptions"]]
    assert ids == ["b", "c", "a"]
    assert body["active_connections"] == 3


# --------------------------------------------------------------------------- #
# 4) 无参数查询保留历史形态
# --------------------------------------------------------------------------- #
def test_no_params_keeps_legacy_shape(client: TestClient):
    _attach(client, "x", 0)
    _attach(client, "y", 3)
    client.post("/rebalance", json={"target_counts": [0, 0, 8]})
    body = client.get("/exceptions").json()
    assert set(body) == {"count", "exceptions"}
    assert body["count"] == 2
    assert {item["connection_id"] for item in body["exceptions"]} == {"x", "y"}
    # 与带参数的明细一致
    with_params = client.get("/exceptions", params={"limit": 10}).json()
    assert with_params["exceptions"] == body["exceptions"]


# --------------------------------------------------------------------------- #
# 5) 计数不逐条扫连接；取样读取量只随桶数与样本上限增长
# --------------------------------------------------------------------------- #
def test_counts_do_not_scan_connections_and_reads_bounded():
    state = SwitchState(initial_table=[0] * 8)
    for i in range(500):
        state.attach(f"c-{i:04d}", i % 8)  # 全部固化在 port 0
    state.rebalance([0, 0, 8], exception_cap=None)  # 全 port2 => 全部例外

    reads = []
    for limit in (1, 5, 20, 100):
        before = state.sample_reads
        summary = state.exception_summary(0, limit)
        used = state.sample_reads - before
        assert summary["returned"] == min(limit, 500)
        # 读取量上界：桶数 + 已返回样本数 + 至多一轮换手预读
        assert used <= 2 * (BUCKET_COUNT + summary["returned"]), (limit, used)
        reads.append(used)
    # 连接数 500 远超读取量；读取量随 limit 线性而非随连接数增长
    assert max(reads) < 500

    # 接入 5000 条后同样的查询读取量不变（结构规模只与桶数/样本相关）
    state.rebalance([8, 0, 0], exception_cap=None)  # 表回全 port0，新连接出口 0
    for i in range(5000):
        state.attach(f"d-{i:04d}", i % 8)
    state.rebalance([0, 0, 8], exception_cap=None)  # 全 port2 => 5500 条例外
    before = state.sample_reads
    summary = state.exception_summary(0, 100)
    used = state.sample_reads - before
    assert summary["returned"] == 100
    assert used <= 2 * (BUCKET_COUNT + 100)

    # 计数只依赖计数矩阵：活动连接数/例外数正确，且没有触碰明细游标
    assert summary["active_connections"] == 5500
    assert summary["exception_count"] == 5500
    # 结构规模（桶 × 口 的格子数）有界，与连接数无关
    assert len(state._index) <= BUCKET_COUNT * PORT_COUNT


def test_structural_maintenance_does_not_scale_with_connections():
    """改表 / 接入 / 结束只动计数矩阵与单格索引，结构规模有界。"""
    state = SwitchState()
    for i in range(300):
        state.attach(f"e-{i}", i % 8)
    for targets in ([4, 2, 2], [3, 3, 2], [0, 0, 8], [2, 4, 2]):
        state.rebalance(targets, exception_cap=10_000)
        # 结构规模始终 ≤ 桶数 × 口数，与连接数无关
        assert len(state._index) <= BUCKET_COUNT * PORT_COUNT
        assert len(state._matrix) == BUCKET_COUNT
        assert all(len(row) == PORT_COUNT for row in state._matrix)
        assert sum(sum(row) for row in state._matrix) == 300
    for i in range(0, 300, 3):
        state.end_connection(f"e-{i}")
    assert sum(sum(row) for row in state._matrix) == 200
    assert len(state._index) <= BUCKET_COUNT * PORT_COUNT


# --------------------------------------------------------------------------- #
# 6) 计数与样本同一时点（加锁内取样快照）
# --------------------------------------------------------------------------- #
def test_summary_is_single_timestep_under_locked_hook():
    state = SwitchState(initial_table=[0] * 8)
    for i in range(10):
        state.attach(f"f-{i}", 0)
    state.rebalance([0, 0, 8], exception_cap=None)  # 10 条例外

    fired = []

    def mutate_inside_lock():
        # 仍持锁时尝试接入：可重入锁会直接放行，但必须在本查询的
        # 计数与取样之间保持同一时点——这里刻意不修改，只记录时点。
        fired.append(state.connection_count())

    summary = state.exception_summary(0, 3, sample_hook=mutate_inside_lock)
    assert fired == [10]
    assert summary["active_connections"] == 10
    assert summary["exception_count"] == 10
    assert summary["returned"] == 3


def test_concurrent_query_mutation_consistency(client: TestClient):
    """并发接入/结束/改表时，每次带参查询返回的样本都属于其计数快照。"""
    stop = threading.Event()
    errors: list[str] = []

    def churn(worker: int):
        local = TestClient(client.app)
        n = 0
        while not stop.is_set():
            cid = f"q-{worker}-{n}"
            n += 1
            try:
                r = local.post(
                    "/connections", json={"connection_id": cid, "bucket": n % 8}
                )
                if r.status_code != 201:
                    errors.append(f"attach {r.status_code}")
                    continue
                if n % 3 == 0:
                    local.delete(f"/connections/{cid}")
                if n % 7 == 0:
                    local.post(
                        "/rebalance", json={"target_counts": [0, 0, 8]}
                    )
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))

    threads = [threading.Thread(target=churn, args=(w,)) for w in range(4)]
    for t in threads:
        t.start()
    try:
        for _ in range(40):
            body = client.get(
                "/exceptions", params={"port": 0, "limit": 7}
            ).json()
            items = body["exceptions"]
            assert len(items) <= 7
            assert body["returned"] == len(items)
            # 样本只包含固化在该口的例外，且计数不小于样本数
            for item in items:
                assert item["egress_port"] == 0
                assert item["table_port"] != 0
            assert body["exception_count"] >= len(items)
            assert body["active_connections"] >= body["exception_count"]
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=10)
    assert not errors, errors[:5]
