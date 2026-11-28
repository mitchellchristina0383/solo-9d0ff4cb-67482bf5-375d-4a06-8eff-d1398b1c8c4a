"""HTTP 层语义测试（FastAPI TestClient，进程内）。"""

from __future__ import annotations

import itertools

import pytest
from fastapi.testclient import TestClient

from app.ecmp import PORT_COUNT
from app.main import create_app


@pytest.fixture()
def client():
    # 每个测试一个全新 app/state，天然隔离
    app = create_app()
    with TestClient(app) as c:
        yield c


def brute_min_from_connections(connections, targets):
    best = None
    best_table = None
    for candidate in itertools.product(range(3), repeat=8):
        counts = [0, 0, 0]
        for p in candidate:
            counts[p] += 1
        if counts != list(targets):
            continue
        exc = sum(
            1 for c in connections if c["egress_port"] != candidate[c["bucket"]]
        )
        if best is None or exc < best:
            best, best_table = exc, candidate
    return best, best_table


def test_docs_and_health_available(client: TestClient):
    assert client.get("/docs").status_code == 200
    assert client.get("/openapi.json").status_code == 200
    h = client.get("/health").json()
    assert h["status"] == "ok"
    assert h["buckets"] == 8 and h["ports"] == 3


def test_full_attach_query_rebalance_cap_flow(client: TestClient):
    # 初始表 [0,1,2,0,1,2,0,1]
    r = client.post("/connections", json={"connection_id": "c1", "bucket": 1})
    assert r.status_code == 201, r.text
    assert r.json()["egress_port"] == 1

    r = client.post("/attach", json={"conn_id": "c2", "bucket": 4})
    assert r.status_code == 201
    assert r.json()["egress_port"] == 1

    # 查询出口
    r = client.get("/connections/c1/egress")
    assert r.status_code == 200
    assert r.json()["egress_port"] == 1

    # 改成 [4,2,2]，这两条都能被照顾到 => 0 例外
    r = client.post("/rebalance", json={"target_counts": [4, 2, 2], "exception_cap": 0})
    assert r.status_code == 200
    body = r.json()
    assert body["applied"] is True
    assert body["minimum_exceptions"] == 0
    assert body["in_use_table"] == [0, 1, 0, 0, 1, 0, 2, 2]

    # 再把 port1 的目标桶数压到 1：bucket1/4 不可能同时留在 port1 => 至少 1 例外
    r = client.post(
        "/rebalance",
        json={"target_bucket_counts": [4, 1, 3], "max_exceptions": 0},
    )
    body = r.json()
    assert body["status"] == "cap_exceeded"
    assert body["applied"] is False
    assert body["minimum_exceptions"] == 1
    # 超上限保留原表（上一张最优表）
    assert body["in_use_table"] == [0, 1, 0, 0, 1, 0, 2, 2]
    assert client.get("/table").json()["in_use_table"] == [
        0, 1, 0, 0, 1, 0, 2, 2
    ]

    # 超限保留原表，因此当前实际例外仍为 0（候选表才会产生 1 条）
    assert client.get("/exceptions").json()["count"] == 0

    # 上限放宽后启用，新表产生恰好 1 条例外
    r = client.post("/change-table", json={"target_counts": [4, 1, 3], "exception_cap": 1})
    assert r.status_code == 200
    assert r.json()["applied"] is True
    assert r.json()["minimum_exceptions"] == 1

    # 例外列表应能看到 1 条
    exc = client.get("/exceptions").json()
    assert exc["count"] == 1
    assert exc["exceptions"][0]["connection_id"] in {"c1", "c2"}

    # 结束该例外连接后，例外清零
    victim = exc["exceptions"][0]
    r = client.delete(f"/connections/{victim['connection_id']}")
    assert r.status_code == 200
    assert client.get("/exceptions").json()["count"] == 0


def test_duplicate_and_unknown_and_validation_errors(client: TestClient):
    payload = {"connection_id": "dup", "bucket": 0}
    assert client.post("/connections", json=payload).status_code == 201
    assert client.post("/connections", json=payload).status_code == 409
    assert client.get("/connections/missing").status_code == 404
    assert client.delete("/connections/missing").status_code == 404

    # 幂等策略
    r = client.post(
        "/connections",
        json={"connection_id": "dup", "bucket": 0, "duplicate_policy": "existing"},
    )
    assert r.status_code == 200 and r.json()["created"] is False

    # 桶号越界 / 目标桶数总和不为 8
    assert (
        client.post("/connections", json={"connection_id": "x", "bucket": 8}).status_code
        == 422
    )
    assert (
        client.post("/rebalance", json={"target_counts": [3, 3, 3]}).status_code
        == 422
    )


def test_list_shapes_and_api_prefix(client: TestClient):
    client.post("/connections", json={"connection_id": "a", "bucket": 0})
    client.post("/connections", json={"connection_id": "b", "bucket": 1})

    lst = client.get("/connections").json()
    assert isinstance(lst, list) and len(lst) == 2

    env = client.get("/connections/list").json()
    assert env["total"] == 2 and len(env["connections"]) == 2

    # /api 前缀等价
    assert client.get("/api/connections").status_code == 200
    assert client.get("/api/table").status_code == 200
    r = client.post("/api/rebalance", json={"target_counts": [3, 3, 2]})
    assert r.status_code == 200

    # /api/v1 前缀 + POST 结束别名
    r = client.post("/api/v1/connections", json={"connection_id": "z", "bucket": 0})
    assert r.status_code == 201
    r = client.post("/connections/z/end")
    assert r.status_code == 200 and r.json()["ended"] is True
    assert client.get("/connections/z").status_code == 404


def test_dry_run_does_not_change_table(client: TestClient):
    before = client.get("/table").json()["in_use_table"]
    r = client.post(
        "/rebalance",
        json={"target_counts": [4, 2, 2], "exception_cap": 0, "dry_run": True},
    )
    body = r.json()
    assert body["status"] == "dry_run" and body["applied"] is False
    assert body["candidate_table"] == [0, 0, 0, 0, 1, 1, 2, 2]
    assert client.get("/table").json()["in_use_table"] == before


def test_strict_mode_returns_409_on_cap_exceeded(client: TestClient):
    client.post("/reset", json={"initial_table": [0] * 8})
    for b in range(8):
        client.post("/connections", json={"connection_id": f"c{b}", "bucket": b})
    r = client.post(
        "/rebalance?strict=true",
        json={"target_counts": [3, 3, 2], "exception_cap": 0},
    )
    assert r.status_code == 409
    assert r.json()["status"] == "cap_exceeded"
    # 非 strict 默认 200
    r2 = client.post(
        "/rebalance", json={"target_counts": [3, 3, 2], "exception_cap": 0}
    )
    assert r2.status_code == 200 and r2.json()["applied"] is False


def test_at_least_mode_allocates_extra_buckets_optimally(client: TestClient):
    # 两条连接固化在 port2 的 bucket 6/7
    client.post("/reset", json={"initial_table": [2] * 8})
    client.post("/connections", json={"connection_id": "a", "bucket": 6})
    client.post("/connections", json={"connection_id": "b", "bucket": 7})
    r = client.post(
        "/rebalance",
        json={"target_counts": [1, 1, 1], "mode": "at_least", "exception_cap": None},
    )
    body = r.json()
    assert body["applied"] is True
    counts = body["port_counts"]
    assert all(c >= 1 for c in counts) and sum(counts) == 8
    # 最优会把 6、7 都分给 port2
    assert body["in_use_table"][6] == 2 and body["in_use_table"][7] == 2
    assert body["minimum_exceptions"] == 0


def test_query_param_form_and_dict_targets(client: TestClient):
    r = client.post("/rebalance?target_counts=4,2,2&exception_cap=0")
    assert r.status_code == 200
    assert r.json()["target_counts"] == [4, 2, 2]

    r = client.post(
        "/rebalance",
        json={"target_counts": {"0": 2, "p1": 3, "p2": 3}, "exception_cap": 0},
    )
    assert r.status_code == 200, r.text
    assert r.json()["target_counts"] == [2, 3, 3]


def test_rebalance_response_self_certifies_minimum(client: TestClient):
    for i in range(20):
        client.post(
            "/connections",
            json={"connection_id": f"c{i}", "bucket": i % 8},
        )
    for targets in ([4, 2, 2], [3, 3, 2], [2, 2, 4]):
        r = client.post(
            "/rebalance", json={"target_counts": targets, "exception_cap": 100}
        )
        body = r.json()
        assert body["applied"] is True
        expected, _ = brute_min_from_connections(body["connections"], targets)
        assert body["minimum_exceptions"] == expected
        # 候选表确实达到该例外数
        cand = body["candidate_table"]
        assert (
            sum(
                1
                for c in body["connections"]
                if c["egress_port"] != cand[c["bucket"]]
            )
            == expected
        )
