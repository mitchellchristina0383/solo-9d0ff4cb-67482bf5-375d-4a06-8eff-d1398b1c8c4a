"""并发接入 / 结束 / 改表测试（对真实 uvicorn 进程发 HTTP）。

覆盖任务要求的“补测并发接入”，并额外验证：
- 同号并发接入恰好一个成功；
- 并发结束同一连接恰好一个成功；
- 改表与接入/结束并发时，所有响应自证“生效时例外最少”，
  且连接固化出口始终不变；
- 选表窗口内插入连接变动会改变生效判定（plan_delay_ms 演示钩子）。
"""

from __future__ import annotations

import itertools
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest


# --------------------------------------------------------------------------- #
# 辅助
# --------------------------------------------------------------------------- #
@pytest.fixture()
def http(live_server):
    with httpx.Client(base_url=live_server, timeout=20.0) as client:
        yield client


def reset(client: httpx.Client, table=None):
    r = client.post("/reset", json={"initial_table": table} if table else {})
    assert r.status_code == 200, r.text


def brute_min_matrix(matrix, targets):
    """测试侧独立枚举 3^8 张表，基于响应回带的生效时例外矩阵求最优。

    matrix[b][p] = 桶 b 上固化出口为 p 的连接数；
    候选表保留的连接数 = sum_b matrix[b][table[b]]，
    因此最少例外 = 总连接数 - 最大可保留数。
    """
    total = sum(sum(row) for row in matrix)
    best_retained = -1
    best_table = None
    for candidate in itertools.product(range(3), repeat=8):
        counts = [0, 0, 0]
        for p in candidate:
            counts[p] += 1
        if counts != list(targets):
            continue
        retained = sum(matrix[b][candidate[b]] for b in range(8))
        if retained > best_retained:
            best_retained, best_table = retained, candidate
    return total - best_retained, best_table


def score_table_against_connections(table, connections):
    return sum(
        1 for c in connections if c["egress_port"] != table[c["bucket"]]
    )


# --------------------------------------------------------------------------- #
# 1) 大量不同连接号并发接入
# --------------------------------------------------------------------------- #
def test_concurrent_attach_distinct_ids(http: httpx.Client):
    reset(http)
    n_workers = 32
    n = 256  # 必须是 n_workers 的整数倍，否则末尾不足一批会让 Barrier 永久等待

    barrier = threading.Barrier(n_workers)

    def attach_one(i):
        barrier.wait()  # 尽量同时发出，制造真实竞争
        r = http.post(
            "/connections",
            json={"connection_id": f"cc-{i:04d}", "bucket": i % 8},
        )
        return i, r.status_code, r.json() if r.status_code == 201 else r.text

    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        results = list(pool.map(attach_one, range(n)))

    statuses = [s for _, s, _ in results]
    assert all(s == 201 for s in statuses), [
        (i, s, body) for i, s, body in results if s != 201
    ][:5]

    all_conns = http.get("/connections").json()
    assert len(all_conns) == n
    by_id = {x["connection_id"]: x for x in all_conns}

    # 初始表 [0,1,2,0,1,2,0,1]：每条连接的出口必须与接入时桶表一致
    initial_table = [0, 1, 2, 0, 1, 2, 0, 1]
    for i, _, body in results:
        cid = f"cc-{i:04d}"
        assert cid in by_id
        assert body["egress_port"] == initial_table[i % 8]
        assert by_id[cid]["egress_port"] == initial_table[i % 8]

    # 并发查询出口也不应出错
    def get_egress(i):
        return http.get(f"/connections/cc-{i:04d}/egress").status_code

    with ThreadPoolExecutor(max_workers=16) as pool:
        assert all(s == 200 for s in pool.map(get_egress, range(0, n, 3)))


# --------------------------------------------------------------------------- #
# 2) 同一连接号并发接入：恰好一个成功
# --------------------------------------------------------------------------- #
def test_concurrent_attach_same_id_single_winner(http: httpx.Client):
    reset(http)
    n_threads = 32
    barrier = threading.Barrier(n_threads)

    def attach_same(_):
        barrier.wait()
        r = http.post(
            "/connections",
            json={"connection_id": "the-one", "bucket": 5},
        )
        return r.status_code

    with ThreadPoolExecutor(max_workers=n_threads) as pool:
        codes = list(pool.map(attach_same, range(n_threads)))

    assert codes.count(201) == 1
    assert codes.count(409) == n_threads - 1

    conns = http.get("/connections").json()
    assert len(conns) == 1
    assert conns[0]["connection_id"] == "the-one"
    assert conns[0]["egress_port"] == 2  # DEFAULT_TABLE[5] = 2


# --------------------------------------------------------------------------- #
# 3) 接入后立即结束 + 同一连接并发结束
# --------------------------------------------------------------------------- #
def test_concurrent_attach_then_end(http: httpx.Client):
    reset(http)
    n = 120

    def lifecycle(i):
        cid = f"life-{i}"
        a = http.post(
            "/connections", json={"connection_id": cid, "bucket": i % 8}
        )
        if a.status_code != 201:
            return ("attach_fail", a.status_code)
        d = http.delete(f"/connections/{cid}")
        if d.status_code != 200:
            return ("delete_fail", d.status_code)
        g = http.get(f"/connections/{cid}")
        if g.status_code != 404:
            return ("still_exists", g.status_code)
        return ("ok", 200)

    with ThreadPoolExecutor(max_workers=20) as pool:
        outcomes = list(pool.map(lifecycle, range(n)))
    bad = [o for o in outcomes if o[0] != "ok"]
    assert not bad, bad[:5]
    assert len(http.get("/connections").json()) == 0


def test_concurrent_end_same_connection_single_winner(http: httpx.Client):
    reset(http)
    r = http.post("/connections", json={"connection_id": "victim", "bucket": 2})
    assert r.status_code == 201

    n_threads = 16
    barrier = threading.Barrier(n_threads)

    def end_it(_):
        barrier.wait()
        return http.delete("/connections/victim").status_code

    with ThreadPoolExecutor(max_workers=n_threads) as pool:
        codes = list(pool.map(end_it, range(n_threads)))

    assert codes.count(200) == 1
    assert codes.count(404) == n_threads - 1


# --------------------------------------------------------------------------- #
# 4) 改表与接入/结束并发：响应自证生效时最优，固化出口不漂移
# --------------------------------------------------------------------------- #
def test_rebalance_minimality_under_concurrent_churn(
    http: httpx.Client, live_server
):
    reset(http)

    stop = threading.Event()
    next_id_lock = threading.Lock()
    next_id = 0
    pinned = {}          # cid -> 接入响应中的固化出口
    alive = set()
    registry_lock = threading.Lock()
    bad_responses = []

    # churn 线程使用各自的 client，避免与主线程的长请求共用连接池名额
    def churn_worker(worker_id):
        nonlocal next_id
        with httpx.Client(base_url=live_server, timeout=20.0) as client:
            while not stop.is_set():
                with next_id_lock:
                    cid_num = next_id
                    next_id += 1
                cid = f"churn-{worker_id}-{cid_num}"
                try:
                    r = client.post(
                        "/connections",
                        json={"connection_id": cid, "bucket": cid_num % 8},
                    )
                    if r.status_code != 201:
                        bad_responses.append(
                            ("attach", r.status_code, r.text[:200])
                        )
                        continue
                    pinned[cid] = r.json()["egress_port"]
                    with registry_lock:
                        alive.add(cid)

                    # 约 30% 概率结束一条已有连接
                    if cid_num % 10 < 3:
                        with registry_lock:
                            victim = next(iter(alive), None)
                            if victim is not None:
                                alive.discard(victim)
                        if victim is not None:
                            d = client.delete(f"/connections/{victim}")
                            if d.status_code not in (200, 404):
                                bad_responses.append(
                                    ("delete", d.status_code, d.text[:200])
                                )
                except httpx.HTTPError as exc:
                    bad_responses.append(("http_error", repr(exc), ""))

    workers = [threading.Thread(target=churn_worker, args=(w,)) for w in range(8)]
    for w in workers:
        w.start()

    targets_cycle = ([4, 2, 2], [3, 3, 2], [2, 4, 2], [2, 2, 4], [5, 2, 1])
    caps_cycle = (0, 1, 2, 10_000)
    checked = 0
    try:
        for i in range(25):
            targets = targets_cycle[i % len(targets_cycle)]
            cap = caps_cycle[i % len(caps_cycle)]
            r = http.post(
                "/rebalance",
                json={
                    "target_counts": targets,
                    "exception_cap": cap,
                    "plan_delay_ms": 5,
                },
            )
            assert r.status_code == 200, r.text
            body = r.json()
            checked += 1

            # 用响应回带的“生效时例外矩阵”独立验证最少例外
            expected_min, _ = brute_min_matrix(
                body["exception_matrix"], targets
            )
            assert body["minimum_exceptions"] == expected_min, body
            assert body["min_exceptions"] == expected_min

            # 响应回带的生效时连接列表也应得到同一结论
            assert (
                score_table_against_connections(
                    body["candidate_table"], body["connections"]
                )
                == expected_min
            )

            if body["applied"]:
                assert body["in_use_table"] == body["candidate_table"]
                assert (
                    score_table_against_connections(
                        body["in_use_table"], body["connections"]
                    )
                    == expected_min
                )
                assert body["port_counts"] == list(targets)
            else:
                assert body["status"] == "cap_exceeded"
                assert expected_min > cap
    finally:
        stop.set()
        for w in workers:
            w.join(timeout=10)

    assert checked == 25
    assert not bad_responses, bad_responses[:5]

    # 喧嚣结束后做一次无限上限改表，并以服务端当前状态独立复核
    r = http.post("/rebalance", json={"target_counts": [3, 3, 2]})
    assert r.status_code == 200
    body = r.json()
    assert body["applied"] is True

    state = http.get("/state").json()
    live_conns = state["connections"]
    expected_min, _ = brute_min_matrix(state["exception_matrix"], [3, 3, 2])
    assert body["minimum_exceptions"] == expected_min
    assert (
        score_table_against_connections(state["table"], live_conns)
        == expected_min
    )

    # 所有仍存活连接的出口必须仍是其接入响应里的那个（沿原路跑完）
    with registry_lock:
        survivors = list(alive)
    assert survivors, "churn should leave some survivor connections"

    def verify_pinned(cid):
        rr = http.get(f"/connections/{cid}")
        if rr.status_code == 404:
            return None  # 恰好被并发结束也算正常
        assert rr.status_code == 200
        assert rr.json()["egress_port"] == pinned[cid]
        return True

    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(verify_pinned, survivors))


# --------------------------------------------------------------------------- #
# 5) 选表窗口内的变动可以确定性地翻转生效判定（HTTP + 延迟钩子）
# --------------------------------------------------------------------------- #
def test_plan_window_changes_effect_decision(http: httpx.Client, live_server):
    reset(http, table=[1] * 8)
    for b in range(8):
        r = http.post(
            "/connections",
            json={"connection_id": f"old-{b}", "bucket": b},
        )
        assert r.status_code == 201

    # 改表请求在后台线程跑，选表后注入 1s 窗口，再按生效时连接判定。
    # 用独立 client，避免与主线程共用连接池。
    with httpx.Client(base_url=live_server, timeout=20.0) as bg_client:
        with ThreadPoolExecutor(max_workers=2) as pool:
            future = pool.submit(
                bg_client.post,
                "/rebalance",
                json={
                    "target_counts": [4, 2, 2],
                    "exception_cap": 6,
                    "plan_delay_ms": 1000,
                },
            )

            time.sleep(0.3)  # 确保请求已进入选表/延迟窗口

            t0 = time.time()
            for b in range(8):
                r = http.post(
                    "/connections",
                    json={"connection_id": f"wave-{b}", "bucket": b},
                )
                assert r.status_code == 201
            wave_elapsed = time.time() - t0
            # 选表窗口不应阻塞接入：8 个请求必须远在 1s 窗口内完成
            assert wave_elapsed < 0.8, wave_elapsed

            r = future.result(timeout=10)

    assert r.status_code == 200
    body = r.json()
    assert body["planned_minimum_exceptions"] == 6
    assert body["minimum_exceptions"] == 12
    assert body["effect_connections"] == 16
    assert body["applied"] is False
    assert body["status"] == "cap_exceeded"
    assert body["in_use_table"] == [1] * 8
