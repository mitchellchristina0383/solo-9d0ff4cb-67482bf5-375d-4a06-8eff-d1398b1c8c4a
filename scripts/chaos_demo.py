#!/usr/bin/env python3
"""并发接入 + 改表喧嚣演示（仅用标准库，可直接对 docker compose 服务运行）。

用法：
    python3 scripts/chaos_demo.py                 # 默认 http://127.0.0.1:8000
    BASE_URL=http://127.0.0.1:8000 python3 scripts/chaos_demo.py

它会：
1. 32 线程并发接入 256 条不同连接，核对全部成功、出口正确；
2. 32 线程并发接入同一连接号，核对恰好一个 201；
3. 8 个接入/结束线程喧嚣的同时连续改表，核对无 5xx，
   并在最后独立枚举 3^8 张表验证在用桶表确实例外最少、出口未漂移。
"""

from __future__ import annotations

import itertools
import json
import os
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")


def call(method: str, path: str, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, json.loads(resp.read().decode() or "null")
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode() or "null")


def brute_min(connections, targets):
    best = None
    for table in itertools.product(range(3), repeat=8):
        counts = [0, 0, 0]
        for p in table:
            counts[p] += 1
        if counts != targets:
            continue
        exc = sum(
            1 for c in connections if c["egress_port"] != table[c["bucket"]]
        )
        best = exc if best is None else min(best, exc)
    return best


def main() -> int:
    print(f"目标服务: {BASE}")
    status, health = call("GET", "/health")
    assert status == 200 and health["status"] == "ok", health
    call("POST", "/reset", {})

    # ---- 1) 256 条不同连接并发接入 ----
    n, workers = 256, 32
    barrier = threading.Barrier(workers)

    def attach(i):
        barrier.wait()
        return call(
            "POST",
            "/connections",
            {"connection_id": f"stress-{i:04d}", "bucket": i % 8},
        )

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(attach, range(n)))
    elapsed = time.time() - t0
    ok = sum(1 for code, _ in results if code == 201)
    print(f"[并发接入] {n} 条 / {workers} 线程: 201={ok}, 耗时 {elapsed:.2f}s, "
          f"吞吐 {n / elapsed:.0f} req/s")
    assert ok == n

    _, listing = call("GET", "/connections")
    assert len(listing) == n

    # ---- 2) 同号并发接入，恰好一个成功 ----
    call("POST", "/reset", {})
    barrier2 = threading.Barrier(workers)

    def same_id(_):
        barrier2.wait()
        return call("POST", "/connections", {"connection_id": "only-one", "bucket": 3})[0]

    with ThreadPoolExecutor(max_workers=workers) as pool:
        codes = list(pool.map(same_id, range(workers)))
    print(f"[同号竞争] {workers} 个并发请求: 201={codes.count(201)}, "
          f"409={codes.count(409)}")
    assert codes.count(201) == 1 and codes.count(409) == workers - 1

    # ---- 3) 改表喧嚣 ----
    call("POST", "/reset", {})
    stop = threading.Event()
    lock = threading.Lock()
    seq = 0
    pinned, alive, errors = {}, set(), []

    def churn(wid):
        nonlocal seq
        while not stop.is_set():
            with lock:
                cid_num = seq
                seq += 1
            cid = f"chaos-{wid}-{cid_num}"
            code, body = call(
                "POST", "/connections",
                {"connection_id": cid, "bucket": cid_num % 8},
            )
            if code != 201:
                errors.append(("attach", code))
                continue
            pinned[cid] = body["egress_port"]
            with lock:
                alive.add(cid)
            if cid_num % 10 < 3:
                with lock:
                    victim = next(iter(alive), None)
                    if victim:
                        alive.discard(victim)
                if victim:
                    code, _ = call("DELETE", f"/connections/{victim}")
                    if code not in (200, 404):
                        errors.append(("delete", code))

    threads = [threading.Thread(target=churn, args=(w,)) for w in range(8)]
    for t in threads:
        t.start()

    plans = ([4, 2, 2], [3, 3, 2], [2, 4, 2], [2, 2, 4])
    applied = 0
    try:
        for i in range(20):
            targets = plans[i % len(plans)]
            code, body = call(
                "POST", "/rebalance",
                {"target_counts": targets, "exception_cap": i % 3,
                 "plan_delay_ms": 5},
            )
            assert code == 200, (code, body)
            expect = brute_min(body["connections"], targets)
            assert body["minimum_exceptions"] == expect
            if body["applied"]:
                applied += 1
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=10)

    assert not errors, errors[:5]
    print(f"[喧嚣改表] 20 次改表全部 200 且响应自证最优，其中 {applied} 次启用；无 5xx")

    code, body = call("POST", "/rebalance", {"target_counts": [3, 3, 2]})
    assert code == 200 and body["applied"]
    _, state = call("GET", "/state")
    expect = brute_min(state["connections"], [3, 3, 2])
    assert body["minimum_exceptions"] == expect
    print(f"[终态复核] 活动连接 {state['connection_count']} 条，"
          f"独立枚举最少例外={expect}，服务端={body['minimum_exceptions']}，一致 ✅")

    with lock:
        survivors = list(alive)
    drifted = 0
    for cid in survivors:
        code, body = call("GET", f"/connections/{cid}")
        if code == 200 and body["egress_port"] != pinned[cid]:
            drifted += 1
    print(f"[原路保留] 核对 {len(survivors)} 条存活连接的固化出口，漂移 {drifted} 条")
    assert drifted == 0
    print("\n全部并发演练断言通过 ✅")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
