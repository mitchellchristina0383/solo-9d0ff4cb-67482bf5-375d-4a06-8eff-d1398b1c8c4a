"""核心引擎单元测试：桶表求解、连接固化、例外计数、生效时重算。"""

from __future__ import annotations

import itertools

import pytest

from app.ecmp import (
    BUCKET_COUNT,
    PORT_COUNT,
    DEFAULT_TABLE,
    DuplicateConnection,
    InvalidTarget,
    SwitchState,
    solve_table,
    table_counts,
)


# --------------------------------------------------------------------------- #
# 辅助：测试侧独立实现的暴力最优解（不调用 solve_table），用于交叉验证
# --------------------------------------------------------------------------- #
def brute_min_exceptions(state: SwitchState, targets, mode="exact"):
    conns = state.list_connections()
    best = None
    best_table = None
    for candidate in itertools.product(range(PORT_COUNT), repeat=BUCKET_COUNT):
        counts = table_counts(candidate)
        if mode == "exact":
            if counts != list(targets):
                continue
        else:
            if any(c < t for c, t in zip(counts, targets)):
                continue
        exc = sum(
            1 for c in conns if c.egress_port != candidate[c.bucket]
        )
        if best is None or exc < best:
            best = exc
            best_table = candidate
    return best, best_table


def test_default_table_is_8_buckets_3_ports():
    assert len(DEFAULT_TABLE) == BUCKET_COUNT == 8
    assert all(p in range(PORT_COUNT) for p in DEFAULT_TABLE)
    assert sum(table_counts(DEFAULT_TABLE)) == 8


def test_solver_empty_connections_picks_deterministic_lexicographic():
    matrix = [[0] * PORT_COUNT for _ in range(BUCKET_COUNT)]
    result = solve_table(matrix, [3, 3, 2])
    assert result.feasible
    assert result.exceptions == 0
    # 字典序最小且桶数恰好 [3,3,2]
    assert result.table == (0, 0, 0, 1, 1, 1, 2, 2)
    assert list(result.counts) == [3, 3, 2]


def test_solver_matches_hand_built_matrix():
    # bucket0 / bucket1 各有 2 条固化在 port0 的连接；
    # 其余桶各有 1 条固化在 port2 的连接。
    matrix = [[0] * 3 for _ in range(8)]
    matrix[0][0] = 2
    matrix[1][0] = 2
    for b in range(2, 8):
        matrix[b][2] = 1

    # 目标 [2,1,5]：port0 的两个桶必须是 0、1 才能留住 4 条；
    # port2 需要 5 个桶，从 2..7 六个桶里选 5 个，留住 5 条例外为 1。
    result = solve_table(matrix, [2, 1, 5])
    assert result.table[0] == 0 and result.table[1] == 0
    assert table_counts(result.table) == [2, 1, 5]
    assert result.exceptions == 1


def test_exceptions_counted_per_connection_not_per_bucket():
    state = SwitchState(initial_table=[0] * 8)
    # 同一桶 3 条连接，出口都固化为 0。
    for cid in ("a", "b", "c"):
        _, created = state.attach(cid, 5)
        assert created
    # 改成全 port1 的表（桶数 [0,8,0]），3 条连接各占一条例外。
    out = state.rebalance([0, 8, 0], exception_cap=10)
    assert out["applied"] is True
    assert out["minimum_exceptions"] == 3
    assert state.current_exception_count() == 3


def test_attach_pins_egress_and_table_changes_do_not_mutate_it():
    state = SwitchState()  # [0,1,2,0,1,2,0,1]
    conn, _ = state.attach("c1", 3)  # table[3] = 0
    assert conn.egress_port == 0

    state.rebalance([4, 2, 2], exception_cap=None)
    fetched = state.get_connection("c1")
    assert fetched.egress_port == 0  # 固化出口不变


def test_duplicate_attach_conflict_and_idempotent_policy():
    state = SwitchState()
    state.attach("c1", 1)
    with pytest.raises(DuplicateConnection):
        state.attach("c1", 2)

    existing, created = state.attach("c1", 1, duplicate_policy="existing")
    assert created is False
    assert existing.bucket == 1

    # 幂等策略下桶号不一致仍然拒绝
    with pytest.raises(DuplicateConnection):
        state.attach("c1", 2, duplicate_policy="existing")


def test_invalid_targets_rejected():
    state = SwitchState()
    with pytest.raises(InvalidTarget):
        state.rebalance([4, 4, 4])  # sum 12
    with pytest.raises(InvalidTarget):
        state.rebalance([1, 1, 1])  # exact 模式 sum 3 != 8
    # at_least 模式允许 sum < 8
    out = state.rebalance([1, 1, 1], mode="at_least", exception_cap=None)
    assert out["applied"] is True
    assert all(c >= 1 for c in table_counts(out["in_use_table"]))


def test_cap_exceeded_keeps_old_table_and_reports_minimum():
    # 全 port0 的初始表 + 每桶一条连接 => 8 条全部固化在 port0。
    state = SwitchState(initial_table=[0] * 8)
    for b in range(8):
        state.attach(f"c{b}", b)

    old_table = state.current_table()
    # 目标 [3,3,2]：port0 只能保留 3 个桶 => 留住 3 条，例外 5 条。
    out = state.rebalance([3, 3, 2], exception_cap=4)
    assert out["status"] == "cap_exceeded"
    assert out["applied"] is False
    assert out["minimum_exceptions"] == 5
    assert state.current_table() == old_table
    assert out["in_use_table"] == list(old_table)

    # 上限放到 5 即启用，且启用表确实达到 5 条例外。
    out2 = state.rebalance([3, 3, 2], exception_cap=5)
    assert out2["applied"] is True
    assert out2["minimum_exceptions"] == 5
    assert state.current_exception_count() == 5


def test_enabled_table_is_independently_minimal():
    state = SwitchState()
    # 制造一批随机但确定的连接分布
    plan = [
        ("c1", 0), ("c2", 0), ("c3", 1), ("c4", 2),
        ("c5", 2), ("c6", 2), ("c7", 7), ("c8", 6),
        ("c9", 3), ("c10", 5),
    ]
    for cid, bucket in plan:
        state.attach(cid, bucket)
    # 经过几次改表，让部分连接变成例外
    state.rebalance([4, 2, 2], exception_cap=None)
    for cid, bucket in [("n1", 0), ("n2", 4), ("n3", 4)]:
        state.attach(cid, bucket)

    out = state.rebalance([3, 3, 2], exception_cap=None)
    assert out["applied"] is True
    expected_min, _ = brute_min_exceptions(state, [3, 3, 2])
    assert out["minimum_exceptions"] == expected_min
    assert (
        sum(
            1
            for c in state.list_connections()
            if c.egress_port != state.current_table()[c.bucket]
        )
        == expected_min
    )


def test_effect_time_recompute_with_plan_hook():
    """选表后、生效前连接集合变化：必须按生效时连接重算并重新判定上限。"""
    state = SwitchState(initial_table=[1] * 8)
    for b in range(8):
        state.attach(f"old-{b}", b)

    targets = [4, 2, 2]
    cap = 6

    # 快照阶段只有 8 条连接：最优为例外 6，本来可以过上限。
    planned = solve_table(state.exception_matrix(), targets)
    assert planned.exceptions == 6

    def add_wave():
        # 选表窗口内再接入 8 条（出口同样固化为 1），
        # 生效时每桶有 2 条 port1 连接 => 最少例外翻倍为 12。
        for b in range(8):
            state.attach(f"wave-{b}", b)

    out = state.rebalance(
        targets, exception_cap=cap, plan_hook=add_wave
    )
    assert out["planned_minimum_exceptions"] == 6
    assert out["minimum_exceptions"] == 12
    assert out["effect_connections"] == 16
    assert out["status"] == "cap_exceeded"
    assert out["applied"] is False
    # 原表（全 1）保留
    assert state.current_table() == (1,) * 8


def test_consecutive_rebalances_keep_connections_pinned():
    state = SwitchState()
    for i in range(40):
        state.attach(f"c{i}", i % 8)
    egress_before = {
        c.connection_id: c.egress_port for c in state.list_connections()
    }
    for targets in ([4, 2, 2], [3, 3, 2], [2, 4, 2], [2, 2, 4], [1, 5, 2]):
        out = state.rebalance(targets, exception_cap=10_000)
        assert out["applied"] is True
        assert table_counts(state.current_table()) == targets
    egress_after = {
        c.connection_id: c.egress_port for c in state.list_connections()
    }
    assert egress_before == egress_after
