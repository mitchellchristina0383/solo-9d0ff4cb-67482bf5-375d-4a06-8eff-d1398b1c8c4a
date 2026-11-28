"""ECMP 改表演练的核心领域逻辑（不依赖 FastAPI，可独立单测）。

领域模型
--------
- 内置 ``BUCKET_COUNT = 8`` 个哈希桶，编号 ``0..7``；
- ``PORT_COUNT = 3`` 个上联口，编号 ``0..2``；
- “在用桶表” ``table[bucket] = port``，决定 *新连接* 的出口；
- 每条连接在接入瞬间把当时桶表给出的出口固化为 ``egress``，之后不再改变；
- 对某张候选桶表 ``T``，若活动连接的固化出口 ``egress != T[bucket]``，
  则该连接占用 *一条例外*（同一桶上的多条连接分别计数）。

并发约定
--------
``SwitchState`` 内部用一把可重入锁保护全部状态。接入的
“查重 + 写表”、结束连接的“查找 + 删除”、改表生效时的
“按当前连接求解 + 替换桶表”都是原子临界区，因此：

- 并发接入同号连接至多一条成功；
- 改表在生效瞬间才以当时的活动连接重新求解，启用的桶表对
  *生效时的连接集合* 必然例外最少。
"""

from __future__ import annotations

import heapq
import itertools
import threading
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Callable, Optional

BUCKET_COUNT = 8
PORT_COUNT = 3

# 经典轮询初始表：bucket -> port，桶数分布 [3, 3, 2]。
DEFAULT_TABLE: tuple[int, ...] = (0, 1, 2, 0, 1, 2, 0, 1)

COUNT_MODES = ("exact", "at_least")


# --------------------------------------------------------------------------- #
# 错误类型
# --------------------------------------------------------------------------- #
class ECMPError(Exception):
    """领域错误基类，``code`` 用于映射 HTTP 状态码。"""

    code = "ecmp_error"
    http_status = 400

    def __init__(self, message: str = "") -> None:
        super().__init__(message or self.code)
        self.message = message or self.code


class DuplicateConnection(ECMPError):
    code = "connection_exists"
    http_status = 409


class UnknownConnection(ECMPError):
    code = "connection_not_found"
    http_status = 404


class InvalidTarget(ECMPError):
    code = "invalid_target_counts"
    http_status = 422


class InvalidBucket(ECMPError):
    code = "invalid_bucket"
    http_status = 422


# --------------------------------------------------------------------------- #
# 基础类型与归一化
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Connection:
    connection_id: str
    bucket: int
    egress_port: int
    # 接入序号：同号连接结束后重接按“新一次接入”参与排序。
    # 默认 0 仅为兼容直接构造 Connection 的测试/调用方。
    sequence: int = 0

    def to_dict(self, table: Optional[Sequence[int]] = None) -> dict:
        data = {
            "connection_id": self.connection_id,
            "id": self.connection_id,
            "bucket": self.bucket,
            "bucket_id": self.bucket,
            "egress_port": self.egress_port,
            "egress": self.egress_port,
            "port": self.egress_port,
        }
        if table is not None:
            current_port = int(table[self.bucket])
            data["table_port"] = current_port
            data["current_table_port"] = current_port
            data["exception"] = self.egress_port != current_port
        return data


def normalize_port(value: object) -> int:
    """把 ``0`` / ``"0"`` / ``"p0"`` / ``"port0"`` 归一化为端口编号。"""
    if isinstance(value, bool):  # bool 是 int 的子类，显式拒绝
        raise InvalidTarget(f"invalid port id: {value!r}")
    if isinstance(value, int):
        port = value
    elif isinstance(value, str):
        text = value.strip().lower()
        for prefix in ("uplink-", "uplink", "port-", "port", "p"):
            if text.startswith(prefix):
                text = text[len(prefix) :]
                break
        try:
            port = int(text)
        except ValueError as exc:
            raise InvalidTarget(f"invalid port id: {value!r}") from exc
    else:
        raise InvalidTarget(f"invalid port id: {value!r}")
    if not 0 <= port < PORT_COUNT:
        raise InvalidTarget(
            f"port id {port} out of range, expected 0..{PORT_COUNT - 1}"
        )
    return port


def validate_bucket(bucket: object) -> int:
    if isinstance(bucket, bool) or not isinstance(bucket, int):
        # 允许数字字符串（URL/表单场景），其余类型拒绝。
        if isinstance(bucket, str):
            try:
                bucket = int(bucket.strip())
            except ValueError as exc:
                raise InvalidBucket(
                    f"bucket must be an integer in 0..{BUCKET_COUNT - 1}"
                ) from exc
        else:
            raise InvalidBucket(
                f"bucket must be an integer in 0..{BUCKET_COUNT - 1}"
            )
    if not 0 <= bucket < BUCKET_COUNT:
        raise InvalidBucket(
            f"bucket {bucket} out of range, expected 0..{BUCKET_COUNT - 1}"
        )
    return int(bucket)


def normalize_target_counts(
    value: object, mode: str = "exact"
) -> list[int]:
    """把列表 / 元组 / 端口键字典归一化为长度 :data:`PORT_COUNT` 的整数列表。"""
    if mode == "minimum":  # “at_least”的友好别名
        mode = "at_least"
    if mode not in COUNT_MODES:
        raise InvalidTarget(
            f"unsupported count_mode {mode!r}, expected one of {COUNT_MODES}"
        )

    counts = [0] * PORT_COUNT
    if isinstance(value, dict):
        for raw_key, raw_val in value.items():
            port = normalize_port(raw_key)
            try:
                counts[port] = int(raw_val)
            except (TypeError, ValueError) as exc:
                raise InvalidTarget(
                    f"target count for port {port} must be an integer"
                ) from exc
    elif isinstance(value, (list, tuple)):
        if len(value) != PORT_COUNT:
            raise InvalidTarget(
                f"target_counts must have {PORT_COUNT} entries, got {len(value)}"
            )
        for i, raw_val in enumerate(value):
            try:
                counts[i] = int(raw_val)
            except (TypeError, ValueError) as exc:
                raise InvalidTarget(
                    f"target count for port {i} must be an integer"
                ) from exc
    else:
        raise InvalidTarget(
            "target_counts must be a list of 3 integers or a port-keyed object"
        )

    if any(c < 0 for c in counts):
        raise InvalidTarget("target counts must be non-negative")

    total = sum(counts)
    if mode == "exact" and total != BUCKET_COUNT:
        raise InvalidTarget(
            "exact target counts must sum to "
            f"{BUCKET_COUNT}, got {counts} (sum={total})"
        )
    if mode == "at_least" and total > BUCKET_COUNT:
        raise InvalidTarget(
            "at_least target counts cannot sum to more than "
            f"{BUCKET_COUNT}, got {counts} (sum={total})"
        )
    return counts


def table_counts(table: Iterable[int]) -> list[int]:
    counts = [0] * PORT_COUNT
    for port in table:
        counts[int(port)] += 1
    return counts


# 例外样本明细的字段（与历史 GET /exceptions 保持一致）
EXCEPTION_ITEM_FIELDS = (
    "connection_id",
    "bucket",
    "egress_port",
    "pinned_egress",
    "table_port",
)


def exception_item(conn: "Connection", table: Sequence[int]) -> dict:
    """单条例外连接的明细字典；调用方保证 ``conn`` 对 ``table`` 是例外。"""
    current_port = int(table[conn.bucket])
    return {
        "connection_id": conn.connection_id,
        "bucket": conn.bucket,
        "egress_port": conn.egress_port,
        "pinned_egress": conn.egress_port,
        "table_port": current_port,
    }


# --------------------------------------------------------------------------- #
# 求解器：在满足桶数目标的所有桶表中，找例外最少且字典序最小的一张
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class SolveResult:
    feasible: bool
    table: Optional[tuple[int, ...]]
    exceptions: Optional[int]
    counts: Optional[tuple[int, ...]]
    total_connections: int

    def to_dict(self) -> dict:
        return {
            "feasible": self.feasible,
            "table": list(self.table) if self.table is not None else None,
            "exceptions": self.exceptions,
            "counts": list(self.counts) if self.counts is not None else None,
            "total_connections": self.total_connections,
        }


def solve_table(
    matrix: list[list[int]],
    targets: list[int] | tuple[int, ...],
    mode: str = "exact",
) -> SolveResult:
    """枚举全部 ``3^8 = 6561`` 张桶表并打分。

    ``matrix[b][p]`` 是“桶 ``b`` 上接入、且固化出口为 ``p``”的活动连接数。
    对候选表 ``T``，例外数 = 总连接数 - ``sum_b matrix[b][T[b]]``。

    ``itertools.product`` 按字典序产出桶表，更新最优解时只用严格小于，
    因此例外数持平时保留字典序最小的桶表，结果确定、可复现。
    """
    if mode == "minimum":
        mode = "at_least"
    targets = normalize_target_counts(list(targets), mode)

    total_connections = sum(sum(row) for row in matrix)

    def counts_ok(counts: list[int]) -> bool:
        if mode == "exact":
            return counts == targets
        return all(c >= t for c, t in zip(counts, targets))

    best_table: Optional[tuple[int, ...]] = None
    best_exceptions: Optional[int] = None
    best_counts: Optional[tuple[int, ...]] = None

    for candidate in itertools.product(range(PORT_COUNT), repeat=BUCKET_COUNT):
        counts = table_counts(candidate)
        if not counts_ok(counts):
            continue
        retained = 0
        for bucket, port in enumerate(candidate):
            retained += matrix[bucket][port]
        exceptions = total_connections - retained
        if best_exceptions is None or exceptions < best_exceptions:
            best_exceptions = exceptions
            best_table = candidate
            best_counts = tuple(counts)

    if best_table is None:
        # 理论上 normalize 已排除不可行；保留防御性分支。
        return SolveResult(False, None, None, None, total_connections)

    return SolveResult(
        feasible=True,
        table=best_table,
        exceptions=int(best_exceptions),
        counts=best_counts,
        total_connections=total_connections,
    )


# --------------------------------------------------------------------------- #
# 交换机状态（线程安全）
# --------------------------------------------------------------------------- #
class SwitchState:
    """内存态交换机。

    为让 ``GET /exceptions`` 的“活动连接总数 / 例外数”达到 O(桶数 × 口数)、
    取样只读“桶数 × 样本上限”量级的明细，这里维护一张
    ``(bucket, egress_port)`` 的计数矩阵和按接入序号排序的有序索引，
    而不是每次查询都逐条扫连接：

    - ``_matrix[b][p]``：桶 ``b`` 上固化出口为 ``p`` 的活动连接数；
    - ``_index[(b, p)]``：该格子内的连接，按接入先后（即接入序号）排列。
      例外样本最早接入者只会在“出口 ≠ 当前表端口”的 ≤ 8×3 个格子里出现，
      所以取样读取量只随桶数、口数与样本上限增长，不随连接数增长；
    - 接入 / 结束 / 改表 / 重置都在同一把锁内同步维护以上结构，
      维护工作量与连接数无关（每次接入/结束只动一个格子；改表只换表引用，
      例外标记在查询时按 8×3 个格子头部临时判定）。
    """

    def __init__(self, initial_table: Iterable[int] = DEFAULT_TABLE) -> None:
        table = tuple(int(p) for p in initial_table)
        if len(table) != BUCKET_COUNT:
            raise ValueError(f"initial table must have {BUCKET_COUNT} entries")
        if any(not 0 <= p < PORT_COUNT for p in table):
            raise ValueError("initial table contains invalid port id")
        self._lock = threading.RLock()
        self._table: tuple[int, ...] = table
        self._connections: dict[str, Connection] = {}
        self._matrix: list[list[int]] = [
            [0] * PORT_COUNT for _ in range(BUCKET_COUNT)
        ]
        # (bucket, egress_port) -> {连接号: 接入序号}，按接入先后插入。
        # 每格是一个保持插入顺序的 dict（Py3.7+ 语义），接入即追加、
        # 结束即删除，均为 O(1)；取样用各格迭代器做多路归并。
        self._index: dict[tuple[int, int], dict[str, int]] = {}
        self._next_sequence = 1
        # 取样读取计数器：每次实际读取一条“格子记录”（取样本或格内游标
        # 推进）加一。测试用它证明读取量只随“桶数 + 样本上限”增长，
        # 不参与业务判定。
        self.sample_reads = 0

    # ----- 基础读取 -----
    @property
    def lock(self) -> threading.RLock:
        return self._lock

    def current_table(self) -> tuple[int, ...]:
        with self._lock:
            return self._table

    def get_connection(self, connection_id: str) -> Connection:
        with self._lock:
            conn = self._connections.get(str(connection_id))
            if conn is None:
                raise UnknownConnection(
                    f"connection {connection_id!r} not found"
                )
            return conn

    def list_connections(self) -> list[Connection]:
        with self._lock:
            return list(self._connections.values())

    def connection_count(self) -> int:
        with self._lock:
            return len(self._connections)

    def current_exception_count(self) -> int:
        """例外连接总数：O(桶数) 读计数矩阵，不扫连接。"""
        with self._lock:
            return self._exception_total()

    def _exception_total(self) -> int:
        table = self._table
        return sum(
            self._matrix[b][p]
            for b in range(BUCKET_COUNT)
            for p in range(PORT_COUNT)
            if p != table[b]
        )

    def exception_matrix(self) -> list[list[int]]:
        """调用方需持有锁，或接受快照语义（GIL 下构造期间不会被撕裂）。"""
        return [row[:] for row in self._matrix]

    def exception_summary(
        self,
        port: Optional[int],
        limit: Optional[int],
        sample_hook: Optional[Callable[[], None]] = None,
    ) -> dict:
        """单一口径的“活动连接总数 + 例外数 + 最早接入的例外样本”。

        ``port`` 为 ``None`` 表示不按出口筛选；``limit`` 为 ``None`` 表示
        返回全部例外。参数合法性由调用方（API 层）完成。
        整个过程在同一把锁内完成，计数与样本取自同一时点；计数读矩阵，
        取样最多读取“桶数 + 样本上限”条格子记录，与连接数无关。

        ``sample_hook`` 仅供测试：在计数完成、取样开始前、仍持锁时调用，
        用于确定性验证“计数与样本同一时点”（钩子内对同一状态加锁会被
        本次查询持有的可重入锁挡住，外部线程则整体排在后面）。
        """
        with self._lock:
            table = self._table
            if port is None:
                active = len(self._connections)
                exceptions = self._exception_total()
            else:
                # 固化在该口的活动连接总数，及其中与当前桶表端口不同的例外数
                active = sum(
                    self._matrix[b][port] for b in range(BUCKET_COUNT)
                )
                exceptions = sum(
                    self._matrix[b][port]
                    for b in range(BUCKET_COUNT)
                    if port != table[b]
                )
            if sample_hook is not None:
                sample_hook()
            reads_before = self.sample_reads
            samples: list[dict] = []
            if limit is None or limit > 0:
                samples = self._collect_exceptions(
                    limit, filter_egress=port
                )
            return {
                "port": port,
                "active_connections": active,
                "exception_count": exceptions,
                "returned": len(samples),
                "limit": limit,
                # 诊断字段：本次取样实际读取的格子记录数（用于自证
                # 读取量只随桶数与样本上限增长）。
                "sample_reads": self.sample_reads - reads_before,
                "exceptions": samples,
            }

    def _collect_exceptions(
        self, limit: Optional[int], filter_egress: Optional[int] = None
    ) -> list[dict]:
        """持锁收集例外样本明细（按接入序号升序，取最早 ``limit`` 条）。

        对每个“桶”格各开一个按接入顺序的迭代器做多路归并：每格只有
        最早接入的那条例外有机会进入样本，读一条推一条，读取量是
        “桶数 + 样本上限”，不会因连接数增长而增大。
        """
        table = self._table
        # 每格按插入顺序（即接入顺序）各开一个迭代器做多路归并。
        cursors: dict[tuple[int, int], object] = {}
        heap: list[tuple[int, str, int, int]] = []
        for (bucket, egress), items in self._index.items():
            if not items or egress == table[bucket]:
                continue
            if filter_egress is not None and egress != filter_egress:
                continue
            cursor = iter(items.items())
            cid, sequence = next(cursor)
            cursors[(bucket, egress)] = cursor
            heapq.heappush(heap, (sequence, cid, bucket, egress))

        results: list[dict] = []
        while heap and (limit is None or len(results) < limit):
            _, cid, bucket, egress = heapq.heappop(heap)
            conn = self._connections.get(cid)
            if conn is not None:
                results.append(exception_item(conn, table))
                self.sample_reads += 1
                if limit is not None and len(results) >= limit:
                    # 已取满：不再为下一轮预读格子记录。
                    break
            cursor = cursors.get((bucket, egress))
            if cursor is None:
                continue
            try:
                next_cid, sequence = next(cursor)
            except StopIteration:
                cursors.pop((bucket, egress), None)
                continue
            self.sample_reads += 1
            heapq.heappush(heap, (sequence, next_cid, bucket, egress))
        return results

    def snapshot(self) -> dict:
        with self._lock:
            table = self._table
            conns = list(self._connections.values())
            return {
                "table": list(table),
                "connections": [c.to_dict(table) for c in conns],
                "connection_count": len(conns),
                "exception_count": sum(
                    1 for c in conns if c.egress_port != table[c.bucket]
                ),
                "port_counts": table_counts(table),
                "exception_matrix": self.exception_matrix(),
            }

    def reset(self, initial_table: Optional[Iterable[int]] = None) -> dict:
        with self._lock:
            if initial_table is not None:
                table = tuple(int(p) for p in initial_table)
                if len(table) != BUCKET_COUNT or any(
                    not 0 <= p < PORT_COUNT for p in table
                ):
                    raise InvalidTarget("invalid initial_table")
                self._table = table
            else:
                self._table = DEFAULT_TABLE
            self._connections.clear()
            self._matrix = [[0] * PORT_COUNT for _ in range(BUCKET_COUNT)]
            self._index.clear()
            # 重置也清零接入序号，避免样本顺序依赖历史序号。
            self._next_sequence = 1
            return self.snapshot()

    def clear_connections(self) -> int:
        with self._lock:
            n = len(self._connections)
            self._connections.clear()
            self._matrix = [[0] * PORT_COUNT for _ in range(BUCKET_COUNT)]
            self._index.clear()
            self._next_sequence = 1
            return n

    # ----- 连接生命周期 -----
    def attach(
        self,
        connection_id: str,
        bucket: object,
        duplicate_policy: str = "conflict",
    ) -> tuple[Connection, bool]:
        """接入连接，出口固化为接入瞬间桶表对该桶给出的端口。

        返回 ``(connection, created)``。``duplicate_policy='existing'`` 时，
        同号重复接入直接返回已有连接（``created=False``），但其桶号必须一致。
        """
        cid = str(connection_id)
        if not cid.strip():
            raise ECMPError("connection_id must not be empty")
        bucket_id = validate_bucket(bucket)
        with self._lock:
            existing = self._connections.get(cid)
            if existing is not None:
                if duplicate_policy in ("existing", "ignore", "idempotent"):
                    if existing.bucket != bucket_id:
                        raise DuplicateConnection(
                            f"connection {cid!r} already exists on bucket "
                            f"{existing.bucket}, cannot re-attach to {bucket_id}"
                        )
                    return existing, False
                raise DuplicateConnection(f"connection {cid!r} already exists")
            conn = Connection(
                connection_id=cid,
                bucket=bucket_id,
                egress_port=int(self._table[bucket_id]),
                sequence=self._next_sequence,
            )
            self._next_sequence += 1
            self._connections[cid] = conn
            self._matrix[bucket_id][conn.egress_port] += 1
            index = self._index.setdefault(
                (bucket_id, conn.egress_port), {}
            )
            # Python dict 保持插入顺序；接入序号全局单调递增，故按序插入。
            index[cid] = conn.sequence
            return conn, True

    def end_connection(self, connection_id: str) -> Connection:
        cid = str(connection_id)
        with self._lock:
            conn = self._connections.pop(cid, None)
            if conn is None:
                raise UnknownConnection(
                    f"connection {connection_id!r} not found"
                )
            self._matrix[conn.bucket][conn.egress_port] -= 1
            key = (conn.bucket, conn.egress_port)
            index = self._index.get(key)
            if index is not None:
                index.pop(cid, None)
                if not index:
                    del self._index[key]
            return conn

    # ----- 改表 -----
    def rebalance(
        self,
        target_counts: object,
        exception_cap: Optional[int] = None,
        mode: str = "exact",
        dry_run: bool = False,
        plan_hook: Optional[Callable[[], None]] = None,
        plan_delay_seconds: float = 0.0,
    ) -> dict:
        """按目标桶数求例外最少的表，并依据生效时连接决定是否启用。

        流程：

        1. 短暂持锁拍一份“例外矩阵”快照，在锁外做第一次选表（选表期间
           接入/结束不会被阻塞）；
        2. 可选 ``plan_hook`` / ``plan_delay_seconds`` 注入选表窗口，
           专供并发测试与演练演示“选表期间连接变动”；
        3. 再次持锁，以 *生效瞬间* 的活动连接重新求解；求解与替换桶表在
           同一临界区内完成，保证启用表对当前连接例外地最少；
        4. 最少例外 <= ``exception_cap`` 才启用，否则保留原表。
        """
        if exception_cap is not None:
            exception_cap = int(exception_cap)
            if exception_cap < 0:
                raise InvalidTarget("exception_cap must be non-negative")
        targets = normalize_target_counts(target_counts, mode)

        # —— 阶段一：快照选表（不阻塞连接变动）——
        with self._lock:
            planned_matrix = self.exception_matrix()
            planned_connections = len(self._connections)
        planned = solve_table(planned_matrix, targets, mode)

        if plan_hook is not None:
            plan_hook()
        if plan_delay_seconds > 0:
            # 演练/测试钩子：刻意拉开“选表”与“生效”之间的窗口。
            time.sleep(max(0.0, float(plan_delay_seconds)))

        # —— 阶段二：生效时重算并原子提交 ——
        with self._lock:
            effect_matrix = self.exception_matrix()
            effect_connections = len(self._connections)
            effect = solve_table(effect_matrix, targets, mode)

            old_table = self._table
            old_exception_count = sum(
                self._matrix[b][p]
                for b in range(BUCKET_COUNT)
                for p in range(PORT_COUNT)
                if p != old_table[b]
            )

            if not effect.feasible or effect.table is None:
                status = "infeasible"
                applied = False
                reason = "目标桶数无可行分配，保留原表"
                active_table = old_table
            else:
                min_exceptions = int(effect.exceptions)
                cap_allows = (
                    exception_cap is None or min_exceptions <= exception_cap
                )
                would_change = effect.table != old_table

                if dry_run:
                    status = "dry_run"
                    applied = False
                    reason = (
                        "试算完成，未改动在用桶表；"
                        + (
                            f"最少例外 {min_exceptions} <= 上限 "
                            f"{exception_cap}，正式请求将启用该表"
                            if cap_allows
                            else f"最少例外 {min_exceptions} 超过上限 "
                            f"{exception_cap}，正式请求将保留原表"
                        )
                    )
                    active_table = old_table
                elif cap_allows:
                    # 换表只改桶表引用；_matrix/_index 仅按 (桶, 固化出口)
                    # 计数，与桶表无关，因此维护成本与连接数无关。
                    self._table = effect.table
                    status = "applied" if would_change else "unchanged"
                    applied = True
                    reason = (
                        f"最少需要 {min_exceptions} 条例外"
                        + (
                            f"，在上限 {exception_cap} 内，已启用新表"
                            if exception_cap is not None
                            else "（未设例外上限），已启用新表"
                        )
                    )
                    if not would_change:
                        reason = (
                            "求出的最优表与在用桶表一致，无需切换；"
                            + reason
                        )
                    active_table = effect.table
                else:
                    status = "cap_exceeded"
                    applied = False
                    reason = (
                        f"最少需要 {min_exceptions} 条例外，超过例外上限 "
                        f"{exception_cap}，保留原表"
                    )
                    active_table = old_table

            snapshot = self.snapshot()

        candidate_table = list(effect.table) if effect.table else None
        minimum_exceptions = effect.exceptions
        port_counts = (
            list(effect.counts) if effect.counts is not None else None
        )

        result = {
            # 结果判定
            "applied": applied,
            "dry_run": dry_run,
            "status": status,
            "reason": reason,
            # 在用桶表（提示要求返回的核心两项之一：在用桶表）
            "in_use_table": list(active_table),
            "table": list(active_table),
            "bucket_to_port": list(active_table),
            "table_by_bucket": {
                str(b): int(p) for b, p in enumerate(active_table)
            },
            "in_use_port_counts": table_counts(active_table),
            # 提示要求返回的核心两项之二：最少所需例外数（生效时口径）
            "minimum_exceptions": minimum_exceptions,
            "min_exceptions": minimum_exceptions,
            "required_exceptions": minimum_exceptions,
            # 上限与目标
            "exception_cap": exception_cap,
            "max_exceptions": exception_cap,
            "target_counts": targets,
            "mode": mode,
            # 求出的候选（超上限时不启用，但仍返回供 /docs 观察）
            "candidate_table": candidate_table,
            "port_counts": port_counts,
            # 当前在用表的实际例外数
            "exception_count": snapshot["exception_count"],
            "current_exceptions": snapshot["exception_count"],
            "pre_change_exception_count": old_exception_count,
            # 并发/生效时口径的可观测信息
            "planned_minimum_exceptions": planned.exceptions,
            "planned_candidate_table": (
                list(planned.table) if planned.table else None
            ),
            "planned_connections": planned_connections,
            "effect_connections": effect_connections,
            "active_connections": effect_connections,
            "connection_count": effect_connections,
            "exception_matrix": effect_matrix,
            # 全量快照，方便调试与 /state 复用
            "connections": snapshot["connections"],
        }
        return result
