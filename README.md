# ECMP 改表演练（FastAPI）

交换机调整上联分流时，**已接入的连接沿接入时选定的出口跑完整个生命周期**；
改表只影响新连接，并为“固化出口 ≠ 新桶表端口”的老连接保留例外表项。
本服务用内置的 **8 个哈希桶** 和 **3 个上联口** 演练这一过程，并在改表时求
“桶数达标且例外连接最少”的确定性最优分配。

- 交互式文档：<http://localhost:8000/docs>（Swagger UI，示例已预填，可直接 Try it out）
- ReDoc：<http://localhost:8000/redoc>
- 端口编号约定：上联口为整数 `0 / 1 / 2`（也接受 `"p0"`、`"port-1"`、`"uplink-2"` 形式）；
  桶号为 `0..7`。桶表是长度 8 的数组，`table[bucket] = port`。
- 初始在用桶表：`[0,1,2,0,1,2,0,1]`，各口桶数 `[3,3,2]`。

---

## 1. 快速开始

### Docker Compose（推荐）

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

容器内运行测试（含真实 uvicorn 子进程上的并发接入测试）：

```bash
docker compose --profile test run --rm tests
```

旧版 `docker-compose` 也可使用，仓库里提供了等价的 `docker-compose.yml`。

### 本地 Python 运行

```bash
python -m pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000

# 测试
python -m pip install -r requirements-dev.txt
python -m pytest -v
```

### 命令行走查 / 并发演练

```bash
# 连续改表 + 超限保留原表 + 结束例外连接的完整 curl 脚本
bash scripts/demo_flow.sh

# 仅用标准库的并发接入/喧嚣改表演练（服务需已启动）
python3 scripts/chaos_demo.py
```

---

## 2. 核心语义

### 连接接入与“原路跑完”

`POST /connections` 填 **连接号** 和 **已算好的桶号**：

1. 在锁内做“连接号查重 + 读当前在用桶表 + 固化出口 + 落表”；
2. 该连接的出口 `egress_port` 永远等于接入瞬间的 `table[bucket]`，之后改表不变；
3. 新连接始终按 **当前在用桶表** 选口。

对任意桶表 `T`，一条活动连接 `c` 是例外，当且仅当
`c.egress_port != T[c.bucket]`。**同一桶上的多条连接分别计数**
（“每条连接占一条例外”）。

### 改表：桶数达标 + 例外最少 + 上限闸门

`POST /rebalance` 入参：

| 字段 | 别名 | 说明 |
| --- | --- | --- |
| `target_counts` | `targets` / `target` / `target_bucket_counts` / `bucket_counts` / `counts` | 各口目标桶数，长度 3；可为 `[4,2,2]` 或 `{"0":4,"p1":2,"p2":2}` |
| `exception_cap` | `max_exceptions` / `exception_limit` / `limit` / `cap` / `threshold` | 例外上限；最少例外 ≤ 上限才启用，否则保留原表。省略表示不限 |
| `mode` | `count_mode` | `exact`（默认，每口桶数恰好等于目标，三项和必须为 8）或 `at_least`（每口至少达标，总和可 < 8，余量自由分配） |
| `dry_run` | `preview` | `true` 时只返回候选表，不改在用表 |
| `plan_delay_ms` | `delay_ms` | 演练/测试钩子：快照选表与生效提交之间注入延迟，演示并发变动 |

求解：枚举全部 `3^8 = 6561` 张桶表，过滤出桶数达标者，用
`matrix[b][p]`（桶 `b` 上固化出口为 `p` 的活动连接数）计算
`例外 = 连接总数 - Σ_b matrix[b][T[b]]`，取最小；持平时选字典序最小的桶表，
结果确定可复现。

响应始终包含提示要求的两项：

- `in_use_table` / `table`：**在用桶表**（上限内为新表，超限为原表）；
- `minimum_exceptions` / `min_exceptions`：达标分配所需的 **最少例外数**
  （按 **生效瞬间** 的连接计算）。

此外还返回 `applied`、`status`
（`applied` / `unchanged` / `cap_exceeded` / `dry_run` / `infeasible`）、
`reason`、`candidate_table`（求出的最优候选，超限时也给出）、
`port_counts`、`exception_count`（在用表当前实际例外数）、
`planned_minimum_exceptions`（选表快照口径）、`effect_connections`、
`exception_matrix` 与生效时连接快照，便于自证与排查。

查询参数形式也支持，便于 curl：

```bash
curl -X POST "http://localhost:8000/rebalance?target_counts=4,2,2&exception_cap=1"
# strict=true 时，超上限不启用会返回 409（默认 200 + applied=false）
curl -X POST "http://localhost:8000/rebalance?strict=true" \
  -H 'Content-Type: application/json' -d '{"target_counts":[3,3,2],"exception_cap":0}'
```

### 并发一致性（“选表期间连接照常接入和结束”）

`SwitchState` 用一把 `RLock` 保护全部状态，接口均为普通 `def`，由 FastAPI
线程池真实并发执行：

- 接入的查重与写入、结束的查找与删除都是原子临界区；
- 改表分两阶段：先在锁内拍矩阵快照、锁外求解（不阻塞接入/结束）；
  真正生效时 **重新在锁内按当时连接求解，并把“求解 + 替换桶表”放在同一临界区**，
  因此启用的表对 **生效时的连接** 必然例外最少；
- 即使选表窗口内连接大幅变动，也以生效口径重新判定上限：
  可能“快照算出来能过上限、生效时却超限”，此时照样保留原表
  （有确定性测试与 `plan_delay_ms` 演示）。

---

## 3. HTTP 接口一览

主前缀与 `/api`、`/api/v1` 等价（后两者不出现在 Swagger 中以减少噪音）。

| 方法 & 路径 | 作用 |
| --- | --- |
| `POST /connections` | 接入：body `{"connection_id":"C1","bucket":3}`，返回固化出口（201；同号 409） |
| `POST /attach` | 接入的动作性别名 |
| `GET /connections` | 全部活动连接（直接返回数组） |
| `GET /connections/list` | 同上，信封形式 `{total, connections}` |
| `GET /connections/{id}` | 连接详情：固化出口、当前桶表端口、是否例外 |
| `GET /connections/{id}/egress`、`GET /egress/{id}` | 只查出口 |
| `DELETE /connections/{id}` | 结束连接（未知 id 返回 404） |
| `POST /connections/{id}/end`、`POST /end/{id}` | 结束连接的 POST 别名 |
| `GET /table` | 在用桶表与各口桶数、当前例外数 |
| `POST /rebalance` | 求最少例外分配并按上限决定启用/保留 |
| `POST /rehash`、`POST /change-table`、`POST /table/rebalance` | 改表别名 |
| `GET /exceptions` | 当前例外连接清单与条数；`?port=` 查某上联口的口径计数，`?limit=` 限制最早接入的样本数 |
| `GET /state` | 全量状态（桶表、连接、例外矩阵） |
| `POST /reset` | 清空连接并恢复默认/指定桶表 |
| `GET /health`、`GET /` | 健康检查 / 接口索引 |

### 典型走查

```bash
curl -X POST localhost:8000/connections -H 'Content-Type: application/json' \
  -d '{"connection_id":"C1001","bucket":1}'
curl localhost:8000/connections/C1001/egress

curl -X POST localhost:8000/rebalance -H 'Content-Type: application/json' \
  -d '{"target_counts":[4,2,2],"exception_cap":0}'

# 例外查询：看 port 0 上的活动连接总数、例外数，并取最早接入的 5 条例外
curl 'localhost:8000/exceptions?port=0&limit=5'
# 不带参数仍是原来的 {count, exceptions} 形态
curl localhost:8000/exceptions
```

`GET /exceptions` 的两个查询参数：

- `port`：上联口编号（`0/1/2`，也接受 `p0`、`port-1`、`uplink-2`）。返回
  `active_connections`（固化在该口的活动连接总数）与 `exception_count`
  （其中与当前桶表端口不同的例外数），样本只来自该口；
- `limit`：样本上限，按 **接入先后** 从最早接入的例外开始取，最多这么多条；
  `limit=0` 只计数不取样。省略 `limit` 时返回该口径下全部例外。

两者都可省略；全部省略时保持历史返回形态。计数读的是 `(桶, 固化出口)`
计数矩阵，取样走按接入序号建的有序格子索引，读取量只随桶数与样本上限
增长；接入/结束/改表/重置在同一把锁内同步维护该索引，维护量不随连接数
增长。计数与样本在同一临界区内完成，故两项计数与样本取自同一时点；
同号连接结束后重接会获得新的接入序号，按“新一次接入”排序。

---

## 4. 测试结构

- `tests/test_engine.py`：纯领域逻辑（独立暴力枚举交叉验证、固化出口、
  每连接计数、上限闸门、`plan_hook` 确定性验证“生效时重算”）。
- `tests/test_api.py`：TestClient 语义测试（完整业务闭环、错误码、别名、
  `at_least`、`dry_run`、`strict`、响应自证最优）。
- `tests/test_concurrency.py`：启动 **真实 uvicorn 子进程**，用多线程 +
  栅栏压测：256 条并发不同连接接入、32 并发同号竞争、并发结束同一连接、
  接入/结束喧嚣下连续 25 次改表的不变量、选表窗口翻转判定。
- `tests/test_exception_query.py`：`GET /exceptions` 的端口口径计数、
  样本上限与最早接入排序、同号重接排序、无参数历史形态、取样读取量与
  结构维护量有界、并发喧嚣下的同一时点一致性。

> 说明：并发栅栏的参与方数必须整除任务数（本仓库踩过 `Barrier(32)` 配 240
> 个任务导致最后 16 个任务永久等待的测试自身缺陷，已修正为 256）。

状态仅保存在进程内存中（演练服务），重启或 `POST /reset` 即还原；未接数据库。
