# 交付说明（DELIVERY）

> 任务：FastAPI 实现 ECMP 改表演练——8 哈希桶 / 3 上联口，连接按接入时桶表
> 固化出口，改表求“目标桶数达标 + 例外连接最少”的分配，按例外上限决定启用或
> 保留原表；选表期间连接照常接入/结束，生效时重算；Docker Compose 启动并从
> `/docs` 试连续改表与超限；补测并发接入；核对改动并写明功能、实测、未完成项。

> 追加需求（本轮）：`GET /exceptions` 增加端口与样本上限两个参数：返回固化在
> 该口的活动连接总数与其中的例外数；样本从最早接入的例外开始、最多返回指定
> 条数，明细字段不变；计数不逐条扫连接、取样读取的连接明细量只随桶数与样本
> 上限增长；改表维护该查询的索引工作量不随连接数增长；改表/接入/结束/重置与
> 查询交错时，两项计数与样本取自同一时点；同号重接按新一次接入排序；保留
> 无参数查询。本轮实现与自测见文末“六、本轮改动”。

---

## 一、所做功能（对照需求逐条）

| 需求 | 实现位置 | 说明 |
| --- | --- | --- |
| FastAPI + 8 桶 + 3 口 | `app/ecmp.py` (`BUCKET_COUNT=8`, `PORT_COUNT=3`)、`app/main.py` | 端口编号 `0/1/2`，桶号 `0..7`；初始表 `[0,1,2,0,1,2,0,1]`（桶数 `[3,3,2]`） |
| 填连接号 + 已算好桶号接入 | `POST /connections`（别名 `POST /attach`） | 校验桶号；连接号唯一，同号默认 409，也支持幂等策略；数字连接号自动转字符串 |
| 查出口 / 结束连接 | `GET /connections/{id}/egress`、`GET /egress/{id}`；`DELETE /connections/{id}`、`POST /connections/{id}/end` | 返回固化出口、当前桶表端口、当前是否例外；未知 id 返回 404 |
| 新连接按在用桶表选口 | `SwitchState.attach` | 接入临界区内读表，`egress = table[bucket]` 并固化 |
| 未结束连接沿用接入时出口 | `Connection` 不可变 dataclass | 任何改表都不回写已有连接出口，测试断言零漂移 |
| 出口与在用表不同则每条占一例外 | `exception_matrix()` / `current_exception_count()` | 同一桶上多条连接分别计数；`GET /exceptions` 列明细 |
| 填各口目标桶数 + 例外上限 | `POST /rebalance` | `target_counts=[4,2,2]`、`exception_cap=N`；字段带大量别名，目标也接受端口键对象/查询参数 |
| 桶数达标且例外最少的分配 | `solve_table()` | 全枚举 `3^8=6561` 张表，按 `总连接数 − Σ matrix[b][table[b]]` 求最少例外；平局取字典序最小，确定可复现 |
| 上限内启用 / 超限保留原表 | `SwitchState.rebalance` | `min<=cap` 才替换桶表；否则原表不动，状态 `cap_exceeded` |
| 返回在用桶表 + 最少所需例外数 | 响应顶层 `in_use_table` / `table` 与 `minimum_exceptions` / `min_exceptions` | 同时给候选表 `candidate_table`、各口桶数、实际例外数、中文 `reason` |
| 选表期间连接照常接入/结束 | 两阶段改表 + `RLock` | 快照选表在锁外，不阻塞连接；接入/结束始终可用 |
| 以生效时连接为准，启用表仍须例外最少 | `rebalance()` 阶段二 | 持锁按生效瞬间连接重解，并把“求解+替换”放进同一临界区；用 `exception_matrix` 自证 |
| Docker Compose 启动 | `compose.yaml`（另附等价 `docker-compose.yml`）、`Dockerfile` | `docker compose up --build` 后访问 `:8000/docs`；带 healthcheck；另有 `tests` profile 可在容器内跑测试 |
| 从 /docs 试连续改表和超限 | Pydantic 示例预填 + `scripts/demo_flow.sh` | Swagger 请求体有 example；脚本演示 0 例外连续两次改表、超限保留、放宽上限后启用、结束例外、dry-run |
| 补测并发接入 | `tests/test_concurrency.py` | 真实 uvicorn 子进程 + 多线程栅栏：256 并发异号接入、32 同号竞争、并发结束、喧嚣改表不变量、选表窗口翻转判定 |
| 交付前核对改动 | 见本文第四节 | 全量测试、编译/YAML 校验、逐文件 review、`git status` 核对 |

额外提供：`GET /` 接口索引、`GET /health`、`GET /state` 全量快照、
`POST /reset` 测试/演练复位、`dry_run` 试算、`strict=true` 超限返回 409、
`at_least` 桶数模式、`/api` 与 `/api/v1` 前缀、`scripts/chaos_demo.py`
（纯标准库并发演练）。

---

## 二、实测结果（本沙箱真实执行）

沙箱为 Linux + Python 3.11.2，**没有 Docker CLI/守护进程、没有 root**；
依赖临时安装到 `/tmp/pylibs`（不进入交付目录），用真实 uvicorn 验证。

### 1. 自动化测试：26 项全部通过

命令：`PYTHONPATH=/tmp/pylibs:/workspace python3 -m pytest -q`（最终代码树末次运行）

```
..........................                                               [100%]
26 passed, 1 warning in 10.45s
```

- `tests/test_engine.py` 8 项：求解器与独立暴力枚举交叉验证、每连接例外计数、
  出口固化、重复接入策略、目标校验、超限保留、连续改表、`plan_hook`
  确定性证明“选表后连接变动 → 生效时重算并翻转上限判定”。
- `tests/test_api.py` 12 项：`/docs`、`/openapi.json`、完整业务闭环、
  409/404/422、列表形态与 `/api` 前缀、dry-run、strict 409、`at_least`、
  查询参数/字典目标、响应自证最优、POST 结束别名与 `/api/v1`。
- `tests/test_concurrency.py` 6 项（真实 HTTP 子进程）：

```
test_concurrent_attach_distinct_ids  PASSED   # 256 条异号并发，全 201，出口全对
test_concurrent_attach_same_id_single_winner PASSED  # 恰好 1×201，其余 409
test_concurrent_attach_then_end      PASSED   # 120 个接入→结束→404 生命周期
test_concurrent_end_same_connection_single_winner PASSED
test_rebalance_minimality_under_concurrent_churn PASSED # 8 喧嚣线程 + 25 次改表
test_plan_window_changes_effect_decision PASSED # 1s 选表窗口内加入 8 条，判定 6→12 翻转
```

测试过程中发现并修复了一个**测试自身**的并发栅栏缺陷：`Barrier(32)` 配
240 个任务时，最后不足 32 的 16 个任务会永久等待（服务端恰好留下 224 条连接，
与 `7×32` 吻合；用 faulthandler 抓到所有线程停在 `Barrier.wait` 后定位）。
已把并发数改为 32 整除的 256，全套件约 10 秒结束。

### 2. 并发喧嚣实测（`python3 scripts/chaos_demo.py`，对本地 uvicorn:8000）

```
[并发接入] 256 条 / 32 线程: 201=256, 耗时 0.30s, 吞吐 866 req/s
[同号竞争] 32 个并发请求: 201=1, 409=31
[喧嚣改表] 20 次改表全部 200 且响应自证最优，其中 4 次启用；无 5xx
[终态复核] 活动连接 227 条，独立枚举最少例外=27，服务端=27，一致 ✅
[原路保留] 核对 227 条存活连接的固化出口，漂移 0 条
全部并发演练断言通过 ✅
```

### 3. 连续改表 + 超限走查（`bash scripts/demo_flow.sh`，节选真实响应）

接入 `C1001(b1) C1002(b4) C1003(b0) C1004(b6) C1005(b2)`（默认表出口分别
`1,1,0,0,2`）后：

- 第一次 `target_counts=[4,2,2], cap=0`：
  `status=applied, minimum_exceptions=0`，
  表变为 `[0,1,2,0,1,0,0,2]`；
- 第二次连续改 `[3,2,3], cap=100`：
  `applied, minimum_exceptions=0`，
  表变为 `[0,1,2,0,1,2,0,2]`；
- 第三次 `[4,4,0], cap=0`：
  `status=cap_exceeded, minimum_exceptions=1`，
  候选 `[0,1,0,0,1,1,0,1]`，**在用表保持** `[0,1,2,0,1,2,0,2]`，
  脚本核对“✅ 超限后原表未变”；
- 同目标 `cap=4`：`applied, minimum_exceptions=1`，启用候选表；
  `/exceptions` 显示唯一例外 `C1005 bucket=2 egress=2 table_port=0`；
  `DELETE` 后 `count=0`；
- `dry_run` 只返回候选，在用表不变。

`GET /docs` 与 `/redoc` 实测均为 `200`，`/openapi.json` 列出 18 条主路径
（另有 `/api`、`/api/v1` 等价前缀，已在 schema 中隐藏以免 Swagger 拥挤）。

### 4. 交付物静态校验

- `python -m compileall app tests scripts`：通过；
- `bash -n scripts/demo_flow.sh`：通过；
- `compose.yaml` / `docker-compose.yml`：PyYAML 解析通过，服务与 target 正确；
- 依赖版本（沙箱实测）：fastapi 0.165.0、pydantic 2.14.4、uvicorn 0.54.0、
  httpx 0.29.0、pytest 9.2.0；`requirements.txt` 用区间约束
  （`fastapi>=0.115,<1.0`、`pydantic>=2.7,<3`、`uvicorn[standard]>=0.30,<1`）。

---

## 三、设计与正确性要点

1. **最少例外是全局最优而非贪心**：规模固定为 8 桶 × 3 口，直接全枚举
   6561 张表，简单且可证明最优；测试用第二份独立枚举交叉验证。
2. **生效时口径**：改表请求里的 `minimum_exceptions` 是“拿到锁、按当时连接
   重算”的值；另给 `planned_minimum_exceptions` 便于观察选表窗口的差异。
   求解与换表在同一把锁内完成，不存在“算完到生效之间又被插入变动”的缝隙。
3. **响应自证**：每次改表回带生效时的 `exception_matrix` 与连接快照，
   并发测试据此独立复核；喧嚣结束后再用 `GET /state` 全量复核一次。
4. **并发模型**：普通 `def` 路由由 FastAPI anyio 线程池执行，锁竞争是真实的；
   关键不变量（同号唯一赢家、出口不漂移、无 5xx）均有多线程测试。

---

## 四、交付前核对改动

初始提交是空树（receipt 中的 tree 即空 tree hash），本次全部为新增文件，
已用 `git status` / `find` 逐一对账：

```
Dockerfile compose.yaml docker-compose.yml .dockerignore .gitignore
requirements.txt requirements-dev.txt pytest.ini README.md DELIVERY.md
app/__init__.py app/main.py app/models.py app/ecmp.py
tests/__init__.py tests/conftest.py tests/test_api.py
tests/test_concurrency.py tests/test_engine.py
scripts/demo_flow.sh scripts/chaos_demo.py
```

核对动作：全文编译、YAML 解析、26 项测试全绿、并发脚本与 curl 脚本实跑、
OpenAPI/`/docs` 实测 200；并复查了锁边界、错误码、路由顺序
（`/connections/list` 在 `/connections/{id}` 之前注册）、栅栏整除问题。
未执行任何 git commit（按约定仅在用户明确要求时提交）。

---

## 五、未完成项 / 已知限制（如实说明）

1. **未能在本沙箱真正执行 `docker compose up --build`**：环境内没有
   `docker`/`dockerd`、`/var/run/docker.sock`，也没有 root/sudo 安装守护进程。
   已做的等效验证：
   - 用与 Dockerfile 相同的启动方式 `python -m uvicorn app.main:app
     --host 127.0.0.1 --port 8000` 实跑并通过全部 HTTP/并发验证；
   - `compose.yaml` 通过 YAML 解析且只使用通用标准键，Dockerfile 为常规
     `python:3.12-slim` + pip + uvicorn 结构。
   建议在有 Docker 的机器上最后执行一次 `docker compose up --build` 与
   `docker compose --profile test run --rm tests`。
2. **未跑成 `docker compose config`**：GitHub release 上的 compose 独立二进制
   下载两次均被网络中断/对端空回复；PyPI 的 `docker-compose==1.29.2` 因需源码
   编译旧 PyYAML 失败。故 Compose 文件只做了 YAML 语法层校验，未做 schema 校验。
3. **端口编号选择 `0/1/2`**：需求未规定端口编号。API 同时接受 `"p0"`、
   `"port-1"`、`"uplink-2"` 等写法，但若外部验收脚本假定端口为 `1/2/3`，
   需要在 `app/ecmp.py` 的 `PORT_COUNT`/归一化与响应编号上做一次映射。
4. **目标桶数默认按“精确相等”解释**（三项和须为 8）；若需求方把“达标”解释为
   “每口至少目标值”，请在请求中传 `"mode":"at_least"`（允许目标和 < 8，
   余量按最少例外自由分配）。
5. **状态仅在内存**：演练定位，未要求持久化、鉴权、多副本；多 worker 部署
   （`uvicorn --workers N`）会使各进程状态不共享，因此 Compose 默认单 worker。
6. **算法与 8 桶/3 口的固定规模绑定**（全枚举 6561）。若以后显著扩大桶/口规模，
   应改为按桶独立选择的计数约束 DP/分配算法；当前规模下求解在毫秒级。
7. 本地验证用的 `/tmp/pylibs` 临时依赖目录在交付目录之外，不属于交付物；
   评审环境按 `requirements*.txt` 安装即可。

---

## 六、本轮改动：GET /exceptions 端口 + 样本上限

### 1. 实际改动

| 文件 | 改动 |
| --- | --- |
| `app/ecmp.py` | `Connection` 增加 `sequence`（接入序号，重接取新值）；`SwitchState` 新增 `_matrix[b][p]`（桶 b 上固化出口 p 的活动连接计数）与 `_index[(b,p)]`（按接入先后排列的格子内连接，`dict` 保序，接入追加/结束删除均 O(1)）；新增 `exception_summary(port, limit)` 与 `_collect_exceptions()`；`attach / end_connection / reset / clear_connections` 同步维护；`current_exception_count`、改表的 `old_exception_count` 改读计数矩阵；接入/结束/改表本身不再逐条重建任何全量结构 |
| `app/main.py` | `GET /exceptions` 增加查询参数 `port`（0/1/2，兼容 `p0`/`port-1`/`uplink-2`）与 `limit`（≥0）；两参数齐全时返回 `{port, active_connections, exception_count, returned, limit, count, exceptions}`；仅传 `limit` 时统计全部连接与全部例外；`limit=0` 只计数；两参数都不传时保持原来的 `{count, exceptions}` 返回形态与明细字段 |
| `tests/test_exception_query.py` | 新增 9 项测试（见下） |
| `README.md` / `DELIVERY.md` | 接口表与用法补充 |

实现要点：

- **计数 O(桶数×口数)**：`active_connections = Σ_b matrix[b][port]`；
  `exception_count = Σ_{b: table[b]≠port} matrix[b][port]`，不触碰任何连接明细。
- **取样只读“桶数 + 样本上限”**：例外只可能出现在“固化出口 ≠ 当前表端口”的
  ≤ 8 个桶格中；每格按接入序用迭代器做多路归并，取满 `limit` 即停，
  读取的记录数 ≤ 8 + limit（实现内附 `sample_reads` 诊断字段自证）。
- **维护量不随连接数增长**：接入/结束只动 `matrix` 一个格计数与 `_index`
  一个格内的一次插入/删除；重置清空；改表只替换桶表引用——不需要为查询
  重建任何 O(N) 结构（例外与否由查询时用当前表对 8×3 个格子判定）。
- **同一时点**：计数与取样都在 `SwitchState._lock` 内完成；接入/结束/改表/
  重置同样持该锁，因此外部变动只能整体排在查询前或后。测试另提供
  `sample_hook`（仅测试用）在“计数后、取样前”仍持锁时插入断点，确定性地
  验证同一临界区。
- **同号重接**：`attach` 在锁内分配单调递增的 `sequence`；结束后同号重接
  得到新序号，按新一次接入排序（格内 `dict` 的插入顺序即接入顺序，删除
  后重插自然排到该格末尾；跨格由归并比较序号）。

### 2. 自测结果（沙箱真实执行）

环境：Linux + Python 3.11.2，无 Docker CLI/守护进程；依赖安装到
`/tmp/pylibs`（在交付目录外）。命令：
`PYTHONPATH=/tmp/pylibs:/workspace python3 -m pytest -q`

```
35 passed, 1 warning in 12.70s
```

新增 `tests/test_exception_query.py`（9 项）覆盖：

1. 端口口径计数 + 样本截断/`limit=0`/端口别名/越界 422；
2. 样本严格按最早接入排序（多例外格子混合）；
3. 同号结束后重接，排序变为“新一次接入”；
4. 无参数查询返回形态与明细与历史一致；
5. `limit` 大于/等于/小于例外数、仅 `port` 时返回全部；
6. 计数不扫连接、取样 `sample_reads ≤ 2×(桶数+返回数)`，连接从 500 增至
   5500 时同 `limit` 读取量不增；
7. 300 连接下多次改表/结束，`_index` 格子数始终 ≤ 8×3、矩阵总和正确
   （结构维护量与连接数无关）；
8. `sample_hook` 确定性验证同一临界区；
9. 真实多线程接入/结束/改表喧嚣下 40 次带参查询，样本均属于计数快照
   （样本 ≤ limit、均为该口例外、`active ≥ exceptions ≥ returned`）。

补充交叉验证：随机 200 轮 × 60 步的接入/结束/改表序列，对 3 个端口 ×
`limit ∈ {None,0,1,2,5,50}` 的每个组合，与“逐条扫全部连接”的暴力实现
（含按 `sequence` 排序）逐项比对，计数、例外数与样本顺序全部一致。

真实 uvicorn（`127.0.0.1:8011`）压测（先接入 N 条、改表成全例外后连续查询
50 次取均值）：

```
N=   100 limit=10: avg 1.65 ms, active=100,   exc=100,   reads=19
N=  2000 limit=10: avg 1.64 ms, active=2000,  exc=2000,  reads=19
N= 20000 limit=10: avg 1.68 ms, active=20000, exc=20000, reads=19
```

即查询耗时与取样读取量不随连接数增长。HTTP 实测（`/docs` 200；无参数
返回 `['count','exceptions']`；`port=9`、`limit=-2` 均 422）；6 线程接入/
结束/改表/重置喧嚣下 400 次查询无不一致。

`python3 -m compileall app tests scripts` 通过。

### 3. 余项 / 限制

1. **仍未实际执行 `docker compose up --build`**（沙箱无 Docker；见第五节
   第 1、2 条），本轮沿用同一条 uvicorn 启动命令做等效验证；建议在有
   Docker 的机器上补跑一次并在 `/docs` 中试查 `GET /exceptions` 的两个参数。
2. 无参数查询为保持历史契约，仍返回全部例外明细（O(例外数)）；需要
   有界读取时请传 `limit`（或 `port` + `limit`）。
3. `sample_reads` 是诊断字段，按实现内部记录的“格子记录读取次数”计，
   不承诺是外部不可观测的精确 I/O 计量。
4. 端口编号仍为 `0/1/2`（与既有接口一致），未新增 `1/2/3` 映射。
