# 并发配额发布协调系统（quota-relay）

一个用 Python 标准库实现的**配额发布协调程序**，配一组可**独立启停**的本地模拟执行服务。
整组名额总量固定；值班可给各服务分配初始配额、提交带版本名的分批发布方案、暂停/继续/回退；
协调进程或任一服务重启后都能从各自的持久化状态接续。

零第三方依赖，只用 `sqlite3 / http.server / threading / urllib`。

---

## 1. 它保证了什么

| 需求 | 实现方式 |
| --- | --- |
| 整组配额总量固定 | 名额以独立 `slot` 行存在协调者库，分配时校验总量，之后只改归属不改总数 |
| 按批发布，前批结清再走下批 | 每条交割带 `batch_index`，`_batch_unblocked` 严格 FIFO 门禁 |
| 工作从接单到完结一直占名额 | 服务本地 `slots.status=busy` 绑定 `jobs`，完结才释放 |
| 出让方只能移交空闲名额 | `surrender_one` 只取 `idle` 名额；忙碌时等待，不影响其它名额接单 |
| 名额一空出就优先交割 | 每轮同步先处理 `claim`（在途认领），再处理接单与新出让 |
| 同一名额同时最多归一个服务 | 名额在协调者库唯一归属；交割时先从出让方删除，再由接收方插入 |
| 整组因交割无归属的名额最多一个 | 全局守卫：存在 `releasing/in_flight` 时不下发下一条出让指令 |
| 断链仍能接单/完结 | 服务只依赖本地 SQLite 即可接单、自动到期完结，协调者仅用于交割对账 |
| 断链后自动结清、不重复记账 | 本地让出/认领与指令状态在同一事务；重连按协调者权威对账，幂等重发 |
| 已让出名额不会被旧归属放回 | 已让出名额 id 受保护，对账时拒绝以旧归属重新加入出让方接单池 |
| 暂停只结清已让出的名额 | 暂停后不再下发新指令；已 `releasing/in_flight` 的名额照常结清 |
| 回退恢复发布前配额 | 按**已实际完成**的交割生成反向批次，规则与正常发布完全一致 |
| 重启接续、暂停保持暂停 | 协调者与服务的全部可变状态都在 SQLite（WAL），内存无权威状态 |

---

## 2. 目录结构

```
quota_relay/
├── quota_relay/
│   ├── coordinator_store.py   # 协调者持久化 + 发布状态机（批次门禁/暂停/回退/在途约束）
│   ├── coordinator.py         # 协调者 HTTP 进程（端口 8100）
│   ├── service_store.py       # 执行服务本地持久化（名额/工作/交割指令）
│   ├── service.py             # 执行服务 HTTP 进程 + 后台同步/到期线程
│   ├── cli.py                 # 值班操作 CLI（配额/发布/暂停/继续/回退/状态）
│   └── httputil.py            # 标准库 JSON HTTP 服务端与客户端
├── scripts/
│   ├── run_demo.py            # 端到端编排：真实子进程 + 四大场景 + 34 项断言
│   └── recovery_check.py      # 离线断点检查：丢失请求/丢失回执/半写崩溃，无套接字
├── tests/
│   └── test_units.py          # 状态机、本地逻辑与断链恢复单元测试（18 个）
├── data/
│   ├── initial_quota.json     # 测试数据：初始配额（总量 12）
│   └── release_plan.json      # 测试数据：带版本名的三批发布方案
├── run.sh                     # 一条命令完成全部本地验证
├── pyproject.toml
└── README.md
```

运行后产生的 SQLite 与日志在 `runtime/`（已被 `.gitignore` 忽略）。

---

## 3. 快速开始

需要 Python 3.10+（开发与验证使用 3.11）。**无需安装任何第三方包**。

### 一条命令跑完整本地验证（80 秒内）

```bash
./run.sh
```

它依次跑：

1. 单元测试（含三类断链恢复语义）；
2. **离线断点检查** `scripts/recovery_check.py`——不起任何套接字、不真的杀进程，直接对真实 SQLite 上的协调者/服务逻辑注入三类断点，秒级完成；
3. 真实子进程端到端演示：1 个协调者 + 3 个服务，覆盖正常分批发布、协调者/服务宕机重启、暂停/继续/回退。

实测整段约 **22–25 秒**，输出每条 `[PASS]/[FAIL]`，结尾打印 `N/N checks passed`。

### 只跑离线断点检查（80 秒内，通常 < 1 秒）

```bash
python3 scripts/recovery_check.py
```

它检查并输出这三类断链断点的结果：

| 断点 | 注入方式 | 期望 |
| --- | --- | --- |
| A 确认请求丢失 | 出让方已本地让出，`/release` 请求没过网络 | 协调者未记账、名额不悬空；重连后**重发同一名额**并结清 |
| B 已入账但回执丢失 | 协调者已记账，`/release` 或 `/claim` 的响应丢失 | 本地指令保持未完成；重连按权威对账自动结清，不重复记账 |
| C 任一端写到一半退出 | 在 8 个写入点（协调者/服务各 4 个）注入退出，再重开数据库 | 事务回滚到崩溃前状态；重启后自动结清、总量不变、最多一个悬空 |

每个场景收尾都断言：已入账不重复记、已让出名额不被旧归属放回接单池、
同一名额至多一端可用、全组至多一个悬空、批次 FIFO、断链期间其它名额照常接单完结。
输出末尾附带一份 JSON，`all_passed` 为 `true` 表示三类全部通过。

---

## 4. 手动启动与操作

### 4.1 启动协调者和三个服务（各自独立进程、独立数据库）

```bash
# 终端 1：协调者
python3 -m quota_relay.coordinator --db runtime/coordinator.db --port 8100

# 终端 2~4：三个执行服务（端口 0 表示自动选端口，这里用固定端口方便演示）
python3 -m quota_relay.service --name svc-a --port 8201 \
        --db runtime/svc-a.db --coordinator http://127.0.0.1:8100
python3 -m quota_relay.service --name svc-b --port 8202 \
        --db runtime/svc-b.db --coordinator http://127.0.0.1:8100
python3 -m quota_relay.service --name svc-c --port 8203 \
        --db runtime/svc-c.db --coordinator http://127.0.0.1:8100
```

每个服务启动后会自动向协调者注册，并每 0.25 秒同步一次。服务可随时单独 `kill` 再重启。

### 4.2 值班操作（CLI）

```bash
# 分配固定总量的初始配额（data/initial_quota.json: svc-a=6 svc-b=4 svc-c=2，共 12）
python3 -m quota_relay.cli quota data/initial_quota.json

# 查看整组状态：实际配额、在线情况、批次进度、在途交割、悬空名额
python3 -m quota_relay.cli status

# 提交带版本名的分批方案
python3 -m quota_relay.cli release data/release_plan.json

python3 -m quota_relay.cli pause     # 暂停：只结清已让出名额
python3 -m quota_relay.cli resume    # 继续
python3 -m quota_relay.cli rollback  # 回退到发布前配额
python3 -m quota_relay.cli events    # 查看事件流
```

### 4.3 给服务派工作 / 查服务本地状态

```bash
# 派一单占用名额的工作（duration 为秒，到期自动完结；也可手动完结）
curl -s -X POST http://127.0.0.1:8201/jobs -d '{"duration":3}' -H 'Content-Type: application/json'

# 服务视角：实际配额、已占用、空闲、可接单量、活动/已完结工作、本地交割指令
curl -s http://127.0.0.1:8201/status

# 手动完结指定工作
curl -s -X POST http://127.0.0.1:8201/jobs/complete \
     -d '{"job_id":"job-xxxx"}' -H 'Content-Type: application/json'
```

### 4.4 发布方案文件格式

```json
{
  "version": "v2026.12",
  "batches": [
    [ {"from": "svc-a", "to": "svc-b", "amount": 2} ],
    [ {"from": "svc-a", "to": "svc-c", "amount": 1},
      {"from": "svc-b", "to": "svc-c", "amount": 1} ],
    [ {"from": "svc-b", "to": "svc-a", "amount": 1} ]
  ]
}
```

- 外层数组是**批次**，严格按序；一批内可有多条 `from→to`。
- `amount` 是名额数，提交时会被展开成 `amount` 条**单名额交割**，
  从而保证任意时刻最多一个名额处于无归属的在途状态。
- 提交即校验：服务必须存在、不能自转、数量为正、累计出让不能超过其基线配额。

---

## 5. 关键设计与恢复语义

### 5.1 名额交割状态机

```
pending ──sync下发──▶ releasing ──出让方删本地名额并ACK──▶ in_flight ──接收方认领──▶ done
                       （名额仍归出让方）      （名额悬空，全局最多一个）     （名额归接收方）
```

- 协调者只在「上一批全部 `done`」且「当前无在途交割」时，才把下一条 `pending` 推进为 `releasing`。
- 出让方只移交 `idle` 名额；若名额都被工作占用，指令保持 `releasing`，工作照常接单，等有名额空闲再交。
- 接收方每轮同步**优先**认领 `in_flight` 名额，确保一空出就优先交割。

### 5.2 断链与重启

- **协调者宕机**：服务的同步线程捕获连接错误后继续本地运转——接单、工作到期完结都只读写服务自己的 SQLite。
  协调者重启后，服务重新注册并对账，未完成的交割从 `releasing/in_flight` 原样继续。
- **服务宕机**：重启后从本地库读出名额、忙碌状态、活动工作与未结清指令；协调者通过 `/sync`
  返回权威名额集合与已结清清单，服务据此对账并收敛本地指令。
- **暂停保持暂停**：`release_state` 持久化在协调者库，重启后仍是 `paused`，不会自动恢复下发。
- **交割确认（`/release`、`/claim`）都是幂等的**：重发返回当前状态；
  若协调者已重置导致 `404`，服务把对应本地指令标记完成并交给名额对账修正归属。

### 5.2.1 三类断点的恢复语义（`recovery_check.py` 验证）

名额交割的每一步都跨「本地库」与「协调者库」两处写入，网络还可能在任一处之后断开。
系统对三类断点都保证自动结清、绝不重复记账：

1. **确认请求丢失**（出让方已在本地删掉名额，`/release` 请求没送到协调者）：
   本地指令停在 `surrendered` 并保留名额 id；下一轮同步重发**同一个** id，
   协调者据此把该名额置为 `in_flight`。绝不会因为重试而再让出第二个名额。
2. **已入账但回执丢失**（协调者在 `slots`/`transfers` 上已记账，回执没回到服务）：
   服务本地指令保持未完成；下一轮同步里协调者的 `settled` 清单或重复的 `in_flight`
   会让它幂等地完成，已入账的名额不会第二次插入。
3. **任一端写到一半退出**：两处写入被包在同一 `BEGIN IMMEDIATE` 事务中
   （`quota_relay/sqliteutil.py`），进程在两条语句之间退出时整段回滚，
   重启后数据库处于崩溃前状态，再由同步线程推进（`faults.inject` 仅用于测试注入）。

配套的固定约束：

- **已让出名额不受旧归属影响**：服务对账时把「已让出但未结清」的名额 id 作为 `protected`，
  即使协调者视角仍把该名额算在出让方名下，也不会重新加回出让方的本地接单池。
- **同一名额始终至多一端可用**：协调者用唯一 `slot_id` 归属；出让方本地删除、接收方本地插入
  都受事务保护，`reconcile` 只增删空闲名额。
- **全组最多一个名额悬空**：协调者 `_has_live_handover` / `release_slot` 的全局守卫，
  半写崩溃后 `floating_slots` 始终 ≤ 1。
- **前一批结清再推进下一批**：`_batch_unblocked` 的 FIFO 门禁在中断恢复后照常生效。
- **断链不影响其它名额**：接单、到期完结只依赖服务本地库，断链期间其它名额照常接单完结。

### 5.3 暂停与回退

- **暂停**：`active → paused`。暂停期间 `pull_directives` 不会把新的 `pending` 推进为 `releasing`；
  已经 `releasing/in_flight` 的名额仍会正常结清，其余移交等 `resume` 后再做。
- **回退**：取所有**已完成**的原始交割，按批次倒序生成反向单名额交割（`is_rollback=1`），
  走与正常发布完全相同的门禁与在途规则；全部反向交割完成后状态变为 `rolled_back`，
  各服务配额恢复到该版本发布前的基线，总量保持不变。

---

## 6. 测试

```bash
# 仅单元测试
python3 -m unittest discover -s tests -v

# 仅离线断点检查（三类断链）
python3 scripts/recovery_check.py

# 单元测试 + 离线断点检查 + 端到端（推荐，一条命令）
./run.sh
```

- `tests/test_units.py`（18 个）：总量固定、方案校验、批次 FIFO、暂停语义、
  在途最多一个、回退恢复基线、协调者重开持久化、服务本地占用/预留/离线接单/重开，
  以及三类断链恢复（旧归属不放回、重试只发同一名额、丢失认领回执可重试、
  半写崩溃整段回滚）。
- `scripts/recovery_check.py`（3 类）：在**真实 SQLite** 上离线注入
  丢失请求 / 丢失回执 / 8 个半写崩溃点，断言自动结清且不重复记账。
- `scripts/run_demo.py`（34 项断言）：在**真实进程 + 独立 SQLite** 上验证完整链路，
  包括协调者与服务的 kill/重启、断链接单完结、暂停跨重启保持、回退配额复原。

所有验证结束后，`runtime/` 下保留各节点的 `.db` 与 `.log`，可用 sqlite3 直接核查。
