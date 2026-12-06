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
| 同批内等待的出让可被绕行 | 前序移交停在 `releasing`（出让方工作未完结）且与本移交**无共享服务**时，协调者放行本移交先结清；共享服务的移交仍按 `seq` 顺序（`_bypass_blockers`） |
| 工作从接单到完结一直占名额 | 服务本地 `slots.status=busy` 绑定 `jobs`，完结才释放 |
| 出让方只能移交空闲名额 | `surrender_one` 只取 `idle` 名额；忙碌时等待，不影响其它名额接单 |
| 名额一空出就优先交割 | 服务为待出让指令预留空闲名额（新单不能用），每轮同步先处理 `claim` 再处理接单与新出让 |
| 同一名额同时最多归一个服务 | 名额在协调者库唯一归属；交割时先从出让方删除，再由接收方插入 |
| 整组因交割无归属的名额最多一个 | 全局守卫：任何时刻最多一条 `in_flight`；多条 `releasing` 可并存，但其名额仍各有归属 |
| 断链仍能接单/完结 | 服务只依赖本地 SQLite 即可接单、自动到期完结，协调者仅用于交割对账 |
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
│   └── run_demo.py            # 端到端编排：真实子进程 + 五大场景 + 逐项断言
├── tests/
│   └── test_units.py          # 状态机与本地逻辑单元测试（15 个）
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

它先跑单元测试，再用真实子进程启动 1 个协调者 + 3 个服务（绕行场景再加入第 4 个服务 svc-d），依次演示：

1. **正常分批发布**（严格批次 FIFO，名额随工作结束而交割）；
2. **协调者发布中途宕机**：服务继续凭本地库接单、完结，重启后发布接续；
3. **执行服务宕机重启**：本地名额、工作占用、交割指令按持久化恢复；
4. **同批绕行**：一笔出让因工作未完结等待时，无共享服务且有空闲名额的移交先结清，
   共享服务的移交与下一批仍按序等待；期间协调者与等待的出让方各自重启一次，状态接续、
   已结清的移交不重复出让；
5. **暂停 / 继续 / 回退**：暂停只结清已让出名额，回退把配额恢复到发布前。

实测整段约 **35 秒**，输出每条 `[PASS]/[FAIL]`，结尾打印 `N/N checks passed`。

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

- 协调者只在「上一批全部 `done`」且「当前无悬空名额（`in_flight`）」时，才把下一条
  `pending` 推进为 `releasing`。
- **同批绕行**：若同批前序移交停在 `releasing`（出让方的名额都被未完结的工作占用），
  且某条后续移交与它**既不共享出让方也不共享接收方**，协调者会放行该移交先结清；
  共享服务的移交、以及下一批的移交，仍严格按方案顺序等待。
- 出让方只移交 `idle` 名额；若名额都被工作占用，指令保持 `releasing`，工作照常接单，
  等有名额空闲再交。服务会为每条待出让指令预留一个空闲名额，新接的工作不会抢走它。
- 接收方每轮同步**优先**认领 `in_flight` 名额，确保一空出就优先交割。
- 多条 `releasing` 可以并存（它们的名额仍各有归属），但 `in_flight` 任何时刻最多一条：
  出让确认在协调者库内串行，冲突的出让会收到 409 并在下一轮同步重试。

### 5.2 断链与重启

- **协调者宕机**：服务的同步线程捕获连接错误后继续本地运转——接单、工作到期完结都只读写服务自己的 SQLite。
  协调者重启后，服务重新注册并对账，未完成的交割从 `releasing/in_flight` 原样继续。
- **服务宕机**：重启后从本地库读出名额、忙碌状态、活动工作与未结清指令；协调者通过 `/sync`
  返回权威名额集合与已结清清单，服务据此对账并收敛本地指令。
- **暂停保持暂停**：`release_state` 持久化在协调者库，重启后仍是 `paused`，不会自动恢复下发。
- 交割确认（`/release`、`/claim`）都是**幂等**的：重发返回当前状态；
  若协调者已重置导致 `404`，服务把对应本地指令标记完成并交给名额对账修正归属。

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

# 单元测试 + 端到端（推荐，一条命令）
./run.sh
```

- `tests/test_units.py`（15 个）：总量固定、方案校验、批次 FIFO、同批绕行与共享服务顺序、
  悬空名额最多一个（含并行 `releasing`）、暂停语义、回退恢复基线、协调者重开持久化、
  已结清不重复出让、服务本地占用/预留/离线接单/重开、已让出名额不被对账复活。
- `scripts/run_demo.py`（53 项断言）：在**真实进程 + 独立 SQLite** 上验证完整链路，
  包括协调者与服务的 kill/重启、断链接单完结、同批绕行与顺序、暂停跨重启保持、回退配额复原。

所有验证结束后，`runtime/` 下保留各节点的 `.db` 与 `.log`，可用 sqlite3 直接核查。
