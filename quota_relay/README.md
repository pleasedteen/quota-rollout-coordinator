# 并发配额发布协调系统（quota-relay）

一个用 Python 标准库实现的**配额发布协调程序**，配一组可**独立启停**的本地模拟执行服务。
整组名额总量固定；值班可给各服务分配初始配额、提交带版本名的分批发布方案、暂停/继续/回退，
也可以在发布**中途提交同总量的新目标**（在线重配改目标），系统丢弃未让出的旧计划、
先结清已在途的交割，再从实际分配向最后一次目标收敛；协调进程或任一服务重启后都能从
各自的持久化状态接续。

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
| 暂停只结清已让出的名额 | 暂停后不再下发新指令；已 `releasing/in_flight` 的名额照常结清 |
| 回退恢复发布前配额 | 按**已实际完成**的交割生成反向批次，规则与正常发布完全一致 |
| 中途改目标不卡在上一次目标 | 发布中用 `quota 新目标.json`（总量必须相同）触发重算：已 `in_flight`（已让出、悬空）的交割带原 ID 原样先结清；`releasing/pending`（尚未让出）旧行归档丢弃，按「实际归属＋在途将到账」投影重算单名额交割 |
| 按目标接单、达到目标即停接 | `/sync` 下发每服务 `target_quota`；服务可接单量 = `min(空闲名额−出让预留, max(0, 目标−忙碌))`；上调端只能用已到账的名额，下调端不会被新工作顶在超额位置 |
| 重启后向最后一次目标收敛 | 目标向量与重算后的计划都在协调者 SQLite；协调者/服务重启后未完成交割原样继续，重算基线永远是 `slots` 表的实际分配 |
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
│   ├── cli.py                 # 值班操作 CLI（配额/改目标/发布/暂停/继续/回退/状态）
│   └── httputil.py            # 标准库 JSON HTTP 服务端与客户端
├── scripts/
│   └── run_demo.py            # 端到端编排：真实子进程 + 七大场景 + 74 项断言
├── tests/
│   └── test_units.py          # 状态机与本地逻辑单元测试（19 个）
├── data/
│   ├── initial_quota.json     # 测试数据：初始配额（总量 12）
│   ├── release_plan.json      # 测试数据：带版本名的三批发布方案
│   └── retarget_target.json   # 测试数据：中途改目标的同总量新目标（a=3 b=5 c=4）
├── run.sh                     # 一条命令完成全部本地验证（实测约 28–30 秒）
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

它先跑单元测试，再用真实子进程启动 1 个协调者 + 3 个服务，依次演示：

1. **正常分批发布**（严格 FIFO，名额随工作结束而交割）；
2. **协调者发布中途宕机**：服务继续凭本地库接单、完结，重启后发布接续；
3. **执行服务宕机重启**：本地名额、工作占用、交割指令按持久化恢复；
4. **暂停 / 继续 / 回退**：暂停只结清已让出名额，回退把配额恢复到发布前；
5. **中途改目标（retarget）**：旧发布在途时用 `quota data/retarget_target.json`
   提交同总量新目标 `{a:3,b:5,c:4}`——已悬空的 `in_flight` 名额带原 ID 先结清，
   未让出的旧 `pending` 重算为 `a→c`、`b→c`；期间依次重启协调者与接收方 svc-b
   （含一条跨重启存活的长工作），最终收敛到新目标，并验证服务按目标接单、
   到顶后第 4 单返回 429。

实测整段约 **28–30 秒**（单元测试约 0.6 秒 + 端到端约 27 秒），在 80 秒预算内；
结尾打印 `N/N checks passed`（当前 19 个单元测试 + 74 项端到端断言）。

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

# 发布中途改目标：沿用 quota 提交「同总量」的新目标文件（也可用 retarget 子命令）
python3 -m quota_relay.cli quota data/retarget_target.json
python3 -m quota_relay.cli retarget data/retarget_target.json

python3 -m quota_relay.cli pause     # 暂停：只结清已让出名额
python3 -m quota_relay.cli resume    # 继续
python3 -m quota_relay.cli rollback  # 回退到发布前配额
python3 -m quota_relay.cli events    # 查看事件流（含 retarget_submit）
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

### 4.5 中途改目标（retarget）文件格式

`quota` 命令在「没有活动发布」时就是初始配额分配；在 `active/paused` 发布期间
收到同样的 `assignment` 则自动转为**改目标**：

```json
{
  "version": "v2026.12-retarget",
  "assignment": { "svc-a": 3, "svc-b": 5, "svc-c": 4 }
}
```

- `assignment` 必须覆盖已知服务（缺省按 0），且**总量必须等于已固定的整组总量**
  （本例仍是 12）；总量不一致会返回 409 且原计划不变。
- `version` 可选，只用于事件与状态展示（`status.release.version`）。
- 返回体含 `retargeted/preserved/cancelled/replanned/target`，例如
  `{"preserved": 1, "cancelled": 0, "replanned": 2}`。
- 改目标不产生新的批次方案文件：系统按当前实际归属自动算出残差，展开成单名额交割。
  发布已 `completed` 后再 `release` 新方案也会以当前实际分配为基线，并把上一纪元
  归档到 `transfer_archive`。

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
- 交割确认（`/release`、`/claim`）都是**幂等**的：重发返回当前状态；
  若协调者已重置导致 `404`，服务把对应本地指令标记完成并交给名额对账修正归属。

### 5.3 暂停与回退

- **暂停**：`active → paused`。暂停期间 `pull_directives` 不会把新的 `pending` 推进为 `releasing`；
  已经 `releasing/in_flight` 的名额仍会正常结清，其余移交等 `resume` 后再做。
- **回退**：取所有**已完成**的原始交割，按批次倒序生成反向单名额交割（`is_rollback=1`），
  走与正常发布完全相同的门禁与在途规则；全部反向交割完成后状态变为 `rolled_back`，
  各服务配额恢复到该版本发布前的基线，总量保持不变。

### 5.4 中途改目标（retarget）

在线重配允许在发布未完成时用 `quota <新目标.json>` 把「最后一次目标」换成新向量，
系统不会卡在旧目标上。提交瞬间在协调者锁内完成：

1. **校验**：服务已知、数量非负整数、新向量总量 == 固定总量；回退进行中拒绝改目标；
   `paused` 状态下允许改目标但保持 `paused`（已在途名额仍会结清，新指令等 `resume`）。
2. **分类现有在途**（全局不变量保证至多一条 live）：
   - `in_flight`（出让方已删本地名额、协调者已删 `slots` 行、名额悬空）——**已让出**：
     整行以**相同 `transfer_id/slot_id`** 带入新计划的 batch 0，接收方重启或下轮同步后
     照常 claim 结清，不做任何回滚；
   - `releasing`（指令已下发但出让方尚未 ACK，名额仍归出让方，常见于名额被在跑工作占用）
     与所有 `pending`——**尚未让出**：旧行整体归档进 `transfer_archive` 后丢弃；
     服务端残留的本地指令在随后的 `/release` ACK 收到 `404` 时按既有逻辑退休，
     名额对账会把仍归协调者所有的名额补回本地。
3. **重算基线**：`projected = slots 表实际归属 + 保留的 in_flight 将交付给接收方的名额`；
   对 `projected → 新目标` 的差额按服务排序贪心配对，展开成**单名额** `pending` 交割
   （有保留行时放在 batch 1，否则 batch 0），继续受严格 FIFO 门禁与
   「全局至多一个 live/悬空」守卫约束。
4. **只交割空闲名额**： donor 的 `surrender_one` 仍只取 `idle` 名额；被在跑工作占用的
   名额随工作完结自动变 idle 后才交割，工作本身不受改目标影响。
5. **目标驱动接单**：`/sync` 响应携带完整 `targets` 向量，服务把本服务目标持久化到
   本地 meta（断链时仍生效）；`available_for_jobs = min(空闲 − 出让预留, 目标 − 忙碌)`，
   所以达到目标即停接，而上调服务在接收的名额真正落库前只能使用已有名额。
6. **重启收敛**：新目标向量与新计划都在协调者 SQLite；协调者重启后 `pull_directives`
   原样继续；执行端重启后从本地库恢复名额/工作/指令并重新注册对账；任何重算的基线
   都是 `slots` 表的实际分配，而不是最初方案的纸面基线。

---

## 6. 测试

```bash
# 仅单元测试
python3 -m unittest discover -s tests -v

# 单元测试 + 端到端（推荐，一条命令）
./run.sh
```

- `tests/test_units.py`（19 个）：总量固定、方案校验、批次 FIFO、暂停语义、
  在途最多一个、回退恢复基线、协调者重开持久化、完成后以实际分配再发布，
  以及改目标保留在途/重算未让出/同总量校验/暂停中改目标/重开收敛、
  服务本地占用/预留/离线接单/重开、目标接单上限与上调端等名额到账。
- `scripts/run_demo.py`（74 项断言）：在**真实进程 + 独立 SQLite** 上验证完整链路，
  包括协调者与服务的 kill/重启、断链接单完结、暂停跨重启保持、回退配额复原，
  以及第 7 幕「中途改目标」：在途悬空名额保留先结清、旧 pending 重算、
  协调者重启 + 接收方服务重启（含跨重启存活工作）后向最后目标收敛、
  忙碌名额阻塞交割、目标到顶后接单返回 429。

所有验证结束后，`runtime/` 下保留各节点的 `.db` 与 `.log`，可用 sqlite3 直接核查。
