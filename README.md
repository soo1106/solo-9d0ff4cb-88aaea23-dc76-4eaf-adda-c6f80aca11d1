# UPS 停电停机演练（FastAPI + Docker Compose）

机房停电应急演练系统：值班员趁 UPS 还有电，按规程停掉**两台日志主机（h1/h2）**和**共用存储（storage）**。
本项目用 FastAPI 把整套流程做成可通过 API 试跑、可自动自测的演练环境，日志真实写入一个共享卷目录（Compose 命名卷）。
**多场演练可以同时运行并共用同一个卷**：卷上同时真正落盘的日志被限制为两笔，由统一的空位调度器按优先级放行。

- 技术栈：FastAPI + Pydantic v2 + asyncio 状态机 + 原生 JS 看板；无外部服务依赖、无数据库。
- 交付形态：`docker compose up --build` 一键启动；也可本地 uvicorn 直跑。
- 自测：`pytest` 9 个用例全绿；`scripts/api_drill.py all` 对真实 HTTP 服务跑通 4 个场景（含多场共用卷）全部 PASS。

---

## 1. 业务规则与实现映射

| 需求（题目） | 实现位置 | 行为 |
| --- | --- | --- |
| 向两台主机提交日志 | `POST /api/drills/{id}/hosts/{h1\|h2}/logs` | 仅 `ready`（断电前）受理，返回 202 与记录序号 |
| 设置落盘延迟、关机回执延迟、主机失联、UPS 剩余供电时间 | `POST /api/drills` / `PUT .../config` 的 `DrillConfigIn` | 全局参数 + `hosts.h1/h2` 单机覆盖；单位秒、支持小数 |
| 断电后主机拒收新日志 | `engine.DrillManager.submit_log` + 路由 | 阶段非 `ready` 一律 `409 LOG_REJECTED_POWER_LOST`（终态后重复断电/改参同样 409） |
| 各自等已受理日志写入共享卷再关机 | `engine._host_sequence` | 断电后每台主机先按受理顺序逐条 `sleep(flush_delay)` → 追加 JSONL + `fsync`；全部落盘后才发关机指令 |
| 一台失联，另一台照常收尾 | `HostState.unreachable` 分支 | 失联主机窗口内无回执；另一台协程独立并行，正常落盘、回执、`confirmed` |
| 两台主机都确认后才能下发存储停机指令 | `_orchestrate` + `all_hosts_confirmed_event` 闸门 | 编排器等待双确认事件后才调用 `_command_storage`；失联场景下该事件永不置位，存储指令永不发出 |
| 供电耗尽时存储仍未确认 → 失败并列出未确认设备 | `_ups_watchdog` → `_finalize_failure` | UPS 时限到点终判 `failed`，`unconfirmed_devices` 列出所有未确认设备（含状态、原因与该主机的等位/在写笔数） |
| **多场演练共用一个卷；同时落盘日志限制为两笔** | `scheduler.VolumeSlotScheduler` + `DrillManager._persist_with_slot` | 全进程共享一个容量 2 的空位调度器；真正确认 `active_count ≤ 2`，`max_active_observed` 可核对 |
| **每笔日志从原设定的落盘延迟开始占位，写入成功或失败才腾位** | `SlotRequest.granted_mono/released_mono`；`_persist_with_slot` 中 `release` 只在异常或成功后调用 | 空位持有期 `held_seconds` 覆盖“模拟落盘延迟 + 真实追加 + fsync” |
| **UPS 耗尽也不能提前腾位** | 看门狗只置终判标志，不取消写入协程；`release` 是唯一释放点 | 手动实测：UPS 在 t+1.0s 耗尽，日志在 t+3.0s 写完才释放，期间 `active=2`、主机 `writing_log` |
| **排队时间计入 UPS 时限** | 排队期间 `deadline_mono` 照常流逝；获准时记录 `ups_remaining_seconds_at_grant` | 短窗口演练排队后获准时 UPS 仅剩 0.04s，随后在耗尽后仍写完 |
| **空位先给仍有供电且最早耗尽的排队演练（EDF）** | `VolumeSlotScheduler._sort_key`：(是否仍有供电, UPS 截止时刻, 入队时刻, 序号) | 后排队但截止更早的短窗口演练先拿到空位，可经事件流核对 |
| **只剩超时演练在排队时，有空位仍保持至少一笔超时日志在写** | `acquire` 中 `granted_while_expired` 上限 1 | 超时演练排到超时后仍能获位并写完；同时最多 1 笔超时日志占位，另一空位留空 |
| **各主机仍按序写全日志再关机** | `_host_sequence` 按 `host.logs` 顺序逐条 `_persist_with_slot`，全部结束才 `shutdown_command` | 每笔等待/获位/落盘都有事件；日志失败会记录 `log_persist_failed` 并继续处理后续日志 |
| **值班员可在状态 API 看主机在等位还是在写** | `HostState.phase = waiting_slot / writing_log`；`GET /api/volume/slots`；`GET /api/drills` 摘要的 `slot_waiting_count/slot_writing_count`；每笔日志的 `slot.state/waited_seconds/held_seconds` | 看板“共享卷落盘空位”卡片实时显示两个空位占用者、排队优先级、UPS 剩余与是否已超时 |
| 此后不再下发停机指令；迟到回执不改判 | `Drill.terminal` 守卫 + `_ingest_*_ack` | 终判后所有回执进入 `late_receipts` 与 `late_ack_ignored` 事件，不回改阶段/设备状态/结论 |
| 可查共享卷上实际落盘的日志 | `GET /api/drills/{id}/volume/logs`、`GET /api/volume/files` | 直接从磁盘 JSONL 回读（非内存），另可用 `docker compose exec` 查看卷文件 |
| Docker Compose 启动、从 API 试跑 | `Dockerfile`、`docker-compose.yml`、`scripts/api_drill.py`、看板 `/` | 命名卷 `shared-logs → /data/shared`；内置 4 个一键场景（含多场空位竞争） |

### 共享卷空位调度（多场演练）

```
        排队（priority_queue）                          在写（最多 capacity=2）
  ┌─────────────────────────────────┐         ┌─────────────────────────────┐
  │ 1. 仍有供电的演练优先            │  获准   │ 占位从“开始模拟落盘延迟”起  │
  │ 2. UPS 截止最早优先（EDF）       │ ──────▶ │ 真实追加 JSONL + fsync 成功 │
  │ 3. 入队先后 + 内部序号稳定排序   │         │ 或失败/取消 → 才释放空位    │
  │ 仅剩超时演练时：其中至多 1 笔    │         │ UPS 耗尽、演练终判都不释放  │
  │ 可获位（另一空位留给有电演练）   │         └─────────────────────────────┘
  └─────────────────────────────────┘
```

关键语义：

- **占位起点**：拿到空位（开始模拟原设定 `flush_delay_seconds`）即占用，而不是写入完成后才占。
- **唯一释放点**：真实 `append_record` 成功、抛异常、或应用关闭时协程被取消。UPS 看门狗只做终判，**从不取消或提前释放**写入。
- **排队计入时限**：排队期间 UPS 倒计时正常流逝；日志仍会按各场自己的截止时刻计算是否“已超时”。
- **超时演练兜底**：为满足“有空位时至少保持一笔超时日志在写”，超时日志仍会获准；但同一时刻最多 1 笔超时日志占位，避免超时日志把两个空位都锁死，另一个空位始终可让给之后到达的有电演练。
- **容量可配**：环境变量 `VOLUME_SLOT_CAPACITY`（Compose 中显式设为 `2`；默认也是 2）。

### 状态机

```
            POST /drills(配置)        POST .../power-outage
  (无) ───────────────────────▶ ready ───────────────────────▶ outage
                                  │                                │
                                  │ 提交日志(202)                  ├─ 双主机+存储在 UPS 时限内确认 ─▶ succeeded
                                  │ 改参数(PUT)                    │
                                  │                                └─ UPS 看门狗到点 ────────────▶ failed
                                  ▼
                          断电后提交日志 → 409
```

`outage` 内部并行跑两条主机收尾协程；编排器在**双主机确认**后启动存储协程；一个 UPS 看门狗协程在 `ups_remaining_seconds` 后无条件终判失败。
所有后台协程都在同一 asyncio 事件循环内，状态迁移在同步段完成；跨演练的落盘并发由 `VolumeSlotScheduler` 的 `asyncio.Condition` 串行裁决。
主机在收尾期间会依次经历 `draining → waiting_slot（等空位）/ writing_log（已占位在写）→ shutting_down → confirmed`。

### 时序模型（便于设置参数）

- 每条已受理日志的落盘耗时 = `flush_delay_seconds`（单机可用 `hosts.<id>.flush_delay_seconds` 覆盖），同主机日志按序串行写。
- **跨演练公平性**：每条日志先排队拿空位，再按落盘延迟写入；排队时间 + 落盘时间都算在 UPS 时限内。
- 主机从下发关机指令到确认 = `ack_delay_seconds`（失联主机在窗口内不回执）。
- 存储从指令到确认 = `storage_ack_delay_seconds`。
- UPS 倒计时从**触发断电时刻**开始，预算 = `ups_remaining_seconds`；API 实时返回 `ups.remaining_seconds`。
- 失联主机在终判后 `late_ack_delay_seconds` 会产生一条模拟迟到回执，用于端到端验证“不改判”；慢到越过时限的可达主机回执也会被同一守卫登记为迟到。

---

## 2. 目录结构

```
/workspace
├── app/
│   ├── main.py        # FastAPI 工厂、路由、CORS、一键场景预设、看板入口
│   ├── schemas.py     # Pydantic 配置/日志模型与参数校验
│   ├── engine.py      # 演练状态机、asyncio 编排、UPS 看门狗、空位落盘、迟到回执守卫
│   ├── scheduler.py   # 共享卷落盘空位调度器（容量/EDF/超时兜底/排队计入时限）
│   └── volume.py      # 共享卷 JSONL 追加(fsync)/磁盘回读/文件清单
├── static/
│   └── index.html     # 零依赖单页演练看板（参数表单、主机卡片、空位面板、时间线、卷内容）
├── scripts/
│   ├── api_drill.py       # 纯标准库 API 试跑驱动（normal/lost-contact/storage-timeout/slot-contention/all）
│   └── run_api_drill.sh   # 包装脚本
├── tests/
│   ├── conftest.py    # 每测试独立 tmp 共享卷 + ASGI client
│   └── test_drill.py  # 9 个用例（正常/失联超时/存储超时/拒收/校验/场景/看板/多场空位竞争/超时不腾位）
├── Dockerfile
├── docker-compose.yml
├── .dockerignore
├── requirements.txt          # 运行依赖
├── requirements-dev.txt      # 测试依赖
├── pytest.ini
└── README.md
```

---

## 3. 用 Docker Compose 启动（推荐交付路径）

```bash
cd /workspace
docker compose up --build
```

启动后：

- 演练看板：<http://localhost:8000/>（可在页面上设参数、提交日志、触发断电、看时间线与卷落盘）
- Swagger 文档：<http://localhost:8000/docs>
- 健康检查：`curl http://localhost:8000/healthz`

Compose 会创建命名卷 `ups-shutdown-drill_shared-logs` 并挂载到容器 `/data/shared`，
引擎把日志写到 `/data/shared/drills/<drill_id>/h1.jsonl` 与 `h2.jsonl`。

从宿主机核对共享卷真实文件：

```bash
# 经容器查看
docker compose exec api ls -R /data/shared
docker compose exec api sh -c 'cat /data/shared/drills/<drill_id>/h1.jsonl'

# 或用临时容器直接挂同一个命名卷
docker run --rm -v ups-shutdown-drill_shared-logs:/v alpine ls -R /v
```

一键 API 试跑（在宿主机，需 Python 3，仅用标准库）：

```bash
python3 scripts/api_drill.py all
# 也可单独跑：normal | lost-contact | storage-timeout | slot-contention
python3 scripts/api_drill.py slot-contention --base http://localhost:8000
```

**多场共用卷演示**（一条命令启动 4 场相互竞争的演练）：

```bash
curl -sS -X POST http://localhost:8000/api/scenarios/slot-contention/run | jq .
# 观察两个空位、排队顺序与“在写/等位”状态：
watch -n 0.2 "curl -sS http://localhost:8000/api/volume/slots | jq -c '{active:[.active[].host_id], pending:[.pending[]|{pos:.queue_position,alive,wait:.wait_seconds}]}'"
# 逐场查看事件（含 volume_slot_queued/waiting/granted、log_persisted 的占位时长）：
curl -sS http://localhost:8000/api/drills/<id> | jq '.events[] | select(.type|startswith("volume_slot") or .=="log_persisted")'
```

停止：`docker compose down`（加 `-v` 会删除共享卷）。

---

## 4. 本地无 Docker 直跑（开发/自测方式）

```bash
cd /workspace
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt          # 自测再装：pip install -r requirements-dev.txt

SHARED_VOLUME_DIR=./data/shared \
  uvicorn app.main:app --host 0.0.0.0 --port 8000
```

另开终端：

```bash
python3 scripts/api_drill.py all
python3 -m pytest tests/ -v
```

> 本仓库的实测是在一个**没有 Docker 守护进程、系统 Python 无 pip** 的沙箱中完成的：
> 用 `python3 -m venv --without-pip` + get-pip 引导出 `/tmp/drill-venv`，安装依赖后以
> 与 Dockerfile `CMD` 等价的 `uvicorn app.main:app --host 127.0.0.1 --port 8000` 实跑。
> Compose/YAML 与构建上下文已做静态校验；`docker compose up --build` 本身需在有 Docker 的环境执行（见“余项”）。

---

## 5. API 手册（摘要）

基址 `http://localhost:8000`，所有请求/响应均为 JSON；错误体统一为
`{"error": {"code": "...", "message": "..."}}`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 |
| POST | `/api/drills` | 创建演练，body 为完整配置（可空 `{}` 用默认值）；可同时存在多场演练 |
| GET | `/api/drills` | 演练列表摘要（含 `slot_waiting_count` / `slot_writing_count`） |
| GET | `/api/drills/{id}` | 完整状态：阶段、UPS 剩余、两台主机/存储状态、**`volume_slots` 空位视图**、全部事件、未确认设备、迟到回执 |
| PUT | `/api/drills/{id}/config` | 断电前修改参数（断电后 409 `CONFIG_LOCKED`） |
| POST | `/api/drills/{id}/hosts/{h1\|h2}/logs` | 提交日志 `{"message":"...","level":"INFO"}`，仅 ready 受理 |
| POST | `/api/drills/{id}/power-outage` | 触发断电并启动编排（重复触发 409） |
| GET | `/api/drills/{id}/volume/logs` | **从共享卷磁盘回读**该演练的 JSONL 日志 |
| GET | `/api/volume/slots` | **共享卷落盘空位实时视图**：容量、在写、排队顺序、每项的 UPS 剩余与是否已超时 |
| GET | `/api/volume/files` | 共享卷全部文件清单（路径/大小/mtime） |
| GET | `/api/scenarios` | 内置场景与预设参数 |
| POST | `/api/scenarios/{normal\|lost-contact\|storage-timeout\|slot-contention}/run` | 一键创建+提交+断电；`slot-contention` 返回一场包含 4 场演练的竞争演示 |

状态 API 中判断“主机在等位还是在写”：

- `hosts.h1.phase`：`waiting_slot` = 在排队等共享卷空位；`writing_log` = 已拿到空位正在写；
- `hosts.h1.logs[i].slot.state`：`queued` / `writing` / `persisted` / `failed`，并带 `waited_seconds` 与 `held_seconds`；
- `volume_slots.active[]`：当前占位的两笔（含 `alive`、`ups_remaining_seconds`、`granted_while_expired`）；
- `volume_slots.pending[]`：排队顺序（`queue_position`，另有 `alive` 与排队已耗时间）。

### curl 走查示例（失联超时）

```bash
B=http://localhost:8000
DID=$(curl -sS -X POST $B/api/drills -H 'Content-Type: application/json' -d '{
  "flush_delay_seconds": 0.25,
  "shutdown_ack_delay_seconds": 0.6,
  "storage_ack_delay_seconds": 0.6,
  "ups_remaining_seconds": 4.0,
  "late_ack_delay_seconds": 1.0,
  "hosts": {"h2": {"unreachable": true}}
}' | jq -r .id)

curl -sS -X POST $B/api/drills/$DID/hosts/h1/logs -H 'Content-Type: application/json' \
  -d '{"message":"h1 收尾日志","level":"INFO"}'
curl -sS -X POST $B/api/drills/$DID/hosts/h2/logs -H 'Content-Type: application/json' \
  -d '{"message":"h2 失联前受理日志","level":"WARN"}'

curl -sS -X POST $B/api/drills/$DID/power-outage
watch -n 0.3 "curl -sS $B/api/drills/$DID | jq -c '{phase, ups:.ups.remaining_seconds, unconfirmed:[.unconfirmed_devices[].device_id], late:[.late_receipts[].device_id]}'"

curl -sS $B/api/drills/$DID/volume/logs | jq .
```

预期：约 4s 后 `phase=failed`、`unconfirmed=["h2","storage"]`、`storage.phase=idle`（指令未下发）；
约 5s 出现 1 条 h2 迟到回执，`phase` 仍为 `failed`。

---

## 6. 自测与实测结果（本次交付前实际执行）

### 6.1 自动化测试：`pytest tests/ -v`

```
9 passed in ~15s
```

| 用例 | 覆盖的规则 |
| --- | --- |
| `test_normal_shutdown_success_and_volume_persistence` | 正常停机全链路成功；事件顺序满足“双确认→存储指令→成功”；3 条日志在卷上 JSONL 真实存在且顺序一致；磁盘文件断言 |
| `test_lost_contact_timeout_lists_h2_and_storage_and_late_ack_ignored` | h2 失联、h1 照常确认；存储指令事件不存在且 `storage=idle`；失败清单恰为 `{h2,storage}`；卷上两台日志都在；终判后 h2 迟到回执被登记且不改判；终态后断电/日志均 409 |
| `test_storage_timeout_only_storage_unconfirmed` | 双主机确认、存储指令已发但回执慢于 UPS；失败清单仅 `{storage}`；存储迟到回执不改判 |
| `test_logs_rejected_immediately_after_outage` | 断电瞬间提交即 409 `LOG_REJECTED_POWER_LOST` |
| `test_config_validation_and_unknown_host` | UPS≤0 / 未知主机覆盖 → 422；未知演练/主机 → 404；断电后改参 → 409 |
| `test_scenario_endpoints_and_health` | `/healthz`、场景列表、`/api/scenarios/normal/run` 一键成功、未知场景 404 |
| `test_dashboard_served` | `/` 返回看板 HTML |
| `test_slot_capacity_never_exceeded_under_contention` | 3 场演练同时争抢：`active_count ≤ 2` 全程成立、峰值恰好用满 2 位；每场 3 条日志全部落到自己的卷文件；`/api/volume/slots` 容量=2 |
| `test_short_window_gets_slot_by_edf_and_keeps_slot_through_outage` | 长窗口先占满两位，短窗口后排队却凭 EDF 获位；获准时 UPS 剩余 <0.2s（排队计入时限）；UPS 耗尽后日志仍落盘 2/2（不提前腾位）；`held_seconds ≥ flush_delay`；长窗口不受影响仍成功 |
| `test_queued_while_expired_still_gets_slot_and_keeps_one_writing` | 超时演练排到超时后仍获位并写完 2/2；同时最多 1 笔“超时获准”日志占位（另一空位留空）；另一场长窗口演练仍成功 |

测试使用 `httpx.ASGITransport` 直接驱动 FastAPI，每个用例注入 `tmp_path` 下的独立 `VolumeStore`，
后台 asyncio 协程在同一事件循环真实运行（亚秒级时序），不是 mock 时序。

### 6.2 对真实 uvicorn 服务的 API 试跑：`python3 scripts/api_drill.py all`

四个场景全部 `✅ PASS`（脚本对终态、未确认设备集合、各设备阶段、409 拒收、卷记录数、迟到回执、空位容量/超时占位逐项断言）。实测关键时间线：

**normal（配置 flush 0.3s/条、主机回执 0.7s、存储回执 0.7s、UPS 12s，每主机 2 条日志）**

```
t+0.00  power_outage（UPS 剩余 12s）
t+0.25/0.51/0.61  4 条日志逐条 log_persisted → drills/drill-c2b94a0af209/{h1,h2}.jsonl
t+0.61  两台主机下发关机指令
t+1.31  h1、h2 host_confirmed
t+1.31  storage_shutdown_command（闸门满足）
t+2.01  storage_confirmed → drill_succeeded（判胜时 UPS 尚余 9.99s）
断电后补提日志 → HTTP 409 LOG_REJECTED_POWER_LOST
共享卷回读 records=4/4，文件大小与内容正确
```

**lost-contact（h2 unreachable，UPS 4s，late 1.0s）**

```
t+0.51  h1/h2 各自 2 条日志全部落盘；h2 下发指令后 host_unreachable
t+1.10  h1 host_confirmed（另一台照常收尾）
t+4.00  drill_failed：2 台未确认 = 日志主机 h2、共享存储；storage.phase=idle（指令从未下发）
HTTP 409 拒收验证通过
t+5.00  late_ack_ignored：h2 模拟迟到回执登记，verdict_at_receipt=failed，结论不变
共享卷 records=4/4（含失联主机 h2 的日志）
```

**storage-timeout（主机快速，storage ack 2.5s，UPS 1.0s）**

```
t+0.23  h1/h2 confirmed → storage_shutdown_command（storage=commanded）
t+1.00  drill_failed：1 台未确认 = 共享存储
t+2.73  storage 迟到回执被登记，phase 仍 failed
```

**slot-contention（4 场演练共用卷，容量 2；实测一次运行，脚本原样输出）**

```
[2/5] 已启动 4 场演练（共用同一共享卷）:
      drill-91e4451f9332  long-a（长窗口，先占满 2 位）        UPS=8.0s flush=1.0s logs=4
      drill-ff5bf486d701  long-b（长窗口，较早在排队）        UPS=8.0s flush=1.0s logs=4
      drill-8c623c5e4931  short（短窗口，后排队但 EDF 先获空位）UPS=1.0s flush=1.2s logs=2
      drill-9c2e3807f2e4  expired（更短窗口，排到超时后才获空位）UPS=0.8s flush=0.9s logs=2
[3/5] 空位采样 65 次：在写峰值 2/2，超时日志同时占位峰值 1（要求 ≤ 1），观察到超时日志占用空位 True
[4/5] 各场终态与排队/落盘情况:
      long-a   phase=succeeded 落盘 4/4 条  累计排队 2.41s  获准时 UPS 剩余(min)=5.789
      long-b   phase=succeeded 落盘 4/4 条  累计排队 6.52s  获准时 UPS 剩余(min)=3.700
      short    phase=failed    落盘 2/2 条  累计排队 1.91s  获准时 UPS 剩余(min)=0.044
      expired  phase=failed    落盘 2/2 条  累计排队 11.51s 获准时 UPS 剩余(min)=0.000
      短窗口: 排队 0.95s 后获位，获位时 UPS 剩余 0.04s，供电耗尽后仍落盘 2 条 -> OK
      超时场: 排到超时后仍获位并写完 2/2 条，同时占位≤1 -> OK
[5/5] 共享卷回读：32 个文件；每个演练记录数核对 -> OK
      容量限制: 同时在写峰值 2/2 -> OK；排队时间计入 UPS 时限（短窗口获位时已近耗尽）-> OK
场景 slot-contention: ✅ PASS
```

关键观察：

- 短窗口 `short`（UPS 1.0s）比 `long-b` 后排队，但因 UPS 截止更早，**先**获准空位（EDF）；排队 0.95s 后才拿到，UPS 只剩 0.04s——**排队时间计入时限**。
- 它在 t+1.0s 被判 `failed`，但占位到 t+2.16s 日志真实写完才释放（`held_seconds=1.20`）——**UPS 耗尽不提前腾位**。
- `expired`（UPS 0.8s）在 t+0.8s 就失败，直到 t+~5.2s 才有空位，仍获准并写完 2/2——**只剩超时演练排队时，有空位仍至少保持一笔超时日志在写**；同时最多 1 笔超时日志占位，另一空位留空。
- 全程 `/api/volume/slots` 采样 `active_count` 峰值恰为 2，32 个卷文件、每场记录数吻合。

**手动 curl 复核“UPS 耗尽不腾位”**（flush=3.0s、UPS=1.0s，单场两主机）：

```
t+1.6  phase=failed, ups=0.0; h1/h2 phase=writing_log; volume_slots.active=[h1,h2], active_count=2
t+3.6  h1/h2 persisted=1; active_count=0; 日志 slot.held_seconds≈3.00, release_reason=persisted
```

### 6.3 原生 curl + jq 走查

对在 127.0.0.1:8000 运行的服务执行了完整 curl 流程（创建 `drill-c7c2d81381ed`、各提交 1 条、断电、jq 轮询）：
终态 `succeeded`，h1/h2/storage 均 `confirmed`；终态后提交返回
`HTTP 409 {"error":{"code":"LOG_REJECTED_POWER_LOST",...}}`；
磁盘上 `/tmp/shutdown-drill-shared/drills/drill-c7c2d81381ed/h1.jsonl`、`h2.jsonl` 各 258 字节，
API 卷回读 `record_count=2`。服务日志全程无 Traceback / 5xx。

### 6.4 交付前核对

- `python -m pytest tests/ -q` → **9 passed**（连续 3 次重跑均通过，无明显时序抖动）。
- `scripts/api_drill.py all` → **3/3 PASS**；`scripts/api_drill.py slot-contention` → **PASS**；
  多场场景连续运行均 PASS；curl 手动复核“耗尽后仍写、写完才释放”通过。
- 看板 `static/index.html` 通过 `node --check` 语法校验，新增“共享卷落盘空位”面板（在写/空位/排队优先级/超时标记）；
  页面经 HTTP 返回包含新面板；OpenAPI 已注册全部业务路径（含 `/api/volume/slots`）。
- `docker-compose.yml` 通过 PyYAML 解析，含 `SHARED_VOLUME_DIR`、`VOLUME_SLOT_CAPACITY=2`、命名卷与健康检查；
  Dockerfile 的 `COPY requirements.txt / app / static` 源路径均存在。
- `git status`：新增/修改 `app/ static/ scripts/ tests/ Dockerfile docker-compose.yml requirements*.txt pytest.ini .dockerignore .gitignore README.md`；
  `__pycache__/ .pytest_cache/ data/` 已被 `.gitignore` 排除；本轮新增文件 `app/scheduler.py`。

---

## 7. 实现内容小结

1. **可运行的 FastAPI 服务**：9 组路由 + 统一错误码 + OpenAPI + 健康检查 + CORS；模块级 `app` 供 uvicorn/Compose 使用，`create_app(manager=...)` 供测试注入。
2. **确定性的演练引擎**：`Drill/HostState/StorageState/Event/LogRecord` 数据模型 + asyncio 编排协程 + UPS 看门狗 + 终判守卫，事件流带墙钟与相对断电秒数。
3. **跨演练共享卷空位调度**：`VolumeSlotScheduler`（容量 2、EDF、仍有供电优先、超时兜底最多 1 笔在写、排队计入 UPS 时限、写入成功/失败才释放），所有演练共用一个调度器。
4. **真实共享卷**：`VolumeStore` 把日志以 JSONL 追加到真实目录并 `fsync`，查询接口从磁盘回读；Compose 用命名卷挂载 `/data/shared`。
5. **两种失败路径 + 成功路径**：正常成功、失联超时（列 h2+storage、闸门不开）、存储超时（仅 storage），并统一实现“迟到回执不改判”。
6. **零依赖看板**：参数表单、两主机日志提交、一键四场景（含多场空位竞争）、UPS 倒计时条、设备状态徽章（等位/在写）、空位面板（在写/排队/优先级）、失败设备清单、迟到回执区、增量事件时间线、卷 JSONL 预览，600ms 轮询。
7. **可重复自测资产**：9 个 pytest 用例（ASGI 全链路 + 磁盘断言 + 并发空位断言）与纯标准库 API 试跑脚本（带 PASS/FAIL 断言与退出码，可接 CI）。
8. **容器化交付**：单镜像 `python:3.11-slim`、非 root 用户、healthcheck、Compose 命名卷与端口映射，并通过 `VOLUME_SLOT_CAPACITY` 显式配置容量。

---

## 8. 余项与已知限制

- **本沙箱无 Docker 守护进程（也无 root 装 Docker）**，因此未在此环境实际执行 `docker compose up --build`；
  已用与容器 `CMD` 完全等价的 uvicorn 进程完成全部功能与 API 实测，并静态校验了 Compose/Dockerfile。
  在有 Docker 的机器上 `docker compose up --build` 即可复验；如基础镜像拉取或 PyPI 网络受限，需配置镜像源。
- 演练状态保存在**单进程内存**（设计为单副本、单 uvicorn worker）；容器/进程重启后演练状态与事件丢失，
  但**共享卷上的 JSONL 日志保留**。若要多副本或历史回溯，可把 `DrillManager` 接到 SQLite/Redis，并让 worker 无状态化。
  **跨演练空位调度同样是单进程内语义**；多 uvicorn worker 或多副本部署时需改为外部协调（Redis 信号量/文件锁），否则容量约束只在单进程内成立。
- 时间采用真实 `asyncio.sleep` 秒级延迟（支持小数，自测用 0.02–0.3s 亚秒时序），未做虚拟时钟/单步 tick；
  超大日志量下按“同主机顺序写”建模，可按需改为并发/批量落盘。
- “主机失联”按演练语义建模为：供电窗口内无关机回执；为验证题目明确要求的“迟到回执不改判”，
  引擎会在终判后按 `late_ack_delay_seconds` 注入一条迟到回执（存储慢回执则由真实睡眠到期自然产生）。
- “UPS 耗尽后仍写完”是**有意为之**：正在写的日志不做抢占、不提前释放空位；若真实卷写入卡死（本实现用 `asyncio.to_thread` + 本地文件，未设写超时），
  对应空位会一直占用，直到写入返回或应用关闭时协程被取消并释放。需要“写入看门狗”时可在 `append_record` 外层加超时。
- 接口无鉴权/多租户，定位为内网演练与教学环境；看板为原生 HTML/JS，无前端构建链。
- 未做压测与长时间运行稳定性测试；后台协程在应用关闭时统一 cancel 并 gather，`release(reason="cancelled")` 保证不会泄漏空位。
