# Pacer 72 h 耐久跑（soak test）Runbook

- 版本：v1.0（2026-11-23 07:0x 建立，E126）
- 运行器：`pacer/durability_runner.ps1`（Windows PowerShell 5.1，观察性运行：不改 Pacer 代码/配置、不动引擎）
- 证据目录：`pacer/evidence/durability/`
- 目标：72 h 连续负载下验证长运行稳定性 —— **M4 取消任务内存泄漏趋势、E122 看门狗误杀率、SQLite 增长与 WAL 行为、RSS 趋势、放行延迟趋势、stall/violation 计数**
- 交接：本 runbook 建立后，监控权交回主代理（见第 6 节「接管/交接清单」）

---

## 1. 运行器身份与位置

| 项目 | 值 |
|---|---|
| 运行器脚本 | `C:\Users\ASUS\Desktop\workspace\pacer\durability_runner.ps1` |
| 运行器进程 | `powershell.exe`（PID 见下「当前实例」与 `durability.state.json` 的 `runner_pid`） |
| **当前实例** | **runner_pid = 9140**，启动 **2026-11-23 07:03:58**，计划结束 **2026-11-26 07:04:00**（72 h） |
| 启动附加参数 | `-MarkSlotDone 20261123-07`（07:00 整点的 c16 突发已由上一实例 07:00:29 执行，避免同小时重复加压；正常重启时不需要） |
| 前两个实例 | 195?/20484（06:55:31，commissioning，浸泡 301 tokens）→ 19192（06:56:45，浸泡改 266 tokens）→ **9140（07:03:58 起为正式 72 h 窗口）**；三次启动都写入同一个 `durability.log`，属预期 |
| 启动命令 | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File C:\Users\ASUS\Desktop\workspace\pacer\durability_runner.ps1`（工作目录 `C:\Users\ASUS\Desktop\workspace`） |
| 运行器 stdout/stderr | 当前实例 `runner.stdout.log.resume2` / `runner.stderr.log.resume2`；历史：`runner.stdout.log`（commissioning）、`runner.stdout.log.resume`（第二实例）。事件流以 `durability.log` 为准，stdout 只作排错用 |
| Pacer 进程 | `python -m pacer`，PID 19804（`127.0.0.1:6020`，`max_in_flight=16`、`pace_ms=100`、`aging=60s`） |
| Pacer 日志 | `pacer\logs\pacer.log`（JSONL；运行器每小时按 ts 过滤解析） |
| Pacer DB | `pacer\pacer.db`（+ `-wal` / `-shm`） |
| 引擎 | `http://127.0.0.1:6017`（westd:31621，隧道 pid 12076；16 档 + priority） |

**证据文件**

| 路径 | 内容 |
|---|---|
| `durability.log` | 结构化 JSONL 事件：`runner_start / collection / soak_fail / burst_start / burst_done / burst_skipped_paused / burst_expired / storm_done / storm_abnormal / pause_flag_on|off / engine_down|up / soak_suspended / CRITICAL / pacer_restarted / FATAL / runner_stop` |
| `durability.state.json` | 实时状态（runner_pid、pacer_pid、RSS、暂停/停止旗标、下次浸泡/风暴时间、计数器），每 2 s 覆盖写 |
| `hourly/metrics-YYYYMMDD-HH[-HHmm].prom` | 每小时 `/metrics` 全文快照（Prometheus 文本） |
| `hourly/status-YYYYMMDD-HH[-HHmm].json` | 每小时汇总：`/readyz`、`/queue/status`、进程 RSS/handles/threads、`pacer.db`/`-wal`/`-shm` 字节、计数快照与**逐小时增量**、放行 `wait_ms` 与 TTFT/E2E 分布（p50/p90/p95/p99/max + 直方图）、引擎 `running/waiting/kv/preemptions`、`pacer.log` 事件计数 |
| `bursts/YYYYMMDD-HH-c16.{jsonl,summary.json,requests.jsonl,stdout.log}` | 每小时 c16 突发：bench 聚合行、突发期间 0.7 s 采样的引擎/Pacer 峰值、每请求明细、bench 原始输出 |
| `soak/soak-YYYYMMDD.jsonl` | 每个浸泡请求一行（status/ms/prompt_tokens/completion_tokens） |
| `storms/YYYYMMDD-HHmm-storm.json` | 断连风暴结果（首字节数、in_flight 归零、RSS delta、cancel/violation 计数） |
| `durability_summary.json` | 运行器退出时的总结（计数器、RSS、DB、是否 FATAL） |
| `restart_pacer.cmd` | 运行器生成的生产配置重启脚本（人工也可用） |

**流量模型**

| 类型 | 频率 | 参数 | 说明 |
|---|---|---|---|
| 浸泡 soak | 每 30 s 一个 | 输入 ≈ 250 tokens、`max_tokens=64`、非流式、经 6020、唯一 `X-Request-Id`（`dur-soak-*`） | 24 h = 2880 请求，平均负载 < 1% |
| 突发 burst | 每小时整点（HH:00）一次 | `bench_moe_concurrency.py --base 6020 --concurrency 16 --input-tokens 8000 --max-tokens 256 --task-tail-long --requests-per-concurrency 48` | 模拟生产峰值；与 E123 C 臂 S2（c16/48）同协议 |
| 断连风暴 storm | 每 6 h 一轮 | **双相各 50 连接、共 100 个流式请求**：① `immediate` = 发送后 0–120 ms 就 RST（此时多数还在 Pacer 队列 ⇒ 走 `cancel(client_disconnected)`，**直指 M4**）；② `first_byte` = 收到首个 SSE 帧后 RST（走 release 后断连 + 流失败，**直指 B1/M6**）；两相结束后等 30 s 检查 | `_tasks` 堆大小未暴露（M4 未修），以 `cancelled_total` 增量 + RSS delta + `in_flight` 归零代替 |

---

## 2. 暂停与恢复（主代理做关键实验时用）

```powershell
# 暂停：只跳过「突发」与「风暴」，浸泡（每 30 s 一个短请求）照常继续
New-Item -ItemType File C:\Users\ASUS\Desktop\workspace\pacer\durability.pause -Force

# 恢复
Remove-Item C:\Users\ASUS\Desktop\workspace\pacer\durability.pause
```

- 生效点在运行器主循环（2 s 一轮）：创建后 ≤2 s 记 `pause_flag_on`，删除后 ≤2 s 记 `pause_flag_off`（`durability.log`）。
- **整点被跳过的突发不会被丢弃**：记 `burst_skipped_paused`（`slot=YYYYMMDD-HH`），转为 pending；旗标解除后若仍在**同一整点内**（追平窗口 `-CatchupWindowMinutes`，默认 60 min）→ 立即补偿执行一次（`burst_done` 里 `reason=catchup_after_pause`）。超窗口 → `burst_expired`，本整点无突发。
- 距下一个整点 <120 s 时不补偿，交给新整点（避免同一分钟两次 c16）。
- 暂停期间**不会**发生断连风暴：风暴顺延 5 min（`storm_skipped`），解除后补跑。
- 需要暂停**浸泡**（例如要完全空载跑一轮 A 臂对照）→ 本运行器没有对应旗标；直接 `New-Item durability.stop` 停运行器，实验完再启动（`NextSoakAt` 会立即触发一次浸泡）。

**停止运行器（正常退出，不是 kill）**

```powershell
New-Item -ItemType File C:\Users\ASUS\Desktop\workspace\pacer\durability.stop -Force
# 2 s 内运行器写 runner_stop / runner_exit 并退出，写 durability_summary.json
Remove-Item C:\Users\ASUS\Desktop\workspace\pacer\durability.stop
```

> 注意：`durability.stop` 若残留，下次启动会立刻退出。启动前先确认它不存在。

---

## 3. 容错行为（已实现）

| 场景 | 运行器行为 |
|---|---|
| 单个浸泡/突发请求失败 | 记录（`soak_fail` / `burst_failed`，含 status/error 体）并继续；不中断 |
| Pacer 进程死亡或 `/healthz` 5 s 不通 | 写 `CRITICAL` → 跑 `restart_pacer.cmd`（生产配置）→ 等 10 s 轮询 `/healthz` 30 s。成功记 `pacer_restarted`（新 PID），失败写 `FATAL` 并退出运行器（exit 3） |
| 引擎 `/health` 连续失败 > 5 min | `soak_suspended`：暂停浸泡/突发/风暴；恢复后 `engine_up` 自动继续（`next_soak_at` 立即触发） |
| 运行器自身异常 | stderr 写 `runner.stderr.log.resume`；无自动拉起（需人工看 `durability.state.json` 的 `uptime_minutes` 是否停止增长） |

**重启 Pacer 的代价（E122/复核报告已记录）**：SQLite 中 `queued` 任务变 `recovered`（需同 `X-Request-Id` 重提交或 DELETE 清理）、`released` 任务变 `orphaned`；`pace_ms`/`kv_*` 只能在启动时读。因此除非 Pacer 真的死了，不要重启。

---

## 4. 每日检查清单（每 24 h 一次，约 3 分钟）

```powershell
$D='C:\Users\ASUS\Desktop\workspace\pacer\evidence\durability'
Get-Content "$D\durability.state.json" -Raw | ConvertFrom-Json | Format-List   # 运行器/暂停/引擎/RSS
Get-Content "$D\durability.log" -Tail 40                                        # 最近事件
Get-ChildItem "$D\hourly" | Sort-Object Name | Select-Object -Last 6 Name,Length
(Get-Content "$D\hourly\status-<最新>.json" -Raw | ConvertFrom-Json).latency    # 放行延迟分布
```

**看这 8 个指标 + 告警阈值**（连续两次采集越线才告警，单点抖动忽略）：

| # | 指标 | 取值位置 | 正常 | 告警阈值 | 对应风险 |
|---|---|---|---|---|---|
| 1 | `in_flight` 触顶且无放行 | `status.*.queue_status.in_flight` + `release_rate_per_min` + `queue_depth` | 0/16 之间波动，`release_rate>0` | `in_flight==16` 且 `release_rate==0` 且 `queue_depth>0` 持续 ≥60 s（Pacer 自身会记 `scheduler_stall` + `/readyz` 503） | B1/B2/B3 槽位泄漏 → 死锁 |
| 2 | `pacer_loop_errors_total` | `status.*.counters_delta_since_last` | null/0 | **任何一次增量 > 0** | B2 循环被异常杀死 |
| 3 | `pacer_accounting_violations_total` | 同上 | null/0 | 任何增量 > 0 | B1/B4 记账不一致 |
| 4 | `pacer_forward_stalls_total` | 同上 | 0 | 任何增量 > 0（看门狗误杀） | E122 看门狗误杀率 |
| 5 | 进程 RSS | `status.*.pacer_process.rss_mb` | 60–80 MB 平台（首轮风暴后 74.6 MB） | 24 h 内单调上升且累计 > +15 MB；或 > 150 MB | **M4 取消泄漏**（口径见 4.1） |
| 6 | `pacer.db` / `-wal` | `status.*.pacer_db.db_bytes` / `wal_bytes` | db 线性缓增（≈1–2 KB/请求）；wal 在 ~4 MB 附近震荡（auto-checkpoint 1000 pages） | wal 单调增长 > 128 MB（外部进程长期读事务/busy 卡住 checkpoint）；db > 500 MB | M3/M10 SQLite 稳定性 |
| 7 | 放行延迟 p95（`wait_ms`） | `status.*.latency.release_wait_ms.p95` | soak 小时 <100 ms（多数 immediate）；突发小时 ≤2500 ms | p95 > 5000 ms 或 p99 > 30000 ms（排除突发小时） | R2 节拍退化 / M10 fsync |
| 8 | soak 成功率 | `soak/soak-*.jsonl` 的 ok 比例 | ≥ 99% | 连续 10 个失败，或单小时失败率 > 5% | 引擎/链路故障 |

补充两条（低成本、高价值）：

- `pacer_stream_errors_total` / `pacer_failed_total` 增量：突发小时允许 0；>0 需在 `durability.log` 找同刻 `burst_failed`。
- `/readyz` 连续两天非 200：直接看 `checks` 里哪一项红（`release_loop.age_ms` > 5000 = 循环停摆）。

**判定口径（预登记）**

- 72 h 内出现 1 次 `scheduler_stall` + `in_flight` 不回零 → **判定槽位泄漏复现**（B1/B3 类），立即 `durability.stop` 并保留证据目录。
- 12 轮风暴（每 6 h，每轮 ~30 次成功取消、72 h 共 ~360 次）的 `rss_delta_mb` 累计 > 50 MB 且单调为正 → **判定 M4 取消泄漏超出预期量级**（1 MB 量级的机制性泄漏按 4.1 不算"可测"）。
- 24 次突发的 `agg_tps` 落在 **500–530 tok/s**（E123 C 臂 S2 = 520.7）之外 ±5%（即 <495 或 >551）且连续 3 次 → 判定性能漂移。

### 4.1 两条必须知道的读数陷阱（首轮实测得出）

1. **`pacer_failed_total` 会被健连风暴打高**：每轮风暴（100 个主动 RST）会稳定让 `failed_total` **+120 左右**，其中 ~30 走 `cancelled_total{reason="client_disconnected"}`、其余走 failed（已放行后断连）。**这不是故障**，只有风暴以外的时段 `failed_total` 增量 > 0 才是异常。同理 `released` 的 `mode="paced"` 会在风暴轮明显增加（50 个并发请求 > 16 槽）。
2. **M4 在 72 h 尺度上大概率"测不出 RSS"**：本轮风暴每轮只产生 ~30 次取消，每次取消泄漏的是"一个 Task 对象 + 一份 body 字节"（266 tokens ≈ 1 KB）。12 轮 × 30 次 × ~3 KB ≈ **1 MB 量级**，低于 RSS 噪声（单次风暴观测 Δ 3–5.4 MB，含正常分配抖动）。因此：
   - RSS 趋势只能作为**上界**判断：RSS 平台稳定 ⇒ 不存在"GB 级"泄漏；RSS 单调爬升 ⇒ 泄漏成立且已超出预期量级。
   - M4 的**确定性证据**应来自 `_tasks` 堆大小（未暴露）或"取消次数 → 内存"的定向探针（复核报告附录 A 的 probe C 已证明机制存在：200 次取消 → 201 个 `_tasks` 条目）。若主代理要定量结论，需另跑一次**大 body + 上千次取消**的定向探针，本耐久跑不覆盖。
   - 真正需要盯的是 M4 的**次生效应**：`_tasks` 增长会让 `queue_depth()`/`position()`/`_sync_gauges()` 变成 O(n)（复核报告估算 2 万残留 ≈ 220 ms/次），表现为**放行延迟 p95 缓慢抬升**且与 RSS 同步爬升。用第 4 节 #7 的放行延迟趋势交叉验证。

---

## 5. 72 h 期满后的分析方法

到期后运行器自动写 `runner_stop`（`reason=hours_to_run`）+ `durability_summary.json` 并退出。分析按下面 5 步出结论（建议产物：`runs/b-moe-20261117/pacer_durability_72h.md`）：

1. **趋势图（先看图再下结论）**：把 `hourly/status-*.json` 拉平成一张表（每行一小时）：
   `rss_mb / db_bytes / wal_bytes / in_flight / queue_depth / release_rate / release_wait_p50 / p95 / ttft_p95 / engine_waiting / soak_ok / soak_fail`，
   画 RSS、DB+WAL、p95 三条时间序列（72 点）。
2. **M4 泄漏**：`storms/*-storm.json` 的 `rss_delta_mb` 序列 + 每小时 RSS 的线性回归斜率。
   判定：斜率 > 0.5 MB/h 且 12 轮风暴 delta 累计 > 50 MB → 泄漏成立，附上"取消次数 → RSS 增量"的线性拟合（600 次取消 / 72 h）。
   反向证据：全部 `in_flight_zero_after_30s == true`（说明取消虽不释放内存，但槽位没漏）。
3. **看门狗误杀率**：`pacer_forward_stalls_total` 72 h 总量 ÷ 总放行数（`pacer_released_total`）。E122 基线 0/9；判定线 **< 0.1%**。若有误杀，用 `bursts|soak` 时间戳去 `pacer.log` 找同刻 `forward_stall` + `release_forward_delay` 事件，区分"事件循环长阻塞"与"真实转发停顿"。
4. **放行延迟趋势**：分两组看 —— soak 小时（纯浸泡）与突发小时（含 paced）。soak 组的 `release_wait_p95` 若从 <50 ms 抬到 >500 ms，说明放行路径被 DB/日志阻塞（M10/m10 的"同步刷盘 + `_tasks` O(n)"两种解释），需要结合第 2 步的 RSS 一起判（M4 会让 `queue_depth()`/`position()` 变 O(n)）。
5. **突发稳定性**：24 次突发画 `agg_tps` / `ttft_p95` / `elapsed_s` 三列，与 E123 C 臂 S2（`520.7 tok/s` / `0.395 s` / `23.60 s`）比对；同时确认每次 `engine_waiting_peak == 0`（Pacer 是否仍在保护引擎）与 `queue_depth_peak ≤ 4`。

**收口检查（结题时必查）**

- `durability.log` 里 `FATAL` = 0、`CRITICAL` = 0、`pacer_restart_attempt` = 0（有则单列复盘点）。
- `burst_skipped_paused` 的次数 = 主代理暂停实验的次数（不是故障）。
- `soak_skipped` 只在 `engine_down` 期间出现；否则说明浸泡被静默丢弃。

---

## 6. 接管/交接清单（监控权交回主代理）

1. `Get-Content pacer\evidence\durability\durability.state.json` → 确认 `runner_pid=19192`、`uptime_minutes` 在增长、`pause_flag=false`、`engine_ok=true`。
2. 本 runbook 的**第 2 节**是唯一允许改变运行器行为的操作（创建/删除两个旗标文件）；不要 kill 运行器进程（会丢 `durability_summary.json`，且 `NextSoakAt` 重置）。
3. 需要**完全空载**（跑 A/B 对照）时：先 `durability.stop` 停运行器 → 实验 → 再启动运行器（启动即补跑本整点突发，若不想补跑就先创建 `durability.pause` 再启动）。
4. 任何时刻发现第 4 节 #1/#2/#3 越线：**保留现场**（不要重启 Pacer），先 `durability.stop`，再取 `pacer\logs\pacer.log` + `hourly\*.prom` + `status\*.json` 三件套，然后按复核报告 B1/B2/B3 的探针复现。
5. 72 h 期满（**2026-11-26 07:04**）运行器自动退出，按第 5 节出分析报告。

---

## 7. 首轮验证结果（2026-11-23 06:55–07:06，E126）

| 验证项 | 结果 | 判定 |
|---|---|---|
| 浸泡请求 | 正式实例连续 **16/16 = 200**（06:56:45–07:02:56），`prompt_tokens=266`、`completion_tokens=33`、端到端 **269–426 ms**、0 失败 | ✅ 满足「连续 10 个 200」 |
| 首轮 c16 突发（48 请求 / 8K / 256） | **523.69 tok/s**、墙钟 **23.464 s**、48/48、0 错误、100% `finish_reason=length`、输入 7,980 tok/请求、TTFT p50 0.230 / p95 0.457 / p99 0.487 s、TPOT 24.19 ms | ✅ 落在 500–530；对照 E123 C 臂 S2（520.7 tok/s / 23.60 s / TTFT p95 0.395）= **+0.57% / −0.6%** |
| 突发期引擎与 Pacer | 引擎 running 峰 **16**、waiting 峰 **0**、KV 峰 4.3%；Pacer `queue_depth` 峰 0、`in_flight` 峰 16、`stalled=false`、`scheduler_stall/accounting_violation/loop_error/forward_stall` 全为 0（序列未出现） | ✅ waiting 0、stalls 0 |
| 首轮采集文件 | `hourly/metrics-20261123-06-0655.prom`、`-06-0656.prom`、`-07.prom` + 同名 `status-*.json`；`soak/soak-20261123.jsonl`；`bursts/20261123-07-c16.{jsonl,summary.json,requests.jsonl,stdout.log}`；`storms/*-storm.json`；`durability.log`；`durability.state.json` | ✅ 齐全（启动即采集一次，整点再采集一次） |
| 暂停旗标 | 06:56 建旗标 → **07:00:02** 整点 `burst_skipped_paused`（`slot=20261123-07`，**无 burst_start、引擎零负载**）→ **07:00:29** 删旗标 `pause_flag_off` → 同一 tick `burst_start`（`reason=catchup_after_pause`）→ 07:00:54 `burst_done` | ✅ 旗标生效、整点跳过、解除后补偿执行，全程只有一次 c16 |
| 断连风暴 #1（规格形：首字节后 RST × 50） | 50/50 收到首字节、0 超时、4.01 s、`in_flight` 立即归零且 30 s 后仍为 0、RSS +3.05 MB、无 violation | ✅ |
| 断连风暴 #2（双相：50 立即 RST + 50 首字节后 RST） | 立即相 0/50 首字节（0.16 s，全部在队列阶段被断开）；首字节相 50/50（6.02 s）；**`pacer_cancelled_total{reason="client_disconnected"}` 0 → 30**、`pacer_failed_total` 50 → 120、`in_flight` 归零、RSS +5.4 MB | ✅ M4 的 cancel 路径被真实触发，槽位零泄漏 |

**关于三次启动**：06:55:31 首次启动（commissioning，浸泡 prompt 实测 301 tokens、追平窗口 50 min）→ 06:56:43 重启（浸泡改 266 tokens 命中「约 250」、追平窗口 60 min、日志读取改 `FileShare.ReadWrite`）→ **07:03:58 重启进入正式 72 h 窗口**（风暴改双相以覆盖 M4 的 cancel 路径；带 `-MarkSlotDone 20261123-07` 避免同整点第二次 c16）。三段都在同一个 `durability.log` 里，事件序列完整可追。
