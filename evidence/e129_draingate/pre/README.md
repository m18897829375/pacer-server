# Pacer — vLLM 流量调度器（配速器）

Pacer 是架在 **OpenAI 兼容客户端** 与 **vLLM 推理引擎** 之间的有状态流量调度层。
它不改模型、不动引擎参数、不做 API key 治理，只做一件事：
**决定「哪个请求、在什么时刻、以什么优先级进入引擎」**。

```
客户端 (OpenAI SDK / DSH / bench)
        │  base_url = http://127.0.0.1:6020
        ▼
┌──────────────────────────── Pacer ─────────────────────────────┐
│  POST /v1/chat/completions ──► 分档(R6) ──► 优先级队列(R3)      │
│                                     │ 老化升级 / 饿死告警       │
│                                     ▼                          │
│                          放行调度器 ── 并发上限(R1)              │
│                                     ── 节奏放行 pace_ms(R2)     │
│                                     ── KV 滞回安全阀(R4)        │
│                                     ▼                          │
│                          注入 X-Vllm-Priority(R5) ──► SSE 透传  │
│                                                                │
│  /queue/status  /queue/status/{id}  /metrics  (R7)             │
│  SQLite: 任务持久化、幂等去重、重启恢复 (R8)                    │
└────────────────────────────────────────────────────────────────┘
        │  http://127.0.0.1:6017/v1   （vLLM 0.31.0, moe-a3b）
        ▼
      vLLM 引擎          （/metrics 每 2s 轮询 KV 使用率）
```

## 为什么存在

实测：16 个长文档请求 2 秒内同时打进 vLLM 会产生首波 prefill 排队
（waiting 峰值 9、TTFT p99 8.5s）；以 750ms 间隔错峰放行则 waiting 清零、
TTFT p99 降到 2.2s、总吞吐不变。社区 16 个开源网关均不具备「节奏放行、
老化升级、KV 感知准入」三项能力，故自研。

## 启动

```bash
cd workspace/pacer
python -m pacer            # 监听 127.0.0.1:6020
```

依赖：Python 3.11+，`fastapi` / `uvicorn` / `httpx` / `aiosqlite`。
客户端只需把 `base_url` 指向 `http://127.0.0.1:6020`。

## 配置项（全部走环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `PACER_HOST` / `PACER_PORT` | `127.0.0.1` / `6020` | 监听地址 |
| `PACER_ENGINE_BASE` | `http://127.0.0.1:6017` | vLLM 引擎地址（不含 /v1） |
| `PACER_MAX_IN_FLIGHT` | `12` | R1：同时在飞（已转发未完结）请求上限 |
| `PACER_PACE_MS` | `750` | R2：队列非空时相邻放行的最小间隔（ms）；队列为空且有空位时新请求**立即放行** |
| `PACER_AGING_SECONDS` | `60` | R3：每等待满该时长升一档（20→10→0，每档只升一次） |
| `PACER_MAX_WAIT_SECONDS` | `600` | R3：等待超此值记 `starvation_warning` 日志 |
| `PACER_KV_HIGH` / `PACER_KV_LOW` | `0.80` / `0.70` | R4：KV 使用率滞回阈值（>high 闭闸，<low 开闸） |
| `PACER_KV_POLL_SECONDS` | `2.0` | R4：引擎 `/metrics` 轮询间隔 |
| `PACER_LENGTH_ROUTING` | `true` | R6：按估算长度自动分档（<2K→0，2K–16K→10，>16K→20，字符数 ÷1.6） |
| `PACER_DB_PATH` | `<pacer 目录>/pacer.db` | SQLite 路径（相对路径会解析为绝对路径；启动日志打印绝对路径；落在 OneDrive/Dropbox 等同步目录时打 `warn` 事件）。库启用 `WAL` + `synchronous=NORMAL` + `busy_timeout=5000` |
| `PACER_LOG_FILE` | `logs/pacer.log` | 结构化 JSON 行日志（同时写 stdout） |
| `PACER_UPSTREAM_TIMEOUT` | `600` | 转发给引擎的整体超时（秒） |
| `PACER_MAX_BODY_BYTES` | `8388608`（8 MiB） | 请求体上限：先看 `Content-Length` 再校验实际长度，超限返回 `413 payload_too_large` |
| `PACER_MAX_QUEUE_WAIT_SECONDS` | `300` | 排队服务端截止时间：到点返回 `503 queue_timeout` + `Retry-After`，并记 `queue_timeout` 事件（与旧的 `PACER_MAX_WAIT_SECONDS` 饿死**告警**是两个不同概念） |
| `PACER_QUEUE_RETRY_AFTER_SECONDS` | `5` | `queue_timeout` 时 `Retry-After` 头与错误体里的重试建议 |
| `PACER_STALL_SECONDS` | `60` | `in_flight` 触顶 + 有排队 + 持续无放行达该秒数 → 记 `scheduler_stall`，`/readyz` 返回 503 |
| `PACER_READY_MAX_QUEUE_DEPTH` | `500` | `/readyz` 判定不健康的队列深度上限 |
| `PACER_FORWARD_STALL_SECONDS` | `5` | E122 看门狗：已放行但 `forward()` 在此时长内仍未启动 → 记 `forward_stall` + `pacer_forward_stalls_total`，并按失败回收（`fail` + `complete`，不泄漏槽位） |
| `PACER_TERMINAL_TTL_SECONDS` | `86400`（1 天） | P1/M2：终态行（`completed`/`failed`/`cancelled`/`orphaned`）保留时长；到期由后台清理循环删除（`pacer_retention_purged_total` + `retention_purge` 事件）。清理间隔 = `min(300s, TTL/10)`，启动即扫一次。终态行是「completed 仍 409、failed/cancelled 可重试」的依据，因此不能立刻删除 |
| `PACER_COLD_ADAPT_ENABLED` | `true` | E127/S4 冷前缀感知总开关。`false` 时完全不改并发上限、`eta_model` 恒为 `hot`（一键回退）；命中率/预填速率指标仍照常暴露 |
| `PACER_COLD_HIT_THRESHOLD` | `0.60` | 滚动窗口前缀命中率 **低于** 此值连续 `PACER_COLD_WINDOWS` 个窗口 → 进入 cold 模式 |
| `PACER_COLD_HIT_RECOVER` | `0.80` | 命中率 **高于** 此值连续同样多窗口 → 退出 cold 模式；`[threshold, recover]` 之间为空档（重置计数，防抖） |
| `PACER_COLD_MAX_IN_FLIGHT` | `12` | cold 模式下的在飞上限：`effective_max_in_flight = min(PACER_MAX_IN_FLIGHT, 该值)`；**改档只影响新放行，已在飞请求不打断** |
| `PACER_COLD_WINDOW_SECONDS` | `60` | 命中率滚动窗口长度（秒）；窗口边界做一次判定，采样沿用 `PACER_KV_POLL_SECONDS` 的 gate 轮询 |
| `PACER_COLD_WINDOWS` | `2` | 进入/退出 cold 模式所需的**连续**窗口数 |
| `PACER_COLD_OUT_TOKENS_PRIOR` | `256` | 冷模式 ETA 在「尚无任何完成样本」时假设的输出 token 数（热模式此时用 `max_tokens`，在 S4 里把深队列 ETA 顶到 330 s） |

## API

| 端点 | 说明 |
|---|---|
| `POST /v1/chat/completions`、`/v1/completions` | 入队调度后转发（流式 SSE 真透传） |
| `GET /v1/models` | 直通引擎（不入队） |
| `GET /queue/status` | 各档队列深度、在飞数、近 60s 放行速率、KV 阀状态（开/闭 + 当前值 + 阈值 + 降级标志）；**E127/S4 起**还给出 `max_in_flight`（配置值）/ `effective_max_in_flight`（当前生效值）/ `cold_mode` / `eta_model` / `prefix_hit_rate` / `prefill_tokens_per_sec`，以及 `config` 里的冷前缀参数 |
| `GET /queue/status/{request_id}` | 排队位置、已等待时长、预计放行 ETA（秒）+ `eta_model`（`cold`/`hot`，说明该 ETA 用的是冷公式还是热公式）；`attempt`（同键第几次尝试）；终态为 `cancelled` 时额外给 `cancel_reason` |
| `DELETE /queue/{request_id}` | 取消一个排队中的任务（管理端点）；行状态写 `cancelled`（`cancel_reason=cancelled_by_admin`） |
| `GET /metrics` | Pacer 自身 Prometheus 指标（放行/各档放行/排队直方图/阀门开闭次数/升档次数/取消与流错误/记账违规/循环错误/调度停滞/最老排队时长/放行到转发延迟与转发停顿/在跟踪任务数/堆重建/终态清理/**冷前缀：`pacer_cold_mode`、`pacer_effective_max_in_flight`、`pacer_prefix_hit_rate`、`pacer_prefill_tokens_per_sec`、`pacer_cold_mode_transitions_total`** 等；**冷启动即全部有序列**） |
| `GET /healthz` | 存活探针（进程能响应即 200；不判断功能健康） |
| `GET /readyz` | 就绪探针（P0/M9）：放行/老化循环心跳 <5s、闸门 poll 年龄、`SELECT 1`、队列深度、调度停滞；任一不满足返回 **503** 并在 `checks` 里给出原因。`scheduler_stall` 检查用的是 `effective_max_in_flight`（冷模式下 = 12） |

**请求头**：`X-Pacer-Priority: 0|10|20` 显式指定档位（优先于自动分档）；
`X-Request-Id` 幂等键——同一 ID 重复提交只入队一次。活动中的重复提交返回
`409 + 当前状态`（快速、明确）；`completed` 的重复提交也返回 `409`（真正的重复）。
**`failed` / `cancelled` / `orphaned` 的重复提交是重试**：Pacer 会删掉旧的终态行、
以 `attempt+1` 重新入队（`attempt` 落库并在 `/queue/status/{id}` 暴露，同时记
`retry` 事件），因此**引擎抖动或排队超时后用同一个 `X-Request-Id` 重试即可**，
不必换 id 放弃幂等。旧的终态行由 `PACER_TERMINAL_TTL_SECONDS` 清理。

客户端自带的 `X-Vllm-Priority` 会被**剥离**，再由 Pacer 用大小写不敏感的
覆盖方式注入本次任务的档位（同一请求只会出现一个该头）；客户端无法通过
伪造该头抬高或降低引擎侧优先级。`Authorization` / `X-Api-Key` / `Cookie`
仍会转发给引擎，但**不落库**（`headers_json` 中剔除）；任务进入终态
（completed / failed / cancelled / orphaned）后 `body_json` 会被清空。

**放行时**按档位注入 `X-Vllm-Priority: <档位>` 转发引擎（vLLM 0.31 的
`serving.py` 中请求头优先于 body priority 字段；引擎开
`--scheduling-policy priority` 时生效，FCFS 下被忽略——已核实 0.31.0
源码中不存在 FCFS 下拒绝非零 priority 的运行时校验，无副作用）。

## 降级路径（fail-open）

Pacer 是可选加速层，不是可用性依赖：

- **Pacer 进程挂了**：客户端把 `base_url` 改回 `http://127.0.0.1:6017/v1`
  即可直连引擎，行为与没有 Pacer 时完全一致（T7 已验证）。
- **引擎 `/metrics` 不可达**：KV 安全阀自动降级为「仅并发上限」模式并记
  `gate_degraded` warning，不阻断服务。
- **Pacer 内部错误**：快速返回明确 JSON 错误（`502 engine_unreachable` /
  `400 bad_request` / `409 duplicate_request_id` / `413 payload_too_large` /
  `503 queue_timeout` / `500 internal_error`），错误路径不挂起客户端。
  其中 `502` / `503` / 内部错误对应的行是 `failed` 或 `cancelled`，**同一
  `X-Request-Id` 可直接重试**（见上节）。
- **排队超过 `PACER_MAX_QUEUE_WAIT_SECONDS`**：`503 queue_timeout` +
  `Retry-After`（不再无限等待闸门/引擎）。
- **引擎流中途断开**：先向客户端发一帧 OpenAI 风格错误事件
  `data: {"error":{"type":"upstream_stream_error",...}}`，再发 `data: [DONE]`，
  同时记 `fail(stage=stream)` 与 `pacer_stream_errors_total{stage="stream"}`；
  客户端不会把半截 SSE 当成正常完成。
- **客户端拿到内容后主动关流**（P1/M7 语义拆分）：不记 `failed`，记
  `cancelled(client_closed)`——行状态 `cancelled`、指标
  `pacer_cancelled_total{reason="client_closed"}`、日志 `cancel(reason=client_closed)`。
  这样「失败率」只反映引擎/内部错误，不被健康客户端的主动关闭污染。
- **重启恢复**：SQLite 中 `queued` 状态的任务按**原档位**重新排队
  （标记 `recovered`，等待客户端用同一 `X-Request-Id` 重新提交后激活，
  或用 DELETE 清理）；`released` 状态的任务标记 `orphaned`，**绝不重复执行**。

## ETA 公式

`/queue/status/{id}` 的 `eta_seconds` 与调度器同构：第 k 次放行需要第 k 个
空槽（当前空槽 + 按在飞任务实测 decode 速率与完成长度预测的完成序列），且相邻
放行满足 `release_k ≥ release_{k-1} + pace_ms`；递归式
`eta(1) = max(slot_time(1), 陈旧 tick)`、`eta(k) = max(slot_time(k), eta(k-1) + pace)`。
T8 两轮复测中位相对误差 1.8% / 5.0%（判定线 30%）。

**E127/S4 起 ETA 分冷/热两套标定**，响应里的 `eta_model` 说明当前用的是哪套：

| | 热前缀（`eta_model="hot"`，默认） | 冷前缀（`eta_model="cold"`） |
|---|---|---|
| `slot_time(k)` | 沿用旧公式：在飞任务 = 剩余 prefill + 剩余 decode（decode EWMA / 该任务实测速率） | `prefill_est + decode_est`；`prefill_est = est_tokens × (1 − 命中率) / prefill_rate`，`decode_est` 沿用原 EWMA |
| `prefill_rate` | 不使用 | 引擎**实际计算**的 prefill token 速率，EWMA（α=0.4）：优先 `vllm:prompt_tokens_by_source_total{source="local_compute"}` 增量 / 时间；引擎若没这个 breakdown 则用 `prompt_tokens_total` 增量 ×(1−命中率)（D26 证明 `prompt_tokens_total` 含缓存命中：11,244,109 = 7,258,045 local_compute + 3,986,064 local_cache_hit）；都没测到时用 3000 tok/s 先验（S4 实测 5.3K tok/s 的保守下界） |
| 深队列尾巴（`need > len(rem)`） | `rem[-1] + (need − len(rem)) × ewma_lifetime` | `rem[-1] + (need − len(rem)) / drain`，`drain = min(在飞数/ewma_lifetime, prefill_rate/未命中 token 数)`，即**按放行速率排空**而不是每个额外槽位串行一整个生命周期 |
| 输出长度先验 | 无完成样本时用 `max_tokens` | 无完成样本时用 `PACER_COLD_OUT_TOKENS_PRIOR`（256），有样本后与热路径一致 |
| 空槽数 | `max_in_flight − in_flight`（配置值） | `effective_max_in_flight − in_flight`（冷模式下是 12） |

**为什么必须分冷热**：S4 的深队列样本（位置 35）热公式给 **330.8 s**，实测等待
**52.7 s**（高估 6.3×）。拆开看是两个结构性偏差：① 还没有任何完成样本时
`total = max_tokens`（DSH 传 8900）→ 每个槽位被算成 178 s，实际整条请求 18 s；
② 深队列尾巴把 `ewma_lifetime` 按「每个额外槽位一次」累加（19 × 8 s = 152 s），
而真机上 16 个槽位是一次一批排空的。冷公式把 prefill 用引擎速率显式建模、把尾巴
换成 drain 速率后，同一状态给出 **47.2 s（误差 10.5%）**；热路径公式与行为**一字未改**
（T14 里有逐位回归断言）。
注意：`PACER_COLD_WINDOW_SECONDS`=60 s + 2 个窗口意味着**进入冷模式最少要 2 分钟**
冷前缀流量，这是有意的（S4 那种散会突发持续 20 分钟，而误判代价是丢了 25% 并发）。

## 日志事件（JSON 行，可 grep）

`startup / warn / enqueue / reject / release(mode=immediate|paced) /
first_byte(ttft_ms) / complete / fail(stage=connect|engine_status|stream|finalize|persist|internal|forward_stall) /
stream_error / queue_timeout / retry / heap_rebuild / retention_purge /
metrics_initialized / accounting_violation / loop_error /
scheduler_stall / scheduler_stall_recovered / finalizer_error /
forward_stall / aging_promotion(from,to) / starvation_warning / gate_close / gate_open /
gate_degraded / gate_recovered / cancel / recover / reattach / shutdown /
cold_mode_on / cold_mode_off / effective_max_in_flight`

`cold_mode_on` / `cold_mode_off` 带 `prefix_hit_rate`、`threshold`（或 `recover`）、
`windows`、`window_seconds`、`configured_max_in_flight`、`effective_max_in_flight`、
`prefill_tokens_per_sec`；`effective_max_in_flight` 事件只在生效值真正变化时才记
（`cold_mode_on` 与它成对出现，便于用日志直接画改档时间线）。

`cancel` 事件的 `reason` 取值：`admin_delete` / `client_disconnected_while_queued` /
`queue_timeout` / `client_closed`。`warn` 事件的 `code` 取值：`db_path_on_sync_dir` /
`disconnect_poll_failed` / `release_forward_delay` / `supervisor_detached` /
`forward_stall_race_cleared` / `mark_first_byte_failed` / `cancel_persist_failed` /
`metrics_selfcheck_failed` / `cold_metrics_unavailable`（引擎 `/metrics` 没有
`vllm:prefix_cache_*_total`：冷前缀自适应自动停用，退化为纯热行为，只告警一次）。

## P0 加固说明（2026-11 代码复核后）

复核报告见 `runs/b-moe-20261117/pacer_code_review.md`，修复报告见
`runs/b-moe-20261117/pacer_p0_fix_report.md`。相对旧版本的行为变化：

- **断连竞态（B1）**：放行信号（`task.released`）先于 DB 持久化置位；
  `cancel()` 只对 `queued` 生效并返回 `bool`，已放行的任务继续转发（不再 499）；
  每 5s 自检 `in_flight ⊆ released`，违规记 `pacer_accounting_violations_total`
  并强制回收槽位。
- **循环监护（B2/M9）**：放行/老化循环体 try/except + `loop_error` +
  `pacer_loop_errors_total{loop=}` + 0.1s 退避，循环不会因单次异常退出；
  每轮心跳；新增 `/readyz`；`in_flight` 触顶且持续无放行
  `PACER_STALL_SECONDS` → `scheduler_stall` + 503。
- **记账异常安全与幂等（B3/B4/M12）**：所有 `complete()` 都在 `finally` 执行；
  `complete()` 幂等（重复调用只计数、`in_flight` 下限 0）；`forward` /
  `queued_call` 兜底 `except Exception` → JSON 500；游离 finalize 任务的异常
  会被读取并记 `finalizer_error`，关停时 drain。
- **优先级头（M1）**：`x-vllm-priority` 从客户端请求剥离 + 大小写不敏感覆盖注入。
- **请求体与凭据（M3）**：`413` 上限；鉴权头不落库；终态行清空 `body_json`；
  SQLite WAL/`synchronous=NORMAL`/`busy_timeout`；DB 默认绝对路径并在启动日志打印。
- **排队截止与流错误（M5/M6）**：`503 + Retry-After` + `queue_timeout` 事件；
  流中断先发错误帧再 `[DONE]`。
- 新增指标：`pacer_cancelled_total{reason}`、`pacer_stream_errors_total{stage}`、
  `pacer_accounting_violations_total{reason}`、`pacer_loop_errors_total{loop}`、
  `pacer_scheduler_stall_total`、`pacer_internal_errors_total`、
  `pacer_oldest_queue_wait_seconds`、`pacer_scheduler_stalled`。

## P1 加固说明（2026-11-23）

复核报告 P1 项的修复报告见 `runs/b-moe-20261117/pacer_p1_fix_report.md`。行为变化：

- **失败键可重试（M2）**：`failed`/`orphaned`/`cancelled` 的同 `X-Request-Id` 重新提交
  不再永久 409，而是删旧行重插（`attempt+1`，落库 + `/queue/status/{id}` 暴露）；
  `completed` 仍 409。终态行加 TTL（`PACER_TERMINAL_TTL_SECONDS`，默认 86400s）
  由后台循环清理；SQLite 首次启动会自动给旧库 `ALTER TABLE` 加 `attempt` 列
  （存量行默认 1，向后兼容）。
- **取消不再泄漏（M4）**：`cancel()` 把任务从 `_tasks` 移除（原先每个取消都永久留一个
  含完整 body 的 Task），失效堆条目在 `len(_heap) > 2*depth+64` 时重建；
  新增 gauge `pacer_tasks_tracked`、counter `pacer_heap_rebuilds_total`、
  事件 `heap_rebuild`。200 次取消后 `_tasks` 只剩真正的在飞/排队任务。
- **冷启动指标齐全（M8）**：`/metrics` 在零流量时也输出全部声明族——counter 为 0、
  gauge 为当前真实值（`pacer_gate_open=1`）、histogram 输出全 0 桶 + `+Inf` +
  `_sum=0` + `_count=0`；标签域（tier/mode/reason/stage/loop）预置 0 序列。
  启动时跑一次自检（`metrics_initialized` 事件，异常时 `warn(code=metrics_selfcheck_failed)`）。
- **failed / cancelled 语义拆分（M2/M7）**：新增行状态 `cancelled`（`mark_cancelled`），
  取消类路径（admin_delete / queue_timeout / client_disconnected / client_closed）
  不再写 `failed`；`pacer_cancelled_total{reason}` 由 `Scheduler.cancel()` 统一计数
  （每个取消恰好一次），`/queue/status/{id}` 对 `cancelled` 行给出 `cancel_reason`。
  引擎流错误仍是 `failed`（`pacer_stream_errors_total{stage="stream"}`）。
- 新增指标：`pacer_tasks_tracked`、`pacer_heap_rebuilds_total`、
  `pacer_retention_purged_total`；`pacer_cancelled_total` 的 reason 覆盖
  `admin_delete` / `client_disconnected` / `queue_timeout` / `client_closed`。

## 已知限制

- 单进程、单机；队列在内存中（SQLite 只做恢复与幂等），但调度逻辑集中在
  `queueing.py`，将来可替换为 Redis 后端而不动转发路径。
- **750ms 节奏地板不适用于短调用顺序链负载**（T9 实测）：当客户端是
  「N 条串行链、每条链 ~20 个 ~0.5s 调用」的 Agent 工作负载且 N > max_in_flight 时，
  队列会持续非空，750ms 地板把吞吐钳在 1.33/s（实测 369 次调用墙钟 278.85s，
  其中 267s 是节奏等待）。该场景建议 `PACER_PACE_MS=0~100`（实测同负载 76.9/85.3s）；
  750ms 的设计目标是「长文档批量齐发的首波 prefill 错峰」（T2/T3 场景），
  对短调用稳态流应调小或关闭。详见 TEST_REPORT.md T9 节的规格张力分析。
- 恢复排队的任务不会自动重放（原客户端连接已死），需重新提交同
  `X-Request-Id` 激活或 DELETE 清理。
- ETA 是启发式估计，引擎负载形态突变时误差会暂时增大（EWMA 会收敛）。
- 仅代理 chat/completions 与 completions；embeddings、audio 等端点未覆盖
  （可后续加入直通表）。
- 非流式请求支持但不统计 TTFT。
- **已修（E122）：放行后转发延迟 —— 「released but never forwarded」**。
  真实 DSH 负载下每轮 2/377 请求（2/2 轮稳定复现）：请求已放行（DB
  `release_ts` 落盘、`released` 事件置位、槽位已占），但 `forward()` 直到
  **179–180 s**（恰等于 DSH 自己的 `streamIdleTimeoutMs`）客户端超时断连才被
  调用；期间 `first_byte` 缺失、引擎空闲、无槽位泄漏 / 无停滞 / 无违规，
  单车道被卡 180 s、整轮墙钟 ×2.7。
  - **根因**：`wait_and_forward()` 的 `finally` 里
    `await asyncio.gather(waiter, disconnect)` 是**无界**等待；而
    `watch_disconnect()` 的取消若落在 Starlette
    `Request.is_disconnected()` 内部的 `anyio.CancelScope` 窗口里，会被 anyio
    **吞掉**（starlette 0.41.3 / anyio 4.8.0 下可稳定复现），watcher 继续轮询，
    gather 只能等它自然结束——而它只在客户端真正断开时才结束。
  - **修复后行为**：监督收尾改为有界（`cancel()` + `asyncio.wait(timeout=0.1)`），
    仍不退出者被 **detach 并记 `warn(code=supervisor_detached)`**，转发路径立即
    继续；watcher 每轮 poll 自带 ≤1 s 超时，并可用 `stop` 事件无条件退出（不再
    依赖取消送达）；新增独立看门狗：放行后 `PACER_FORWARD_STALL_SECONDS`
    （默认 5 s）内未进入 `forward()` → `forward_stall` 日志 +
    `pacer_forward_stalls_total{stage=watchdog}` + 按失败回收（`fail` +
    `complete`，不泄漏槽位）；`forward()` 入口记 `pacer_forward_start_delay_ms`
    （ms 分桶直方图），迟到且槽位已被回收时返回 `504 forward_stall` 而不重复记账。
  - **实测**：复现单测修复前红（8.7 s 客户端超时，日志与 E122 同形：release 后
    没有 `first_byte`、`e2e_ms≈0`）、修复后绿；真实引擎 9 次转发
    release→forward 平均 **3.33 ms**（7/9 ≤1 ms），`forward_stall` 0 次。
  - **残余风险**：若 `is_disconnected()` 吞掉取消且客户端连接**永不**断开，
    watcher 会成为游离任务继续以 0.5 s 轮询（不占槽位、不影响客户端，客户端一旦
    断开即退出）；`forward()` 与看门狗 5 s 判定同刻的极端时序可能多记一次
    `release_forward_delay`，但槽位只回收一次；若事件循环被单次 >5 s 的长阻塞卡住，
    看门狗可能误杀本来健康的请求（fail-fast 取向，可用
    `PACER_FORWARD_STALL_SECONDS` 上调）。详见
    `runs/b-moe-20261117/pacer_stall_fix_report.md`。
- **已修（P1/M2/M4/M8）**：同一幂等键在 `failed/orphaned/cancelled` 后可重试
  （`attempt` 计数 + 终态 TTL 清理）；`cancel()` 不再把任务留在 `_tasks`/堆里
  （`pacer_tasks_tracked` + 堆重建）；`/metrics` 冷启动即全部族有序列；
  客户端主动关流记 `cancelled(client_closed)` 而非 `failed`。
- **E127/S4（2026-11-23）：冷前缀感知的并发上限 + 冷/热 ETA**。S4 用 50 路
  **互不相同**的 8K 文档证明：50 × 9.4K = 470K 唯一前缀 token 超出 278K KV 池，
  前缀命中率从 96.66%（E118）掉到 **24.91%**，引擎由 decode-bound 变 **prefill-bound**
  （prefill 均值 ×9.9），16 个在飞请求里塞不下的部分变成引擎内部 `waiting=6`
  ——这一层 Pacer 的槽位上限看不见也管不住。修法两步：
  1. **准入**：gate 轮询顺带读 `vllm:prefix_cache_hits_total` /
     `prefix_cache_queries_total`，60 s 滚动 token 加权命中率 <0.60 连续 2 个窗口
     → `effective_max_in_flight = min(配置值, 12)`；>0.80 连续 2 个窗口恢复。
     `[0.60, 0.80]` 是滞回空档（命中率在阈值附近抖动不会频繁切换）。
     **已在飞请求不打断**，只影响新放行。
  2. **ETA**：冷模式下 `slot_time = prefill_est + decode_est`，
     `prefill_est = 估算 prompt token × (1 − 命中率) / prefill_rate`；深队列尾巴按
     `drain = min(在飞数/生命周期, prefill_rate/未命中token)` 排空（见上「ETA 公式」）。
  实测（离线复算 + mock 引擎）：S4 位置 35 的 ETA 从 **330.8 s** 降到 **47.2 s**，
  相对实测 52.7 s 的误差从 **527%** 降到 **10.5%**；热前缀场景的公式与行为逐位未改。
  回退开关：`PACER_COLD_ADAPT_ENABLED=false`（单变量，改完即回到旧行为）。
  详见 `runs/b-moe-20261117/pacer_cold_prefix_fix_report.md`。
  - **残余风险**：命中率信号来自引擎计数器，Pacer 只看得到**整体**命中率（不看
    单个请求）；若引擎是多实例/多 engine 标签，会按各 label 求和后判定；进入冷模式
    最少需要 2 个窗口（默认 2 min），突发初期的头 1–2 分钟仍按 16 槽放行；冷模式
    期间 `effective_max_in_flight` 只在 `in_flight` 自然降到 12 以下后才真正生效
    （不打断在飞）；若 `ewma_lifetime` 尚未收敛（启动即冷），冷 ETA 的 drain 上限
    会被 prefill 速率接管，倾向于**低估**深队列等待。
- **尚未修复（复核报告 P1 剩余项）**：`pacer_orphaned_total` /
  `pacer_recovered_total` / `pacer_recovered_depth` / `pacer_loop_beat_age_ms`
  等指标族仍未补齐（M7 的其余部分：`pacer_cancelled_total{reason}` 已完整）；
  持久化仍在放行路径与首个 chunk 之前（M10/M11）；`_peek` 仍只按 `tier`
  判失效（M13，reattach 可能留下旧堆条目）；监听地址无护栏、管理端点无鉴权
  （M14）。Minor 项（m1–m16）除 P0/P1 顺带覆盖者外均未修改。

## 测试

```bash
python -m pytest tests/test_unit.py -q     # mock 引擎单测（不碰 GPU；含 E122 转发停顿回归 3 项 + P1/M2 3 项）
python -m pytest tests/t10_race.py -q      # P0 竞态/记账/循环监护 + P1/M4 2 项（mock 级）
python -m pytest tests/t12_fault.py -q     # P0 故障语义（413/503/流错误/就绪/DB 失败）+ P1/M7/M8 2 项
python -m pytest tests/t13_security.py -q  # P0 优先级头防伪造
python -m pytest tests/t14_cold_prefix.py -q  # E127/S4 冷前缀：cap 12/16 切换 + 防抖 + 冷/热 ETA
python tests/t1_smoke.py                    # T1–T9 需真实引擎 127.0.0.1:6017
...                                          # 严格按 T1→T9 顺序串行
```

四个 mock 级文件合计 **42 项**（P0 后 35 项 + P1 新增 7 项：M2×3、M4×2、M7/M8×2）；
加上 E127/S4 的 `tests/t14_cold_prefix.py` **13 项**，五个 mock 级文件合计 **55 项**：

| 文件 | 项数 | 覆盖 |
|---|---|---|
| `test_unit.py` | 16 | R1–R8 + E122 + P1/M2/M4 |
| `t10_race.py` | 8 | P0 竞态/记账/循环监护 |
| `t12_fault.py` | 10 | P0/P1 故障语义 |
| `t13_security.py` | 8 | 优先级头防伪造 |
| `t14_cold_prefix.py` | **13（新）** | 冷前缀检测（40%→12 槽、85%→16 槽）、滞回防抖（0.55/0.65/0.70 抖动 0 次切换）、`PACER_COLD_ADAPT_ENABLED=false` 回退、`cold_metrics_unavailable` 降级、`local_compute` 预填速率来源、不打断在飞、S4 位置 35 的冷/热 ETA 对比、热公式逐位回归、配置解析 |

`t14` 里两个子进程级用例的时长约 20 s（窗口被压到 1.0–1.5 s）；其余 10 项纯内存，
用合成时钟驱动 `ColdPrefixMonitor`，**无 sleep**、确定性。

> 注意：`tests/t1_smoke.py` 会用默认 `PACER_PORT=6020` 再起一个 Pacer 实例。
> 若 6020 上已有生产实例在跑，请用 `PACER_PORT=<空闲端口>` 启动子进程并把
> `harness.PACER` 指到该端口（P1 验证脚本 `_run_t1_p1.py` 即此做法），
> 避免与生产实例抢端口。

结果与证据见 `TEST_REPORT.md` 与 `evidence/`（P1 证据在 `evidence/p1_fix/`）。
