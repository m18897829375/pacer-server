# Pacer 验收测试报告（T1–T9）

- 日期：2026-11-22
- 实现：`workspace/pacer/pacer/`（Python 3.11 / asyncio / FastAPI，9 个文件约 900 行含注释空行）
- 引擎：vLLM 0.31.0 @ AutoDL RTX 3090（`westd:31594`），模型 `moe-a3b`，
  `max-num-seqs 16`、`max-num-batched-tokens 8192`、prefix caching 开、KV 池 277,984
- Pacer：`127.0.0.1:6020`，默认 `max_in_flight=12`、`pace_ms=750`、`aging=60s`、
  `kv_high=0.80`、`kv_low=0.70`、length_routing 开
- 证据根目录：`workspace/pacer/evidence/t<N>/`（日志、采样 TSV、bench JSONL、result.json）

## 总览

| # | 测试 | 结果 | 关键实测 |
|---|---|---|---|
| U | mock 引擎单元测试（9 项：R1–R6、幂等、恢复、主动断连回归） | ✅ 9/9 | `tests/test_unit.py` |
| T1 | 透传冒烟 | ✅ PASS | TTFT 增量 -0.051s（<50ms）；SSE 39 块 0.212s 展开；models 一致 |
| T2 | 并发上限 | ✅ PASS | running 峰值 **12**、waiting 0、队列峰值 **12**、24/24 成功 0 错误 |
| T3 | 节奏放行 | ✅ PASS | 前 12 immediate；后 12 paced，间隔 **0.746–0.753s**（≥0.700） |
| T4 | 老化 | ✅ PASS | 20→10 @10.4s、10→0 @20.4s（aging=10s）；排队 20.5s 后完成，无饿死 |
| T5 | KV 安全阀 | ✅ PASS | KV 0.0877>0.05 闭闸停放行；回落 <0.03 自动开闸；11/11 完成 |
| T6 | priority 注入（改引擎+回滚） | ✅ PASS | 探针 p0 TTFT **4.28s** vs p20 **30.24s**（×7.1）；diff 1增0删；回滚 cmp/md5 一致 |
| T7 | fail-open + 重启恢复 | ✅ PASS | kill 后直连 0.68s 成功；4 个 queued 按原档 20 重排；released→orphaned |
| T8 | 队列可观测 | ✅ PASS | 字段齐全；两轮 ETA 中位相对误差 **1.8% / 5.0%**（≤30%），p90 3.7% / 8.6% |
| T9 | 长文档 16 路回放 | ⚠️ **4/5 通过，墙钟未达标** | finish 16/16、running≤12、waiting 0、TTFT p99 **0.92s** ✅；墙钟 **278.85s**（限 89.23s）❌ |

## T1 透传冒烟（PASS）

- 方法：经 Pacer 与直连各调 `/v1/models` 及同一 chat（~100 tokens 输入 / 64 输出），两侧预热后各测 2 次取最优。
- `/v1/models`：内容一致（vLLM 每次响应随机生成 `permission[].id`，归一化后逐字段相等，模型 `moe-a3b` 在列）。
- TTFT：直连 0.695s vs 经 Pacer 0.644s，增量 **-0.051s**（Pacer 附加延迟 <50ms ✅）。
- SSE：39 个内容块在 0.212s 内逐块到达（非整段缓冲）✅；usage 完整（53/41 tokens）。
- 证据：`evidence/t1/result.json`

## T2 并发上限（PASS）

- 方法：`bench_moe_concurrency.py --base http://127.0.0.1:6020 --concurrency 24 --stagger-ms 0 --input-tokens 8000 --max-tokens 256 --task-tail-long --requests-per-concurrency 24`，0.7s 引擎采样 + 100ms Pacer 队列采样。
- 引擎 `num_requests_running` 峰值 **12**（≤12 ✅）、waiting 峰值 0、KV 峰值 3.9%（共享前缀）。
- Pacer 队列峰值 **12**、在飞峰值 **12**；放行 12 immediate + 12 paced。
- bench：24/24 成功、0 错误、墙钟 16.07s。
- 证据：`evidence/t2/{result.json,metrics.tsv,queue.jsonl,bench.jsonl,requests.jsonl,pacer.log}`

## T3 节奏放行（PASS）

- 方法：解析 T2 的 Pacer 放行日志。
- 前 12 路全部 `mode=immediate`；第 13–24 路全部 `mode=paced`。
- 相邻 paced 放行间隔（11 个样本）：**0.746 / 0.750 / 0.753 / 0.750 / 0.750 / 0.746 / 0.750 / 0.751 / 0.752 / 0.750 / 0.750 s**，全部 ≥0.700s（750ms − 50ms 容差）✅。
- 证据：`evidence/t3/result.json`（源数据 `evidence/t2/pacer.log`）

## T4 老化（PASS）

- 配置：`PACER_AGING_SECONDS=10`。12 个独立前缀 p0 长请求（8K/256）占满 + 1 个 p20 排队 + 48 个 p0 后续压上。
- 日志升档事件：**20→10 @入队后 10.4s、10→0 @20.4s**（1s 扫描粒度）；p20 排队 20.5s 后放行完成；60 个 p0 全部完成，无饿死。
- 升档后保留原入队时间戳参与新档 FIFO（升到 0 档即排最前）——这是无饿死的关键。
- 证据：`evidence/t4/{result.json,pacer.log}`

## T5 KV 安全阀（PASS）

- 配置：`PACER_KV_HIGH=0.05, PACER_KV_LOW=0.03`（空载≈0，人为压低）。
- 8 个独立前缀 8K/256 负载 → KV 升到 0.0877 → `gate_close`（越限 0.05）→ 放行停止、3 个新请求排队；负载结束 KV 归零 → `gate_open`（<0.03）→ 排队请求放水完成。闭闸期间无任何放行事件。11/11 完成。
- 测后 Pacer 以默认配置重启（kv_high 回 0.80）。
- 证据：`evidence/t5/{result.json,pacer.log}`

## T6 priority 注入（PASS；唯一改引擎配置的测试，已回滚）

- ① `cp -a` 备份 → sed 插入 `--scheduling-policy priority \` → **diff 1 增 0 删** → kill 重启（~60s）→ `/health` 200 + 存活进程 cmdline 含该 flag（证据留存）。
- ② 经 Pacer（`MAX_IN_FLIGHT=32, PACE_MS=50`，不在 Pacer 侧排队）发 **20 个 p20 长请求**（8K/256 独立前缀，16 跑 + 4 真排队，对齐 E119 阶梯实验协议），1.6s 后发 p20 探针与 p0 探针（~100/64）：
  - **p0 探针 TTFT 4.28s**（越过 16 个排队 p20 先行准入）
  - **p20 探针 TTFT 30.24s**（排到队尾）——比值 **×7.1**
  - 对照 E119 同机基线：3.50s vs 29.60s（×8.5），方向与量级一致 ✅
  - `num_preemptions` 增量 0（vLLM 0.31 的 priority 只改准入顺序、不抢占——与 E119 结论一致，属预期）
  - Pacer 注入机制：放行时加 `X-Vllm-Priority: <档位>` 头（vLLM 0.31 `serving.py` 头优先于 body priority 字段，已核实源码）
- ③ 回滚：kill → `cp -a` 恢复 + **`cmp` 逐字节一致** → 重启 → `/health` 200 + cmdline 无 priority 残留 + md5 回到 **`1ed43ab53ba1038aeb500dff6fd2d828`**（与测试前一致）。
- 首次执行曾因协议错误失败（16 长请求 + 等槽满后才发探针 → 引擎等待队列为空，优先级无对象可排，p0 21.98s vs p20 22.60s）；查阅 vLLM 调度器源码与 E119 报告后改为上述阶梯协议复测通过。两轮证据均保留。
- 证据：`evidence/t6/{result.json,metrics.tsv,pacer.log}`、远端 `/tmp/t6_remote.sh`

## T7 fail-open + 重启恢复（PASS）

- 12 在飞（独立前缀 8K/256）+ 4 排队（p20，rid t7-q1..q4）时 `taskkill /F` Pacer。
- 客户端直连引擎：成功，TTFT 0.68s（fail-open 路径可用）。
- 同库重启：4 个排队任务按**原档 20** 重新入队（`recovered`，需同 X-Request-Id 重提交激活或 DELETE 清理）；12 个 released 任务标记 **orphaned**，不重复执行。
- `DELETE /queue/{id}` 清理恢复任务 ✅。
- 证据：`evidence/t7/{result.json,pacer1.log,pacer2.log}`

## T8 队列可观测（PASS）

- T2 形负载进行中 200ms 轮询 `/queue/status` 与 `/queue/status/{id}`。
- 字段齐全：各档深度、在飞数、近 60s 放行速率、KV 阀状态（开/闭 + 当前值 + 阈值 + degraded）；单任务：档位、状态、位置、已等待、ETA。
- ETA 模型（与调度器同构的递归式）：第 k 次放行需要第 k 个空槽（当前空槽 + 按在飞任务
  流式进度预测的完成序列），且相邻放行满足 `release_k ≥ release_{k-1} + pace_ms` 的节奏地板；
  `eta(1) = max(slot_time(1), 陈旧 tick)`，`eta(k) = max(slot_time(k), eta(k-1) + pace)`；
  在飞任务剩余时间用**自身实测 decode 速率**（已服务 chunk 数 × 实测速率）与实测完成长度
  （EWMA，不盲信 max_tokens）估计。
- 两轮复测（最终代码）：**中位相对误差 1.76% / 5.04%，p90 3.7% / 8.6%**（判定 ≤30% ✅）。
- 证据：`evidence/t8/{result.json,samples.json}`

## T9 长文档实战回放（**墙钟未达标**，其余 4 项通过）

- 方法：复用 d18 基建——新建 profile `dsh-moe-lab-pacer`（仅 baseURL 6017→6020，原 profile 未动）、任务文件复制为 `task-pacer-test-{a..p}.txt`、驱动改自 `run_d18_paced.ps1`（客户端 **lockstep 齐发**、pace 全由 Pacer 负责、12 上限 + 750ms 节奏）、0.7s 引擎采样内置。
- 结果（证据 `runs/b-moe-20261117/pacer_t9/` + `evidence/t9-dsh-literal/`）：

| 判据 | 阈值 | 实测 | 判定 |
|---|---|---|---|
| finish_ok | 16/16 | **16/16** | ✅ |
| running 峰值 | ≤12 | **12** | ✅ |
| waiting 峰值 | ≈0（对照 lockstep 基线 9） | **0**（326 个采样点全 0） | ✅ |
| TTFT p99 | ≤3s（对照 8.52s） | **0.921s**（p50 0.156s，369 个请求） | ✅ |
| 总墙钟 | ≤89.23s（74.36×1.2） | **278.85s** | ❌ |

### 墙钟根因（算术层面不可避免，非实现缺陷）

- 本次回放共 **369 次 LLM 调用**（16 车道 × ~23 次串行调用），放行模式 **immediate 14 次 / paced 355 次**。
- R2 的硬性节奏地板（队列非空时相邻放行 ≥750ms）使放行速率上限 = 1.33/s：
  **355 × 0.75s = 266s + 首波与启动 ~13s ≈ 278s**，与实测 278.85s 完全吻合。
- 队列钉死在深度 15（16 车道 × 各 1 个在途调用，全部积压在 Pacer 队列），在飞数仅 ~1–4
  （调用本身很快：e2e p50 0.47s，前缀缓存热），**750ms 地板成为全程唯一瓶颈**，12 槽上限反而从未成为约束。
- 数学证明该矛盾是**规格内部的**：T3 要求「第 13 路起相邻放行 ≥700ms」（369 次放行若按此 ⇒ ≥267s），
  而 T9 要求同一工作负载墙钟 ≤89.2s。两者对「每次排队放行都打 750ms 节拍」这一规则不可兼得。
  基线 74.36s 对应平均放行 4.5/s，是节奏地板速率（1.33/s）的 3.4 倍。
- d18 基线的「750ms 错峰」只作用于 **16 次车道启动**（之后每路 ~21 次调用直连引擎），
  而 Pacer 把 750ms 作用在**每一次请求放行**上——这是墙钟差异的本质。
- 修复建议（不动判定标准的前提下留待决策）：
  1. **按负载类型配 pace**：顺序链式 Agent 负载用 `pace_ms=0~100`（T9-B 对照实测见下）；
     长文档批量齐发（R2 的设计目标场景）保留 750ms。
  2. **仅在引擎饱和时 pacing**（`in_flight == max_in_flight` 才有节奏；有空位即放）——
     注意：该规则下 T3 的「第 13 路起 ≥700ms」判定会失败（T2 的 13–24 路将随完成事件 ~0.1–0.3s 放出），
     即 T3/T9 无法被同一局部规则同时满足，需要规格层面取舍。
  3. **首波后关闭节奏**（只对 queue 形成后的前 N 次放行打节拍）。

### T9-B 合成对照（证明瓶颈是节奏地板而非引擎/上限）

16 线程 × 23 次串行调用（~370 次、12K tokens/次、max_tokens 64）复刻 T9 负载形状：

| pace_ms | 墙钟实测 | 节奏地板理论下限（356×pace） | 结论 |
|---|---|---|---|
| 0 | **76.9s** | 0s | 仅 12 槽上限约束，与 74.36s 直连基线持平（+3.4%） |
| 100 | **85.3s** | 35.6s | 节奏开销开始显现；仍 <89.23s 的 T9 墙钟线 |
| 750（T9 实录） | 278.85s | 267s | 节奏地板 ≈ 全程 96% |

对照含义：同负载下 pace 0→100→750 的墙钟 76.9→85.3→278.85s，
证明 T9 墙钟超支**完全由 R2 的 750ms 放行地板造成**，与引擎速度、12 槽上限均无关。
T9 的引擎侧目标（waiting 0、running ≤12、TTFT p99 0.92s）在 750ms 下全部达成且优于基线。

## 测试中发现并修复的问题

| # | 问题 | 性质 | 修复 |
|---|---|---|---|
| 1 | 重复 X-Request-Id 返回 500（`_err()` 参数名 `status` 冲突） | **实现 bug** | 改名 `existing_status`，单测覆盖 |
| 2 | **流式 finalize 被 Starlette 取消作用域吞掉**：Node/undici 在 [DONE] 后立刻主动关连接 → 生成器 finally 中的 `sched.complete()` 被取消 → 在飞数永久泄漏 → Pacer 死锁（T9 首跑全灭） | **实现 bug（严重）** | finalize 改为独立 asyncio 任务（`evidence/t9/` 首跑日志 + 回归单测 `test_stream_finalize_on_proactive_client_close`） |
| 3 | ETA 估计器三轮迭代：① 先验常数版首波误差 ~40%；② Windows 粗粒度时钟下同档任务 `enqueue_ts` 完全相等 → `position()` 严格小于漏数、跟队任务位置错一位；③ 「陈旧 tick」bug——队列饥饿后首个放行由空槽触发而非节拍，旧公式把 ETA 报成 ~0 | 估计精度/正确性 | 递归 ETA（空槽序列 × 节奏地板，与调度器同构）+ `seq` 全序 tiebreak + 每任务实测 decode 速率与完成长度 EWMA；两轮复测中位 1.8%/5.0% |
| 4 | T1 models 逐字节不等（vLLM 随机 permission id）、TTFT 受前缀缓存顺序污染 | 测试设计 | 归一化 volatile 字段；预热 + 双侧各取最优 + 单边判定 |
| 5 | T4/T7 首版共享前缀 → prefix cache 坍缩，排队场景不成立 | 测试设计 | `make_variant_prompt`（唯一前缀）+ 显式 p0 + 深 backlog |
| 6 | 复跑时残留 db/log → 409 误判 | 测试基建 | `PacerProc(fresh=True)` 默认清库清日志（T7 显式 `fresh=False`） |
| 7 | T6 首版协议（16 长请求 + 槽满后发探针）无法体现优先级 | 测试设计 | 对齐 E119 阶梯协议（20 长 + 1.6s 后探针，让引擎等待队列非空） |
| 8 | t9_analyze 读 PowerShell UTF-8 BOM 报错 | 测试基建 | `utf-8-sig` |

## 引擎最终状态确认

- `/health` **200**（每次测试后核验，最终态见 T6 回滚段）
- `start_moe.sh` md5：**`1ed43ab53ba1038aeb500dff6fd2d828`**，与测试前逐字节一致
  （T6 期间 `cp -a` 备份/恢复 + `cmp` 校验；e117/e119 两份基线备份同 md5）
- 存活进程 cmdline 无 `--scheduling-policy` 残留（生产 FCFS、16 档，与测试前一致）
- 引擎 running/waiting/KV 均为 0（每次测试前置 IDLE 断言 + 最终核验）
- 本地 DSH profile `dsh-moe-lab` 未被修改（T9 用的是新建副本 `dsh-moe-lab-pacer`）
