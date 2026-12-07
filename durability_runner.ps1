#requires -Version 5.1
<#
.SYNOPSIS
    Pacer 72 小时耐久跑（soak test）运行器 —— 观察性运行，不改 Pacer 代码/配置，不动引擎。

.DESCRIPTION
    负载模型（单卡串行，除每小时一次 c16 突发外不产生额外引擎压力）：
      * 浸泡（soak）：每 30 s 一个短请求（约 250 tokens 输入 / max_tokens 64），经 Pacer 6020，
        带唯一 X-Request-Id。24 h = 2880 请求，平均负载 < 1%。
      * 突发（burst）：每小时整点一次 c16 bench
        （bench_moe_concurrency.py --base 6020 --concurrency 16 --input-tokens 8000
          --max-tokens 256 --task-tail-long --requests-per-concurrency 48）。
      * 断连风暴（storm，M4 验证）：每 6 h 一轮，50 个流式请求在首字节后主动 RST 断开，
        30 s 后检查 in_flight 归零 + RSS 趋势（Pacer 未暴露 _tasks 堆大小，见 M4 遗留）。
      * 每小时采集：/metrics 全文快照、/readyz、/queue/status、进程 RSS、pacer.db 大小、
        in_flight/queue_depth、stall/violation/loop_error/cancelled/failed 计数、
        近一小时放行延迟（wait_ms）与 TTFT 分布（从 pacer.log 解析）。

    暂停旗标（durability.pause）：
      文件存在 = 跳过「突发」与「断连风暴」（浸泡流量照常继续），供主代理做关键实验时使用；
      删除文件即恢复。整点被跳过的突发会被记为 pending，在旗标解除后（同一整点内，
      追平窗口默认 50 min）补偿执行一次，保证「每小时恰好一次 c16 突发」的节拍。

    容错：
      * 单个请求/整轮突发失败：记录并继续（不中断 72 h）。
      * Pacer 进程死亡：记 CRITICAL + 重启一次（等 10 s），再次死亡则写 FATAL 并退出运行器。
      * 引擎不可达 > 5 min：暂停浸泡（突发/风暴同样跳过），恢复后自动继续。
      * 停止旗标（durability.stop）：正常退出（写 runner_stop 事件）。

    输出（全部在 pacer/evidence/durability/）：
      durability.log                 结构化 JSONL 事件（每个 soak/burst/storm/采集/故障都有一行）
      durability.state.json          实时状态（PID、计数、下次到期时间），供每日检查
      hourly/metrics-YYYYMMDD-HH.prom    /metrics 全文快照
      hourly/status-YYYYMMDD-HH.json     就绪/队列/RSS/DB/计数增量/延迟分布 汇总
      bursts/YYYYMMDD-HH-c16.jsonl        bench 聚合行
      bursts/YYYYMMDD-HH-c16-requests.jsonl  每请求明细
      bursts/YYYYMMDD-HH-c16.summary.json 突发期间引擎/Pacer 采样与峰值
      soak/soak-YYYYMMDD.jsonl        每个浸泡请求一行
      storms/YYYYMMDD-HH-storm.json   断连风暴结果

.EXAMPLE
    powershell -NoProfile -ExecutionPolicy Bypass -File pacer\durability_runner.ps1
    powershell -NoProfile -ExecutionPolicy Bypass -File pacer\durability_runner.ps1 -HoursToRun 1 -SkipStormOnStart
#>
[CmdletBinding()]
param(
    [string]$PacerBase             = 'http://127.0.0.1:6020',
    [string]$EngineBase            = 'http://127.0.0.1:6017',
    [string]$Root                  = 'C:\Users\ASUS\Desktop\workspace',
    [string]$PacerDir              = 'C:\Users\ASUS\Desktop\workspace\pacer',
    [string]$OutDir                = 'C:\Users\ASUS\Desktop\workspace\pacer\evidence\durability',
    [string]$PythonExe             = 'C:\Users\ASUS\AppData\Local\Programs\Python\Python311\python.exe',
    [int]$SoakIntervalSeconds      = 30,
    [int]$BurstConcurrency         = 16,
    [int]$BurstRequests            = 48,
    [int]$BurstInputTokens         = 8000,
    [int]$BurstMaxTokens           = 256,
    [int]$CatchupWindowMinutes     = 60,
    [int]$StormEveryHours          = 6,
    [int]$StormConnections         = 50,
    [int]$StormCheckSeconds        = 30,
    [string]$MarkSlotDone          = '',
    [int]$EngineDownSuspendSeconds = 300,
    [int]$HoursToRun               = 72,
    [int]$ExitAfterMinutes         = 0,
    [switch]$SkipStormOnStart,
    [switch]$SkipInitialCollection
)

$ErrorActionPreference = 'Continue'
Add-Type -AssemblyName System.Net.Http | Out-Null
Add-Type -AssemblyName System.Core   | Out-Null

# ============================ 路径与全局状态 ============================
$script:Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$script:OutDir    = $OutDir
$script:HourlyDir = Join-Path $OutDir 'hourly'
$script:BurstDir  = Join-Path $OutDir 'bursts'
$script:SoakDir   = Join-Path $OutDir 'soak'
$script:StormDir  = Join-Path $OutDir 'storms'
foreach ($d in @($OutDir, $script:HourlyDir, $script:BurstDir, $script:SoakDir, $script:StormDir)) {
    if (-not (Test-Path $d)) { New-Item -ItemType Directory -Path $d -Force | Out-Null }
}
$script:DurabilityLog = Join-Path $OutDir 'durability.log'
$script:StateFile     = Join-Path $OutDir 'durability.state.json'
$script:PauseFlag     = Join-Path $PacerDir 'durability.pause'
$script:StopFlag      = Join-Path $PacerDir 'durability.stop'
$script:SummaryFile   = Join-Path $OutDir 'durability_summary.json'
$script:PacerLogFile  = Join-Path $PacerDir 'logs\pacer.log'
$script:PacerDbPath   = Join-Path $PacerDir 'pacer.db'
$script:PacerStdout   = Join-Path $OutDir 'pacer-stdout.log'
$script:PacerStderr   = Join-Path $OutDir 'pacer-stderr.log'
$script:RunnerOut     = Join-Path $OutDir 'runner.stdout.log'
$script:RunnerErr     = Join-Path $OutDir 'runner.stderr.log'
$script:RestartCmd    = Join-Path $OutDir 'restart_pacer.cmd'

$script:StartTime  = Get-Date
$script:StartUnix  = 0.0
$script:LastCollectTs = 0.0
$script:PrevCounters  = @{}
$script:Counters = [ordered]@{
    soak_ok = 0; soak_fail = 0; soak_skipped = 0
    burst_ok = 0; burst_fail = 0; burst_skipped = 0
    storm_ok = 0; storm_fail = 0
    collections = 0
    pacer_restarts = 0
    engine_down_events = 0
    pause_transitions = 0
}
$script:PacerPid    = 0
$script:PauseActive = $null      # $null = 状态未初始化
$script:EngineOk    = $true
$script:EngineDownSince = $null
$script:SoakSuspended = $false
$script:PendingSlot    = $null
$script:PendingSlotIso = $null
$script:LastSlot       = $null
$script:LastCollectSlot = $null
$script:NextSoakAt     = $null
$script:NextStormAt    = $null
$script:BurstRunning   = $false
$script:EchoConsole    = $true

# 短请求提示词：约 250 tokens（中文约 1.6 字符 ≈ 1 token）
$script:SoakFiller = '发票是企业经营活动中记录交易的核心凭证，包含发票号、金额、税额、购买方与销售方等关键字段，需要被准确识别和抽取。'
$script:SoakPrompt = ''

# ============================ 基础工具 ============================
function UnixNow { return [double]([DateTime]::UtcNow - [DateTime]'1970-01-01T00:00:00Z').TotalSeconds }
function IsoNow  { param($T) if (-not $T) { $T = Get-Date }; return $T.ToString('o') }

function Append-Line {
    param([string]$Path, [string]$Line)
    [System.IO.File]::AppendAllText($Path, $Line + "`r`n", $script:Utf8NoBom)
}

function Save-Json {
    param([string]$Path, $Object)
    $json = $Object | ConvertTo-Json -Depth 10
    [System.IO.File]::WriteAllText($Path, $json, $script:Utf8NoBom)
}

function Emit {
    param([string]$Event, [hashtable]$Fields = @{})
    $rec = [ordered]@{ ts = (UnixNow); iso = (IsoNow); event = $Event; pid = $PID }
    foreach ($k in $Fields.Keys) { $rec[$k] = $Fields[$k] }
    Append-Line -Path $script:DurabilityLog -Line ($rec | ConvertTo-Json -Depth 10 -Compress)
    if ($script:EchoConsole) {
        $extra = ''
        if ($Fields.ContainsKey('note')) { $extra = ' :: ' + $Fields['note'] }
        elseif ($Fields.ContainsKey('error')) { $extra = ' :: ' + $Fields['error'] }
        Write-Host ('[{0}] {1}{2}' -f $rec.iso, $Event, $extra)
    }
}

function Pct {
    param($Values, [double]$P)
    $arr = @()
    foreach ($v in @($Values)) { if ($null -ne $v) { $arr += [double]$v } }
    if ($arr.Count -eq 0) { return $null }
    $arr = @($arr | Sort-Object)
    $idx = [int][math]::Ceiling($P * $arr.Count) - 1
    if ($idx -lt 0) { $idx = 0 }
    if ($idx -ge $arr.Count) { $idx = $arr.Count - 1 }
    return [math]::Round([double]$arr[$idx], 3)
}

function Get-Hist {
    param($Values, $Edges)
    $arr = @()
    foreach ($v in @($Values)) { if ($null -ne $v) { $arr += [double]$v } }
    $out = @()
    foreach ($e in $Edges) { $out += [ordered]@{ le = $e; count = @($arr | Where-Object { $_ -le $e }).Count } }
    $out += [ordered]@{ le = '+Inf'; count = $arr.Count }
    return $out
}

# ---------------- HTTP（共享客户端，避免 72 h 端口耗尽） ----------------
function Get-Http {
    param([string]$Url, [int]$TimeoutSec = 10)
    $sw = [Diagnostics.Stopwatch]::StartNew()
    try {
        $client = New-Object System.Net.Http.HttpClient
        $client.Timeout = [TimeSpan]::FromSeconds($TimeoutSec)
        $resp = $client.GetAsync($Url).GetAwaiter().GetResult()
        $body = $resp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        $code = [int]$resp.StatusCode
        $resp.Dispose(); $client.Dispose()
        $sw.Stop()
        return [pscustomobject]@{ Ok = ($code -ge 200 -and $code -lt 300); Status = $code; Body = $body; Ms = $sw.ElapsedMilliseconds; Error = $null }
    } catch {
        $sw.Stop()
        return [pscustomobject]@{ Ok = $false; Status = 0; Body = ''; Ms = $sw.ElapsedMilliseconds; Error = $_.Exception.Message }
    }
}

function Get-Json {
    param([string]$Url, [int]$TimeoutSec = 10)
    $r = Get-Http -Url $Url -TimeoutSec $TimeoutSec
    if (-not $r.Ok -or [string]::IsNullOrWhiteSpace($r.Body)) { return $null }
    try { return ($r.Body | ConvertFrom-Json) } catch { return $null }
}

# ---------------- Prometheus 文本解析 ----------------
function Parse-Metrics {
    param([string]$Text)
    $m = @{}
    foreach ($line in ($Text -split "`n")) {
        $l = $line.Trim()
        if ($l -eq '' -or $l.StartsWith('#')) { continue }
        if ($l -match '^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+(\S+)$') {
            $name = $matches[1]; $labels = $matches[2]; $raw = $matches[3]
            $val = 0.0
            if (-not [double]::TryParse($raw, [System.Globalization.NumberStyles]::Float, [System.Globalization.CultureInfo]::InvariantCulture, [ref]$val)) { continue }
            $key = $name + $labels
            if ($m.ContainsKey($key)) { $m[$key] = $m[$key] + $val } else { $m[$key] = $val }
        }
    }
    return $m
}

function Metric-Sum {
    param($Metrics, [string]$Name)
    if ($null -eq $Metrics) { return $null }
    $sum = 0.0; $found = $false
    foreach ($k in $Metrics.Keys) {
        if ($k -eq $Name -or $k.StartsWith($Name + '{')) { $sum += $Metrics[$k]; $found = $true }
    }
    if (-not $found) { return $null }
    return [math]::Round($sum, 4)
}

# ---------------- 进程 / 文件 ----------------
function Get-PacerPid {
    try {
        $c = Get-NetTCPConnection -LocalPort 6020 -State Listen -ErrorAction Stop | Select-Object -First 1
        if ($c) { return [int]$c.OwningProcess }
    } catch { }
    foreach ($p in @(Get-Process -Name python, python3, pythonw -ErrorAction SilentlyContinue)) {
        try {
            $cmd = (Get-CimInstance Win32_Process -Filter "ProcessId=$($p.Id)" -ErrorAction Stop).CommandLine
            if ($cmd -and $cmd -match '-m pacer') { return [int]$p.Id }
        } catch { }
    }
    return 0
}

function Get-ProcStat {
    param([int]$ProcId)
    if ($ProcId -le 0) { return $null }
    $p = Get-Process -Id $ProcId -ErrorAction SilentlyContinue
    if (-not $p) { return $null }
    return [pscustomobject]@{
        pid          = $p.Id
        rss_mb       = [math]::Round($p.WorkingSet64 / 1MB, 2)
        private_mb   = [math]::Round($p.PrivateMemorySize64 / 1MB, 2)
        handles      = $p.HandleCount
        threads      = $p.Threads.Count
        cpu_s        = if ($p.CPU) { [math]::Round([double]$p.CPU, 2) } else { $null }
        start_time   = try { ([datetime](Get-CimInstance Win32_Process -Filter "ProcessId=$ProcId").CreationDate).ToString('o') } catch { $null }
    }
}

function Get-DbStat {
    $r = [ordered]@{ db_bytes = $null; wal_bytes = $null; shm_bytes = $null; db_path = $script:PacerDbPath }
    if (Test-Path $script:PacerDbPath) { $r.db_bytes = (Get-Item $script:PacerDbPath).Length }
    if (Test-Path ($script:PacerDbPath + '-wal')) { $r.wal_bytes = (Get-Item ($script:PacerDbPath + '-wal')).Length }
    if (Test-Path ($script:PacerDbPath + '-shm')) { $r.shm_bytes = (Get-Item ($script:PacerDbPath + '-shm')).Length }
    return $r
}

# ---------------- pacer.log 解析（按 ts 过滤一小时窗口） ----------------
function Get-PacerEvents {
    param([double]$SinceTs)
    $res = [pscustomobject]@{ exists = $false; total = 0; window = @(); error = $null }
    if (-not (Test-Path $script:PacerLogFile)) { $res.error = 'pacer.log not found'; return $res }
    $res.exists = $true
    try {
        # Pacer 以 append 方式一直持有写句柄：必须用 FileShare.ReadWrite 打开，否则共享冲突
        $fs = New-Object System.IO.FileStream($script:PacerLogFile, [System.IO.FileMode]::Open, [System.IO.FileAccess]::Read, [System.IO.FileShare]::ReadWrite)
        $sr = New-Object System.IO.StreamReader($fs, [System.Text.Encoding]::UTF8)
        $content = $sr.ReadToEnd()
        $sr.Close(); $fs.Close()
        $lines = $content -split "`r?`n"
    } catch {
        $res.error = $_.Exception.Message
        return $res
    }
    $res.total = $lines.Count
    $want = @()
    foreach ($line in $lines) {
        if ($line.Length -lt 10) { continue }
        if ($line -match '"ts":\s*([0-9]+\.[0-9]+)') {
            if ([double]$matches[1] -ge $SinceTs) { $want += $line }
        }
    }
    $objs = @()
    foreach ($line in $want) {
        try { $objs += ($line | ConvertFrom-Json) } catch { }
    }
    $res.window = $objs
    return $res
}

function Get-PacerStartupInfo {
    param($Events)
    $last = $null
    foreach ($e in $Events) { if ($e.event -eq 'startup') { $last = $e } }
    return $last
}

# ============================ 暂停旗标 ============================
function Test-PauseFlag {
    $active = Test-Path $script:PauseFlag
    if ($null -eq $script:PauseActive) {
        $script:PauseActive = $active
        return $active
    }
    if ($active -ne $script:PauseActive) {
        $script:PauseActive = $active
        $script:Counters.pause_transitions++
        if ($active) {
            Emit -Event 'pause_flag_on' -Fields @{
                note = '检测到 durability.pause：跳过突发与断连风暴，浸泡流量继续'
                flag = $script:PauseFlag
            }
        } else {
            Emit -Event 'pause_flag_off' -Fields @{
                note = 'durability.pause 已删除：恢复突发/风暴；如本整点有被跳过的突发则在追平窗口内补偿执行'
                flag = $script:PauseFlag
                pending_slot = $script:PendingSlot
            }
        }
    }
    return $active
}

# ============================ Pacer 存活与重启 ============================
function Write-RestartCmd {
    # 生成与当前生产配置一致的重启脚本（同时作为 runbook 里的手工重启入口）
    $lines = @(
        '@echo off',
        'rem Pacer 生产配置重启脚本（由 durability_runner.ps1 生成，供运行器与人工共用）',
        'cd /d ' + $PacerDir,
        'set PACER_HOST=127.0.0.1',
        'set PACER_PORT=6020',
        'set PACER_ENGINE_BASE=http://127.0.0.1:6017',
        'set PACER_MAX_IN_FLIGHT=16',
        'set PACER_PACE_MS=100',
        'set PACER_AGING_SECONDS=60',
        $PythonExe + ' -m pacer >> ' + $script:PacerStdout + ' 2>> ' + $script:PacerStderr
    )
    [System.IO.File]::WriteAllText($script:RestartCmd, ($lines -join "`r`n") + "`r`n", $script:Utf8NoBom)
}

function Restart-Pacer {
    Emit -Event 'pacer_restart_attempt' -Fields @{
        note = '按生产配置（max_in_flight=16 / pace_ms=100 / aging=60s）重启 Pacer，等待 10 s'
        old_pid = $script:PacerPid
        restart_script = $script:RestartCmd
    }
    try {
        Write-RestartCmd
        Start-Process -FilePath $script:RestartCmd -WindowStyle Hidden | Out-Null
    } catch {
        Emit -Event 'pacer_restart_failed' -Fields @{ error = $_.Exception.Message }
        return $false
    }
    Start-Sleep -Seconds 10
    for ($i = 0; $i -lt 20; $i++) {
        $h = Get-Http -Url ($PacerBase + '/healthz') -TimeoutSec 5
        if ($h.Ok) {
            $newPid = Get-PacerPid
            $script:PacerPid = $newPid
            $script:Counters.pacer_restarts++
            Emit -Event 'pacer_restarted' -Fields @{
                note = 'Pacer 已恢复；注意：SQLite 中 queued 任务标 recovered（需同 id 重提交或 DELETE），released 任务标 orphaned'
                new_pid = $newPid
                wait_s = (10 + $i)
                healthz = $h.Body
            }
            return $true
        }
        Start-Sleep -Seconds 1
    }
    Emit -Event 'FATAL' -Fields @{
        error = 'Pacer 重启后 30 s 内 /healthz 仍不通，运行器停止'
        old_pid = $script:PacerPid
    }
    return $false
}

function Test-Pacer {
    # 返回 $true 表示 Pacer 可用
    $alive = $false
    if ($script:PacerPid -gt 0) {
        if (Get-Process -Id $script:PacerPid -ErrorAction SilentlyContinue) { $alive = $true }
        else { $alive = $false }
    }
    $h = Get-Http -Url ($PacerBase + '/healthz') -TimeoutSec 5
    if (-not $h.Ok) { $alive = $false }
    if ($alive) { return $true }

    Emit -Event 'CRITICAL' -Fields @{
        error = 'Pacer 无响应（进程不在或 /healthz 失败），尝试重启一次'
        pid = $script:PacerPid
        healthz_error = $h.Error
        healthz_status = $h.Status
    }
    if (Restart-Pacer) { return $true }
    return $false
}

# ============================ 引擎可达性 ============================
function Test-Engine {
    $h = Get-Http -Url ($EngineBase + '/health') -TimeoutSec 8
    $ok = $h.Ok
    $script:LastEngineProbeAt = Get-Date
    if ($ok) {
        if (-not $script:EngineOk) {
            $down = 0
            if ($script:EngineDownSince) { $down = [math]::Round(((Get-Date) - $script:EngineDownSince).TotalSeconds, 1) }
            Emit -Event 'engine_up' -Fields @{
                note = '引擎恢复可达：恢复浸泡与突发'
                down_seconds = $down
            }
            $script:SoakSuspended = $false
            $script:EngineDownSince = $null
            $script:EngineOk = $true
            $script:NextSoakAt = Get-Date
        }
    } else {
        if ($script:EngineOk) {
            Emit -Event 'engine_down' -Fields @{
                note = '引擎 /health 失败，开始计时（> ' + $EngineDownSuspendSeconds + ' s 暂停浸泡）'
                error = $h.Error
                status = $h.Status
            }
            $script:EngineDownSince = Get-Date
            $script:EngineOk = $false
            $script:Counters.engine_down_events++
        } elseif (-not $script:SoakSuspended -and $script:EngineDownSince) {
            $downS = ((Get-Date) - $script:EngineDownSince).TotalSeconds
            if ($downS -ge $EngineDownSuspendSeconds) {
                $script:SoakSuspended = $true
                Emit -Event 'soak_suspended' -Fields @{
                    note = '引擎不可达超过阈值：暂停浸泡与突发，恢复后自动继续'
                    down_seconds = [math]::Round($downS, 1)
                    threshold_s = $EngineDownSuspendSeconds
                }
            }
        }
    }
    return $ok
}

# ============================ 浸泡请求 ============================
function Invoke-Soak {
    $rid = 'dur-soak-' + (Get-Date).ToString('yyyyMMddHHmmss') + '-' + ([guid]::NewGuid().ToString('N').Substring(0, 8))
    $payload = [ordered]@{
        model       = 'moe-a3b'
        messages    = @(@{ role = 'user'; content = $script:SoakPrompt })
        max_tokens  = 64
        temperature = 0
        stream      = $false
    } | ConvertTo-Json -Depth 6 -Compress

    $status = 0; $errText = $null; $body = ''
    $sw = [Diagnostics.Stopwatch]::StartNew()
    try {
        $client = New-Object System.Net.Http.HttpClient
        $client.Timeout = [TimeSpan]::FromSeconds(180)
        $req = New-Object System.Net.Http.HttpRequestMessage([System.Net.Http.HttpMethod]::Post, ($PacerBase + '/v1/chat/completions'))
        $req.Headers.Add('X-Request-Id', $rid)
        $req.Content = New-Object System.Net.Http.StringContent($payload, [System.Text.Encoding]::UTF8, 'application/json')
        $resp = $client.SendAsync($req).GetAwaiter().GetResult()
        $status = [int]$resp.StatusCode
        $body = $resp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        $resp.Dispose(); $client.Dispose()
    } catch {
        $errText = $_.Exception.Message
    }
    $sw.Stop()
    $ms = [math]::Round($sw.Elapsed.TotalMilliseconds, 1)

    $promptTokens = $null; $completionTokens = $null; $errBody = $null
    if ($body) {
        try {
            $j = $body | ConvertFrom-Json
            if ($j.usage) { $promptTokens = $j.usage.prompt_tokens; $completionTokens = $j.usage.completion_tokens }
            if ($j.error) { $errBody = ($j.error | ConvertTo-Json -Compress -Depth 5) }
        } catch { $errBody = $body.Substring(0, [Math]::Min(200, $body.Length)) }
    }

    $ok = ($status -eq 200 -and $null -ne $completionTokens)
    $rec = [ordered]@{
        ts = (UnixNow); iso = (IsoNow); rid = $rid; status = $status; ms = $ms; ok = $ok
        prompt_tokens = $promptTokens; completion_tokens = $completionTokens
        error = $errText; error_body = $errBody
    }
    Append-Line -Path (Join-Path $script:SoakDir ('soak-' + (Get-Date).ToString('yyyyMMdd') + '.jsonl')) -Line ($rec | ConvertTo-Json -Depth 6 -Compress)

    if ($ok) {
        $script:Counters.soak_ok++
    } else {
        $script:Counters.soak_fail++
        Emit -Event 'soak_fail' -Fields @{ rid = $rid; status = $status; ms = $ms; error = $errText; error_body = $errBody }
    }
    return $rec
}

# ============================ 断连风暴（M4） ============================
function Invoke-StormPhase {
    <#
      两种断连形态，各自 50 个流式请求：
        immediate  = 发送请求后 0–120 ms 内 RST —— 多数请求此时仍在 Pacer 队列里，
                     走 cancel(client_disconnected) 路径 ⇒ 直接命中 M4（取消任务是否留在 _tasks）
        first_byte = 收到首个 SSE 数据帧后 RST —— 请求已放行/正在转发，
                     走 release 后断连 + 流失败路径 ⇒ 命中 B1 放行窗口与 M6 流中断
    #>
    param([string]$Mode, [int]$Count, [string]$Slot)
    $payload = [ordered]@{
        model = 'moe-a3b'; messages = @(@{ role = 'user'; content = $script:SoakPrompt })
        max_tokens = 64; temperature = 0; stream = $true; stream_options = @{ include_usage = $true }
    } | ConvertTo-Json -Depth 6 -Compress
    $payloadBytes = [System.Text.Encoding]::UTF8.GetBytes($payload)
    $conns = New-Object System.Collections.ArrayList
    $t0 = Get-Date

    for ($i = 0; $i -lt $Count; $i++) {
        $rid = 'dur-storm-' + $Mode + '-' + $Slot + '-' + $i + '-' + ([guid]::NewGuid().ToString('N').Substring(0, 6))
        $head = "POST /v1/chat/completions HTTP/1.1`r`nHost: 127.0.0.1:6020`r`nContent-Type: application/json`r`nContent-Length: $($payloadBytes.Length)`r`nX-Request-Id: $rid`r`nConnection: close`r`n`r`n"
        $headBytes = [System.Text.Encoding]::ASCII.GetBytes($head)
        $c = New-Object System.Net.Sockets.TcpClient
        $c.NoDelay = $true
        $c.ReceiveTimeout = 30000
        $iar = $c.BeginConnect('127.0.0.1', 6020, $null, $null)
        [void]$conns.Add([pscustomobject]@{
            I = $i; Rid = $rid; Client = $c; Iar = $iar; Stream = $null
            Sent = $false; FirstByte = $false; Recv = 0; Closed = $false; TimedOut = $false
            Head = $headBytes; Payload = $payloadBytes; Buf = ''
            CloseAt = $t0.AddMilliseconds((Get-Random -Minimum 0 -Maximum 120))
        })
    }

    $deadline = (Get-Date).AddSeconds(90)
    while ((Get-Date) -lt $deadline) {
        $live = 0
        foreach ($k in $conns) {
            if ($k.Closed) { continue }
            $live++
            if (-not $k.Sent) {
                if ($k.Iar.AsyncWaitHandle.WaitOne(0)) {
                    try { $k.Client.EndConnect($k.Iar); $k.Stream = $k.Client.GetStream() } catch { $k.Closed = $true; continue }
                    try {
                        $k.Stream.Write($k.Head, 0, $k.Head.Length)
                        $k.Stream.Write($k.Payload, 0, $k.Payload.Length)
                        $k.Stream.Flush(); $k.Sent = $true
                    } catch { $k.Closed = $true }
                }
                continue
            }
            try {
                if ($k.Stream.DataAvailable) {
                    $buf = New-Object byte[] 4096
                    $read = $k.Stream.Read($buf, 0, $buf.Length)
                    if ($read -gt 0) { $k.Recv += $read; $k.Buf += [System.Text.Encoding]::ASCII.GetString($buf, 0, $read) }
                }
            } catch { }
            if (-not $k.FirstByte -and $k.Buf.Contains('data: ')) { $k.FirstByte = $true }
            $shouldClose = $false
            if ($Mode -eq 'immediate') { if ((Get-Date) -ge $k.CloseAt) { $shouldClose = $true } }
            else { if ($k.FirstByte) { $shouldClose = $true } }
            if ($shouldClose) {
                try { $k.Client.LingerState = New-Object System.Net.Sockets.LingerOption($true, 0); $k.Client.Close() } catch { }
                $k.Closed = $true
            }
        }
        if ($live -eq 0) { break }
        Start-Sleep -Milliseconds 20
    }
    foreach ($k in $conns) {
        if (-not $k.Closed) {
            $k.TimedOut = $true
            try { $k.Client.LingerState = New-Object System.Net.Sockets.LingerOption($true, 0); $k.Client.Close() } catch { }
            $k.Closed = $true
        }
    }
    return [ordered]@{
        mode = $Mode
        connections = $Count
        got_first_byte = @($conns | Where-Object { $_.FirstByte }).Count
        timed_out = @($conns | Where-Object { $_.TimedOut }).Count
        seconds = [math]::Round(((Get-Date) - $t0).TotalSeconds, 2)
    }
}

function Invoke-Storm {
    param([string]$Slot)
    $procBefore = Get-ProcStat -ProcId $script:PacerPid
    $qBefore = Get-Json -Url ($PacerBase + '/queue/status')
    $mBefore = Parse-Metrics -Text ((Get-Http -Url ($PacerBase + '/metrics')).Body)
    $cancelledBefore = Metric-Sum -Metrics $mBefore -Name 'pacer_cancelled_total'
    $failedBefore = Metric-Sum -Metrics $mBefore -Name 'pacer_failed_total'

    $ph1 = Invoke-StormPhase -Mode 'immediate'  -Count $StormConnections -Slot $Slot
    $ph2 = Invoke-StormPhase -Mode 'first_byte' -Count $StormConnections -Slot $Slot

    $qAfterStorm = Get-Json -Url ($PacerBase + '/queue/status')
    Start-Sleep -Seconds $StormCheckSeconds
    $qAfter = Get-Json -Url ($PacerBase + '/queue/status')
    $procAfter = Get-ProcStat -ProcId $script:PacerPid
    $metrics = Parse-Metrics -Text ((Get-Http -Url ($PacerBase + '/metrics')).Body)

    $cancelledNow = Metric-Sum -Metrics $metrics -Name 'pacer_cancelled_total'
    $failedNow = Metric-Sum -Metrics $metrics -Name 'pacer_failed_total'
    $rec = [ordered]@{
        ts = (UnixNow); iso = (IsoNow); slot = $Slot
        phases = @($ph1, $ph2)
        connections = $StormConnections * 2
        got_first_byte = $ph1.got_first_byte + $ph2.got_first_byte
        timed_out = $ph1.timed_out + $ph2.timed_out
        storm_seconds = [math]::Round($ph1.seconds + $ph2.seconds, 2)
        check_after_seconds = $StormCheckSeconds
        in_flight_before = if ($qBefore) { $qBefore.in_flight } else { $null }
        in_flight_after_storm = if ($qAfterStorm) { $qAfterStorm.in_flight } else { $null }
        in_flight_after_wait = if ($qAfter) { $qAfter.in_flight } else { $null }
        queue_depth_after_wait = if ($qAfter) { $qAfter.queue_depth } else { $null }
        rss_mb_before = if ($procBefore) { $procBefore.rss_mb } else { $null }
        rss_mb_after = if ($procAfter) { $procAfter.rss_mb } else { $null }
        rss_delta_mb = if ($procBefore -and $procAfter) { [math]::Round($procAfter.rss_mb - $procBefore.rss_mb, 2) } else { $null }
        cancelled_total = $cancelledNow
        cancelled_delta = if ($null -ne $cancelledNow -and $null -ne $cancelledBefore) { [math]::Round($cancelledNow - $cancelledBefore, 4) } else { $null }
        failed_total = $failedNow
        failed_delta = if ($null -ne $failedNow -and $null -ne $failedBefore) { [math]::Round($failedNow - $failedBefore, 4) } else { $null }
        accounting_violations_total = Metric-Sum -Metrics $metrics -Name 'pacer_accounting_violations_total'
        loop_errors_total = Metric-Sum -Metrics $metrics -Name 'pacer_loop_errors_total'
        stream_errors_total = Metric-Sum -Metrics $metrics -Name 'pacer_stream_errors_total'
        in_flight_zero_after_30s = if ($qAfter) { ($qAfter.in_flight -eq 0) } else { $false }
        _tasks_exposed = $false
        _tasks_note = 'Pacer 未暴露 _tasks 堆大小（复核报告 M4 未修），以 RSS 趋势 + cancelled 计数 + in_flight 归零代替'
    }
    Save-Json -Path (Join-Path $script:StormDir ($Slot + '-storm.json')) -Object $rec
    if ($rec.in_flight_zero_after_30s -and $rec.timed_out -eq 0) {
        $script:Counters.storm_ok++
        Emit -Event 'storm_done' -Fields @{
            slot = $Slot; connections = $rec.connections
            phase_immediate = ($ph1 | ConvertTo-Json -Compress)
            phase_first_byte = ($ph2 | ConvertTo-Json -Compress)
            got_first_byte = $rec.got_first_byte; timed_out = $rec.timed_out
            in_flight_after_wait = $rec.in_flight_after_wait; rss_delta_mb = $rec.rss_delta_mb
            cancelled_delta = $rec.cancelled_delta; failed_delta = $rec.failed_delta
            accounting_violations_total = $rec.accounting_violations_total
        }
    } else {
        $script:Counters.storm_fail++
        Emit -Event 'storm_abnormal' -Fields @{
            slot = $Slot; got_first_byte = $rec.got_first_byte; timed_out = $rec.timed_out
            in_flight_after_wait = $rec.in_flight_after_wait; queue_depth_after_wait = $rec.queue_depth_after_wait
            note = '风暴后 30 s in_flight 未归零或有连接超时 —— 疑似 M4/B1 类泄漏，需人工复核'
        }
    }
    return $rec
}

# ============================ 每小时 c16 突发 ============================
function Invoke-Burst {
    param([string]$Slot, [string]$Reason)
    $script:BurstRunning = $true
    $startedAt = Get-Date
    $outFile   = Join-Path $script:BurstDir ($Slot + '-c16.jsonl')
    $reqFile   = Join-Path $script:BurstDir ($Slot + '-c16-requests.jsonl')
    $stdoutLog = Join-Path $script:BurstDir ($Slot + '-c16.stdout.log')
    $stderrLog = Join-Path $script:BurstDir ($Slot + '-c16.stderr.log')
    $sumFile   = Join-Path $script:BurstDir ($Slot + '-c16.summary.json')
    if (Test-Path $outFile) { Remove-Item $outFile -Force -ErrorAction SilentlyContinue }
    if (Test-Path $reqFile) { Remove-Item $reqFile -Force -ErrorAction SilentlyContinue }

    $benchArgs = @(
        'bench_moe_concurrency.py',
        '--base', $PacerBase,
        '--concurrency', "$BurstConcurrency",
        '--input-tokens', "$BurstInputTokens",
        '--max-tokens', "$BurstMaxTokens",
        '--task-tail-long',
        '--requests-per-concurrency', "$BurstRequests",
        '--out', $outFile,
        '--out-requests', $reqFile,
        '--tag', ('durability-' + $Slot)
    )
    Emit -Event 'burst_start' -Fields @{
        slot = $Slot; reason = $Reason
        concurrency = $BurstConcurrency; requests = $BurstRequests
        input_tokens = $BurstInputTokens; max_tokens = $BurstMaxTokens
        base = $PacerBase
    }

    $proc = $null
    try {
        $proc = Start-Process -FilePath $PythonExe -ArgumentList $benchArgs -WorkingDirectory $Root `
            -RedirectStandardOutput $stdoutLog -RedirectStandardError $stderrLog -PassThru -NoNewWindow
    } catch {
        $script:BurstRunning = $false
        $script:Counters.burst_fail++
        Emit -Event 'burst_failed' -Fields @{ slot = $Slot; error = '启动 bench 失败: ' + $_.Exception.Message }
        return $null
    }

    # 突发期间 0.7 s 采样：引擎 running/waiting/kv + Pacer in_flight/queue_depth
    $samples = @()
    $deadline = (Get-Date).AddMinutes(12)
    $killed = $false
    while (-not $proc.HasExited -and (Get-Date) -lt $deadline) {
        $eText = (Get-Http -Url ($EngineBase + '/metrics') -TimeoutSec 8).Body
        $em = Parse-Metrics -Text $eText
        $q = Get-Json -Url ($PacerBase + '/queue/status') -TimeoutSec 5
        $samples += [ordered]@{
            t = [math]::Round(((Get-Date) - $startedAt).TotalSeconds, 2)
            engine_running = Metric-Sum -Metrics $em -Name 'vllm:num_requests_running'
            engine_waiting = Metric-Sum -Metrics $em -Name 'vllm:num_requests_waiting'
            engine_kv = Metric-Sum -Metrics $em -Name 'vllm:kv_cache_usage_perc'
            in_flight = if ($q) { $q.in_flight } else { $null }
            queue_depth = if ($q) { $q.queue_depth } else { $null }
            release_rate = if ($q) { $q.release_rate_per_min } else { $null }
            stalled = if ($q) { $q.stalled } else { $null }
        }
        Start-Sleep -Milliseconds 700
    }
    if (-not $proc.HasExited) { try { $proc.Kill(); $killed = $true } catch { } }
    $wall = [math]::Round(((Get-Date) - $startedAt).TotalSeconds, 2)

    $rows = @()
    if (Test-Path $outFile) {
        foreach ($line in [System.IO.File]::ReadAllLines($outFile, [System.Text.Encoding]::UTF8)) {
            if ([string]::IsNullOrWhiteSpace($line)) { continue }
            try { $rows += ($line | ConvertFrom-Json) } catch { }
        }
    }
    $row = if ($rows.Count -gt 0) { $rows[$rows.Count - 1] } else { $null }

    $peak = [ordered]@{
        engine_running = Pct -Values @($samples | ForEach-Object { $_.engine_running }) -P 0.999
        engine_waiting = Pct -Values @($samples | ForEach-Object { $_.engine_waiting }) -P 0.999
        engine_kv      = Pct -Values @($samples | ForEach-Object { $_.engine_kv }) -P 0.999
        in_flight      = Pct -Values @($samples | ForEach-Object { $_.in_flight }) -P 0.999
        queue_depth    = Pct -Values @($samples | ForEach-Object { $_.queue_depth }) -P 0.999
    }
    $sum = [ordered]@{
        slot = $Slot; reason = $Reason; started_iso = (IsoNow $startedAt); wall_s = $wall
        samples = $samples.Count; killed = $killed; bench_row = $row; peaks = $peak
        sampling = $samples
    }
    Save-Json -Path $sumFile -Object $sum

    $aggTps = if ($row) { $row.agg_tps } else { $null }
    $waiting = $peak.engine_waiting
    if ($row -and $row.success -eq $BurstRequests -and $row.errors -eq 0) {
        $script:Counters.burst_ok++
        Emit -Event 'burst_done' -Fields @{
            slot = $Slot; reason = $Reason
            agg_tps = $aggTps; elapsed_s = if ($row) { $row.elapsed_s } else { $null }
            success = if ($row) { $row.success } else { 0 }; errors = if ($row) { $row.errors } else { $null }
            ttft_p50 = if ($row) { $row.ttft_p50_s } else { $null }
            ttft_p95 = if ($row) { $row.ttft_p95_s } else { $null }
            tpot_avg = if ($row) { $row.tpot_avg_s } else { $null }
            engine_waiting_peak = $waiting
            queue_depth_peak = $peak.queue_depth
            wall_s = $wall
        }
    } else {
        $script:Counters.burst_fail++
        Emit -Event 'burst_failed' -Fields @{
            slot = $Slot; reason = $Reason
            success = if ($row) { $row.success } else { 0 }
            errors = if ($row) { $row.errors } else { 'no output row' }
            errors_detail = if ($row) { $row.errors_detail } else { $null }
            wall_s = $wall; killed = $killed
        }
    }
    $script:BurstRunning = $false
    return $sum
}

# ============================ 每小时采集 ============================
function Invoke-Collection {
    param([string]$Slot, [string]$Kind = 'hourly')
    $now = Get-Date
    $suffix = if ($Kind -eq 'hourly') { $Slot } else { $Slot + '-' + $now.ToString('HHmm') }
    $promFile = Join-Path $script:HourlyDir ('metrics-' + $suffix + '.prom')
    if (Test-Path $promFile) { $promFile = Join-Path $script:HourlyDir ('metrics-' + $suffix + '-r' + (Get-Random -Maximum 9999) + '.prom') }
    $statusFile = Join-Path $script:HourlyDir ('status-' + $suffix + '.json')

    $mText   = (Get-Http -Url ($PacerBase + '/metrics')).Body
    $readyz  = Get-Http -Url ($PacerBase + '/readyz')
    $queue   = Get-Http -Url ($PacerBase + '/queue/status')
    $health  = Get-Http -Url ($PacerBase + '/healthz')
    $engineH = Get-Http -Url ($EngineBase + '/health') -TimeoutSec 8
    $engineM = Parse-Metrics -Text ((Get-Http -Url ($EngineBase + '/metrics') -TimeoutSec 8).Body)
    $proc    = Get-ProcStat -ProcId $script:PacerPid
    $db      = Get-DbStat

    [System.IO.File]::WriteAllText($promFile, $mText, $script:Utf8NoBom)
    $metrics = Parse-Metrics -Text $mText

    $counterNames = @(
        'pacer_released_total', 'pacer_completed_total', 'pacer_failed_total', 'pacer_enqueued_total',
        'pacer_cancelled_total', 'pacer_stream_errors_total', 'pacer_internal_errors_total',
        'pacer_accounting_violations_total', 'pacer_loop_errors_total', 'pacer_scheduler_stall_total',
        'pacer_forward_stalls_total', 'pacer_aging_promotions_total', 'pacer_gate_transitions_total',
        'pacer_scheduler_stalled', 'pacer_in_flight', 'pacer_queue_depth',
        'pacer_oldest_queue_wait_seconds', 'pacer_gate_open', 'pacer_kv_usage_perc', 'pacer_kv_degraded'
    )
    $cur = [ordered]@{}
    foreach ($n in $counterNames) {
        $v = Metric-Sum -Metrics $metrics -Name $n
        $cur[$n] = $v
    }
    $delta = [ordered]@{}
    foreach ($n in $counterNames) {
        if ($script:PrevCounters.ContainsKey($n) -and $null -ne $script:PrevCounters[$n] -and $null -ne $cur[$n]) {
            $delta[$n] = [math]::Round([double]$cur[$n] - [double]$script:PrevCounters[$n], 4)
        } else {
            $delta[$n] = $null
        }
    }
    $script:PrevCounters = @{}
    foreach ($n in $counterNames) { $script:PrevCounters[$n] = $cur[$n] }

    # 近一小时 pacer.log 的放行与首字节延迟
    $ev = Get-PacerEvents -SinceTs $script:LastCollectTs
    $waits = @(); $ttfts = @(); $e2es = @(); $outToks = @()
    $releaseModes = @{}
    $eventCounts = @{}
    $logStartups = @()
    foreach ($e in $ev.window) {
        $nm = [string]$e.event
        if ($eventCounts.ContainsKey($nm)) { $eventCounts[$nm]++ } else { $eventCounts[$nm] = 1 }
        switch ($nm) {
            'release' {
                if ($null -ne $e.wait_ms) { $waits += [double]$e.wait_ms }
                $mo = [string]$e.mode
                if ($releaseModes.ContainsKey($mo)) { $releaseModes[$mo]++ } else { $releaseModes[$mo] = 1 }
            }
            'first_byte' { if ($null -ne $e.ttft_ms) { $ttfts += [double]$e.ttft_ms } }
            'complete' {
                if ($null -ne $e.e2e_ms) { $e2es += [double]$e.e2e_ms }
                if ($null -ne $e.out_tokens) { $outToks += [double]$e.out_tokens }
            }
            'startup' { $logStartups += $e }
        }
    }
    $latency = [ordered]@{
        window_seconds = if ($script:LastCollectTs -gt 0) { [math]::Round((UnixNow) - $script:LastCollectTs, 1) } else { $null }
        release_count = $waits.Count
        release_wait_ms = [ordered]@{
            p50 = Pct -Values $waits -P 0.50; p90 = Pct -Values $waits -P 0.90
            p95 = Pct -Values $waits -P 0.95; p99 = Pct -Values $waits -P 0.99
            max = Pct -Values $waits -P 1.0; mean = if ($waits.Count) { [math]::Round(($waits | Measure-Object -Average).Average, 2) } else { $null }
        }
        release_wait_ms_hist = Get-Hist -Values $waits -Edges @(0, 50, 100, 250, 500, 1000, 2000, 5000, 10000, 30000)
        release_modes = $releaseModes
        ttft_ms = [ordered]@{
            count = $ttfts.Count
            p50 = Pct -Values $ttfts -P 0.50; p95 = Pct -Values $ttfts -P 0.95; p99 = Pct -Values $ttfts -P 0.99
            max = Pct -Values $ttfts -P 1.0
        }
        e2e_ms = [ordered]@{
            count = $e2es.Count
            p50 = Pct -Values $e2es -P 0.50; p95 = Pct -Values $e2es -P 0.95; p99 = Pct -Values $e2es -P 0.99
            max = Pct -Values $e2es -P 1.0
        }
        out_tokens_total = if ($outToks.Count) { [double](($outToks | Measure-Object -Sum).Sum) } else { $null }
    }

    $rec = [ordered]@{
        ts = (UnixNow); iso = (IsoNow); slot = $Slot; kind = $Kind
        pacer_pid = $script:PacerPid
        pacer_process = $proc
        pacer_db = $db
        healthz = if ($health.Ok) { $health.Body | ConvertFrom-Json } else { $null }
        readyz = if ($readyz.Ok) { $readyz.Body | ConvertFrom-Json } else { $readyz.Body }
        queue_status = if ($queue.Ok) { $queue.Body | ConvertFrom-Json } else { $null }
        engine = [ordered]@{
            health = $engineH.Status
            running = Metric-Sum -Metrics $engineM -Name 'vllm:num_requests_running'
            waiting = Metric-Sum -Metrics $engineM -Name 'vllm:num_requests_waiting'
            kv_usage_perc = Metric-Sum -Metrics $engineM -Name 'vllm:kv_cache_usage_perc'
            preemptions = Metric-Sum -Metrics $engineM -Name 'vllm:num_preemptions_total'
        }
        counters = $cur
        counters_delta_since_last = $delta
        latency = $latency
        pacer_log = [ordered]@{
            file = $script:PacerLogFile
            exists = $ev.exists
            total_lines = $ev.total
            window_events = $ev.window.Count
            event_counts = $eventCounts
            startups_in_window = $logStartups.Count
            error = $ev.error
        }
    }
    Save-Json -Path $statusFile -Object $rec
    $script:Counters.collections++
    $script:LastCollectTs = UnixNow
    $script:LastCollectSlot = $Slot

    Emit -Event 'collection' -Fields @{
        slot = $Slot; kind = $Kind
        metrics_file = $promFile; status_file = $statusFile
        in_flight = if ($queue.Ok) { ($queue.Body | ConvertFrom-Json).in_flight } else { $null }
        queue_depth = if ($queue.Ok) { ($queue.Body | ConvertFrom-Json).queue_depth } else { $null }
        db_bytes = $db.db_bytes; db_wal_bytes = $db.wal_bytes
        rss_mb = if ($proc) { $proc.rss_mb } else { $null }
        release_wait_p95_ms = $latency.release_wait_ms.p95
        release_count = $latency.release_count
        engine_waiting = $rec.engine.waiting
        stalls = $cur['pacer_scheduler_stall_total']; violations = $cur['pacer_accounting_violations_total']
        loop_errors = $cur['pacer_loop_errors_total']; cancelled = $cur['pacer_cancelled_total']
        failed = $cur['pacer_failed_total']
        readyz_ok = $readyz.Ok
    }
    return $rec
}

# ============================ 实时状态文件 ============================
function Write-State {
    param([string]$Phase)
    $st = [ordered]@{
        runner_pid = $PID
        started_iso = (IsoNow $script:StartTime)
        uptime_minutes = [math]::Round(((Get-Date) - $script:StartTime).TotalMinutes, 1)
        phase = $Phase
        pacer_pid = $script:PacerPid
        pacer_rss_mb = (Get-ProcStat -ProcId $script:PacerPid).rss_mb
        pause_flag = (Test-Path $script:PauseFlag)
        stop_flag = (Test-Path $script:StopFlag)
        engine_ok = $script:EngineOk
        soak_suspended = $script:SoakSuspended
        next_soak_at = if ($script:NextSoakAt) { (IsoNow $script:NextSoakAt) } else { $null }
        next_storm_at = if ($script:NextStormAt) { (IsoNow $script:NextStormAt) } else { $null }
        pending_burst_slot = $script:PendingSlot
        last_burst_slot = $script:LastSlot
        counters = $script:Counters
        config = [ordered]@{
            soak_interval_s = $SoakIntervalSeconds
            burst = "$BurstConcurrency`c/$BurstRequests req @ ${BurstInputTokens}in/${BurstMaxTokens}out"
            storm_every_h = $StormEveryHours; storm_connections = $StormConnections
            catchup_window_min = $CatchupWindowMinutes
            engine_down_suspend_s = $EngineDownSuspendSeconds
            hours_to_run = $HoursToRun
        }
    }
    Save-Json -Path $script:StateFile -Object $st
}

# ============================ 主流程 ============================
$script:StartUnix = UnixNow
# 中文约 1.47 字符 ≈ 1 token（实测：385 字符 ⇒ usage.prompt_tokens ≈ 262）；取 340 字符填充 + 任务尾 ≈ 250 tokens
$fillerRepeat = [int][math]::Ceiling(340 / $script:SoakFiller.Length)
$script:SoakPrompt = ($script:SoakFiller * $fillerRepeat) + "`n`n用一句话总结上述材料的核心信息。只输出总结内容。"

if (-not (Test-Path $PythonExe)) {
    Write-Host "FATAL: python 不存在: $PythonExe" -ForegroundColor Red
    exit 2
}

Emit -Event 'runner_start' -Fields @{
    note = '耐久跑运行器启动（观察性：不修改 Pacer 代码/配置，不动引擎）'
    runner = $PSCommandPath
    powershell = $PSVersionTable.PSVersion.ToString()
    pacer_base = $PacerBase; engine_base = $EngineBase
    out_dir = $OutDir
    soak = [ordered]@{
        interval_s = $SoakIntervalSeconds
        prompt_chars = $script:SoakPrompt.Length
        est_input_tokens = [math]::Round($script:SoakPrompt.Length / 1.6)
        max_tokens = 64; stream = $false
        note = '每 30 s 一个短请求，24 h = 2880 请求，平均负载 < 1%'
    }
    burst = [ordered]@{
        cadence = '每小时整点（HH:00）一次；启动时若本整点尚未跑过则立即补跑'
        concurrency = $BurstConcurrency; requests = $BurstRequests
        input_tokens = $BurstInputTokens; max_tokens = $BurstMaxTokens; task_tail_long = $true
        catchup_window_min = $CatchupWindowMinutes
    }
    storm = [ordered]@{
        every_hours = $StormEveryHours; connections = $StormConnections * 2
        shape = '双相：① immediate = 50 个流式请求发送后 0–120 ms RST（多数仍在队列 ⇒ 走 cancel(client_disconnected)，直指 M4）；② first_byte = 50 个首字节后 RST（走 release 后断连/流失败，直指 B1/M6）'
        action = '每相结束后 30 s 查 in_flight 归零 + RSS delta + cancelled/failed 计数增量'
        _tasks_note = 'Pacer 未暴露 _tasks 堆大小（M4 未修），以 RSS 趋势 + cancelled 计数代替'
    }
    flag_mechanism = @(
        '【暂停旗标】' + $script:PauseFlag + ' —— 文件存在 = 跳过「每小时 c16 突发」与「6 h 断连风暴」，',
        '浸泡流量（每 30 s 短请求）照常继续；删除文件即恢复。整点被跳过的突发记为 pending，',
        '在旗标解除后（同一整点内，追平窗口 ' + $CatchupWindowMinutes + ' min）补偿执行一次，保证每小时恰好一次 c16 突发。',
        '主代理做关键实验时：New-Item -ItemType File ' + $script:PauseFlag + ' → 实验结束 Remove-Item 该文件。',
        '【停止旗标】' + $script:StopFlag + ' —— 存在则运行器写 runner_stop 事件并正常退出（不是 kill）。'
    ) -join ''
}

Write-Host '============================================================'
Write-Host ' Pacer 72h 耐久跑运行器已启动'
Write-Host ('   runner_pid = {0}   开始 = {1}' -f $PID, (IsoNow $script:StartTime))
Write-Host ('   Pacer      = {0}   Engine = {1}' -f $PacerBase, $EngineBase)
Write-Host ('   evidence   = {0}' -f $OutDir)
Write-Host '   暂停旗标   = pacer\durability.pause（存在则跳过突发/风暴，浸泡继续）'
Write-Host '   停止旗标   = pacer\durability.stop（存在则正常退出）'
Write-Host '============================================================'

$script:PacerPid = Get-PacerPid
Emit -Event 'pacer_identity' -Fields @{
    pacer_pid = $script:PacerPid
    note = '运行器接管监控（观察性，不修改 Pacer 代码/配置）'
    db_path = $script:PacerDbPath
    log_file = $script:PacerLogFile
}

# 初始化：暂停状态 + 引擎状态 + 首次采集 + 本整点突发
[void](Test-PauseFlag)
[void](Test-Engine)
if (-not $SkipInitialCollection) { [void](Invoke-Collection -Slot ((Get-Date).ToString('yyyyMMdd-HH')) -Kind 'startup') }
else { $script:LastCollectTs = UnixNow }

$script:NextSoakAt = Get-Date
$script:NextStormAt = (Get-Date)
if ($SkipStormOnStart) { $script:NextStormAt = (Get-Date).AddHours($StormEveryHours) }

$script:LastSlot = if ($MarkSlotDone) { $MarkSlotDone } else { $null }   # 空 = 强制首个 tick 评估本整点突发
if ($MarkSlotDone) {
    Emit -Event 'slot_marked_done' -Fields @{
        slot = $MarkSlotDone
        note = '本整点的 c16 突发已由上一运行器实例执行，本次启动跳过（-MarkSlotDone），避免同小时重复加压'
    }
}
$script:EndAt = if ($ExitAfterMinutes -gt 0) { (Get-Date).AddMinutes($ExitAfterMinutes) } else { (Get-Date).AddHours($HoursToRun) }
Emit -Event 'runner_window' -Fields @{
    end_iso = (IsoNow $script:EndAt)
    hours_to_run = $HoursToRun; exit_after_minutes = $ExitAfterMinutes
}

$fatal = $false
while (-not $fatal) {
    $now = Get-Date

    # ---- 停止旗标 ----
    if (Test-Path $script:StopFlag) {
        Emit -Event 'runner_stop' -Fields @{ note = '检测到 durability.stop，运行器正常退出'; reason = 'stop_flag' }
        break
    }
    # ---- 时间窗 ----
    if ($now -ge $script:EndAt) {
        Emit -Event 'runner_stop' -Fields @{
            note = '到达运行窗口终点，运行器退出'
            reason = if ($ExitAfterMinutes -gt 0) { 'exit_after_minutes' } else { 'hours_to_run' }
        }
        break
    }

    # ---- 暂停旗标 / Pacer / 引擎 ----
    $paused = Test-PauseFlag
    if (-not (Test-Pacer)) { $fatal = $true; break }
    if (-not $script:LastEngineProbeAt -or ((Get-Date) - $script:LastEngineProbeAt).TotalSeconds -ge 15) { [void](Test-Engine) }

    $slot = $now.ToString('yyyyMMdd-HH')
    $slotStart = Get-Date -Year $now.Year -Month $now.Month -Day $now.Day -Hour $now.Hour -Minute 0 -Second 0

    # ---- 每小时采集（先采集，后突发，避免突发污染本小时统计） ----
    if ($slot -ne $script:LastCollectSlot) {
        [void](Invoke-Collection -Slot $slot -Kind 'hourly')
    }

    # ---- 突发（整点 / 补跑 / 追平） ----
    if (-not $script:BurstRunning) {
        $needBurst = $false; $reason = ''
        if ($script:PendingSlot) {
            $ageMin = ((Get-Date) - [datetime]$script:PendingSlotIso).TotalMinutes
            $toNextSlot = ($slotStart.AddHours(1) - (Get-Date)).TotalSeconds
            if ($ageMin -le $CatchupWindowMinutes) {
                # 距下一个整点 < 120 s 时不补跑，交给新整点（避免同一分钟内两次 c16）
                if (-not $paused -and $script:EngineOk -and -not $script:SoakSuspended -and $toNextSlot -gt 120) {
                    $needBurst = $true; $reason = 'catchup_after_pause'
                }
            } else {
                Emit -Event 'burst_expired' -Fields @{
                    slot = $script:PendingSlot; age_minutes = [math]::Round($ageMin, 1)
                    note = '被暂停旗标跳过的突发已超出追平窗口，丢弃（本整点无突发）'
                }
                $script:PendingSlot = $null; $script:PendingSlotIso = $null
            }
        }
        if (-not $needBurst -and $script:PendingSlot -eq $null -and $slot -ne $script:LastSlot) {
            $script:LastSlot = $slot
            if ($paused -or -not $script:EngineOk -or $script:SoakSuspended) {
                $script:PendingSlot = $slot
                $script:PendingSlotIso = $slotStart
                $script:Counters.burst_skipped++
                Emit -Event 'burst_skipped_paused' -Fields @{
                    slot = $slot
                    pause_flag = $paused
                    engine_ok = $script:EngineOk
                    soak_suspended = $script:SoakSuspended
                    note = '整点突发被跳过（暂停旗标或引擎不可达），记 pending；解除后在追平窗口内补偿执行。浸泡流量不受影响'
                }
            } else {
                $needBurst = $true; $reason = 'hour_slot'
            }
        }
        if ($needBurst) {
            $script:LastSlot = $slot
            $script:PendingSlot = $null; $script:PendingSlotIso = $null
            [void](Invoke-Burst -Slot $slot -Reason $reason)
            # 突发刚跑完：重排浸泡，避免立即再打一个请求
            $script:NextSoakAt = (Get-Date).AddSeconds($SoakIntervalSeconds)
            Write-State -Phase 'after_burst'
            continue
        }
    }

    # ---- 断连风暴 ----
    if (-not $script:BurstRunning -and $script:NextStormAt -and (Get-Date) -ge $script:NextStormAt) {
        if ($paused -or -not $script:EngineOk -or $script:SoakSuspended) {
            $script:NextStormAt = (Get-Date).AddMinutes(5)
            Emit -Event 'storm_skipped' -Fields @{
                note = '暂停旗标/引擎不可达：断连风暴顺延 5 min'
                pause_flag = $paused; engine_ok = $script:EngineOk
            }
        } else {
            $stormSlot = (Get-Date).ToString('yyyyMMdd-HHmm')
            [void](Invoke-Storm -Slot $stormSlot)
            $script:NextStormAt = (Get-Date).AddHours($StormEveryHours)
            Write-State -Phase 'after_storm'
        }
    }

    # ---- 浸泡 ----
    if (-not $script:BurstRunning -and $script:NextSoakAt -and (Get-Date) -ge $script:NextSoakAt) {
        if ($script:SoakSuspended -or -not $script:EngineOk) {
            $script:Counters.soak_skipped++
            $script:NextSoakAt = (Get-Date).AddSeconds($SoakIntervalSeconds)
        } else {
            [void](Invoke-Soak)
            $script:NextSoakAt = $script:NextSoakAt.AddSeconds($SoakIntervalSeconds)
            if ($script:NextSoakAt -lt (Get-Date).AddSeconds(-$SoakIntervalSeconds)) { $script:NextSoakAt = (Get-Date).AddSeconds($SoakIntervalSeconds) }
        }
    }

    Write-State -Phase 'running'
    Start-Sleep -Milliseconds 2000
}

# ---- 收尾 ----
$summary = [ordered]@{
    runner_pid = $PID
    started_iso = (IsoNow $script:StartTime)
    ended_iso = (IsoNow (Get-Date))
    runtime_minutes = [math]::Round(((Get-Date) - $script:StartTime).TotalMinutes, 1)
    fatal = $fatal
    counters = $script:Counters
    pacer_pid = $script:PacerPid
    pacer_process = Get-ProcStat -ProcId $script:PacerPid
    pacer_db = Get-DbStat
    last_collect_slot = $script:LastCollectSlot
    note = if ($fatal) { '运行器因 Pacer 无法恢复而退出（FATAL）' } else { '运行器正常退出；72 h 期满分析见 pacer/durability_runbook.md' }
}
Save-Json -Path $script:SummaryFile -Object $summary
Write-State -Phase 'stopped'
Emit -Event 'runner_exit' -Fields @{ summary_file = $script:SummaryFile; fatal = $fatal }
if ($fatal) { exit 3 } else { exit 0 }
