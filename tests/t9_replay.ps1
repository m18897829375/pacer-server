# T9: replay the 16-lane DSH long-document batch (d18 task files) through Pacer.
# Adapted from runs/b-moe-20261117/d18_paced/run_d18_paced.ps1 with exactly
# these intended differences:
#   * OutDir runs/b-moe-20261117/pacer_t9, IdPrefix pacer-test, 16 lanes a..p
#   * lanes use profile dsh-moe-lab-pacer (baseURL -> http://127.0.0.1:6020/v1)
#   * client-side launch is LOCKSTEP (-PaceMs 0): all pacing comes from Pacer
#     (12 in-flight cap + 750ms paced drain), which is the thing under test
#   * preflight additionally asserts pacer /healthz is live
# Everything else (per-lane wrapper, 0.7s sampler, timing json) is verbatim.
param(
    [string]$OutDir = 'C:\Users\ASUS\Desktop\workspace\runs\b-moe-20261117\pacer_t9',
    [string]$IdPrefix = 'pacer-test',
    [string]$Profile = 'dsh-moe-lab-pacer',
    [int]$Lanes = 16,
    [int]$KvPoolTokens = 277984,
    [int]$TimeoutSec = 1200,
    [int]$SampleMs = 700,
    [int]$PaceMs = 0
)
$ErrorActionPreference = 'Stop'
$root = 'C:\Users\ASUS\Desktop\workspace'
$agentDir = $OutDir
New-Item -ItemType Directory -Force $agentDir | Out-Null
$curl = Join-Path $env:WINDIR 'System32\curl.exe'
$allIds = @('a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n', 'o', 'p')
if ($Lanes -lt 1 -or $Lanes -gt $allIds.Count) { throw "Lanes out of range (1..16): $Lanes" }
$ids = $allIds[0..($Lanes - 1)]
$tagRoot = "$IdPrefix-a3-20261122"
$one = Join-Path $root 'runs\b-moe-20261117\d3_agent24\run_d3_one.ps1'
if (-not (Test-Path $one)) { throw "missing per-run wrapper: $one" }

Write-Output "=== T9 replay prefix=$IdPrefix lanes=$Lanes profile=$Profile pace_ms=$PaceMs tag_root=$tagRoot out=$agentDir ==="
Write-Output ("ids=" + ($ids -join ','))

# --- 0. preflight: engine up + IDLE, pacer up ---------------------------------
$health = & $curl -s -o NUL -w '%{http_code}' --max-time 8 http://127.0.0.1:6017/health
Write-Output "preflight_engine_health=$health"
if ($health -ne '200') { throw "engine not healthy: $health" }
$pacerHealth = & $curl -s -o NUL -w '%{http_code}' --max-time 8 http://127.0.0.1:6020/healthz
Write-Output "preflight_pacer_health=$pacerHealth"
if ($pacerHealth -ne '200') { throw "pacer not healthy: $pacerHealth" }
$pre = & $curl -s --max-time 10 http://127.0.0.1:6017/metrics
$idleOk = $true
foreach ($pat in '^vllm:num_requests_running\{', '^vllm:num_requests_waiting\{',
    '^vllm:kv_cache_usage_perc\{') {
    $line = $pre | Where-Object { $_ -match $pat } | Select-Object -First 1
    Write-Output ("preflight_gauge " + $line)
    if (-not $line) { $idleOk = $false }
    elseif ($line -notmatch '}\s+0(\.0+)?\s*$') { $idleOk = $false; Write-Output "PREFLIGHT_BUSY $line" }
}
if (-not $idleOk) { throw "engine not idle before $IdPrefix start (see PREFLIGHT_BUSY above)" }
Write-Output "PREFLIGHT_IDLE_OK running=0 waiting=0 kv=0"

# --- 1. shared lab flag files, written ONCE -----------------------------------
$flagState = Join-Path $agentDir "$IdPrefix-a-tool_state.json"
& (Join-Path $root 'runs\h0-20261117\scripts\prep_lab_flags.ps1') -StatePath $flagState -Tag $tagRoot

# --- 2. /metrics before snapshot ------------------------------------------------
$beforePath = Join-Path $agentDir "metrics-before-$IdPrefix.prom"
$afterPath = Join-Path $agentDir "metrics-after-$IdPrefix.prom"
& $curl -s --max-time 10 'http://127.0.0.1:6017/metrics' -o $beforePath
Write-Output "metrics_before_bytes=$((Get-Item $beforePath).Length) path=$beforePath"

# --- 3. /metrics sampler: one sample every ~0.7 s for the whole window ---------
$samplesPath = Join-Path $agentDir "metrics-samples-$IdPrefix.tsv"
if (Test-Path $samplesPath) { Remove-Item $samplesPath -Force }
$header = "t_s`trunning`twaiting`tkv_usage_perc`tpreemptions`tprefix_hits`tprefix_queries`tprompt_tokens`tgeneration_tokens"
[IO.File]::WriteAllText($samplesPath, $header + "`r`n")

$sampler = Start-Job -Name "t9-sampler-$IdPrefix" -ScriptBlock {
    param($curl, $out, $sampleMs)
    function Get-Metric($raw, $pattern) {
        $line = $raw | Where-Object { $_ -match $pattern } | Select-Object -First 1
        if (-not $line) { return '0' }
        if ($line -match '}\s+([0-9.eE+-]+)\s*$') { return $matches[1] }
        return '0'
    }
    $sw = [Diagnostics.Stopwatch]::StartNew()
    while ($true) {
        $t = [math]::Round($sw.Elapsed.TotalSeconds, 2)
        try {
            $raw = & $curl -s --max-time 3 http://127.0.0.1:6017/metrics 2>$null
            if ($raw) {
                $run = Get-Metric $raw '^vllm:num_requests_running\{'
                $wait = Get-Metric $raw '^vllm:num_requests_waiting\{'
                $kv = Get-Metric $raw '^vllm:kv_cache_usage_perc\{'
                $pre = Get-Metric $raw '^vllm:num_preemptions_total\{'
                $hit = Get-Metric $raw '^vllm:prefix_cache_hits_total\{'
                $qry = Get-Metric $raw '^vllm:prefix_cache_queries_total\{'
                $ptok = Get-Metric $raw '^vllm:prompt_tokens_total\{'
                $gtok = Get-Metric $raw '^vllm:generation_tokens_total\{'
                Add-Content -Path $out -Value ("{0}`t{1}`t{2}`t{3}`t{4}`t{5}`t{6}`t{7}`t{8}" -f $t, $run, $wait, $kv, $pre, $hit, $qry, $ptok, $gtok)
            }
        } catch { }
        Start-Sleep -Milliseconds $sampleMs
    }
} -ArgumentList $curl, $samplesPath, $SampleMs

# --- 4. launch all lanes (lockstep when PaceMs=0) ------------------------------
Start-Sleep -Milliseconds 400
$procs = @()
$launch = @{}
$startedAt = (Get-Date)
$swAll = [Diagnostics.Stopwatch]::StartNew()
$firstLaunch = $null
$launchIndex = 0
foreach ($id in $ids) {
    $task = Join-Path $agentDir "artifacts\task-$IdPrefix-$id.txt"
    $prefix = Join-Path $agentDir "$IdPrefix-$id"
    $state = Join-Path $agentDir "$IdPrefix-$id-tool_state.json"
    $stateToolCalls = Join-Path $agentDir "$IdPrefix-$id-tool_state.tool_calls.jsonl"
    if (Test-Path $state) { Remove-Item $state -Force }
    if (Test-Path $stateToolCalls) { Remove-Item $stateToolCalls -Force }
    if (-not (Test-Path $task)) { throw "missing task file: $task" }
    $outLog = Join-Path $agentDir "$IdPrefix-$id-launch.out"
    $errLog = Join-Path $agentDir "$IdPrefix-$id-launch.err"
    $argList = @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', $one,
        '-TaskFile', $task, '-OutPrefix', $prefix, '-Tag', "$IdPrefix-$id",
        '-StatePath', $state, '-Profile', $Profile, '-TimeoutSec', $TimeoutSec)
    $p = Start-Process -FilePath 'powershell' -ArgumentList $argList -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput $outLog -RedirectStandardError $errLog
    $launch[$id] = (Get-Date).ToString('o')
    if ($null -eq $firstLaunch) { $firstLaunch = [datetime]::Parse($launch[$id]) }
    $procs += [pscustomobject]@{ id = $id; proc = $p; out = $outLog; err = $errLog; exited_at = $null; exit_code = $null }
    Write-Output "launched $IdPrefix-$id pid=$($p.Id) at=$($launch[$id]) offset_s=$([math]::Round(([datetime]::Parse($launch[$id]) - $firstLaunch).TotalSeconds,3))"
    $launchIndex++
    if ($PaceMs -gt 0 -and $launchIndex -lt $ids.Count) { Start-Sleep -Milliseconds $PaceMs }
}

# --- 5. wait for all -------------------------------------------------------------
$deadline = (Get-Date).AddSeconds($TimeoutSec + 180)
foreach ($e in $procs) {
    $remain = [int][math]::Max(1000, ($deadline - (Get-Date)).TotalMilliseconds)
    $ok = $e.proc.WaitForExit($remain)
    if (-not $ok) {
        Write-Output "WAIT_TIMEOUT $IdPrefix-$($e.id) pid=$($e.proc.Id)"
        try { $e.proc.Kill() } catch { }
        $e.proc.WaitForExit(30000) | Out-Null
    }
    try { $e.proc.Refresh() } catch { }
    $e.exited_at = (Get-Date).ToString('o')
    try { $e.exit_code = $e.proc.ExitCode } catch { $e.exit_code = $null }
}
$swAll.Stop()
$endedAt = (Get-Date)
$parallel = [math]::Round($swAll.Elapsed.TotalSeconds, 2)
Write-Output "parallel_elapsed_s=$parallel"

# --- 6. metrics after snapshot; stop the sampler ---------------------------------
& $curl -s --max-time 10 'http://127.0.0.1:6017/metrics' -o $afterPath
Stop-Job $sampler -ErrorAction SilentlyContinue
Receive-Job $sampler -ErrorAction SilentlyContinue | Out-Null
Remove-Job $sampler -Force -ErrorAction SilentlyContinue

# --- 7. timing json (per-run meta + sampler peaks) -------------------------------
$timing = [ordered]@{
    round              = $IdPrefix
    lanes              = $Lanes
    profile            = $Profile
    tag_root           = $tagRoot
    out_dir            = $agentDir
    kv_pool_tokens     = $KvPoolTokens
    started_at         = $startedAt.ToString('o')
    ended_at           = $endedAt.ToString('o')
    parallel_elapsed_s = $parallel
    launch_spread_s    = $null
    pacing_ms          = $PaceMs
    inter_launch_gaps_s = @()
    timeout_sec        = $TimeoutSec
    sample_ms          = $SampleMs
    agents             = @()
}
$times = @($launch.Values | ForEach-Object { [datetime]::Parse($_).ToUniversalTime() })
if ($times.Count -gt 1) {
    $timing.launch_spread_s = [math]::Round(((($times | Measure-Object -Maximum).Maximum) - (($times | Measure-Object -Minimum).Minimum)).TotalSeconds, 3)
}
$prev = $null
foreach ($id in $ids) {
    $t = [datetime]::Parse($launch[$id])
    if ($null -ne $prev) { $timing.inter_launch_gaps_s += [math]::Round(($t - $prev).TotalSeconds, 3) }
    $prev = $t
}
$exitByLaunch = @{}
foreach ($e in $procs) { $exitByLaunch[$e.id] = $e }
foreach ($id in $ids) {
    $metaPath = Join-Path $agentDir "$IdPrefix-$id-meta.json"
    $entry = [ordered]@{ tag = "$IdPrefix-$id"; meta_found = $false; launched_at = $launch[$id] }
    $entry.launch_offset_s = [math]::Round(([datetime]::Parse($launch[$id]) - $firstLaunch).TotalSeconds, 3)
    $entry.launch_exited_at = $exitByLaunch[$id].exited_at
    $entry.wrapper_exit_code = $exitByLaunch[$id].exit_code
    if (Test-Path $metaPath) {
        $m = Get-Content $metaPath -Raw | ConvertFrom-Json
        $entry.meta_found = $true
        $entry.started_at = $m.started_at
        $entry.ended_at = $m.ended_at
        $entry.elapsed_s = $m.elapsed_s
        $entry.exit_code = $m.exit_code
        $entry.timed_out = $m.timed_out
        $entry.event_lines = $m.event_lines
        $entry.mcp_calls = $m.mcp_calls
        $entry.tool_log_file = $m.tool_log_file
        $entry.tool_log_lines = $m.tool_log_lines
        $entry.tool_log_missing = $m.tool_log_missing
        $entry.state_path = $m.state_path
    }
    $lp = Join-Path $agentDir "$IdPrefix-$id-launch.out"
    if (Test-Path $lp) { $entry.launch_out = ((Get-Content $lp) -join ' | ') }
    $le = Join-Path $agentDir "$IdPrefix-$id-launch.err"
    if (Test-Path $le) { $entry.launch_err = ((Get-Content $le) -join ' | ') }
    $timing.agents += $entry
}

# --- sampler peaks -----------------------------------------------------------------
$peak = [ordered]@{ samples = 0; lanes = $Lanes; kv_pool_tokens = $KvPoolTokens }
if (Test-Path $samplesPath) {
    $rows = @(Get-Content $samplesPath | Select-Object -Skip 1 | Where-Object { $_.Trim() })
    $peak.samples = $rows.Count
    if ($rows.Count -gt 0) {
        $runCol = @($rows | ForEach-Object { [double](($_ -split "`t")[1]) })
        $waitCol = @($rows | ForEach-Object { [double](($_ -split "`t")[2]) })
        $kvCol = @($rows | ForEach-Object { [double](($_ -split "`t")[3]) })
        $preCol = @($rows | ForEach-Object { [double](($_ -split "`t")[4]) })
        $peak.peak_running = ($runCol | Measure-Object -Maximum).Maximum
        $peak.peak_waiting = ($waitCol | Measure-Object -Maximum).Maximum
        $peak.peak_kv_usage_perc = [math]::Round(($kvCol | Measure-Object -Maximum).Maximum, 4)
        $peak.peak_kv_tokens = [math]::Round((($kvCol | Measure-Object -Maximum).Maximum) * $KvPoolTokens, 0)
        $peak.first_preemptions = $preCol[0]
        $peak.last_preemptions = $preCol[-1]
        $peak.max_preemptions_seen = ($preCol | Measure-Object -Maximum).Maximum
        $peak.samples_with_waiting_gt0 = @($waitCol | Where-Object { $_ -gt 0 }).Count
        $peak.waiting_sample_share = [math]::Round((@($waitCol | Where-Object { $_ -gt 0 }).Count) / $rows.Count, 4)
        $peak.running_histogram = @{}
        foreach ($v in ($runCol | Sort-Object -Unique)) { $peak.running_histogram["$([int]$v)"] = @($runCol | Where-Object { $_ -eq $v }).Count }
        $peak.waiting_histogram = @{}
        foreach ($v in ($waitCol | Sort-Object -Unique)) { $peak.waiting_histogram["$([int]$v)"] = @($waitCol | Where-Object { $_ -eq $v }).Count }
    }
}
$timing.peaks = $peak
$timingPath = Join-Path $agentDir "${IdPrefix}_timing.json"
$timing | ConvertTo-Json -Depth 6 | Set-Content -Path $timingPath -Encoding utf8
Write-Output "WROTE $timingPath"
