# Run the full Pacer acceptance suite T1..T9 strictly serially (single GPU).
# Unit tests (mock engine) run first. T9 is the long pole (~5 min).
# Usage: powershell -File tests/run_all.ps1 [-SkipUnit] [-Only t6]
param(
    [switch]$SkipUnit,
    [string]$Only = ''
)
$ErrorActionPreference = 'Continue'
$tests = 'C:\Users\ASUS\Desktop\workspace\pacer\tests'
Set-Location 'C:\Users\ASUS\Desktop\workspace\pacer'
$summary = [ordered]@{}

function Run-Step($name, $cmd) {
    Write-Output "===== $name ====="
    $sw = [Diagnostics.Stopwatch]::StartNew()
    & python @cmd 2>&1 | Select-Object -Last 6
    $rc = $LASTEXITCODE
    $sw.Stop()
    $script:summary[$name] = "$([int]$sw.Elapsed.TotalSeconds)s rc=$rc"
    Write-Output "===== $name rc=$rc ====="
    return $rc
}

if ($Only) {
    exit (Run-Step $Only @("tests/$Only.py"))
}
if (-not $SkipUnit) {
    if ((Run-Step 'unit' @('-m', 'pytest', 'tests/test_unit.py', '-q')) -ne 0) { exit 1 }
}
foreach ($t in @('t1_smoke', 't2_concurrency', 't3_pacing', 't4_aging',
                 't5_kv_gate', 't6_priority', 't7_failopen', 't8_observability',
                 't9_run')) {
    $rc = Run-Step $t @("tests/$t.py")
    $summary[$t] += ($(if ($rc -eq 0) { ' PASS' } else { ' FAIL' }))
}
Write-Output '===== SUMMARY ====='
$summary.GetEnumerator() | ForEach-Object { "{0,-18} {1}" -f $_.Key, $_.Value }
