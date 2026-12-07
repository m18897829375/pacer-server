# T9 setup: create the dsh-moe-lab-pacer profile (baseURL -> pacer 6020) and
# copy the 16 d18 task files with the pacer-test prefix. Idempotent.
$ErrorActionPreference = 'Stop'
$root = 'C:\Users\ASUS\Desktop\workspace'
$profiles = Join-Path $root 'runs\h0-20261117\dsh-home\profiles'
$src = Join-Path $profiles 'dsh-moe-lab'
$dst = Join-Path $profiles 'dsh-moe-lab-pacer'
$outDir = Join-Path $root 'runs\b-moe-20261117\pacer_t9'

if (-not (Test-Path $dst)) {
    Copy-Item $src $dst -Recurse
    Write-Output "profile copied: $dst"
}
# patch baseURL 6017 -> 6020 (only that one line), keep everything else
$patch = Join-Path $dst 'cordis.patch.yml'
$txt = [IO.File]::ReadAllText($patch, [Text.Encoding]::UTF8)
$txt2 = $txt -replace 'baseURL: http://127\.0\.0\.1:6017/v1', 'baseURL: http://127.0.0.1:6020/v1'
$txt2 = $txt2 -replace 'displayName: MoE A3B \(vLLM 6017\)', 'displayName: MoE A3B (via Pacer 6020)'
if ($txt2 -eq $txt) { Write-Output 'WARN: baseURL line not patched (already 6020?)' }
[IO.File]::WriteAllText($patch, $txt2, (New-Object System.Text.UTF8Encoding($false)))
# unique package name
$pkg = Join-Path $dst 'package.json'
$pkgTxt = [IO.File]::ReadAllText($pkg, [Text.Encoding]::UTF8) -replace 'dsh-profile-dsh-moe-lab', 'dsh-profile-dsh-moe-lab-pacer'
[IO.File]::WriteAllText($pkg, $pkgTxt, (New-Object System.Text.UTF8Encoding($false)))
Write-Output "profile baseURL: $((Select-String -Path $patch -Pattern 'baseURL').Line.Trim())"

# task files
$art = Join-Path $outDir 'artifacts'
New-Item -ItemType Directory -Force $art | Out-Null
$ids = 'a','b','c','d','e','f','g','h','i','j','k','l','m','n','o','p'
foreach ($id in $ids) {
    $s = Join-Path $root "runs\b-moe-20261117\d18_paced\artifacts\task-d18-$id.txt"
    $d = Join-Path $art "task-pacer-test-$id.txt"
    Copy-Item $s $d -Force
}
Write-Output "task files copied: $(@(Get-ChildItem $art -Filter 'task-pacer-test-*.txt').Count)"
