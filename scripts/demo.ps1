# End-to-end raftkv demo: start a 3-node cluster, write data, crash the leader, keep
# serving from the new leader, restart the old leader and watch it catch up.
# Usage: .\scripts\demo.ps1          (run .\build.ps1 first)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$bin = Join-Path $root "build"
$cluster = "1@127.0.0.1:7001:6381,2@127.0.0.1:7002:6382,3@127.0.0.1:7003:6383"
$all = "127.0.0.1:6381,127.0.0.1:6382,127.0.0.1:6383"
$data = Join-Path $root "data\demo"
$procs = @{}

function Step($text) { Write-Host "`n=== $text ===" -ForegroundColor Cyan }
function Kv { & "$bin\kvcli.exe" --addrs $all @args }
function Status($id) { (& "$bin\kvcli.exe" --addrs "127.0.0.1:638$id" --raw RAFTSTATUS).Trim('"') }
function Start-Node($id) {
  $procs[$id] = Start-Process -FilePath "$bin\kvserver.exe" -PassThru -WindowStyle Hidden `
    -ArgumentList @("--id", $id, "--cluster", $cluster, "--data-dir", "$data\node$id") `
    -RedirectStandardError "$data\node$id.log"
}
function Show-Cluster {
  foreach ($id in 1..3) {
    if ($procs[$id] -and -not $procs[$id].HasExited) { Write-Host "  node $id  $(Status $id)" }
    else { Write-Host "  node $id  (down)" -ForegroundColor DarkGray }
  }
}
function Leader {
  foreach ($id in 1..3) {
    if ($procs[$id] -and -not $procs[$id].HasExited -and (Status $id) -match "role:leader") { return $id }
  }
}
function Wait-Leader {
  for ($i = 0; $i -lt 50; $i++) { $l = Leader; if ($l) { return $l }; Start-Sleep -Milliseconds 100 }
  throw "no leader elected"
}

try {
  Remove-Item -Recurse -Force $data -ErrorAction SilentlyContinue
  New-Item -ItemType Directory -Force $data | Out-Null

  Step "1. Start a 3-node cluster (Raft on ports 7001-7003, clients on 6381-6383)"
  foreach ($id in 1..3) { Start-Node $id }
  $leader = Wait-Leader
  Show-Cluster

  Step "2. Write and read through the leader (node $leader)"
  Write-Host "> SET user:1 Sachin";    Kv SET user:1 Sachin
  Write-Host "> SET city Bengaluru";   Kv SET city Bengaluru
  Write-Host "> GET user:1";           Kv GET user:1
  Write-Host "> DEL city";             Kv DEL city
  Write-Host "> GET city";             Kv GET city

  $follower = (1..3 | Where-Object { $_ -ne $leader })[0]
  Step "3. A follower (node $follower) redirects clients to the leader"
  Write-Host "> GET user:1   (sent directly to node $follower)"
  & "$bin\kvcli.exe" --addrs "127.0.0.1:638$follower" --raw GET user:1

  Step "4. Crash the leader (kill node $leader's process)"
  Stop-Process -Id $procs[$leader].Id -Force
  $procs[$leader].WaitForExit()
  $sw = [Diagnostics.Stopwatch]::StartNew()
  $newLeader = Wait-Leader
  Write-Host "  new leader: node $newLeader, elected $($sw.ElapsedMilliseconds) ms after the crash"
  Show-Cluster

  Step "5. The surviving majority keeps serving, with no data lost"
  Write-Host "> GET user:1";                 Kv GET user:1
  Write-Host "> SET after-crash still-works"; Kv SET after-crash still-works

  Step "6. Restart node ${leader}: it replays its on-disk log and catches up from the new leader"
  Start-Node $leader
  Start-Sleep -Milliseconds 1500
  Show-Cluster

  Step "7. Benchmark: 16 clients x 32 pipelined writes, fsync on every commit"
  & "$bin\kvbench.exe" --addrs $all --clients 16 --pipeline 32 --requests 100000
}
finally {
  foreach ($p in $procs.Values) { if ($p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force } }
}
