# Starts a local 3-node raftkv cluster. Clients connect to ports 6381-6383.
# Usage: .\scripts\run_cluster.ps1 [-NoFsync]      Stop with: Get-Process kvserver | Stop-Process
param([switch]$NoFsync)

$root = Split-Path -Parent $PSScriptRoot
$exe = Join-Path $root "build\kvserver.exe"
$cluster = "1@127.0.0.1:7001:6381,2@127.0.0.1:7002:6382,3@127.0.0.1:7003:6383"
New-Item -ItemType Directory -Force (Join-Path $root "data") | Out-Null

foreach ($id in 1..3) {
  $argList = @("--id", $id, "--cluster", $cluster, "--data-dir", (Join-Path $root "data\node$id"))
  if ($NoFsync) { $argList += "--no-fsync" }
  Start-Process -FilePath $exe -ArgumentList $argList -WindowStyle Hidden `
    -RedirectStandardError (Join-Path $root "data\node$id.log")
  Write-Host "started node $id (client port 638$id), log: data\node$id.log"
}
