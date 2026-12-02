# Builds raftkv with g++ (MSYS2 / MinGW-w64) without needing CMake.
# Usage: .\build.ps1 [-Debug]
param([switch]$Debug)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
New-Item -ItemType Directory -Force build | Out-Null

$flags = @("-std=c++20", "-Wall", "-Wextra", "-Wpedantic", "-pthread", "-Isrc", "-Itests")
if ($Debug) { $flags += @("-O0", "-g") } else { $flags += @("-O2", "-DNDEBUG") }
$libs = @()
if ($IsWindows -or $env:OS -eq "Windows_NT") { $libs += "-lws2_32" }

$lib = @(
  "src/common/net.cpp",
  "src/raft/message.cpp",
  "src/raft/log_store.cpp",
  "src/raft/raft_node.cpp",
  "src/raft/tcp_transport.cpp",
  "src/kv/resp.cpp",
  "src/kv/kv_state_machine.cpp",
  "src/kv/kv_server.cpp",
  "src/kv/resp_client.cpp"
)

$objs = @()
foreach ($src in $lib) {
  $obj = "build/" + ([IO.Path]::GetFileNameWithoutExtension($src)) + ".o"
  & g++ @flags -c $src -o $obj
  if ($LASTEXITCODE -ne 0) { throw "compile failed: $src" }
  $objs += $obj
}

$targets = @{
  "kvserver"     = @("tools/kvserver_main.cpp")
  "kvbench"      = @("tools/kvbench.cpp")
  "kvcli"        = @("tools/kvcli.cpp")
  "raftkv_tests" = @("tests/test_main.cpp", "tests/test_unit.cpp", "tests/test_raft.cpp", "tests/test_integration.cpp")
}
foreach ($name in $targets.Keys) {
  & g++ @flags @($targets[$name]) @objs @libs -o "build/$name"
  if ($LASTEXITCODE -ne 0) { throw "link failed: $name" }
  Write-Host "built build/$name"
}
