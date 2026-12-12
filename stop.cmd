@echo off
rem Stops the Codex retry relay: first the restart loop (relay-hidden.vbs), then node.
rem node is found by relay.pid (written by the relay on start) and, as a fallback, by the exact command line
rem the supervisor uses ("codex_retry_relay.mjs" in quotes). Each candidate is checked to be node running
rem codex_retry_relay.mjs before it is stopped, so test runs and a stale pid are never hit.
set PIDFILE=%~dp0relay.pid
powershell -NoProfile -Command "$pf = '%PIDFILE%'; Get-CimInstance Win32_Process -Filter \"Name='wscript.exe'\" | Where-Object { $_.CommandLine -like '*relay-hidden.vbs*' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force; 'stopped supervisor ' + $_.ProcessId }; $ids = @(); if (Test-Path $pf) { $ids += [int]((Get-Content $pf -TotalCount 1).Trim()) }; $ids += @(Get-CimInstance Win32_Process -Filter \"Name='node.exe'\" | Where-Object { $_.CommandLine -like '*\"codex_retry_relay.mjs\"*' } | ForEach-Object { $_.ProcessId }); $ids | Where-Object { $_ } | Sort-Object -Unique | ForEach-Object { $p = Get-CimInstance Win32_Process -Filter \"ProcessId=$_\"; if ($p -and $p.Name -eq 'node.exe' -and $p.CommandLine -like '*codex_retry_relay.mjs*' -and $p.CommandLine -notlike '*.test.mjs*') { Stop-Process -Id $_ -Force; 'stopped ' + $_ } }; Remove-Item $pf -ErrorAction SilentlyContinue"
