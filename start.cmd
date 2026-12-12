@echo off
rem Starts the Codex retry relay in the background (no window) under relay-hidden.vbs,
rem which restarts node if it dies.
setlocal enabledelayedexpansion
set SUPERVISOR=%~dp0relay-hidden.vbs
rem The check looks for the supervisor itself (exact script name), not for node: a node match on
rem "codex_retry_relay" also hits test runs. A relay started by hand without the supervisor is harmless:
rem the new node gets EADDRINUSE, exits 0 and the supervisor stops.
powershell -NoProfile -WindowStyle Hidden -Command "if (-not (Get-CimInstance Win32_Process -Filter \"Name='wscript.exe'\" | Where-Object { $_.CommandLine -like '*relay-hidden.vbs*' })) { Start-Process -FilePath 'wscript.exe' -ArgumentList '\"%SUPERVISOR%\"' }"
set CODE=
for /l %%i in (1,1,10) do (
  rem timeout /t fails with "Input redirection is not supported" when stdin is redirected; ping works everywhere
  ping -n 2 127.0.0.1 >nul
  for /f %%c in ('curl.exe --noproxy 127.0.0.1 -s -o NUL -w "%%{http_code}" --max-time 2 "http://127.0.0.1:8787/_relay/health"') do set CODE=%%c
  if "!CODE!"=="200" goto ok
)
echo relay start failed, last http=!CODE!
exit /b 1
:ok
echo relay OK (http=!CODE!)
