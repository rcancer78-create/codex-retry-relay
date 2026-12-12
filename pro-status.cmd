@echo off
rem Checks relay.log: is the Pro account getting answers on the first attempt again (relay no longer needed)?
rem Arguments are passed through (default: --minutes 30): pro-status.cmd --hours 72 --min-requests 30
rem Exit code: 0 = relay looks unnecessary, 1 = still needed, 2 = not enough data.
chcp 65001 >nul
set "NODE=node"
where node >nul 2>nul || set "NODE=C:\Program Files\nodejs\node.exe"
"%NODE%" "%~dp0relay_status.mjs" --minutes 30 %*
set RC=%ERRORLEVEL%
rem keep the window open when started by double-click from Explorer
echo %cmdcmdline% | find /i "%~0" >nul && pause
exit /b %RC%
