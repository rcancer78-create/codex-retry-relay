' Starts the Codex retry relay without a console window and restarts it if node dies.
' Exit code 0 means "port already owned by a running relay" (EADDRINUSE) -> stop the loop.
' Connect directly to the upstream.
' stop.cmd ends this supervisor first and then node, so a manual stop is not undone.
Set sh = CreateObject("WScript.Shell")
sh.CurrentDirectory = CreateObject("Scripting.FileSystemObject").GetParentFolderName(WScript.ScriptFullName)
Do
  code = sh.Run("""C:\Program Files\nodejs\node.exe"" ""codex_retry_relay.mjs"" --suppress-models-etag", 0, True)
  If code = 0 Then Exit Do
  WScript.Sleep 3000
Loop
