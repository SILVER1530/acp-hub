' Start ACP Monitor silently using relative repository paths
Set fso = CreateObject("Scripting.FileSystemObject")
Set WshShell = CreateObject("WScript.Shell")
monitorDir = fso.GetParentFolderName(WScript.ScriptFullName)
repoRoot = fso.GetParentFolderName(monitorDir)
monitorScript = fso.BuildPath(monitorDir, "monitor.mjs")
WshShell.CurrentDirectory = repoRoot
WshShell.Run "node.exe """ & monitorScript & """ --port 4318", 0, False
