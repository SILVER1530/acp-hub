' 静默启动 ACP 监控面板常驻服务（自动定位仓库根目录，无黑框窗口）
Set fso = CreateObject("Scripting.FileSystemObject")
Set WshShell = CreateObject("WScript.Shell")
monitorDir = fso.GetParentFolderName(WScript.ScriptFullName)
repoRoot = fso.GetParentFolderName(monitorDir)
monitorScript = fso.BuildPath(monitorDir, "monitor.mjs")
WshShell.CurrentDirectory = repoRoot
WshShell.Run "node """ & monitorScript & """ --port 4318", 0, False
