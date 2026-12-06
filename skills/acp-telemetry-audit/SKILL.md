---
name: acp-telemetry-audit
description: 供 Codex 和 Antigravity 共用的 ACP 通信审计、失败命令统计、Windows 命令选型规范与多 Agent 提效准则。
---

# ACP 通信审计与 Windows 工具选型规范

审计 ACP 跟踪日志、排查失败或耗时较长的工具调用，或在 Windows 环境下进行 Codex 与 Antigravity 多 Agent 协作时，均使用本共享 Skill。

## 1. 失败命令统计

在仓库根目录运行以下命令（默认扫描仓库下的 `traces/*.jsonl`，也支持 `--dir` 指定其他目录）：

```powershell
npm run audit
node .\skills\acp-telemetry-audit\analyze_failures.mjs --dir '<path-to-traces>'
```

脚本按 `toolCallId` 配对 `tool_call` 与 `tool_call_update`，按最终状态分类统计失败并输出排行。

## 2. Windows 命令与工具选型决策矩阵

为避免随意混用 PowerShell、Python、Node 与 `cmd` 导致冷启动浪费、编码乱码或引号转义失败，所有 Agent 统一按以下矩阵选型：

| 场景 | 默认首选 | 何时切换其他工具 |
|---|---|---|
| **代码与文件搜索** | 有 `.codegraph/` 时优先用 **CodeGraph MCP**；否则直接用 **`rg`**（`rg --files` 找文件，`rg -n` 搜文本，字面量加 `-F`，自带 `.gitignore` 过滤） | 已有原生文件工具（如 `read_file` / `ctx_search`）直接用原生工具；仅在已有 PowerShell 管道或 `rg` 不可用时用 `Select-String` |
| **JSON / JSONL / 日志解析** | 单个小 JSON 且已在 `pwsh` 管道中用 **`ConvertFrom-Json`**；大 JSONL / 多文件日志统计统一用 **Node.js**（单次进程流式逐行解析） | 仅当项目本身是 Python 生态、依赖 Python 库，或需处理超出 JS 安全范围的大整数时才用 **Python**（务必显式 `-X utf8` 或 `PYTHONUTF8=1`） |
| **文件系统 / 进程 / 系统服务** | 统一用 **PowerShell 7 (`pwsh`) 原生 cmdlet**（`Test-Path`、`Get-Item`、`Copy-Item`、`Get-Process`、`Get-Service`），精确路径尽量加 `-LiteralPath` | 严禁为了简单操作套一层 `cmd /c` 或 `bash -c`；**仅在**必须执行 `.bat`/`.cmd` 入口或 `cmd` 专属内置命令时才用 `cmd.exe` |
| **HTTP 请求与大文件下载** | 独立接口探测与大文件下载统一用 **`curl.exe`**（加 `--connect-timeout` / `--fail-with-body` / `--fail -o`，速度远快于 PowerShell 5.1） | 已在 Node 流程中直接用内置 **`fetch`**；仅在 PowerShell 内需要直接反序列化对象时用 `irm`（并注意 `$ProgressPreference = 'SilentlyContinue'`） |

## 3. Windows / ACP 执行硬规则

1. **单层 Shell，禁止嵌套套壳**：直接从 `pwsh` 调用可执行文件，避免 `cmd /c`、`bash -c` 或嵌套 `powershell -Command` 破坏引号与反斜杠转义；含空格路径一律加引号并用 `&` 调用。
2. **代码与数据分离**：多行脚本优先用 Here-String 管道（`@' ... '@ | node --input-type=module -`）或写入临时 `.mjs`/`.ps1`/`.py` 文件执行，不要把复杂引号塞进单行 `-e`/`-Command`。
3. **边界显式 UTF-8 无 BOM**：写文件统一 UTF-8 无 BOM（PowerShell 用 `-Encoding utf8NoBOM`）；Python 文本 I/O 显式指定 `encoding='utf-8'` 或 `-X utf8`；避免用 `Write-Host` 干扰管道捕获。
4. **批量合并与精确退出码**：
   - 将互不依赖的只读搜索与文件读取合并到单次 Shell / 运行时进程中执行，禁止对每个文件单独拉起一次 `pwsh` / `node` / `python`。
   - 原生命令后立即读取 `$LASTEXITCODE`：对 `rg` 而言，`0` = 有匹配、`1` = 无匹配（非错误）、`2` = 参数/正则报错；在 PowerShell 5.1 环境下匹配双引号 `"` 一律改用 `\x22`。
   - 跑 `git status` 前先 `Test-Path -LiteralPath .git`；禁止把标准输入管道传给 `node --check`；避免探查 `C:\Program Files\WindowsApps` 等受限目录。
5. **Agent 间全英文通信**：通过 ACP / `acp_ask` 进行多 Agent 内部协作时，Prompt、回复与会话标题统一使用简洁英文；仅在最终向用户汇报时由主控 Agent 整理为中文。
