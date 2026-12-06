# ACP Hub：多 Agent MCP-ACP 双向桥接 + 实时监控台 + 共享审计 Skill

将 **Codex**、**Antigravity (`agy`)**（以及可选 Claude）通过 **ACP (Agent Client Protocol)** 统一接入的本地多 Agent 协同基础设施。

## 仓库结构

```text
acp-hub/
├── src/
│   ├── mcp-acp-server.mjs      # 有状态 MCP-to-ACP 双向桥接服务（支持多轮复用、progress 心跳、空闲回收、模型/强度切换）
│   ├── orchestrator.mjs        # 串行流水线调度器（支持评审 Agent 并行预热）
│   ├── agents.config.mjs       # Agent 启动命令与流水线分工配置
│   └── trace-tap.mjs           # 无侵入 WebStreams NDJSON 抓包器（落盘至 traces/）
├── monitor/
│   ├── monitor.mjs             # 零依赖 Node HTTP + SSE 分析服务端（端口 4318）
│   ├── monitor.html            # 实时监控与性能分析看板（深海/浅色双主题、两级模型/强度切换）
│   └── start-monitor.vbs       # Windows 静默常驻自启入口
├── skills/
│   └── acp-telemetry-audit/    # Codex 与 Antigravity 共用的审计与 Windows 命令选型 Skill
│       ├── SKILL.md
│       └── analyze_failures.mjs
├── AGENTS.md                   # 共享 Skill 索引
├── package.json
└── .gitignore
```

## 快速开始

```powershell
npm ci
npm run monitor   # 启动监控面板：http://127.0.0.1:4318
npm run audit     # 统计 traces/ 中的失败工具调用
```

## 双向 MCP 注册示例

- **在 Antigravity 中注册 Codex**：
  ```powershell
  agy mcp add acp-codex -- node "<path-to-acp-hub>\src\mcp-acp-server.mjs" --agents codex
  ```
- **在 Codex 中注册 Antigravity**（建议在 `~/.codex/config.toml` 配 `tool_timeout_sec = 900`）：
  ```powershell
  codex mcp add acp-antigravity -- node "<path-to-acp-hub>\src\mcp-acp-server.mjs" --agents agy
  ```
