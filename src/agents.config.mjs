// ACP Agent 配置：定义启动命令与权限策略
//
// policy:
//   "write"    - 允许读写文件与执行命令（同一步骤只有一个可写 Agent）
//   "readonly" - 拒绝 edit/delete/move，仅允许读取/搜索/只读命令
export const AGENTS = {
  codex: { title: "Codex", command: "codex-acp", args: [] },
  agy: { title: "Antigravity", command: "agy", args: ["acp", "--dangerously-skip-permissions"] },
  // 可选：如配置了 GEMINI_API_KEY 或 Vertex AI / 兼容 API，可切回 gemini 或 claude
  gemini: { title: "Gemini", command: "gemini", args: ["--acp"] },
  claude: { title: "Claude", command: "claude-agent-acp", args: [] },
};

// 流水线按顺序执行，每一步的 prompt 可读取原始 task 及前面步骤的输出 out.<stepId>
export const PIPELINE = [
  {
    id: "implement",
    agent: "codex",
    policy: "write",
    prompt: ({ task }) => `You are the IMPLEMENTER in a two-agent team (Codex implements/fixes, Antigravity reviews/tests).

Task:
${task}

Efficiency rules:
- Batch independent file reads/searches into single commands instead of many tiny sequential calls.
- Implement in the current working directory and keep the change focused.
- Reply with a concise summary: files changed, verification command, and pass/fail result.`,
  },
  {
    id: "review",
    agent: "agy",
    policy: "readonly",
    prompt: ({ task, out }) => `You are the REVIEWER in a two-agent team. Do NOT modify any files.

Original task:
${task}

The implementer (Codex) reported:
${out.implement}

Review the code in the current working directory for bugs, missed requirements and risky choices.
Batch your file reads/searches to minimize tool-call overhead.
Reply with a numbered list of concrete issues (file:line, problem, suggested fix).
If there is nothing worth changing, reply exactly: LGTM`,
  },
  {
    id: "fix",
    agent: "codex",
    policy: "write",
    // 如果 Reviewer 回复 LGTM，则跳过修复步骤
    when: ({ out }) => !/^\s*LGTM\s*$/i.test(out.review ?? ""),
    prompt: ({ out }) => `The reviewer (Antigravity) left this feedback on your work:

${out.review}

Fix the issues you agree with; for any you reject, say why in one line.
Reply with a short summary of what changed.`,
  },
  {
    id: "test",
    agent: "agy",
    policy: "write",
    prompt: ({ task, out }) => `You are the TESTER in a two-agent team.

Original task:
${task}

Implementer summary:
${out.fix ?? out.implement}

Write or extend automated tests for this work in the current working directory, run them,
and report: which tests you added, the command you ran, and pass/fail with any failures quoted.
Do not change non-test code.`,
  },
];
