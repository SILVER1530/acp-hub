import { createReadStream } from 'node:fs';
import { readdir } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { stripVTControlCharacters } from 'node:util';

const defaultDir = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..', 'traces');
const categories = [
  'rg_no_match_or_error',
  'git_non_repo',
  'node_check_pipe',
  'windows_permission_or_pwsh',
  'other',
];

function classify(command, diagnostic) {
  if (/not a git repository/i.test(diagnostic)) {
    return 'git_non_repo';
  }
  if (/\|\s*(?:&\s*)?node(?:\.exe)?\s+--check\b/i.test(command)) {
    return 'node_check_pipe';
  }
  if (/access (?:is )?denied|permission denied|unauthorizedaccessexception|commandnotfoundexception|parsererror|itemnotfoundexception|cannot find path|EPERM|EACCES|拒绝访问/i.test(diagnostic)
    || /\\WindowsApps\b|(?:^|[;|\n])\s*(?:&\s*)?pwsh(?:\.exe)?(?=\s|$)/i.test(command)) {
    return 'windows_permission_or_pwsh';
  }
  if (/(?:^|[;|\n])\s*(?:&\s*)?rg(?:\.exe)?(?=\s|$)/i.test(command)
    || /^rg:/im.test(diagnostic)) {
    return 'rg_no_match_or_error';
  }
  return 'other';
}

async function readTrace(file) {
  const calls = new Map();
  let invalidLines = 0;
  const lines = createInterface({ input: createReadStream(file), crlfDelay: Infinity });

  for await (const line of lines) {
    if (!line.trim()) continue;
    let row;
    try {
      row = JSON.parse(line.replace(/^\uFEFF/, ''));
    } catch {
      invalidLines++;
      continue;
    }

    const event = row?.msg?.params?.update ?? row?.params?.update ?? row;
    const eventType = event?.sessionUpdate ?? event?.type;
    const id = event?.toolCallId;
    if (typeof id !== 'string' || !id) continue;
    if (eventType !== 'tool_call' && eventType !== 'tool_call_update') continue;

    if (!calls.has(id)) calls.set(id, { started: false, diagnostic: [] });
    const call = calls.get(id);
    if (eventType === 'tool_call') call.started = true;
    if (typeof event.status === 'string') call.status = event.status;

    const command = event.rawInput?.command ?? event.rawInput?.CommandLine ?? event.command;
    if (typeof command === 'string' && command.trim()) call.command = command.trim();
    if (typeof event.title === 'string' && event.title.trim()) call.title = event.title.trim();

    const delta = event._meta?.terminal_output_delta?.data;
    if (typeof delta === 'string') call.diagnostic.push(delta);
    for (const output of [event.rawOutput, event.content, event.error]) {
      if (output != null) {
        call.diagnostic.push('\n', typeof output === 'string' ? output : JSON.stringify(output), '\n');
      }
    }
  }

  return { calls, invalidLines };
}

function displayCommand(command) {
  const oneLine = stripVTControlCharacters(command).replace(/\s+/g, ' ');
  return oneLine.length > 160 ? `${oneLine.slice(0, 159)}…` : oneLine;
}

async function main(args) {
  if (args.length && (args.length !== 2 || args[0] !== '--dir' || !args[1].trim() || args[1].startsWith('--'))) {
    throw new Error('用法：node analyze_failures.mjs [--dir <path>]');
  }
  const dir = args[1] ?? defaultDir;
  const entries = await readdir(dir, { withFileTypes: true });
  const files = entries.filter(entry => entry.isFile() && /\.jsonl$/i.test(entry.name));
  const counts = new Map(categories.map(category => [category, 0]));
  const commands = new Map();
  let failures = 0;
  let invalidLines = 0;

  for (const file of files) {
    const trace = await readTrace(join(dir, file.name));
    invalidLines += trace.invalidLines;
    for (const call of trace.calls.values()) {
      if (!call.started || call.status !== 'failed') continue;
      failures++;
      const command = call.command ?? call.title ?? '（未记录命令）';
      const category = classify(command, stripVTControlCharacters(call.diagnostic.join('')));
      counts.set(category, counts.get(category) + 1);
      commands.set(command, (commands.get(command) ?? 0) + 1);
    }
  }

  console.log(`扫描 ${files.length} 个日志 · 失败 ${failures} 次`);
  if (invalidLines) console.log(`跳过 ${invalidLines} 行无效 JSON`);
  console.log('分类                               次数');
  for (const [category, count] of counts) {
    console.log(`${category.padEnd(35)}${count}`);
  }

  if (!commands.size) return;
  console.log('\n失败次数最多的命令（最多 10 条）');
  const topCommands = [...commands].sort(([left, leftCount], [right, rightCount]) =>
    rightCount - leftCount || left.localeCompare(right)).slice(0, 10);
  for (const [command, count] of topCommands) {
    console.log(`${String(count).padStart(4)}  ${displayCommand(command)}`);
  }
}

main(process.argv.slice(2)).catch(error => {
  console.error(`审计失败：${error.message}`);
  process.exitCode = 1;
});
