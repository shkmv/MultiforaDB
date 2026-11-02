// Self-contained snapshot publication crash gate. Build the probe first:
//   zig build repl-snapshot-probe
//   node tests/e2e/snapshot-crash.js
// SIGKILL checks process recovery; directory-sync ordering/failures also have
// injected-I/O unit gates. This is not a simulated power-loss test.
'use strict';
const fs = require('fs');
const path = require('path');
const { spawn } = require('child_process');

const root = path.resolve(__dirname, '../..');
const binary = path.join(root, 'zig-out/bin/repl-snapshot-probe');
const temporary = path.join(root, '.zig-cache/tmp');
const live = new Set();
process.on('exit', () => { for (const child of live) child.kill('SIGKILL'); });

function launch(args) {
  const child = spawn(binary, args, { cwd: root, stdio: ['ignore', 'pipe', 'pipe'] });
  live.add(child);
  const output = { text: '', error: null };
  const collect = (bytes) => {
    output.text += bytes.toString();
    if (output.text.length > 1024 * 1024) {
      output.error = new Error('probe output exceeded 1 MiB');
      child.kill('SIGKILL');
    }
  };
  child.stdout.on('data', collect);
  child.stderr.on('data', collect);
  const completed = new Promise((resolve) => {
    child.once('exit', (code, signal) => {
      live.delete(child);
      resolve({ code, signal });
    });
    child.once('error', (error) => {
      output.error = error;
      live.delete(child);
      resolve({ code: -1, signal: null });
    });
  });
  return { child, output, completed };
}

async function bounded(promise, probe, label) {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => {
          probe.child.kill('SIGKILL');
          reject(new Error(`${label} exceeded 30 seconds\n${probe.output.text}`));
        }, 30000);
      }),
    ]);
  } finally { clearTimeout(timer); }
}

async function waitBoundary(probe) {
  let resolveBoundary;
  const boundary = new Promise((resolve) => { resolveBoundary = resolve; });
  const observe = () => {
    if (probe.output.text.includes('snapshot-boundary\n')) resolveBoundary();
  };
  probe.child.stdout.on('data', observe);
  observe();
  try {
    await bounded(Promise.race([
      boundary,
      probe.completed.then(() => { throw new Error(`probe exited before boundary\n${probe.output.text}`); }),
    ]), probe, 'publication boundary');
  } finally { probe.child.stdout.off('data', observe); }
}

async function check(directory, expected) {
  const probe = launch(['check', directory, expected]);
  const result = await bounded(probe.completed, probe, 'recovery');
  if (result.code !== 0 || probe.output.error ||
      !probe.output.text.includes('recovered 4 100 7 8 committed voter-kept')) {
    throw new Error(`recovery failed ${JSON.stringify(result)}\n${probe.output.text}`);
  }
}

async function runCase(phase, expected) {
  const directory = fs.mkdtempSync(path.join(temporary, 'snapshot-crash-'));
  let probe;
  try {
    probe = launch(['publish', directory, phase]);
    if (phase === 'complete') {
      const result = await bounded(probe.completed, probe, phase);
      if (result.code !== 0 || !probe.output.text.includes('published\n')) {
        throw new Error(`publication failed\n${probe.output.text}`);
      }
    } else {
      await waitBoundary(probe);
      probe.child.kill('SIGKILL');
      const result = await bounded(probe.completed, probe, 'SIGKILL');
      if (result.signal !== 'SIGKILL') throw new Error(`unexpected exit ${JSON.stringify(result)}`);
    }
    await check(directory, expected);
  } finally {
    if (probe && live.has(probe.child)) {
      probe.child.kill('SIGKILL');
      await probe.completed;
    }
    if (process.env.KEEP_SNAPSHOT_CRASH) console.log(`  artifact ${directory}`);
    else fs.rmSync(directory, { recursive: true, force: true });
  }
}

async function main() {
  fs.mkdirSync(temporary, { recursive: true });
  let pass = 0;
  let fail = 0;
  const cases = [
    ['archive_synced', '0'], ['archive_installed', '0'], ['archive_durable', '0'],
    ['tail_synced', '0'], ['journal_installed', 'either'], ['journal_durable', '2'],
    ['complete', '2'],
  ];
  for (const [phase, expected] of cases) {
    try {
      await runCase(phase, expected);
      console.log(`  ok ${phase}: documents, replies, committed prefix and voter retained`);
      pass += 1;
    } catch (error) {
      console.error(`  FAIL ${phase}: ${error.stack || error}`);
      fail += 1;
    }
  }
  console.log(`snapshot-crash: ${pass} pass / ${fail} fail`);
  if (fail) process.exitCode = 1;
}
main().catch((error) => { console.error(error); process.exitCode = 1; });
