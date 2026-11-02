// Received-image installation: native member restart at each pointer boundary.
//   zig build repl-generation-probe
//   node tests/e2e/generation-crash.js
// This checks process SIGKILL recovery; unit I/O faults check sync ordering.
'use strict';
const fs = require('fs');
const path = require('path');
const { spawn } = require('child_process');

const root = path.resolve(__dirname, '../..');
const binary = path.join(root, 'zig-out/bin/repl-generation-probe');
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

async function wait_boundary(probe) {
  let reached;
  const boundary = new Promise((resolve) => { reached = resolve; });
  const observe = () => {
    if (probe.output.text.includes('generation-boundary\n')) reached();
  };
  probe.child.stdout.on('data', observe);
  observe();
  try {
    await bounded(Promise.race([
      boundary,
      probe.completed.then(() => {
        throw new Error(`probe exited before boundary\n${probe.output.text}`);
      }),
    ]), probe, 'generation boundary');
  } finally { probe.child.stdout.off('data', observe); }
}

async function check(directory, expected, kind) {
  const probe = launch(['check', directory, expected, kind]);
  const result = await bounded(probe.completed, probe, 'native member recovery');
  if (result.code !== 0 || probe.output.error ||
      !probe.output.text.includes('generation-recovered\n')) {
    throw new Error(`recovery failed ${JSON.stringify(result)}\n${probe.output.text}`);
  }
}

async function run_case(mode, phase, expected, kind) {
  const directory = fs.mkdtempSync(path.join(temporary, 'generation-crash-'));
  let probe;
  try {
    probe = launch([mode, directory, phase, kind]);
    if (phase === 'complete') {
      const result = await bounded(probe.completed, probe, phase);
      if (result.code !== 0 || !probe.output.text.includes('generation-published\n')) {
        throw new Error(`publication failed\n${probe.output.text}`);
      }
    } else {
      await wait_boundary(probe);
      probe.child.kill('SIGKILL');
      const result = await bounded(probe.completed, probe, 'SIGKILL');
      if (result.signal !== 'SIGKILL') throw new Error(`unexpected exit ${JSON.stringify(result)}`);
    }
    // The legacy pair must survive selection of the new pair byte for byte.
    const voter_path = path.join(directory, 'member.log.repl/replication.state');
    const before = kind === 'existing' ? fs.readFileSync(voter_path) : null;
    await check(directory, expected, kind);
    await check(directory, expected, kind);
    if (before) {
      if (fs.existsSync(voter_path)) {
        if (!before.equals(fs.readFileSync(voter_path))) {
          throw new Error('recovery changed the old voter file');
        }
      } else {
        const metadata = fs.readFileSync(path.join(directory, 'member.log.repl/member.meta'));
        if (metadata.length !== 96 || metadata.readUInt32LE(8) !== 2) {
          throw new Error('legacy voter removed without selecting a new generation');
        }
      }
    }
  } finally {
    if (probe && live.has(probe.child)) {
      probe.child.kill('SIGKILL');
      await probe.completed;
    }
    if (process.env.KEEP_GENERATION_CRASH) console.log(`  artifact ${directory}`);
    else fs.rmSync(directory, { recursive: true, force: true });
  }
}

async function main() {
  fs.mkdirSync(temporary, { recursive: true });
  let pass = 0;
  let fail = 0;
  const cases = [
    ['receiving', 'old'], ['image_synced', 'old'], ['image_durable', 'old'],
    ['generation_durable', 'old'], ['pointer_synced', 'old'], ['pointer_installed', 'either'],
    ['pointer_durable', 'new'], ['complete', 'new'],
  ];
  for (const mode of ['publish', 'adopt']) {
    for (const kind of ['existing', 'new']) {
      for (const [phase, expected] of cases) {
        try {
          await run_case(mode, phase, expected, kind);
          console.log(`  ok ${mode} ${kind} ${phase}: authority, image, history and reopen`);
          pass += 1;
        } catch (error) {
          console.error(`  FAIL ${mode} ${kind} ${phase}: ${error.stack || error}`);
          fail += 1;
        }
      }
    }
  }
  console.log(`generation-crash: ${pass} pass / ${fail} fail`);
  if (fail) process.exitCode = 1;
}
main().catch((error) => { console.error(error); process.exitCode = 1; });
