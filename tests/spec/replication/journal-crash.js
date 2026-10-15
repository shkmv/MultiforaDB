// Self-contained SIGKILL gate for the isolated journal. No network or Docker.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn, spawnSync } = require('node:child_process');

const binary = path.resolve(__dirname, '../../../zig-out/bin/repl-journal-probe');
const recovery_binary = path.resolve(__dirname, '../../../zig-out/bin/repl-recovery-probe');
const apply_binary = path.resolve(__dirname, '../../../zig-out/bin/repl-apply-probe');
const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'multiforadb-p4-journal-'));
const children = new Set();

function cleanup() {
  for (const child of children) child.kill('SIGKILL');
  fs.rmSync(directory, { recursive: true, force: true });
}
process.on('exit', cleanup);
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => process.exit(signal === 'SIGINT' ? 130 : 143));
}

async function kill_at_marker(mode, filename, marker, executable = binary) {
  const child = spawn(executable, [mode, filename], { stdio: ['pipe', 'pipe', 'pipe'] });
  children.add(child);
  let output = '', errors = '', killed = false;
  return await new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      reject(new Error(`timeout waiting for ${marker}: ${output}\n${errors}`));
    }, 15000);
    child.on('error', error => { clearTimeout(timer); reject(error); });
    child.stderr.on('data', data => { errors += data; });
    child.stdout.on('data', data => {
      output += data;
      if (!killed && output.includes(`${marker}\n`)) {
        killed = true;
        child.kill('SIGKILL');
      }
    });
    child.on('exit', (code, signal) => {
      clearTimeout(timer);
      children.delete(child);
      if (killed && signal === 'SIGKILL') resolve(output);
      else reject(new Error(`fixture exited ${code}/${signal}: ${output}\n${errors}`));
    });
  });
}

function check(filename, count, codec = false) {
  const mode = codec ? 'check-codec' : 'check';
  const result = spawnSync(binary, [mode, filename], { encoding: 'utf8', timeout: 15000 });
  assert.equal(result.error, undefined);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stdout, codec ? `codec ${count} ${count === 2 ? 1 : 0}\n` : `checked ${count}\n`);
}

function check_state(filename, expected) {
  const result = spawnSync(binary, ['state-check', filename], { encoding: 'utf8', timeout: 15000 });
  assert.equal(result.error, undefined);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stdout, `state ${expected}\n`);
  assert.equal(fs.statSync(filename).size, 128, 'state snapshots must remain bounded');
}

async function main() {
  assert.ok(fs.existsSync(binary), 'run: mise exec -- zig build repl-journal-probe');
  const complete = path.join(directory, 'complete.log');
  await kill_at_marker('complete', complete, 'durable');
  check(complete, 2);
  check(complete, 2);
  console.log('PASS: fsynced outcome and whole transaction survive SIGKILL/repeated reopen');

  const partial = path.join(directory, 'partial.log');
  await kill_at_marker('partial', partial, 'partial');
  assert.equal(fs.statSync(partial).size, 222, 'fixture must stop after the transaction body');
  check(partial, 1);
  assert.equal(fs.statSync(partial).size, 149, 'recovery must truncate only the incomplete frame');
  check(partial, 1);
  console.log('PASS: SIGKILL before completion footer cannot expose a partial transaction');
  const codec_complete = path.join(directory, 'codec-complete.log');
  await kill_at_marker('codec-complete', codec_complete, 'durable');
  check(codec_complete, 2, true);
  check(codec_complete, 2, true);
  console.log('PASS: resolved mutation and exact retry result survive together after fsync');

  const codec_partial = path.join(directory, 'codec-partial.log');
  await kill_at_marker('codec-partial', codec_partial, 'partial');
  assert.equal(fs.statSync(codec_partial).size, 663, 'fixture must stop before the retry frame footer');
  check(codec_partial, 1, true);
  assert.equal(fs.statSync(codec_partial).size, 325, 'mutation and retry history must both disappear');
  check(codec_partial, 1, true);
  console.log('PASS: a torn resolved frame cannot split its mutation from retry history');
  for (const [stage, marker, expected] of [
    ['complete', 'durable', '2 2 4 10 123'],
    ['before', 'before-rename', '1 1 3 0 0'],
    ['after', 'after-rename', '2 2 4 10 123'],
  ]) {
    const filename = path.join(directory, `state-${stage}`);
    await kill_at_marker(`state-${stage}`, filename, marker);
    check_state(filename, expected);
    check_state(filename, expected);
    console.log(`PASS: state SIGKILL ${stage}; complete vote/anchor preserved, double vote refused`);
  }
  for (const [stage, marker, count] of [
    ['before', 'before-truncate', 2],
    ['after', 'after-truncate', 1],
    ['complete', 'durable', 1],
  ]) {
    const dirname = path.join(directory, `ledger-${stage}`);
    fs.mkdirSync(dirname);
    await kill_at_marker(`ledger-${stage}`, dirname, marker);
    for (let reopen = 0; reopen < 2; reopen++) {
      const result = spawnSync(binary, ['ledger-check', dirname], {
        encoding: 'utf8', timeout: 15000,
      });
      assert.equal(result.error, undefined);
      assert.equal(result.status, 0, result.stderr);
      assert.equal(result.stdout, `ledger ${count} 1\n`);
    }
    console.log(`PASS: suffix SIGKILL ${stage}; exact committed prefix survives and is protected`);
  }
  for (const [stage, marker, truncated] of [
    ['wal', 'durable', false],
    ['before-truncate', 'before-truncate', false],
    ['checkpoint', 'durable', true],
  ]) {
    const filename = path.join(directory, `engine-${stage}`);
    const output = await kill_at_marker(`engine-${stage}`, filename, marker);
    const expected = output.split('\n').find(line => /^engine [0-9a-f]{32}$/.test(line));
    assert.ok(expected, `missing independent pre-crash UUID: ${output}`);
    assert.equal(fs.statSync(filename).size === 80, truncated,
      'the fixture must reach the selected WAL/checkpoint boundary');
    for (let reopen = 0; reopen < 2; reopen++) {
      const result = spawnSync(binary, ['engine-check', filename], {
        encoding: 'utf8', timeout: 15000,
      });
      assert.equal(result.error, undefined);
      assert.equal(result.status, 0, result.stderr);
      assert.equal(result.stdout, `${expected}\n`);
    }
    console.log(`PASS: Engine identity SIGKILL ${stage}; UUID, rename and document survive`);
  }
  assert.ok(fs.existsSync(recovery_binary), 'run: mise exec -- zig build repl-recovery-probe');
  for (const [stage, marker] of [
    ['partial-redo', 'redo-partial'],
    ['after-redo', 'redo-durable'],
    ['checkpoint', 'checkpoint-durable'],
  ]) {
    const dirname = path.join(directory, `recovery-${stage}`);
    fs.mkdirSync(dirname);
    await kill_at_marker(stage, dirname, marker, recovery_binary);
    if (stage === 'checkpoint') {
      assert.equal(fs.statSync(path.join(dirname, 'engine.log')).size, 80);
    }
    for (let reopen = 0; reopen < 2; reopen++) {
      const result = spawnSync(recovery_binary, ['check', dirname], {
        encoding: 'utf8', timeout: 15000,
      });
      assert.equal(result.error, undefined);
      assert.equal(result.status, 0, result.stderr);
      assert.equal(result.stdout, 'recovered 4 100 7 8 committed\n');
    }
    console.log(`PASS: recovery SIGKILL ${stage}; whole transaction, exact history and anchor restored`);
  }
  assert.ok(fs.existsSync(apply_binary), 'run: mise exec -- zig build repl-apply-probe');
  for (const [stage, marker, applied] of [
    ['partial-journal', 'live-partial', 1],
    ['journal', 'live-durable', 2],
    ['partial-redo', 'live-partial', 2],
    ['redo', 'live-durable', 2],
    ['published', 'live-published', 4],
  ]) {
    const dirname = path.join(directory, `live-${stage}`);
    fs.mkdirSync(dirname);
    await kill_at_marker(stage, dirname, marker, apply_binary);
    for (let reopen = 0; reopen < 2; reopen++) {
      const result = spawnSync(apply_binary, ['check', dirname, String(applied)], {
        encoding: 'utf8', timeout: 15000,
      });
      assert.equal(result.error, undefined);
      assert.equal(result.status, 0, result.stderr);
      assert.equal(result.stdout, 'live-ok\n');
    }
    console.log(`PASS: live SIGKILL ${stage}; complete data/history at applied ${applied}`);
  }
  console.log('P4 CRASH: 21/21; includes prepared document publication, not quorum replication');
}
main().catch(error => { console.error(error); process.exitCode = 1; });
