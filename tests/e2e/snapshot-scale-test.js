// Fault-inject the measurement harness itself on a small owned replica set.
'use strict';
const assert = require('assert/strict');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { spawnSync } = require('child_process');
const root = path.resolve(__dirname, '../..');
const directory = path.join(root, '.zig-cache/snapshot-scale');
fs.mkdirSync(directory, { recursive: true });
const own = fs.mkdtempSync(path.join(directory, 'harness-test-'));
const selected = process.argv[2] || 'all';
if (!['all', 'guard', 'pending', 'abort', 'verifier', 'history', 'mutations'].includes(selected)) {
  throw new Error('unknown scenario');
}

function run(scenario) {
  const filename = path.join(own, scenario + '.json');
  const argv = [process.execPath, path.join(__dirname, 'cluster-snapshot-scale.js'),
    '--size', '8m', '--journal', '128m', '--doc-size', '8k', '--batch', '32',
    '--members', scenario === 'verifier' ? '1' : '3',
    '--port', '30010', '--timeout-ms', scenario === 'pending' ? '1800000' : '30000',
    '--report', filename];
  let injection;
  if (scenario === 'guard') {
    injection = 'const fs = require("fs"); let count = 0; ' +
      'fs.statfsSync = () => { if (++count > 6) throw new Error("test reserve watchdog"); ' +
      'return { bsize: 1, bavail: count > 3 ? 0 : 2 ** 50 }; };';
  } else if (scenario === 'history') {
    injection = `const { Cluster } = require('./cluster-lib');
      const raw = Cluster.prototype.raw; let promoted = false;
      Cluster.prototype.raw = async function(i, db, command) {
        if (command.replSetStepDown) promoted = true;
        const reply = await raw.call(this, i, db, command);
        if (promoted && command.find === 'history') reply.cursor.firstBatch[0].n = 2;
        return reply;
      };`;
  } else if (scenario === 'pending') {
    injection = '';
  } else {
    injection = 'const { Collection } = require("mongodb"); const crypto = require("crypto"); ' +
      'const insert = Collection.prototype.insertMany; ' +
      'Collection.prototype.insertMany = function(docs, options) { ' +
      'return insert.call(this, docs.map(doc => doc.revision > 0 ? ' +
      '{ ...doc, revision: 0, pad: crypto.createHash("shake256", ' +
      '{ outputLength: doc.pad.length * 3 / 4 }).update(doc._id + ":0").digest("base64") } ' +
      ': doc), options); };';
  }
  const code = 'require(' + JSON.stringify(path.join(__dirname, 'snapshot-scale-test-inject.js')) +
    ');\n' + injection + '\nprocess.argv = ' + JSON.stringify(argv) + ';\n' +
    'require(' + JSON.stringify(path.join(__dirname, 'cluster-snapshot-scale.js')) + ');';
  const child = spawnSync(process.execPath, ['-e', code], {
    cwd: __dirname, encoding: 'utf8', timeout: 120000,
    env: { ...process.env, SCALE_TEST_PENDING_IO: scenario === 'pending' ? '1' : '0' },
  });
  const output = (child.stdout || '') + (child.stderr || '');
  fs.writeFileSync(path.join(directory, `harness-test-${scenario}.log`), output);
  assert.ifError(child.error);
  assert.equal(child.signal, null, 'timeout/signal is not a runtime assertion');
  assert.equal(child.status, 1, `${scenario}: injected fault must fail the live gate`);
  return { report: JSON.parse(fs.readFileSync(filename)), output };
}

function guard() {
  const { report, output } = run('guard');
  assert.match(report.failure, /free-space guard/, 'reserve guard must stop at first exhausted sample');
  assert.match(output, /FAIL scale scenarios completed/);
  const pids = new Set(report.samples.flatMap((sample) => sample.members)
    .filter((member) => member.process.running).map((member) => member.process.pid));
  assert(pids.size > 0, 'guard fault must occur after real children started');
  for (const pid of pids) {
    assert.throws(() => process.kill(pid, 0), (error) => error.code === 'ESRCH',
      'the free-space guard must leave no live test server');
  }
  preserved_logs(report);
  assert(!fs.existsSync(report.fixture), 'owned fixture is removed after logs are retained');
  console.log('SCALE_GUARD_OK: injected reserve failure stops and reaps owned children');
}

function preserved_logs(report) {
  assert.equal(report.failureLogError, undefined);
  assert.equal(report.failureLogs.length, 3);
  for (const log of report.failureLogs) {
    assert.equal(log.error, undefined);
    const bytes = fs.readFileSync(log.path);
    assert.equal(bytes.length, log.bytes);
    assert.equal(crypto.createHash('sha256').update(bytes).digest('hex'), log.sha256);
    assert(bytes.toString().includes('SCALE_LOG_HEAD'), 'retain the beginning, not just a tail');
    assert(bytes.toString().includes('listening on'), 'retain real server output too');
  }
}

function pending() {
  const { report, output } = run('pending');
  assert.match(output, /SCALE_PENDING_IO/);
  assert.match(report.failure, /free-space guard/);
  assert.equal(report.abort.phase, 'first foreground baseline');
  const elapsed_ms = Date.parse(report.endedAt) - report.abort.at;
  assert(elapsed_ms < 8000, `pending operation must abort promptly: ${elapsed_ms} ms`);
  preserved_logs(report);
  assert(!fs.existsSync(report.fixture), 'pending IO must not leave its fixture');
  console.log(`SCALE_PENDING_OK: pending driver IO aborted and logs retained in ${elapsed_ms} ms`);
}

function verifier() {
  const { report, output } = run('verifier');
  assert.equal(report.failure, null, 'corruption must be judged by state assertions');
  assert(report.fail > 0);
  assert.match(output, /FAIL restart member \d: count, id bounds, revision and bucket sums/);
  assert.match(output, /cluster-snapshot-scale: \d+ pass \/ [1-9]\d* fail/);
  console.log('SCALE_VERIFIER_OK: omitted churn revisions fail after snapshot/restart');
}

function history() {
  const { report, output } = run('history');
  assert.equal(report.failure, null, 'receiver history fault is a state assertion');
  assert(report.fail > 0);
  assert.match(output, /FAIL promoted resync receiver: retry never executed a second time/,
    'promoted receiver history must be checked');
  console.log('SCALE_HISTORY_OK: a promoted receiver with wrong history data fails');
}

function mutations() {
  const file = path.join(__dirname, 'cluster-snapshot-scale.js');
  const original = fs.readFileSync(file, 'utf8');
  const cases = [
    ['free-space guard', 'if (free < opt.reserve)', 'if (false)',
      [__filename, 'guard'], /reserve guard must stop at first exhausted sample/],
    ['whole-dataset revision check',
      'Number(found[0].revisions) === Math.floor(rows / 2) * current_revision', 'true',
      [__filename, 'verifier'], /verifier: injected fault must fail the live gate/],
    ['requested live-data floor',
      'Math.ceil(opt.size / BSON.calculateObjectSize(document(0, 0)))',
      'Math.ceil(opt.size / 2 / BSON.calculateObjectSize(document(0, 0)))',
      [file, '--size', '8m', '--journal', '128m', '--doc-size', '8k', '--batch', '32',
        '--members', '1',
        '--port', '30010', '--timeout-ms', '30000', '--report', path.join(own, 'size.json')],
      /FAIL loaded BSON bytes reach the requested live-data size/],
  ];
  const transcript = path.join(directory, 'harness-mutations.log');
  fs.writeFileSync(transcript, 'Measurement harness invariant mutations\n');
  try {
    for (const [name, before, after, argv, expected] of cases) {
      assert.equal(original.split(before).length, 2, 'exactly one mutation site');
      try {
        fs.writeFileSync(file, original.replace(before, after));
        const result = spawnSync(process.execPath, argv,
          { cwd: root, encoding: 'utf8', timeout: 120000 });
        const output = (result.stdout || '') + (result.stderr || '');
        fs.appendFileSync(transcript, name + '\n' + output + '\n');
        assert.ifError(result.error);
        assert.equal(result.signal, null);
        assert.equal(result.status, 1, 'mutation must produce a runtime RED');
        assert.match(output, expected);
        console.log('RUNTIME RED CONFIRMED: ' + name);
      } finally { fs.writeFileSync(file, original); }
    }
  } finally { fs.writeFileSync(file, original); }
  guard();
  verifier();
  console.log('ALL 3 HARNESS MUTATIONS RED; ORIGINAL RESTORED AND GREEN');
}

try {
  if (['all', 'guard', 'abort'].includes(selected)) guard();
  if (['all', 'pending', 'abort'].includes(selected)) pending();
  if (selected === 'all' || selected === 'verifier') verifier();
  if (selected === 'history') history();
  if (selected === 'mutations') mutations();
} finally { fs.rmSync(own, { recursive: true, force: true }); }
