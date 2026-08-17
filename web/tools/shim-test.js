// The hand-rolled WASI shim, exercised without a browser.
//
// web/src/wasi.js is the thing that actually ships, and Node's own WASI proved
// only that the *module* is sound. This runs the same module against the shim, the
// memory file system, and the shell façade -- everything in web/src except the
// UI -- so a browser failure is narrowed to the DOM before a tab is ever opened.
//
// The last check is the one that matters most: `unsupported_calls` must be empty.
// Eight of the twenty-seven imports are stubs, present only because a missing
// import is a link error, and this is the evidence that the engine really does not
// call them rather than a claim that it does not.
//
// Run: node web/tools/shim-test.js

import { readFileSync } from 'node:fs';
import { BSON } from '../vendor/bson.mjs';
import { Engine, DB_PATH, memory_fs } from '../src/engine.js';
import { Shell } from '../src/shell.js';

const wasm = readFileSync(new URL('../public/multiforadb.wasm', import.meta.url));
const module = await WebAssembly.compile(wasm);

let failures = 0;
function check(label, got, want) {
    const ok = JSON.stringify(got) === JSON.stringify(want);
    if (!ok) failures++;
    console.log(`${ok ? 'ok  ' : 'FAIL'}  ${label}`);
    if (!ok) {
        console.log(`        got  ${JSON.stringify(got)}`);
        console.log(`        want ${JSON.stringify(want)}`);
    }
}

// One file system across both engines: the second open must find what the first
// left behind, which is the whole point of the recovery check.
const fs = memory_fs();

let engine = await Engine.instantiate(module, { fs });
engine.open(DB_PATH);
console.log('ok    the engine opened on the hand-rolled shim');

let shell = new Shell(engine, BSON);
let db = shell.db;

// -- the basics, through the façade ------------------------------------------

const people = [
    { _id: 1, name: 'ada', born: 1815, tags: ['analytical engine'] },
    { _id: 2, name: 'grace', born: 1906, tags: ['compiler', 'cobol'] },
    { _id: 3, name: 'edsger', born: 1930, tags: ['shortest path'] },
    { _id: 4, name: 'barbara', born: 1936, tags: ['apollo'] },
];
check('insertMany n', db.users.insertMany(people).n, 4);
check('countDocuments', db.users.countDocuments(), 4);
check('findOne', db.users.findOne({ name: 'grace' }).born, 1906);
check(
    'find + sort',
    db.users.find({ born: { $lt: 1930 } }).sort({ born: 1 }).toArray().map((d) => d.name),
    ['ada', 'grace'],
);
check('distinct', db.users.distinct('born'), [1815, 1906, 1930, 1936]);
check('updateOne nModified', db.users.updateOne({ name: 'ada' }, { $set: { note: 'Note G' } }).nModified, 1);
check('array query', db.users.find({ tags: 'cobol' }).toArray().map((d) => d.name), ['grace']);

// A cursor that actually pages: 4 documents at 2 per batch is 1 find + 1 getMore.
const cursor = db.users.find({}).sort({ _id: 1 }).batchSize(2).cursor();
const all = cursor.toArray();
check('cursor drained 4 docs', all.length, 4);
check('cursor took 2 batches', cursor.batches, 2);

check('createIndex ok', db.users.createIndex({ born: 1 }).ok, 1);
check('listIndexes names', db.users.listIndexes().map((i) => i.name).sort(), ['_id_', 'born_1']);
check('indexed find', db.users.find({ born: 1936 }).toArray().map((d) => d.name), ['barbara']);

const agg = db.users
    .aggregate([{ $group: { _id: null, oldest: { $min: '$born' }, n: { $sum: 1 } } }])
    .toArray();
check('aggregate $group', [agg[0].oldest, agg[0].n], [1815, 4]);

const unwound = db.users.aggregate([{ $unwind: '$tags' }, { $count: 'tags' }]).toArray();
check('aggregate $unwind + $count', unwound[0].tags, 5);

// A duplicate key arrives as `{n: 0, writeErrors: [...], ok: 1}` -- the command
// was fine, the write was not -- so the façade has to look inside the reply.
try {
    db.users.insertOne({ _id: 1, name: 'clash' });
    check('duplicate key raised', false, true);
} catch (err) {
    check('duplicate key code', err.code, 11000);
    check('duplicate key names the index', /index: _id_/.test(err.message), true);
}

// An unmeetable write concern is the opposite case: the write *happened*, so this
// must not raise, and the concern error must still be visible beside it.
const concern = db.users.insertOne({ _id: 99, name: 'quorum' });
check('write with unmeetable concern still wrote', concern.n, 1);
const wc = shell.run({
    insert: 'users',
    documents: [{ _id: 100 }],
    writeConcern: { w: 2 },
});
check('writeConcernError reported beside the write', [wc.n, wc.writeConcernError.codeName],
    [1, 'UnsatisfiableWriteConcern']);
db.users.deleteMany({ _id: { $in: [99, 100] } });

// -- a database lost before it ever checkpointed ------------------------------
//
// Ground rule 4: the database must always open. The case that breaks it under the
// buffer backing and not under mmap is a file created and then abandoned with no
// publish, so `sync` never ran -- an unflushed page has been nowhere but the heap,
// where under mmap it would already be in the page cache and readable.
//
// This is the guard for `write_header`'s flush. The equivalent test in pager.zig is
// vacuous on a native target, by its own admission; this one is not.
{
    const fresh_fs = memory_fs();
    const doomed = await Engine.instantiate(module, { fs: fresh_fs });
    doomed.open(DB_PATH);
    // Not one write, not one checkpoint. Straight to the floor.
    doomed.kill();

    const revived = await Engine.instantiate(module, { fs: fresh_fs });
    let opened = true;
    try {
        revived.open(DB_PATH);
    } catch (err) {
        opened = err.message;
    }
    check('a database killed before its first checkpoint still opens', opened, true);
    if (opened === true) {
        check('and it is empty rather than broken', new Shell(revived, BSON).db.anything.countDocuments(), 0);
        revived.close();
    }
}

// -- the storage surface -----------------------------------------------------

const before = BSON.deserialize(engine.stats());
engine.checkpoint();
const after = BSON.deserialize(engine.stats());
console.log(`ok    checkpoint: seq ${before.seq} -> ${after.seq}, live ${after.liveBytes} bytes`);
console.log(`ok    files: ${engine.files().map((f) => `${f.path} (${f.size})`).join(', ')}`);
check('two files exist', engine.files().length, 2);

// -- kill and recover --------------------------------------------------------
//
// The reason the browser build is worth having. Nothing is closed, nothing is
// flushed; the next open has only the checkpoint and the log to work from.

db.users.insertOne({ _id: 5, name: 'katherine', born: 1918 });
check('5 docs before the kill', db.users.countDocuments(), 5);
engine.kill();

engine = await Engine.instantiate(module, { fs });
engine.open(DB_PATH);
shell = new Shell(engine, BSON);
db = shell.db;
check('reopen after kill: 5 docs', db.users.countDocuments(), 5);
check('reopen kept the update', db.users.findOne({ name: 'ada' }).note, 'Note G');
check('reopen kept the index', db.users.listIndexes().map((i) => i.name).sort(), ['_id_', 'born_1']);
check('reopen kept the last write', db.users.findOne({ _id: 5 }).name, 'katherine');

// -- the path that made the claim below a half-truth -------------------------
//
// A change stream's getMore with nothing new to report is the one thing in the
// engine that waits, and waiting is `poll_oneoff`. Nothing here exercised it, so
// `unsupported_calls` stayed empty while the browser filled its console with a
// hundred warnings per idle poll -- found by the curriculum gate, not by this file.
// Walked here now so the assertion at the bottom covers it.
//
// Needs the advertised set: on a standalone `$changeStream` is refused outright
// (PLAN amendment A9), so this would test the refusal rather than the wait.
{
    const watcher = await Engine.instantiate(module, { fs: memory_fs() });
    watcher.open(DB_PATH, 'multifora');
    const watch_shell = new Shell(watcher, BSON);
    const stream = watch_shell.db.feed.watch();

    check('an idle change stream answers empty', stream.next_batch(), []);

    watch_shell.db.feed.insertOne({ _id: 1 });
    check('and reports an event once there is one',
          stream.next_batch().map((e) => e.operationType), ['insert']);
    check('polling an idle stream calls nothing unsupported',
          [...new Set(watcher.wasi.unsupported_calls)], []);
    watcher.close();
}

engine.close();

// -- the claim this file exists to check -------------------------------------

const unsupported = [...new Set(engine.wasi.unsupported_calls)];
check('no unsupported WASI import was called', unsupported, []);

console.log(failures === 0 ? '\nSHIM OK' : `\nSHIM FAILED (${failures})`);
process.exit(failures === 0 ? 0 : 1);
