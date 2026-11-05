// W1 and a first pass at W2: the engine opens under WASI and answers commands.
//
// Run: zig build sim && node tests/wasm/smoke.js

import { mkdtempSync, rmSync, readdirSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { BSON } from './bson.mjs';
import { load } from './wasm-host.js';
import { DB_PATH } from './engine.js';
import * as wire from './wire.js';

let request_id = 1;

function run(engine, command) {
    const frame = wire.encode(BSON, command, { request_id: request_id++ });
    const reply = engine.dispatch(frame);
    if (reply.length === 0) return null;
    return wire.decode(BSON, reply).body;
}

let failures = 0;
function check(label, got, want) {
    const ok = JSON.stringify(got) === JSON.stringify(want);
    if (!ok) failures++;
    console.log(`${ok ? 'ok  ' : 'FAIL'}  ${label}${ok ? '' : `\n        got  ${JSON.stringify(got)}\n        want ${JSON.stringify(want)}`}`);
}

const dir = mkdtempSync(join(tmpdir(), 'mfdb-wasm-'));
try {
    const engine = await load(dir);
    engine.open(DB_PATH);
    console.log('ok    mfdb_open: the engine opened under WASI');

    const hello = run(engine, { hello: 1, $db: 'admin' });
    check('hello ok', hello.ok, 1);
    check('hello isWritablePrimary', hello.isWritablePrimary, true);
    check('hello maxWireVersion', hello.maxWireVersion, 9);

    const ins = run(engine, {
        insert: 'users',
        documents: [
            { _id: 1, name: 'ada', born: 1815 },
            { _id: 2, name: 'grace', born: 1906 },
            { _id: 3, name: 'edsger', born: 1930 },
        ],
        $db: 'test',
    });
    check('insert ok', ins.ok, 1);
    check('insert n', ins.n, 3);

    const found = run(engine, {
        find: 'users',
        filter: { born: { $lt: 1920 } },
        sort: { name: 1 },
        $db: 'test',
    });
    check('find ok', found.ok, 1);
    check('find names', found.cursor.firstBatch.map((d) => d.name), ['ada', 'grace']);

    const upd = run(engine, {
        update: 'users',
        updates: [{ q: { name: 'ada' }, u: { $set: { language: 'Note G' } } }],
        $db: 'test',
    });
    check('update nModified', upd.nModified, 1);

    const idx = run(engine, {
        createIndexes: 'users',
        indexes: [{ key: { born: 1 }, name: 'born_1' }],
        $db: 'test',
    });
    check('createIndexes ok', idx.ok, 1);

    const agg = run(engine, {
        aggregate: 'users',
        pipeline: [{ $group: { _id: null, oldest: { $min: '$born' } } }],
        cursor: {},
        $db: 'test',
    });
    check('aggregate $min', agg.cursor.firstBatch[0].oldest, 1815);

    // The two sweeps, which are fibers in the server and exports here. This is
    // the case a front-end that only forwards commands gets silently wrong: the
    // createIndexes answers ok: 1 and the document then never expires.
    const ttl = run(engine, {
        createIndexes: 'sessions',
        indexes: [{ key: { created: 1 }, name: 'created_1', expireAfterSeconds: 0 }],
        $db: 'test',
    });
    check('ttl createIndexes ok', ttl.ok, 1);
    run(engine, { insert: 'sessions', documents: [{ _id: 1, created: new Date(0) }], $db: 'test' });
    const before_sweep = run(engine, { find: 'sessions', filter: {}, $db: 'test' });
    check('ttl doc is there before the sweep', before_sweep.cursor.firstBatch.length, 1);
    check('sweep expired it', engine.sweep().expired, 1);
    const after_sweep = run(engine, { find: 'sessions', filter: {}, $db: 'test' });
    check('ttl doc is gone after the sweep', after_sweep.cursor.firstBatch.length, 0);

    // A live cursor is not reaped: the store's idle timeout is ten minutes and
    // this one was used a moment ago. What reaping does once that has passed is
    // cursor.zig's own unit tests -- reaching it from here needs an idle timeout
    // the host can shorten, which is the open options-struct question in
    // docs/C_API_DESIGN_REVIEW.md. What this asserts is the wiring.
    const batched = run(engine, { find: 'users', filter: {}, batchSize: 1, $db: 'test' });
    check('cursor stayed open', Number(batched.cursor.id) > 0, true);
    check('sweep reaped no live cursor', engine.sweep().cursors, 0);
    const more = run(engine, { getMore: batched.cursor.id, collection: 'users', $db: 'test' });
    check('the cursor the sweep passed over still answers', more.ok, 1);

    // The storage surface: a checkpoint publishes a watermark, and the files exist.
    const before = BSON.deserialize(engine.stats());
    engine.checkpoint();
    const after = BSON.deserialize(engine.stats());
    console.log(`ok    stats: seq ${before.seq} -> ${after.seq}, live ${after.liveBytes} bytes`);
    check('seq advanced past zero', before.seq > 0n || before.seq > 0, true);

    engine.close();

    const files = readdirSync(dir).map((f) => `${f} (${statSync(join(dir, f)).size} bytes)`);
    console.log(`ok    files on disk: ${files.join(', ')}`);

    // Reopen: the data must come back from the checkpoint plus the log.
    const again = await load(dir);
    again.open(DB_PATH);
    const reread = run(again, { find: 'users', filter: {}, sort: { _id: 1 }, $db: 'test' });
    check('reopen recovers 3 docs', reread.cursor.firstBatch.length, 3);
    check('reopen kept the update', reread.cursor.firstBatch[0].language, 'Note G');
    again.close();

    // Ground rule 4 under the `.buffer` backing: a database created and then
    // abandoned with no write and no checkpoint must still open. Under mmap an
    // unflushed page is already in the page cache; here it was only ever on the
    // heap. Mutation-checked 2026-11-05: dropping `write_header`'s flush keeps
    // this green, because `Pager.open` now reads an all-zero header as a create
    // that never landed (tests/sim/README.md, bug 1). It guards the open, not
    // the flush.
    const fresh = mkdtempSync(join(tmpdir(), 'mfdb-wasm-'));
    try {
        const doomed = await load(fresh);
        doomed.open(DB_PATH);
        doomed.kill();
        const revived = await load(fresh);
        let opened = true;
        try {
            revived.open(DB_PATH);
        } catch (err) {
            opened = err.message;
        }
        check('a database killed before its first checkpoint still opens', opened, true);
        if (opened === true) {
            check('and it is empty rather than broken', run(revived, { count: 'anything', $db: 'test' }).n, 0);
            revived.close();
        }
    } finally {
        rmSync(fresh, { recursive: true, force: true });
    }

    console.log(failures === 0 ? '\nSMOKE OK' : `\nSMOKE FAILED (${failures})`);
} finally {
    rmSync(dir, { recursive: true, force: true });
}
process.exit(failures === 0 ? 0 : 1);
