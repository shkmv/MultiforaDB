// W2: the wasm engine's reply bytes against a real TCP server's, frame for frame.
//
// The playground's whole claim is that it is the same database, not a model of
// one. Comparing decoded fields would not establish that -- two different
// implementations can agree on `{ok: 1}` and disagree on everything about how they
// said it. Comparing the frames does: same header, same flag word, same section
// kind, same BSON down to field order and encoded integer widths.
//
// Both sides are run as standalones (`--repl-set ""`). That is not to make the
// test easier: `add_cluster_time` returns early when `repl_set == null`
// (commands.zig:1436), so a standalone reply carries no timestamp, and there is
// nothing volatile left to mask. A replica set would put `$clusterTime` and
// `operationTime` on every reply and the comparison would be against a mask
// instead of against the bytes.
//
// The reply header is included in the comparison rather than skipped. Both sides
// start `reply_request_id` at 1 and increment once per reply actually sent
// (server.zig:257, wasm.zig's run_command), so a matching request sequence must
// produce matching `requestID`/`responseTo` too -- and if it ever does not, that
// is a real divergence in the reply bookkeeping a driver depends on.
//
// This client is deliberately not tests/spec/retryable/raw.js: that one
// deserializes the body and throws the frame away, and sends an implicit `hello`
// on connect, which would advance one side's reply-id counter and not the other's.
//
// Run: zig build && zig build wasm && node web/tools/wire-diff.js

import { spawn } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import net from 'node:net';
import { BSON } from '../vendor/bson.mjs';
import { load } from './wasm-host.js';
import { DB_PATH } from '../src/engine.js';
import * as wire from '../src/wire.js';

const PORT = 27299;
const SERVER_BIN = new URL('../../zig-out/bin/multiforadb', import.meta.url).pathname;

/// A socket client that keeps whole frames and never sends anything unasked.
class Wire {
    constructor(port) {
        this.port = port;
        this.pending = [];
        this.buf = Buffer.alloc(0);
    }

    async connect() {
        this.sock = net.connect(this.port, '127.0.0.1');
        this.sock.setNoDelay(true);
        this.sock.on('data', (d) => {
            this.buf = Buffer.concat([this.buf, d]);
            while (this.buf.length >= 4 && this.buf.length >= this.buf.readInt32LE(0)) {
                const len = this.buf.readInt32LE(0);
                const frame = Buffer.from(this.buf.subarray(0, len));
                this.buf = this.buf.subarray(len);
                this.pending.shift()?.resolve(frame);
            }
        });
        await new Promise((res, rej) => {
            this.sock.once('connect', res);
            this.sock.once('error', rej);
        });
        return this;
    }

    send(frame) {
        return new Promise((resolve, reject) => {
            this.pending.push({ resolve, reject });
            this.sock.write(frame);
        });
    }

    close() {
        this.sock.destroy();
    }
}

async function wait_for_port(port, timeout_ms = 10000) {
    const deadline = Date.now() + timeout_ms;
    while (Date.now() < deadline) {
        const ok = await new Promise((res) => {
            const s = net.connect(port, '127.0.0.1');
            s.once('connect', () => (s.destroy(), res(true)));
            s.once('error', () => res(false));
        });
        if (ok) return;
        await new Promise((r) => setTimeout(r, 100));
    }
    throw new Error(`server did not accept on ${port} within ${timeout_ms}ms`);
}

/// Every command is deterministic on purpose: explicit `_id`s, so no ObjectId is
/// ever generated, and nothing that reports a clock or an uptime.
const COMMANDS = [
    { insert: 'users', documents: [
        { _id: 1, name: 'ada', born: 1815, tags: ['analytical engine'] },
        { _id: 2, name: 'grace', born: 1906, tags: ['compiler', 'cobol'] },
        { _id: 3, name: 'edsger', born: 1930, tags: ['shortest path'] },
    ], $db: 'test' },
    { find: 'users', filter: {}, sort: { _id: 1 }, $db: 'test' },
    { find: 'users', filter: { born: { $lt: 1920 } }, sort: { name: 1 }, $db: 'test' },
    { find: 'users', filter: { tags: 'compiler' }, $db: 'test' },
    { find: 'users', filter: {}, projection: { name: 1 }, sort: { _id: 1 }, $db: 'test' },
    { find: 'users', filter: {}, sort: { _id: 1 }, batchSize: 2, $db: 'test' },
    // Continue the cursor each side actually opened. The two requests differ --
    // they have to, the ids are random -- and the replies must still match.
    { derive: (state) => ({ getMore: state.cursor_id, collection: 'users', $db: 'test' }) },
    { count: 'users', query: { born: { $gt: 1900 } }, $db: 'test' },
    { distinct: 'users', key: 'born', $db: 'test' },
    { createIndexes: 'users', indexes: [{ key: { born: 1 }, name: 'born_1' }], $db: 'test' },
    { listIndexes: 'users', $db: 'test' },
    { find: 'users', filter: { born: 1906 }, $db: 'test' },
    { update: 'users', updates: [
        { q: { name: 'ada' }, u: { $set: { language: 'Note G' } } },
        { q: { born: { $gt: 1900 } }, u: { $inc: { born: 0 } }, multi: true },
    ], $db: 'test' },
    { findAndModify: 'users', query: { _id: 2 }, update: { $set: { note: 'rear admiral' } },
      new: true, $db: 'test' },
    { aggregate: 'users', pipeline: [
        { $match: { born: { $lt: 2000 } } },
        { $group: { _id: null, oldest: { $min: '$born' }, n: { $sum: 1 } } },
    ], cursor: {}, $db: 'test' },
    { aggregate: 'users', pipeline: [{ $unwind: '$tags' }, { $sort: { tags: 1 } }],
      cursor: {}, $db: 'test' },
    { delete: 'users', deletes: [{ q: { _id: 3 }, limit: 1 }], $db: 'test' },
    { find: 'users', filter: {}, sort: { _id: 1 }, $db: 'test' },
    { listCollections: 1, $db: 'test' },
    { dbStats: 1, $db: 'test' },
    // Errors are part of the surface: a duplicate key must be reported the same way.
    { insert: 'users', documents: [{ _id: 1, name: 'clash' }], $db: 'test' },
    { find: 'nosuch', filter: {}, $db: 'test' },
    { bogusCommand: 1, $db: 'test' },
    { insert: 'users', documents: [{ _id: 9 }], writeConcern: { w: 2 }, $db: 'test' },
];

/// Blank every `cursor.id` in a frame, reporting how many were found.
///
/// The one field that must *not* match. `cursor.Store.init` seeds a random nonce
/// and mixes it into every id, and the comment there says why: without it a stale
/// `getMore` addressing a recycled slot reads another client's cursor. Two
/// separate processes agreeing on a cursor id would mean that nonce was not
/// random, so this is the rare case where identical bytes would be the bug.
///
/// Masked in place, by finding the BSON int64 tag (0x12) followed by the key
/// "id", rather than by decoding and re-serializing -- a round trip through a
/// second BSON implementation would be testing that implementation's encoder.
/// The count is returned so a mask can never be silent.
function mask_cursor_ids(frame) {
    const out = Buffer.from(frame);
    const needle = Buffer.from([0x12, 0x69, 0x64, 0x00]); // int64, "id", NUL
    let masked = 0;
    let at = 0;
    while ((at = out.indexOf(needle, at)) !== -1) {
        out.fill(0, at + needle.length, at + needle.length + 8);
        masked++;
        at += needle.length + 8;
    }
    return { frame: out, masked };
}

/// A cursor id is an int64 and arrives as a BSON Long; 0 means "no cursor".
function is_zero(id) {
    if (id === undefined || id === null) return true;
    if (typeof id === 'object') return id.high === 0 && id.low === 0;
    return Number(id) === 0;
}

function first_diff(a, b) {
    const n = Math.min(a.length, b.length);
    for (let i = 0; i < n; i++) if (a[i] !== b[i]) return i;
    return a.length === b.length ? -1 : n;
}

function describe(frame, at) {
    const regions = [
        [0, 4, 'messageLength'], [4, 8, 'requestID'], [8, 12, 'responseTo'],
        [12, 16, 'opCode'], [16, 20, 'flagBits'], [20, 21, 'sectionKind'],
    ];
    for (const [lo, hi, name] of regions) if (at >= lo && at < hi) return name;
    return `body+${at - 21}`;
}

const server_dir = mkdtempSync(join(tmpdir(), 'mfdb-tcp-'));
const wasm_dir = mkdtempSync(join(tmpdir(), 'mfdb-wasm-'));
let proc;
let failures = 0;

try {
    proc = spawn(SERVER_BIN, [
        '--port', String(PORT),
        '--bind', '127.0.0.1',
        '--db', join(server_dir, 'multiforadb.log'),
        '--repl-set', '',
    ], { stdio: ['ignore', 'pipe', 'pipe'] });
    proc.stderr.on('data', (d) => process.stderr.write(`[server] ${d}`));
    await wait_for_port(PORT);

    const tcp = await new Wire(PORT).connect();
    const engine = await load(wasm_dir);
    engine.open(DB_PATH, '');

    // Each side's own view of state a reply handed it, for `derive` commands.
    const state = { tcp: { cursor_id: 0 }, wasm: { cursor_id: 0 } };

    let request_id = 1;
    for (const command of COMMANDS) {
        const doc_tcp = command.derive ? command.derive(state.tcp) : command;
        const doc_wasm = command.derive ? command.derive(state.wasm) : command;
        const name = Object.keys(doc_tcp)[0];
        const from_tcp = await tcp.send(wire.encode(BSON, doc_tcp, { request_id }));
        const from_wasm = engine.dispatch(wire.encode(BSON, doc_wasm, { request_id }));
        request_id++;

        // Remember any cursor each side opened, before masking removes it.
        const ids = {};
        for (const [side, frame] of [['tcp', from_tcp], ['wasm', from_wasm]]) {
            if (frame.length === 0) continue;
            const id = wire.decode(BSON, frame).body?.cursor?.id;
            if (id === undefined) continue;
            ids[side] = id;
            state[side].cursor_id = id;
        }

        const a = mask_cursor_ids(from_tcp);
        const b = mask_cursor_ids(from_wasm);

        // A cursor that stayed *open* got a random id, and the two sides must have
        // drawn different ones -- otherwise the mask would be hiding a broken
        // nonce rather than an expected difference. A cursor the command exhausted
        // reports id 0 on both sides, where identical is the correct answer, so the
        // check applies only when at least one side handed out a live cursor.
        const live = !is_zero(ids.tcp) || !is_zero(ids.wasm);
        if (live && String(ids.tcp) === String(ids.wasm)) {
            failures++;
            console.log(`FAIL  ${name.padEnd(16)} live cursor id ${ids.tcp} identical across processes`);
            continue;
        }

        const at = first_diff(a.frame, b.frame);
        if (at === -1) {
            const note = a.masked > 0 ? ` (${a.masked} cursor id masked)` : '';
            console.log(`ok    ${name.padEnd(16)} ${from_tcp.length} bytes identical${note}`);
            continue;
        }
        failures++;
        console.log(`FAIL  ${name.padEnd(16)} diverge at byte ${at} (${describe(a.frame, at)})`);
        console.log(`        tcp  ${from_tcp.length} bytes`);
        console.log(`        wasm ${from_wasm.length} bytes`);
        try {
            const a = wire.decode(BSON, from_tcp).body;
            const b = wire.decode(BSON, from_wasm).body;
            for (const key of new Set([...Object.keys(a), ...Object.keys(b)])) {
                const av = JSON.stringify(a[key]);
                const bv = JSON.stringify(b[key]);
                if (av !== bv) console.log(`        ${key}: tcp=${av} wasm=${bv}`);
            }
        } catch (err) {
            console.log(`        (could not decode both: ${err.message})`);
        }
    }

    tcp.close();
    engine.close();
    console.log(
        failures === 0
            ? `\nWIRE-DIFF OK: ${COMMANDS.length} commands, every reply byte-identical`
            : `\nWIRE-DIFF FAILED: ${failures}/${COMMANDS.length} diverged`,
    );
} finally {
    proc?.kill('SIGTERM');
    rmSync(server_dir, { recursive: true, force: true });
    rmSync(wasm_dir, { recursive: true, force: true });
}
process.exit(failures === 0 ? 0 : 1);
