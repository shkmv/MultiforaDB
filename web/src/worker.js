// The database, and the learner's code, both in here.
//
// The engine is synchronous: `mfdb_dispatch` runs a whole command and returns. If
// it lived on the main thread a bulk-load lesson would freeze the page, and OPFS
// sync access handles -- the phase-2 persistence backend -- are only available in
// a worker at all. So it lives here.
//
// The less obvious half is that the *lesson code* runs here too. Putting only the
// engine in the worker would make every call cross a postMessage boundary and turn
// `db.users.insertOne(doc)` into `await db.users.insertOne(doc)`, which spreads
// `await` through every example for reasons that have nothing to do with
// MongoDB. Running the snippet next to the engine keeps it synchronous, and the
// only things that cross the boundary are the source string going in and the
// output going out.

import { BSON } from '../vendor/bson.mjs';
import { Engine, DB_PATH } from './engine.js';
import { MemoryFS } from './fs-memory.js';
import { OpfsFS } from './fs-opfs.js';
import { Shell } from './shell.js';
import * as wire from './wire.js';
import { LESSONS } from '../lessons/index.js';

const WASM_URL = new URL('../public/multiforadb.wasm', import.meta.url);

/// Every path the engine will name. The data file's name is the pager's doing:
/// `Engine.open` appends ".data" to the log's path (db.zig). Both are listed here
/// because the OPFS backend has to hold a handle for each before the module runs.
const DB_PATHS = [DB_PATH, `${DB_PATH}.data`];

let module = null;
let fs = null;
let engine = null;
let shell = null;
/// Which backend booted, and why, for the persistence indicator.
let storage = { kind: 'none', durable: false, note: '' };
/// What the last `run` produced, so `check` can judge it without re-running.
let last_run = null;

/// What a snippet can see.
///
/// The engine is passed as a narrow view rather than directly. Partly so a snippet
/// cannot call `kill` behind the UI's back -- the Crash button owns that -- and
/// partly to count raw `dispatch` calls: the wire lesson deliberately bypasses
/// `shell`, so `shell.log` cannot tell whether the learner ever sent a frame, and a
/// check that cannot observe the thing it is checking would just be decoration.
function scope(out) {
    const print = (...args) => out.push(args.map(format).join(' '));
    const counters = { dispatches: 0 };
    const engine_view = {
        dispatch: (frame) => {
            counters.dispatches++;
            return engine.dispatch(frame);
        },
        stats: () => engine.stats(),
        checkpoint: () => engine.checkpoint(),
        files: () => engine.files(),
    };
    const env = {
        db: shell.db,
        shell,
        engine: engine_view,
        BSON,
        wire,
        print,
        console: { log: print, warn: print, error: print, info: print },
    };
    return { env, counters };
}

function format(value) {
    if (typeof value === 'string') return value;
    if (value === undefined) return 'undefined';
    try {
        return JSON.stringify(value, bson_friendly, 2) ?? String(value);
    } catch {
        return String(value);
    }
}

/// BSON Longs and Binary would otherwise stringify as their internals.
function bson_friendly(_key, value) {
    if (value === null || typeof value !== 'object') return value;
    if (typeof value.toString === 'function' && value._bsontype === 'Long') {
        return value.toString();
    }
    if (value._bsontype === 'ObjectId') return value.toString();
    if (value._bsontype === 'Binary') return `Binary(${value.length()} bytes)`;
    if (value._bsontype === 'Timestamp') return `Timestamp(${value.toString()})`;
    return value;
}

/// `mfdb_stats` reports int64s, which BSON hands back as `Long` instances. A Long
/// does not survive `postMessage`: structured clone keeps the fields and drops the
/// prototype, so the main thread would receive `{low, high, unsigned}` and render
/// "[object Object]". Flattened here, where the methods still exist.
function plain_stats() {
    const raw = BSON.deserialize(engine.stats());
    const out = {};
    for (const [key, value] of Object.entries(raw)) {
        out[key] = typeof value === 'object' && value !== null && 'low' in value
            ? Number(value.toString())
            : value;
    }
    return out;
}

function snapshot() {
    return { files: engine.files(), stats: plain_stats(), storage };
}

/// Acquire the file system once, preferring the one that survives a reload.
///
/// A failure here is not fatal: OPFS needs a secure context and can refuse if
/// another tab still holds the handles, and a tutorial with no persistence is far
/// better than a tutorial that will not boot. The reason is carried to the UI
/// rather than swallowed, so "why did my database not come back" has an answer on
/// the page.
async function open_fs() {
    if (OpfsFS.available()) {
        try {
            const opfs = await OpfsFS.open(DB_PATHS);
            storage = { kind: 'opfs', durable: true, note: 'this database survives a reload' };
            return opfs;
        } catch (err) {
            storage = {
                kind: 'memory',
                durable: false,
                note: `OPFS unavailable (${err.message}); this database lives in memory`,
            };
            return MemoryFS.open(DB_PATHS);
        }
    }
    storage = {
        kind: 'memory',
        durable: false,
        note: 'OPFS needs a secure context (https or localhost); this database lives in memory',
    };
    return MemoryFS.open(DB_PATHS);
}

async function boot({ reset = false } = {}) {
    module ??= await WebAssembly.compileStreaming(fetch(WASM_URL));
    // The file system is acquired once and kept. A crash drops the *engine* and
    // reopens over the same files, which is what makes the recovery lesson real; a
    // reset empties them in place, because the OPFS backend's handles are expensive
    // to reacquire and dropping the object would strand them.
    fs ??= await open_fs();
    if (reset) fs.wipe();
    engine = await Engine.instantiate(module, { fs });
    engine.open(DB_PATH);
    shell = new Shell(engine, BSON);
    last_run = null;
    return snapshot();
}

/// Snapshot of the wire exchanges a snippet produced, for the wire pane.
///
/// Bytes only. The pane renders its own hexdump, coloured by frame region, so
/// sending a pre-rendered one meant dumping every frame twice and structured-
/// cloning a string nothing read.
function frames() {
    return shell.log.map((entry) => ({
        command: Object.keys(entry.command)[0],
        request: entry.request,
        reply: entry.reply,
    }));
}

async function run(source) {
    if (shell === null) await boot();
    // The server sweeps TTL indexes and idle cursors on timers; a wasm module
    // has no fibers, so the host is the timer. Before the snippet rather than
    // after it, so a lesson that inserts an expired document and runs again
    // sees what a real server would have done in between -- and so a snippet's
    // own writes are never swept out from under the output it just printed.
    engine.sweep();
    shell.log.length = 0;
    const out = [];
    const { env, counters } = scope(out);
    const names = Object.keys(env);
    let error = null;
    try {
        // Yes, this compiles a string the user supplied. That is the product: a
        // playground runs the code you type, the same way the Go playground does.
        // Worth stating the boundary explicitly so it is never mistaken for an
        // oversight:
        //
        //   * The author of the snippet and the only party affected by it are the
        //     same person. There is no server, no other tenant, and no credential
        //     anywhere in this page to steal.
        //   * It runs in a worker whose entire reachable world is one wasm module
        //     and a file system living in a Uint8Array. The page is self-contained;
        //     nothing here holds a token or talks to an origin that would trust it.
        //   * A `Function` rather than `eval` because it does not close over this
        //     module's scope: a snippet cannot reach `module`, `fs`, or the raw
        //     wasm exports except through the names deliberately passed in below.
        //
        // What would break that: loading lesson text from somewhere a third party
        // can write, or giving this page cross-origin authority. Both are out of
        // scope by construction -- lessons are files in this repo -- and either
        // would need this comment revisited rather than merely worked around.
        const body = `"use strict";\n${source}`;
        const fn = new Function(...names, body);
        const result = fn(...names.map((n) => env[n]));
        if (result !== undefined) out.push(format(result));
    } catch (err) {
        error = {
            message: err.message,
            code: err.code ?? null,
            codeName: err.codeName ?? null,
            reply: err.reply ? format(err.reply) : null,
        };
    }
    // `frames` belongs in here and not only in the reply: several lesson checks ask
    // what commands were sent, and `check` is a separate round trip that would
    // otherwise see it as undefined.
    last_run = {
        output: out,
        error,
        frames: frames(),
        raw_dispatches: counters.dispatches,
        ...snapshot(),
    };
    return last_run;
}

const handlers = {
    boot,
    run: (msg) => run(msg.source),

    /// Whether the last run did what the lesson asked.
    ///
    /// Runs here rather than on the main thread because a useful check queries the
    /// database -- "are the four documents actually in the collection" -- instead of
    /// pattern-matching printed output, and the database is only reachable from this
    /// side of the boundary.
    check: ({ id }) => {
        const lesson = LESSONS.find((l) => l.id === id);
        if (!lesson?.check || last_run === null) return true;
        try {
            return lesson.check({ ...last_run, db: shell.db, shell });
        } catch (err) {
            // A check that throws is a check that has not been satisfied yet -- the
            // usual cause is querying a collection the snippet has not created.
            return err.message;
        }
    },

    /// Kill the engine the way a power loss would, then reopen the same files.
    /// The file system deliberately survives; the engine does not.
    crash: async () => {
        engine.kill();
        return boot({ reset: false });
    },

    reset: () => boot({ reset: true }),
};

self.onmessage = async (event) => {
    // `id` is the request number and belongs to the envelope only; the payload keeps
    // its own namespace so a lesson id or a file path cannot shadow it.
    const { id, kind, payload = {} } = event.data;
    try {
        const handler = handlers[kind];
        if (!handler) throw new Error(`unknown request: ${kind}`);
        self.postMessage({ id, ok: true, result: await handler(payload) });
    } catch (err) {
        self.postMessage({ id, ok: false, error: err.message ?? String(err) });
    }
};
