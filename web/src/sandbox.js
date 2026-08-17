// What a lesson snippet can see, and how it is run.
//
// Extracted from worker.js so the browser and `tools/lessons-test.js` run snippets
// through the same code. A second copy is the mistake tools/wasm-host.js already
// documents: when the Node side had its own Engine, every change to the surface had
// to land twice and the copy nobody looked at was the one gating the comparison.
// A curriculum gate that runs a *different* sandbox from the tab proves nothing.

/// Values printed by `print()` are rendered here rather than by the caller, because
/// BSON's own types stringify as their internals otherwise.
export function format(value) {
    if (typeof value === 'string') return value;
    if (value === undefined) return 'undefined';
    try {
        return JSON.stringify(value, bson_friendly, 2) ?? String(value);
    } catch {
        return String(value);
    }
}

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

/// The names a snippet may use, and a counter for the ones a check needs to observe.
///
/// The engine is passed as a narrow view rather than directly: partly so a snippet
/// cannot call `kill` behind the UI's back -- the Crash button owns that -- and
/// partly to count raw `dispatch` calls, because the wire lessons bypass `shell` on
/// purpose and `shell.log` cannot tell whether a frame was ever sent.
export function scope({ engine, shell, bson, wire, out }) {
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
        BSON: bson,
        wire,
        print,
        console: { log: print, warn: print, error: print, info: print },
    };
    return { env, counters };
}

/// Compile and run one snippet, collecting its output and any error.
///
/// Yes, this compiles a string the user supplied. That is the product: a playground
/// runs the code you type, the same way the Go playground does. The boundary, stated
/// so it is never mistaken for an oversight:
///
///   * The author of the snippet and the only party affected by it are the same
///     person. There is no server, no other tenant, and no credential in this page.
///   * It runs in a worker whose whole reachable world is one wasm module and a file
///     system in a Uint8Array.
///   * A `Function` rather than `eval`, so the snippet does not close over this
///     module's scope and cannot reach the raw wasm exports except through the names
///     passed in below.
///
/// What would break that: loading lesson text from somewhere a third party can
/// write, or giving this page cross-origin authority. Both are out of scope by
/// construction -- lessons are files in this repo -- and either would need this
/// comment revisited rather than merely worked around.
export function execute(source, env) {
    const names = Object.keys(env);
    const body = `"use strict";\n${source}`;
    const fn = new Function(...names, body);
    return fn(...names.map((n) => env[n]));
}
