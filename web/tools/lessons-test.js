// The curriculum gate: run every lesson against the real engine and grade it.
//
//   node web/tools/lessons-test.js            # every lesson
//   node web/tools/lessons-test.js conflict   # one, by id
//
// Why this exists. A lesson is a snippet plus a claim that the snippet does
// something, and both rot silently: the engine gains a refusal, a command's reply
// changes shape, and the page keeps serving code that errors on the first Run. The
// tutorial that shipped before this gate told learners that transactions, change
// streams, authentication and collation were unimplemented -- all four had shipped.
//
// What it checks, per lesson:
//
//   1. `code`, the starter, RUNS without throwing. A starter that errors teaches
//      only that the page is broken.
//   2. `solution` runs without throwing.
//   3. `check` PASSES for the solution. A check the intended answer fails is a
//      check that will reject correct work.
//   4. `check` FAILS for the starter. This is the one that matters most: a check
//      already satisfied by the code the learner was handed makes the task
//      decoration, and the lesson teaches nothing. Lessons that are deliberately
//      demonstrations rather than exercises opt out with `check: () => true`.
//
// Each lesson gets a fresh engine over a fresh directory, so nothing leaks between
// them, and it runs through src/sandbox.js -- the same sandbox the tab uses, not a
// second copy of it.

import { readFileSync } from 'node:fs';
import { BSON } from '../vendor/bson.mjs';
import { Engine, DB_PATH, memory_fs } from '../src/engine.js';
import { Shell } from '../src/shell.js';
import { execute, scope } from '../src/sandbox.js';
import * as wire from '../src/wire.js';
import { LESSONS, TRACKS } from '../lessons/index.js';

/// The set name the tab advertises, and the reason three tracks work at all:
/// PLAN amendment A9 makes transactions, retryable writes and change streams refuse
/// on a node advertising no set. Kept in step with src/worker.js by hand, and the
/// hello lesson's own output is what would catch a drift.
const REPL_SET = 'multifora';

/// The hand-rolled shim and the memory file system -- what the browser runs, rather
/// than Node's own WASI. Not a detail: under Node's WASI the files are real ones on
/// the host and `Engine.files()` reports nothing, so every lesson that shows the log
/// and the image growing would be graded against an empty list.
const wasm = readFileSync(new URL('../public/multiforadb.wasm', import.meta.url));
const module = await WebAssembly.compile(wasm);

const only = process.argv[2] ?? null;

/// One lesson, one engine, one file system.
async function fresh() {
    const engine = await Engine.instantiate(module, { fs: memory_fs() });
    engine.open(DB_PATH, REPL_SET);
    return { engine, shell: new Shell(engine, BSON) };
}

/// Run one snippet and report what the sandbox saw, in the shape `check` expects.
function run_snippet(ctx, source) {
    const { engine, shell } = ctx;
    engine.sweep();
    shell.log.length = 0;
    const out = [];
    const { env, counters } = scope({ engine, shell, bson: BSON, wire, out });
    let error = null;
    try {
        execute(source, env);
    } catch (err) {
        error = err;
    }
    const raw = BSON.deserialize(engine.stats());
    const stats = {};
    for (const [k, v] of Object.entries(raw)) {
        stats[k] = typeof v === 'object' && v !== null && 'low' in v ? Number(v.toString()) : v;
    }
    return {
        output: out,
        error,
        frames: shell.log.map((e) => ({
            command: Object.keys(e.command)[0],
            request: e.request,
            reply: e.reply,
        })),
        raw_dispatches: counters.dispatches,
        files: engine.files(),
        stats,
        db: shell.db,
        shell,
    };
}

/// The crash lesson is a two-run exercise by design: write, crash, run again. The
/// gate reproduces that rather than exempting it, because "20 documents survived" is
/// exactly the claim most worth holding to account.
async function run_crash_lesson(source) {
    // One file system across both engines, which is the whole point: the files
    // survive, the engine does not.
    const fs = memory_fs();

    const first = await Engine.instantiate(module, { fs });
    first.open(DB_PATH, REPL_SET);
    run_snippet({ engine: first, shell: new Shell(first, BSON) }, source);
    first.kill(); // no destructor: the power-cut case

    const second = await Engine.instantiate(module, { fs });
    second.open(DB_PATH, REPL_SET);
    return run_snippet({ engine: second, shell: new Shell(second, BSON) }, source);
}

const results = [];
let failures = 0;

function record(lesson, phase, detail) {
    failures++;
    results.push({ lesson: lesson.id, phase, detail });
}

for (const lesson of LESSONS) {
    if (only && lesson.id !== only) continue;

    const two_pass = lesson.id === 'crash';
    const exercise = String(lesson.check).replace(/\s/g, '') !== '()=>true';

    // -- 1. the starter runs, and 4. the check is not already satisfied by it ---
    let starter;
    try {
        starter = two_pass
            ? await run_crash_lesson(lesson.code)
            : run_snippet(await fresh(), lesson.code);
    } catch (err) {
        record(lesson, 'starter', `threw before finishing: ${err.message}`);
        continue;
    }
    if (starter.error) {
        record(lesson, 'starter', `errored: ${starter.error.message}`);
    }

    if (exercise && !starter.error) {
        let verdict;
        try {
            verdict = lesson.check(starter);
        } catch (err) {
            verdict = err.message;
        }
        // The crash lesson is the exception: its second pass IS the task, so the
        // starter legitimately passes once the crash has happened.
        if (verdict === true && !two_pass) {
            record(lesson, 'task', 'the check already passes for the starter code, so the task asks for nothing');
        }
    }

    // -- 2. the solution runs, and 3. the check passes for it ------------------
    if (!lesson.solution) {
        record(lesson, 'solution', 'no solution to check the task against');
        continue;
    }
    let solved;
    try {
        solved = two_pass
            ? await run_crash_lesson(lesson.solution)
            : run_snippet(await fresh(), lesson.solution);
    } catch (err) {
        record(lesson, 'solution', `threw before finishing: ${err.message}`);
        continue;
    }
    if (solved.error) {
        record(lesson, 'solution', `errored: ${solved.error.message}`);
        continue;
    }

    let verdict;
    try {
        verdict = lesson.check(solved);
    } catch (err) {
        verdict = `check threw: ${err.message}`;
    }
    if (verdict !== true) {
        record(lesson, 'check', `rejects its own solution: ${verdict}`);
    }
}

// -- structural checks, cheap and worth having ------------------------------------

const ids = new Set();
for (const lesson of LESSONS) {
    if (ids.has(lesson.id)) record(lesson, 'structure', 'duplicate id');
    ids.add(lesson.id);
    if (!TRACKS.some((t) => t.id === lesson.track)) {
        record(lesson, 'structure', `unknown track "${lesson.track}"`);
    }
    for (const field of ['title', 'goal', 'prose', 'code']) {
        if (!lesson[field]) record(lesson, 'structure', `missing ${field}`);
    }
    // A task with no hint leaves a stuck learner with nowhere to go.
    if (lesson.task && !lesson.hint) record(lesson, 'structure', 'task with no hint');
}
for (const track of TRACKS) {
    if (!LESSONS.some((l) => l.track === track.id)) {
        record({ id: track.id }, 'structure', 'track has no lessons');
    }
}

const graded = only ? 1 : LESSONS.length;
if (failures === 0) {
    console.log(`LESSONS OK — ${graded} lesson${graded === 1 ? '' : 's'}, ` +
                `starter runs, solution runs, check passes the solution and rejects the starter`);
    process.exit(0);
}

console.error(`LESSONS FAILED — ${failures} problem${failures === 1 ? '' : 's'}\n`);
for (const { lesson, phase, detail } of results) {
    console.error(`  ${lesson.padEnd(18)} ${phase.padEnd(10)} ${detail}`);
}
process.exit(1);
