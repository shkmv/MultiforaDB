// Run the recorded retryable-write corpus against this server.
//
//   node tests/spec/retryable/run.js [--port 27020] [--verbose] [--file <name>]
//
// Exit 0 and a trailing RETRYABLE_OK on success; exit 1 otherwise. Same
// contract as tests/spec/run.js, so a harness can treat the two alike.
const fs = require('fs');
const path = require('path');
const { Raw, lsid, strip, normalize, materialize } = require('./raw');

const argv = process.argv.slice(2);
function opt(name, dflt) {
    const i = argv.indexOf('--' + name);
    if (i < 0) return dflt;
    const v = argv[i + 1];
    return v === undefined || v.startsWith('--') ? true : v;
}

const PORT = parseInt(opt('port', '27020'), 10);
const VERBOSE = opt('verbose', false) !== false;
const ONLY = opt('file', null);
const DB = 'retryable-corpus';
const COLL = 'r';

/// A recorded expectation is compared whole: this corpus is about replies, and
/// a reply with an extra field is a reply the client did not get from mongod.
function diff(expected, actual, at) {
    if (expected === null || typeof expected !== 'object') {
        return expected === actual ? null : `${at}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`;
    }
    if (Array.isArray(expected)) {
        if (!Array.isArray(actual)) return `${at}: expected an array, got ${JSON.stringify(actual)}`;
        if (expected.length !== actual.length) {
            return `${at}: expected ${expected.length} elements, got ${actual.length}`;
        }
        for (let i = 0; i < expected.length; i++) {
            const d = diff(expected[i], actual[i], `${at}[${i}]`);
            if (d) return d;
        }
        return null;
    }
    if (expected.$objectId) {
        return actual && actual.$objectId ? null : `${at}: expected an ObjectId, got ${JSON.stringify(actual)}`;
    }
    if (!actual || typeof actual !== 'object') return `${at}: expected a document, got ${JSON.stringify(actual)}`;
    // `ok` first, always. Everything else about a reply is downstream of
    // whether the command ran, and reporting a key difference instead buries
    // "this server refused" under "unexpected extra keys [code, codeName]".
    if ('ok' in expected && expected.ok !== actual.ok) {
        const how = actual.code === undefined ? '' : ` (${actual.code} ${actual.codeName ?? ''})`.trimEnd();
        return `${at || 'reply'}: expected ok:${expected.ok}, got ok:${actual.ok}${how}`;
    }
    const extra = Object.keys(actual).filter((k) => !(k in expected));
    if (extra.length) return `${at}: unexpected extra keys ${JSON.stringify(extra)}`;
    for (const k of Object.keys(expected)) {
        const d = diff(expected[k], actual[k], at ? `${at}.${k}` : k);
        if (d) return d;
    }
    return null;
}

async function main() {
    const raw = await new Raw(PORT).connect().catch((e) => {
        console.error(`no server on :${PORT}: ${e.message}`);
        process.exit(1);
    });

    let pass = 0, fail = 0;
    const files = fs.readdirSync(__dirname)
        .filter((f) => f.endsWith('.json'))
        .filter((f) => !ONLY || f === ONLY || f === ONLY + '.json')
        .sort();
    for (const file of files) {
        const doc = JSON.parse(fs.readFileSync(path.join(__dirname, file), 'utf8'));
        let filePass = 0, fileFail = 0;
        for (const c of doc.cases) {
            const why = await runCase(raw, c);
            if (why) { fileFail++; if (VERBOSE) console.log(`    FAIL  ${c.description} -- ${why}`); }
            else filePass++;
        }
        console.log(`${file.padEnd(32)} ${filePass} pass, ${fileFail} fail`);
        pass += filePass; fail += fileFail;
    }
    raw.close();

    console.log(`\nretryable: ${pass} pass, ${fail} fail across ${files.length} file(s)`);
    console.log(fail === 0 ? 'RETRYABLE_OK' : 'RETRYABLE_FAIL');
    process.exit(fail === 0 ? 0 : 1);
}

async function runCase(raw, c) {
    await raw.cmd({ drop: COLL, $db: DB });
    if (c.documents.length) {
        await raw.cmd({ insert: COLL, documents: structuredClone(c.documents), $db: DB });
    }
    for (const [i, op] of c.ops.entries()) {
        if (op.endSessions !== undefined) {
            await raw.cmd({ endSessions: [lsid(op.endSessions)], $db: 'admin' });
            continue;
        }
        const reply = normalize(strip(await raw.cmd({ ...materialize(op), $db: DB })));
        const d = diff(op.expect, reply, '');
        if (d) return `op ${i} (${Object.keys(op.command)[0]}) ${d}`;
    }
    const after = await raw.cmd({ find: COLL, filter: {}, sort: { _id: 1 }, $db: DB });
    return diff(c.outcome, normalize(after.cursor ? after.cursor.firstBatch : []), 'outcome');
}

main().catch((e) => {
    console.error('RETRYABLE_ERROR', e);
    process.exit(1);
});
