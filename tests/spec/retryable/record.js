// Record the retryable-write corpus by asking a real replica set what the
// answer is.
//
// Unlike the other four corpora this one records against `:27098`, a
// single-node replica set, not against the standalone on `:27099`. A
// standalone refuses `txnNumber` outright -- that is M4's row, and
// `tests/spec/concerns/` already holds it -- so the standalone has nothing to
// say about what a retry does.
//
//   mongod --port 27098 --replSet rs0 --dbpath <dir>   # then rs.initiate()
//   node tests/spec/retryable/record.js --mongod-port 27098
//   node tests/spec/retryable/run.js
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

const PORT = parseInt(opt('mongod-port', '27098'), 10);
const SRC_DIR = path.join(__dirname, 'sources');
const DB = 'retryable-corpus';
const COLL = 'r';

async function main() {
    const raw = await new Raw(PORT).connect().catch((e) => {
        console.error(`no mongod on :${PORT} -- start one first:\n` +
            `  mongod --port ${PORT} --replSet rs0 --dbpath <dir>\n${e.message}`);
        process.exit(2);
    });
    const hello = await raw.cmd({ hello: 1, $db: 'admin' });
    if (!hello.setName) {
        console.error(`:${PORT} is a standalone. This corpus records what a replica set answers;\n` +
            'a standalone refuses every transaction number, which is M4\'s row and is already\n' +
            'covered by tests/spec/concerns/.');
        process.exit(2);
    }
    const build = await raw.cmd({ buildInfo: 1, $db: 'admin' });
    console.log(`recording against mongod ${build.version}, replica set '${hello.setName}', on :${PORT}`);

    for (const file of fs.readdirSync(SRC_DIR).filter((f) => f.endsWith('.json')).sort()) {
        const src = JSON.parse(fs.readFileSync(path.join(SRC_DIR, file), 'utf8'));
        const name = path.basename(file, '.json');
        const out = { description: name, recordedAgainst: `mongod ${build.version} replica set`, cases: [] };
        for (const c of src.cases) out.cases.push(await record(raw, c));
        fs.writeFileSync(path.join(__dirname, `${name}.json`), JSON.stringify(out, null, 2) + '\n');
        console.log(`  ${name}: ${out.cases.length} cases, ` +
            `${out.cases.reduce((n, c) => n + c.ops.filter((o) => o.expect && o.expect.ok === 0).length, 0)} ops reaching an error`);
    }
    raw.close();
    console.log('RECORDED');
}

async function record(raw, c) {
    // Dropped rather than emptied: a case may leave an index behind, and every
    // session here is distinct so nothing else carries over.
    await raw.cmd({ drop: COLL, $db: DB });
    if (c.documents.length) {
        await raw.cmd({ insert: COLL, documents: structuredClone(c.documents), $db: DB });
    }

    const ops = [];
    for (const op of c.ops) {
        if (op.endSessions !== undefined) {
            await raw.cmd({ endSessions: [lsid(op.endSessions)], $db: 'admin' });
            ops.push({ endSessions: op.endSessions });
            continue;
        }
        const reply = await raw.cmd({ ...materialize(op), $db: DB });
        ops.push({ ...structuredClone(op), expect: normalize(strip(reply)) });
    }

    const after = await raw.cmd({ find: COLL, filter: {}, sort: { _id: 1 }, $db: DB });
    return {
        description: c.description,
        documents: c.documents,
        ops,
        outcome: normalize(after.cursor ? after.cursor.firstBatch : []),
    };
}

main().catch((e) => {
    console.error('RECORD_FAIL', e);
    process.exit(1);
});
