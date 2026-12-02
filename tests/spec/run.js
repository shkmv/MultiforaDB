'use strict';
// MongoDB unified-test-format runner, pointed at MultiforaDB.
//
// PLAN D2 makes the official spec suites the gate for command semantics, and
// PLAN D7.6 asks for the harness to exist at M0 with a red baseline. This is a
// measuring tool: it must never report a pass the engine did not earn.
// Everything unimplemented is reported as SKIP with a reason, never as PASS.
//
//   bash tests/spec/fetch.sh                 # pinned suites
//   node tests/spec/run.js                   # spawns its own server
//   node tests/spec/run.js --url mongodb://127.0.0.1:27020   # external server
//   node tests/spec/run.js --file find.json --verbose
//   node tests/spec/run.js --scorecard       # rewrite tests/spec/scorecard.txt
//
// Matching follows the pseudo-code in the spec's "Evaluating Matches"
// section verbatim, including two rules that are easy to get wrong: extra keys
// are tolerated only in a root document, and numeric types compare flexibly.

const fs = require('fs');
const path = require('path');
const { spawn } = require('child_process');

const DRIVER = path.join(__dirname, '..', 'e2e', 'node_modules', 'mongodb');
const { MongoClient } = require(DRIVER);
const { EJSON, Long, Int32, Double, Decimal128, ObjectId, Binary, Timestamp } = require(path.join(DRIVER, 'lib', 'bson.js'));

const SCORECARD = path.join(__dirname, 'scorecard.txt');
const REPO = path.join(__dirname, '..', '..');

// The runner implements the schema features that CRUD tests use, up to this
// version. A file declaring a later version is skipped whole, not half-run.
const MAX_SCHEMA = [1, 24];

const argv = process.argv.slice(2);
function opt(name, dflt) {
    const i = argv.indexOf('--' + name);
    if (i < 0) return dflt;
    const v = argv[i + 1];
    return v === undefined || v.startsWith('--') ? true : v;
}
const VERBOSE = !!opt('verbose', false);
// The corpus. Defaults to the pinned crud suite. `--suite-dir` points the same
// runner at another one; that is how `tests/spec/aggregate/`,
// `tests/spec/positional/`, `tests/spec/operators/` and `tests/spec/indexes/`
// are run. Each covers a feature the pinned suite lacks. One shared runner
// keeps the entity model, matchers, skip accounting and `expectEvents` in one
// place; a second runner would drift from this one.
const CUSTOM_SUITE = opt('suite-dir', null);
const SUITE_DIR = CUSTOM_SUITE
    ? path.resolve(CUSTOM_SUITE)
    : path.join(__dirname, 'specifications', 'source', 'crud', 'tests', 'unified');
const ONLY_FILE = opt('file', null);
const WRITE_SCORECARD = !!opt('scorecard', false);
// `scorecard.txt` is the crud corpus's number and the milestones are compared
// against it. Writing it from a run over another corpus would silently replace
// that record, so the combination is refused.
if (WRITE_SCORECARD && CUSTOM_SUITE) {
    console.error('--scorecard writes the crud corpus\'s record; it cannot be combined with --suite-dir');
    process.exit(2);
}
const EXTERNAL_URL = opt('url', null);
// `--topology replicaset` stands up a three-member MultiforaDB replica set
// (tests/e2e/cluster-lib.js, `--enable-test-commands` for the fail points) and
// runs the suite against it through a replica-set URL. This is P4's gate for
// the upstream suites that need a real topology.
const TOPOLOGY = opt('topology', 'single');
// By default every client entity gets client-side operation timeouts (CSOT,
// see OP_TIMEOUT_MS). `--no-csot` replaces them with socket timeouts, for the
// retryable-writes suite: under CSOT a driver retries until the budget runs
// out instead of once, and those cases count retries. The transactions suite
// keeps CSOT: without it the driver adds a `wtimeout` to every commit that
// names a write concern, and the cases assert the commit's exact write concern.
const CSOT = !opt('no-csot', false);
const PORT = parseInt(opt('port', '27222'), 10);
const BIN = process.env.MFDB_BIN || path.join(REPO, 'zig-out', 'bin', 'multiforadb');
const DB_PATH = process.env.MFDB_SPEC_DB || path.join(REPO, '.zig-cache', 'spec.log');

// ---------------------------------------------------------------------------
// Server lifecycle (mirrors tests/e2e/e2e6.js: poll with a real ping, and
// treat an exited child as a hard failure, so a stale server on the same port
// is never measured by mistake).
// ---------------------------------------------------------------------------

let server = null;
let serverDead = false;
let serverExit = null;
let serverOut = [];
// Written to disk, not only buffered: when the server dies mid-run, its panic
// explains the hundreds of ECONNREFUSED failures that follow, and an in-memory
// buffer is lost if the runner itself is killed.
const SERVER_LOG = path.join(REPO, '.zig-cache', 'spec-server.out');

function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }

// A single case must not stall the baseline run. A timeout is reported as a
// FAIL, not a SKIP: counting it as a skip would overstate compatibility.
//
// Per-operation, enforced by the driver (CSOT `timeoutMS`) so the promise
// settles instead of being abandoned. Some commands produce no reply at all,
// and a driver would otherwise wait indefinitely.
//
// 10 s, not 3 s. A clean suite file runs in well under a second, but with a
// concurrent `zig build test` (which compiles and runs multi-threaded tests) a
// 3 s budget turned 166 passing cases into timeout FAILs that passed alone.
// A generous budget costs wall-clock only on cases that hang, which are few.
// Don't tighten it to speed up a run.
const OP_TIMEOUT_MS = parseInt(opt('op-timeout-ms', '10000'), 10);
// Backstop only, for a hang the driver's own timeout cannot see. It should
// almost never fire: when it does, the case is abandoned, and abandoned work
// corrupted two earlier baselines. So it is set far above OP_TIMEOUT_MS.
const CASE_TIMEOUT_MS = parseInt(opt('case-timeout-ms', '60000'), 10);

// Live handle census. Two baselines were ruined by the runner accumulating
// something across one process's 175 files, and a count taken only at the end
// could not show when it started. Printed per file so the log shows it.
function resourceTag() {
    if (!process.getActiveResourcesInfo) return '';
    const counts = {};
    for (const r of process.getActiveResourcesInfo()) counts[r] = (counts[r] || 0) + 1;
    const interesting = Object.entries(counts)
        .filter(([k]) => k !== 'Immediate' && k !== 'TTYWrap' && k !== 'ProcessWrap' && k !== 'PipeWrap')
        .map(([k, v]) => `${k}=${v}`)
        .join(' ');
    return interesting ? `   [${interesting}]` : '';
}

// Server round-trip time, so a slowdown over the run shows up as a number in
// the log. Also counts databases, since state accumulating on the server is
// the likely cause of one.
async function pingTag() {
    try {
        const t0 = process.hrtime.bigint();
        await harness.db('admin').command({ ping: 1 });
        const ms = Number(process.hrtime.bigint() - t0) / 1e6;
        let ndbs = '?';
        try {
            const r = await harness.db('admin').command({ listDatabases: 1, nameOnly: true });
            ndbs = String((r.databases || []).length);
        } catch (e) {
            ndbs = `ERR(${e.name}: ${String(e.message).slice(0, 60)})`;
        }
        return `ping=${ms.toFixed(1)}ms dbs=${ndbs}`;
    } catch (e) {
        return `ping=FAILED(${e.name})`;
    }
}

async function withTimeout(fn, ms, msg) {
    let timer;
    const guard = new Promise((_, reject) => { timer = setTimeout(() => reject(new Error(msg)), ms); });
    try { return await Promise.race([fn(), guard]); } finally { clearTimeout(timer); }
}

let cluster = null;
async function startCluster() {
    const { Cluster } = require(path.join(REPO, 'tests', 'e2e', 'cluster-lib.js'));
    cluster = new Cluster({
        size: 3,
        basePort: PORT,
        electionTimeoutMs: 2000,
        heartbeatMs: 200,
        extraArgs: ['--enable-test-commands', '--ttl-sweep-secs', '0'],
    });
    await cluster.startAll();
    await cluster.initiate();
    await cluster.waitConverged();
    serverOut.push(`cluster in ${cluster.dir}\n`);
    return `mongodb://${cluster.ports.map((p) => `127.0.0.1:${p}`).join(',')}/?replicaSet=${cluster.name}`;
}

async function startServer() {
    try { fs.unlinkSync(DB_PATH); } catch (e) { /* first run */ }
    if (!fs.existsSync(BIN)) throw new Error(`${BIN} missing - run \`zig build\` first`);
    // Test commands on, so the fail-point cases measure the engine instead of
    // skipping: `configureFailPoint` exists only with this flag, as in mongod.
    server = spawn(BIN, ['--port', String(PORT), '--db', DB_PATH, '--ttl-sweep-secs', '0', '--enable-test-commands'], { stdio: ['ignore', 'pipe', 'pipe'] });
    try { fs.unlinkSync(SERVER_LOG); } catch (e) { /* first run */ }
    const sink = fs.createWriteStream(SERVER_LOG, { flags: 'a' });
    const grab = (b) => { sink.write(b); serverOut.push(b.toString()); if (serverOut.length > 400) serverOut.shift(); };
    server.stdout.on('data', grab);
    server.stderr.on('data', grab);
    server.on('exit', (code, signal) => { serverDead = true; serverExit = signal ? `signal ${signal}` : `exit code ${code}`; });

    const url = `mongodb://127.0.0.1:${PORT}`;
    const deadline = Date.now() + 20000;
    while (Date.now() < deadline) {
        if (serverDead) throw new Error('server exited during startup:\n' + serverOut.join(''));
        try {
            const c = new MongoClient(url, { serverSelectionTimeoutMS: 500 });
            await c.connect();
            await c.db('admin').command({ ping: 1 });
            await c.close();
            return url;
        } catch (e) { await sleep(100); }
    }
    throw new Error('server did not become ready:\n' + serverOut.join(''));
}

function stopServer() {
    if (server && !serverDead) server.kill('SIGKILL');
    if (cluster) for (let i = 0; i < cluster.size; i++) cluster.procs[i]?.kill('SIGKILL');
}
process.on('exit', stopServer);
process.on('SIGINT', () => { stopServer(); process.exit(130); });

// ---------------------------------------------------------------------------
// Matching: the spec's Evaluating Matches algorithm.
// ---------------------------------------------------------------------------

class MatchError extends Error {}

function fail(pathStr, msg) { throw new MatchError(`${pathStr || '<root>'}: ${msg}`); }

function isPlainDoc(v) {
    if (v === null || typeof v !== 'object' || Array.isArray(v)) return false;
    // BSON scalars are objects too; they are values, not documents.
    return !(v instanceof ObjectId || v instanceof Binary || v instanceof Long ||
        v instanceof Int32 || v instanceof Double || v instanceof Decimal128 ||
        v instanceof Timestamp || v instanceof Date || v instanceof RegExp);
}

function specialKey(doc) {
    if (!isPlainDoc(doc)) return null;
    const ks = Object.keys(doc);
    return ks.length === 1 && ks[0].startsWith('$$') ? ks[0] : null;
}

function numeric(v) {
    if (typeof v === 'number') return v;
    if (v instanceof Int32 || v instanceof Double) return v.valueOf();
    if (v instanceof Long) return Number(v.toString());
    return null;
}

// The spec's type aliases, restricted to what the CRUD suites use.
function matchesType(actual, alias) {
    switch (alias) {
        case 'double': return typeof actual === 'number' || actual instanceof Double;
        case 'int': return actual instanceof Int32 || (typeof actual === 'number' && Number.isInteger(actual));
        case 'long': return actual instanceof Long || (typeof actual === 'number' && Number.isInteger(actual));
        case 'string': return typeof actual === 'string';
        case 'object': return isPlainDoc(actual);
        case 'array': return Array.isArray(actual);
        case 'binData': return actual instanceof Binary;
        case 'objectId': return actual instanceof ObjectId;
        case 'bool': return typeof actual === 'boolean';
        case 'date': return actual instanceof Date;
        case 'null': return actual === null;
        case 'regex': return actual instanceof RegExp;
        case 'timestamp': return actual instanceof Timestamp;
        case 'decimal': return actual instanceof Decimal128;
        case 'number': return numeric(actual) !== null || actual instanceof Decimal128;
        default: return null; // unknown alias -> caller reports unsupported
    }
}

function scalarEqual(expected, actual) {
    const en = numeric(expected), an = numeric(actual);
    // NaN is not equal to itself, so `===` reported "expected NaN, got NaN".
    // `{$ceil: NaN}` is a legitimate case; the runner was wrong, not the server.
    if (en !== null && an !== null) return (Number.isNaN(en) && Number.isNaN(an)) || en === an;
    if (expected === null) return actual === null;
    if (expected instanceof Date) return actual instanceof Date && +expected === +actual;
    if (expected instanceof ObjectId) return actual instanceof ObjectId && expected.equals(actual);
    if (expected instanceof Binary) return actual instanceof Binary && Buffer.compare(expected.buffer, actual.buffer) === 0 && expected.sub_type === actual.sub_type;
    if (expected instanceof Decimal128) return actual instanceof Decimal128 && expected.toString() === actual.toString();
    if (expected instanceof Timestamp) return actual instanceof Timestamp && expected.equals(actual);
    if (expected instanceof RegExp) return actual instanceof RegExp && String(expected) === String(actual);
    if (typeof expected !== typeof actual) return false;
    return expected === actual;
}

// `root` implements the rule that only a root document may carry keys the
// expectation does not mention.
function match(expected, actual, entities, pathStr = '', root = true) {
    const sk = specialKey(expected);
    if (sk) return special(sk, expected[sk], actual, entities, pathStr, true, root);

    if (isPlainDoc(expected)) {
        if (!isPlainDoc(actual)) fail(pathStr, `expected a document, got ${describe(actual)}`);
        for (const [k, v] of Object.entries(expected)) {
            const kp = pathStr ? `${pathStr}.${k}` : k;
            const vsk = specialKey(v);
            if (vsk) {
                const consumed = special(vsk, v[vsk], actual[k], entities, kp, Object.prototype.hasOwnProperty.call(actual, k), false);
                if (!consumed) continue;
                continue;
            }
            if (!Object.prototype.hasOwnProperty.call(actual, k)) fail(kp, 'missing from actual');
            match(v, actual[k], entities, kp, false);
        }
        if (!root) {
            const extra = Object.keys(actual).filter((k) => !Object.prototype.hasOwnProperty.call(expected, k));
            if (extra.length) fail(pathStr, `unexpected extra keys ${JSON.stringify(extra)}`);
        }
        return;
    }

    if (Array.isArray(expected)) {
        if (!Array.isArray(actual)) fail(pathStr, `expected an array, got ${describe(actual)}`);
        if (expected.length !== actual.length) fail(pathStr, `expected ${expected.length} elements, got ${actual.length}`);
        // Array elements are not root documents: `expectResult: [ {...} ]` from
        // find must match its documents exactly, extra fields included.
        expected.forEach((e, i) => match(e, actual[i], entities, `${pathStr}[${i}]`, false));
        return;
    }

    if (!scalarEqual(expected, actual)) fail(pathStr, `expected ${describe(expected)}, got ${describe(actual)}`);
}

// Returns whether the actual value still has to be matched by the caller.
// `root` is the root-ness of the value the operator stands in for: these
// operators wrap a value, they do not reposition it. A `$$unsetOrMatches` at
// the top of an `expectResult` still matches a root document, so the actual
// document may carry fields the expectation does not mention.
function special(op, arg, actual, entities, pathStr, present, root) {
    switch (op) {
        case '$$exists':
            if (arg && !present) fail(pathStr, 'expected the key to exist');
            if (!arg && present) fail(pathStr, 'expected the key to be absent');
            return false;
        case '$$type': {
            const aliases = Array.isArray(arg) ? arg : [arg];
            const results = aliases.map((a) => matchesType(actual, a));
            if (results.some((r) => r === null)) throw new Unsupported(`$$type alias ${JSON.stringify(arg)}`);
            if (!results.some((r) => r === true)) fail(pathStr, `expected type ${JSON.stringify(arg)}, got ${describe(actual)}`);
            return false;
        }
        case '$$unsetOrMatches':
            if (!present || actual === undefined) return false;
            match(arg, actual, entities, pathStr, root);
            return false;
        case '$$matchesEntity': {
            if (!(arg in entities.map)) fail(pathStr, `entity ${arg} not found`);
            match(entities.map[arg], actual, entities, pathStr, root);
            return false;
        }
        // `$$sessionLsid: "session0"` asserts that a command carried that
        // session's id. The driver keeps it on the session object, so this is
        // a runner-side comparison. Five cases in `abort.json` alone were
        // skipping on it before it was implemented.
        case '$$sessionLsid': {
            const sess = entities.map[arg];
            if (sess === undefined) fail(pathStr, `session entity ${arg} not found`);
            match(sess.id, actual, entities, pathStr, false);
            return false;
        }
        case '$$matchesHexBytes':
            if (!(actual instanceof Binary)) fail(pathStr, 'expected binary data');
            if (actual.buffer.toString('hex') !== String(arg).toLowerCase()) fail(pathStr, 'hex bytes differ');
            return false;
        default:
            throw new Unsupported(`match operator ${op}`);
    }
}

function describe(v) {
    if (v === undefined) return 'undefined';
    if (v === null) return 'null';
    try { return EJSON.stringify(v, { relaxed: true }); } catch (e) { return String(v); }
}

class Unsupported extends Error {}

// ---------------------------------------------------------------------------
// Operations
// ---------------------------------------------------------------------------

// Argument keys the spec passes positionally instead of as driver options.
const POSITIONAL = new Set(['filter', 'document', 'documents', 'update', 'replacement', 'pipeline', 'fieldName', 'models', 'requests', 'keys', 'name', 'indexes', 'command', 'entity', 'to']);

// Driver options the driver only honours as a JavaScript number. The suites are
// parsed with `EJSON.parse(text, {relaxed: false})` so that `$numberLong` and
// similar keep their exact BSON type in data. That also turns a plain JSON `2`
// in an option into a BSON Int32 object, and the driver gates each of these on
// `typeof options.skip === 'number'`
// (node_modules/mongodb/lib/operations/find.js:68-95). The driver silently
// dropped the option: `skip`, `limit` and `batchSize` never reached the wire,
// and three find.json cases failed with the unclipped match count. This was
// misread as an engine bug for a whole milestone. Coerce by name, not by
// shape: unwrapping every numeric-looking value would change the wire type of
// the `comment` and `hint` values that other suites assert on.
const NUMERIC_OPTIONS = new Set([
    'skip',
    'limit',
    'batchSize',
    'maxTimeMS',
    'maxAwaitTimeMS',
    'expireAfterSeconds',
]);

function numeric_option(v) {
    if (v === null || typeof v !== 'object' || typeof v.valueOf !== 'function') return v;
    const n = v.valueOf();
    return typeof n === 'number' ? n : v;
}

function options(args, drop = []) {
    const o = {};
    for (const [k, v] of Object.entries(args || {})) {
        if (POSITIONAL.has(k) || drop.includes(k)) continue;
        // `returnDocument` is `"Before"`/`"After"` in the corpus and
        // `'before'`/`'after'` in the driver, and the mismatch is silent: the
        // driver does not match `"After"` and returns the document as it was,
        // which for an upsert that just created it is `null`. So
        // `findOneAndUpdate` and `findOneAndReplace` failed with "expected a
        // document, got null", the same way against a real mongod.
        o[k] = k === 'returnDocument' && typeof v === 'string'
            ? v.toLowerCase()
            : (NUMERIC_OPTIONS.has(k) ? numeric_option(v) : v);
    }
    return Object.keys(o).length ? o : undefined;
}

/// `session: "session0"` names an entity; the driver wants the object. Resolved
/// in place on a copy, so the operation's own arguments are left as the file
/// wrote them.
function withSession(args, entities) {
    if (!args || typeof args.session !== 'string') return args;
    const sess = entities.map[args.session];
    if (sess === undefined) throw new Unsupported(`entity ${args.session}`);
    return { ...args, session: sess };
}

async function runOperation(op, entities) {
    const args = withSession(op.arguments || {}, entities);
    const target = entities.map[op.object];
    if (op.object === 'testRunner') return runTestRunnerOperation(op, args, entities);
    if (target === undefined) throw new Unsupported(`entity ${op.object}`);

    switch (op.name) {
        // -- sessions ------------------------------------------------------
        // A transaction is three operations on the session entity, not on a
        // collection: the driver holds the state and stamps `txnNumber`,
        // `startTransaction` and `autocommit` onto whatever is sent with it.
        case 'startTransaction': return target.startTransaction(plainOptions(args, 'transactionOptions'));
        case 'commitTransaction': return await target.commitTransaction();
        case 'abortTransaction': return await target.abortTransaction();
        case 'endSession': return await target.endSession();
        // -- read ----------------------------------------------------------
        case 'find': return await target.find(args.filter || {}, options(args)).toArray();
        case 'findOne': return await target.findOne(args.filter || {}, options(args));
        case 'aggregate': return await target.aggregate(args.pipeline, options(args)).toArray();
        case 'countDocuments': return await target.countDocuments(args.filter || {}, options(args));
        case 'estimatedDocumentCount': return await target.estimatedDocumentCount(options(args));
        case 'distinct': return await target.distinct(args.fieldName, args.filter || {}, options(args));
        case 'listIndexes': return await target.listIndexes(options(args)).toArray();
        case 'listIndexNames': return await target.indexes(options(args)).then((ix) => ix.map((i) => i.name));
        case 'listCollections': return await target.listCollections(args.filter || {}, options(args)).toArray();
        case 'listCollectionNames': return await target.listCollections(args.filter || {}, options(args)).toArray().then((cs) => cs.map((c) => c.name));
        case 'runCommand': return await target.command(args.command, options(args, ['commandName']));

        // -- change streams -------------------------------------------------
        // `createChangeStream` makes an entity, not a result: the case then
        // sends writes and asks the stream for them, so the returned handle is
        // saved by `saveResultAsEntity` like a session is. The driver's
        // `watch()` on a client, a database or a collection is the same call
        // with a wider scope, so one line covers all three.
        //
        // Registered for closing as soon as it exists. An open change stream is
        // a cursor on the server and a poll loop in the driver; a case that
        // fails midway would otherwise leave both running and hang the suite.
        // `rename` names only the target collection; the database is the
        // entity's own. The command takes two fully qualified namespaces and
        // runs on `admin`, and the driver has no helper for that conversion.
        case 'rename': {
            const from = `${target.dbName}.${target.collectionName}`;
            const to = `${target.dbName}.${args.to}`;
            const opts = options(args, ['to']) || {};
            // Through the collection's own client, so the command is observed by
            // whatever `observeEvents` the case set up on it.
            const client = target.client ?? target.s.db.client;
            return await client.db('admin').command(Object.assign({ renameCollection: from, to }, opts));
        }
        case 'createChangeStream': {
            const stream = target.watch(args.pipeline || [], options(args, ['pipeline']));
            entities.streams.push(stream);
            // The stream must be established here; this is required, not an
            // optimisation. The driver's `watch()` is lazy: the `aggregate` is
            // not sent until the first read, and an unestablished stream has no
            // start point. Every write the case makes before iterating would
            // then precede the stream, and the iteration would wait forever.
            // Measured against a real mongod: without this line `next()` never
            // returns; with it the same event arrives in 2ms.
            //
            // `tryNext` instead of `next` because it must not block: the
            // stream is created before the writes it observes, so there is
            // nothing to read yet.
            //
            // Establishing sends an `aggregate` and a `getMore`: the
            // aggregate's first batch is empty, so the driver asks once more.
            // The aggregate belongs to the case (creating a change stream sends
            // it, and three cases assert its `comment`). The getMore is a
            // runner artifact, since there is no public way to send the
            // aggregate alone. So the getMores this call produced are removed
            // from the observed buffers and the aggregate stays. Without that,
            // those three cases fail on a command no client asked for.
            const buffers = [...entities.events.values()];
            const before = buffers.map((b) => b.length);
            await stream.tryNext();
            buffers.forEach((b, i) => {
                for (let j = b.length - 1; j >= before[i]; j--) {
                    if (b[j].ev.commandName === 'getMore') b.splice(j, 1);
                }
            });
            return stream;
        }
        // The spec's iteration primitive: block until an event arrives or the
        // stream errors. It is the only operation here that must be allowed to
        // wait.
        case 'iterateUntilDocumentOrError': return await target.next();
        case 'iterateOnce': return await target.tryNext();
        case 'close': return await target.close();

        // -- write ---------------------------------------------------------
        case 'insertOne': return plain(await target.insertOne(args.document, options(args)));
        case 'insertMany': return plain(await target.insertMany(args.documents, options(args)));
        case 'updateOne': return plain(await target.updateOne(args.filter, args.update, options(args)));
        case 'updateMany': return plain(await target.updateMany(args.filter, args.update, options(args)));
        case 'replaceOne': return plain(await target.replaceOne(args.filter, args.replacement, options(args)));
        case 'deleteOne': return plain(await target.deleteOne(args.filter, options(args)));
        case 'deleteMany': return plain(await target.deleteMany(args.filter, options(args)));
        case 'bulkWrite': return plain(await target.bulkWrite(args.requests, options(args)));
        case 'findOneAndUpdate': return unwrapFam(await target.findOneAndUpdate(args.filter, args.update, options(args)));
        case 'findOneAndReplace': return unwrapFam(await target.findOneAndReplace(args.filter, args.replacement, options(args)));
        case 'findOneAndDelete': return unwrapFam(await target.findOneAndDelete(args.filter, options(args)));

        // -- collection / index management ----------------------------------
        // `name` is positional for `dropIndex` and an option for this one, so
        // it is put back after `options` strips it. Without that, a corpus
        // asking for a named index silently gets a derived name.
        case 'createIndex': return await target.createIndex(args.keys, {
            ...options(args),
            ...(args.name !== undefined ? { name: args.name } : {}),
        });
        case 'dropIndex': return await target.dropIndex(args.name, options(args));
        case 'createCollection': return void (await target.createCollection(args.collection, options(args, ['collection'])));
        case 'dropCollection': return void (await target.dropCollection(args.collection, options(args, ['collection'])));
        case 'assertCollectionExists': case 'assertCollectionNotExists':
            throw new Unsupported(`testRunner operation ${op.name}`);
        default:
            throw new Unsupported(`operation ${op.name}`);
    }
}

// The test runner's own operations (unified-test-format.md, "Special Test
// Operations"). Fail points are configured through the named client (on a
// replica set that reaches the primary), and each one is turned off when the
// case ends, pass or fail.
const TXN_STATES = {
    NO_TRANSACTION: 'none',
    STARTING_TRANSACTION: 'starting',
    TRANSACTION_IN_PROGRESS: 'in_progress',
    TRANSACTION_COMMITTED: 'committed',
    TRANSACTION_COMMITTED_EMPTY: 'committed',
    TRANSACTION_ABORTED: 'aborted',
};

async function runTestRunnerOperation(op, args, entities) {
    switch (op.name) {
        case 'failPoint': {
            const client = entities.map[args.client];
            if (!client) throw new Unsupported(`entity ${args.client}`);
            entities.failpoints.push(args.failPoint.configureFailPoint);
            await client.db('admin').command(args.failPoint);
            return;
        }
        // Pinning is a mongos behaviour: a replica-set session is never pinned.
        case 'assertSessionUnpinned': return;
        case 'assertSessionPinned':
        case 'targetedFailPoint':
            throw new Unsupported(`${op.name} (sharded clusters only)`);
        case 'assertSessionTransactionState': {
            const state = TXN_STATES[args.session.transaction.state] || args.session.transaction.state;
            if (state !== args.state) fail(op.name, `session transaction state ${state}, expected ${args.state}`);
            return;
        }
        case 'assertSessionDirty':
        case 'assertSessionNotDirty': {
            const dirty = !!args.session.serverSession?.isDirty;
            if (dirty !== (op.name === 'assertSessionDirty')) fail(op.name, `session dirty is ${dirty}`);
            return;
        }
        case 'assertCollectionExists':
        case 'assertCollectionNotExists': {
            const names = (await harness.db(args.databaseName).listCollections({}, { nameOnly: true }).toArray()).map((c) => c.name);
            const exists = names.includes(args.collectionName);
            if (exists !== (op.name === 'assertCollectionExists')) fail(op.name, `collection ${args.collectionName} exists is ${exists}`);
            return;
        }
        case 'assertIndexExists':
        case 'assertIndexNotExists': {
            const ix = await harness.db(args.databaseName).collection(args.collectionName).indexes().catch(() => []);
            const exists = ix.some((i) => i.name === args.indexName);
            if (exists !== (op.name === 'assertIndexExists')) fail(op.name, `index ${args.indexName} exists is ${exists}`);
            return;
        }
        default:
            throw new Unsupported(`testRunner operation ${op.name}`);
    }
}

// Driver result objects carry class instances and `acknowledged`; the spec
// expects plain documents. Turning them into plain objects keeps the
// root-document rule meaningful (extra keys tolerated only at the root).
function plain(r) {
    if (r === null || typeof r !== 'object') return r;
    const o = {};
    for (const k of Object.keys(r)) {
        if (k === 'acknowledged') continue;
        o[k] = r[k];
    }
    if (typeof r.getUpsertedIds === 'function') {
        // BulkWriteResult exposes counts through getters, not own keys.
        for (const k of ['insertedCount', 'matchedCount', 'modifiedCount', 'deletedCount', 'upsertedCount', 'insertedIds', 'upsertedIds']) {
            if (r[k] !== undefined) o[k] = r[k];
        }
    }
    return o;
}

// Driver 5+ returns the document itself; 4.x wrapped it in `{value}`. e2e.js
// tolerates both the same way (`fam.value ?? fam`).
function unwrapFam(r) {
    if (r && typeof r === 'object' && 'value' in r && 'ok' in r) return r.value;
    return r;
}

// ---------------------------------------------------------------------------
// runOnRequirements
// ---------------------------------------------------------------------------

function cmpVersion(a, b) {
    const pa = String(a).split('.').map(Number), pb = String(b).split('.').map(Number);
    for (let i = 0; i < Math.max(pa.length, pb.length); i++) {
        const x = pa[i] || 0, y = pb[i] || 0;
        if (x !== y) return x < y ? -1 : 1;
    }
    return 0;
}

function unmetRequirement(reqs, server) {
    if (!reqs) return null;
    const reasons = [];
    for (const r of reqs) {
        const why = [];
        if (r.minServerVersion && cmpVersion(server.version, r.minServerVersion) < 0) why.push(`needs server >= ${r.minServerVersion}`);
        if (r.maxServerVersion && cmpVersion(server.version, r.maxServerVersion) > 0) why.push(`needs server <= ${r.maxServerVersion}`);
        // The topology this server presents, not a constant. It was hardcoded
        // to `single` until after M4.5's replica-set advertisement, so every
        // transaction file kept skipping for a reason that was no longer true.
        // The M4 review noticed the hardcoding.
        if (r.topologies && !r.topologies.some((t) => server.topologies.includes(t))) {
            why.push(`needs topology ${r.topologies.join('/')}`);
        }
        if (r.auth === true) why.push('needs auth (M7)');
        if (r.csfle) why.push('needs csfle');
        if (r.serverless === 'require') why.push('needs serverless');
        if (r.serverParameters) why.push('needs server parameters');
        if (why.length === 0) return null; // this alternative is satisfied
        reasons.push(why.join(', '));
    }
    return reasons[0] || 'unmet requirement';
}

// ---------------------------------------------------------------------------
// One file
// ---------------------------------------------------------------------------

// One client for the whole run, used for seeding and outcome checks.
//
// It used to be one client per seed and per outcome check. That, plus per-test
// entity clients that leaked when a case timed out before buildEntities
// returned, accumulated hundreds of live MongoClients, each with its own pool
// and heartbeat timer. Node's event loop starved, the per-case timer fired
// before operations could complete, and every later case failed with a
// timeout. A ping from a separate process still answered, so it looked like a
// server-side hang. The runner was the cause.
//
// Harness failures that look like engine failures produce false compatibility
// gaps. Hence the assertion below that clients never accumulate.
let harness = null;

async function seedInitialData(initialData) {
    if (!initialData) return;
    for (const spec of initialData) {
        const coll = harness.db(spec.databaseName).collection(spec.collectionName);
        await coll.drop().catch(() => { });
        // Majority, as the format requires: a case may read the seed from any
        // member, and on a replica set a w:1 seed might not be there yet.
        const wc = { writeConcern: { w: 'majority' } };
        if (spec.documents && spec.documents.length) await coll.insertMany(spec.documents, wc);
        else await harness.db(spec.databaseName).createCollection(spec.collectionName, wc).catch(() => { });
    }
}

// ---------------------------------------------------------------------------
// Command monitoring
// ---------------------------------------------------------------------------

// The three event types a `client` entity can ask to observe that this runner
// can produce, mapped to the driver's own event names. `cmap` and `sdam` types
// are not collected. A test that asserts them is reported unsupported at that
// point, not here, so declaring an observation this runner ignores costs a
// case nothing.
const COMMAND_EVENTS = {
    commandStartedEvent: 'commandStarted',
    commandSucceededEvent: 'commandSucceeded',
    commandFailedEvent: 'commandFailed',
};

// Sensitive commands, per the command-logging-and-monitoring spec's Security
// section. Events for these are dropped unless the entity sets
// `observeSensitiveCommands` (unified-test-format.md:3070-3075). This engine
// could issue none of them before M7 (no auth and no user management); the rule
// was implemented here so it is in place, not because it filtered anything.
const SENSITIVE_COMMANDS = new Set([
    'authenticate', 'saslstart', 'saslcontinue', 'getnonce', 'createuser',
    'updateuser', 'copydbgetnonce', 'copydbsaslstart', 'copydb',
]);

function isSensitive(ev) {
    const name = String(ev.commandName || '').toLowerCase();
    if (SENSITIVE_COMMANDS.has(name)) return true;
    // `hello` and legacy hello are sensitive only when they carry
    // `speculativeAuthenticate`, which the driver does not report. It redacts
    // both the command and the reply to an empty document, and the spec says to
    // infer sensitivity from that.
    if (name === 'hello' || name === 'ismaster') {
        const body = ev.command || ev.reply;
        return !!body && Object.keys(body).length === 0;
    }
    return false;
}

// Listeners are disabled, not removed, and disabled before the outcome check
// (unified-test-format.md:3081): the teardown after a case issues commands of
// its own, and a buffer that kept growing through it would record them.
function disableEvents(events) {
    if (process.env.MFDB_DUMP_EVENTS) {
        for (const [id, buf] of events) console.log(`      events ${id}: ${buf.map((e) => `${e.kind}:${e.ev.commandName}`).join(', ')}`);
    }
    for (const buf of events.values()) buf.enabled = false;
}

// `collectionOrDatabaseOptions` (unified-test-format.md, entity definitions).
// Anything outside this set is refused, not silently ignored; silently ignored
// options are the bug this function was written to fix.
const ENTITY_OPTIONS = new Set(['readConcern', 'readPreference', 'writeConcern']);

// These documents are parsed with `relaxed: false` like everything else in the
// file, so a plain JSON `0` arrives as a BSON Int32, and the driver gates
// `writeConcern.w` on `typeof w === 'number'`. This is the trap
// NUMERIC_OPTIONS describes for operation options. Unwrapping everything is
// safe here, unlike there: these are settings the driver consumes, not values
// an assertion compares.
function plainOptions(spec, what) {
    for (const k of Object.keys(spec || {})) {
        if (!ENTITY_OPTIONS.has(k)) throw new Unsupported(`${what} ${k}`);
    }
    const walk = (v) => {
        if (Array.isArray(v)) return v.map(walk);
        if (typeof v === 'object' && v !== null && numeric(v) !== null) return numeric(v);
        if (!isPlainDoc(v)) return v;
        const out = {};
        for (const [k, x] of Object.entries(v)) out[k] = walk(x);
        return out;
    };
    return walk(spec || {});
}

// `clients` is supplied by the caller so that entities created before a
// failure are still closed; returning them only on success leaked them.
// `events` is supplied for the same reason: a case that dies partway still
// has to turn its listeners off.
async function buildEntities(url, createEntities, clients, events, sessions) {
    const map = {};
    for (const spec of createEntities || []) {
        const [kind, def] = Object.entries(spec)[0];
        switch (kind) {
            case 'client': {
                if (def.useMultipleMongoses === true) { /* single topology: harmless */ }
                // `timeoutMS` (CSOT) makes each operation reject on its own
                // instead of being abandoned by an outer race. An abandoned
                // operation keeps running and keeps its client alive, and if it
                // is still inside buildEntities it can create more clients
                // after cleanup ran. That leak caused 190 false timeout FAILs.
                const observed = (def.observeEvents || []).filter((e) => e in COMMAND_EVENTS);
                // See CSOT: the per-operation budget, or (`--no-csot`) a
                // per-socket-read one with the per-case backstop above it.
                const budget = CSOT
                    ? { timeoutMS: OP_TIMEOUT_MS }
                    : { socketTimeoutMS: OP_TIMEOUT_MS, waitQueueTimeoutMS: OP_TIMEOUT_MS };
                const c = new MongoClient(url, Object.assign({
                    serverSelectionTimeoutMS: TOPOLOGY === 'replicaset' ? 10000 : 2000,
                    connectTimeoutMS: 2000,
                    ...budget,
                    monitorCommands: observed.length > 0,
                }, def.uriOptions || {}));
                // Registered before connect, so a client whose connect throws
                // or is abandoned is still closed by the caller.
                clients.push(c);
                await c.connect();
                if (clients.abandoned) {
                    // Cleanup already ran; this client would otherwise linger.
                    await c.close().catch(() => { });
                    throw new Error('case abandoned');
                }
                // Subscribed after connect, so the handshake this client just
                // performed is not in its own buffer.
                if (observed.length) {
                    const ignore = new Set((def.ignoreCommandMonitoringEvents || []).map((s) => String(s).toLowerCase()));
                    const buf = [];
                    buf.enabled = true;
                    events.set(def.id, buf);
                    for (const name of observed) {
                        const kind = name.replace(/Event$/, '');
                        c.on(COMMAND_EVENTS[name], (ev) => {
                            if (!buf.enabled) return;
                            // The runner's own fail-point commands are not the
                            // case's (unified-test-format.md, `failPoint`).
                            if (ev.commandName === 'configureFailPoint') return;
                            if (ignore.has(String(ev.commandName).toLowerCase())) return;
                            if (!def.observeSensitiveCommands && isSensitive(ev)) return;
                            buf.push({ kind, ev });
                        });
                    }
                }
                map[def.id] = c;
                break;
            }
            case 'database':
                map[def.id] = map[def.client].db(def.databaseName, plainOptions(def.databaseOptions, 'databaseOptions'));
                break;
            case 'collection':
                map[def.id] = map[def.database].collection(def.collectionName, plainOptions(def.collectionOptions, 'collectionOptions'));
                break;
            case 'session': {
                // `session` is the only entity that is not a handle onto the
                // server: it is client-side state the driver attaches to every
                // command it is passed to. It went unimplemented for four
                // milestones, and 174 of the transaction suite's 258 cases
                // skipped on it. It needs only the runner to pass an argument.
                const sess = map[def.client].startSession(
                    plainOptions(def.sessionOptions, 'sessionOptions'),
                );
                sessions.push(sess);
                map[def.id] = sess;
                break;
            }
            case 'bucket': throw new Unsupported('gridfs bucket entities');
            case 'clientEncryption': throw new Unsupported('client-side encryption');
            default: throw new Unsupported(`entity type ${kind}`);
        }
    }
    return { map, clients, events, sessions };
}

// Two rules from the spec decide how much of the corpus this assertion can
// reach:
//
//   - `command` and `reply` are matched as *root* documents
//     (unified-test-format.md:1020-1022 and :1037-1039). The driver puts
//     `lsid`, `$db` and `$readPreference` on nearly everything it sends;
//     matched as nested documents, almost every case in the corpus would fail
//     on keys its expectation does not mention.
//   - the event list is exact in number and order, not a prefix
//     (unified-test-format.md:3088-3091). 23 cases here expect an empty list,
//     and a prefix rule would pass all of them trivially.
function verifyEvents(expectEvents, entities) {
    if (!expectEvents) return;
    for (const spec of expectEvents) {
        const type = spec.eventType || 'command';
        if (type !== 'command') throw new Unsupported(`${type} events`);
        // `ignoreExtraEvents` makes the expectation a prefix of what was
        // observed. A change stream's client emits commands the case does not
        // care about (for example the `killCursors` a closed stream sends), and
        // seven cases skipped on it against mongod as well as here.
        const prefixOnly = spec.ignoreExtraEvents === true;
        const buf = entities.events.get(spec.client);
        // Not treated as an empty list. A client that never subscribed is a
        // runner bug, and treating it as "saw nothing" would quietly pass the
        // 23 empty-list cases.
        if (!buf) fail(`events ${spec.client}`, 'the client entity is not observing command events');
        const expected = spec.events || [];
        if (prefixOnly ? expected.length > buf.length : expected.length !== buf.length) {
            fail(`events ${spec.client}`, `expected ${expected.length} events, observed ${buf.length}` +
                ` [${buf.map((e) => `${e.kind}:${e.ev.commandName}`).join(', ')}]`);
        }
        expected.forEach((e, i) => matchEvent(e, buf[i], entities, `events ${spec.client}[${i}]`));
    }
}

// A monitored event hands over the command as the driver holds it in memory,
// which is not always the shape it puts on the wire: a sort is a JS `Map`
// (driver lib/sort.js). `Object.keys` on a Map is empty, so the matcher
// reported every key of an expected sort as missing from a command that
// carried it. EJSON serializes a Map like a document, so a dump of the event
// looks correct. Converted only for the comparison, and at every depth, since
// a sort also appears inside `updates[i]`.
function wireShape(v) {
    if (v instanceof Map) {
        const out = {};
        for (const [k, x] of v) out[k] = wireShape(x);
        return out;
    }
    if (Array.isArray(v)) return v.map(wireShape);
    if (!isPlainDoc(v)) return v;
    const out = {};
    for (const [k, x] of Object.entries(v)) out[k] = wireShape(x);
    return out;
}

function matchEvent(expected, actual, entities, pathStr) {
    const [name, body] = Object.entries(expected)[0];
    if (!(name in COMMAND_EVENTS)) throw new Unsupported(`event ${name}`);
    const kind = name.replace(/Event$/, '');
    if (actual.kind !== kind) fail(pathStr, `expected ${kind}, got ${actual.kind} of ${actual.ev.commandName}`);
    for (const [k, v] of Object.entries(body || {})) {
        switch (k) {
            case 'command':
                // The one assertion this runner cannot make. Every client
                // entity carries CSOT `timeoutMS` (see OP_TIMEOUT_MS), and CSOT
                // overwrites `maxTimeMS` on every command with what is left of
                // that budget, so the value on the wire is the harness's, not
                // the test's. Dropping `timeoutMS` is not an option: it replaced
                // the outer race that produced ~190 false timeout FAILs.
                // Refused unconditionally, not only when the values differ, so
                // this never passes by coincidence.
                if (isPlainDoc(v) && Object.prototype.hasOwnProperty.call(v, 'maxTimeMS')) {
                    throw new Unsupported('maxTimeMS in an expected command (CSOT rewrites it)');
                }
                match(v, wireShape(actual.ev[k]), entities, `${pathStr}.${k}`, true);
                break;
            case 'reply':
                match(v, wireShape(actual.ev[k]), entities, `${pathStr}.${k}`, true);
                break;
            case 'commandName':
            case 'databaseName':
                match(v, actual.ev[k], entities, `${pathStr}.${k}`, false);
                break;
            default:
                throw new Unsupported(`event assertion ${name}.${k}`);
        }
    }
}

async function verifyOutcome(outcome, entities) {
    if (!outcome) return;
    for (const spec of outcome) {
        const actual = await harness.db(spec.databaseName).collection(spec.collectionName)
            .find({}, { sort: { _id: 1 } }).toArray();
        match(spec.documents, actual, entities, `outcome ${spec.databaseName}.${spec.collectionName}`, false);
    }
}

async function runFile(file, url, server) {
    const text = fs.readFileSync(path.join(SUITE_DIR, file), 'utf8');
    const doc = EJSON.parse(text, { relaxed: false });
    const out = { file, pass: 0, fail: 0, skip: 0, cases: [] };

    const schema = String(doc.schemaVersion || '1.0').split('.').map(Number);
    if (schema[0] > MAX_SCHEMA[0] || (schema[0] === MAX_SCHEMA[0] && (schema[1] || 0) > MAX_SCHEMA[1])) {
        out.skip = (doc.tests || []).length;
        out.cases.push({ name: '*', status: 'SKIP', reason: `schemaVersion ${doc.schemaVersion} > ${MAX_SCHEMA.join('.')}` });
        return out;
    }
    const fileUnmet = unmetRequirement(doc.runOnRequirements, server);
    if (fileUnmet) {
        out.skip = (doc.tests || []).length;
        out.cases.push({ name: '*', status: 'SKIP', reason: fileUnmet });
        return out;
    }

    for (const test of doc.tests || []) {
        const name = test.description;
        if (test.skipReason) { out.skip++; out.cases.push({ name, status: 'SKIP', reason: 'upstream skipReason: ' + test.skipReason }); continue; }
        const unmet = unmetRequirement(test.runOnRequirements, server);
        if (unmet) { out.skip++; out.cases.push({ name, status: 'SKIP', reason: unmet }); continue; }

        // Owned out here, not by buildEntities, so a case that dies partway
        // still has every client it managed to open closed below.
        const clients = [];
        const events = new Map();
        const sessions = [];
        // Open change streams, closed before their clients for the same reason
        // as sessions: each one is a live cursor on the server and a poll loop
        // in the driver, and one left running outlives the case.
        const streams = [];
        const failpoints = [];
        try {
            await withTimeout(async () => {
                // unified-test-format.md: on a replica set, killAllSessions
                // before each case, so a transaction an earlier case left open
                // cannot hold its documents against this one.
                if (server.topologies.includes('replicaset')) {
                    await harness.db('admin').command({ killAllSessions: [] }).catch(() => { });
                }
                await seedInitialData(doc.initialData);
                const entities = await buildEntities(url, doc.createEntities, clients, events, sessions);
                entities.streams = streams;
                entities.failpoints = failpoints;
                for (const op of test.operations) await runOne(op, entities);
                disableEvents(events);
                verifyEvents(test.expectEvents, entities);
                await verifyOutcome(test.outcome, entities);
            }, CASE_TIMEOUT_MS, `case exceeded ${CASE_TIMEOUT_MS} ms`);
            out.pass++;
            out.cases.push({ name, status: 'PASS' });
        } catch (e) {
            if (e instanceof Unsupported) { out.skip++; out.cases.push({ name, status: 'SKIP', reason: 'runner: ' + e.message }); }
            else { out.fail++; out.cases.push({ name, status: 'FAIL', reason: (e instanceof MatchError ? '' : (e.constructor.name + ': ')) + e.message.split('\n')[0].slice(0, 220) }); }
        } finally {
            // Unconditional, and the flag matters: if the case was abandoned,
            // its continuation may still be running and about to open another
            // client, which buildEntities closes itself on seeing this.
            clients.abandoned = true;
            disableEvents(events);
            // Sessions before their clients, and after `disableEvents`: a
            // session still open when its client closes leaves the driver's
            // pool waiting on it, and an `endSessions` emitted into a live
            // buffer would be an event no expectation mentions.
            for (const st of streams) await st.close().catch(() => { });
            for (const name of failpoints) {
                await harness.db('admin').command({ configureFailPoint: name, mode: 'off' }).catch(() => { });
            }
            for (const sess of sessions) await sess.endSession().catch(() => { });
            for (const c of clients) await c.close().catch(() => { });
        }
    }
    return out;
}

async function runOne(op, entities) {
    let result, err = null;
    try {
        result = await runOperation(op, entities);
    } catch (e) {
        if (e instanceof Unsupported) throw e;
        err = e;
    }

    if (op.expectError) {
        if (!err) fail(op.name, 'expected an error, the operation succeeded');
        checkError(op.expectError, err, entities, op.name);
        return;
    }
    if (err) throw err;
    if (op.ignoreResultAndError) return;
    if ('expectResult' in op) match(op.expectResult, result, entities, op.name, true);
    if (op.saveResultAsEntity) entities.map[op.saveResultAsEntity] = result;
}

function checkError(exp, err, entities, where) {
    if (exp.isError === false) fail(where, 'expected no error');
    if (exp.isClientError === true && err.code !== undefined && err.code !== null) {
        fail(where, `expected a client-side error, got server code ${err.code}`);
    }
    if (exp.errorContains) {
        const hay = String(err.message || '').toLowerCase();
        if (!hay.includes(String(exp.errorContains).toLowerCase())) fail(where, `error message ${JSON.stringify(String(err.message).slice(0, 120))} does not contain ${JSON.stringify(exp.errorContains)}`);
    }
    if (exp.errorCode !== undefined) {
        const actual = numeric(err.code);
        if (actual !== numeric(exp.errorCode)) fail(where, `expected error code ${exp.errorCode}, got ${err.code}`);
    }
    if (exp.errorCodeName !== undefined) {
        const actual = err.codeName || (err.result && err.result.codeName);
        if (actual !== exp.errorCodeName) fail(where, `expected codeName ${exp.errorCodeName}, got ${actual}`);
    }
    if (exp.errorLabelsContain) {
        for (const l of exp.errorLabelsContain) if (!(err.errorLabels || []).includes(l)) fail(where, `expected error label ${l}`);
    }
    if (exp.errorLabelsOmit) {
        for (const l of exp.errorLabelsOmit) if ((err.errorLabels || []).includes(l)) fail(where, `expected no error label ${l}`);
    }
    if (exp.errorResponse) {
        const resp = err.result || err.errorResponse || err;
        match(exp.errorResponse, resp, entities, where + '.errorResponse', true);
    }
    if (exp.writeErrors || exp.writeConcernErrors) throw new Unsupported('clientBulkWrite error assertions');
    if ('expectResult' in exp) {
        const r = err.result || (err.writeErrors ? plain(err) : undefined);
        if (r === undefined) throw new Unsupported('expectResult on an error the driver does not expose');
        match(exp.expectResult, r, entities, where + '.expectResult', true);
    }
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

(async () => {
    if (!fs.existsSync(SUITE_DIR)) {
        console.error(CUSTOM_SUITE
            ? `missing ${SUITE_DIR}`
            : `missing ${SUITE_DIR}\nrun: bash tests/spec/fetch.sh`);
        process.exit(2);
    }
    let files = fs.readdirSync(SUITE_DIR).filter((f) => f.endsWith('.json'))
        .filter((f) => !ONLY_FILE || f === ONLY_FILE || f === ONLY_FILE + '.json')
        .sort();
    // --skip/--limit are for bisecting a run whose failures depend on position
    // instead of content, which has happened more than once.
    const skip = parseInt(opt('skip', '0'), 10);
    if (skip > 0) files = files.slice(skip);
    const limit = parseInt(opt('limit', '0'), 10);
    if (limit > 0) files = files.slice(0, limit);
    if (!files.length) { console.error('no matching suite files'); process.exit(2); }

    const url = EXTERNAL_URL || (TOPOLOGY === 'replicaset' ? await startCluster() : await startServer());

    harness = new MongoClient(url, { serverSelectionTimeoutMS: 3000, connectTimeoutMS: 3000, socketTimeoutMS: 8000 });
    await harness.connect();
    const bi = await harness.db('admin').command({ buildInfo: 1 }).catch(() => ({ version: '0.0.0' }));
    const hello = await harness.db('admin').command({ hello: 1 }).catch(() => ({}));
    // `single` unless the handshake says otherwise. A server that answers
    // `setName` is a replica set to every driver, so it is one to the suite's
    // requirement filter too.
    //
    // It used to claim `single` as well, assuming a one-node set satisfies
    // anything written for a standalone. It does not: a case can require
    // `single` because it asserts standalone behaviour. change-streams-errors
    // has one: "the watch helper must not throw ... against a single server
    // topology, but instead depend on a server error", which a replica set
    // answers by succeeding. Across all four pinned suites, one requirement asks
    // for `single` alone and every other mention also allows `replicaset`, so
    // dropping it loses nothing and stops running that one case.
    const topologies = hello.setName ? ['replicaset'] : ['single'];
    const server = {
        version: bi.version || '0.0.0',
        maxWireVersion: hello.maxWireVersion,
        topologies,
    };

    const results = [];
    let died = null;
    for (const f of files) {
        // A dead server turns every remaining case into ECONNREFUSED, ~700
        // engine failures in the scorecard that hide where it crashed. Stop at
        // the crash instead.
        if (serverDead && !EXTERNAL_URL) {
            died = { after: results.length ? results[results.length - 1].file : '<startup>', next: f };
            break;
        }
        let r;
        try {
            r = await runFile(f, url, server);
        } catch (e) {
            r = { file: f, pass: 0, fail: 0, skip: 0, cases: [{ name: '*', status: 'ERROR', reason: e.message.split('\n')[0].slice(0, 200) }], errored: true };
        }
        results.push(r);
        const tag = r.errored ? 'ERROR' : `${r.pass} pass, ${r.fail} fail, ${r.skip} skip`;
        console.log(`${f.padEnd(48)} ${tag}${resourceTag()} ${await pingTag()}`);
        if (VERBOSE) for (const c of r.cases) if (c.status !== 'PASS') console.log(`    ${c.status.padEnd(5)} ${c.name}${c.reason ? ' -- ' + c.reason : ''}`);
    }

    const tot = results.reduce((a, r) => ({ pass: a.pass + r.pass, fail: a.fail + r.fail, skip: a.skip + r.skip }), { pass: 0, fail: 0, skip: 0 });
    const errored = results.filter((r) => r.errored).length;
    console.log(`\ncrud+aggregate: ${tot.pass} pass, ${tot.fail} fail, ${tot.skip} skip across ${results.length}/${files.length} files (${errored} files errored)`);

    if (died) {
        console.error(`\n*** THE SERVER DIED (${serverExit}) ***`);
        console.error(`last file completed: ${died.after}; would have run next: ${died.next}`);
        console.error(`server output: ${path.relative(REPO, SERVER_LOG)}`);
        console.error('--- tail ---\n' + serverOut.slice(-40).join(''));
        console.error('Refusing to write a scorecard from a partial run.');
        process.exit(3);
    }

    if (WRITE_SCORECARD) {
        fs.writeFileSync(SCORECARD, scorecardText(results, tot, errored, server, files.length));
        console.log(`wrote ${path.relative(REPO, SCORECARD)}`);
    }
    // A runner leak once produced ~77 false "engine timeouts" (see the comment
    // on `harness`). This check catches that class of bug: if the harness is
    // the only client left, nothing accumulated.
    const leaked = process.getActiveResourcesInfo
        ? process.getActiveResourcesInfo().filter((r) => r === 'Timeout').length
        : 0;
    if (leaked > 8) {
        console.error(`\nWARNING: ${leaked} timers still active at the end of the run.`);
        console.error('That is how a client leak looks; treat the timeout FAILs above as suspect.');
    }
    await harness.close(true).catch(() => { });

    // The exit code reports whether the runner ran, not whether the engine
    // passed. M0's gate is a recorded baseline, and a red baseline is expected;
    // a non-zero exit here would make it useless as a gate.
    console.log('SPEC_RUNNER_OK');
    stopServer();
    process.exit(0);
})().catch((e) => {
    console.error('spec runner failed:', e);
    if (serverOut.length) console.error('--- server output ---\n' + serverOut.slice(-30).join(''));
    stopServer();
    process.exit(1);
});

function scorecardText(results, tot, errored, server, nfiles) {
    const L = [];
    L.push('# MongoDB spec-test scorecard (PLAN D2): crud + aggregate, unified format');
    L.push(`# specs: mongodb/specifications @ 615e0f9 (pinned in tests/spec/fetch.sh)`);
    L.push(`# driver: mongodb@${require(path.join(DRIVER, 'package.json')).version} (pinned in tests/e2e/package-lock.json)`);
    L.push(`# server: MultiforaDB reporting version ${server.version}, maxWireVersion ${server.maxWireVersion}`);
    L.push('# reproduce: bash tests/spec/fetch.sh && node tests/spec/run.js --scorecard');
    L.push('#');
    L.push('# What SKIP means here:');
    L.push('#   - run requirements exclude this version/topology; or');
    L.push('#   - the runner does not implement an operation, entity, matcher or assertion.');
    L.push('# Sessions, failPoint and selected testRunner operations ARE supported.');
    L.push('# GridFS bucket entities and client-side encryption remain unsupported.');
    L.push('# expectEvents IS asserted: command events are compared in order and in exact');
    L.push('# number unless ignoreExtraEvents explicitly permits an observed suffix.');
    L.push('# Commands/replies match as root documents; numeric types compare by value.');
    L.push('# Not comparable to scorecards from before command-event assertions landed.');
    L.push('# Unsupported assertions produce SKIP: cmap/sdam events, hasServiceId,');
    L.push('# hasServerConnectionId and maxTimeMS in an expected command. The matcher');
    L.push('# refuses expected maxTimeMS unconditionally, including under --no-csot.');
    L.push('# Exit 0 / SPEC_RUNNER_OK means the measurement ran, not that all cases passed.');
    L.push('');
    L.push(`total\t${tot.pass} pass\t${tot.fail} fail\t${tot.skip} skip\t${nfiles} files\t${errored} errored`);
    L.push('');
    L.push('# per-file: name\tpass\tfail\tskip');
    for (const r of results) L.push(`${r.file}\t${r.pass}\t${r.fail}\t${r.skip}${r.errored ? '\terrored' : ''}`);
    L.push('');
    L.push('# every non-passing case, with its reason');
    for (const r of results) {
        for (const c of r.cases) {
            if (c.status === 'PASS') continue;
            L.push(`${r.file}\t${c.status}\t${c.name}\t${c.reason || ''}`);
        }
    }
    return L.join('\n') + '\n';
}
