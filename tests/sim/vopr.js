// The VOPR: a deterministic simulator for the single-node engine, after
// TigerBeetle's (https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/vopr.md).
//
// One seed decides everything: the workload, the fault profile, every clock
// reading and every random byte the engine asks for. Nothing in a run depends on
// the host, so a failing seed reproduces exactly, on any machine, at this commit.
//
// How each part maps to TigerBeetle's:
//
//   * Replace everything non-deterministic. The engine runs as the wasm module
//     (zig-out/sim/multiforadb.wasm, ReleaseSafe) on tests/wasm/wasi.js, with the
//     clock, `random_get` and the file system answered here. The file system is
//     the simulated disk: writes land in a page cache, `fd_sync` is the only
//     thing that makes them durable, and a crash keeps an arbitrary subset of
//     unsynced writes, some of them torn at sector granularity.
//   * Swarm testing. Each seed draws its own fault probabilities, op mix, key
//     space and document sizes, and switches whole op kinds off, so the space of
//     configurations is explored rather than one average configuration.
//   * Crash anywhere. A crash is an exception thrown out of a WASI call -- the
//     middle of a log append, a checkpoint, a compaction, or recovery itself.
//   * A model to check against. Every reply (n, nModified, upserted, duplicate
//     keys, query results) is compared with an in-memory model. After a crash,
//     every acknowledged write must survive and the one in flight must be either
//     fully there or fully absent, per document.
//   * Single node, so only crash faults. TigerBeetle never corrupts a lone
//     replica's synced data either -- there is no peer to repair it from. Torn
//     and lost *unsynced* writes are the fault model, and the database must open
//     after every one of them (AGENTS.md ground rule 4).
//   * Liveness. When the workload is done the faults stop, and the database must
//     restart cleanly and verify.
//
// Run:  zig build vopr                        (a random seed)
//       zig build vopr -- --seed 42 --verbose (reproduce one)
//       node tests/sim/vopr.js --seed 42      (same, without the rebuild)
//
// Exit codes: 0 passed, 1 wrong answer, 2 engine trap/panic, 3 the database did
// not open, 4 nondeterminism, 64 bad arguments. tests/sim/cfo.js relies on them.

import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { createHash, randomBytes } from 'node:crypto';
import { BSON } from '../wasm/bson.mjs';
import { WASI } from '../wasm/wasi.js';
import { MemoryFS, MemoryFile } from '../wasm/fs-memory.js';
import { Engine, DB_PATH, DB_DIR } from '../wasm/engine.js';
import * as wire from '../wasm/wire.js';

const EXIT = { pass: 0, correctness: 1, trap: 2, liveness: 3, nondeterminism: 4, cli: 64 };

// ---------------------------------------------------------------------------
// PRNG: splitmix64 to expand the seed, sfc32 for the stream.
// ---------------------------------------------------------------------------

class PRNG {
    constructor(seed) {
        let s = BigInt.asUintN(64, BigInt(seed));
        const words = [];
        for (let i = 0; i < 2; i++) {
            s = BigInt.asUintN(64, s + 0x9e3779b97f4a7c15n);
            let z = s;
            z = BigInt.asUintN(64, (z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n);
            z = BigInt.asUintN(64, (z ^ (z >> 27n)) * 0x94d049bb133111ebn);
            z ^= z >> 31n;
            words.push(Number(z & 0xffffffffn), Number(z >> 32n));
        }
        [this.a, this.b, this.c, this.d] = words;
        for (let i = 0; i < 12; i++) this.u32();
    }

    u32() {
        let { a, b, c, d } = this;
        const t = (((a + b) | 0) + d) | 0;
        d = (d + 1) | 0;
        a = b ^ (b >>> 9);
        b = (c + (c << 3)) | 0;
        c = (c << 21) | (c >>> 11);
        c = (c + t) | 0;
        Object.assign(this, { a, b, c, d });
        return t >>> 0;
    }

    float() { return this.u32() / 4294967296; }
    int(n) { return Math.floor(this.float() * n); } // [0, n)
    range(lo, hi) { return lo + this.int(hi - lo + 1); } // [lo, hi]
    chance(p) { return this.float() < p; }
    pick(xs) { return xs[this.int(xs.length)]; }
    fork() { return new PRNG((BigInt(this.u32()) << 32n) | BigInt(this.u32())); }

    /// Index into `weights` (an object of name -> weight), weighted.
    weighted(weights) {
        const entries = Object.entries(weights).filter(([, w]) => w > 0);
        let total = 0;
        for (const [, w] of entries) total += w;
        let x = this.float() * total;
        for (const [name, w] of entries) {
            if ((x -= w) < 0) return name;
        }
        return entries[entries.length - 1][0];
    }
}

// ---------------------------------------------------------------------------
// The simulated disk.
// ---------------------------------------------------------------------------

/// Thrown out of a WASI call to crash the engine mid-operation.
class SimCrash extends Error {
    constructor(where) {
        super(`simulated crash during ${where}`);
    }
}

const SECTOR = 512;

function clone_file(src) {
    const f = new MemoryFile();
    f.truncate(src.size);
    f.write(0, src.data.subarray(0, src.size));
    return f;
}

/// MemoryFS with a page cache. `files` (the parent's map) is what the engine
/// sees; `durable` is what survives a crash; `pending` is the writes and
/// truncates issued since the last fsync of each file, in order.
///
/// shortcut: file creation and removal are durable immediately (no directory
/// fsync is modelled); model them as pending if the engine ever starts renaming
/// files or relying on directory entries for atomicity.
class SimFS extends MemoryFS {
    constructor(prng, options) {
        super(['/', DB_DIR]);
        this.prng = prng;
        this.options = options;
        this.durable = new Map();
        this.pending = new Map();
        this.armed = false; // crash injection on I/O events
        this.events = 0;
    }

    #event(where) {
        this.events++;
        if (this.armed && this.prng.chance(this.options.io_crash_probability)) {
            throw new SimCrash(where);
        }
    }

    create(path) {
        const f = super.create(path);
        this.durable.set(path, new MemoryFile());
        this.pending.set(path, []);
        return f;
    }

    remove(path) {
        this.durable.delete(path);
        this.pending.delete(path);
        return super.remove(path);
    }

    truncate(path, len) {
        super.truncate(path, len);
        this.pending.get(path).push({ kind: 'truncate', len });
        this.#event(`truncate ${path} to ${len}`);
    }

    write(path, offset, bytes) {
        const n = super.write(path, offset, bytes);
        this.pending.get(path).push({ kind: 'write', offset, bytes: bytes.slice() });
        this.#event(`write ${path} @${offset} +${bytes.length}`);
        return n;
    }

    /// The engine's fsync. Crashing before it loses nothing it was promised;
    /// crashing after it means the engine never learned the sync succeeded.
    sync(path) {
        const before = this.prng.chance(0.5);
        if (before) this.#event(`fsync ${path} (before)`);
        const durable = this.durable.get(path);
        for (const op of this.pending.get(path)) apply_op(durable, op);
        this.pending.set(path, []);
        if (!before) this.#event(`fsync ${path} (after)`);
    }

    /// `fd_close` flushes through here in the browser; closing is not a sync.
    flush() {}

    /// Power loss: every file becomes its durable image plus an arbitrary
    /// subset of the pending writes, some of them torn.
    crash() {
        const { persist_probability, torn_probability } = this.options;
        for (const path of [...this.files.keys()]) {
            const image = clone_file(this.durable.get(path));
            for (const op of this.pending.get(path)) {
                if (!this.prng.chance(persist_probability)) continue;
                if (op.kind === 'write' && this.prng.chance(torn_probability)) {
                    tear(image, op, this.prng);
                } else {
                    apply_op(image, op);
                }
            }
            this.files.set(path, image);
            this.durable.set(path, clone_file(image));
            this.pending.set(path, []);
        }
    }

    digest(hash) {
        for (const path of [...this.files.keys()].sort()) {
            const f = this.files.get(path);
            hash.update(path);
            hash.update(f.data.subarray(0, f.size));
        }
    }
}

function apply_op(file, op) {
    if (op.kind === 'truncate') file.truncate(op.len);
    else file.write(op.offset, op.bytes);
}

/// Persist a random subset of the write's sectors.
function tear(file, op, prng) {
    const end = op.offset + op.bytes.length;
    let at = op.offset;
    while (at < end) {
        const next = Math.min(end, (Math.floor(at / SECTOR) + 1) * SECTOR);
        if (prng.chance(0.5)) {
            file.write(at, op.bytes.subarray(at - op.offset, next - op.offset));
        }
        at = next;
    }
}

/// The shim with the host's non-determinism replaced: a simulated clock, a
/// seeded `random_get`, fsync routed to the simulated disk, and the engine's
/// own output captured instead of printed.
class SimWASI extends WASI {
    constructor(fs, sim) {
        super(fs);
        this.sim = sim;
    }

    // wasi.js stubs some imports (NOSYS) only because a missing one is a link
    // error. A run that reaches a stub is testing the stub, not the engine.
    unsupported(name) {
        throw new Failure(EXIT.correctness, `the engine called ${name}, which the WASI shim does not implement`);
    }

    imports() {
        const imports = super.imports();
        const w = imports.wasi_snapshot_preview1;
        const sim = this.sim;
        const fd_write = w.fd_write;
        w.clock_time_get = (id, _precision, ptr) => {
            sim.clock_ns += 1000n;
            const ns = id === 0 ? sim.clock_ns : sim.clock_ns - sim.clock_epoch_ns;
            new DataView(this.memory.buffer).setBigUint64(ptr, ns, true);
            return 0;
        };
        w.random_get = (buf, len) => {
            const mem = new Uint8Array(this.memory.buffer, buf, len);
            for (let i = 0; i < len; i++) mem[i] = sim.engine_prng.u32() & 0xff;
            return 0;
        };
        w.fd_sync = (fd) => {
            const entry = this.fds.get(fd);
            if (!entry || entry.kind !== 'file') return 8; // BADF
            this.fs.sync(entry.path);
            return 0;
        };
        w.fd_write = (fd, iovs, iovs_len, nwritten_ptr) => {
            if (fd !== 1 && fd !== 2) return fd_write(fd, iovs, iovs_len, nwritten_ptr);
            const view = new DataView(this.memory.buffer);
            let text = '';
            let total = 0;
            for (let i = 0; i < iovs_len; i++) {
                const ptr = view.getUint32(iovs + i * 8, true);
                const len = view.getUint32(iovs + i * 8 + 4, true);
                text += Buffer.from(this.memory.buffer, ptr, len).toString();
                total += len;
            }
            sim.engine_output(text);
            view.setUint32(nwritten_ptr, total, true);
            return 0;
        };
        return imports;
    }
}

// ---------------------------------------------------------------------------
// Swarm options.
// ---------------------------------------------------------------------------

function swarm(prng, cli) {
    // Each op kind is switched off entirely one time in five: a configuration
    // that never deletes, or never checkpoints, reaches states an average mix
    // only passes through.
    const weight = (lo, hi) => (prng.chance(0.2) ? 0 : prng.range(lo, hi));
    const options = {
        ops: cli.ops ?? prng.range(200, 2500),
        collections: prng.range(1, 3),
        keyspace: prng.pick([8, 64, 512, 4096]),
        a_range: prng.pick([4, 32, 1000]),
        u_range: prng.pick([16, 256, 1 << 20]),
        unique_u: prng.chance(0.5),
        string_max: prng.pick([16, 300, 5000, 40000]),
        io_crash_probability: cli.no_faults ? 0 : prng.pick([0, 0.0005, 0.002, 0.01, 0.05]),
        persist_probability: prng.pick([0, 0.5, 0.9, 1]),
        torn_probability: prng.pick([0, 0.1, 0.5]),
        verify_every: prng.pick([25, 100, 500]),
        weights: {
            insert: weight(5, 20),
            insert_many: weight(1, 5),
            update_one: weight(5, 20),
            replace_one: weight(1, 5),
            update_many: weight(1, 5),
            delete_one: weight(2, 10),
            delete_many: weight(1, 3),
            find: weight(2, 10),
            count: weight(1, 3),
            create_index: weight(1, 2),
            drop_index: weight(0, 1),
            checkpoint: weight(1, 3),
            sweep: weight(1, 3),
            restart: weight(0, 1),
            crash: cli.no_faults ? 0 : weight(0, 2),
        },
    };
    if (Object.values(options.weights).every((w) => w === 0)) options.weights.insert = 1;
    return options;
}

// ---------------------------------------------------------------------------
// The model and its helpers.
// ---------------------------------------------------------------------------

/// Canonical form for comparison: keys sorted, so field order is not judged.
/// Field order is the spec corpora's business; this is about which documents
/// exist and what they hold.
function canon(v) {
    if (Array.isArray(v)) return `[${v.map(canon).join(',')}]`;
    if (v !== null && typeof v === 'object') {
        if (typeof v.toHexString === 'function') return `oid(${v.toHexString()})`;
        if (v._bsontype === 'Long' || typeof v === 'bigint') return String(v);
        const keys = Object.keys(v).sort();
        return `{${keys.map((k) => `${JSON.stringify(k)}:${canon(v[k])}`).join(',')}}`;
    }
    return JSON.stringify(v);
}

const same = (x, y) => canon(x) === canon(y);
const u_key = (doc) => ('u' in doc ? doc.u : null);

class Model {
    constructor(names) {
        this.colls = new Map(names.map((n) => [n, { docs: new Map(), indexes: new Set(['_id_']) }]));
    }

    unique_conflict(coll, doc, unique_u) {
        if (!unique_u) return false;
        const key = u_key(doc);
        for (const [id, other] of coll.docs) {
            if (id !== doc._id && u_key(other) === key) return true;
        }
        return false;
    }

    sorted(coll, pred = () => true) {
        return [...coll.docs.values()].filter(pred).sort((x, y) => x._id - y._id);
    }
}

class Failure extends Error {
    constructor(code, message) {
        super(message);
        this.code = code;
    }
}

// ---------------------------------------------------------------------------
// The simulator.
// ---------------------------------------------------------------------------

class Simulator {
    constructor(module, seed, cli) {
        this.module = module;
        this.seed = seed;
        this.cli = cli;
        const root = new PRNG(seed);
        this.options = swarm(root, cli);
        this.prng = root.fork(); // workload
        this.engine_prng = root.fork(); // what the engine's random_get returns
        this.fs = new SimFS(root.fork(), this.options);
        this.clock_epoch_ns = 1_750_000_000_000_000_000n;
        this.clock_ns = this.clock_epoch_ns;
        this.names = Array.from({ length: this.options.collections }, (_, i) => `c${i}`);
        this.model = new Model(this.names);
        this.engine = null;
        this.request_id = 1;
        this.output = [];
        this.trace = createHash('sha256');
        this.stats = { ops: 0, crashes: 0, io_crashes: 0, restarts: 0, verifies: 0 };
    }

    engine_output(text) {
        for (const line of text.split('\n')) {
            if (!line.trim()) continue;
            this.output.push(line);
            if (this.output.length > 40) this.output.shift();
            if (this.cli.verbose) console.log(`    [engine] ${line}`);
        }
    }

    log(msg) {
        if (this.cli.verbose) console.log(msg);
    }

    // -- process lifecycle --------------------------------------------------

    async start() {
        // A crash during recovery is the nastiest crash there is, so faults stay
        // armed while opening -- for a bounded number of attempts, after which
        // they stop, so that a run always reaches a verdict.
        for (let attempt = 0; ; attempt++) {
            const wasi = new SimWASI(this.fs, this);
            this.engine = await Engine.instantiate(this.module, { host: wasi });
            const armed = this.fs.armed;
            if (attempt >= 3) this.fs.armed = false;
            try {
                this.engine.open(DB_PATH, '');
                this.fs.armed = armed;
                return;
            } catch (err) {
                this.fs.armed = armed;
                if (err instanceof SimCrash) {
                    this.log(`  ! ${err.message} (while opening)`);
                    this.stats.io_crashes++;
                    this.fs.crash();
                    continue;
                }
                throw this.classify(err, 'opening the database');
            }
        }
    }

    /// Turn an exception out of the engine into a verdict.
    classify(err, during) {
        if (err instanceof Failure) return err;
        if (err instanceof WebAssembly.RuntimeError) {
            return new Failure(EXIT.trap, `the engine trapped during ${during}: ${err.message}`);
        }
        if (/could not open the database/.test(err.message)) {
            return new Failure(EXIT.liveness, `the database did not open: ${err.message}`);
        }
        return new Failure(EXIT.correctness, `${during} failed: ${err.message}`);
    }

    command(doc) {
        const request = wire.encode(BSON, { ...doc, $db: 'sim' }, { request_id: this.request_id++ });
        const reply = wire.decode(BSON, this.engine.dispatch(request)).body;
        this.trace.update(canon(doc));
        this.trace.update(canon(reply));
        return reply;
    }

    ok(doc) {
        const reply = this.command(doc);
        if (reply.ok !== 1) {
            throw new Failure(EXIT.correctness, `${canon(doc)} failed: ${canon(reply)}`);
        }
        return reply;
    }

    find_all(name, filter, batch_size) {
        const first = this.ok({ find: name, filter, sort: { _id: 1 }, batchSize: batch_size });
        const docs = [...first.cursor.firstBatch];
        // js-bson hands back a small int64 as a number, and a number goes back
        // out as int32 or double -- which getMore rightly refuses.
        const long = (v) => (typeof v === 'number' ? BSON.Long.fromNumber(v) : v);
        let id = long(first.cursor.id);
        while (!id.isZero()) {
            const more = this.ok({ getMore: id, collection: name, batchSize: batch_size });
            docs.push(...more.cursor.nextBatch);
            id = long(more.cursor.id);
        }
        return docs;
    }

    index_names(name) {
        const reply = this.command({ listIndexes: name });
        if (reply.ok !== 1) return new Set(['_id_']); // the collection does not exist yet
        return new Set(reply.cursor.firstBatch.map((ix) => ix.name));
    }

    // -- verification -------------------------------------------------------

    /// Compare the whole database with the model. `inflight` is the change set
    /// of an operation that a crash interrupted: each document it touched may be
    /// in its before or its after state, and the model adopts what survived.
    verify(inflight = null) {
        this.stats.verifies++;
        for (const name of this.names) {
            const coll = this.model.colls.get(name);
            const got = new Map(this.find_all(name, {}, 1000).map((d) => [d._id, d]));
            const changed = new Map();
            for (const c of inflight?.changes ?? []) if (c.coll === name) changed.set(c.id, c);
            const ids = new Set([...coll.docs.keys(), ...got.keys()]);
            for (const id of ids) {
                const want = coll.docs.get(id) ?? null;
                const have = got.get(id) ?? null;
                const c = changed.get(id);
                if (c) {
                    if (!same(have, c.before) && !same(have, c.after)) {
                        throw new Failure(EXIT.correctness,
                            `${name} _id ${id} after a crash mid-operation is neither before ` +
                            `nor after it:\n  have   ${canon(have)}\n  before ${canon(c.before)}` +
                            `\n  after  ${canon(c.after)}`);
                    }
                    if (have) coll.docs.set(id, have);
                    else coll.docs.delete(id);
                } else if (!same(have, want)) {
                    throw new Failure(EXIT.correctness,
                        `${name} _id ${id}: have ${canon(have)}, want ${canon(want)}` +
                        (inflight ? ' (not touched by the interrupted operation)' : ''));
                }
            }

            const indexes = this.index_names(name);
            const index_change = inflight?.index;
            if (index_change?.coll === name) {
                const before = new Set(coll.indexes);
                const after = new Set(coll.indexes);
                if (index_change.create) after.add(index_change.name);
                else after.delete(index_change.name);
                if (!same([...indexes].sort(), [...before].sort()) &&
                    !same([...indexes].sort(), [...after].sort())) {
                    throw new Failure(EXIT.correctness,
                        `${name} indexes after a crash: ${[...indexes]}, want ${[...before]} ` +
                        `or ${[...after]}`);
                }
                coll.indexes = indexes;
            } else if (!same([...indexes].sort(), [...coll.indexes].sort())) {
                throw new Failure(EXIT.correctness,
                    `${name} indexes: have ${[...indexes]}, want ${[...coll.indexes]}`);
            }

            // The same answer through whatever index the planner picks. An index
            // that lost or kept an entry it should not have shows up here and
            // nowhere above, because a full scan does not read it.
            for (let i = 0; i < 3; i++) this.check_query(name, this.random_filter());
        }
    }

    random_filter() {
        const { a_range, u_range } = this.options;
        switch (this.prng.int(4)) {
            case 0: return { a: this.prng.int(a_range) };
            case 1: {
                const lo = this.prng.int(a_range);
                return { a: { $gte: lo, $lt: lo + this.prng.range(1, 4) } };
            }
            case 2: return { u: this.prng.int(u_range) };
            default: return { a: { $lt: this.prng.int(a_range) } };
        }
    }

    matches(doc, filter) {
        for (const [field, cond] of Object.entries(filter)) {
            const v = doc[field];
            if (cond !== null && typeof cond === 'object') {
                if (v === undefined || typeof v !== 'number') return false;
                if ('$gte' in cond && !(v >= cond.$gte)) return false;
                if ('$lt' in cond && !(v < cond.$lt)) return false;
            } else if (v !== cond) {
                return false;
            }
        }
        return true;
    }

    check_query(name, filter) {
        const coll = this.model.colls.get(name);
        const want = this.model.sorted(coll, (d) => this.matches(d, filter));
        const have = this.find_all(name, filter, this.prng.range(1, 150));
        if (!same(have, want)) {
            throw new Failure(EXIT.correctness,
                `find ${name} ${canon(filter)}: have ${have.length} docs, want ${want.length}` +
                `\n  have ${canon(have.map((d) => d._id))}\n  want ${canon(want.map((d) => d._id))}`);
        }
    }

    // -- the workload -------------------------------------------------------

    random_doc(id) {
        const { a_range, u_range, string_max } = this.options;
        // Mostly small, sometimes as large as the swarm allows: large values are
        // what push records past a page and the B+tree's inline limit.
        const len = this.prng.chance(0.1) ? this.prng.int(string_max + 1) : this.prng.int(24);
        const b = 'x'.repeat(len).replace(/x/g, () => String.fromCharCode(97 + this.prng.int(26)));
        return { _id: id, a: this.prng.int(a_range), u: this.prng.int(u_range), b };
    }

    expect(cond, op, reply, what) {
        if (!cond) {
            throw new Failure(EXIT.correctness,
                `${op.kind} on ${op.coll}: ${what}\n  command ${canon(op.command)}\n  reply   ${canon(reply)}`);
        }
    }

    /// Build the next operation: the command to send, the per-document change
    /// set the model predicts, and a check for the reply.
    next_op() {
        const kind = this.prng.weighted(this.options.weights);
        const name = this.prng.pick(this.names);
        const coll = this.model.colls.get(name);
        const unique_u = this.options.unique_u;
        const id = () => this.prng.int(this.options.keyspace);
        const op = { kind, coll: name, changes: [], index: null, command: null, check: () => {} };
        const change = (doc_id, after) => {
            op.changes.push({ coll: name, id: doc_id, before: coll.docs.get(doc_id) ?? null, after });
        };

        switch (kind) {
            case 'insert':
            case 'insert_many': {
                const n = kind === 'insert' ? 1 : this.prng.range(2, 6);
                const docs = Array.from({ length: n }, () => this.random_doc(id()));
                op.command = { insert: name, documents: docs, ordered: true };
                // Ordered: stop at the first duplicate. Simulate against a scratch
                // copy so a later document sees the earlier ones.
                const scratch = { docs: new Map(coll.docs), indexes: coll.indexes };
                let inserted = 0;
                let failed_at = -1;
                for (const [i, doc] of docs.entries()) {
                    if (scratch.docs.has(doc._id) || this.model.unique_conflict(scratch, doc, unique_u)) {
                        failed_at = i;
                        break;
                    }
                    scratch.docs.set(doc._id, doc);
                    change(doc._id, doc);
                    inserted++;
                }
                op.check = (r) => {
                    this.expect(r.ok === 1 && r.n === inserted, op, r, `n should be ${inserted}`);
                    const errs = r.writeErrors ?? [];
                    if (failed_at < 0) this.expect(errs.length === 0, op, r, 'no write error expected');
                    else {
                        this.expect(errs.length === 1 && errs[0].index === failed_at &&
                            errs[0].code === 11000, op, r, `duplicate key expected at ${failed_at}`);
                    }
                };
                break;
            }
            case 'update_one':
            case 'replace_one': {
                const k = id();
                const upsert = this.prng.chance(0.3);
                const existing = coll.docs.get(k);
                let update;
                let after;
                if (kind === 'replace_one') {
                    const { _id, ...rest } = this.random_doc(k);
                    update = rest;
                    after = { _id: k, ...rest };
                } else {
                    after = existing ? { ...existing } : { _id: k };
                    switch (this.prng.int(3)) {
                        case 0: {
                            const d = this.random_doc(k);
                            const set = { a: d.a };
                            if (this.prng.chance(0.5)) set.b = d.b;
                            if (this.prng.chance(0.3)) set.u = d.u;
                            update = { $set: set };
                            Object.assign(after, set);
                            break;
                        }
                        case 1: {
                            const by = this.prng.range(-2, 2);
                            update = { $inc: { a: by } };
                            after.a = ('a' in after ? after.a : 0) + by;
                            break;
                        }
                        default:
                            update = { $unset: { b: '' } };
                            delete after.b;
                    }
                }
                op.command = { update: name, updates: [{ q: { _id: k }, u: update, upsert, multi: false }] };
                const conflict = this.model.unique_conflict(coll, after, unique_u);
                if (!existing && !upsert) {
                    op.check = (r) => this.expect(r.ok === 1 && r.n === 0 && r.nModified === 0 &&
                        !r.writeErrors, op, r, 'no match, no upsert: n 0');
                } else if (conflict) {
                    op.check = (r) => this.expect(r.ok === 1 && r.writeErrors?.[0]?.code === 11000,
                        op, r, 'duplicate key on u expected');
                } else if (!existing) {
                    change(k, after);
                    op.check = (r) => this.expect(r.ok === 1 && r.n === 1 && r.nModified === 0 &&
                        r.upserted?.length === 1 && r.upserted[0]._id === k, op, r, `upsert of ${k}`);
                } else {
                    const modified = same(existing, after) ? 0 : 1;
                    change(k, after);
                    op.check = (r) => this.expect(r.ok === 1 && r.n === 1 && !r.writeErrors &&
                        // A replacement identical up to field order may count as
                        // modified, as mongod's byte comparison would.
                        (r.nModified === modified || (kind === 'replace_one' && modified === 0)),
                    op, r, `n 1, nModified ${modified}`);
                }
                break;
            }
            case 'update_many': {
                const v = this.prng.int(this.options.a_range);
                const matched = this.model.sorted(coll, (d) => d.a === v);
                let update;
                let modified = 0;
                if (this.prng.chance(0.5)) {
                    // Moves every match out of the predicate's range: an update
                    // that walks an index on `a` while moving entries along it is
                    // the Halloween problem, and must still touch each doc once.
                    update = { $inc: { a: 1 } };
                    for (const d of matched) change(d._id, { ...d, a: d.a + 1 });
                    modified = matched.length;
                } else {
                    const b = `m${this.prng.int(1000)}`;
                    update = { $set: { b } };
                    for (const d of matched) {
                        if (d.b !== b) modified++;
                        change(d._id, { ...d, b });
                    }
                }
                op.command = { update: name, updates: [{ q: { a: v }, u: update, multi: true }] };
                op.check = (r) => this.expect(r.ok === 1 && r.n === matched.length &&
                    r.nModified === modified, op, r, `n ${matched.length}, nModified ${modified}`);
                break;
            }
            case 'delete_one': {
                const k = id();
                const hit = coll.docs.has(k);
                if (hit) change(k, null);
                op.command = { delete: name, deletes: [{ q: { _id: k }, limit: 1 }] };
                op.check = (r) => this.expect(r.ok === 1 && r.n === (hit ? 1 : 0), op, r, `n ${hit ? 1 : 0}`);
                break;
            }
            case 'delete_many': {
                const filter = this.random_filter();
                const victims = this.model.sorted(coll, (d) => this.matches(d, filter));
                for (const d of victims) change(d._id, null);
                op.command = { delete: name, deletes: [{ q: filter, limit: 0 }] };
                op.check = (r) => this.expect(r.ok === 1 && r.n === victims.length, op, r,
                    `n ${victims.length}`);
                break;
            }
            case 'find':
                op.read = () => this.check_query(name, this.random_filter());
                break;
            case 'count': {
                const filter = this.random_filter();
                const want = this.model.sorted(coll, (d) => this.matches(d, filter)).length;
                op.command = { count: name, query: filter };
                op.check = (r) => this.expect(r.ok === 1 && r.n === want, op, r, `count ${want}`);
                break;
            }
            case 'create_index':
                op.index = { coll: name, name: 'a_1', create: true };
                op.command = { createIndexes: name, indexes: [{ key: { a: 1 }, name: 'a_1' }] };
                op.check = (r) => this.expect(r.ok === 1, op, r, 'createIndexes ok');
                break;
            case 'drop_index': {
                const exists = coll.indexes.has('a_1');
                op.index = exists ? { coll: name, name: 'a_1', create: false } : null;
                op.command = { dropIndexes: name, index: 'a_1' };
                op.check = (r) => this.expect(exists ? r.ok === 1 : r.ok === 0, op, r,
                    exists ? 'dropIndexes ok' : 'dropping a missing index fails');
                break;
            }
            default:
                break; // checkpoint, sweep, restart, crash: no command
        }
        return op;
    }

    apply(op) {
        for (const c of op.changes) {
            const coll = this.model.colls.get(c.coll);
            if (c.after) coll.docs.set(c.id, c.after);
            else coll.docs.delete(c.id);
        }
        if (op.index) {
            const coll = this.model.colls.get(op.index.coll);
            if (op.index.create) coll.indexes.add(op.index.name);
            else coll.indexes.delete(op.index.name);
        }
    }

    async crash_and_recover(inflight) {
        this.stats.crashes++;
        this.engine = null; // abandoned, like a killed process: nothing is flushed
        this.fs.crash();
        await this.start();
        this.verify(inflight);
    }

    async step(op) {
        this.log(`#${this.stats.ops} ${op.kind} ${op.coll}${op.command ? ` ${canon(op.command).slice(0, 160)}` : ''}`);
        try {
            switch (op.kind) {
                case 'checkpoint':
                    this.engine.checkpoint();
                    break;
                case 'sweep':
                    this.clock_ns += BigInt(this.prng.int(120_000)) * 1_000_000n;
                    this.engine.sweep();
                    break;
                case 'restart':
                    this.stats.restarts++;
                    this.engine.close();
                    await this.start();
                    this.verify();
                    break;
                case 'crash':
                    this.log('  ! crash between operations');
                    await this.crash_and_recover(null);
                    break;
                default:
                    if (op.read) op.read();
                    if (op.command) {
                        const reply = this.command(op.command);
                        op.check(reply);
                        this.apply(op);
                    }
            }
        } catch (err) {
            if (!(err instanceof SimCrash)) throw this.classify(err, op.kind);
            this.log(`  ! ${err.message}`);
            this.stats.io_crashes++;
            await this.crash_and_recover(op);
        }
    }

    async run() {
        // Setup with faults off: the collections, and the unique index while
        // they are still empty (it is never dropped, so the model can rely on it).
        await this.start();
        for (const name of this.names) {
            this.ok({ create: name });
            if (this.options.unique_u) {
                this.ok({ createIndexes: name, indexes: [{ key: { u: 1 }, name: 'u_1', unique: true }] });
                this.model.colls.get(name).indexes.add('u_1');
            }
        }

        this.fs.armed = true;
        for (this.stats.ops = 0; this.stats.ops < this.options.ops; this.stats.ops++) {
            await this.step(this.next_op());
            if (this.stats.ops % this.options.verify_every === 0) {
                try {
                    this.verify();
                } catch (err) {
                    if (!(err instanceof SimCrash)) throw err;
                    // A read can still crash on an I/O event (a checkpoint can
                    // ride along with a getMore); nothing was in flight.
                    this.stats.io_crashes++;
                    await this.crash_and_recover(null);
                }
            }
        }

        // Liveness: the faults stop, and the database must come back whole --
        // after a clean restart, and after a final crash with whatever the page
        // cache held.
        this.fs.armed = false;
        this.verify();
        this.engine.close();
        await this.start();
        this.verify();
        await this.crash_and_recover(null);

        const digest = createHash('sha256');
        digest.update(this.trace.digest());
        this.fs.digest(digest);
        return digest.digest('hex').slice(0, 16);
    }
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

function parse_args(argv) {
    const cli = {
        seed: null,
        ops: null,
        verbose: false,
        check_determinism: false,
        no_faults: false,
        dump: null,
        wasm: new URL('../../zig-out/sim/multiforadb.wasm', import.meta.url),
    };
    for (let i = 0; i < argv.length; i++) {
        const arg = argv[i];
        const value = () => {
            if (i + 1 >= argv.length) usage(`${arg} needs a value`);
            return argv[++i];
        };
        if (arg === '--seed') cli.seed = BigInt.asUintN(64, BigInt(value()));
        else if (arg === '--ops') cli.ops = Number(value());
        else if (arg === '--wasm') cli.wasm = value();
        else if (arg === '--verbose') cli.verbose = true;
        else if (arg === '--check-determinism') cli.check_determinism = true;
        else if (arg === '--no-faults') cli.no_faults = true;
        else if (arg === '--dump') cli.dump = value();
        else usage(`unknown argument ${arg}`);
    }
    return cli;
}

function usage(problem) {
    console.error(`vopr: ${problem}`);
    console.error('usage: node tests/sim/vopr.js [--seed N] [--ops N] [--verbose] ' +
        '[--check-determinism] [--no-faults] [--dump DIR] [--wasm PATH]');
    process.exit(EXIT.cli);
}

async function run_once(module, seed, cli) {
    const sim = new Simulator(module, seed, cli);
    try {
        const digest = await sim.run();
        return { sim, digest, failure: null };
    } catch (err) {
        const failure = err instanceof Failure ? err : sim.classify(err, 'the simulation');
        return { sim, digest: null, failure };
    }
}

async function main() {
    const cli = parse_args(process.argv.slice(2));
    const seed = cli.seed ?? randomBytes(8).readBigUInt64LE();
    let module;
    try {
        module = await WebAssembly.compile(readFileSync(cli.wasm));
    } catch (err) {
        usage(`cannot load ${cli.wasm} (run \`zig build vopr\` to build it): ${err.message}`);
    }

    console.log(`SEED=${seed}`);
    const { sim, digest, failure } = await run_once(module, seed, cli);
    const { weights, ...knobs } = sim.options;
    const enabled = Object.entries(weights).filter(([, w]) => w > 0).map(([k, w]) => `${k}:${w}`);
    console.log(`options ${JSON.stringify(knobs)}`);
    console.log(`weights ${enabled.join(' ')}`);

    if (failure) {
        if (sim.output.length) console.log(`engine output (last lines):\n  ${sim.output.join('\n  ')}`);
        console.log(`FAILED (exit ${failure.code}) at op ${sim.stats.ops}: ${failure.message}`);
        console.log(`stats ${JSON.stringify(sim.stats)}`);
        console.log(`reproduce: node tests/sim/vopr.js --seed ${seed} --verbose`);
        if (cli.dump) {
            // The disk as the failing open saw it, for a hex editor or a probe.
            mkdirSync(cli.dump, { recursive: true });
            for (const [path, f] of sim.fs.files) {
                writeFileSync(`${cli.dump}/${path.split('/').pop()}`, f.data.subarray(0, f.size));
            }
            console.log(`files written to ${cli.dump}`);
        }
        process.exit(failure.code);
    }

    if (cli.check_determinism) {
        const again = await run_once(module, seed, cli);
        if (again.digest !== digest) {
            console.log(`FAILED (exit ${EXIT.nondeterminism}): seed ${seed} gave ${digest}, then ` +
                `${again.digest ?? again.failure.message}`);
            process.exit(EXIT.nondeterminism);
        }
    }
    console.log(`stats ${JSON.stringify(sim.stats)}`);
    console.log(`PASSED digest=${digest}`);
}

await main();
