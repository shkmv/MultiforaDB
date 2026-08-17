// A mongosh-shaped façade over the wire.
//
// Not a driver. Every method here does one thing: build the command document that
// a driver would have built, hand it to `Engine.dispatch`, and return the reply's
// interesting half. That is the whole abstraction, and it is deliberately thin
// enough to read -- `db.users.insertOne(doc)` is `{insert: "users", documents:
// [doc]}` and nothing else.
//
// Thin on purpose, because the lessons need to be able to look through it. Every
// call records the request and reply frames in `Shell.log`, so the wire pane can
// show the bytes that a `find()` actually produced, and an advanced lesson can
// stop using the façade and build the frame itself without changing engines.
//
// `find()` returns a cursor that issues real getMores rather than pre-draining the
// result, so the cursor lesson is this file telling the truth instead of hiding
// the mechanism.

import * as wire from './wire.js';

/// An error carrying what the engine actually said, so a lesson can show the
/// server's own code and codeName rather than a paraphrase of them.
function command_error(errmsg, code, codeName, reply) {
    const err = new Error(errmsg ?? `command failed: ${JSON.stringify(reply)}`);
    err.code = code;
    err.codeName = codeName;
    err.reply = reply;
    return err;
}

/// How many exchanges the wire pane can look back over. Bounded because a lesson
/// that loops holds every frame it sent until the next run.
const log_limit = 64;

export class Shell {
    constructor(engine, bson, { db_name = 'test' } = {}) {
        this.engine = engine;
        this.bson = bson;
        this.db_name = db_name;
        this.request_id = 1;
        /// The last `log_limit` exchanges, newest last. The wire pane reads this.
        this.log = [];
        // Built once rather than per access: `get db()` minted a fresh Proxy on
        // every property read, so `shell.db !== shell.db` and each `db.users` in a
        // snippet allocated another one.
        this.db = make_db(this);
    }

    /// Send a command document and return the reply body.
    ///
    /// The one place that touches the engine, so the one place a lesson has to
    /// trust. Errors the *engine* reported (`ok: 0`) are raised as exceptions so a
    /// lesson can show them, with the reply still attached for inspection.
    run(command, { flags = 0, raise = true } = {}) {
        const doc = { ...command };
        if (doc.$db === undefined) doc.$db = this.db_name;
        const request_id = this.request_id++;
        const request = wire.encode(this.bson, doc, { request_id, flags });
        const reply_frame = this.engine.dispatch(request);

        const entry = { command: doc, request, reply: reply_frame, reply_body: null };
        if (reply_frame.length > 0) {
            entry.reply_body = wire.decode(this.bson, reply_frame).body;
        }
        this.log.push(entry);
        if (this.log.length > log_limit) this.log.shift();

        if (reply_frame.length === 0) return null; // moreToCome: no reply, by design
        const body = entry.reply_body;
        if (!raise) return body;

        // A command that failed outright.
        if (body.ok !== 1 && body.ok !== true) {
            throw command_error(body.errmsg, body.code, body.codeName, body);
        }

        // A write that failed inside a reply that says `ok: 1`. A duplicate key
        // arrives this way -- `{n: 0, writeErrors: [...], ok: 1}` -- because the
        // command was understood and executed; it is the individual write that was
        // rejected. A driver raises here, so this does too, or `insertOne` would
        // report success for a document that is not in the collection.
        const write_errors = body.writeErrors;
        if (Array.isArray(write_errors) && write_errors.length > 0) {
            const first = write_errors[0];
            throw command_error(first.errmsg, first.code, first.codeName, body);
        }

        // `writeConcernError` is deliberately *not* raised, and that is the
        // interesting case rather than an omission. The reply carries `n: 1`: the
        // write happened and was made durable, and only the concern could not be
        // honoured. Turning it into an exception would tell a caller nothing was
        // written, which on a replica set is false -- the whole reason the engine
        // reports it beside the write rather than instead of it. Lessons read it
        // off the returned reply.
        return body;
    }

    collection(name) {
        return new Collection(this, name);
    }

    /// A logical session: an `lsid`, a transaction number, and the rules about
    /// which commands carry which.
    ///
    /// A driver owns these fields, which is why they are modelled here rather than
    /// left to each lesson: getting `startTransaction` on the first statement only,
    /// `autocommit: false` on all of them, and one `txnNumber` across the whole
    /// transaction right by hand is three mistakes waiting to happen, and none of
    /// them teaches anything about MongoDB.
    session() {
        return new Session(this);
    }
}

class Session {
    constructor(shell) {
        this.shell = shell;
        this.bson = shell.bson;
        this.db_name = shell.db_name;
        /// A session id is a document holding a UUID, and the engine only ever
        /// compares it, so any UUID will do as long as it is stable for the session.
        this.lsid = { id: new shell.bson.UUID().toBinary() };
        this.txn_number = 0;
        this.in_txn = false;
        /// Set between `startTransaction()` and the first statement, because
        /// `startTransaction: true` belongs on that statement and no other.
        this.pending_start = false;
        /// The last command document sent, so `repeat()` can send the *same*
        /// txnNumber again -- which is the only way to show a retry being absorbed.
        this.last = null;
        this.db = make_db(this);
    }

    /// Every command from a session carries the lsid. Whether it also carries a
    /// transaction number depends on what kind of statement it is.
    run(command, options) {
        const doc = { ...command };
        doc.lsid = this.lsid;
        if (this.in_txn) {
            doc.txnNumber = new this.bson.Long(this.txn_number);
            doc.autocommit = false;
            if (this.pending_start) {
                doc.startTransaction = true;
                this.pending_start = false;
            }
        } else {
            // Outside a transaction a new number per statement is what makes the
            // write retryable: the engine remembers the reply for that pair.
            doc.txnNumber = new this.bson.Long(++this.txn_number);
        }
        this.last = doc;
        return this.shell.run(doc, options);
    }

    collection(name) {
        return new Collection(this, name);
    }

    /// Send the previous command again, byte for byte, including its txnNumber.
    ///
    /// This is what a driver does after a network error it cannot attribute: it
    /// cannot know whether the write landed, so it repeats the statement and relies
    /// on the engine to recognise the pair. Sending it with a *new* number would be
    /// a second write, which is the failure this mechanism exists to prevent.
    repeat(options) {
        if (this.last === null) throw new Error('this session has sent nothing to repeat');
        return this.shell.run(this.last, options);
    }

    startTransaction() {
        if (this.in_txn) throw new Error('this session is already in a transaction');
        this.txn_number++;
        this.in_txn = true;
        this.pending_start = true;
        return this;
    }

    /// `commitTransaction` and `abortTransaction` are admin-database commands and
    /// carry the transaction's number without `startTransaction`.
    #finish(name, options) {
        if (!this.in_txn) throw new Error(`no transaction to ${name === 'commitTransaction' ? 'commit' : 'abort'}`);
        this.in_txn = false;
        this.pending_start = false;
        const doc = {
            [name]: 1,
            lsid: this.lsid,
            txnNumber: new this.bson.Long(this.txn_number),
            autocommit: false,
            $db: 'admin',
        };
        this.last = doc;
        return this.shell.run(doc, options);
    }

    commit(options) {
        return this.#finish('commitTransaction', options);
    }

    abort(options) {
        return this.#finish('abortTransaction', options);
    }
}

/// `db.users` and `db.collection('users')` both work, so a lesson can be written
/// the way the MongoDB docs write it. A Proxy because the collection names are
/// whatever the learner types.
function make_db(shell) {
    return new Proxy(
        {
            collection: (name) => shell.collection(name),
            runCommand: (command) => shell.run(command),
            get name() {
                return shell.db_name;
            },
        },
        {
            get(target, prop) {
                if (prop in target) return target[prop];
                if (typeof prop !== 'string') return undefined;
                return shell.collection(prop);
            },
        },
    );
}

class Cursor {
    constructor(shell, collection, first_reply, { tailable = false } = {}) {
        this.shell = shell;
        this.collection = collection;
        this.batch = first_reply.cursor.firstBatch;
        this.id = first_reply.cursor.id;
        this.ns = first_reply.cursor.ns;
        /// How many round trips it took, which is the point of the cursor lesson.
        this.batches = 1;
        /// A change stream never closes itself, so it is never "exhausted" and
        /// draining it is not a finite operation. Recorded so `toArray` can refuse
        /// rather than spin: without this the loop below never breaks, and the first
        /// lesson to call `.toArray()` on a stream hangs the worker with no error.
        this.tailable = tailable;
    }

    #exhausted() {
        const id = this.id;
        if (id === undefined || id === null) return true;
        if (typeof id === 'object') return id.high === 0 && id.low === 0;
        return Number(id) === 0;
    }

    /// One more batch, or null when the server closed the cursor.
    ///
    /// `batchSize` is worth passing and worth knowing about: the one given to `find`
    /// bounds the *first* batch only, and a `getMore` that names no size is answered
    /// with everything left. So draining a cursor in fixed-size pages means saying
    /// the size every time, not once -- which the cursor lesson now shows rather
    /// than quietly rounding off.
    next_batch(batchSize = null) {
        if (this.#exhausted()) return null;
        const request = { getMore: this.id, collection: this.collection };
        if (batchSize !== null) request.batchSize = batchSize;
        const reply = this.shell.run(request);
        this.id = reply.cursor.id;
        this.batch = reply.cursor.nextBatch;
        this.batches++;
        return this.batch;
    }

    /// Every remaining document, one real getMore at a time.
    toArray() {
        if (this.tailable) {
            throw new Error(
                'a change stream has no end, so toArray() would never return -- ' +
                'call next_batch() once per look instead',
            );
        }
        const out = [...this.batch];
        for (;;) {
            const more = this.next_batch();
            if (more === null) break;
            out.push(...more);
        }
        return out;
    }

    /// Tell the server to forget the cursor instead of waiting for the idle sweep.
    close() {
        if (this.#exhausted()) return;
        this.shell.run({ killCursors: this.collection, cursors: [this.id] });
        this.id = 0;
    }
}

class Collection {
    constructor(shell, name) {
        this.shell = shell;
        this.name = name;
    }

    // -- writes ---------------------------------------------------------------

    insertOne(document) {
        return this.shell.run({ insert: this.name, documents: [document] });
    }

    insertMany(documents) {
        return this.shell.run({ insert: this.name, documents });
    }

    updateOne(filter, update, options = {}) {
        return this.shell.run({
            update: this.name,
            updates: [{ q: filter, u: update, multi: false, ...options }],
        });
    }

    updateMany(filter, update, options = {}) {
        return this.shell.run({
            update: this.name,
            updates: [{ q: filter, u: update, multi: true, ...options }],
        });
    }

    deleteOne(filter) {
        return this.shell.run({ delete: this.name, deletes: [{ q: filter, limit: 1 }] });
    }

    deleteMany(filter) {
        return this.shell.run({ delete: this.name, deletes: [{ q: filter, limit: 0 }] });
    }

    findAndModify(spec) {
        return this.shell.run({ findAndModify: this.name, ...spec });
    }

    // -- reads ----------------------------------------------------------------

    /// A chainable builder, because `find().sort().limit()` is how this is written
    /// everywhere else. Nothing is sent until the cursor is asked for documents.
    find(filter = {}) {
        const shell = this.shell;
        const name = this.name;
        const spec = { find: name, filter };
        const builder = {
            /// The cursor, with the first batch already in hand.
            cursor() {
                return new Cursor(shell, name, shell.run(spec));
            },
            toArray() {
                return builder.cursor().toArray();
            },
            /// The first batch only -- what a single round trip returned.
            firstBatch() {
                return builder.cursor().batch;
            },
        };
        // Every modifier is the same three lines with a different key, so they are
        // generated rather than written out. Adding one to the command surface is
        // then a name in this list, not another copy of the method.
        for (const key of ['sort', 'limit', 'skip', 'projection', 'batchSize']) {
            builder[key] = (value) => {
                spec[key] = value;
                return builder;
            };
        }
        return builder;
    }

    findOne(filter = {}) {
        const batch = this.find(filter).limit(1).firstBatch();
        return batch[0] ?? null;
    }

    countDocuments(query = {}) {
        return this.shell.run({ count: this.name, query }).n;
    }

    distinct(key, query = {}) {
        return this.shell.run({ distinct: this.name, key, query }).values;
    }

    aggregate(pipeline, options = {}) {
        const reply = this.shell.run({
            aggregate: this.name,
            pipeline,
            cursor: options.batchSize ? { batchSize: options.batchSize } : {},
        });
        return new Cursor(this.shell, this.name, reply);
    }

    /// A change stream: `aggregate` with `$changeStream` as its first stage.
    ///
    /// The cursor it returns is the ordinary one, which is the point -- a change
    /// stream is not a separate protocol, it is a cursor that stays open and answers
    /// `getMore` with whatever has happened since. `next_batch()` on it returns the
    /// events, or an empty array when nothing has changed yet.
    watch(pipeline = [], options = {}) {
        const reply = this.shell.run({
            aggregate: this.name,
            pipeline: [{ $changeStream: options }, ...pipeline],
            cursor: {},
        });
        return new Cursor(this.shell, this.name, reply, { tailable: true });
    }

    // -- indexes and admin ----------------------------------------------------

    createIndex(keys, options = {}) {
        const name = options.name ?? Object.entries(keys).map(([k, v]) => `${k}_${v}`).join('_');
        return this.shell.run({
            createIndexes: this.name,
            indexes: [{ key: keys, name, ...options }],
        });
    }

    dropIndex(name) {
        return this.shell.run({ dropIndexes: this.name, index: name });
    }

    listIndexes() {
        return this.shell.run({ listIndexes: this.name }).cursor.firstBatch;
    }

    drop() {
        return this.shell.run({ drop: this.name });
    }
}
