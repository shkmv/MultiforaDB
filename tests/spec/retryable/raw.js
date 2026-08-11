// A raw OP_MSG client, shared by this corpus's recorder and its runner.
//
// The four recorded corpora all drive the official driver through
// `tests/spec/run.js`. This one cannot, and the reason is not a limitation of
// that runner: the driver *replaces* `lsid` with its own implicit session and
// owns `txnNumber` itself, so it will not send the same key twice on request.
// A retry is precisely the same key arriving twice, which makes the driver the
// one thing that cannot express it.
//
// Upstream's answer is `configureFailPoint` -- make the driver produce a real
// retry by losing a real acknowledgement -- which is why 31 of the 35 upstream
// retryable-write files need one. Sending the duplicate by hand needs no
// failpoint and no server support; it needs a socket.
const net = require('net');
const crypto = require('crypto');
const path = require('path');
const DRIVER = path.join(__dirname, '..', '..', 'e2e', 'node_modules', 'mongodb');
const { BSON, Binary, Long } = require(DRIVER);

const OP_MSG = 2013;
/// 16-byte header + 4-byte flagBits, then a kind-0 section.
const HEADER = 20;

function frame(request_id, doc) {
    const body = Buffer.concat([Buffer.from([0]), BSON.serialize(doc)]);
    const head = Buffer.alloc(HEADER);
    head.writeInt32LE(HEADER + body.length, 0);
    head.writeInt32LE(request_id, 4);
    head.writeInt32LE(0, 8);
    head.writeInt32LE(OP_MSG, 12);
    head.writeUInt32LE(0, 16);
    return Buffer.concat([head, body]);
}

class Raw {
    constructor(port) {
        this.port = port;
        this.request_id = 1;
    }

    async connect() {
        this.sock = net.connect(this.port, '127.0.0.1');
        this.sock.setNoDelay(true);
        this.pending = [];
        this.buf = Buffer.alloc(0);
        // One error listener for the socket's life, not one per command: the
        // per-command form leaks a listener per call and Node starts warning
        // about it at ten, which would bury a real warning under a fake one.
        this.failed = null;
        this.sock.on('error', (e) => {
            this.failed = e;
            const waiting = this.pending;
            this.pending = [];
            for (const p of waiting) p.reject(e);
        });
        this.sock.on('data', (d) => {
            this.buf = Buffer.concat([this.buf, d]);
            // A reply is length-prefixed; the body starts after the header and
            // the one-byte section kind.
            while (this.buf.length >= 4 && this.buf.length >= this.buf.readInt32LE(0)) {
                const len = this.buf.readInt32LE(0);
                const msg = this.buf.subarray(0, len);
                this.buf = this.buf.subarray(len);
                const p = this.pending.shift();
                if (p) p.resolve(BSON.deserialize(msg.subarray(HEADER + 1)));
            }
        });
        await new Promise((res, rej) => {
            this.sock.once('connect', res);
            this.sock.once('error', rej);
        });
        this.sock.removeAllListeners('error');
        await this.cmd({ hello: 1, $db: 'admin' });
        return this;
    }

    cmd(doc) {
        if (this.failed) return Promise.reject(this.failed);
        return new Promise((resolve, reject) => {
            this.pending.push({ resolve, reject });
            this.sock.write(frame(++this.request_id, doc));
        });
    }

    close() {
        this.sock.end();
    }
}

/// One nonce per process, mixed into every session id.
///
/// Not decoration. A server remembers a session's highest transaction number
/// for thirty minutes, so a fixed session id makes the second run of this
/// corpus disagree with the first: `txnNumber: 1` is a fresh write the first
/// time and TransactionTooOld the second. Recording was not reproducible until
/// this existed, and the runner has the same problem against this server.
///
/// Nothing a reply carries depends on the value -- see `strip`, which drops
/// the one message that quoted it.
const NONCE = crypto.randomBytes(8);

/// A session id derived from a small integer, so a source can name a session
/// without writing sixteen bytes.
function lsid(n) {
    const b = Buffer.alloc(16);
    b.writeUInt32BE(n >>> 0, 0);
    NONCE.copy(b, 4);
    b.writeUInt32BE(0xdeadbeef, 12);
    b[6] = (b[6] & 0x0f) | 0x40; // version 4
    b[8] = (b[8] & 0x3f) | 0x80; // variant 1
    return { id: new Binary(b, 4) };
}

/// Fields a replica set puts on every reply and a standalone never will.
/// Dropped from both sides rather than expected on one: they are what the
/// deployment is, not what a retry did, and keeping them would make every case
/// red for a reason this corpus is not about.
const DEPLOYMENT_FIELDS = ['$clusterTime', 'operationTime', 'electionId', 'opTime'];

/// The code, not the message -- the rule the other four recorders already
/// follow, and here it is load-bearing rather than tidy: TransactionTooOld
/// quotes the session's UUID, which `NONCE` deliberately varies per run.
/// Applied inside `writeErrors` too, so one rule covers both places an error
/// can appear.
function strip(reply) {
    const out = {};
    for (const [k, v] of Object.entries(reply)) {
        if (DEPLOYMENT_FIELDS.includes(k)) continue;
        if (k === 'errmsg') continue;
        if (k === 'writeErrors') {
            out[k] = v.map((e) => {
                const { errmsg, ...rest } = e;
                return rest;
            });
            continue;
        }
        out[k] = v;
    }
    return out;
}

/// An ObjectId a server generated, and the cursor id of a batch that fits:
/// neither is decided by the input, and the first is the point of one case.
function normalize(value) {
    if (value instanceof Binary) return { $binary: value.buffer.toString('hex'), $subtype: value.sub_type };
    if (value instanceof Long) return Number(value.toString());
    if (value && value._bsontype === 'ObjectId') return { $objectId: true };
    if (Array.isArray(value)) return value.map(normalize);
    if (value && typeof value === 'object' && value.constructor === Object) {
        const out = {};
        for (const [k, v] of Object.entries(value)) out[k] = normalize(v);
        return out;
    }
    return value;
}

const materialize = (op) => {
    const cmd = { ...op.command };
    if (op.session !== undefined) cmd.lsid = lsid(op.session);
    if (op.txnNumber !== undefined) cmd.txnNumber = Long.fromNumber(op.txnNumber);
    return cmd;
};

module.exports = { Raw, lsid, strip, normalize, materialize, Long };
