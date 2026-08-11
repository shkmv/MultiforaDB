// The curriculum.
//
// Lessons are data: a title, some prose, a snippet to run, and optionally a check
// that says whether the snippet did what the lesson asked. Adding one means adding
// an entry here, not touching the runtime.
//
// Prose is a small markdown subset -- headings, paragraphs, lists, fenced code,
// `inline code`, **bold** -- rendered by md() in ui.js. A full parser would be a
// dependency, and the only thing a lesson needs is the shape of a page.
//
// `check(ctx)` receives { output, frames, files, stats, db } and returns true, or a
// string explaining what is still missing. It runs in the worker, next to the
// engine, so it can query the database rather than pattern-match the output.

export const TRACKS = [
    { id: 'basics', title: 'The basics', blurb: 'Documents in, documents out.' },
    { id: 'indexes', title: 'Indexes', blurb: 'What the planner can and cannot use.' },
    { id: 'storage', title: 'Storage internals', blurb: 'The WAL, the checkpoint, and a crash.' },
    { id: 'wire', title: 'Sessions and the wire', blurb: 'The bytes, and the envelope around them.' },
];

export const LESSONS = [
    // -- basics ---------------------------------------------------------------
    {
        id: 'hello',
        track: 'basics',
        title: 'Say hello',
        prose: `
## A database in your tab

This is not a simulation and not a hosted server. The whole of MultiforaDB — the
BSON codec, the query planner, the B+trees, the write-ahead log — is compiled to
WebAssembly and running in this page. Every command you send goes through the same
\`commands.dispatch\` that a \`mongosh\` connection would reach over TCP.

The first thing any MongoDB driver sends is \`hello\`. The reply is how a driver
learns what it is talking to: which wire versions are understood, how big a message
may be, whether this node will accept writes.

Run it and look at what this engine claims about itself.
`,
        code: `// The handshake every driver starts with.
const reply = shell.run({ hello: 1, $db: 'admin' });

print('wire versions:', reply.minWireVersion, '..', reply.maxWireVersion);
print('accepts writes:', reply.isWritablePrimary);
print('max message:', reply.maxMessageSizeBytes, 'bytes');
print('max document:', reply.maxBsonObjectSize, 'bytes');
print('read only:', reply.readOnly);
`,
        check: ({ frames }) =>
            frames.some((f) => f.command === 'hello') || 'send a hello command',
    },
    {
        id: 'insert-find',
        track: 'basics',
        title: 'Insert and find',
        prose: `
## Writing, then reading

\`insertMany\` becomes one \`insert\` command carrying a \`documents\` array;
\`find\` becomes a \`find\` command carrying a \`filter\`. The façade in this
playground is deliberately thin — \`db.users.insertOne(doc)\` is
\`{insert: "users", documents: [doc]}\` and nothing else. Open the **Wire** tab
after running to see the frames it produced.

A \`find\` reply does not contain documents directly. It contains a **cursor**:
\`{cursor: {id, ns, firstBatch}}\`. When the whole result fits in one batch the id
comes back as 0, meaning the server already closed it.
`,
        code: `db.users.insertMany([
  { _id: 1, name: 'ada',     born: 1815, field: 'computing' },
  { _id: 2, name: 'grace',   born: 1906, field: 'computing' },
  { _id: 3, name: 'edsger',  born: 1930, field: 'computing' },
  { _id: 4, name: 'barbara', born: 1936, field: 'engineering' },
]);

// The raw reply, cursor and all.
const reply = shell.run({ find: 'users', filter: { born: { $lt: 1920 } } });
print('cursor id:', reply.cursor.id, '(0 means already closed)');
print('namespace:', reply.cursor.ns);
print(reply.cursor.firstBatch);
`,
        check: ({ db }) =>
            db.users.countDocuments() === 4 || 'insert the four documents',
    },
    {
        id: 'query-operators',
        track: 'basics',
        title: 'Query operators',
        prose: `
## Filters are documents

A filter is a document describing the documents you want. \`{born: 1906}\` matches
by equality; \`{born: {$lt: 1920}}\` uses an operator. Operators compose, and
\`$and\` is implicit between the fields of a filter.

One behaviour worth knowing, because it surprises people and this engine matches
mongod on it deliberately: **a missing field equals null.** \`{note: null}\`
matches documents that have no \`note\` at all, as well as documents whose
\`note\` really is null.
`,
        code: `db.users.insertMany([
  { _id: 1, name: 'ada',     born: 1815, tags: ['analytical engine'] },
  { _id: 2, name: 'grace',   born: 1906, tags: ['compiler', 'cobol'] },
  { _id: 3, name: 'edsger',  born: 1930, tags: ['shortest path'], note: null },
]);

print('$lt      ', db.users.find({ born: { $lt: 1920 } }).toArray().map(d => d.name));
print('$in      ', db.users.find({ born: { $in: [1906, 1930] } }).toArray().map(d => d.name));
print('$ne      ', db.users.find({ born: { $ne: 1815 } }).toArray().map(d => d.name));

// A filter on an array field matches if *any* element matches.
print('array    ', db.users.find({ tags: 'cobol' }).toArray().map(d => d.name));

// A missing field is null to equality -- ada and grace have no note at all.
print('null     ', db.users.find({ note: null }).toArray().map(d => d.name));
`,
        check: ({ frames }) =>
            frames.filter((f) => f.command === 'find').length >= 4 ||
            'try several different filters',
    },
    {
        id: 'cursors',
        track: 'basics',
        title: 'Cursors and getMore',
        prose: `
## Results arrive in batches

A result set larger than one batch stays open on the server. The \`find\` reply
carries a non-zero cursor id, and you fetch the rest with \`getMore\` against that
id. \`killCursors\` discards one early.

Cursor ids here are **random**, not sequential. That is deliberate: the cursor store
mixes a random nonce into every id so that a stale \`getMore\` arriving after a slot
was recycled cannot read a different client's cursor. Run this twice — the ids
differ every time.
`,
        code: `db.users.insertMany(
  Array.from({ length: 7 }, (_, i) => ({ _id: i + 1, n: i + 1 }))
);

// batchSize forces the cursor to stay open.
const cursor = db.users.find({}).sort({ _id: 1 }).batchSize(3).cursor();
print('first batch:', cursor.batch.map(d => d.n));
print('cursor id:  ', String(cursor.id), '(non-zero: still open)');

let batch;
while ((batch = cursor.next_batch()) !== null) {
  print('next batch: ', batch.map(d => d.n));
}
print('round trips:', cursor.batches, '(1 find + getMores)');
`,
        check: ({ frames }) =>
            frames.some((f) => f.command === 'getMore') || 'drain a cursor with getMore',
    },
    {
        id: 'updates',
        track: 'basics',
        title: 'Update operators',
        prose: `
## Changing documents in place

An update names a filter and an update document. \`$set\` assigns, \`$inc\` adds,
\`$push\` appends to an array, \`$unset\` removes a field. Dotted paths reach into
subdocuments and \`$[]\` / \`$[identifier]\` reach into arrays.

The reply reports \`n\` (documents matched) and \`nModified\` (documents actually
changed) separately — an update that sets a field to the value it already had
matches but does not modify.
`,
        code: `db.users.insertMany([
  { _id: 1, name: 'ada', born: 1815, scores: [1, 2, 3], meta: { seen: 0 } },
  { _id: 2, name: 'grace', born: 1906, scores: [4], meta: { seen: 0 } },
]);

print('$set     ', db.users.updateOne({ name: 'ada' }, { $set: { note: 'Note G' } }));
print('$inc     ', db.users.updateMany({}, { $inc: { 'meta.seen': 1 } }));
print('$push    ', db.users.updateOne({ name: 'grace' }, { $push: { scores: 5 } }));

// Matched but not modified: the value is already what we are setting.
print('no-op    ', db.users.updateOne({ name: 'ada' }, { $set: { note: 'Note G' } }));

print(db.users.find({}).sort({ _id: 1 }).toArray());
`,
        check: ({ db }) =>
            db.users.findOne({ name: 'ada' })?.meta?.seen === 1 ||
            'use $inc on a dotted path',
    },
    {
        id: 'aggregate',
        track: 'basics',
        title: 'Aggregation',
        prose: `
## A pipeline of stages

\`aggregate\` runs documents through stages in order. \`$match\` filters,
\`$group\` accumulates, \`$sort\` orders, \`$unwind\` turns one document with an
array into one document per element.

Not everything is implemented: \`$lookup\` and \`$facet\` were explicitly left out
of the first cut. The closing page of this tutorial lists what is missing, measured
rather than guessed.
`,
        code: `db.sales.insertMany([
  { _id: 1, item: 'abacus',  region: 'north', qty: 10, tags: ['old', 'wood'] },
  { _id: 2, item: 'abacus',  region: 'south', qty:  5, tags: ['old'] },
  { _id: 3, item: 'slide',   region: 'north', qty:  2, tags: ['old', 'glass'] },
  { _id: 4, item: 'compass', region: 'south', qty:  7, tags: ['brass'] },
]);

print('by item:', db.sales.aggregate([
  { $group: { _id: '$item', total: { $sum: '$qty' }, n: { $sum: 1 } } },
  { $sort: { total: -1 } },
]).toArray());

print('tag counts:', db.sales.aggregate([
  { $unwind: '$tags' },
  { $group: { _id: '$tags', n: { $sum: 1 } } },
  { $sort: { _id: 1 } },
]).toArray());

print('north only:', db.sales.aggregate([
  { $match: { region: 'north' } },
  { $group: { _id: null, qty: { $sum: '$qty' }, avg: { $avg: '$qty' } } },
]).toArray());
`,
        check: ({ frames }) =>
            frames.filter((f) => f.command === 'aggregate').length >= 2 ||
            'run at least two pipelines',
    },

    // -- indexes --------------------------------------------------------------
    {
        id: 'indexes',
        track: 'indexes',
        title: 'Indexes and the invariant',
        prose: `
## An index proposes; the filter decides

\`createIndex\` builds a B+tree over one or more fields. The planner may then use it
to produce **candidate** documents instead of scanning the collection.

The invariant this engine holds absolutely is worth stating, because it is what
makes an index safe: **an index only ever narrows the set of documents to look at,
and the full filter is always re-applied to every candidate.** A wrong index can
make a query slow. It can never make it return a wrong answer.

\`listIndexes\` shows what exists. Every collection gets \`_id_\` for free.
`,
        code: `db.users.insertMany(
  Array.from({ length: 200 }, (_, i) => ({
    _id: i + 1,
    name: 'person' + i,
    born: 1800 + (i % 200),
    city: ['london', 'paris', 'tokyo'][i % 3],
  }))
);

print('before:', db.users.listIndexes().map(i => i.name));
db.users.createIndex({ born: 1 });
db.users.createIndex({ city: 1, born: -1 }, { name: 'city_born' });
print('after: ', db.users.listIndexes().map(i => i.name));

// Same answer whether or not an index is used -- that is the invariant.
print('indexed  ', db.users.find({ born: 1850 }).toArray().map(d => d._id));
print('compound ', db.users.find({ city: 'tokyo', born: { $gt: 1990 } }).toArray().length, 'docs');

// A partial index covers only the documents its filter matches.
db.users.createIndex({ name: 1 }, {
  name: 'name_recent',
  partialFilterExpression: { born: { $gte: 1900 } },
});
print('partial  ', db.users.listIndexes().find(i => i.name === 'name_recent'));
`,
        check: ({ db }) =>
            db.users.listIndexes().length >= 3 || 'create at least two indexes',
    },

    // -- storage --------------------------------------------------------------
    {
        id: 'wal',
        track: 'storage',
        title: 'One write, one log record',
        prose: `
## The log is the truth

Every write appends a record to a write-ahead log and is \`fsync\`ed before the
reply is sent. That single \`fsync\` is the durability boundary: once you have an
acknowledgement, the write has reached the log.

\`engine.stats()\` exposes the engine's own accounting — the log sequence number,
how many live bytes the document slabs hold, how many are dead. Watch \`seq\`
advance one step per write.

Note what happens to \`deadBytes\` when you update a document: the old version is
not overwritten in place, it becomes garbage to be reclaimed later.
`,
        code: `const seq = () => BSON.deserialize(engine.stats()).seq;

print('seq at start:', seq());
db.notes.insertOne({ _id: 1, text: 'first' });
print('after insert:', seq());
db.notes.insertOne({ _id: 2, text: 'second' });
print('after insert:', seq());

const before = BSON.deserialize(engine.stats());
db.notes.updateOne({ _id: 1 }, { $set: { text: 'first, revised' } });
const after = BSON.deserialize(engine.stats());

print('');
print('an update leaves the old version behind as garbage:');
print('  live bytes:', before.liveBytes, '->', after.liveBytes);
print('  dead bytes:', before.deadBytes, '->', after.deadBytes);
`,
        check: ({ stats }) => stats.seq > 0 || 'perform at least one write',
    },
    {
        id: 'checkpoint',
        track: 'storage',
        title: 'The checkpoint',
        prose: `
## Publishing an image

Replaying the whole log on every open would get slower forever. So the engine
periodically writes a **checkpoint**: a consistent image of the database in a second
file, plus a **watermark** naming the log sequence that image includes. Recovery
then becomes *image + replay(seq > watermark)*, and the log below the watermark can
be discarded.

The ordering inside a checkpoint is the entire crash-recovery argument, and it goes
one way only: **every page the watermark describes is made durable before the
watermark that describes them.** Reverse those two and a crash in between leaves a
watermark pointing at pages that were never written, with the log already truncated
below it — unrecoverable.

Watch the log shrink when the checkpoint lands.
`,
        code: `for (let i = 0; i < 50; i++) {
  db.notes.insertOne({ _id: i, text: 'note ' + i });
}

print('before the checkpoint:');
for (const f of engine.files()) print('  ' + f.path + '  ' + f.size + ' bytes');

engine.checkpoint();

print('');
print('after the checkpoint:');
for (const f of engine.files()) print('  ' + f.path + '  ' + f.size + ' bytes');
print('');
print('The log was truncated: everything in it is now described by the image,');
print('so replaying it would only redo work the checkpoint already captured.');
`,
        check: ({ files }) =>
            files.length === 2 || 'run a checkpoint so both files exist',
    },
    {
        id: 'crash',
        track: 'storage',
        title: 'Kill it and watch it recover',
        prose: `
## The lesson no hosted playground can offer

The **Crash** button abandons the engine the way a power loss would: no clean
shutdown, no flush, nothing given a chance to become durable. It calls
\`mfdb_kill\`, which drops the engine *without* running its destructor.

The files survive. The engine does not. On the next open there is only the
checkpoint image and whatever the log holds above the watermark — exactly the
situation \`publish\`'s step ordering exists to survive.

The property being demonstrated is the **prefix invariant**: every write that was
acknowledged before the crash is still there afterwards. Write some documents,
crash, and count them.

If the indicator at the top right says **persistent**, the files are in the Origin
Private File System and the stronger version of this works too: reload the page.
The worker is destroyed, the wasm module is thrown away and recompiled, and the
engine is opened from scratch over the two files that survived — which is a colder
start than the Crash button gives you, and the documents still come back.

> Run the snippet, press **Crash**, then run it again — the second run reports what
> survived. Then try reloading the page instead of crashing.
`,
        code: `// If this is the run *after* a crash, report what came back.
const found = db.survivors.countDocuments();
if (found > 0) {
  print('recovered', found, 'documents after the crash');
  print('the log replayed from the checkpoint watermark forward');
  print(db.survivors.find({}).sort({ _id: 1 }).toArray().slice(0, 3));
} else {
  // First run: write documents and acknowledge them, then checkpoint half way.
  for (let i = 1; i <= 20; i++) {
    db.survivors.insertOne({ _id: i, acked: true });
    if (i === 10) engine.checkpoint(); // half below the watermark, half above
  }
  print('wrote and acknowledged 20 documents');
  print('10 are below the checkpoint watermark, 10 above it in the log');
  print('');
  print('now press Crash, then Run again.');
}
`,
        check: ({ db }) =>
            db.survivors.countDocuments() > 0 ||
            'write some documents, then crash and re-run',
    },

    // -- wire -----------------------------------------------------------------
    {
        id: 'raw-wire',
        track: 'wire',
        title: 'Build the frame yourself',
        prose: `
## Below the façade

Everything so far went through \`shell\`, which built command documents for you.
Nothing requires that. A wire message is a 16-byte header, a 4-byte flag word, a
one-byte section kind, and a BSON document — and \`engine.dispatch\` takes those
bytes directly.

This is not a demonstration detour. The retryable-writes corpus in this repository
is driven over raw frames for exactly this reason: a driver owns \`lsid\` and
\`txnNumber\` itself and will not send the same pair twice on request, so the only
way to express a retry is to write the bytes yourself.
`,
        code: `// A frame, by hand.
const command = { find: 'users', filter: {}, $db: 'test' };
const frame = wire.encode(BSON, command, { request_id: 42 });

print('request frame, ' + frame.length + ' bytes:');
print(wire.hexdump(frame));

const reply = engine.dispatch(frame);
const decoded = wire.decode(BSON, reply);
print('');
print('reply header:', decoded.header);
print('responseTo matches our requestID:', decoded.header.response_to === 42);
print('');
print('reply frame, ' + reply.length + ' bytes:');
print(wire.hexdump(reply));
`,
        // Not `frames`: this lesson goes around `shell` on purpose, so the shell's
        // own log is empty and would report failure for a snippet that worked.
        check: ({ raw_dispatches }) =>
            raw_dispatches > 0 || 'build a frame and pass it to engine.dispatch',
    },
    {
        id: 'concerns',
        track: 'wire',
        title: 'Write concern, reported beside the write',
        prose: `
## ok: 1, and a problem

Ask a single node for \`{w: 2}\` and it cannot honour it — there is no second
data-bearing node. What it does about that is measured against real mongod rather
than assumed, and the answer is not what you might expect: **the write happens**,
the reply says \`ok: 1\` and \`n: 1\`, and a \`writeConcernError\` is reported
*beside* the result.

Refusing up front would be a different and false promise. It would tell the client
nothing was written, and on a replica set that is simply not true — the write is
durable locally, it just has not been observed by enough nodes.

This is why the façade in this playground raises on \`writeErrors\` but not on
\`writeConcernError\`. One means your write did not happen; the other means it did.
`,
        code: `// A duplicate key: the command was fine, the write was not.
//
// { raise: false } because the façade normally throws on writeErrors, the way a
// driver does. Here we want to look at the reply instead of catching it.
db.users.insertOne({ _id: 1, name: 'ada' });
const dup = shell.run({ insert: 'users', documents: [{ _id: 1 }] }, { raise: false });
print('duplicate key ->  ok:', dup.ok, ' n:', dup.n, '  <- the write did NOT happen');
print('  ', dup.writeErrors[0].errmsg);

print('');

// An unmeetable concern: the write happened anyway.
const wc = shell.run({
  insert: 'users',
  documents: [{ _id: 2, name: 'grace' }],
  writeConcern: { w: 2 },
});
print('w: 2 ->           ok:', wc.ok, ' n:', wc.n, '  <- the write DID happen');
print('  ', wc.writeConcernError.codeName + ':', wc.writeConcernError.errmsg);
print('');
print('documents now in the collection:', db.users.countDocuments());
`,
        check: ({ frames }) =>
            frames.some((f) => f.command === 'insert') || 'send an insert',
    },
    {
        id: 'not-implemented',
        track: 'wire',
        title: 'What is not implemented',
        prose: `
## The honest part

This engine is measured against the official \`mongodb/specifications\` test
suites, pinned to a commit, with the scorecard committed to the repository. That is
the yardstick, and it is the reason this page can be specific about gaps instead of
vague about coverage.

**Not implemented yet:**

- **Transactions.** \`commitTransaction\` and \`abortTransaction\` exist and answer
  the errors a standalone mongod answers, rather than pretending to be unknown
  commands. The state machine behind them is the milestone in progress.
- **Change streams.** No change feed, no resume tokens.
- **Authentication.** No SCRAM, no user management.
- **Collation.** Simple binary comparison only.
- **OP_COMPRESSED.** No snappy or zstd negotiation.
- **Replication.** The server can *advertise* a replica set name — which is what
  turns retryable writes on in a driver — but nothing replicates.

**Known costs, measured rather than hidden:** documents are not compressed in the
data file, so this engine uses considerably more disk than mongod for the same
data; and space reclamation is by whole-collection rebuild, so a churn-heavy
workload settles at some multiple of its live size.

Run the snippet to see the engine refuse something honestly.
`,
        code: `// A transaction command that answers a real error rather than "unknown command".
// An lsid is { id: <UUID binary> } -- the driver would build this for you.
try {
  shell.run({
    commitTransaction: 1,
    lsid: { id: new BSON.UUID() },
    txnNumber: 1,
    autocommit: false,
    $db: 'admin',
  });
} catch (err) {
  print('commitTransaction ->', err.codeName ?? err.code, '-', err.message);
}

// An unknown command really is unknown.
try {
  shell.run({ makeItFaster: 1 });
} catch (err) {
  print('makeItFaster      ->', err.codeName ?? err.code, '-', err.message);
}

print('');
print('buildInfo says:', shell.run({ buildInfo: 1, $db: 'admin' }).version);
`,
        check: () => true,
    },
];

export function lessons_for(track) {
    return LESSONS.filter((l) => l.track === track);
}
