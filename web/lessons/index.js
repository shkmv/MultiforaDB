// The curriculum.
//
// Lessons are data. Adding one means adding an entry here, not touching the runtime.
//
//   id, track, title   where it lives
//   goal               one line: what you can do after this, in the second person
//   prose              a small markdown subset, rendered by md() in ui.js
//   code               the starter. It must RUN and teach something before the
//                      learner edits it -- a starter that errors on first Run
//                      teaches only that the page is broken
//   task               the one thing the learner adds. This is the lesson
//   hint               offered after a failed attempt, before the solution
//   solution           the finished snippet, revealable. Revealing it marks the
//                      lesson solved-with-help rather than passed, because a
//                      progress bar that cannot tell the difference is a lie
//   check(ctx)         true, or a string naming what is still missing
//
// `check` receives { output, frames, files, stats, raw_dispatches, db, shell } and
// runs in the worker, next to the engine, so it can query the database rather than
// pattern-match printed text. Prefer that: an outcome check ("are the documents
// actually there") survives a learner who solves the task a different way, and a
// check on the input does not.
//
// One dataset runs through the whole curriculum -- weather `readings` from three
// stations -- so that no lesson spends its first paragraph introducing new data.
// Every snippet here is checked by `node web/tools/lessons-test.js`, which runs each
// one against the real engine through the same sandbox the tab uses.

export const TRACKS = [
    {
        id: 'query',
        title: 'Query and write',
        blurb: 'Documents in, documents out, and the cursor in between.',
    },
    {
        id: 'aggregate',
        title: 'Aggregation',
        blurb: 'Stages, accumulators, and expressions.',
    },
    {
        id: 'indexes',
        title: 'Indexes',
        blurb: 'What narrows a scan, and what an index promises.',
    },
    {
        id: 'storage',
        title: 'Storage internals',
        blurb: 'The log, the checkpoint, and a power cut.',
    },
    {
        id: 'sessions',
        title: 'Sessions and transactions',
        blurb: 'Retries that do not double-write, and MVCC.',
    },
    {
        id: 'streams',
        title: 'Change streams',
        blurb: 'A cursor that stays open and reports what happened.',
    },
    {
        id: 'limits',
        title: 'Edges',
        blurb: 'What this engine refuses, and why refusing is the answer.',
    },
];

/// The dataset every track shares. Kept here rather than repeated in each lesson so
/// that a change to the shape is one edit, and so lessons can say "the usual
/// readings" and be understood.
const SEED = `db.readings.insertMany([
  { _id: 1, station: 'north', celsius: -4,  at: new Date('2026-01-14'), flags: ['frost'] },
  { _id: 2, station: 'north', celsius: 2,   at: new Date('2026-02-02'), flags: [] },
  { _id: 3, station: 'ridge', celsius: -11, at: new Date('2026-01-27'), flags: ['frost', 'wind'] },
  { _id: 4, station: 'ridge', celsius: -2,  at: new Date('2026-03-08'), flags: ['wind'] },
  { _id: 5, station: 'delta', celsius: 7,   at: new Date('2026-03-19'), flags: [] },
  { _id: 6, station: 'delta', celsius: 11,  at: new Date('2026-04-01'), flags: ['thaw'] },
]);`;

export const LESSONS = [
    // ==== query =============================================================
    {
        id: 'hello',
        track: 'query',
        title: 'The handshake',
        goal: 'Ask the engine what it is, and read the answer a driver reads.',
        prose: `
## A database in your tab

This is not a simulation and not a hosted server. The whole of MultiforaDB — the
BSON codec, the query planner, the B+trees, the write-ahead log, MVCC — is compiled
to WebAssembly and running in this page. Every command you send goes through the
same \`commands.dispatch\` a \`mongosh\` connection reaches over TCP.

The first thing any driver sends is \`hello\`. The reply is how it learns what it is
talking to: which wire versions are understood, how large a message may be, and
whether this node accepts writes.

Look at \`setName\` in the output. This playground advertises itself as a replica
set member, which is the server's own default — and it is not decoration. A node
that advertises no set refuses transactions, retryable writes and change streams,
because on a standalone those have no meaning. Three later tracks depend on it.
`,
        code: `const hello = shell.run({ hello: 1, $db: 'admin' });

print('set name:      ', hello.setName);
print('accepts writes:', hello.isWritablePrimary);
print('wire versions: ', hello.minWireVersion, '..', hello.maxWireVersion);
print('max document:  ', hello.maxBsonObjectSize, 'bytes');
print('session idle:  ', hello.logicalSessionTimeoutMinutes, 'minutes');
`,
        task: 'Send `buildInfo` as well, and print its `multiforadbVersion`.',
        hint:
            'buildInfo is an admin command, like hello: ' +
            "`shell.run({ buildInfo: 1, $db: 'admin' })`. The reply has both a MongoDB " +
            '`version` and a `multiforadbVersion` — they are different questions.',
        solution: `const hello = shell.run({ hello: 1, $db: 'admin' });

print('set name:      ', hello.setName);
print('accepts writes:', hello.isWritablePrimary);
print('wire versions: ', hello.minWireVersion, '..', hello.maxWireVersion);
print('max document:  ', hello.maxBsonObjectSize, 'bytes');
print('session idle:  ', hello.logicalSessionTimeoutMinutes, 'minutes');

const build = shell.run({ buildInfo: 1, $db: 'admin' });
print('');
print('engine version:', build.multiforadbVersion);
print('reports itself as MongoDB', build.version, '-- drivers gate features on that');
`,
        check: ({ frames }) =>
            frames.some((f) => f.command === 'buildInfo') ||
            'send a buildInfo command as well as hello',
    },
    {
        id: 'insert-find',
        track: 'query',
        title: 'Insert, then find',
        goal: 'Write documents and read them back, and see the cursor a find returns.',
        prose: `
## Commands, not methods

\`insertMany\` is one \`insert\` command carrying a \`documents\` array. \`find\` is
a \`find\` command carrying a \`filter\`. The façade in this playground is
deliberately thin — \`db.readings.insertOne(doc)\` is
\`{insert: "readings", documents: [doc]}\` and nothing else. Open the **Wire** tab
after running to see the bytes it produced.

A \`find\` reply does not contain documents directly. It contains a **cursor**:
\`{cursor: {id, ns, firstBatch}}\`. When the whole result fits in one batch the id
comes back as 0, meaning the engine has already closed it.
`,
        code: `${SEED}

// The raw reply, cursor and all.
const reply = shell.run({ find: 'readings', filter: { celsius: { $lt: 0 } } });

print('cursor id:', reply.cursor.id, '(0 means already closed)');
print('namespace:', reply.cursor.ns);
print('below freezing:', reply.cursor.firstBatch.map(d => d.station));
`,
        task:
            'Add a seventh reading for a fourth station, `summit`, at any temperature, ' +
            'then print how many readings the collection holds.',
        hint:
            '`db.readings.insertOne({ _id: 7, station: "summit", celsius: 0, ' +
            'at: new Date() })`, then `db.readings.countDocuments()`.',
        solution: `${SEED}

db.readings.insertOne({
  _id: 7, station: 'summit', celsius: -18, at: new Date('2026-02-11'), flags: ['frost'],
});

print('total readings:', db.readings.countDocuments());
print('stations:', db.readings.distinct('station'));
`,
        check: ({ db }) =>
            db.readings.findOne({ station: 'summit' })
                ? true
                : 'add a reading whose station is "summit"',
    },
    {
        id: 'filters',
        track: 'query',
        title: 'Filters are documents',
        goal: 'Select documents with operators, including the one that surprises people.',
        prose: `
## Describing what you want

A filter is a document describing the documents you want. \`{celsius: 2}\` matches
by equality; \`{celsius: {$lt: 0}}\` uses an operator. Operators compose, and
\`$and\` is implicit between the fields of a filter.

Two behaviours worth knowing, because both surprise people and this engine matches
mongod on them deliberately:

- **A filter on an array matches if _any_ element matches.** \`{flags: 'wind'}\`
  finds documents whose \`flags\` array contains \`'wind'\`, without any special
  syntax.
- **A missing field equals null.** \`{note: null}\` matches documents that have no
  \`note\` at all, as well as documents whose \`note\` really is null. So does
  \`{note: {$exists: false}}\` — but only for the first group.
`,
        code: `${SEED}

const names = (filter) => db.readings.find(filter).toArray().map(d => d._id);

print('$lt      ', names({ celsius: { $lt: 0 } }));
print('$in      ', names({ station: { $in: ['ridge', 'delta'] } }));
print('$ne      ', names({ station: { $ne: 'north' } }));
print('array    ', names({ flags: 'wind' }));
print('$size 0  ', names({ flags: { $size: 0 } }));
print('and      ', names({ station: 'ridge', celsius: { $lt: -5 } }));

// Every reading is missing a "note", so null matches all six.
print('null     ', names({ note: null }).length, 'of', db.readings.countDocuments());
`,
        task:
            'Delete every reading taken before February 2026, then print how many are ' +
            'left. Use a comparison on `at`.',
        hint:
            'Dates compare like any other value: ' +
            "`db.readings.deleteMany({ at: { $lt: new Date('2026-02-01') } })`. Two " +
            'readings are from January.',
        solution: `${SEED}

print('before:', db.readings.countDocuments());

const gone = db.readings.deleteMany({ at: { $lt: new Date('2026-02-01') } });
print('deleted:', gone.n);

print('after: ', db.readings.countDocuments());
print('remaining ids:', db.readings.find({}).sort({ _id: 1 }).toArray().map(d => d._id));
`,
        check: ({ db }) => {
            const left = db.readings.countDocuments();
            if (left === 4) return true;
            return left === 6
                ? 'nothing was deleted yet — two readings are from January 2026'
                : `expected 4 readings left, found ${left}`;
        },
    },
    {
        id: 'cursors',
        track: 'query',
        title: 'Cursors and getMore',
        goal: 'Page through a result set the way a driver does, one round trip at a time.',
        prose: `
## Results arrive in batches

A result set larger than one batch stays open on the server. The \`find\` reply
carries a non-zero cursor id, and you fetch the rest with \`getMore\` against that
id. \`killCursors\` discards one early, rather than waiting for the idle sweep.

Cursor ids here are **random**, not sequential, and that is deliberate: the cursor
store mixes a random nonce into every id so a stale \`getMore\` arriving after a
slot was recycled cannot read a different client's cursor. Run this twice — the ids
differ every time.

The subtlety in the output below is worth more than the mechanism: \`batchSize\` on
\`find\` bounds **the first batch only.** A \`getMore\` that names no size of its own
is answered with everything that is left, so nine documents come back in two round
trips however small the first batch was.
`,
        code: `db.ticks.insertMany(
  Array.from({ length: 9 }, (_, i) => ({ _id: i + 1, n: i + 1 }))
);

// batchSize keeps the cursor open past the first reply.
const cursor = db.ticks.find({}).sort({ _id: 1 }).batchSize(4).cursor();

print('first batch:', cursor.batch.map(d => d.n));
print('cursor id:  ', String(cursor.id), '(non-zero: still open)');

let batch;
while ((batch = cursor.next_batch()) !== null) {
  print('next batch: ', batch.map(d => d.n));
}
print('round trips:', cursor.batches, '-- the getMore took the whole remainder');
`,
        task:
            'Drain the same nine documents in fixed pages of two. `next_batch()` takes a ' +
            'batch size — pass it, and report how many round trips it costs.',
        hint:
            '`cursor.next_batch(2)` names the size for that getMore. Start with ' +
            '`.batchSize(2)` on the find as well, and nine documents take five round ' +
            'trips instead of two.',
        solution: `db.ticks.insertMany(
  Array.from({ length: 9 }, (_, i) => ({ _id: i + 1, n: i + 1 }))
);

const cursor = db.ticks.find({}).sort({ _id: 1 }).batchSize(2).cursor();
print('first batch:', cursor.batch.map(d => d.n));

let batch;
// The size has to be named on every getMore, not once on the find.
while ((batch = cursor.next_batch(2)) !== null) {
  print('next batch: ', batch.map(d => d.n));
}

print('round trips:', cursor.batches, 'for 9 documents in pages of 2');
print('');
print('Two of those trips are the find and the final empty-ish one. Paging costs');
print('round trips, which is why a driver picks a batch size rather than a page.');
`,
        check: ({ frames }) => {
            const more = frames.filter((f) => f.command === 'getMore').length;
            if (more >= 4) return true;
            return more === 0
                ? 'drain a cursor with getMore'
                : `${more} getMores — batches of 2 over 9 documents needs more trips than that`;
        },
    },
    {
        id: 'updates',
        track: 'query',
        title: 'Update operators',
        goal: 'Change documents in place, and read what an update reply actually reports.',
        prose: `
## Matched is not modified

An update names a filter and an update document. \`$set\` assigns, \`$inc\` adds,
\`$push\` appends to an array, \`$unset\` removes a field. Dotted paths reach into
subdocuments, and \`$[]\` / \`$[identifier]\` reach into array elements.

The reply reports \`n\` and \`nModified\` **separately**, and the difference is the
useful part: an update that sets a field to the value it already holds matches the
document but changes nothing. If you are counting writes, count \`nModified\`.
`,
        code: `${SEED}

print('$set   ', db.readings.updateOne({ _id: 1 }, { $set: { note: 'recalibrated' } }));
print('$inc   ', db.readings.updateMany({ station: 'north' }, { $inc: { celsius: 1 } }));
print('$push  ', db.readings.updateOne({ _id: 2 }, { $push: { flags: 'checked' } }));
print('$unset ', db.readings.updateOne({ _id: 1 }, { $unset: { note: '' } }));

// Matched, but nothing to change: the value is already what we are setting.
print('no-op  ', db.readings.updateOne({ _id: 5 }, { $set: { station: 'delta' } }));

print('');
print(db.readings.find({ station: 'north' }).sort({ _id: 1 }).toArray());
`,
        task:
            'Use `upsert` to record a reading for a station that does not exist yet. ' +
            'What does the reply carry that a plain update does not?',
        hint:
            'Pass it as an option: ' +
            "`db.readings.updateOne({ station: 'summit' }, { $set: { celsius: -18 } }, " +
            '{ upsert: true })`. The reply gains an `upserted` array naming the `_id` ' +
            'the engine generated.',
        solution: `${SEED}

const up = db.readings.updateOne(
  { station: 'summit' },
  { $set: { celsius: -18, at: new Date('2026-02-11') } },
  { upsert: true },
);

print('upsert reply:', up);
print('');
print('n:', up.n, ' nModified:', up.nModified, ' upserted:', up.upserted);
print('an upsert that inserted reports nModified 0 -- it did not modify anything,');
print('it created something. The new _id is in the upserted array.');
print('');
print(db.readings.findOne({ station: 'summit' }));
`,
        check: ({ db }) =>
            db.readings.findOne({ station: 'summit' })
                ? true
                : 'upsert a reading for a station that is not in the seed data',
    },

    // ==== aggregate =========================================================
    {
        id: 'pipeline',
        track: 'aggregate',
        title: 'A pipeline of stages',
        goal: 'Group and summarise documents instead of fetching them.',
        prose: `
## Stages, in order

\`aggregate\` runs documents through stages one after another. \`$match\` filters,
\`$group\` accumulates, \`$sort\` orders, \`$project\` reshapes, \`$count\` counts.
Each stage receives what the one before it produced, so putting \`$match\` first is
not a style preference — it is the difference between grouping six documents and
grouping six hundred thousand.

\`$group\` takes an \`_id\` — the key to group by, with \`$\` marking a field
reference — and any number of accumulators: \`$sum\`, \`$avg\`, \`$min\`, \`$max\`,
\`$push\`, \`$addToSet\`, \`$first\`, \`$last\`.
`,
        code: `${SEED}

print('per station:', db.readings.aggregate([
  { $group: { _id: '$station', n: { $sum: 1 }, coldest: { $min: '$celsius' } } },
  { $sort: { _id: 1 } },
]).toArray());

print('');
print('one summary row:', db.readings.aggregate([
  { $group: { _id: null, readings: { $sum: 1 }, mean: { $avg: '$celsius' } } },
]).toArray());
`,
        task:
            'Report the **average** temperature per station, sorted coldest first, and ' +
            'print the coldest station name on its own line.',
        hint:
            'Use `{ $avg: "$celsius" }` as an accumulator and `{ $sort: { mean: 1 } }` ' +
            'after the group. The first row of the result is the coldest station; ' +
            "`rows[0]._id` is its name.",
        solution: `${SEED}

const rows = db.readings.aggregate([
  { $group: { _id: '$station', mean: { $avg: '$celsius' } } },
  { $sort: { mean: 1 } },
]).toArray();

print(rows);
print('');
print('coldest station:', rows[0]._id, 'at', rows[0].mean, 'degrees mean');
`,
        check: ({ output }) =>
            /ridge/.test(output.join(' ')) && /-6\.5|-6,5/.test(output.join(' '))
                ? true
                : 'group by station with $avg and sort ascending — ridge averages -6.5',
    },
    {
        id: 'unwind-buckets',
        track: 'aggregate',
        title: 'Arrays and buckets',
        goal: 'Flatten arrays and put documents into ranges.',
        prose: `
## One document per element

\`$unwind\` turns one document holding an array into one document per element, which
is what makes an array countable: without it, \`$group\` sees the whole array as a
single value.

\`$sortByCount\` is the frequency table you were about to write by hand — it is
exactly \`$group\` by a key with \`{$sum: 1}\` followed by \`$sort\` descending.
\`$bucket\` puts documents into ranges you name; \`$bucketAuto\` chooses the
boundaries for you.

\`$bucketAuto\`'s sizing rule is documented nowhere and the obvious guess is wrong,
so it is worth stating: the target size is \`round(n / buckets)\` computed **once**,
every bucket takes that many, the last takes the remainder — and a bucket may not
split equal values, so it keeps taking while the next value ties the last one.
Empty buckets are dropped, which is why asking for four can return three.
`,
        code: `${SEED}

print('flag frequency:', db.readings.aggregate([
  { $unwind: '$flags' },
  { $sortByCount: '$flags' },
]).toArray());

print('');
print('named ranges:', db.readings.aggregate([
  { $bucket: {
      groupBy: '$celsius',
      boundaries: [-20, -5, 0, 20],
      default: 'other',
  } },
]).toArray());

print('');
print('chosen for you:', db.readings.aggregate([
  { $bucketAuto: { groupBy: '$celsius', buckets: 3 } },
]).toArray());
`,
        task:
            'Count how many readings carry **no** flags at all. `$unwind` drops those ' +
            'documents entirely — so this one needs a different approach.',
        hint:
            'That is the point of the task: `$unwind` on an empty array removes the ' +
            'document, so it cannot count them. Use `$match` with `{ flags: { $size: 0 } }` ' +
            'and `$count`, or group on `{ $size: "$flags" }`.',
        solution: `${SEED}

// $unwind cannot answer this: an empty array produces no output documents at all,
// so the readings with no flags vanish before any counting happens.
print('unflagged:', db.readings.aggregate([
  { $match: { flags: { $size: 0 } } },
  { $count: 'unflagged' },
]).toArray());

print('');
print('by flag count:', db.readings.aggregate([
  { $group: { _id: { $size: '$flags' }, n: { $sum: 1 } } },
  { $sort: { _id: 1 } },
]).toArray());
`,
        // On the printed output rather than the database, because an aggregation
        // leaves nothing behind to inspect. Keyed to a word the starter does not
        // contain, so "there is a 2 somewhere on screen" cannot pass for an answer.
        check: ({ output }) => {
            const text = output.join(' ');
            if (!/unflagged/i.test(text)) {
                return 'label the count "unflagged" so this can tell it apart from the other numbers';
            }
            return /unflagged\D+2\b/i.test(text) || /"unflagged":\s*2/.test(text)
                ? true
                : 'two readings have an empty flags array — count those two';
        },
    },
    {
        id: 'expressions',
        track: 'aggregate',
        title: 'Expressions',
        goal: 'Compute values, not just select them.',
        prose: `
## $expr, and the operator surface

An expression computes. \`$cond\` chooses, \`$add\`/\`$subtract\`/\`$multiply\`
arithmetic, \`$concat\` joins strings, \`$month\`/\`$year\`/\`$dayOfYear\` take
dates apart, \`$size\` measures arrays.

\`$expr\` lets an expression into a **filter**, which is how one field is compared
to another: \`{$expr: {$gt: ['$celsius', '$target']}}\` cannot be written as an
ordinary filter, because a filter compares a field to a constant.

Measured rather than claimed: this engine implements **117 of mongod's 154
expression operators and 24 of its 39 stages**, each family checked against a real
mongod 8.3.7. The gaps are named in the Edges track rather than discovered by
you at an awkward moment.
`,
        code: `${SEED}

print('computed fields:', db.readings.aggregate([
  { $project: {
      _id: 0,
      station: 1,
      month: { $month: '$at' },
      fahrenheit: { $add: [{ $multiply: ['$celsius', 1.8] }, 32] },
      verdict: { $cond: [{ $lt: ['$celsius', 0] }, 'freezing', 'above'] },
  } },
  { $sort: { month: 1 } },
]).toArray());

print('');
print('by month:', db.readings.aggregate([
  { $group: { _id: { $month: '$at' }, n: { $sum: 1 } } },
  { $sort: { _id: 1 } },
]).toArray());
`,
        task:
            'Give every reading a `target` of -3, then use `$expr` to find the ones that ' +
            'came in **below their own target** — a comparison an ordinary filter cannot make.',
        hint:
            'Set the field first — `db.readings.updateMany({}, { $set: { target: -3 } })` ' +
            '— then filter with `{ $expr: { $lt: ["$celsius", "$target"] } }`. Two ' +
            'readings qualify: -4 and -11.',
        solution: `${SEED}

db.readings.updateMany({}, { $set: { target: -3 } });

// A filter compares a field to a constant. Comparing two fields of the same
// document needs an expression, and $expr is the door.
const under = db.readings.find({
  $expr: { $lt: ['$celsius', '$target'] },
}).toArray();

print('below their own target:', under.map(d => ({ id: d._id, c: d.celsius })));
print('count:', under.length);
`,
        check: ({ db }) => {
            const n = db.readings.countDocuments({ $expr: { $lt: ['$celsius', '$target'] } });
            return n === 2 ? true : 'set a target of -3 on every reading, then filter with $expr';
        },
    },

    // ==== indexes ===========================================================
    {
        id: 'index-invariant',
        track: 'indexes',
        title: 'What an index promises',
        goal: 'Build indexes, and know exactly what they can and cannot change.',
        prose: `
## An index proposes; the filter decides

\`createIndex\` builds a B+tree over one or more fields. The planner may then use it
to produce **candidate** documents instead of scanning the collection.

The invariant this engine holds absolutely is worth stating, because it is what
makes an index safe to add: **an index only ever narrows the set of documents to
look at, and the full filter is always re-applied to every candidate.** A wrong
index can make a query slow. It can never make it return a wrong answer.

\`listIndexes\` shows what exists, and every collection gets \`_id_\` for free.

There is no \`explain\` in this engine yet, so you cannot ask which plan ran — a gap
named in the Edges track. What you *can* watch is the storage: an index is a real
B+tree and building one costs pages, which the tape at the bottom of the page shows.
`,
        code: `db.readings.insertMany(
  Array.from({ length: 300 }, (_, i) => ({
    _id: i + 1,
    station: ['north', 'ridge', 'delta'][i % 3],
    celsius: -20 + (i % 40),
    at: new Date(2026, i % 12, 1 + (i % 27)),
  }))
);

print('before:', db.readings.listIndexes().map(i => i.name));

db.readings.createIndex({ celsius: 1 });
db.readings.createIndex({ station: 1, at: -1 }, { name: 'station_recent' });

print('after: ', db.readings.listIndexes().map(i => i.name));

// The same answer either way -- that is the invariant, not a coincidence.
print('');
print('indexed lookup:', db.readings.countDocuments({ celsius: 0 }));
print('compound      :', db.readings.countDocuments({ station: 'ridge', at: { $gt: new Date('2026-06-01') } }));
`,
        task:
            'Add a **partial** index that covers only the readings below freezing, then ' +
            'confirm it appears in `listIndexes` with its filter.',
        hint:
            'Pass `partialFilterExpression`: ' +
            "`db.readings.createIndex({ station: 1 }, { name: 'cold_only', " +
            'partialFilterExpression: { celsius: { $lt: 0 } } })`. A partial index is ' +
            'smaller because it indexes fewer documents.',
        solution: `db.readings.insertMany(
  Array.from({ length: 300 }, (_, i) => ({
    _id: i + 1,
    station: ['north', 'ridge', 'delta'][i % 3],
    celsius: -20 + (i % 40),
    at: new Date(2026, i % 12, 1 + (i % 27)),
  }))
);

db.readings.createIndex({ celsius: 1 });
db.readings.createIndex({ station: 1, at: -1 }, { name: 'station_recent' });

db.readings.createIndex({ station: 1 }, {
  name: 'cold_only',
  partialFilterExpression: { celsius: { $lt: 0 } },
});

for (const index of db.readings.listIndexes()) {
  print(index.name.padEnd(16), JSON.stringify(index.key),
        index.partialFilterExpression ? ' partial: ' + JSON.stringify(index.partialFilterExpression) : '');
}
`,
        check: ({ db }) =>
            db.readings.listIndexes().some((i) => i.partialFilterExpression)
                ? true
                : 'create an index with a partialFilterExpression',
    },
    {
        id: 'unique-ttl',
        track: 'indexes',
        title: 'Unique, and expiring',
        goal: 'Enforce a constraint with an index, and let the engine delete old data.',
        prose: `
## Two indexes that change behaviour

Most indexes only affect speed. These two change what the database *does*.

A **unique** index rejects a second document with the same key, and the rejection
arrives the way every write error does: the command answers \`ok: 1\`, and the
individual write is reported in \`writeErrors\` with code **11000**. The command was
understood; it was the write that was refused. The façade here raises on
\`writeErrors\` exactly as a driver does, so you will see it as an exception.

A **TTL** index deletes documents once a date field is older than
\`expireAfterSeconds\`. On a real server a background thread sweeps on a timer. A
wasm module has no threads, so this page runs the sweep for it — before each Run,
which is why a document you expire becomes visible as gone on the *next* run.
`,
        code: `db.stations.createIndex({ code: 1 }, { name: 'code_unique', unique: true });
db.stations.insertOne({ _id: 1, code: 'NRT', name: 'north' });

print('first insert: ok');

// The same code again. The command succeeds; the write does not.
try {
  db.stations.insertOne({ _id: 2, code: 'NRT', name: 'north copy' });
  print('second insert: accepted -- that would be a bug');
} catch (err) {
  print('second insert:', err.code, err.codeName ?? '', '-', err.message);
}

print('');
print('stations stored:', db.stations.countDocuments());
`,
        task:
            'Create a TTL index on `db.scratch.at` with `expireAfterSeconds: 0`, insert a ' +
            'document dated in the past, then run the snippet a second time and see it gone.',
        hint:
            "`db.scratch.createIndex({ at: 1 }, { expireAfterSeconds: 0 })`, then insert " +
            "`{ at: new Date('2020-01-01') }`. The sweep runs before each Run, so the " +
            'first Run stores it and the second Run finds it swept.',
        solution: `db.stations.createIndex({ code: 1 }, { name: 'code_unique', unique: true });
db.stations.insertOne({ _id: 1, code: 'NRT', name: 'north' });

try {
  db.stations.insertOne({ _id: 2, code: 'NRT' });
} catch (err) {
  print('duplicate refused:', err.code, '-', err.message);
}

// A TTL index with expireAfterSeconds: 0 expires a document the moment its date
// is in the past.
db.scratch.createIndex({ at: 1 }, { name: 'at_ttl', expireAfterSeconds: 0 });

const left = db.scratch.countDocuments();
if (left > 0) {
  print('');
  print('scratch still holds', left, 'documents -- the sweep has not run yet');
} else {
  print('');
  print('scratch is empty: the TTL sweep took everything dated in the past');
}

db.scratch.insertOne({ at: new Date('2020-01-01'), note: 'stale on arrival' });
print('inserted one stale document; Run again and the sweep will have taken it');
`,
        check: ({ db }) =>
            db.scratch.listIndexes().some((i) => i.expireAfterSeconds !== undefined)
                ? true
                : 'create a TTL index on db.scratch with expireAfterSeconds',
    },

    // ==== storage ===========================================================
    {
        id: 'wal',
        track: 'storage',
        title: 'One write, one log record',
        goal: 'Watch the log advance, and see where an overwritten document goes.',
        prose: `
## The log is the truth

Every write appends a record to a write-ahead log and is \`fsync\`ed before the
reply is sent. That single \`fsync\` is the durability boundary: once you hold an
acknowledgement, the write has reached the log.

\`engine.stats()\` exposes the engine's own accounting — the log sequence number,
how many live bytes the document slabs hold, how many are dead. Watch \`seq\`
advance one step per write, and watch the **tape** at the bottom of the page grow.

The part worth pausing on: an update does not overwrite a document in place. The old
version becomes garbage, to be reclaimed later, which is why \`deadBytes\` grows
when you change something rather than staying flat.
`,
        code: `const stats = () => BSON.deserialize(engine.stats());

print('seq at start:', stats().seq);

db.log_demo.insertOne({ _id: 1, text: 'first' });
print('after insert:', stats().seq);

db.log_demo.insertOne({ _id: 2, text: 'second' });
print('after insert:', stats().seq);

const before = stats();
db.log_demo.updateOne({ _id: 1 }, { $set: { text: 'first, revised' } });
const after = stats();

print('');
print('an update leaves the old version behind:');
print('  live bytes:', before.liveBytes, '->', after.liveBytes);
print('  dead bytes:', before.deadBytes, '->', after.deadBytes);
`,
        task:
            'Make `deadBytes` grow past 1,000 by rewriting the same document many times, ' +
            'and print the final figure.',
        hint:
            'Each `$set` on the same document leaves another dead version behind. Loop ' +
            '`db.log_demo.updateOne({ _id: 1 }, { $set: { text: "v" + i } })` a few dozen ' +
            'times and print `stats().deadBytes`.',
        solution: `const stats = () => BSON.deserialize(engine.stats());

db.log_demo.insertOne({ _id: 1, text: 'v0' });

for (let i = 1; i <= 60; i++) {
  db.log_demo.updateOne({ _id: 1 }, { $set: { text: 'version number ' + i } });
}

const s = stats();
print('one document, 60 rewrites');
print('  seq:       ', s.seq);
print('  live bytes:', s.liveBytes);
print('  dead bytes:', s.deadBytes);
print('');
print('Sixty versions were written and fifty-nine of them are garbage. Space is');
print('reclaimed by rebuilding the collection, so a churn-heavy workload settles');
print('at some multiple of its live size rather than at exactly its live size.');
`,
        check: ({ stats }) =>
            stats.deadBytes > 1000
                ? true
                : `deadBytes is ${stats.deadBytes} — rewrite the same document more times`,
    },
    {
        id: 'checkpoint',
        track: 'storage',
        title: 'The checkpoint',
        goal: 'Publish an image, and understand the one ordering that must never reverse.',
        prose: `
## Replay is not free

Replaying the whole log on every open would get slower forever. So the engine
periodically writes a **checkpoint**: a consistent image of the database in a second
file, plus a **watermark** naming the log sequence that image includes. Recovery
becomes *image + replay(seq > watermark)*, and the log below the watermark can be
discarded.

The ordering inside a checkpoint is the entire crash-recovery argument, and it runs
one way only: **every page the watermark describes is made durable before the
watermark that describes them.** Reverse those two and a crash in between leaves a
watermark pointing at pages that were never written, with the log already truncated
below it — unrecoverable, and silently so.

Watch the tape: the amber region is what the log still holds above the watermark.
A checkpoint moves it into the teal region and lets the log be truncated.
`,
        code: `for (let i = 0; i < 60; i++) {
  db.notes.insertOne({ _id: i, text: 'note number ' + i });
}

print('before the checkpoint:');
for (const f of engine.files()) print('  ' + f.path + '  ' + f.size + ' bytes');

engine.checkpoint();

print('');
print('after the checkpoint:');
for (const f of engine.files()) print('  ' + f.path + '  ' + f.size + ' bytes');
`,
        task:
            'Write more documents *after* the checkpoint, then print the log size a third ' +
            'time. What is in the log now, and what would a crash have to replay?',
        hint:
            'Insert another batch after `engine.checkpoint()` and read the log size again. ' +
            'It truncates to a 16-byte header at the checkpoint and grows from there — ' +
            'and everything in it is what replay would have to redo.',
        solution: `const log = () => engine.files().find(f => !f.path.endsWith('.data')).size;
const seq = () => BSON.deserialize(engine.stats()).seq;

for (let i = 0; i < 60; i++) db.notes.insertOne({ _id: i, text: 'note ' + i });
print('after 60 writes:  log', log(), 'bytes   seq', seq());

engine.checkpoint();
print('after checkpoint: log', log(), 'bytes   seq', seq(), '<- truncated to a header');

for (let i = 100; i < 140; i++) db.notes.insertOne({ _id: i, text: 'later ' + i });
print('after 40 more:    log', log(), 'bytes   seq', seq());

print('');
print('The log is empty of records the moment a checkpoint publishes an image, and');
print('fills again with everything written since. That tail is exactly what a crash');
print('has to replay -- the amber region on the tape below.');
print('');
print('The image file does not appear here because its *size* is not the interesting');
print('number: it is pre-allocated at 16 MiB and stays there. What changes inside it');
print('is the watermark, and how much of it is live rather than dead.');
`,
        check: ({ files, stats }) => {
            if (files.length !== 2) return 'run a checkpoint so both the log and the image exist';
            const log = files.find((f) => !f.path.endsWith('.data'));
            // A checkpoint truncates the log to a 16-byte header, measured. So a log
            // above that size is the proof that writes followed the checkpoint.
            if (!log || log.size <= 16) {
                return 'write more documents after the checkpoint, so the log holds a tail again';
            }
            return stats.seq > 70
                ? true
                : `seq is ${stats.seq} — write another batch after the checkpoint`;
        },
    },
    {
        id: 'crash',
        track: 'storage',
        title: 'Kill it, and watch it recover',
        goal: 'Lose the engine mid-flight and confirm every acknowledged write came back.',
        prose: `
## The lesson no hosted playground can offer

The **Crash** button abandons the engine the way a power cut would: no clean
shutdown, no flush, nothing given the chance to become durable. It calls
\`mfdb_kill\`, which drops the engine *without* running its destructor.

The files survive. The engine does not. On the next open there is only the
checkpoint image and whatever the log holds above the watermark — precisely the
situation the ordering in the previous lesson exists to survive.

The property being demonstrated is the **prefix invariant**: every write that was
acknowledged before the crash is still there afterwards.

If the indicator in the masthead reads **persistent**, the files live in the Origin
Private File System and the stronger version works too: **reload the page.** The
worker is destroyed, the module is recompiled, and the engine opens from scratch over
the two files that survived — a colder start than the Crash button gives. Your place
in the tutorial is remembered, so a reload will not lose it.

> Run the snippet, press **Crash**, then Run again — the second run reports what
> survived.
`,
        code: `const found = db.survivors.countDocuments();

if (found > 0) {
  print('recovered', found, 'documents');
  print('everything acknowledged before the crash came back:');
  print('  the image held the writes below the watermark,');
  print('  the log replayed the ones above it.');
  print('');
  print(db.survivors.find({}).sort({ _id: 1 }).toArray().slice(0, 3));
} else {
  for (let i = 1; i <= 20; i++) {
    db.survivors.insertOne({ _id: i, acked: true });
    if (i === 10) engine.checkpoint(); // ten below the watermark, ten above
  }
  print('wrote and acknowledged 20 documents');
  print('10 are below the checkpoint watermark, 10 above it in the log');
  print('');
  print('now press Crash, then Run again.');
}
`,
        task:
            'Confirm the count after the crash is exactly 20 — not 10. If only the ' +
            'checkpointed half came back, the log was not replayed.',
        hint:
            'Press **Crash**, then **Run**. The count must be 20: ten from the image and ' +
            'ten replayed from the log above the watermark. Then try a page reload ' +
            'instead of the Crash button.',
        solution: `// Run this, press Crash, then Run again.
const found = db.survivors.countDocuments();

if (found === 0) {
  for (let i = 1; i <= 20; i++) {
    db.survivors.insertOne({ _id: i, acked: true });
    if (i === 10) engine.checkpoint();
  }
  print('20 acknowledged, 10 of them below the watermark. Press Crash, then Run.');
} else {
  print('survivors:', found);
  print(found === 20
    ? 'all 20 came back: the image AND the log above the watermark'
    : 'only ' + found + ' came back -- that would break the prefix invariant');
}
`,
        check: ({ db }) => {
            const n = db.survivors.countDocuments();
            if (n === 0) return 'write the documents, then press Crash and Run again';
            if (n === 20) return true;
            return `${n} documents — expected 20 to survive`;
        },
    },

    // ==== sessions ==========================================================
    {
        id: 'retryable',
        track: 'sessions',
        title: 'A retry that does not double-write',
        goal: 'Send the same write twice on purpose and have it happen once.',
        prose: `
## The problem retries create

A driver sends an insert and the connection drops before the reply arrives. The
write may have landed or may not. Retrying risks a second insert; not retrying risks
losing the write. Neither is acceptable.

The fix is that the *statement* is identified, not just the connection: a session id
(\`lsid\`) plus a \`txnNumber\`. The engine remembers the reply for that pair, so a
repeat of the same statement returns the original reply instead of writing again.

This is why the pair must be **the same** on a retry. Sending the same document with
a *new* txnNumber is not a retry, it is a second write — and the engine has no way
to tell that was not what you meant.

\`shell.session()\` models what a driver owns here. \`session.repeat()\` re-sends
the previous command byte for byte, including its number, which is the only way to
show the mechanism working.
`,
        code: `const session = shell.session();

const first = session.db.orders.insertOne({ _id: 1, item: 'barometer' });
print('first send: n =', first.n);

// The same statement again -- same lsid, same txnNumber.
const again = session.repeat();
print('repeat:     n =', again.n);

print('');
print('documents in the collection:', db.orders.countDocuments());
print('');
print('The reply came back twice. The write happened once.');
`,
        task:
            'Now show the other case: insert the *same document* through the session ' +
            'again as a **new** statement, and watch it be refused. Why is that refusal ' +
            'the right answer?',
        hint:
            'A fresh `session.db.orders.insertOne({ _id: 1, ... })` takes a new ' +
            'txnNumber, so the engine treats it as a different statement — and then ' +
            '`_id: 1` already exists, so it is a duplicate key (11000). Wrap it in ' +
            'try/catch to print the error.',
        solution: `const session = shell.session();

const first = session.db.orders.insertOne({ _id: 1, item: 'barometer' });
print('first send:  n =', first.n);

const again = session.repeat();
print('repeat:      n =', again.n, '(the remembered reply, not a second write)');

// A NEW statement carrying the same document is not a retry.
try {
  session.db.orders.insertOne({ _id: 1, item: 'barometer' });
  print('new statement: accepted -- that would be a lost-update bug');
} catch (err) {
  print('new statement:', err.code, '-', err.message);
}

print('');
print('documents:', db.orders.countDocuments(), '-- exactly one');
print('');
print('The engine cannot guess intent. A repeated statement is a retry; a new');
print('statement is a new write, and _id already existed, so it was refused.');
`,
        check: ({ db, output }) => {
            const n = db.orders.countDocuments({ _id: 1 });
            if (n !== 1) return `orders holds ${n} documents with _id 1 — expected exactly 1`;
            // The retry being absorbed is the starter's job. The task is the contrast:
            // a NEW statement carrying the same document, refused as a duplicate.
            return /11000|duplicate/i.test(output.join(' '))
                ? true
                : 'now send the same document as a new statement, and print the error it gets';
        },
    },
    {
        id: 'transactions',
        track: 'sessions',
        title: 'Transactions over MVCC',
        goal: 'Make several writes land together, or not at all.',
        prose: `
## Nothing is visible until it commits

A transaction groups statements: \`startTransaction\` on the first,
\`autocommit: false\` on all of them, one \`txnNumber\` across the whole thing, then
\`commitTransaction\` or \`abortTransaction\`.

The isolation is **optimistic MVCC**. A snapshot is taken when the transaction
opens, writes are buffered until commit, and nothing a transaction writes is visible
outside it until it commits. Watch that in the output: the count from outside stays
at its old value while the transaction holds two inserts.

An abort is not a rollback of applied work. The writes were never published, so
there is nothing to undo — which is why aborting is cheap here.
`,
        code: `db.ledger.insertOne({ _id: 'opening', amount: 100 });

const session = shell.session();
session.startTransaction();

session.db.ledger.insertOne({ _id: 'a', amount: -10 });
session.db.ledger.insertOne({ _id: 'b', amount: -20 });

// From outside the transaction, none of it has happened.
print('inside the transaction, from outside:', db.ledger.countDocuments());

session.commit();
print('after commit:                        ', db.ledger.countDocuments());
`,
        task:
            'Open a second transaction, write to it, then **abort** it — and confirm the ' +
            'collection is unchanged.',
        hint:
            'Call `session.startTransaction()` again (the session is reusable), insert ' +
            'something, then `session.abort()` instead of `session.commit()`. Count ' +
            'before and after to show nothing changed.',
        solution: `db.ledger.insertOne({ _id: 'opening', amount: 100 });

const session = shell.session();

session.startTransaction();
session.db.ledger.insertOne({ _id: 'a', amount: -10 });
session.db.ledger.insertOne({ _id: 'b', amount: -20 });
print('mid-transaction, seen from outside:', db.ledger.countDocuments());
session.commit();
print('after commit:                      ', db.ledger.countDocuments());

// A second transaction on the same session, thrown away.
const before = db.ledger.countDocuments();
session.startTransaction();
session.db.ledger.insertOne({ _id: 'c', amount: -50 });
session.abort();
const after = db.ledger.countDocuments();

print('');
print('before the aborted transaction:', before);
print('after it:                     ', after);
print("_id 'c' present:", db.ledger.findOne({ _id: 'c' }) !== null);
print('');
print('Nothing to roll back: the writes were buffered and never published.');
`,
        check: ({ db, frames }) => {
            if (db.ledger.findOne({ _id: 'c' })) {
                return 'the aborted transaction left _id "c" behind — it should not exist';
            }
            const committed = db.ledger.countDocuments();
            if (committed !== 3) {
                return `ledger holds ${committed} documents — expected the 3 committed ones`;
            }
            // An absent document proves nothing on its own: it is also absent if no
            // second transaction was ever opened. The abort has to have happened.
            return frames.some((f) => f.command === 'abortTransaction')
                ? true
                : 'open a second transaction, write to it, and abort it';
        },
    },
    {
        id: 'conflict',
        track: 'sessions',
        title: 'Two writers, one document',
        goal: 'Collide two transactions and read the two different errors that follow.',
        prose: `
## Optimistic means somebody loses

Two transactions write the same document. Only one can win, and the engine says so
**at the write**, not at the commit: the second writer is refused with
\`WriteConflict\` the moment it touches a document another open transaction has
written.

Then comes the part that catches people. A transaction refused that way is
**aborted**, so its later \`commitTransaction\` does not fail with the conflict — it
fails with \`NoSuchTransaction\`, because by then there is no transaction to commit.
Two errors, one cause, and the second one is the confusing one if you have not seen
it before.

This engine is stricter than mongod in one place, deliberately: the read-write half
is judged at the commit. PLAN §6 records it rather than hiding it.
`,
        code: `db.accounts.insertOne({ _id: 1, balance: 100 });

const a = shell.session();
const b = shell.session();

a.startTransaction();
b.startTransaction();

a.db.accounts.updateOne({ _id: 1 }, { $inc: { balance: -10 } });
print('A wrote to the document');

try {
  b.db.accounts.updateOne({ _id: 1 }, { $inc: { balance: -50 } });
  print('B wrote too -- that would mean no conflict detection');
} catch (err) {
  print('B refused:', err.codeName ?? err.code, '-', err.message);
}

a.commit();
print('A committed. Balance now:', db.accounts.findOne({ _id: 1 }).balance);
`,
        task:
            "Try to commit B after it was refused, and print the error. It is not " +
            '`WriteConflict` — find out what it is.',
        hint:
            'Wrap `b.commit()` in try/catch. Because the conflicting write already ' +
            'aborted B, the commit reports `NoSuchTransaction` — there is nothing left ' +
            'to commit.',
        solution: `db.accounts.insertOne({ _id: 1, balance: 100 });

const a = shell.session();
const b = shell.session();

a.startTransaction();
b.startTransaction();

a.db.accounts.updateOne({ _id: 1 }, { $inc: { balance: -10 } });

try {
  b.db.accounts.updateOne({ _id: 1 }, { $inc: { balance: -50 } });
} catch (err) {
  print('B at the write: ', err.codeName ?? err.code);
}

a.commit();

try {
  b.commit();
} catch (err) {
  print('B at the commit:', err.codeName ?? err.code, '-', err.message);
}

print('');
print('balance:', db.accounts.findOne({ _id: 1 }).balance, '-- only A applied');
print('');
print('Two errors, one cause. The conflict aborted B, so by the time B tried to');
print('commit there was no transaction under that number any more.');
`,
        check: ({ db, output }) => {
            const balance = db.accounts.findOne({ _id: 1 })?.balance;
            if (balance !== 90) return `balance is ${balance} — expected 90, with only A applied`;
            return /NoSuchTransaction/i.test(output.join(' '))
                ? true
                : "commit B as well, and print the error — it is not WriteConflict";
        },
    },

    // ==== streams ===========================================================
    {
        id: 'change-streams',
        track: 'streams',
        title: 'A cursor that reports what happened',
        goal: 'Watch a collection and read the events, with the token that resumes them.',
        prose: `
## Not a second protocol

A change stream is \`aggregate\` with \`$changeStream\` as its first stage. What
comes back is an ordinary cursor — it simply stays open, and each \`getMore\`
answers with whatever has happened since the last one. Every event carries an
\`_id\`, which is the **resume token**: hand it back as \`resumeAfter\` and the
stream continues from that point instead of from now.

Because the cursor never closes itself, it is never "exhausted". Draining it with
\`toArray()\` would never return, so the façade here refuses that outright and gives
you \`next_batch()\` — one look per call.

The events live in a bounded in-memory feed. A token the feed cannot place — from
another server, or from before a restart — is answered
\`ChangeStreamHistoryLost\` (286) rather than silently restarting the stream from
now, which would hand you a stream missing exactly what you were resuming for.
`,
        code: `const stream = db.events.watch();
print('watching. cursor id:', String(stream.id));

db.events.insertOne({ _id: 1, kind: 'reading' });
db.events.updateOne({ _id: 1 }, { $set: { kind: 'calibration' } });
db.events.deleteOne({ _id: 1 });

const batch = stream.next_batch();
print('');
print('events seen:', batch.length);
for (const event of batch) {
  print(' ', event.operationType.padEnd(8), 'on', event.documentKey?._id ?? '?');
}
`,
        task:
            'Take the resume token of the **first** event, open a second stream with ' +
            '`resumeAfter` set to it, and print what that stream replays. Look in ' +
            '`.batch`, not in `next_batch()` — and the difference is the lesson.',
        hint:
            '`batch[0]._id` is the token, and `db.events.watch([], { resumeAfter: token })` ' +
            'is the stream. The replayed events are already in the reply that opened it, ' +
            'so they are in `resumed.batch`; a `getMore` after that returns nothing, ' +
            'because nothing has happened since.',
        solution: `const stream = db.events.watch();

db.events.insertOne({ _id: 1, kind: 'reading' });
db.events.updateOne({ _id: 1 }, { $set: { kind: 'calibration' } });
db.events.deleteOne({ _id: 1 });

const batch = stream.next_batch();
print('first pass:', batch.map(e => e.operationType));

const token = batch[0]._id;
print('token of event 1:', token._data);

// A second stream, starting just after that first event.
const resumed = db.events.watch([], { resumeAfter: token });

print('');
print('resumed stream replays:', resumed.batch.map(e => e.operationType));
print('a getMore after that:  ', resumed.next_batch().map(e => e.operationType));

print('');
print('The replay arrives in the reply that OPENED the stream -- firstBatch -- not');
print('in a getMore. getMore is for what happens next, and nothing has happened');
print('since, so it is empty. The insert is absent because the token names it:');
print('resumeAfter means everything after this one.');
`,
        check: ({ frames, output }) => {
            if (frames.filter((f) => f.command === 'aggregate').length < 2) {
                return 'open a second stream with resumeAfter set to the first event’s token';
            }
            // The replayed pair, on the line that says it is the resumed one. Checking
            // only for "update" would pass on the starter's own output.
            const shown = output.find(
                (line) => /resum/i.test(line) && /update/.test(line) && /delete/.test(line),
            );
            return shown
                ? true
                : 'print what the resumed stream replayed — it is the update and the delete, from .batch';
        },
    },

    // ==== limits ============================================================
    {
        id: 'raw-wire',
        track: 'limits',
        title: 'Build the frame yourself',
        goal: 'Go under the façade and speak the wire protocol directly.',
        prose: `
## Below the façade

Everything so far went through \`shell\`, which built command documents for you.
Nothing requires that. A wire message is a 16-byte header, a 4-byte flag word, a
one-byte section kind, and a BSON document — and \`engine.dispatch\` takes those
bytes.

This is not a detour. The retryable-writes corpus in this repository is driven over
raw frames for exactly this reason: a driver owns \`lsid\` and \`txnNumber\` and will
not send the same pair twice on request, so the only way to express a retry in a
test is to write the bytes yourself.

The **Wire** tab colours each region of the frame. That colouring is the one place
in this project where the palette is teaching rather than styling.
`,
        code: `const command = { find: 'readings', filter: {}, $db: 'test' };
const frame = wire.encode(BSON, command, { request_id: 42 });

print('request, ' + frame.length + ' bytes:');
print(wire.hexdump(frame));

const reply = engine.dispatch(frame);
const decoded = wire.decode(BSON, reply);

print('');
print('reply header:', decoded.header);
print('responseTo matches our requestID:', decoded.header.response_to === 42);
`,
        task:
            'Change the `request_id` to something else and confirm the reply’s ' +
            '`responseTo` follows it. That field is how a driver matches replies to ' +
            'requests on a connection carrying many at once.',
        hint:
            'Pass a different number as `{ request_id: 7 }` and check ' +
            '`decoded.header.response_to === 7`. Try two frames with different ids in ' +
            'one run.',
        solution: `for (const id of [7, 1234]) {
  const frame = wire.encode(BSON, { find: 'readings', filter: {}, $db: 'test' },
                            { request_id: id });
  const decoded = wire.decode(BSON, engine.dispatch(frame));
  print('sent requestID', String(id).padEnd(5),
        '-> responseTo', decoded.header.response_to,
        decoded.header.response_to === id ? 'match' : 'MISMATCH');
}

print('');
print('One connection can carry many requests at once, so a reply is useless');
print('without saying which request it answers. That is the whole job of the field.');
`,
        check: ({ raw_dispatches }) =>
            raw_dispatches >= 2
                ? true
                : 'dispatch at least two frames with different request ids',
    },
    {
        id: 'refusals',
        track: 'limits',
        title: 'What this engine refuses',
        goal: 'See the gaps stated as errors, not discovered as wrong answers.',
        prose: `
## A refusal is an answer

The rule this engine holds to is that **an unimplemented construct is refused, never
answered with an empty result.** A query that silently returns nothing because a
stage was ignored is worse than an error: it looks like data.

So the gaps are reachable, and they say what they are. What is genuinely missing
today, measured rather than guessed:

- **\`explain\`** — no query plan is reportable, so you cannot ask which index ran.
- **\`$graphLookup\`, \`$setWindowFields\`, \`$redact\`, \`$documents\`,
  \`$densify\`/\`$fill\`, \`$geoNear\`** — 24 of mongod's 39 stages are implemented;
  these are among the ones that are not.
- **Collation beyond \`simple\`** — \`{locale: "simple"}\` is accepted because it is
  the byte comparison this engine already performs. Every other locale is refused
  rather than accepted and ignored, which is what it used to do.
- **Text, hashed and geospatial indexes.**
- **snappy and zstd compression** — zlib is negotiated; the other two are refused in
  \`hello\` rather than half-supported.
- **Authorization** — authentication works, but roles are refused rather than stored
  unenforced. A read-only user that could write would be a worse answer than no user.

Nothing above returns an empty result. Run it and watch each one name itself.
`,
        code: `const refused = (label, command) => {
  try {
    shell.run(command);
    print(label.padEnd(22), 'accepted');
  } catch (err) {
    print(label.padEnd(22), (err.codeName ?? err.code) + ': ' + err.message.slice(0, 58));
  }
};

refused('explain', { explain: { find: 'readings', filter: {} }, verbosity: 'queryPlanner' });
refused('$graphLookup', {
  aggregate: 'readings', cursor: {},
  pipeline: [{ $graphLookup: { from: 'readings', startWith: '$station',
              connectFromField: 'station', connectToField: 'station', as: 'x' } }],
});
refused('collation en_US', { find: 'readings', filter: {}, collation: { locale: 'en_US' } });
refused('collation simple', { find: 'readings', filter: {}, collation: { locale: 'simple' } });
refused('text index', {
  createIndexes: 'readings', indexes: [{ key: { station: 'text' }, name: 'txt' }],
});
`,
        task:
            'Find one more refusal of your own and print its code. A hashed index and ' +
            '`$setWindowFields` are both good candidates.',
        hint:
            "Try `{ createIndexes: 'readings', indexes: [{ key: { station: 'hashed' }, " +
            "name: 'h' }] }`, or a pipeline with `{ $setWindowFields: {} }`. Both are " +
            'named in the list above.',
        solution: `const refused = (label, command) => {
  try {
    shell.run(command);
    print(label.padEnd(22), 'accepted');
  } catch (err) {
    print(label.padEnd(22), (err.codeName ?? err.code) + ': ' + err.message.slice(0, 58));
  }
};

refused('explain', { explain: { find: 'readings', filter: {} }, verbosity: 'queryPlanner' });
refused('$graphLookup', {
  aggregate: 'readings', cursor: {},
  pipeline: [{ $graphLookup: { from: 'readings', startWith: '$station',
              connectFromField: 'station', connectToField: 'station', as: 'x' } }],
});
refused('collation en_US', { find: 'readings', filter: {}, collation: { locale: 'en_US' } });
refused('collation simple', { find: 'readings', filter: {}, collation: { locale: 'simple' } });
refused('text index', {
  createIndexes: 'readings', indexes: [{ key: { station: 'text' }, name: 'txt' }],
});

// The two of my own.
refused('hashed index', {
  createIndexes: 'readings', indexes: [{ key: { station: 'hashed' }, name: 'h' }],
});
refused('$setWindowFields', {
  aggregate: 'readings', cursor: {},
  pipeline: [{ $setWindowFields: { output: {} } }],
});

print('');
print('Every one of those named itself. None returned an empty result, which is');
print('the difference between a gap you can route around and a gap that lies.');
`,
        // The starter sends five. A sixth is the learner's own.
        check: ({ frames }) =>
            frames.length >= 6
                ? true
                : `${frames.length} commands sent — add one refusal of your own to the five above`,
    },
];

export function lessons_for(track) {
    return LESSONS.filter((l) => l.track === track);
}

/// The reference shown in the Docs pane, as data.
///
/// It exists because the tutorial's job is to teach *use*, and a learner writing
/// their own snippet needs the surface in front of them rather than in a lesson they
/// have already scrolled past. Grouped the way the shell is grouped, so that reading
/// this and reading src/shell.js are the same shape.
export const REFERENCE = [
    {
        group: 'Collections',
        note: 'Every one of these is a command document. db.readings.insertOne(d) is {insert: "readings", documents: [d]}.',
        rows: [
            ['db.c.insertOne(doc)', 'one document'],
            ['db.c.insertMany([...])', 'one insert command, many documents'],
            ['db.c.find(filter)', 'chainable: .sort() .limit() .skip() .projection() .batchSize()'],
            ['  .toArray()', 'every document, draining the cursor with getMores'],
            ['  .firstBatch()', 'just what the first round trip returned'],
            ['  .cursor()', 'the cursor itself: .batch .id .next_batch() .close()'],
            ['db.c.findOne(filter)', 'the first match, or null'],
            ['db.c.countDocuments(q)', 'a count command'],
            ['db.c.distinct(key, q)', 'the distinct values of one field'],
            ['db.c.updateOne(q, u, opts)', 'opts takes upsert, arrayFilters'],
            ['db.c.updateMany(q, u, opts)', 'multi: true'],
            ['db.c.deleteOne(q) / deleteMany(q)', 'limit 1 / limit 0'],
            ['db.c.findAndModify(spec)', 'read and write in one step'],
            ['db.c.aggregate(pipeline)', 'returns a cursor'],
            ['db.c.watch(pipeline, opts)', 'a change stream; opts takes resumeAfter'],
            ['db.c.createIndex(keys, opts)', 'unique, expireAfterSeconds, partialFilterExpression, name'],
            ['db.c.listIndexes() / dropIndex(n)', ''],
            ['db.c.drop()', ''],
        ],
    },
    {
        group: 'Sessions',
        note: 'What a driver owns: an lsid, a transaction number, and the rule about which statement carries what.',
        rows: [
            ['shell.session()', 'a new logical session'],
            ['session.db.c.insertOne(d)', 'a retryable write: new txnNumber per statement'],
            ['session.repeat()', 'the previous statement again, same number — a retry'],
            ['session.startTransaction()', 'startTransaction on the next statement only'],
            ['session.commit()', 'commitTransaction against the admin database'],
            ['session.abort()', 'abortTransaction; buffered writes are simply dropped'],
        ],
    },
    {
        group: 'The engine, below the façade',
        note: 'The playground holds the engine directly, which a networked client could not.',
        rows: [
            ['shell.run(command, opts)', 'any command document; opts: {raise: false} to inspect a failure'],
            ['engine.dispatch(frame)', 'raw wire bytes in, raw bytes out'],
            ['engine.stats()', 'BSON: seq, liveBytes, deadBytes'],
            ['engine.checkpoint()', 'publish an image and truncate the log'],
            ['engine.files()', 'the log and the image, with sizes'],
            ['wire.encode(BSON, doc, opts)', 'build an OP_MSG frame; opts: {request_id, flags}'],
            ['wire.decode(BSON, frame)', '{header, body}'],
            ['wire.hexdump(bytes)', 'the frame as text'],
        ],
    },
    {
        group: 'Query operators',
        note: 'Comparison, logical, element and array operators, as filters.',
        rows: [
            ['$eq $ne $gt $gte $lt $lte', 'comparison'],
            ['$in $nin', 'membership'],
            ['$and $or $nor $not', '$and is implicit between the fields of a filter'],
            ['$exists $type', 'element'],
            ['$all $elemMatch $size', 'arrays'],
            ['$regex $mod', ''],
            ['$expr', 'an aggregation expression in a filter — how two fields are compared'],
        ],
    },
    {
        group: 'Update operators',
        rows: [
            ['$set $unset $rename', ''],
            ['$inc $mul $min $max', 'numeric'],
            ['$push $pull $pullAll $pop $addToSet', 'arrays'],
            ['$each $slice $sort $position', 'modifiers inside $push'],
            ['$[] $[identifier]', 'array element paths; with arrayFilters'],
            ['$currentDate $setOnInsert', ''],
        ],
    },
    {
        group: 'Pipeline stages',
        note: '24 of mongod’s 39. The absent ones are refused, never ignored.',
        rows: [
            ['$match $project $sort $limit $skip', ''],
            ['$group $count $unwind', ''],
            ['$lookup $facet $unionWith', ''],
            ['$bucket $bucketAuto $sortByCount', ''],
            ['$addFields $set $unset $replaceRoot $replaceWith', ''],
            ['$sample $changeStream $collStats $indexStats', ''],
            ['refused:', '$graphLookup $setWindowFields $redact $documents $densify $fill $geoNear'],
        ],
    },
];
