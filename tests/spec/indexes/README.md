# The index corpus

M3's last row: partial and hashed indexes. `docs/M3_INDEX_TYPES_DESIGN_REVIEW.md`
measured both against mongod 8.3.7 and found two different kinds of gap. Hashed
indexes were refused. `partialFilterExpression` was accepted and ignored, so a
unique partial index refused inserts that mongod accepts.

The review also found that no test in this repository covered that row, in any
suite. The pinned corpus covers crud and aggregate. `tests/e2e/e2e5.js` and
`e2e6.js` test indexes but create neither a partial nor a hashed index. This
directory exists for the same reason as `tests/spec/positional/` and
`tests/spec/operators/`.

## The one rule

**Inputs are written here. Expectations are recorded from a real mongod.**

```
tests/spec/indexes/
  sources/*.json      documents + operations, authored
  record.js           runs them against mongod, writes the expectations
  *.json              generated, unified format, do not hand-edit
```

```sh
mongod --port 27099 --dbpath <dir>
node tests/spec/indexes/record.js --mongod-port 27099
node tests/spec/run.js --suite-dir tests/spec/indexes
```

Unlike the other two corpora, a case here is a sequence: create an index,
insert against it, read back, list it. An index survives a `deleteMany`, and
every case depends on which indexes exist. The recorder therefore drops the
collection between cases. It runs each case's operations in order and stops at
the first one that throws, as a client would.

Sources are plain JSON, not EJSON. As a result a source cannot name a BSON type
that JSON has no syntax for, so `5.0` reaches the driver as an int32. Reading
the sources as EJSON was tried and reverted. EJSON's wrapper keys collide with
the query operators the sources contain: `{"$regex": "x"}` parses to a
`BSONRegExp`, `structuredClone` flattens it to `{pattern, options}`, and the
case "a filter using $regex is refused" turned into a filter mongod accepts.

## Where it stands

First recorded against mongod 8.3.7 at 3/39, failing by construction. Both
halves now pass:

```
hashed.json    18 pass    0 fail   0 skip
partial.json   30 pass    0 fail   0 skip
sorting.json   14 pass    0 fail   0 skip
directions.json 16 pass  0 fail   0 skip
```

The three cases that passed at the start were reads that a partial index does
not change. This server indexed every document, so a query still found every
match. That is why the review rated the partial gap smaller than the
`arrayFilters` one.

The last case to pass was not about indexes. `find({a: null})` must match a
document with no `a`, and this server matched only an explicit null, with or
without an index. No other test in the repository checks this, and the pinned
crud+aggregate scorecard did not change when it was fixed.

`sorting.json` was added later, for the same reason as the other files. Nothing
here covered how a key's declared direction affects a sorted read, and the
results were wrong. A `{a: -1}` index returned a descending result for
`sort({a: 1})`, and a `{a: 1, b: -1}` index ordered `b` in the wrong direction.
Both returned `ok: 1`. The trees are ascending in every component regardless
of the spec, so the direction must come from the spec, not from the leaves.
Every value in that file is distinct on purpose. MongoDB does not define the
order of documents that tie on the sort key, and mongod's tie order depends on
which index it used.

## What this corpus cannot see

Six of `partial.json`'s cases cover the implication test, the rule that allows
a partial index to answer a read. They guard only one direction of it.

A partial index holds a subset of the documents. Reading from one that the
query does not imply returns too few documents, and a result comparison catches
that. This was measured: forcing the implication test to always answer yes
brings this file to 23 pass / 7 fail, each failure reading "expected N, got
N-1".

The other direction is not visible here. Forcing the test to always answer no
leaves this file at **30 pass / 0 fail**. That was the behaviour before the
test existed: a partial index was maintained and never read. No client can see
which index a read used, and this server has no `explain`. The corpus guards
soundness. Only a unit test on `plan()` checks that the feature is used.

## What recording showed

Two of the review's assumptions were wrong:

| | mongod |
|---|---|
| `$in` in a partial filter | **allowed**; the review had listed it with `$ne` and `$regex` |
| same key, different filter, no explicit name | **IndexKeySpecsConflict (86)**, not the 67 the review assumed |

What it confirmed:

| | mongod |
|---|---|
| a unique partial index | constrains only the documents its filter selects: two `{a: 1, t: false}` are fine, two `{a: 9, t: true}` are E11000 |
| a document *leaving* the filter | frees its value for another document |
| a document *entering* the filter | must take a value nothing inside it holds, or the update is E11000 |
| `$regex`, `$ne` in a filter | 67 |
| a filter that is not a document | TypeMismatch (14) |
| `sparse` + `partialFilterExpression` | 67; they cannot be combined |
| `expireAfterSeconds` + a filter | allowed; `listIndexes` reports the filter *before* the expiry |
| an empty filter | allowed, and reported |
| two hashed components | 31303 |
| `unique` on a hashed index | 16764 |
| an array at a hashed path | 16766, **at insert time**, not at creation |
| a key direction that is not 1, -1 or `"hashed"` | 67, but most numbers are directions (see below) |
| a hashed index beside an ascending one on the same field | both exist |
| a range query or a sort over a hashed field | correct; the planner does not use the index |

What implementing hashed indexes measured afterwards. The review had none of
these:

| | mongod |
|---|---|
| `codeName` for 31303 and 16764 | `Location31303` / `Location16764`, location numbers with no name |
| `codeName` for `{a: "bogus"}` | `CannotCreateIndex`, the named 67 |
| 16766 on an insert or update | a per-document writeError beside `ok: 1`; the rest of the batch is written |
| 16766 from `createIndexes` | a command error, over data that already holds an array |
| a *one-element* array through the path | refused too; a value count cannot tell this case from a plain subdocument |
| an empty array at the path | refused |
| an array *inside* a subdocument at the path | allowed; only the path itself matters |
| `hashed` with `expireAfterSeconds`, or with a partial filter | both allowed |

What `directions.json` measured. It contradicts the "key direction" row above:

| | mongod |
|---|---|
| any non-zero, non-NaN number as a direction | accepted: `{a: 2}`, `{a: -0.5}`, `{a: 1e300}`, `{a: -Infinity}` |
| what `listIndexes` echoes | the number as given, not the ±1 of its sign |
| `{a: 1}` and `{a: 2}` on one path | two indexes; the raw number is part of the key pattern |
| `{a: 0}` and `-0.0` | 67, "Values in the index key pattern cannot be 0." |
| `{a: NaN}` | 67, its own sentence |
| a bool, null, document or array | 67, "cannot be of type `<t>`. Only numbers > 0, numbers < 0, and strings are allowed." |
| the index *name* | the driver generates it; a raw `createIndexes` with no `name` is refused |
