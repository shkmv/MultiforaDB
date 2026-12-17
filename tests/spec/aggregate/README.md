# The aggregation corpus

`mongodb/specifications` has no aggregation suite. The thirteen
`aggregate-*.json` files this project runs come from `crud` and test the
aggregate command: cursors, read concern, the write stages, collation, `let`.
They barely touch stages and do not test expressions at all. `$lookup`,
`$unwind`, `$facet`, `$addFields` and `$replaceRoot` do not appear anywhere in
the pinned corpus. PLAN amendment A6 records this, and as a result M2.5 needs
its own gate. This directory is that gate.

## The one rule

**Inputs are written here. Expectations are recorded from a real mongod.**

A corpus written here can encode this server's bugs as expectations and then
always agree with the server. `sources/*.json` therefore holds documents and
pipelines only, and `record.js` records what mongod 8.3.7 answers for each
pipeline. The same approach corrected three assumptions in M1's session work
and every error code in M2. Without it, those mistakes would have shipped.

## Running it

```sh
node tests/spec/run.js --suite-dir tests/spec/aggregate
```

This is the crud corpus's runner pointed at another directory. It provides the
entity model, the matchers, the skip accounting and `expectEvents`. A second
runner would drift from the first in the places that matter.

`--scorecard` is refused with `--suite-dir`: `tests/spec/scorecard.txt` is the
crud corpus's record, and the milestones are compared against it.

## Re-recording

```sh
mongod --port 27099 --dbpath /tmp/mongo-corpus &
node tests/spec/aggregate/record.js --mongod-port 27099
```

This writes `<name>.json` for every `sources/<name>.json`. The generated files
are committed because they are the corpus. When this server and mongod
disagree, re-recording settles the question.

When adding cases:

- **End a `$group` pipeline with a `$sort`.** Group output order is
  unspecified, and a case that depended on it would fail for the wrong reason
  on either server.
- **Errors record the code, not the message.** mongod may change message text
  between releases, and a corpus that pinned it would break for the wrong
  reason.

Leave out any case whose answer depends on a server newer than the 4.4 this
server reports. Recording it from mongod 8.x and checking it against a 4.4
answer measures the version gap, not the engine.

## Where it stands

Recorded against mongod 8.3.7. At the M2 tip it was 9 pass / 10 fail. With the
accumulators implemented:

```
group-accumulators.json   19 pass    0 fail   0 skip
expressions.json          27 pass    0 fail   0 skip
document-stages.json      35 pass    0 fail   0 skip
array-expressions.json   194 pass    0 fail   0 skip
arithmetic.json          142 pass    0 fail   0 skip
conversions.json         119 pass    0 fail   0 skip
dates.json               193 pass    0 fail   0 skip
stages.json               40 pass    0 fail   0 skip
stages2.json              71 pass    0 fail   0 skip
redact.json              101 pass    0 fail   0 skip
graphlookup.json         143 pass    0 fail   0 skip
```

`group-accumulators` found its first real disagreement on the way to 18:
`$avg` over a group with no numeric value is `null`, not `0`. A divisor that
counted documents instead of numbers would have passed every hand-written test.

`expressions.json` was recorded before the evaluator was written and was
1 pass / 26 fail; it now passes. `document-stages.json` was recorded at
0 pass / 24 fail and now passes. The whole corpus has 1084 cases, with
expectations recorded from mongod 8.3.7. The unified matcher compares numbers
by value and allows extra root keys. This is a semantic comparison, not a
byte-for-byte comparison of replies.

`stages2.json` holds `$bucketAuto`, `$sample` and `$unionWith`. Half of it
covers `$bucketAuto`'s bucket sizes, which are not documented anywhere. The
rule was derived from eight collection sizes crossed with four bucket counts. A
plausible but wrong rule fits every 7-document case and fails at 9. PLAN §6
states the rule. This file needed two new recorder features:

- a source may seed other collections beside `coll`;
- the eight sizes live in one collection behind a discriminator, because
  `initialData` is seeded per file, not per test.

`redact.json` holds `$redact`: the three decisions and the bare strings they
stand for, what DESCEND keeps and drops (nested documents, array slots, arrays
of arrays, scalars), `$$ROOT` against `$$CURRENT` and `$field`, where the
decision variables are visible, errors, empty input, and the stage inside
`$facet` and `$unionWith`, a `$unionWith` over a missing collection, field
paths read through arrays (`$acl.g`, `$$CURRENT.acl.g`, `$$ROOT.acl.g`,
variables, and `$unwind`, which does not), and malformed paths and variable
names, refused at parse time over an empty input. Its bound cases build their
trees with `$reduce`, because nothing bounds what a stage builds. Stored
documents are not all inside the 178-level limit either: one inserted through
an OP_MSG document sequence can hold containers at levels 179 and 180 here.
178 levels is walked on both servers. Past it this server refuses (15) before
judging level 179, and mongod walks on, so that case is a unit test in
`src/commands.zig`, not a recorded expectation. PLAN §6 has the details.

`graphlookup.json` holds `$graphLookup`. Its array comes back in no
particular order on mongod, so every case that returns one ends in
`$unwind` (keeping empty arrays) and a `$sort` on both `_id`s. It covers the
walk (cycles, a diamond, a self-loop, `maxDepth`, `depthField`,
`restrictSearchWithMatch` with and without `$expr`), what a frontier value
matches (null against missing, arrays, nested arrays, regexes, documents,
numeric types, dotted paths through arrays), how `connectFromField` is read,
where `as` and `depthField` are written, every parse refusal in mongod's
order, a stage document of other than one field (40323, which the lock set
depends on, and inside `$facet` and a `$unionWith` pipeline), and the same
refusals over an empty input. Its nesting cases put a result at exactly 178
levels (through `as`, `depthField` and a stored document 177 levels deep),
which both servers answer, and past 200, which both refuse with Overflow
(15). Between 179 and 198 levels mongod answers and this server refuses (15),
as `$redact` does past 178, so those are unit tests in `src/commands.zig`.
So are three cases a JSON source cannot hold or that mongod answers: a
frontier regex this server's engine cannot run (`\b`), refused with 2, the
memory bound counting the tree it holds, and a result document past
16793600 bytes (10334 on both servers, and answered when a later stage
shrinks it). Two kinds of case were
reshaped after running the corpus against mongod itself: a regex inside a
result is compared as a document by the runner, so those cases keep only the
`_id`, and `{$project: {_id: 0, n: ...}}` is two projections, because this
server's `$project` answers that one shape wrongly (see PLAN §6). A duplicate
field cannot be spelled in JSON, so its refusal (12735700) is a unit test in
`src/commands.zig`, as are the refusals mongod does not share: a decimal
`maxDepth`, and the stage inside `$facet` or `$unionWith`.

`stages.json` holds three groups of cases, because the first one led to the
other two:

- `$sortByCount` and `$bucket`, which are desugared into `$group`+`$sort`, as
  mongod does, instead of implemented separately;
- the ten `$switch` refusal shapes that the desugaring showed were wrong;
- the nine `$expr`-in-`$match` refusals that used to answer "internal error".

PLAN §6 has the details.

`dates.json` covers the date family. About a third of it checks three rules
that differ from what one would expect:

- `$dateAdd` clamps a month end;
- `$dateFromParts` rolls over instead;
- `$dateDiff` counts boundary crossings, not elapsed time.

Named time zones are not covered. This server refuses them instead of reading
them as UTC, and PLAN §6 says why. All three fixed-offset spellings are
covered, including the fact that `Z` is not one of them.

`conversions.json` covers `$type`, the `$to*` shorthands and `$convert`. A
quarter of it is refusals, because the conversion matrix is asymmetric: a date
converts to a long but not to an int, and an int does not convert to a date but
a long does. Four targets are deliberately left out (`decimal`, `array`,
`object`, `binData`). This server refuses them where mongod converts, and a
case would only record this server's gap as the expected answer. PLAN §6
records why.

`arithmetic.json` covers the arithmetic and trigonometry family. About half its
cases check the return type, not the value: int + int is an int until it
overflows to a long, `$divide` always returns a double even when the division
is exact, and `$ceil` of a double is a double. This corpus cannot check those
types. The unified format compares numbers **by value**, so an int32 `3` passes
against a recorded double `3`. A unit test in `src/commands.zig` checks the
return types instead, and PLAN §6 says why.

Recording this file also showed that the recorder could not express a numeric
type at all. It read sources with plain `JSON.parse` and wrote results with
plain `JSON.stringify`. Both now use extended JSON with `relaxed: false`, and
the client keeps BSON wrappers. Re-recording corrected three expectations that
had been written as longs but were doubles.

`array-expressions.json` is the largest and newest file here. It covers the
twenty-three array operators, and **87 of its 194 cases are refusals**. This is
deliberate. Most of the family's values are obvious, but its failures are not:
the five `$set*` operators alone disagree about whether a null input is a
result or an error. PLAN §6 has the table.

What recording showed for the document stages:

| | mongod |
|---|---|
| `$addFields` whose expression is missing | the field is not added at all |
| `$addFields: {"n.z": 1}` | sets the nested path, keeps its siblings |
| `$replaceRoot` of a missing path or a non-document | error 40228 |
| `$unwind` of an empty array or a missing field | the document is dropped |
| `$unwind` of a non-array | the document is kept whole |
| `$unwind` path without a `$` | error 28818 |
| `includeArrayIndex` | 0-based |
| `$project: {n: {x: 1}}` | narrows the subdocument, and a document without `n` keeps only `_id` |

The last row recorded the nested-projection gap during M2. That case now
passes. The early expression cases use `$group`. The later document-stage
cases also exercise `$addFields` and computed `$project` fields.

What recording showed for the expressions. None of it can be guessed:

| | mongod |
|---|---|
| `$add` over a missing field or null | `null`, not an error and not `0` |
| `$add` over a string | error 7157723 |
| `$divide` by zero | error 4848401 |
| `$mod` of -5 by 4 | `-1` (the dividend's sign) |
| `$lt` of a number and a string | `true` (canonical type order) |
| `$and` over `-5` | truthy |
| `$not` of a missing field | `true` |
| `$switch` with no branch and no default | error 40069 |
| two operators in one expression document | error 15983, *not* `$group`'s 40238 |
| `$subtract` with one operand | error 16020 |
