# The aggregation corpus

`mongodb/specifications` has no aggregation suite. The thirteen
`aggregate-*.json` files this project runs come from `crud` and test the
aggregate *command* — cursors, read concern, the write stages, collation,
`let`. They touch stages barely and expressions not at all: `$lookup`,
`$unwind`, `$facet`, `$addFields` and `$replaceRoot` appear nowhere in the
pinned corpus. That is PLAN amendment A6, and this directory is its
consequence: M2.5 has to bring its own gate.

## The one rule

**Inputs are authored here; expectations are measured against a real mongod.**

A corpus we write is a corpus that can encode our own bugs as expectations, and
it would then agree with us forever. So `sources/*.json` holds documents and
pipelines and nothing else, and `record.js` asks mongod 8.3.7 what each pipeline
answers. It is the same discipline that corrected three assumptions in M1's
session work and every error code in M2 — the alternative, in both cases, would
have shipped.

## Running it

```sh
node tests/spec/run.js --suite-dir tests/spec/aggregate
```

The same runner as the crud corpus, pointed elsewhere. Sharing it is the point:
the entity model, the matchers, the skip accounting and `expectEvents` come for
free, and a second runner would drift from the first exactly where it mattered.

`--scorecard` is refused with `--suite-dir`: `tests/spec/scorecard.txt` is the
crud corpus's record and the milestones are compared against it.

## Re-recording

```sh
mongod --port 27099 --dbpath /tmp/mongo-corpus &
node tests/spec/aggregate/record.js --mongod-port 27099
```

Writes `<name>.json` for every `sources/<name>.json`. The generated files are
committed: they *are* the corpus, and regenerating them is how a disagreement
with mongod gets re-measured rather than argued about.

Two things to know when adding cases:

- **End a `$group` pipeline with a `$sort`.** Group output order is unspecified,
  and a case that depended on it would fail for the wrong reason on either
  server.
- **Errors record the code, not the message.** Message text is mongod's to
  change between releases; a corpus that pinned it would break for the wrong
  reason.

Leave out any case whose answer depends on a server newer than the 4.4 this
server reports — recording it from mongod 8.x and judging it against a 4.4
answer measures the version gap, not the engine.

## Where it stands

Recorded against mongod 8.3.7. At the M2 tip it read 9 pass / 10 fail; with the
accumulators in:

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
```

`group-accumulators` found its first real disagreement on the way to 18:
`$avg` over a group with no numeric value is `null`, not `0`, and a divisor
that counted documents rather than numbers would have passed every test
anybody would think to write by hand.

`expressions.json` was recorded before the evaluator was written and read
1 pass / 26 fail against it; it is green now. `document-stages.json` was recorded at 0 pass / 24 fail and is green. The whole
corpus contains 840 cases, with expectations recorded from mongod 8.3.7.
The unified matcher compares numeric types by value and permits extra root keys;
this is semantic comparison, not a byte-for-byte reply comparison.

`stages2.json` holds `$bucketAuto`, `$sample` and `$unionWith`. Half of it exists
for `$bucketAuto`'s bucket sizes, which are documented nowhere: the rule was
recovered from eight collection sizes crossed with four bucket counts, and a
plausible near-miss fits every 7-document case and fails at 9. PLAN §6 states the
rule. Two features of the recorder are new here — a source may seed other
collections beside `coll`, and the eight sizes live in one collection behind a
discriminator, because `initialData` is seeded per file and not per test.

`stages.json` holds three things at once, because one found the other two:
`$sortByCount` and `$bucket` (which are *desugared* into `$group`+`$sort` rather
than implemented, the way mongod does it), the ten `$switch` refusal shapes that
desugaring exposed as wrong, and the nine `$expr`-in-`$match` refusals that used
to answer "internal error". PLAN §6 has the story.

`dates.json` covers the date family, and about a third of it exists to hold down
three rules that are the opposite of the obvious one: `$dateAdd` clamps a month
end, `$dateFromParts` rolls over instead, and `$dateDiff` counts boundary
crossings rather than elapsed time. Named time zones are absent — this server
refuses them rather than reading them as UTC, and PLAN §6 says why — but all
three fixed-offset spellings are covered, including that `Z` is not one of them.

`conversions.json` covers `$type`, the `$to*` shorthands and `$convert`, and a
quarter of it is refusals because the conversion matrix is asymmetric — a date
reaches a long but not an int, an int does not reach a date but a long does. Four
targets are deliberately absent (`decimal`, `array`, `object`, `binData`): this
server refuses them where mongod converts, and a case would only pin our own gap
as though it were the answer. PLAN §6 records why.

`arithmetic.json` covers the arithmetic and trigonometry family, and about half
its cases exist for the *return type* rather than the value -- int + int is an
int until it overflows to a long, `$divide` is always a double even when exact,
and `$ceil` of a double is a double. Be aware of what this corpus cannot check:
the unified format compares numbers **by value**, so an int32 `3` passes against
a recorded double `3`. The return types are pinned by a unit test in
`src/commands.zig` instead, and PLAN §6 says why.

Recording this file is also what found that the recorder could not express a
numeric type at all — it read sources with plain `JSON.parse` and wrote results
with plain `JSON.stringify`. Both now go through extended JSON with
`relaxed: false`, the client keeps BSON wrappers, and re-recording corrected
three expectations that had been written as longs when they were doubles.

`array-expressions.json` is the largest single file here and the newest: the
twenty-three array operators, **87 of its 194 cases refusals**. It is that
lopsided on purpose — the family's values are mostly obvious and its *failures*
are not, disagreeing about whether a null input is an answer or a mistake
across five `$set*` operators alone. See PLAN §6 for the table.

What recording *that* settled:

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

That last row captured the nested-projection gap during M2. The recorded case
now passes; it is no longer pending implementation. The early expression cases
use `$group`; the later document-stage cases also exercise `$addFields` and
computed `$project` fields.

What recording it settled, none of which is guessable:

| | mongod |
|---|---|
| `$add` over a missing field or null | `null`, not an error and not `0` |
| `$add` over a string | error 7157723 |
| `$divide` by zero | error 4848401 |
| `$mod` of -5 by 4 | `-1` — the dividend's sign |
| `$lt` of a number and a string | `true` — canonical type order |
| `$and` over `-5` | truthy |
| `$not` of a missing field | `true` |
| `$switch` with no branch and no default | error 40069 |
| two operators in one expression document | error 15983, *not* `$group`'s 40238 |
| `$subtract` with one operand | error 16020 |
