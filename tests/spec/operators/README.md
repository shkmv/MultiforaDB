# The update-operator corpus

What an update *document* may be, measured. PLAN §3 lists eight operators for
M3 — `$setOnInsert`, `$addToSet`, `$mul`, `$min`, `$max`, `$pop`, `$pullAll`,
`$currentDate` — and pipeline-style updates beside them; the pinned crud
corpus says almost nothing about any of it. A probe running the
identical update against mongod 8.3.7 and this server found:

- all eight answering `bad update`, code 2, one message for every question;
- `$push`'s `$slice`, `$position` and `$sort` **silently ignored**.
  `{$each: [3, 4], $slice: -3}` appended both values, sliced nothing, and
  answered `ok: 1` with `modifiedCount: 1`.

The second is the reason this directory exists rather than a list of TODOs.
A missing operator is an error the client can see; a modifier that is parsed,
accepted and then dropped is the same class of wrong answer the positional
operators were — the client asked for one thing and was told it got it.

## The one rule

**Inputs are authored here; expectations are measured against a real mongod.**

```
tests/spec/operators/
  sources/*.json      documents + operations, authored
  record.js           runs them against mongod, writes the expectations
  *.json              generated, unified format, do not hand-edit
```

```sh
mongod --port 27099 --dbpath <dir>
node tests/spec/operators/record.js --mongod-port 27099
node tests/spec/run.js --suite-dir tests/spec/operators
```

Same discipline as `tests/spec/positional/` and `tests/spec/aggregate/`, and
for the same reason: a corpus written end to end here can encode our own bugs
as expectations and then agree with us forever.

## What cannot be recorded as a value

Two things in this corpus are not predictable, and both are replaced by a
`$$type` assertion rather than left out:

- a `$currentDate` field is whatever the clock said. The case names it in
  `volatile`, per case, so a corpus that one day wants to pin a real stored
  date still can.
- an upsert that inserts gets a generated ObjectId. That one is automatic:
  no source file authors an ObjectId, so the rule is unambiguous.

Nonvolatile field values and nested field sets are compared by the unified
matcher. Numeric types compare by value, document key order is not asserted,
and root documents permit extra keys. A missing expected field still fails.

Files are written with canonical extended JSON (`relaxed: false`), which the
runner already parses that way. It is verbose and it is exact: `$mul`
overflowing an int32 produces an int64, and a corpus that wrote `4000000000`
as a bare number would not have said so. This preserves the reference type in
the file; the unified matcher's value comparison does not itself enforce numeric
type identity.

## Where it stands

Recorded against mongod 8.3.7. Green:

```
array-ops.json         26 pass   0 fail   0 skip
pipeline.json          23 pass   0 fail   0 skip
current-date.json      11 pass   0 fail   0 skip
modifiers.json         23 pass   0 fail   0 skip
numeric.json           21 pass   0 fail   0 skip
push-modifiers.json    36 pass   0 fail   0 skip
paths.json             27 pass   0 fail   0 skip
filters.json           28 pass   0 fail   0 skip
brackets.json          25 pass   0 fail   0 skip
projection.json         9 pass   0 fail   0 skip
types.json             31 pass   0 fail   0 skip
batches.json            6 pass   0 fail   0 skip
set-on-insert.json      9 pass   0 fail   0 skip
```

It was recorded red — 18 pass / 84 fail for the operators, 0 / 23 for the
pipeline file — and driven green by eight commits. The 18 that passed then were
the shapes this server already answered mongod's way, mostly refusals that
happened to agree.

It also found a bug nothing else here had: an upsert never reported the `_id`
it generated, so `updateOne(..., {upsert: true}).upsertedId` was null and
`findOneAndUpdate` with `returnDocument: after` returned a document with no
`_id`. This is the first corpus here that upserts into an empty collection and
then looks at what came back.

## What recording it settled

None of this is guessable, and several rows contradict the obvious reading:

| | mongod |
|---|---|
| `$mul` of a missing field | writes **0**, not the operand |
| `$mul` of a non-numeric field, or by one | TypeMismatch (14) |
| `$min`/`$max` across types | compares in BSON canonical order, so `$min: {s: 5}` on `s: "b"` writes 5 |
| `$min`/`$max` of a missing field | always writes |
| two operators writing one field | **ConflictingUpdateOperators (40)** — `$min`+`$max`, `$set`+`$inc`, `$setOnInsert`+`$set` |
| `$addToSet` of a document | compares whole, **field order included**: `{a:1,b:2}` and `{b:2,a:1}` are two values |
| `$addToSet` of `2` and `2.0` | one value |
| `$pop` of an empty or missing field | no-op, not an error |
| `$pop` with an argument that is not ±1 | FailedToParse (9); on a non-array field, TypeMismatch (14) |
| `$pullAll` with a non-array argument | BadValue (2) |
| `$push` modifiers without `$each` | **not modifiers at all** — `{$slice: 1}` is pushed as a value |
| `$push` modifier order | insert at `$position`, then `$sort` the whole array, then `$slice` |
| a `$sort` pattern | may name **any number** of fields, dotted ones included, and ties fall through to the next |
| a `$sort` direction | exactly 1 or -1 — `2` is refused, where a *key pattern* takes it as a direction |
| a malformed `$push` modifier | refused **before the scan**: a filter matching nothing is still an error |
| `$position` negative | counted from the end |
| `$currentDate` with `false` | still writes a date; the boolean's value is ignored |
| `$currentDate` with anything but a bool or `{$type: date\|timestamp}` | BadValue (2) |
| `$setOnInsert` writing `_id` on an insert | **allowed**, unlike `$set` |
| an unknown modifier | FailedToParse (9), not BadValue |
| a pipeline update's `_id` | **always survives**, through `$replaceRoot` and through `$project: {_id: 0}` |
| a stage changing `_id` to something else | ImmutableField (66) |
| `$match`, `$group`, `$sort`, `$unwind` in an update | InvalidOptions (72) — real stages, refused *here* |
| a name that is no stage at all | 40324; two stages in one array element, 40323 |
| `arrayFilters` beside a pipeline | FailedToParse (9) |
| a numeric segment over a **missing** field | creates a *document* keyed `"0"` — a path never brings an array into being |
| a segment below a scalar, a null, or an array element that is one | PathNotViable (28), for every operator that creates |
| the same below an index **past the end** of an array | a legal creation — the nulls it pads with are made, not found |
| a numeric segment below an array element that is an array | indexes the inner array, padding it if need be |
| `$unset` and `$setOnInsert` below a scalar | no-op — they do not create, so they do not refuse |
| an unknown operator in a filter | **BadValue (2)**, at parse time — an error over an empty collection too |
| the same at a filter's top level | a longer sentence, pointing at `$getField` |
| a malformed operand (`$in: 5`, `$size: "x"`, `$not: 5`, `$and: []`) | refused, each with its own sentence |
| a regex as the operand of `$lt`/`$gt` | refused — there is no order on patterns |
| `{a: {}}` | a *value* to compare against, not an empty set of operators |
| which document is operators | **the first key decides**, as it does for an update document |
| `$comment` | parsed and ignored at the top level; an unknown operator under a field |
| a `$pull` condition | takes both grammars — `{$gt: 1}` against the element, `{$or: [...]}` against it as a document |
| `$lt`/`$lte`/`$gt`/`$gte` | **type-bracketed** — only values of the operand's own type, never the whole BSON order |
| `{a: {$lte: null}}` and `{a: {$gte: null}}` | match an explicit null **and** a missing field; the strict two match nothing |
| `{a: {$gte: MinKey()}}` | matches everything, missing fields included — minKey and maxKey are outside the brackets |
| a comparison against NaN | matches nothing; `$lte`/`$gte` match a stored NaN, because they include equality |
| `$not` over a comparison | keeps the types the comparison never looked at — the complement is over *every* document |
| equality and sorting | **not** bracketed: both still use the whole canonical order |
| `{_id: 1}` as a whole projection | an **inclusion** of only `_id` — the `_id` flag decides when nothing else is named |
| `{_id: 0}` as a whole projection | an exclusion of `_id`, keeping everything else |
| `{}` | the whole document |
| `$type` | an alias, a numeric code, or an array of either; `"number"` covers every numeric type, decimal included |
| `$type: "null"` | the explicit null only — a missing field is not one |
| `$type: 0` | refused, and the sentence tells you to use `{$exists: false}` |
| `$type: []` | **FailedToParse (9)**, and `$type: true` is **TypeMismatch (14)** — the two refusals here that are not BadValue |
| `$mod` | exactly two numbers, both **truncated** toward zero, remainder signed like the dividend |
| `$mod: [0, ...]` | "divisor cannot be 0"; one element, three, or a string each get their own sentence |
| a malformed **operand** | refused before the scan, like `$push`'s modifiers — eight of them: `$pop`, `$pullAll`, `$addToSet`'s `$each`, `$currentDate`, `$inc`, `$mul`, `$rename` |
| a non-numeric *field* under `$inc` | still judged where it is applied — that one needs the document |
| `ordered` (**default true**) | an ordered batch **stops at its first failing statement**; an unordered one runs the rest |
| a malformed statement in a batch | `ok: 1` with a per-statement `writeErrors` entry, not a command error |

Three cases were authored and then removed, all for the same reason: the
driver rejects `{b: 1, $set: {c: 1}}`, an empty pipeline and a pipeline
holding a non-document before any of them reaches a server, so there is no
server answer to record and the cases would have asserted nothing.
