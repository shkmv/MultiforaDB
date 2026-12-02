# The positional-update corpus

MongoDB has three ways to descend into an array in an update path:

| | since | pinned crud corpus |
|---|---|---|
| `$[<identifier>]` with `arrayFilters` | 3.6 | 4 files, 14 cases |
| `$[]` all-positional | 3.6 | **nothing** |
| `$` positional | ancient | **nothing** |

All three used to share one code path in this engine, and that path overwrote
the array it was supposed to walk. `y: [{b: 3}, {b: 1}]` became
`y: {"$[i]": {"b": 2}}`: every element was discarded and the reply was `ok: 1`.
The pinned corpus covers only `$[<identifier>]`. A fix measured against it
alone would have passed while the other two forms still destroyed data. See
`docs/M3_ARRAYFILTERS_DESIGN_REVIEW.md` §3; this directory was created as a
result.

## The one rule

**Inputs are written here. Expectations are recorded from a real mongod.**

This is the same rule as in `tests/spec/aggregate/`, for the same reason. A
corpus written entirely here can encode this server's bugs as expectations
and then always agree with the server. The risk is real here: the design
review's assumptions about `$[]`, about missing paths and about upserts were all
wrong, and only checking them against mongod showed it.

`sources/*.json` holds documents and operations only. `record.js` records what
mongod 8.3.7 answers for each one.

## Running it

```sh
node tests/spec/run.js --suite-dir tests/spec/positional
```

This is the crud corpus's runner pointed at another directory. It provides the
entity model, the matchers, `outcome` verification and the skip accounting.
`--scorecard` is refused with `--suite-dir`: `tests/spec/scorecard.txt` is the
crud corpus's record, and the milestones are compared against it.

## Re-recording

```sh
mongod --port 27099 --dbpath /tmp/mongo-corpus &
node tests/spec/positional/record.js --mongod-port 27099
```

This writes `<name>.json` for every `sources/<name>.json`. The generated files
are committed because they are the corpus. When this server and mongod
disagree, re-recording settles the question.

When adding cases:

- **Every case records its `outcome`, including refusals.** In `expectError`
  alone, a refusal that left the document mangled looks the same as a clean
  one, and mangled documents are what this corpus exists to catch.
- **Errors record the code, not the message.** mongod may change message text
  between releases. Several of these messages also include a shell-syntax
  rendering of the offending element, which no formatter in this server
  produces.
- **A case that needs its own documents reseeds them with operations**
  (`deleteMany` + `insertMany`), not with `initialData`. In the unified format
  `initialData` is per file, and the runner seeds it once per test. This keeps
  one file per operator instead of one file per document shape.

Every construct here exists in 3.6 or older, so nothing depends on a server
newer than the 4.4 this one reports. Leave out a case that would depend on a
newer server; do not annotate it. Recording it from mongod 8.x and checking it
against a 4.4 answer measures the version gap, not the engine.

## Where it stands

Recorded against mongod 8.3.7. All cases pass:

```
filtered.json          45 pass   0 fail   0 skip
all-positional.json    12 pass   0 fail   0 skip
first-positional.json  12 pass   0 fail   0 skip
```

When first recorded it was 15 pass / 36 fail against the positional refusal.
The two implementation commits made it pass. `tests/spec/aggregate/expressions.json`
was in the same state, 1 pass / 26 fail, before the expression evaluator
existed. The 15 passing cases were refusals where this server already agreed
with mongod. They showed that the corpus was measuring the server and not the
harness.

Two answers still differ from mongod. They pass only because no case covers
them, and PLAN §6 records them:

- `$` with two disagreeing predicates on one array;
- a literal index into a scalar element.

A third, an array filter with a top-level `$and`/`$or`, has since been
implemented and has 18 cases in `filtered.json`.

## What recording showed

None of this can be guessed, and the first row contradicts what the design
review assumed:

| | mongod |
|---|---|
| `y.$[i].c.$[i].d`, one identifier reused at two levels | accepted, not a duplicate-identifier error |
| `$[]` over an empty array | no-op, `modifiedCount: 0` |
| `$[]` where one element is not a document | error 28; the other path failures are 2 |
| `$[]` or `$[i]` where the path is missing, or is not an array | error 2; a positional segment never creates |
| an upsert that would insert | error 2; upsert gets no special case |
| `$` when the query never touched the array | error 2 |
| `$` where several elements match | only the first is written |
| `$`, `$[]` or `$[i]` in first position | error 2 |
| `$` twice in one path | error 2 |
| `arrayFilters` alongside a replacement | ignored, no error |
| `$and`/`$or`/`$nor` at the top of an array filter | searched; the identifier is found inside, at any depth |
| a logical operator's argument | must be a non-empty array of documents; each of the three violations has its own message |
| `$expr` in an array filter | 224; `$where` and `$text` in the same place are 2 |
| `$comment` in an array filter | ignored; it has no identifier, so alone it is "no top-level field name" |
| any other `$`-name | "unknown top level operator"; `$not` gets its own message that points at `$nor` |
| an array filter the update never uses | error 9 |
| a filter with no top-level field, two of them, or a duplicate identifier | error 9 |

The split between 2 and 9 is close to this rule: 9 when the `arrayFilters`
array is judged on its own, 2 when the update or the stored document is
needed. The rule has an exception. An identifier that is not a lowercase
alphanumeric name gets the same `Error parsing array filter` prefix as the 9s,
but its code is 2. The table records the codes as measured, because deriving
them from the rule would get that row wrong.
