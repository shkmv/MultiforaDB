# M3 design review: `arrayFilters`, and the positional operators

Written before any code, for the same reason as the M2 review. In the previous
two milestones the gate pointed somewhere other than the work, and both times
measurement showed this before implementation did. The same happened here, with
a difference: the plan names a *missing feature*, and the measurement found a
*data-loss bug*.

Everything below was measured on 2026-08-10 against mongod 8.3.7 on `:27099`
and this server at `e62f8c0` on `:27020`, running the same probe against both.

**Outcome.** Everything landed, in the order §6 recommended: the refusal
(`acf93b0`), the corpus (`c6fda95`), then the implementation in two commits.
The corpus is 51/51 and the pinned crud scorecard moved 204 → 218. Two of the
review's guesses were wrong and the corpus caught both: a reused identifier is
accepted, and `$[]` in first position returns the array-filter message, not the
`$` one. The remaining divergences are listed in PLAN §6 under the M3 gate; this
document does not track them.

---

## 1. The plan names a feature; the measurement found data loss

PLAN §3 lists `arrayFilters` in M3's scope, and PLAN §6 sizes it at "14 cases".
That framing says a feature is missing, and implementing it turns 14 failures
into passes.

The actual behaviour is worse and easier to describe. Take the corpus's own
document and update:

```js
// { _id: 1, y: [ {b: 3}, {b: 1} ] }
updateOne({}, {$set: {'y.$[i].b': 2}}, {arrayFilters: [{'i.b': 3}]})
```

| | result |
|---|---|
| mongod 8.3.7 | `{_id: 1, y: [{b: 2}, {b: 1}]}` |
| this server | `{_id: 1, y: {"$[i]": {"b": 2}}}` |

The array is gone. It is not left unchanged: it is **replaced by a document
whose single key is the literal text `$[i]`**, and every element is discarded.
The server returns `ok: 1`, `matchedCount: 1`, `modifiedCount: 1`. There is no
error, no warning, and nothing in the log.

M2 spent a milestone removing this class of bug: a construct the engine does not
implement returns a result instead of an error. Here the wrong result is not a
`0` in a report. It destroys the client's stored data, and any unauthenticated
client can trigger it with an ordinary MongoDB update.

### It is not an `arrayFilters` bug

`arrayFilters` is not read at all. The string `arrayFilters` appears **nowhere
in `src/`**. The option is accepted from the wire and dropped. The damage comes
from the *path*, and every path form MongoDB allows as a non-numeric array
segment triggers it:

| update | mongod | this server |
|---|---|---|
| `{$set: {'y.$[i].b': 2}}` + filters | `y: [{b:2},{b:1}]` | `y: {"$[i]": {"b": 2}}` |
| `{$set: {'y.$[].b': 9}}` | `y: [{b:9},{b:9}]` | `y: {"$[]": {"b": 9}}` |
| `{$set: {'y.$.b': 7}}` after `{'y.b': 3}` | `y: [{b:7},{b:1}]` | `y: {"$": {"b": 7}}` |
| `{$inc: {'y.$[i].b': 10}}` + filters | `y: [{b:13},{b:1}]` | `y: {"$[i]": 10}` |

In the last row `$inc` did not increment anything. It created a field and set it
to the *operand*. So the bug is not specific to `$set`. It is in the path walk
below the operator, which every operator uses.

**Three operators, one root cause.** `$` (positional, MongoDB 2.x), `$[]`
(all-positional, 3.6) and `$[<ident>]` (filtered-positional, 3.6) all reach the
same branch.

### The branch

`src/update.zig:283`, inside `set_path`, reached when a path segment under an
array is not a number:

```zig
.array => |arr| {
    const index = parse_index(segs[1]) orelse {
        // treat as non-array: replace with a doc
        var sub_pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
        ...
        pairs.items[idx].value = .{ .doc = try sub_pairs.toOwnedSlice(arena) };
        return;
    };
```

The comment describes accurately what the code does. `parse_index("$[i]")`
fails, so the array is treated as something that should have been a document,
and is overwritten with one. For an unknown field name under an array, such as
`y.nope.b`, this is a defensible reading of MongoDB's create-intermediate-paths
rule. For `$`, `$[]` and `$[i]`, which are MongoDB's three ways to say "descend
into this array", it does the opposite of what was asked.

Of 17 probe cases covering the operators, their edge cases and their refusals,
**16 differ from mongod and 1 agrees**. The one that agrees is `arrayFilters`
supplied with a *replacement* document, which both servers ignore.

---

## 2. Current state of the implementation

| | state |
|---|---|
| `arrayFilters` parsing | absent from `src/` entirely |
| `$[<ident>]` | destroys the array |
| `$[]` | destroys the array |
| `$` positional | destroys the array |
| `update.apply` signature | `(doc, update)`: no filter, no arrayFilters |
| path model | `split_path` → `[]const []const u8`, max 16 segments |
| target model | exactly one target per path, resolved while writing |
| `modifiedCount` | byte comparison in `engine.replace` |

Two of these rows shape the design, and both help.

**`modifiedCount` needs no new work.** `n_modified` is incremented only when
`engine.replace` returns `.modified`, which depends on whether the serialized
bytes changed: "a write that would store the same bytes is neither logged nor
counted". Once the corruption stops, an update whose filters match nothing
leaves the document byte-identical and reports `modifiedCount: 0` correctly.
**5 of the 14 corpus failures are `modifiedCount` assertions and need no
counting work.** (The runner reports the first failing assertion, so some of
those 5 also have a wrong outcome behind them. None of them needs a *counter*.)

**`update.apply` has no access to the filter.** This is the one real
architectural choice, and it separates the three operators:

- `$[]` and `$[<ident>]` need the document and the filter *list*. Both can be
  passed down. Nothing else is required.
- `$` needs **which element the query matched**. That information exists only
  during query evaluation and is discarded before `apply` is called. Three call
  sites (`cmd_update` at `commands.zig:1976`, `cmd_find_and_modify` at `:2099`,
  and `:4131`) would each have to carry a matched index from the match into the
  update.

So `$` is the same *refusal* but a different *implementation*, and it can be
scheduled separately.

---

## 3. The gate named in the plan cannot see the worst of this

M3's gate in PLAN §3 reads: *"remaining crud coverage; e2e3/e2e4 green"*.

- **`e2e3.js` and `e2e4.js` contain zero occurrences** of `arrayFilters`, `$[`,
  or a positional path. They pass today, they would pass with every version of
  this bug, and they will pass after it is fixed. As a gate for this work they
  measure nothing.
- **The crud corpus covers `$[<ident>]` only.** Five files use it. Four produce
  the 14 failures, and `client-bulkWrite-update-options.json` is skipped
  entirely (needs server ≥ 8.0).
- **The corpus has no `$[]` case and no bare `$` case.** A grep over the whole
  pinned unified corpus finds zero.

That last point is the key finding. A fix limited to what the gate measures
would leave `$` and `$[]` still overwriting arrays with `{"$": {...}}`. The
scorecard would show 14 new passes while two of the three ways to destroy a
client's data remained. **The gate would certify the bug as fixed.**

The 14 cases:

| file | cases | first failing assertion |
|---|---|---|
| `updateOne-arrayFilters.json` | 5 | 3 outcome, 2 modifiedCount |
| `bulkWrite-arrayFilters.json` | 3 | 2 outcome, 1 modifiedCount |
| `findOneAndUpdate-arrayFilters.json` | 3 | 3 outcome |
| `updateMany-arrayFilters.json` | 3 | 1 outcome, 2 modifiedCount |

---

## 4. What the fix must look like, from measurement

Recorded because none of it can be guessed, and two of these points contradict
how `set_path` behaves today.

### One path can name many targets

```
y.$[].c.$[].d   on   y: [ {c: [{d:1},{d:2}]}, {c: [{d:3}]} ]
  -> y: [ {c: [{d:0},{d:0}]}, {c: [{d:0}]} ]
```

This is a cross-product: three leaves, all written. `set_path`'s contract (walk
to one place, write there) cannot express it. The path model must become
*enumerate the matching targets, then apply the operator to each*. The
resolution must also sit **below** the operator dispatch, because `$unset`
through `$[i]` works the same way (measured).

### A positional segment never creates anything

This reverses the current rule. `$set: {'a.b': 1}` on a document without `a`
creates the intermediate document. That is MongoDB's rule and `set_path`
implements it. But:

| situation | mongod |
|---|---|
| `y.$[i].b` where `y` is missing | error 2, "The path 'y' must exist in the document in order to apply array update" |
| `y.$[i].b` where `y` is `5` | error 2, "Cannot apply array updates to non-array element y: 5" |
| upsert with `$[i]`, nothing matched | error 2, same "path must exist"; the upsert gets no special case |

So a positional segment filters what exists and never creates anything. The
upsert row means no separate upsert path is needed.

### Identifiers are matched as a query against each element

`arrayFilters: [{'i.b.q': 2}]` selects elements whose nested `b.q` is 2, and
operators work (`{'i.b': {$gte: 0}}` matched every element). Each filter is an
ordinary query document, rooted at the identifier, evaluated against each array
element. `query.matches` should apply directly, with the identifier stripped
from the front of each key.

### The refusals, measured

| condition | code | message |
|---|---|---|
| identifier in path with no matching filter (including no `arrayFilters` at all) | 2 | `No array filter found for identifier 'k' in path 'y.$[k].b'` |
| identifier is not lowercase-alphanumeric | 2 | `Error parsing array filter :: caused by :: The top-level field name must be an alphanumeric string beginning with a lowercase letter, found '1x'` |
| the path's array does not exist | 2 | `The path 'y' must exist in the document in order to apply array update` |
| the path's element is not an array | 2 | `Cannot apply array updates to non-array element y: 5` |
| `$` when the query did not match the array | 2 | `Plan executor error during update :: caused by :: The positional operator did not find the match needed from the query.` |
| a filter entry the update never uses | 9 | `The array filter for identifier 'i' was not used in the update { $set: { y.b: 2 } }` |
| two filters with the same identifier | 9 | `Found multiple array filters with the same top-level field name i` |
| a filter with no top-level field | 9 | `Cannot use an expression without a top-level field name in arrayFilters` |
| a filter with two top-level fields | 9 | `Error parsing array filter :: caused by :: Expected a single top-level field name, found 'i' and 'j'` |
| `arrayFilters` not an array | 14 | `BSON field 'update.updates.arrayFilters' is the wrong type 'string', expected type 'array'` |

Roughly: *9 = the `arrayFilters` array checked on its own*, *2 = anything that
needs the update document or the stored document*. **This is not a clean
rule** and should not be turned into one. "identifier is not
lowercase-alphanumeric" has the same `Error parsing array filter` prefix as the
9s but is a 2. The codes are recorded as measured. Deriving them from an
invented rule would get that row wrong, and this repository has made that
mistake three times.

`UpdateError` is a closed set used at three call sites, which currently map
everything to `bad_value(reply, "bad update")`. Ten distinct refusals with two
codes and specific messages do not fit that. The error → reply mapping must move
or be widened.

---

## 5. Gate options

### Option A: the 14 corpus cases

*"`updateOne`/`updateMany`/`findOneAndUpdate`/`bulkWrite`-arrayFilters: 0 fail."*

Cheap, external, already written. Per §3, it would certify the bug fixed while
`$` and `$[]` still destroy arrays. It is the plan's implied gate, and the
measurement alone rules it out.

### Option B: the 14, plus a purpose-built positional corpus

Option A plus a recorded corpus for the two operators the pinned suite misses,
built like `tests/spec/aggregate/`: inputs written in `sources/`, every
expectation recorded from mongod 8.3.7 by a `record.js`, run through the shared
runner with `--suite-dir`.

That machinery exists and was built for this case. The M2.5 corpus caught
`$avg` over a group with no numbers returning `0` instead of `null`. No
hand-written expectation would have contained that, because the author would
have written down what they believed. The same applies here even more: the
assumptions in §4 about `$[]`, missing paths and upserts were found wrong when
they were measured.

Cost: one `sources/positional.json` and one recorder run. The recorder is ~120
lines and already exists for aggregation. The update shape needs its own, but
the pattern carries over.

### Option C: differential fuzzing against mongod

Generate random documents and random positional updates, apply them to both
servers, and compare. This gives the best coverage of the target-enumeration
logic, which is where the cross-product and the create-nothing rule are most
likely to break.

Rejected as *the gate* for the same reasons M2 rejected it: it cannot be
committed as a reproducible artifact, a failing run names a random seed instead
of a behaviour, and it needs a live mongod. Useful as a one-off during
development, not as what a milestone is judged on.

### Option D: refuse, do not implement

Detect `$`, `$[]` and `$[<ident>]` and return BadValue instead of corrupting
the document. Gate: the 14 cases fail *with the right code* instead of passing.

This option deserves serious consideration. It stops the data loss in about a
day, it applies the M2 rule exactly ("refuse what the engine does not
implement"), and it can ship before the real implementation is designed. It
leaves 14 cases failing.

---

## 6. Recommendation

**Option D first, as its own commit, then Option B.**

The two halves of the problem differ in urgency and size:

- The data loss is a bug. It is remotely reachable and needs no feature work to
  fix. Every day it stays in `main`, the server can silently destroy an array.
  Refusing costs a path scan and a `BadValue`.
- The feature is a redesign of the path model: one path to many targets,
  resolution below operator dispatch, and a create-nothing rule that reverses
  the current one. It should be designed against a corpus, not rushed to stop a
  bug.

Shipping D first also keeps B's corpus independent of the implementation. It is
recorded against mongod while this server refuses cleanly, so every expectation
exists before any implementation code. M2.5's corpus worked the same way: each
tier was recorded failing and then fixed until it passed.

Within B, do `$[]` and `$[<ident>]` together (same plumbing; both need only the
document and the filters), and `$` after (it needs the matched index carried out
of query evaluation at three call sites).

---

## 7. What this review does not cover

- **The other M3 operators.** `$setOnInsert`, `$addToSet`, `$mul`, `$min`/`$max`,
  `$pop`, `$pullAll`, `$currentDate`, pipeline-form updates. Independent of this
  work. The ~10 pipeline-update failures are a separate design question.
- **Index correctness after a positional update.** A multikey index over `y.b`
  must be regenerated when an element changes. The normal `engine.replace` path
  probably handles this, since it re-derives entries from the new document, but
  that is an assumption, not a measurement. It needs a test in whichever option
  is chosen.
- **`max_path_segments = 16`.** Whether a positional segment counts as one or
  two, and what mongod's own limit is. Not measured.
- **`$` in a projection** (`{'y.$': 1}`). Same sigil in a different position;
  not in scope here.
- **The unknown-operator gap** recorded in PLAN §6 during the `distinct` work
  (`{x: {$bogus: 1}}` matches nothing instead of returning an error). Same class
  of silent wrong answer, different code path, still open.
