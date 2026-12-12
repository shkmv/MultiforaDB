# M2 design review: aggregation expansion

PLAN §3 gives M2 one line of scope ("pipeline stages and expression engine,
tiered scope defined at M2 design review") and one line of gate ("aggregate
spec suite green"). §6 lists the three questions it deferred: the
stage/expression tiers, which spec files are the gate, and whether
`$lookup`/`$unwind`/`$facet` are in the first cut.

This document answers them. It also reports one finding that must be settled
before the rest.

Everything below is measured against the M1 tip (`d5a8b48`) unless stated
otherwise.

---

## 1. The gate named in the plan does not exist

`mongodb/specifications` has no aggregation suite. The `source/` directories at
the pinned commit are: `auth`, `bson-*`, `causal-consistency`,
`change-streams`, `client-side-encryption`, `collation`,
`collection-management`, `command-logging-and-monitoring`, `compression`,
`connection-*`, `crud`, `gridfs`, `index-management`, `load-balancers`,
`logging`, `read-write-concern`, `retryable-*`, `run-command`, `sessions`,
`server-discovery-and-monitoring`, `server-selection`, `transactions`,
`unified-test-format`, `versioned-api`, and a few others. There is no
`aggregation`.

The thirteen `aggregate-*.json` files we run live inside `crud`. They test the
aggregate **command surface**: cursor and `batchSize`, `readConcern` and
`readPreference` routing, the write semantics of `$out`/`$merge`, `collation`,
`let`, `allowDiskUse`, `rawData`. They barely test stages and do not test
expressions at all. `$lookup`, `$unwind`, `$facet`, `$addFields` and
`$replaceRoot` do not appear anywhere in the pinned corpus.

So "aggregate spec suite green" is not a gate for the milestone the scope line
describes. It gates a much smaller milestone that shares the command name.
**Whichever option §4 picks, PLAN's M2 gate line must be rewritten.** That is
the first decision this review asks for.

Current state of the corpus, for reference:

```
aggregate-*.json overall     9 pass   13 fail   19 skip
```

| failure | cases |
|---|---|
| `$merge` unimplemented | 5 |
| `$out` unimplemented | 3 |
| `db.aggregate()` (`{aggregate: 1}`, no collection name) | 3 |
| `collation` in aggregate | 1 |
| `let` | 1 |

All 19 skips are environmental: 10 distinct requirements, some covering a whole
file (`needs topology replicaset`, `needs server >= 5.0`, `needs
server >= 8.2.0`, `needs server <= 4.2.99`). None can pass on a standalone, so
"green" read literally is unreachable for that reason alone. The gate must be
stated as *0 fail*, not *all pass*.

---

## 2. Current state of the implementation

**Seven stages**, all in one `if/else if` chain in `cmd_aggregate`:
`$match`, `$sort`, `$skip`, `$limit`, `$project`, `$group`, `$count`.
Any other stage returns `Location40324`, with the code verified against a real
mongod.

(`$set` and `$unset` exist in the tree as **update operators** in
`src/update.zig`. They are not pipeline stages. An earlier count of nine stages
in this project's notes was wrong.)

**There is no expression engine.** `$field` path resolution is written inline in
two places inside `run_group`, and nowhere else. `$sum` is the only accumulator.

The missing pieces matter because of *how* they fail. Tested against a live
server on three documents (`{g:'a',x:10}, {g:'a',x:20}, {g:'b',x:30}`):

| pipeline | answer | correct answer |
|---|---|---|
| `$group: {_id:'$g', s:{$sum:'$x'}}` | `[{a,30},{b,30}]` | ✅ |
| `$group: {_id:'$g', a:{$avg:'$x'}}` | `[{a,0},{b,0}]` | `[{a,15},{b,30}]` |
| `$group: {_id:'$g', m:{$max:'$x'}}` | `[{a,0},{b,0}]` | `[{a,20},{b,30}]` |
| `$group: {_id:'$g', p:{$push:'$x'}}` | `[{a,0},{b,0}]` | arrays |
| `$group: {_id:{g:'$g'}, n:{$sum:1}}` | one group, `_id` = `{"g":"$g"}` | two groups |
| `$project:{g:1}` then `$match:{x:10}` | matches | matches nothing |
| `$group: {_id:{$literal:1}, ...}` | `_id` = `{"$literal":1}` | `_id` = `1` |
| `$addFields` | `Location40324` | (unimplemented) |

**Six of those eight are wrong answers returned with `ok: 1`.** Only
`$addFields` returns an error. This should drive the milestone. An unrecognised
stage produces a bug report. An `$avg` that returns `0` produces a wrong report
that nobody notices. This is the class of bug the M1 spec-runner work targeted,
and the corpus cannot detect any of it because it has no stage tests.

**The current pipeline model cannot support the milestone.** The stream is a
materialized window `[start, end)` over either slab offsets or generated
documents, and each stage moves the bounds. That works for the filtering and
reordering stages and nothing else:

- `$project` is not a stage transform. It sets a variable that is applied once,
  at emit. Only the last `$project` in a pipeline has any effect, and a `$match`
  after a `$project` sees the unprojected document.
- `$unwind` is 1→N. A window over the input cannot express that.
- `$lookup` needs a second collection under a second lock, inside a stage.
- `$facet` needs the same stream fed into several independent sub-pipelines.
- `allowDiskUse` is accepted and ignored. `$group` and `$sort` have no memory
  bound. The three passing `allowdiskuse` cases pass because the option is
  parsed, not because anything spills to disk. `src/spill.zig` exists and is
  used by index builds, not here.

So M2 is not "add stages to the chain". It is: build an expression evaluator,
change the stream model to a per-stage document iterator, and then add stages,
which become cheap. Adding stages before those two exist adds more silent wrong
answers.

---

## 3. What that implies for tiers

The dependency order is forced:

**Tier 0: refuse what is unimplemented (no new features).** Return an error
instead of `0` for unknown accumulators, non-path expressions where a path is
expected, and `$project` anywhere but last. Each becomes an error with a code
measured against mongod. This is small, and it turns six silent wrong answers
into six errors. It is also the only tier that makes the later ones measurable,
for the same reason Stage 1 came before Stage 3 in M1.

**Tier 1: the expression engine.** An evaluator over `bson.Value`: field
paths, `$literal`, comparison and boolean operators, arithmetic,
`$cond`/`$ifNull`/`$switch`, string and date operators. Everything above depends
on it, including `$project`'s computed fields and `$group`'s `_id`.

**Tier 2: the stage iterator.** Replace the window with a per-stage pull model,
so a stage can emit more or fewer documents than it consumed. `$project` becomes
a real transform. This tier includes `$addFields`/`$set`, `$unset`,
`$replaceRoot`, `$unwind`, `$sortByCount`.

**Tier 3: the accumulators.** `$avg`, `$min`, `$max`, `$first`, `$last`,
`$push`, `$addToSet`, `$count`, `$mergeObjects`. Cheap once Tier 1 exists.

**Tier 4: the expensive stages.** `$lookup` (second collection, lock order),
`$facet` (sub-pipelines), `$unionWith`, `$graphLookup`. Each needs its own
design.

**Tier 5: the write stages.** `$out`, `$merge`. These are a write path written
as a stage, with their own durability and atomicity questions, not aggregation
work. They are also 8 of the 13 current `aggregate-*` failures.

**Independent and cheap:** `db.aggregate()` (`{aggregate: 1}`), 3 failures.
**Independent and not cheap:** making `allowDiskUse` work. This is a memory-bound
question for `$group`/`$sort` and belongs with whichever tier first lets them
hold a lot of data.

---

## 4. Gate options

Each option lists what it would prove and what it costs.

### Option A: "the aggregate command surface"

Gate: the 13 `aggregate-*.json` files in the crud corpus, minus the 13
environmental skips. Scope: Tier 5 + `db.aggregate()` + collation + `let`.

- **Proves:** the aggregate *command* works: cursors, read concern, write
  stages, database-level form.
- **Does not prove:** that any stage or expression is correct. All six silent
  wrong answers pass this gate.
- **Cost:** small. Two write stages and three small fixes.
- **Accurate name:** this is not "aggregation expansion". If chosen, M2 should
  be renamed and the aggregation engine moved to its own milestone.

### Option B: a hand-built stage corpus, modelled on mongod's own

Gate: a new `tests/spec/aggregate/` corpus in the unified format the runner
already reads, with cases ported from `mongod`'s `jstests/aggregation` and every
expected result **measured against mongod 8.3.7**, as was done for the cursor
and `lsid` error codes.

- **Proves:** what the milestone claims to build, to whatever tier depth the
  corpus covers.
- **Cost:** the corpus is a real second deliverable. The runner, the entity
  model, the matchers and `expectEvents` already exist, so the extra cost is
  writing cases, not infrastructure.
- **Risk:** a corpus we write ourselves can accidentally encode our own bugs.
  The mitigation is the one this project already uses: every expectation is
  measured against a real mongod before it is committed.

### Option C: differential against mongod

Gate: a harness that runs the same pipelines against MultiforaDB and mongod
8.3.7 and diffs the results, over generated pipelines and a fixed corpus.

- **Proves:** the most by far. It finds silent wrong answers automatically,
  without someone having to think of the test.
- **Cost:** mongod becomes a test dependency (it already is one for
  measurement, but not for the gate). Result ordering and floating-point
  formatting need normalising, and `$group` output order is unspecified.
- **Note:** this is a *harness*, not a corpus, so it complements B. B gives
  regression cases with committed expectations; C finds new ones.

### Option D: keep the plan's line and reinterpret "green"

Gate: `aggregate-*.json` at 22 pass / 0 fail / 13 skip, with the skips declared
out of scope.

- **Proves:** the same as A.
- **Why it is listed:** only to reject it explicitly. It reads as if the
  aggregation milestone were gated on aggregation tests, and it is not. If A is
  the decision, call it A.

---

## 5. Decision

**Taken: the command surface first (Option A as M2), the engine second (M2.5),
with Tier 0 folded into M2.** Recorded as PLAN amendment A6. The §3 rows are
rewritten and §6's deferred entry now points here.

The cost of this order: the engine is what gives wrong answers today, and this
order leaves them in place for one more milestone. Tier 0 makes that acceptable.
Every unimplemented construct stops returning `0` and returns an error instead,
so the wrong answers become visible while the command surface is built. Under
this order Tier 0 is required.

The review's own recommendation is kept below, so the argument that was
overruled stays readable if the decision is revisited.

## 5.1 Recommendation as written before the decision

**Tier 0 first, alone, before any scoping decision is final.** This is the same
argument that put `expectEvents` before the free list in M1. Six silent wrong
answers are six results that block any measurement past them. Turning them into
errors is a day's work and changes what every later number means. It will move
the scorecard *down*; that is expected.

**Then B as the gate, with C as the harness that feeds it.** Option A is real
work and should happen (the `$merge`/`$out` failures are 8 of 13). It should be
named for what it is and probably belongs in M6 (admin/ops) or its own small
milestone, not as the gate for an engine.

**Tiers 1→3 as M2 proper**, with Tier 4 explicitly out of the first cut. That
answers §6's third question: **`$unwind` yes**, since it comes free with Tier 2.
**`$lookup` and `$facet` no.** `$lookup` takes a second collection lock while
the pipeline holds one; that is a lock-order design question this milestone
should not include. `$facet` needs sub-pipeline execution, which should wait
until Tier 2's iterator is settled.

**One question this review cannot decide alone:** whether `allowDiskUse` must
work by the end of M2. It is currently accepted and ignored. That is the same
kind of false answer as `$avg` returning `0`: a client that passes it believes
it is protected. If the answer is yes, the memory bound on `$group`/`$sort`
moves into Tier 2.

---

## 6. What this review does not cover

- `$out`/`$merge` durability semantics (atomic swap? logged? crash behaviour?).
  Needed before Tier 5 is scoped.
- Whether the expression engine is shared with `update`'s pipeline-update form,
  which M3 will need. Probably yes; it affects where the code lives.
- Index use inside a pipeline beyond the existing leading-`$match` pushdown.

---

## 7. Post-decision measurement: the gate is not reachable either

Written after Tier 0 landed, when each of the 13 failures was examined
individually. Section 1 showed that the *corpus* named in the plan was the wrong
instrument. This section shows that the *target* set on the corpus we kept is
also unreachable. It was found only by opening each case.

| cases | what they need | milestone |
|---|---|---|
| 5 `aggregate-merge.json` | `$merge` with a plain `into` | M2, blocked below |
| 2 `aggregate-out.json` | `$out` with a plain target | M2, blocked below |
| 3 `db-aggregate*.json` | `$listLocalSessions` **and** `$addFields` | M4 + M2.5 |
| 2 `aggregate-let.json` | `let`, `$$var`, `$expr` | M2.5 |
| 1 `aggregate-collation.json` | a case-insensitive collation | M8 |

So **6 of 13 cannot pass in M2** whatever is built. The gate must read *0 fail
among the seven this milestone can reach*, with the other six named and
attributed. The three `db.aggregate()` cases need more than `{aggregate: 1}`:
implementing it fixes none of them, because each then fails on
`$listLocalSessions`. The design review called that line "orthogonal, and
cheap". It was cheap, and it fixed nothing.

### The seven need a decision outside this review's authority

`$out` and `$merge` write to a collection the pipeline is not reading. Three
parts of the current design conflict with that:

- `aggregate` is declared `.kind = .read`, and the dispatch contract says
  explicitly that "only `.write` commands may call engine mutation functions".
- Dispatch acquires locks from a **static table keyed on the command name**,
  before the handler runs, for the one collection named by the command.
- `Collection.lock`'s comment states the deciding invariant: *never more than
  one collection lock at a time*. Taking the target's exclusive lock while
  holding the source's shared lock breaks it.

This is the same objection that kept `$lookup` out of M2.5's first cut: "a
stage that takes a second collection's lock while the pipeline holds one is a
lock-order question that should not ride along". The review should have applied
it to the write stages at the same time and did not. That error is recorded here
instead of being silently corrected.

There are two possible fixes:

**(a) A pipeline that ends in a write stage is a write command.** Compute the
lock shape from the pipeline instead of the command name: catalog exclusive, no
collection lock from dispatch, and the handler takes source-shared, then
releases it, then takes target-exclusive. This is heavier than mongod and
serializes such an aggregate against the whole catalog, but it keeps every
existing invariant and treats the command as what it is.

**(b) The write stages run in the dispatch epilogue,** after every lock is
released, next to the commit and the checkpoint that already run there. The
handler stores what to write. This is cheaper and behaves better under
concurrency, but it changes the `.read`/`.write` contract, so the contract's
comment must be updated to say how and why.

Either way, the durability question stays open and goes with the chosen option.
mongod's `$out` replaces the target collection *atomically*, and this engine has
no cross-collection atomicity. A pipeline that fails after writing half its
output must not leave the target half-replaced.

**Decision: (b), the epilogue.** Taken after the options were written up. The
handler computes the output under the locks it already holds and stores it in
`Context.pending_write`. The epilogue applies it once every lock is released,
next to the commit and the checkpoint. The `.read`/`.write` contract's comment
was updated to say so and why.

Measured after: `aggregate-*.json` went from 9 pass / 13 fail to 16 pass / 6
fail, and the whole corpus from 194/97/196 to 201/90/196. The seven that moved
are the seven identified as reachable above, and the six that remain are the six
attributed to M2.5, M4 and M8.

**Durability follow-up.** The M2 implementation dropped the target before
inserting the replacement documents. The current epilogue prepares a private
replacement with the target's index definitions while holding the catalog
exclusively. It validates all output and persists the drop, create, index and
document operations together before publishing the replacement. A rejected
output leaves the old target and indexes visible. Larger standalone writes use
a WAL publication marker across multiple blocks. The Raft frame limit is
documented in [README.md](../README.md).
