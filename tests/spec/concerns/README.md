# The concerns corpus

M4's row: read concern, write concern, and the session commands.
`docs/M4_TRANSACTIONS_DESIGN_REVIEW.md` measured a standalone mongod 8.3.7
beside this server and found four divergences, two of which are lies rather
than gaps — `readConcern` and `writeConcern` are accepted and ignored
completely, so a client asking for `{level: "snapshot"}` is told it got a
snapshot and a client asking for `{w: 2}` is told two nodes acknowledged the
write. There is one node, and there is no snapshot.

As with `tests/spec/indexes/`, no test in this repository covered any of it.
`grep -c writeConcern` over the pinned crud corpus finds 39 files; every one of
them passes here partly because the option is discarded on arrival.

## The one rule

**Inputs are authored here; expectations are measured against a real mongod.**

```
tests/spec/concerns/
  sources/*.json      commands, authored
  record.js           runs them against mongod, writes the expectations
  *.json              generated, unified format, do not hand-edit
```

```sh
mongod --port 27099 --dbpath <dir>
node tests/spec/concerns/record.js --mongod-port 27099
node tests/spec/run.js --suite-dir tests/spec/concerns
```

The recorder refuses to run against a replica set. It is recording what a
*standalone* answers, and a replica set answers a third of these differently —
that difference is the whole subject of the design review.

Every case is a raw `runCommand`, because that is the layer these options live
at: the driver rewrites or refuses several of them before a server would see
them. Sources are plain JSON, like the index corpus, and it costs one case
here — `afterClusterTime` takes a timestamp, which the JSON grammar cannot
name, so it is measured in the review instead.

## Where it stands

Recorded against mongod 8.3.7 at **18 pass / 39 fail** — red by construction:

```
read-concern.json       5 pass   15 fail
session-commands.json  10 pass    8 fail
write-concern.json      3 pass   16 fail
```

## What recording it settled

Read concern is judged by **two** rules, not one, and the order matters:

| | mongod |
|---|---|
| `local`, `majority`, `available` on any read | ok |
| `linearizable`, `snapshot` on `find`/`distinct`/`aggregate` | NotAReplicaSet (123) |
| `snapshot` on `count`, `insert`, `findAndModify` | **InvalidOptions (72)** — a per-command support table is consulted first |
| a level outside the five | BadValue (2) |
| a level of the wrong type, or a `readConcern` that is not a document | TypeMismatch (14) |
| an unknown field beside `level` | IDLUnknownField (40415) |
| an empty `readConcern` | ok |

So a write *is* judged, which the source for that case originally guessed
wrong: it is judged by the support table rather than by the replica-set rule,
and answers 72 where a `find` answers 123.

Write concern:

| | mongod |
|---|---|
| `{w: 0}`, `{w: 1}`, `{w: "majority"}`, `{j: true}`, `{j: false}`, `{wtimeout: n}`, `{}` | ok |
| `{w: 2}` | BadValue (2) |
| `{w: "nope"}` | BadValue (2) |
| `{w: -1}`, `{w: 51}` | FailedToParse (9) — "not greater than 50" |
| `{j: "yes"}`, `{w: true}`, `{wtimeout: "soon"}` | TypeMismatch (14) |
| an unknown field | IDLUnknownField (40415) |
| a `writeConcern` that is not a document | TypeMismatch (14) |
| any of the above on a read, on `createIndexes`, on `drop` | judged the same way |

And one thing the corpus found that the review had not looked for:
**`txnNumber` must be a long, and an int32 is refused.** `reject_txn_fields`
accepts `.int32` beside `.int64`, so an `insert` carrying `txnNumber: 5` as an
int32 answers IllegalOperation (20) here and TypeMismatch (14) on mongod. M1
measured the type check with a long and never with an int; a plain-JSON source
produced the int by accident.

## What this corpus cannot see

The refusals it records are all *refusals*, so it cannot tell a server that
implements a concern from a server that refuses everything it cannot
implement — which is the honest position here and is what makes the corpus
sufficient for this row. What it would not catch is a future `w: "majority"`
that started meaning something: the recorded expectation is `ok`, and `ok` is
what an unimplemented option returns.

The `outcome` block on every case is the guard against the other failure mode.
A refusal has to happen *before* the write, and "a refused write concern writes
nothing" is red if the write lands first and the error is written after.
