# The concerns corpus

M4's row: read concern, write concern, and the session commands.
`docs/M4_TRANSACTIONS_DESIGN_REVIEW.md` measured a standalone mongod 8.3.7
beside this server and found four divergences, two of which are lies rather
than gaps — `readConcern` and `writeConcern` are accepted and ignored
completely, so a client asking for `{level: "snapshot"}` is told it got a
snapshot and a client asking for `{w: 2}` is told two nodes acknowledged the
write. There is one node, and there is no snapshot.

As with `tests/spec/indexes/`, no test in this repository covered any of it.
`grep -l writeConcern` over the pinned crud corpus finds 39 files, and not one
of them notices: every concern they send is one a standalone honours, so they
were passing for the right answer by the wrong route.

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

Recorded against mongod 8.3.7 at 18 pass / 39 fail — red by construction — and
since driven green:

```
read-concern.json      20 pass    0 fail   0 skip
session-commands.json  18 pass    0 fail   0 skip
write-concern.json     19 pass    0 fail   0 skip
```

The pinned crud+aggregate scorecard did not move — not by a case, not by a
byte. That was not the expectation: 39 of its files name a `writeConcern` and 8
name a `readConcern`, and until this row they were all discarded unread. Every
one of them turns out to ask for something a standalone honours (`w: 1`,
`w: "majority"`, `level: "local"`), so the corpus was passing them for the
right answer by the wrong route.

## What recording it settled

Read concern is judged by **three** rules in a fixed order — the shape, then a
per-command table of levels that command supports at all, then the deployment
— and the order is why one option produces four different codes:

| | mongod |
|---|---|
| `local` | ok, on every command |
| `majority`, `available` | ok on `find`, `count`, `distinct`, `aggregate`, `getMore`; **InvalidOptions (72)** on every other command |
| `linearizable` | NotAReplicaSet (123) on those five; 72 elsewhere |
| `snapshot` | 123 on `find`, `distinct`, `aggregate`, `getMore`; **72 on `count`**, which supports every level but that one; 72 elsewhere |
| a level outside the five | BadValue (2) |
| a level of the wrong type, or a `readConcern` that is not a document | TypeMismatch (14) |
| an unknown field beside `level` | IDLUnknownField (40415) |
| an empty `readConcern` | ok everywhere — it names no level, so it claims nothing |
| `afterClusterTime` | IllegalOperation (20) |
| `atClusterTime` | InvalidOptions (72) |

So a write *is* judged, which the source for that case originally guessed
wrong: by the support table rather than by the replica-set rule, answering 72
where a `find` answers 123. And the "not a document" message names the command
— except on `find`, which names `FindCommandRequest`, an IDL artefact
reproduced rather than tidied.

Write concern, same three phases:

| | mongod |
|---|---|
| `{w: 0}`, `{w: 1}`, `{w: "majority"}`, `{j: true/false/int}`, `{fsync: …}`, `{wtimeout: …}`, `{}` | ok |
| `{w: 2}` … `{w: 50}` | BadValue (2) — "when a host is not replicated" |
| `{w: "nope"}`, `{w: null}` | BadValue (2) — a non-majority mode |
| `{w: -1}`, `{w: 51}` | FailedToParse (9) — "not greater than 50" |
| `{w: true}` | FailedToParse (9) — "a number, string, or object" |
| `{w: {dc: 2}}` | **ok** — a tagged write concern, accepted on a node with no tags |
| `{w: {}}` | FailedToParse (9) — "tagged write concern requires tags" |
| `{j: "yes"}` | TypeMismatch (14) |
| `{wtimeout: <anything>}` | **ok** — never type-checked, string, bool or null |
| an unknown field | IDLUnknownField (40415) |
| a `writeConcern` that is not a document | TypeMismatch (14) |
| any `writeConcern` on `find`, `count`, `distinct`, `listIndexes`, `ping`, … | InvalidOptions (72), "Command does not support writeConcern" — but only after the grammar above has passed |

A fractional `w` is **truncated toward zero before anything is judged**, which
is measurable and nothing else would have suggested: `{w: 1.9}` is accepted,
`{w: 2.0}` is not, `{w: -0.5}` is accepted, and `{w: 51.5}` is refused with
"found: 51".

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
