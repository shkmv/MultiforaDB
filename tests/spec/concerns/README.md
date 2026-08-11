# The read/write-concern corpus

**Re-recorded against a replica set, and red on purpose: 44 of 57.** This
server calls itself a replica set as of M4.5, so a standalone's answers stopped
being the ones it owes. The three sections below say what each red is and which
of them is a refusal rather than a gap.

## Where it stands

```
read-concern      16 pass   4 fail
session-commands  18 pass   0 fail
write-concern     10 pass   9 fail
```

**`readConcern: snapshot` — 4 cases, a refusal to fix.** A real set accepts it;
this engine has no MVCC, and serving a non-snapshot read under a name that
promises one is the lie M4's review would not ship for transactions. These stay
red until there is something to snapshot, and that is a milestone rather than a
commit.

**`writeConcern` with an unsatisfiable `w` — 8 cases, not done.** Measured, and
larger than a code swap: mongod **performs the write** and reports the failure
beside `ok: 1` as a `writeConcernError` — 100 `UnsatisfiableWriteConcern` ("Not
enough data-bearing nodes") for a numeric `w` over one, 79
`UnknownReplWriteConcern` for a mode name it does not know. This server refuses
the command up front with BadValue and writes nothing, so the difference is the
*semantics*, not the number. One of the red cases is literally named "a refused
write concern writes nothing", which on a replica set is no longer true.

**`createIndexes` omits `commitQuorum` — 1 case.** A replica set answers it and
this server does not. Found here, not about concerns, recorded in `PLAN.md` §6.

## What re-recording settled

Two things that had nothing to do with concerns and that only a re-recording
could have surfaced:

- **`commitTransaction`/`abortTransaction` are refused for the *database*
  first** — Unauthorized (13), "may only be run against the admin database",
  anywhere but `admin`. A standalone's not-a-replica-set refusal fired before
  that check could matter, so the rule was invisible while the corpus recorded
  one. Fixed in the same commit that found it, because it is the corpus's own
  subject rather than a bug it stumbled over.
- **`readConcern: linearizable` is accepted.** On a set whose primary cannot be
  deposed it is trivially satisfiable, and a server calling itself one has no
  business answering NotAReplicaSet. Also fixed.

## Two things the recorder has to get right

**It records against a replica set and refuses a standalone** — the exact
reverse of what it did until M4.5, and for the reason above.

**Four fields are stripped and one is masked.** `$clusterTime`,
`operationTime`, `electionId` and `opTime` are what the *deployment* is rather
than what a concern did, and they carry a wall-clock timestamp: recording them
made two consecutive recordings disagree on every case. The same four
`tests/spec/retryable/raw.js` strips. `atClusterTime` is *masked* rather than
stripped, because a snapshot read answering with the time it read at is the
concern's behaviour — only the value is unpredictable. Two consecutive
recordings are now byte-identical.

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
