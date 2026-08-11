# The retryable-write corpus

**This corpus is red on purpose, and will stay red for several commits.** See
"Where it stands" below for exactly what turns it green. Nothing is broken.

M4.5's first row. `docs/M4_5_RETRYABLE_WRITES_DESIGN_REVIEW.md` measured what a
retryable write is and found that this repository can neither run the upstream
suite for it nor express one through the runner it already has.

## Why this one has its own harness

The other four corpora drive the official driver through `tests/spec/run.js`.
This one cannot, and not because that runner is missing a feature: **the driver
replaces `lsid` with its own implicit session and owns `txnNumber` itself.** A
retry is precisely the same `(lsid, txnNumber, stmtId)` arriving twice, so the
driver is the one component that will not produce one on request. The first
attempt to measure this through `db.command()` collapsed twenty probes into a
single implicit session and produced an error that was an artefact of the
harness.

Upstream's answer is `configureFailPoint` — make the driver emit a real retry
by losing a real acknowledgement — which is why **31 of the 35 upstream
retryable-write files need one**, and why **none of the 35 runs on a standalone
topology**. Sending the duplicate by hand needs no failpoint and no server
support. It needs a socket.

```
tests/spec/retryable/
  raw.js              a raw OP_MSG client, shared by the two below
  sources/*.json      commands with a symbolic session, authored
  record.js           runs them against a replica set, writes the expectations
  run.js              runs them against this server
  *.json              generated, do not hand-edit
```

```sh
mongod --port 27098 --replSet rs0 --dbpath <dir>    # then rs.initiate()
node tests/spec/retryable/record.js --mongod-port 27098
node tests/spec/retryable/run.js
```

`record.js` refuses to run against a standalone: a standalone answers every
transaction number with IllegalOperation, which is M4's row and is already
covered by `tests/spec/concerns/`.

## Two things the harness has to get right

**Sessions are named by a small integer and salted with a per-process nonce.**
A server remembers a session's highest transaction number for thirty minutes,
so a fixed session id makes the second run disagree with the first —
`txnNumber: 1` is a fresh write once and `TransactionTooOld` forever after.
Recording was not reproducible until the nonce existed. Two consecutive
recordings now produce byte-identical files.

**The code, not the message** — the rule the other four recorders follow, and
here it is load-bearing rather than tidy: `TransactionTooOld`'s message quotes
the session's UUID, which the nonce deliberately varies. Applied inside
`writeErrors` as well, so one rule covers both places an error appears.

Replies are otherwise compared **whole**, including extra keys: `retriedStmtIds`
is the only part of this feature a client can observe, so a reply that omits it
is a reply mongod would not have sent. `$clusterTime`, `operationTime`,
`electionId` and `opTime` are stripped from both sides — they are what the
deployment is, not what a retry did.

## Where it stands

```
retryable-writes.json    2 pass   20 fail
```

Recorded against mongod 8.3.7 in a single-node replica set. The two that pass
are the two cases with no transaction number to honour: one sends `txnNumber`
with no `lsid` (InvalidOptions 72, which this server already answers), and one
sends a session with no transaction number at all.

Every other failure is the same line — `expected ok:1, got ok:0 (20
IllegalOperation)` — because this server is a standalone and a standalone
refuses transaction numbers. **That is the correct answer today.** It stops
being correct at step 5 below, and not before:

1. this corpus, recorded red ← *you are here*
2. the session table, in memory
3. the four commands recording and replaying
4. persistence across a restart
5. **the replica-set advertisement**, which is what makes 1–4 reachable

Steps 2–4 will not move this file, because a standalone refuses the command
before any of that code runs. It goes from 2 to 22 in one step, at step 5.
That shape is forced: advertising `setName` makes the driver attach a
transaction number to *every* write, so the advertisement cannot land before
the feature — and the feature cannot be observed before the advertisement.

## What recording it settled

| | mongod |
|---|---|
| retryable commands | `insert`, `update` with `multi: false`, `delete` with `limit: 1`, `findAndModify` |
| `update` with `multi: true`, `delete` with `limit: 0` | accepted, then a per-statement **writeError code 72** beside `ok: 1` |
| `find`, `createIndexes`, `drop`, `aggregate` | NotARetryableWriteCommand (50768) |
| the key | `(lsid, txnNumber, stmtId)` — **the command's content is no part of it** |
| the same key, a different document | replays the first result, writes nothing |
| the same key, a different *command* | likewise |
| explicit `stmtIds` | honoured, and they are the key |
| a retried insert with no `_id` | does not mint a second id |
| a retried `findAndModify` | identical `value` and `lastErrorObject`, applied once |
| a statement that failed | not recorded; the retry re-executes and fails again |
| a `txnNumber` below the highest seen | TransactionTooOld (225), used before or not |
| `endSessions`, then a retry | still replays |
| the retry, in the reply | `retriedStmtIds: [...]`, or `retriedStmtId` on `findAndModify` |

## What this corpus cannot see

It cannot see a *real* retry — one caused by a lost acknowledgement rather than
by a client sending the same key twice. The two are identical on the wire,
which is what makes the substitution sound, but a bug that depends on the
server having crashed between the two arrivals is invisible here. Persistence
across a restart is measured, and the review asks for it to be tested the way
`tests/fuzz/crash-fuzz.js` tests durability: kill after the acknowledgement,
reopen, retry, assert one document.
