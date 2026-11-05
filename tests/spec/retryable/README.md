# The retryable-write corpus

**Green as of step 3, and M4.5 is complete as of step 5.** It was recorded red on purpose and stayed red for two
commits; "Where it stands" below is the record of what each step moved.

At the start of M4.5,
[the retryable-write review](../../../docs/M4_5_RETRYABLE_WRITES_DESIGN_REVIEW.md)
found that the existing runner could neither run the upstream failpoint cases
nor send exact duplicate statements. P4 added upstream failpoint support;
[this raw-wire corpus and the upstream suite](../README.md) now complement one
another.

## Why this one has its own harness

The six local unified corpora drive the official driver through `tests/spec/run.js`.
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
# Start a separate disposable MultiforaDB server for replay:
# zig-out/bin/multiforadb --port 27020 --db /tmp/retryable-gate.log
node tests/spec/retryable/run.js --port 27020
```

The raw runner connects to an existing server; it does not spawn one. Keep the
default replica-set advertisement enabled. `crash.js` owns its server and files.
`--suite-dir tests/spec/retryable` does not run this corpus.

`record.js` refuses to run against a standalone, which answers transaction
numbers with IllegalOperation. The committed concerns corpus now uses a
replica-set reference too; see its guide for the historical standalone results.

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
retryable-writes.json    22 pass   0 fail
```

Recorded against mongod 8.3.7 in a single-node replica set.

1. ~~this corpus, recorded red~~ — 2/22
2. ~~the session table, in memory~~ — `src/session.zig`, still 2/22
3. ~~the four commands recording and replaying~~ — **22/22**
4. ~~persistence across a restart~~ — `crash.js`
5. ~~the replica-set advertisement~~ — completed; it moved no cases here

**This file was expected to stay at 2 until step 5, and that was wrong.** The
design review's §1 argued that a retryable write cannot be observed before the
advertisement, because a client that could exercise one is a client the
handshake has already told not to try. That is true of a *driver*. It is not
true of this corpus, which is the very thing built to get around it — §5's
answer to §1's problem, which nobody noticed also dissolved §1's conclusion.

So the ordering constraint that survives is only the one-directional half: the
advertisement cannot land before the feature, because `setName` makes every
driver attach a transaction number to every write. The feature can land, and be
measured, well before the advertisement. Steps 3 and 4 move this file; step 5
moves `hello` and every assertion in the repository that reads it.

It reached 22/22 by way of one thing that is not this feature at all: a
duplicate-key `writeError` carried `{index, code, errmsg}` where mongod's
carries `keyPattern` and `keyValue` too. Comparing replies whole is what made
this corpus fail on it — but it was *not* the first to notice, and the check
that it was cost nothing to make: the crud suite has a case named
`findOneAndUpdate DuplicateKey error is accessible`, which had been failing on
`keyPattern: missing from actual` all along. Fixed in its own commit; the
scorecard moved 228 to 229 for it.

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

## What this corpus cannot see, and what `crash.js` does

It cannot see a *real* retry — one caused by a lost acknowledgement rather than
by a client sending the same key twice. The two are identical on the wire, which
is what makes the substitution sound, but a bug that depends on the server
having crashed between the two arrivals is invisible here.

`crash.js` beside it is that case: SIGKILL, reopen, retry, assert one document.
Two rounds, because the record can live in two places and a short test only
reaches one of them — from the log, and from the catalog section after a
checkpoint has truncated the log past it. The second round is the one the design
review was about.

```sh
node tests/spec/retryable/crash.js
```

Its first version was **vacuous** and said so only under mutation: it wrote a
fixed amount of filler hoping to trigger a checkpoint, the checkpoint did not
fire, and disabling the catalog section entirely left the test green. It now
writes until it *observes* the log shrink and asserts that it did. With that in
place the same mutation turns the catalog round red — and it found a real bug on
the first honest run: the section was being written after the catalog's
checksum rather than inside it, so every reopen refused the whole catalog and
fell back to a full replay.
