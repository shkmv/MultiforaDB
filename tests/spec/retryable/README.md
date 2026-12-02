# The retryable-write corpus

**All cases pass as of step 3. M4.5 is complete as of step 5.** The corpus was
recorded failing on purpose and kept failing for two commits. "Where it stands"
below records what each step changed.

At the start of M4.5,
[the retryable-write review](../../../docs/M4_5_RETRYABLE_WRITES_DESIGN_REVIEW.md)
found that the existing runner could neither run the upstream failpoint cases
nor send exact duplicate statements. P4 added upstream failpoint support.
[This raw-wire corpus and the upstream suite](../README.md) now complement each
other.

## Why this one has its own harness

The six local unified corpora drive the official driver through
`tests/spec/run.js`. This one cannot, and not because the runner is missing a feature.
**The driver replaces `lsid` with its own implicit session and manages
`txnNumber` itself.** A retry is the same `(lsid, txnNumber, stmtId)` arriving
twice, and the driver will not produce one on request. The first attempt to
measure this through `db.command()` collapsed twenty probes into one implicit
session and produced an error caused by the harness.

Upstream's approach is `configureFailPoint`: the driver emits a real retry
because a real acknowledgement is lost. That is why **31 of the 35 upstream
retryable-write files need one**, and why **none of the 35 runs on a standalone
topology**. Sending the duplicate by hand needs no failpoint and no server
support, only a socket.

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

The raw runner connects to an existing server and does not start one. Keep the
default replica-set advertisement enabled. `crash.js` starts its own server and
manages its own files. `--suite-dir tests/spec/retryable` does not run this
corpus.

`record.js` refuses to run against a standalone, because a standalone answers
transaction numbers with IllegalOperation. The committed concerns corpus now
also uses a replica-set reference; its README has the earlier standalone
results.

## Two things the harness must get right

**Sessions are named by a small integer and salted with a per-process nonce.**
A server remembers a session's highest transaction number for thirty minutes.
With a fixed session id the second run disagrees with the first: `txnNumber: 1`
is a fresh write the first time and `TransactionTooOld` every time after.
Recording was not reproducible until the nonce was added. Two consecutive
recordings now produce byte-identical files.

**Compare the code, not the message.** The other four recorders follow the same
rule. Here it is required: `TransactionTooOld`'s message quotes the session's
UUID, which the nonce varies. The rule also applies inside `writeErrors`, so it
covers both places where an error appears.

Otherwise replies are compared whole, including extra keys. `retriedStmtIds` is
the only part of this feature a client can observe, so a reply without it is
not one mongod would send. `$clusterTime`, `operationTime`, `electionId` and
`opTime` are removed from both sides. They describe the deployment, not the
retry.

## Where it stands

```
retryable-writes.json    22 pass   0 fail
```

Recorded against mongod 8.3.7 in a single-node replica set.

1. ~~this corpus, recorded red~~: 2/22
2. ~~the session table, in memory~~: `src/session.zig`, still 2/22
3. ~~the four commands recording and replaying~~: **22/22**
4. ~~persistence across a restart~~: `crash.js`
5. ~~the replica-set advertisement~~: completed; it moved no cases here

**This file was expected to stay at 2 until step 5. That expectation was
wrong.** The design review's §1 argued that a retryable write cannot be
observed before the advertisement: a client able to send one has already been
told by the handshake not to. That holds for a driver. It does not hold for
this corpus, which was built to avoid the driver; it is §5's answer to §1's
problem, and it also removes §1's conclusion.

Only one ordering constraint remains. The advertisement cannot land before the
feature, because `setName` makes every driver attach a transaction number to
every write. The feature can land, and be measured, well before the
advertisement. Steps 3 and 4 change this file. Step 5 changes `hello` and every
assertion in the repository that reads it.

Reaching 22/22 also required a fix outside this feature. A duplicate-key
`writeError` carried `{index, code, errmsg}`, while mongod's also carries
`keyPattern` and `keyValue`. This corpus failed on it because it compares
replies whole. It was not the first test to show the problem: the crud suite
has a case named `findOneAndUpdate DuplicateKey error is accessible`, which had
been failing on `keyPattern: missing from actual` all along. The fix has its
own commit, and the scorecard went from 228 to 229.

## What recording showed

| | mongod |
|---|---|
| retryable commands | `insert`, `update` with `multi: false`, `delete` with `limit: 1`, `findAndModify` |
| `update` with `multi: true`, `delete` with `limit: 0` | accepted, then a per-statement writeError code 72 beside `ok: 1` |
| `find`, `createIndexes`, `drop`, `aggregate` | NotARetryableWriteCommand (50768) |
| the key | `(lsid, txnNumber, stmtId)`; the command's content is not part of it |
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

This corpus cannot produce a real retry, one caused by a lost acknowledgement
instead of a client sending the same key twice. The two are identical on the
wire, so the substitution is valid. A bug that depends on the server crashing
between the two arrivals is not visible here.

`crash.js` covers that case: SIGKILL, reopen, retry, assert one document. It
runs two rounds, because the record can be in two places and a short test only
reaches one of them:

1. the log;
2. the catalog section, after a checkpoint has truncated the log past the
   record. The design review was about this round.

```sh
node tests/spec/retryable/crash.js
```

The first version of `crash.js` tested nothing, and only a mutation showed it.
It wrote a fixed amount of filler to trigger a checkpoint, the checkpoint did
not run, and disabling the catalog section entirely left the test passing. It
now writes until it sees the log shrink, and asserts that it did. With that
change the same mutation makes the catalog round fail. The first valid run also
found a real bug: the section was written after the catalog's checksum instead
of inside it, so every reopen rejected the whole catalog and fell back to a
full replay.
