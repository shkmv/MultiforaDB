# M4.5 design review — the cluster clock

The last row of M4.5. `PLAN.md` §3 has listed it since amendment A7 — "then the
cluster clock" — and priced none of it; `docs/M4_5_RETRYABLE_WRITES_DESIGN_REVIEW.md`
§9 deferred it by name. This measures it, before any code, like the five
reviews before it.

Everything below was measured on 2026-08-11 against a single-node replica set
`rs0` and a standalone, both mongod 8.3.7, over raw OP_MSG.

---

## 1. What it is on the wire

Two fields, on **every reply including errors**:

```json
"operationTime": Timestamp(1786450809, 2),
"$clusterTime": {
  "clusterTime": Timestamp(1786450809, 2),
  "signature": {"hash": BinData(0, <20 zero bytes>), "keyId": NumberLong(0)}
}
```

A `Timestamp` is `(wall seconds, ordinal within that second)`. The standalone
sends **neither**, on any command, which is why this server sends neither
today and why nothing in the suite has ever asked for them.

The signature is not a thing to invent or omit: unauthenticated, mongod sends
twenty zero bytes and `keyId: 0`, so sending exactly that is reproducing its
answer rather than faking one. It becomes real only with a key server, which
this project does not have and is not planning.

## 2. The three things the measurement contradicted

Each of these is what I would have recalled, and each is wrong.

**`afterClusterTime` in the future is not waited for. It is refused, instantly.**

```
afterClusterTime +0s    ok=1                       0ms
afterClusterTime +1s    ok=0  InvalidOptions (72)  0ms
afterClusterTime +60s   ok=0  InvalidOptions (72)  1ms
```

> readConcern afterClusterTime value must not be greater than the current
> clusterTime. Requested clusterTime: { ts: Timestamp(...) }; current
> clusterTime: { ts: Timestamp(...) }

Not "block until the node has caught up, then MaxTimeMSExpired" — a plain
comparison against the current clock, at one second of granularity, answered
before `maxTimeMS` is looked at. On a primary there is nothing to catch up
*to*: the primary **is** the clock. Waiting is a secondary's problem, and a
single-node set has no secondaries.

**The clock does not tick on its own.** Idle for three seconds, `$clusterTime`
did not move: `1786450809.3 -> 1786450809.3`. It advances when a write
advances it, and otherwise stands still. So a clock driven entirely by writes
is not an approximation of what mongod does here — it is what mongod does here.

**A client can push the clock forward, a long way.** Gossiping a
`$clusterTime` of +1 s, +10 s, +60 s, +600 s and +3600 s was accepted every
time and the server's own clock followed each one. Only at +400 days did it
answer `ClusterTimeFailsRateLimiter (205)`. The bound exists and is
`maxAcceptableLogicalClockDriftSecs`, a year by default.

That third one composes with the first in a way worth saying out loud: the
refusal in §2's first row is **not** a safety check against a client. A client
that wants a future `afterClusterTime` accepted has only to gossip the clock
there first. It is a consistency check, not an authorization one, and
implementing it as though it were the latter would be implementing the wrong
thing.

## 3. The rest of the table

| | measured |
|---|---|
| `afterClusterTime` with `local`, `majority`, `snapshot` | accepted |
| `afterClusterTime` with `linearizable` | InvalidOptions (72), "afterClusterTime field can be set only if level is equal to majority, local, or snapshot" |
| `afterClusterTime` on a **write** | accepted |
| `afterClusterTime` on a standalone | IllegalOperation (20), "Cannot specify afterClusterTime readConcern without replication enabled" |
| a gossiped `$clusterTime` on a standalone | **accepted**, silently |
| `operationTime` vs `$clusterTime` on one node | identical in every reply observed |

The last standalone row is the odd one and it decides a shape: the two halves
are independent. A deployment with no clock of its own still *accepts* gossip;
it simply has nothing to expose. So "emit" and "accept" are separable, and a
server can honestly do the second without the first.

## 4. What this engine already has, and what that makes the row

**Causal consistency is already satisfied here, and not approximately.**
`db.zig:5` — "All mutations are logged and synced before they become visible" —
and `db.zig:1510` reserves, appends, fsyncs, and only then publishes. There is
one node. So a read that begins after a write was acknowledged already sees
that write, on any connection, with no clock involved.

That is the whole reason this row is *protocol* rather than *mechanism*. What
has to be built is a number that goes up, not a wait:

1. **A monotonic timestamp source.** `(wall seconds, ordinal)`, the ordinal
   resetting each second, never going backwards even if the wall clock does.
2. **Emit it** as `operationTime` and `$clusterTime` on every reply, errors
   included (§1).
3. **Accept gossip** and advance to the maximum, bounded (§2).
4. **Judge `afterClusterTime`** by comparison, with mongod's two messages and
   the level table (§3).

No waiting appears anywhere in that list, and the measurement is why.

**One thing does need durability.** The clock must not go backwards across a
restart, or a client holding a timestamp from before the restart gets its
`afterClusterTime` refused for a write that did happen. Wall seconds mostly
handle it, and a wall clock that steps back does not. The catalog already grew
a trailing section for the session table in step 4 of the retryable-write row,
and this is a second one costing eight bytes — with the same version-1
tolerance, so a database written before it opens with the clock at zero and
the first write moves it to now.

## 5. Why it cannot land in halves

Emitting `operationTime` is what *turns on* `afterClusterTime`: a driver
attaches it only once its session has an `operationTime` to attach, which is
exactly the reasoning `PLAN.md` §6 recorded in M1 for not echoing `lsid`, read
in the other direction. So emitting without judging would make every causally
consistent read fail against a server that had been fine a commit earlier.

This is the same shape as the advertisement and retryable writes, and it has
the same answer: they are one change. It is worth noticing that the *current*
state is coherent rather than accidental — this server advertises a replica set
and emits no `operationTime`, so no driver sends `afterClusterTime`, which is
why the scorecard did not move when the advertisement landed.

## 6. What to refuse rather than approximate

- **`linearizable` beside `afterClusterTime`** gets its own message, not the
  generic one. Cheap, and the two are distinguishable in the measurement.
- **The signature stays the unauthenticated one.** Twenty zero bytes and
  `keyId: 0` is mongod's answer without a key server, not a placeholder for
  one.
- **The drift bound is kept and named.** A year is absurd as a security
  boundary and is not one; it is there so a corrupted timestamp cannot push the
  clock to the end of time and make every subsequent `afterClusterTime`
  refusable. Reproducing the number is reproducing the intent.
- **`atClusterTime` is not covered by this row.** It belongs to snapshot reads,
  which need MVCC — the same refusal `PLAN.md` §6 already records for
  `readConcern: snapshot`, and for the same reason.

## 7. The order

1. **The clock itself** — monotonic source, its catalog section, and a unit
   test that it survives a restart and a wall clock that steps backwards.
2. **Emit and accept**, in one commit, with the `afterClusterTime` judgement:
   §5 is why they cannot be two.
3. **The three concern cells the advertisement broke** (`PLAN.md` §6):
   `linearizable` should simply be accepted now, `w: 2` reconsidered, and
   `snapshot` still refused. Re-recording `tests/spec/concerns/` against a
   replica set is this step, and its recorder has to stop refusing one.

## 8. What the gate is

There is no upstream suite for this that this repository can run: the
`sessions` and `causal-consistency` files are failpoint-gated and topology
`replicaset`, the same wall the transaction and retryable-write rows hit. The
honest gate is the sixth corpus's own harness, extended — `tests/spec/retryable/`
already speaks raw OP_MSG, which is what it takes to send a `$clusterTime` a
driver would never send.

Two things it must cover that no driver will produce: a gossiped clock from the
future, and an `afterClusterTime` the server has not reached. Both are one
line over a socket and neither is expressible through `run.js`.

## 9. Not covered

`atClusterTime` and snapshot reads (§6); the key server and a real signature
(§1); `$configTime`/`$topologyTime`, which are sharding's; and the transactions
themselves, whose lock-model question M4's review §7 left open and which is
what remains of this milestone after this row.
