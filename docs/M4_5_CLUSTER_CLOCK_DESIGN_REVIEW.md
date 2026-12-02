# M4.5 design review: the cluster clock

This is the last row of M4.5. `PLAN.md` §3 has listed it since amendment A7
("then the cluster clock") without estimating it, and
`docs/M4_5_RETRYABLE_WRITES_DESIGN_REVIEW.md` §9 deferred it by name. This
review measures it before any code, like the five reviews before it.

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
sends **neither** field on any command. That is why this server sends neither
today, and why nothing in the suite has asked for them.

The signature must be neither invented nor omitted. Without authentication,
mongod sends twenty zero bytes and `keyId: 0`, so sending exactly that
reproduces its reply. A real signature needs a key server, which this project
does not have and does not plan.

## 2. Three measurements that contradicted expectations

Each of these differs from what was expected.

**A future `afterClusterTime` is not waited for. It is refused immediately.**

```
afterClusterTime +0s    ok=1                       0ms
afterClusterTime +1s    ok=0  InvalidOptions (72)  0ms
afterClusterTime +60s   ok=0  InvalidOptions (72)  1ms
```

> readConcern afterClusterTime value must not be greater than the current
> clusterTime. Requested clusterTime: { ts: Timestamp(...) }; current
> clusterTime: { ts: Timestamp(...) }

The server does not block until it catches up and then return
MaxTimeMSExpired. It compares against the current clock, at one-second
granularity, before looking at `maxTimeMS`. A primary has nothing to catch up
*to*, because the primary **is** the clock. Waiting only matters on a secondary,
and a single-node set has no secondaries.

**The clock does not advance on its own.** After three idle seconds,
`$clusterTime` had not moved: `1786450809.3 -> 1786450809.3`. Writes advance it;
otherwise it stays still. A clock driven only by writes is therefore exactly
what mongod does here, not an approximation.

**A client can move the clock forward by a large amount.** Gossiping a
`$clusterTime` of +1 s, +10 s, +60 s, +600 s and +3600 s was accepted each time,
and the server's own clock followed. Only at +400 days did it return
`ClusterTimeFailsRateLimiter (205)`. The bound is
`maxAcceptableLogicalClockDriftSecs`, one year by default.

The third result affects the first: the refusal in §2's first row is **not** a
safety check against clients. A client that wants a future `afterClusterTime`
accepted only has to gossip the clock forward first. It is a consistency check,
not an authorization check, and implementing it as an authorization check would
be wrong.

## 3. The rest of the table

| | measured |
|---|---|
| `afterClusterTime` with `local`, `majority`, `snapshot` | accepted |
| `afterClusterTime` with `linearizable` | InvalidOptions (72), "afterClusterTime field can be set only if level is equal to majority, local, or snapshot" |
| `afterClusterTime` on a **write** | accepted |
| `afterClusterTime` on a standalone | IllegalOperation (20), "Cannot specify afterClusterTime readConcern without replication enabled" |
| a gossiped `$clusterTime` on a standalone | **accepted**, silently |
| `operationTime` vs `$clusterTime` on one node | identical in every reply observed |

The last standalone row is unusual and it decides the design: the two halves are
independent. A deployment with no clock of its own still *accepts* gossip; it
just has nothing to report. So "emit" and "accept" are separable, and a server
can correctly do the second without the first.

## 4. What this engine already has, and what that leaves for the row

**Causal consistency already holds here, exactly.** `db.zig:5` says "All
mutations are logged and synced before they become visible", and `db.zig:1510`
reserves, appends, fsyncs, and only then publishes. There is one node. A read
that starts after a write was acknowledged already sees that write, on any
connection, with no clock involved.

That is why this row is *protocol* work, not *mechanism* work. What must be
built is a number that increases, not a wait:

1. **A monotonic timestamp source.** `(wall seconds, ordinal)`, with the ordinal
   resetting each second, never going backwards even if the wall clock does.
2. **Emit it** as `operationTime` and `$clusterTime` on every reply, errors
   included (§1).
3. **Accept gossip** and advance to the maximum, within the bound (§2).
4. **Judge `afterClusterTime`** by comparison, with mongod's two messages and
   the level table (§3).

Nothing in that list waits. The measurement in §2 is the reason.

**One part needs durability.** The clock must not go backwards across a restart.
Otherwise a client holding a timestamp from before the restart gets its
`afterClusterTime` refused for a write that did happen. Wall seconds mostly
prevent this, but not if the wall clock steps back. The catalog already gained a
trailing section for the session table in step 4 of the retryable-write row.
This is a second one, eight bytes, with the same version-1 tolerance: a
database written before it opens with the clock at zero, and the first write
moves it to now.

## 5. Why it cannot land in parts

Emitting `operationTime` is what *enables* `afterClusterTime`: a driver attaches
it only once its session has an `operationTime`. This is the same reasoning
`PLAN.md` §6 recorded in M1 for not echoing `lsid`, applied in the other
direction. Emitting without judging would make every causally consistent read
fail against a server that worked one commit earlier.

This has the same structure as the advertisement and retryable writes, and the
same answer: they are one change. The *current* state is consistent by design. This
server advertises a replica set and emits no `operationTime`, so no driver sends
`afterClusterTime`. That is why the scorecard did not change when the
advertisement landed.

## 6. What to refuse instead of approximating

- **`linearizable` with `afterClusterTime`** gets its own message, not the
  generic one. Cheap, and the measurement distinguishes the two.
- **The signature stays the unauthenticated one.** Twenty zero bytes and
  `keyId: 0` is what mongod sends without a key server. It is not a placeholder.
- **The drift bound is kept and named.** One year is not a security boundary.
  It exists so a corrupted timestamp cannot push the clock to the far future and
  make every later `afterClusterTime` refusable. Using the same number keeps the
  same intent.
- **`atClusterTime` is not covered by this row.** It belongs to snapshot reads,
  which need MVCC. `PLAN.md` §6 already records the same refusal for
  `readConcern: snapshot`, for the same reason.

## 7. The order

1. **The clock**: monotonic source, its catalog section, and a unit test that it
   survives a restart and a wall clock that steps backwards.
2. **Emit and accept**, in one commit, with the `afterClusterTime` check. §5
   explains why they cannot be split.
3. **The three concern cells the advertisement broke** (`PLAN.md` §6):
   `linearizable` should now be accepted, `w: 2` reconsidered, and `snapshot`
   still refused. This step re-records `tests/spec/concerns/` against a replica
   set, and its recorder must stop refusing one.

## 8. What the gate is

There is no upstream suite for this that this repository can run. The
`sessions` and `causal-consistency` files need failpoints and topology
`replicaset`, the same limitation the transaction and retryable-write rows hit.
The gate is the sixth corpus's own harness, extended: `tests/spec/retryable/`
already sends raw OP_MSG, which is needed to send a `$clusterTime` a driver
would never send.

It must cover two cases no driver produces: a gossiped clock from the future,
and an `afterClusterTime` the server has not reached. Each is one line over a
socket, and neither can be expressed through `run.js`.

## 9. Not covered

- `atClusterTime` and snapshot reads (§6).
- The key server and a real signature (§1).
- `$configTime`/`$topologyTime`, which belong to sharding.
- The transactions themselves. M4's review §7 left their lock-model question
  open, and they are what remains of this milestone after this row.
