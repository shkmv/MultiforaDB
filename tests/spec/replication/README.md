# P4 reference observations

This is a three-node **mongod reference**, not a MultiforaDB replication gate.
No MultiforaDB topology/peer-replication passes are claimed. The design is in
`docs/P4_REPLICATION_DESIGN_REVIEW.md`. On 2026-10-13 the human selected a
homogeneous cluster containing only MultiforaDB members; mongod remains the
behavioral reference, not a supported peer.

## Journal foundation gate

The independent journal framing is exercised by twelve unit tests through
`mise exec -- zig build test` in fast and safe modes. They include every byte cut
across two frames, flipped bytes in complete frames, chain/order/identity checks,
allocation/write/fsync failures and cancellation after a real partial write.
Two isolated mutations (payload validation removed; durability published before
fsync) each make the corresponding invariant test fail.

```sh
mise exec -- zig build repl-journal-probe
node tests/spec/replication/journal-crash.js
```

The test-only fixture is outside the ordinary install/release build. The harness
uses a unique temporary directory, no sockets and no Docker. It kills only its
own child after a durable complete transaction or before its completion footer,
then verifies repeated reopen. Both cases are in CI. This tests local framing and
process-crash recovery; it does not simulate power loss or prove engine atomicity,
elections, quorum, rollback or peer replication. Evidence is recorded in
`tests/e2e/results/p4-journal-20261013.txt`. The payload is still opaque and no
branch-truncation/retention API exists; the resolved-outcome codec comes next.

## MongoDB behavioral reference

```sh
P4_REPORT=/tmp/p4-reference.json node tests/spec/replication/reference.js
```

Requires Docker and the existing official driver in `tests/e2e/node_modules`.
The default image is `mongo:8.3.9` (already measured for P2); set `P4_MONGO_IMAGE`
to select another reference. `P4_PORT_BASE` defaults to 27310 and uses three
adjacent loopback ports. Three uniquely named containers each cap memory at
768 MiB and CPU at one core. Their named data volumes and containers are removed
on normal completion/failure; SIGINT/SIGTERM request bounded-loop interruption.
SIGKILL of the harness itself cannot run cleanup; only remove resources with its
printed/recorded invocation prefix, never other databases.

Test commands and unauthenticated loopback listeners are fixture-only settings.
The recorder controls failpoints and kills only its own reference primary.
Generated JSON is recorded from real replies and never hand-edited. Eight
observation groups cover topology, data/indexes, secondary write errors,
unsatisfiable acknowledgment, controlled pauses, failover and branch repair.

The apply-pause group does **not** prove durable-before-applied semantics:
`rsSyncApplyStop` also prevented oplog receipt in this experiment. It is retained
as an observed limitation of the fixture, not a compatibility conclusion.
Expected write concern exceptions preserve the driver's `error.result`, because
`ok: 1` and an applied write can coexist with a write concern error.

Not covered yet: authenticated peers, partitions, initial sync under writes,
failover transactions/retry history, persistent stream resume, majority reads,
retention exhaustion and the new engine's crash ordering. P4 remains open.
