# P4 reference observations

This is a three-node **mongod reference**, not a MultiforaDB replication gate.
No P4 implementation passes are claimed. The design proposal is in
`docs/P4_REPLICATION_DESIGN_REVIEW.md`; mixed mongod membership versus a
homogeneous MultiforaDB cluster is still a human scope decision.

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
