# Documentation and design reviews

[PLAN.md](../PLAN.md) is the authority for direction, decisions and milestone
gates. [README.md](../README.md) describes the supported product and deployment;
[ROADMAP.md](../ROADMAP.md) records the completed performance work.

Design reviews retain their original measurements and implementation sequence.
A statement about an unfinished step in an early review is historical unless
its current status says otherwise. Consult PLAN §3 for acceptance and §6 for
remaining differences; a passing small fixture does not close a scale gate.

## Testing and evidence

| Need | Read |
|---|---|
| Compatibility suites, runners, pins and scorecard | [Spec test guide](../tests/spec/README.md) |
| Crash, lifecycle, operational and benchmark gates | [E2E guide](../tests/e2e/README.md) |
| Deterministic storage and cluster simulation | [Simulator guide](../tests/sim/README.md) |
| Recorded gate and benchmark evidence | [Results directory](../tests/e2e/results/) |
| Binding code style | [TigerStyle](TIGER_STYLE.md) and project deviations in [AGENTS.md](../AGENTS.md) |

## Replication and the active snapshot follow-up

P4 is complete for MultiforaDB members. Snapshot-based journal compaction is an
active follow-up, with scale, space and performance acceptance still open.
These statuses come from PLAN; the early reviews below preserve the reasoning
that led to the implementation.

| Document | Purpose |
|---|---|
| [P4 cluster design](P4_CLUSTER_DESIGN_REVIEW.md) | Consensus, peers, rollback, topology, completed P4 gates and remaining limitations |
| [Replication snapshots](REPLICATION_SNAPSHOT_DESIGN_REVIEW.md) | Snapshot authority, prefix retirement, publication, transfer and ongoing acceptance |
| [P4 Engine recovery](P4_ENGINE_RECOVERY_DESIGN_REVIEW.md) | Journal-bound recovery, exact history and prepared live application |
| [Initial P4 review](P4_REPLICATION_DESIGN_REVIEW.md) | Scope decision, journal/state primitives and original protocol questions |
| [Replication test guide](../tests/spec/replication/README.md) | Commands, reference observations and dated primitive-gate evidence |

## Command and storage semantics

| Area | Design reviews | Compatibility corpus |
|---|---|---|
| Aggregation | [M2 command surface](M2_DESIGN_REVIEW.md) | [Aggregation](../tests/spec/aggregate/README.md) |
| Updates | [Array filters and positional paths](M3_ARRAYFILTERS_DESIGN_REVIEW.md) | [Positional](../tests/spec/positional/README.md), [operators](../tests/spec/operators/README.md) |
| Indexes | [M3 index types](M3_INDEX_TYPES_DESIGN_REVIEW.md) | [Indexes](../tests/spec/indexes/README.md) |
| Transactions | [Initial M4 review](M4_TRANSACTIONS_DESIGN_REVIEW.md), [lock model](M4_LOCK_MODEL_DESIGN_REVIEW.md), [MVCC](M4_5_MVCC_DESIGN_REVIEW.md) | [Concerns](../tests/spec/concerns/README.md), [upstream transaction commands](../tests/spec/README.md#upstream-transactions-retries-and-change-streams) |
| Retryable writes and causal time | [Retryable writes](M4_5_RETRYABLE_WRITES_DESIGN_REVIEW.md), [cluster clock](M4_5_CLUSTER_CLOCK_DESIGN_REVIEW.md) | [Raw retry corpus](../tests/spec/retryable/README.md) |
| Change streams | [M5 review](M5_CHANGE_STREAMS_DESIGN_REVIEW.md) | [Upstream suite instructions](../tests/spec/README.md#upstream-transactions-retries-and-change-streams) |
| Authentication and authorization | [Original M7 authentication](M7_AUTH_DESIGN_REVIEW.md); P2 decisions in [PLAN §6](../PLAN.md#6-deferred-designs-grill-each-at-its-milestone) | [Authorization](../tests/spec/authorization/README.md) |
| Admin/ops | Measurements in PLAN §6 | [Admin corpus](../tests/spec/admin/README.md) |

## C library, deployment and releases

- [C API design](C_API_DESIGN_REVIEW.md), [public header](../include/multiforadb.h)
  and [C API fixtures](../tests/capi/).
- [Distribution design](DISTRIBUTION_DESIGN_REVIEW.md),
  [security policy](../SECURITY.md), [deployment files](../deploy/) and
  [changelog](../CHANGELOG.md).
- [v0.1.0-beta.1 release notes](releases/v0.1.0-beta.1.md) describe the published
  prerelease, which predates P4. Stable v0.1.0 acceptance remains in PLAN §3.

## Updating documentation

Keep runnable commands in the relevant test guide and link to it from designs.
Record results with their fixture, topology, reference version and evidence path.
Separate historical measurements from current support and remaining acceptance.
Generated expectations come from their recorders; editing prose does not
re-record a scorecard or establish a new gate result.
