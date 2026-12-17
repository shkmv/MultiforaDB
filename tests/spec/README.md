# MongoDB compatibility tests

This directory contains the pinned upstream suites, locally written corpora,
and their runners. [PLAN.md](../../PLAN.md) has the milestone status and
acceptance criteria. [The documentation index](../../docs/README.md) links the designs;
[the e2e guide](../e2e/README.md) covers crash, lifecycle and performance gates.

## Start here

Run commands from the repository root. Use a disposable database: these runners
seed and drop collections, and the authorization fixtures replace test users.

```sh
mise install
mise exec -- zig build                  # refresh the server before testing
# If tests/e2e/node_modules is absent:
npm ci --prefix tests/e2e
bash tests/spec/fetch.sh                 # fetch the pinned upstream suites
node tests/spec/run.js                   # upstream CRUD, including aggregate commands
node tests/spec/run.js --file find.json --verbose
node tests/spec/run.js --suite-dir tests/spec/aggregate
```

The default runner starts one MultiforaDB process on port **27222**, with
`--enable-test-commands` and the default advertised single-node replica set.
`--topology replicaset` starts three real members. These are different fixtures.
`--repl-set ""` would disable transactions, retryable writes and change streams.

Use `--url mongodb://127.0.0.1:27020` for an existing disposable server.
The runner does not start or configure an external server. Enable test commands
there if the selected suite needs failpoints. `MFDB_BIN` selects a different
binary for spawned fixtures. `--port` changes the spawned fixture's port;
`MFDB_SPEC_DB` changes the single-process fixture's database path. Run default
fixtures sequentially: they share paths and ports.

## Choose the right runner

Counts below describe committed cases or recorded results, not a fresh test run.
The six local unified corpora contain **1,622 cases** in total.

| Suite | Entry point | Scope and recorded baseline |
|---|---|---|
| Upstream CRUD + aggregate command | `node tests/spec/run.js` | 175 files; committed [scorecard](scorecard.txt): 272 pass / 33 fail / 182 skip |
| [Aggregation](aggregate/README.md) | `node tests/spec/run.js --suite-dir tests/spec/aggregate` | 1084 cases; stages and expressions |
| [Positional updates](positional/README.md) | `node tests/spec/run.js --suite-dir tests/spec/positional` | 69 cases; `$`, `$[]`, `$[id]`, array filters |
| [Update operators](operators/README.md) | `node tests/spec/run.js --suite-dir tests/spec/operators` | 275 cases; updates, filters, paths and batches |
| [Indexes](indexes/README.md) | `node tests/spec/run.js --suite-dir tests/spec/indexes` | 78 cases; partial/hashed indexes and sorted reads |
| [Concerns](concerns/README.md) | `node tests/spec/run.js --suite-dir tests/spec/concerns` | 57 cases; reference is a replica set |
| [Admin/ops](admin/README.md) | `node tests/spec/run.js --suite-dir tests/spec/admin` | 59 cases; recorded 58 pass / 1 deliberate fail for filesystem fields |
| [Raw retryable writes](retryable/README.md) | `node tests/spec/retryable/run.js --port 27020` | 22 cases; requires an already running server advertising a set; `crash.js` owns its fixture |
| [Authorization](authorization/README.md) | `node tests/spec/authorization/run.js` | Own authenticated fixture; 522 role cases and 21 standalone security observations |
| [Replication](replication/README.md) | See its guide | Upstream multi-member gates, local storage/crash gates and a Docker-based mongod recorder |

`authorization/` and `retryable/` use their own formats. `--suite-dir` does not
run their gates. `replication/` contains reference observations and dedicated
harnesses, not a unified suite. A 0/0 result is not a successful gate.

P2 authorization is implemented. Its additional gates are:

```sh
node tests/spec/authorization/run.js --security --replicaset
node tests/spec/authorization/persistence.js
```

The first checks 31 observations: 27 match the reference and four revocation
outcomes are stricter on purpose. See the authorization guide for reference
recording, fixture ownership and migration of pre-P2 users.

## Upstream transactions, retries and change streams

```sh
node tests/spec/run.js --topology replicaset --no-csot \
  --suite-dir tests/spec/specifications/source/retryable-writes/tests/unified
node tests/spec/run.js --topology replicaset \
  --suite-dir tests/spec/specifications/source/transactions/tests/unified
node tests/spec/run.js --topology replicaset \
  --suite-dir tests/spec/specifications/source/change-streams/tests/unified
```

With `--url`, `--topology replicaset` describes the external topology instead of
starting members. `--no-csot` uses socket timeouts instead of a CSOT budget,
because retryable-write cases count retries and CSOT can add more. Keep the default
CSOT for transactions, whose expectations include the commit command's shape.

Recorded P4 retryable-write and transaction scores are **109/1** and **132/15**
(pass/fail), with the same failing cases on a three-member mongod 8.0.4. The
change-stream suite's post-P4 baseline is **23/21**, with the same failures on
that reference. M5's older **22/0** predates failpoint support. These results
measure the engine, this runner and the driver together. See
[the cluster review](../../docs/P4_CLUSTER_DESIGN_REVIEW.md) and
[the recorded regression run](../e2e/results/snapshot-packing-capture-gates-20261031.txt).

## Pins and recording rules

- Upstream: `mongodb/specifications` at `615e0f9ca5f554614636c098225fbbf1be55565d`,
  selected by [fetch.sh](fetch.sh); fetched files are gitignored.
- Driver: `mongodb@7.5.0` in [the lockfile](../e2e/package-lock.json).
- Local references: mongod **8.3.7** for the six unified corpora and raw retries.
  Authorization uses **8.3.9**, because 8.3.7's startup check rejects the audit
  host's kernel. Replication reference versions are recorded in its guide.

Change an upstream or driver pin only on purpose, and re-record the scorecard
in the same commit (PLAN D2/D9). A count from a different pin is not a comparable
milestone result.

Local corpus inputs live in `sources/` or the case scripts. Recorders get
expectations from a real mongod. **Never hand-edit generated JSON.**
Use each corpus's README for its topology and recorder command. A refusal test
must also check that the refused operation left no side effects. Mutation-check
new invariant guards, as PLAN requires.

## What the unified runner asserts

`run.js` supports client/database/collection/session entities, transactions,
change streams, `initialData`, `outcome`, `expectError`, `expectEvents`, saved
entities and `runOnRequirements`. It also implements `failPoint` and selected
`testRunner` assertions. Unknown operations and matchers are SKIP with a reason.
GridFS bucket entities, client-side encryption and sharded-only operations are
unsupported.

Matching follows the unified format. Extra document keys are allowed only at
roots, and numeric BSON types compare by value. Canonical EJSON preserves types
in corpus files, but an int32 `3` can match a double `3`. Use a separate type
assertion when the type itself must be checked.

Command events compare in order and, by default, in exact number.
`ignoreExtraEvents: true` allows extra observed events at the end. Commands and
replies are matched as root documents, allowing driver-added fields. CMAP/SDAM,
`hasServiceId`, `hasServerConnectionId`, and `maxTimeMS` in an expected command
are unsupported assertions and produce SKIP. `maxTimeMS` is skipped even with
`--no-csot`, because the matcher currently refuses it unconditionally.

`MFDB_DUMP_EVENTS=1` prints observed commands for each case. Results predating
command-event assertions are not comparable to current scores.

## Scorecards and exit status

```sh
node tests/spec/run.js --scorecard       # full default CRUD run only
```

`--scorecard` cannot be combined with `--suite-dir`, and partial runs cannot
replace the committed scorecard. It records totals, every file and each
non-passing case. A cleanup updated its explanatory header and the generator's
wording; the recorded counts and case results were not refreshed.

- **PASS**: all implemented assertions for an eligible case completed.
- **FAIL**: a mismatch or timeout. Check the engine, the driver and the harness.
- **SKIP**: unmet run requirements or unsupported harness behavior. Says nothing about parity.
- **Errored file**: the file could not be processed; inspect it separately.

`run.js` is a measuring tool. **Exit 0 and `SPEC_RUNNER_OK` do not mean zero
failures.** Compare pass/fail/skip counts, file counts, file errors and failing
case lists with the accepted reference. The dedicated raw retry and
authorization runners return nonzero on mismatches.

Per-operation timeout defaults to 10 s (`--op-timeout-ms`). The per-case limit
is 60 s (`--case-timeout-ms`). `--file`, `--skip` and `--limit` help isolate a
failure. `.zig-cache/spec-server.out` holds the spawned single server's output.
Do not shorten budgets to speed up a baseline or run heavy builds alongside it.

## Known trap: the harness can produce false failures

The first baseline attempt reported ~77 timeout FAILs that were not real.
Every case from one point onward timed out, while a `ping` from a separate
process answered immediately. It looked like a server-side hang, but it was
not.

The cause was in this runner. `buildEntities` opened `MongoClient`s, and a
case that timed out before it returned left them open. Each one keeps a
connection pool and a heartbeat timer. Once enough accumulated, Node's event
loop was so starved that the per-case timer fired before operations could
finish. After that, every case failed.

Two checks now prevent this. Per-test clients are owned by the caller and
always closed, including on a partial failure. At the end of the run, the
runner counts the timers still active and prints a warning if there are more
than a few.

General rule: **a long unbroken run of timeouts is a harness bug until
shown otherwise.** To check, run the first timing-out file on its own. If it
passes alone, the failures come from the runner, not the engine.

### A later case: the engine was at fault

A later attempt produced 166 timeout FAILs starting at file 70. The first
diagnosis, machine load (a concurrent `zig build test` against the
3-second budget used then), was **wrong**. The failure reproduced on an idle
machine, at the same file, with a 10 s budget.

The cause was a leaked catalog lock in the engine. `db-aggregate.json` sends
`{aggregate: 1}`, which names no collection. Dispatch resolved the namespace
after taking the catalog lock and exited with a plain `return`, leaving the
lock held shared. A leaked *shared* lock does not block readers, so the server
kept responding: an external probe got `ok 15ms` during the hang. Only the
next write that had to take the catalog lock exclusively to create a
collection blocked. So the failure showed up one file later, on a different
connection, as a client-side timeout with no visible link to the cause.

Two lessons for using this runner:

- **A responsive server does not prove the engine is fine.** Probe with the
  operation that is stuck, not with `ping`.
- **The driver's command log is the fastest diagnostic.** It showed an
  insert waiting exactly `socketTimeoutMS` against an idle engine. That led
  to a five-line fix:

  ```sh
  MONGODB_LOG_COMMAND=debug MONGODB_LOG_PATH=stderr \
    node tests/spec/run.js --skip 68 --limit 2 2>drv.log
  ```

`--skip`/`--limit` exist for this: they reduced the failure to a
reproducible two-file window.

Record the baseline on an otherwise idle machine. Do not lower
`--op-timeout-ms` to make a run finish sooner: a tight budget turns machine
load into apparent engine failures, which caused the wrong diagnosis above.
