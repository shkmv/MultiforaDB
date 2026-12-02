# tests/sim: deterministic simulation (VOPR) and continuous fuzzing (CFO)

This follows TigerBeetle's testing approach, which has two parts:

- **The VOPR** (`src/vopr.zig` there) runs a whole cluster inside one process.
  Every source of non-determinism (clock, network, disk) is replaced by a
  simulation driven from a single `u64` seed. Faults are injected on purpose:
  packet loss, partitions, crashes, torn and corrupted disk writes. The run is
  checked against invariants, and assertions stay enabled in production builds,
  so any broken invariant crashes the run. A failing seed plus the commit
  reproduces the failure exactly. Each seed also draws its own fault
  probabilities and workload shape ("swarm testing"), so the search covers many
  configurations, not one average one. After the safety phase, a
  liveness phase turns the faults off and requires the system to converge.
- **The CFO** (continuous fuzzing orchestrator) keeps machines running the VOPR
  and the smaller fuzzers on fresh random seeds, against `main` and against
  pull requests. It records each seed's outcome per commit and publishes the
  failing seeds as commands anyone can rerun.

Their simulated storage only ever injects faults the system can recover from.
With one replica, that means **crash faults only**: a lone replica's synced data
is never corrupted, because there is no peer to repair it from. This simulator
inherits that rule.

## How it maps here

| TigerBeetle | here |
|---|---|
| Everything non-deterministic is simulated | The engine runs as the wasm module (`zig build sim` → `zig-out/sim/multiforadb.wasm`, **ReleaseSafe**) on the repo's own WASI shim (`tests/wasm/wasi.js`); an import the shim only stubs fails the run. `vopr.js` answers the clock, `random_get`, `fd_sync` and file I/O itself. |
| Simulated storage with crash faults | `SimFS`. A write goes to a page cache. Only `fd_sync` makes it durable. A crash keeps the durable image plus an arbitrary subset of unsynced writes and truncates, some torn at 512-byte sector granularity. |
| Crash at any point | Any write, truncate or fsync can throw out of the WASI call. That covers the middle of a log append, a checkpoint, a compaction, a clean close, and recovery itself. |
| Swarm testing | `swarm()` draws, per seed: op count, collections, key space, value ranges, document sizes (up to 40 KB, past the page and inline limits), the unique index, crash rate, persist and tear probabilities, and the weight of each op kind. Each op kind is switched off entirely one time in five. |
| State checker / auditor | An in-memory model. Every reply (`n`, `nModified`, `upserted`, duplicate keys, counts, query results through whatever index the planner picks) is checked. After a crash, every acknowledged write must be there, and each document the interrupted operation touched must be in its before or its after state. |
| Liveness mode | After the workload, faults stop. A clean restart and a final crash must both recover and verify. Opening is retried under faults at most 3 times, then faults stop for that open. |
| Seed + commit reproduces | `node tests/sim/vopr.js --seed N` at the same commit gives the same run. `--check-determinism` runs it twice and compares a digest of every command, every reply and the final disk bytes. |
| CFO | `cfo.js`: parallel random seeds for a time budget or a count, each in its own process with a timeout. Results go to a JSONL log keyed by commit, and failures are grouped with reproduce commands. CI runs `--smoke` (fixed seeds) on every push, and `.github/workflows/vopr.yml` runs an hour of random seeds nightly. |

## Running it

```sh
zig build vopr                               # build the module, one random seed
zig build vopr -- --seed 42 --verbose        # reproduce: every op, every crash, engine output
node tests/sim/vopr.js --seed 42 --dump DIR  # also write the simulated files out on failure
node tests/sim/vopr.js --seed 42 --check-determinism
node tests/sim/vopr.js --no-faults           # the model checks alone

zig build sim                                # just the module, for the commands below
node tests/sim/cfo.js --smoke                # the CI gate: seeds 1..16, 300 ops, twice each
node tests/sim/cfo.js --minutes 30 --jobs 8  # a soak
node tests/sim/cfo.js --count 200 -- --ops 5000
```

`vopr.js` exit codes: 0 passed, 1 wrong answer (model mismatch), 2 the engine
trapped (an assertion or a ReleaseSafe safety check), 3 the database did not
open (AGENTS.md ground rule 4), 4 nondeterminism, 64 bad arguments.

**`node tests/sim/vopr.js` does not rebuild anything.** After a change under
`src/`, run `zig build sim` (or `zig build vopr`) first. It is the same trap
`zig build test` sets for the server binary.

## What it found on its first day

All four reproduced by a seed, fixed, and covered by a unit test that was
mutation-checked:

1. **The database would not open after a power loss before the first
   checkpoint** (seed 34). The data file's size change was durable but its
   header page was not. `Pager.open` now treats an all-zero header plus all-zero
   watermarks as a create that never landed.
2. **The same for the log** (`InvalidLog`): its 16-byte header is synced only
   with the first commit. An all-zero header now means nothing in the file was
   ever acknowledged.
3. **A torn append after an earlier torn append read as interior corruption**
   (`InvalidLog`). Recovery left the first one's bytes in the file, so the
   second torn block was no longer the tail. Replay now truncates the log at its
   last valid block.
4. **An upsert that hit a unique index failed the whole command** (`ok: 0`,
   seed 3). mongod reports a statement's duplicate key in `writeErrors` beside
   `ok: 1`, which is what the non-upsert path already did.

Fixing it also exposed that `zig build wasm` had not compiled since P4: 64-bit
atomics do not exist on wasm32 (`src/atomic.zig`), and the shim lacked
`proc_exit`. CI now builds the module.

## What it does not cover yet

- **The `.mmap` backing.** The wasm build uses `.buffer`: same pager, same
  checkpoint protocol, writes through `pwrite`. A native simulator needs the
  pager's mmap/msync behind an interface first.
- **Transactions, change streams, sessions.** Neither VOPR's model has them:
  this one is single-node CRUD plus indexes, the cluster one below is
  majority writes and linearizable reads of a key-value workload.
- **Torn writes inside one multi-block group commit.** Possible in the fault
  model: block N torn, block N+1 of the same unsynced batch intact. The log
  refuses that file as interior corruption. Telling the two cases apart needs a
  durable-end marker in the block header, which is an on-disk format change.
  The CFO will report this case when a seed reaches it.
- **Media corruption of synced data.** Excluded on purpose, as in TigerBeetle,
  for a single node.
- **Field order.** Documents are compared with keys sorted. Field order is the
  spec corpora's job (`tests/spec/`).
- **Directory entries.** File creation and removal are durable immediately
  (`SimFS` says so where it does it).

## The cluster VOPR (`src/vopr_cluster.zig`)

This simulates the replica set natively, on the production code path. Each
member is `repl_node.Node.init` plus `server.Server.serve`, the same code that
`--repl-set` runs. Only the `std.Io` underneath changes, to `src/sim_io.zig`:

| | |
|---|---|
| Scheduling | Every fiber of every member runs on one OS thread; the next one to run is drawn from the seed. Mutexes, conditions, groups, futures and cancelation are `std.Io`'s, over a futex that wakes a seeded choice of waiter. |
| Time | Virtual. `sleep` and every timeout jump the clock; a task switch costs 1-50 µs of it. An hour of election timeouts takes a second. |
| Network (`sim_net.zig`) | TCP-shaped streams on 127.0.0.1: seeded latency, in-order delivery, arbitrary short reads, FIN, reset. Partitions either `reset` every connection across the cut or `blackhole` it (bytes held until it heals, a SYN times out). A crashed member's peers see a reset. |
| Disk (`sim_disk.zig`) | Per-member files with a page cache: a crash keeps what was synced plus a seeded subset of unsynced writes, some torn at sector granularity. Creates, renames and deletes are durable immediately (a shortcut, commented where it is taken). |
| Swarm | Per seed: 3 or 5 members, 1-4 clients, keys, ops, a client's think time, election and heartbeat timeouts, latency, partition mode, crash, partition, persist and tear probabilities, read share. Half the seeds pad each value with 8-64 KB of incompressible bytes and set the snapshot threshold to its minimum, so the journal compacts and a lagging member is sent a snapshot. |
| Checks | Election safety (two leaders in one term) after every task switch. Every acknowledged `w: majority` write is in the history; a linearizable read must return the last acknowledged value or a later unacknowledged one. After the workload faults stop: a `w: <all>` write must land, every member must show it, and every member's documents must be identical and allowed by the history. |

```sh
zig build vopr-cluster                          # build, one random seed
zig build vopr-cluster -- --seed 38 --verbose   # reproduce, with every member's log as it happens
zig-out/bin/vopr-cluster --seed 38 --check-determinism
node tests/sim/cfo.js --cluster --smoke         # CI: seeds 1..16 and 38, twice each
node tests/sim/cfo.js --cluster --minutes 30
```

Exit codes: 0 passed, 1 a safety violation, 3 the set did not converge once
faults stopped, 4 nondeterminism, 64 bad arguments. A failing run prints the
last 200 log lines, tagged with member and virtual time; with `--verbose` it
also prints every task's state and where it blocked, as raw addresses for
`addr2line -fipe zig-out/bin/vopr-cluster` (symbolizing in-process exhausts
memory).

**What it found:** if an initiator lost its majority, or crashed, before its
first append reached any member, the set stayed without a leader forever. A
member that never joined refuses to vote, and only a leader's append made it
join. This hit 9 of the first 300 seeds. `Node.seed_peer` now answers that
refusal with entry 1, the initial config, which starts every history of the
cluster. mongod spreads a config by heartbeat in a similar way.

Mutation-checked: electing on one vote goes red in 7 of 60 seeds ("two
leaders in term 2"), committing on the leader alone in 1 of 100 (a member
holding a value the history does not allow). A voter granting twice in one
term was not caught in 100 seeds: pre-vote makes two candidates in one term
rare, so that rule is pinned by a unit test instead (`repl_node.zig`, "a
member votes once per term, and the vote survives a restart").

Not covered: the `.mmap` pager (members run on `.buffer`), TLS, DNS (members
are addressed by IP), reconfiguration, transactions and change streams.

### Watching a run (`--viz`)

```sh
zig build vopr-cluster -- --seed 5 --viz seed5.html   # relative to where zig build runs
zig-out/bin/vopr-cluster --seed 5 --viz /tmp/s5.html  # or run the binary directly
```

Writes one self-contained page (no network, opens from `file://`): the
template `tests/sim/viz.html` with the run's trace included. Everything on it
is recorded from the run, not modelled. Every 100 ms of virtual time (one harness step) it
samples each member's role, term, journal tail and commit index, and the bytes
each link carried (`sim_net.Net.sent_bytes`, which counts only bytes not held
at a cut). Crashes, restarts, partitions, heals, the liveness phase and every
client read and write are recorded at the microsecond they happened, with their
outcome.

On the page, members sit on a ring around the clients. Colour is role. The bar
under each member is its log, with the committed part in green. Dots are the
traffic of that step, coloured by the sender's role. Cut links are dashed. Each
client operation rises off the member it was sent to. The timeline below has one
lane per member, partitions as orange bands, crashes as markers and acks per
pixel above. Drag it to scrub. `#t=12.5` on the URL opens the page paused at that
second, so a link can point to the moment a seed fails.

Recording only reads the simulation and draws no randomness. A seed gives the
same digest with and without `--viz` (checked on seeds 7, 38 and 1234).
Granularity is the harness step: an election that starts and ends inside one
100 ms step shows only its result.
