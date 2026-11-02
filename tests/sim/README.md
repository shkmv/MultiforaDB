# tests/sim: deterministic simulation (VOPR) and continuous fuzzing (CFO)

Modelled on TigerBeetle's testing approach. That is two parts:

- **The VOPR** (`src/vopr.zig` there) runs a whole cluster inside one process.
  Every source of non-determinism (clock, network, disk) is replaced by a
  simulation driven from a single `u64` seed. Faults are injected on purpose:
  packet loss, partitions, crashes, torn and corrupted disk writes. The run is
  checked against invariants, and assertions stay enabled in production builds,
  so any broken invariant crashes the run. A failing seed plus the commit
  reproduces the failure exactly. Each seed also draws its own fault
  probabilities and workload shape ("swarm testing"), so the search covers many
  configurations rather than one average one. After the safety phase, a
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
| Everything non-deterministic is simulated | The engine runs as the wasm module (`zig build sim` → `zig-out/sim/multiforadb.wasm`, **ReleaseSafe**) on the repo's own WASI shim (`web/src/wasi.js`). `vopr.js` answers the clock, `random_get`, `fd_sync` and file I/O itself. |
| Simulated storage with crash faults | `SimFS`. A write goes to a page cache. Only `fd_sync` makes it durable. A crash keeps the durable image plus an arbitrary subset of unsynced writes and truncates, some torn at 512-byte sector granularity. |
| Crash at any point | Any write, truncate or fsync can throw out of the WASI call. That covers the middle of a log append, a checkpoint, a compaction, a clean close, and recovery itself. |
| Swarm testing | `swarm()` draws, per seed: op count, collections, key space, value ranges, document sizes (up to 40 KB, past the page and inline limits), the unique index, crash rate, persist and tear probabilities, and the weight of each op kind. Each op kind is switched off entirely one time in five. |
| State checker / auditor | An in-memory model. Every reply (`n`, `nModified`, `upserted`, duplicate keys, counts, query results through whatever index the planner picks) is checked. After a crash, every acknowledged write must be there, and each document the interrupted operation touched must be in its before or its after state. |
| Liveness mode | After the workload, faults stop. A clean restart and a final crash must both recover and verify. Opening is retried under faults at most 3 times, then faults stop for that open. |
| Seed + commit reproduces | `node tests/sim/vopr.js --seed N` at the same commit gives the same run. `--check-determinism` runs it twice and compares a digest of every command, every reply and the final disk bytes. |
| CFO | `cfo.js`: parallel random seeds for a time budget or a count, each in its own process with a timeout. Results go to a JSONL log keyed by commit, and failures are grouped with reproduce commands. CI runs `--smoke` (fixed seeds) on every push, and `.gitea/workflows/vopr.yml` runs an hour of random seeds nightly. |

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
- **Replica sets (P4), transactions, change streams, sessions.** The model is
  single-node CRUD plus indexes. A cluster VOPR, with simulated network and
  multiple members, is the larger half of TigerBeetle's and the natural next
  step. It needs the peer transport to stop being a socket.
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
