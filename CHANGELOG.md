# Changelog

Notable changes per release. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions are
[semantic](https://semver.org/), with the caveat that everything below 0.1.0
carried no compatibility promise of any kind.

Two version numbers are deliberately different things and are easy to confuse:
the entries here track the **library/server version** (`--version`,
`mfdb_version`, `build.zig.zon`). The **MongoDB version reported on the wire**
is `4.4.0` and does not move with them — it is what makes a driver skip
features this engine does not implement, and `buildInfo` answers it.

## [Unreleased]

### Added
- Document checksums. Every document in the slab carries an xxh3 trailer,
  checked on each read; a mismatch answers `DataCorruptionDetected` (301) and
  is logged, and the server keeps serving the rest. B+tree pages are not
  covered (SECURITY.md says why). **Data-file format 2**: a database written by
  0.1.0-beta.1 is refused at open and has to be moved with `mongodump` from the
  old binary and `mongorestore`.
- A deterministic simulator and a continuous fuzzing orchestrator, after
  TigerBeetle's VOPR and CFO (`tests/sim/`). The engine runs as the wasm
  module on a simulated clock and disk and is crashed mid-I/O with unsynced
  writes lost or torn. Each seed draws its own fault profile and workload, and
  every reply and recovery is checked against a model. `zig build vopr`,
  `tests/sim/cfo.js`, a smoke gate in CI and a nightly random-seed run.
- A replica-set simulator (`zig build vopr-cluster`, `src/vopr_cluster.zig`).
  Members run the production `Node` and `Server` on a deterministic `std.Io`
  (`src/sim_io.zig`): one thread, seeded scheduling, virtual time, a simulated
  network with resets and blackhole partitions, and a simulated disk that loses
  or tears unsynced writes on a crash. It checks election safety, majority
  writes against linearizable reads, and convergence once faults stop.
  `cfo.js --cluster` runs it in the CI smoke and nightly.
- `vopr-cluster --viz FILE.html`: a seed's run as a self-contained page --
  members by role, term, log and commit, the bytes each link carried, crashes,
  partitions and every client operation, on a scrub-able timeline
  (`tests/sim/viz.html`). Recording it does not change the run.

### Removed
- The Russian translation of the site (`site/ru/`) and its language switcher; the
  project's documentation is English only.
- The browser tutorial (`web/`, `zig build tutorial`, `zig build wasm`,
  `tools/serve.zig`). The wasm module stays as the single-node simulator's
  engine (`zig build sim`); its WASI host moved to `tests/wasm/`.
- Replica sets of MultiforaDB members (P4). `--repl-set NAME --key-file FILE`
  makes a server a member and `replSetInitiate` creates the set: Raft elections
  over a retained replication journal, authenticated peer replication, rollback
  of a losing branch by rebuilding from the journal, resync of a wiped member,
  `replSetStepDown`/`replSetFreeze`/`replSetGetStatus`/`replSetGetConfig`,
  `w: N`/`majority` with `wtimeout`, `majority`/`linearizable`/`afterClusterTime`
  reads judged against the set, primary-only TTL, change streams that show
  committed events and resume across a failover, and the topology a driver
  discovers (`hello`, state-change codes, `RetryableWriteError` and
  `TransientTransactionError` labels). `--repl-host` and `--repl-journal-max`
  configure it. `createIndexes` waits for its `commitQuorum`. Without
  `--key-file` nothing changes.
- `--enable-test-commands` and `configureFailPoint` with `failCommand`,
  `onPrimaryTransactionalWrite`, `failGetMoreAfterCursorCheckout` and
  `stopReplProducer`, as mongod's test commands; `killAllSessions`.
- `tests/e2e/cluster.js`, the replica set gate, and `--topology replicaset` in
  the spec runner.

### Fixed
- The reply to a legacy `OP_QUERY` handshake carried opcode 2001, which is
  `OP_UPDATE`, instead of `OP_REPLY` (1). The Go driver v2 checks it and could
  not connect (`cannot decode result from OP_UPDATE`); Node and PyMongo did not
  look.
- A replica set whose initiator lost its majority, or crashed, before its first
  append reached another member never elected a primary again: a member that
  had not joined refused to vote, and only a leader's append let it join. A
  candidate now sends such a member the initial config itself. Found by the
  replica-set simulator.
- A power loss before the first checkpoint could leave a database that refused
  to open: the data file's or the log's header had not reached the disk while
  later bytes had (`InvalidDataFile`, `InvalidLog`). Found by the simulator.
- A torn append after an earlier torn append was refused as interior log
  corruption, because recovery left the first one's bytes behind. Replay now
  cuts the log at its last valid block.
- An upsert that violated a unique index failed the whole `update` command
  (`ok: 0`) instead of reporting the statement in `writeErrors`.
- `zig build wasm` compiles again (64-bit atomics on wasm32), and the browser
  shim provides `proc_exit`.
- A full disk no longer kills the server. The data file is mmap'd and was grown
  with `ftruncate`, which leaves a hole; filling the hole on first write with no
  space left is SIGBUS, uncatchable, in the middle of a `memcpy` -- and the next
  open died the same way while the volume stayed full. The pager now claims disk
  blocks with `fallocate` when it reserves pages, so the shortage is an error
  reply (`OutOfDiskSpace`, 14031) before the write is logged, the server keeps
  serving reads, and writing resumes when space is freed (`tests/e2e/diskfull.js`).
  Linux only: macOS files stay sparse and a full disk is still SIGBUS there.
  The code is mongod's published one, not measured against it.
- A write refused for want of space no longer corrupts the slab accounting of the
  collection it was refused in. `slab_reserve` charged the abandoned tail of the
  extent before the fallible steps, so every retry charged it again and the second
  tripped an assertion. It surfaced with the fix above, because retrying into a
  full disk is the normal thing for a client to do; `OutOfMemory` had the same shape.
- `find` over a whole collection under `readConcern: snapshot` answered from the
  present rather than from its snapshot.
- `$regex` with a BSON regular expression operand (`{$regex: /^a/}`) matched
  nothing.
- `endSessions` now aborts the ended sessions' open transactions, whose buffered
  writes otherwise held their documents against other transactions.
- `createUser`, `updateUser` and `dropUser` accept a `writeConcern`, as mongod's do.
- A replica set member that restarted numbered its first new writes below the
  snapshots it had already handed out: the change feed counted from 1 again while
  the Engine's write sequence had resumed from its log. A transaction opened after
  the restart saw later updates and inserts. The feed now continues after the
  recovered sequence.
- A prior document version that could not be allocated vanished silently, so a
  snapshot from before that write read the present. It now raises the version
  horizon and the snapshot is refused as too old.
- Running out of space on the log's volume is refused before the record is applied,
  not discovered when the block is written. The log claims its room ahead of each
  append (`fallocate` with `KEEP_SIZE`, so the length, and what replay sees, do not
  change), so a full volume is an `OutOfDiskSpace` reply to that one write instead
  of a document that is visible though its insert failed. Linux only and, like the
  pager's, skipped on copy-on-write file systems (btrfs, bcachefs, ZFS).

### Changed
- The project is public on GitHub (`github.com/shkmv/MultiforaDB`). `install.sh`
  and `tools/release.sh` default to it, releases are published with `gh`, CI runs
  on GitHub Actions, and vulnerabilities are reported through GitHub's private
  reporting. The copyright line reads "The MultiforaDB contributors".
- A replica set member applies entries of document writes through the prepared
  path (`repl_apply.Gate.apply_durable`): every effect, change event and prior
  version is prepared before the redo record is written, and publication cannot
  fail part way. A shortage of disk or memory now defers the entry and retries it
  instead of rebuilding the member from its journal. Entries with catalog or user
  changes, startup recovery and the primary's own writes keep their paths.
- A collection's first slab extent is 256 KiB, not 8 MiB, and each next one is about
  as large as the slab it already has, up to 8 MiB. Backing pages with disk blocks
  made the unwritten end of every extent cost real disk: 40 collections holding
  4 MB took 322 MB at a flat 8 MiB, and take 12-13 MB now (5-6 MB before the fix).
  A single large collection is unchanged within noise.

## [0.1.0-beta.1] — 2026-10-13

First beta candidate for controlled embedded and single-node deployments.
This is a prerelease; PLAN §3 records the deployment bar and remaining checks.

### Changed
- Sign release manifests with an explicitly selected SSH key, including a
  hardware key through the agent. Installer verification pins one independently
  supplied OpenSSH public key and the `multiforadb-release` namespace.
- Support numbered beta/rc versions in release packaging and mark them as
  prereleases in Gitea through both tea and the API. Allow supplied release notes.
- Bind GPG release verification to the configured key's fingerprint; refuse
  valid signatures from other keys in the local keyring. CI exercises signing
  subkeys, a foreign signer and manifest tampering in an isolated keyring.
- Enforce P2 authorization with five built-ins, durable normalized grants,
  `updateUser`, principal-owned cursor/session state and transaction privilege
  rechecks, including empty reads. Legacy empty-role users receive no grants.
  The local maintenance migration is in the authorization gate README.
- Refuse unsupported Unicode password normalization before creating a user.
- Migrate to Zig 0.17.0, pinned with mise. Build modes use `fast`, `safe`,
  `small`, and `debug`; CI, Docker, release builds, and the source installer
  use the same toolchain. `buildInfo.compilerInfo` reports the compiler that
  actually built the binary.
  Source installs read the archive's compiler pin, so older tags retain their
  Zig 0.16 toolchain and optimization mode.

### Fixed
- Wait for startup-process stdio to close before judging refusal diagnostics;
  reap timed-out children before cleaning their database files. This fixes a
  CI race that lost the startup remedy text after a successful refusal.
- Decode SCRAM username escapes, reject a nonexistent decoy account, and retain
  the principal independently of subsequent authentication exchanges.
- Prepare user-table memory before WAL publication, publish/drop without a
  cancellation point, replace users on replay and validate credential bounds.
- Accept string `$merge` shorthand and the normal top-level getParameter shape.
- Authentication users and their stored role bytes survive checkpoints and
  compaction. Previously the checkpoint truncated their only durable WAL
  records, so a clean restart could lose the entire user table. This prevents
  future loss; it cannot reconstruct records already discarded by an old binary.
  Empty collection catalogs now restore their WAL sequence watermark too.
- The Docker image initializes `/data` for its non-root user, and excludes
  local database files and caches from the build context. A deployment gate
  covers fresh volumes and clean/crash recovery.
- CI retries bounded compiler downloads, caches the pinned toolchain, checks
  formatting without changing source, and waits for test servers to stop.
- Collection creation preserves catalog-before-collection lock ordering.
  Upgrading writers retain the exclusive catalog lock until releasing the
  collection, avoiding a deadlock when several clients first write to it.
  The concurrent e2e gate now has an operation timeout instead of hanging.
- Linux's 4 KiB page size no longer makes the slab alignment test fail.
- The Node WASI adapter translates absolute database paths relative to its
  preopen, keeping smoke and TCP differential tests working on Zig 0.17.

### Security
- **A connection ceiling.** `--max-connections` (default 1024). The server
  spent a thread per connection with no bound at all, so an unauthenticated
  peer could open them until the process died. Past the ceiling a connection
  is accepted and closed with no reply, which is what mongod does at
  `maxIncomingConnections`. `docs/TIGER_STYLE.md` has required this since
  before the server was written — "put a limit on everything".
- **A handshake timeout.** `--handshake-timeout-ms` (default 30000). A peer
  that connects and never sends a message is closed. It times the *handshake*,
  not the connection: every driver keeps authenticated sockets open and idle
  for minutes, and reaping those would break ordinary clients to stop a
  hypothetical one. The clock stops at the first complete message and never
  restarts.
- **The server refuses to start with `--auth`, no users, and a network bind.**
  In that state the first client may create the first account without
  credentials — a concession that is meant to be localhost-only, and that
  stops being one as soon as a proxy fronts the server and every peer appears
  to arrive from 127.0.0.1.
- **Abandoned transactions are aborted after 60 seconds**, matching mongod's
  `transactionLifetimeLimitSeconds`. An open transaction pins a snapshot, and a
  pinned snapshot stops the engine reclaiming space any version it might read
  lives in — measured at 2000 documents rewritten eight times, +66.9 MB with
  one transaction open against +9.6 MB with none. A client that opened one and
  went away therefore cost disk for the session's whole 30-minute life. The
  transaction is aborted rather than the session reaped, so a client that comes
  back is told the transaction was aborted (251) instead of being told it never
  existed.
- **Idle sessions are reaped.** `session.Table.sweep` had existed since M4.5
  and was called by nothing outside its own tests, so a session table only ever
  grew for the life of the process. It now rides the cursor monitor's tick.
- `mfdb_sweep_sessions` in the C API, because a library handle has no timer
  fiber and an embedded host had no way to end an abandoned transaction at all.
- **The first-user exception is restricted to loopback.** With `--auth` and an
  empty user table, `createUser` is allowed without authenticating, or there
  would be no way to create the first account. That exception applied from any
  address, so a server started `--auth --bind 0.0.0.0` handed its first admin
  account to whichever client on the network connected first. mongod calls the
  same rule the *localhost* exception; this had implemented every part of it
  except the localhost.

### Added
- **`currentOp` and `killOp`.** A running query could not be seen or stopped;
  now `currentOp` names it — opid, operation type, namespace, running time,
  connection and client address — and `killOp` ends it, with the victim
  answering `Interrupted` (11601), "operation was interrupted". Every shape and
  refusal measured against mongod 8.3.7 side by side: Unauthorized (13) outside
  the `admin` database, NoSuchKey (4) with no `op` field, TypeMismatch (14) for
  a non-numeric one, and `ok` with "attempting to kill op" for an id matching
  nothing, which is what mongod answers and why the word is *attempting*.

  The row is short on purpose. mongod's carries about thirty-five fields and
  most describe machinery this engine does not have — `numYields` on an engine
  that does not yield, `lockStats` for a lock model that is not mongod's.
  Sending those as zeros is the silent wrong answer amendment A6 exists to
  remove, so they are absent instead.

  `opid` is an int32, as mongod's is. A first cut used a 51-bit nonce and
  produced ids above 2^53, which every JavaScript tool can print and none can
  round-trip.
- **`maxTimeMS` is honoured.** It had been accepted and thrown away — the field
  appeared in `src/` exactly once, in an unrelated comment — so a client asking
  for a one-second bound got no bound at all. An operation past its budget now
  answers `MaxTimeMSExpired` (50), "operation exceeded time limit", and a bad
  value is refused with the code mongod gives it: BadValue for a negative or an
  over-`int32` one, TypeMismatch for a string or a bool, FailedToParse for a
  non-integral double. `0` and `null` mean "no limit", as they do there. Every
  one of those measured against mongod 8.3.7 side by side rather than recalled.

  Checked in the scan loop every read command shares, in the cursor batch fill
  and its skip loops, in the update and delete apply passes, in `distinct`, in
  a transaction's view, at aggregation stage boundaries, and inside `$group`
  and both of `$lookup`'s nested loops — the last being the pipeline's worst
  case, since it uses no index on the foreign side.
- **A documented deployment model, in place of TLS.** There is still no
  transport encryption; the supported shape is a TLS-terminating gateway in
  front with this process on loopback or a private network — the same
  architecture TigerBeetle documents, which also ships without TLS and puts it
  on a roadmap. A non-loopback bind now warns at startup, naming what crosses
  in clear. `README.md` has the topology and PLAN records why in-process TLS
  was deferred: the only pure-Zig candidate needs Zig 0.17-dev and has no tags,
  it would be the project's first external dependency, and it would put
  github.com on `install.sh --build-from-source`'s path.
- **A clean shutdown.** SIGTERM and SIGINT are handled: the server logs, waits
  up to `--drain-ms` (default 10s) for open connections, checkpoints, and
  exits. It had no signal handler at all, so `systemctl stop` was an abrupt
  stop — which recovery survives, the log being a write-ahead log, but which
  made every ordinary restart pay a full replay. Measured: a 1.35 MB log became
  16 bytes across a SIGTERM, and all 40,000 documents were there afterwards.

  It drains **operations, not connections** — a distinction that cost a
  regression to learn. The first version waited for open connections to reach
  zero, which never happens under an ordinary client: every driver keeps a pool
  of authenticated sockets open and idle, so the drain sat out its whole
  deadline on a healthy server. `e2e6.js` caught it, its own five-second
  patience being shorter than the ten-second drain, and the harness moved on
  while the old process still held the database.

  What it does *not* do is interrupt work in flight: an in-flight command is
  waited for and, past the deadline, abandoned. That is safe rather than merely
  tolerable — an acknowledged write is already fsynced before its reply, so the
  checkpoint buys a short replay, not durability.

  Deliberately **not** added: a `shutdown` command. Until authorization exists
  (PLAN P2), a wire command that stops the database is one any connected client
  could send.
- **A config file.** `--config <path>`, holding the same flags one per line
  with `#` comments; the command line overrides it. It is parsed by the
  argument parser rather than a second one, so a new flag is a new config key
  for free and the two spellings cannot drift.
- **Structured logging.** `--log-level` (debug/info/warn/error) and
  `--log-file`, over `std.log` so an embedder can install its own `logFn`.
  Every message used to be an unlevelled, untimestamped `std.debug.print` to
  stderr — a routine startup note and a corruption warning looked identical and
  neither could be correlated with anything. Per-connection protocol errors are
  `debug` now, so one malformed client cannot fill a log at the default level.
  The log file is opened `O_APPEND`, which is what keeps a line intact when
  `logrotate --copytruncate` moves it.
- **A deployment story**: `deploy/multiforadb.service`,
  `deploy/vc.codelab.multiforadb.plist`, `deploy/Dockerfile`, and a "How to
  deploy it" section in the README. The plist is lint-clean; the unit and the
  Dockerfile were written on a machine with neither systemd nor Docker and are
  **unverified**, which is said here rather than discovered later.
- **A backup procedure, measured rather than asserted.** Stop the server and
  copy both files, or use `mongodump`. Copying the files of a *running* server
  is not a backup and the README shows why: a log copied six seconds before its
  data file produced a database that opened without an error and was missing
  98,306 documents from the middle of its id range.
- **CI** (`.gitea/workflows/ci.yml`), running what a person runs by hand in the
  same order. Whether it executes depends on a registered Gitea Actions runner,
  which could not be verified from outside the host.
- **Release signing.** `tools/release.sh` signs `SHA256SUMS` with minisign or
  gpg and **refuses to publish unsigned** unless `--unsigned` is passed;
  `install.sh` verifies when a public key is configured and says plainly when
  it cannot. The gap was named "the largest" in the distribution review and had
  outlived two releases.
- `LICENSE` — MIT. The first two releases shipped tarballs with no terms at
  all; `tools/release.sh` now refuses to build without it rather than copying
  it when it happens to exist.
- `SECURITY.md` — where to report a vulnerability, and the current limits that
  are documented gaps rather than findings.
- This changelog.
- The server learns its peer's address, via `getpeername` on the accepted
  socket. It is what the loopback check above tests, and it is also what
  `whatsmyuri` now answers.

### Fixed
- **`getCmdLineOpts` reported a hardcoded `dbpath` and `port`** whatever was
  passed — to the one command a person runs when they want to know how a
  running server was configured. It now reports the real argv and mongod's
  nested `parsed` shape (`net.bindIp`, `net.port`, `storage.dbPath`, and
  `security`/`replication` when they apply). With no command line at all — the
  C API, wasm — the answer is empty rather than invented.
- **A format mismatch and a corrupt data file answered the same bare error.**
  Only one of them has a remedy, and the startup message now names it. The
  `DatabaseMismatch` message explicitly warns *against* deleting the `.data` to
  force a replay: a checkpoint truncates the log, so below the last watermark
  the data file is the only copy.
- **`serverStatus.connections.current` counted connections ever accepted**, not
  connections open now, so it only ever rose. A tool watching it for a leak
  found one on every healthy server, and one watching for saturation never saw
  a recovery. It is now the live count, with `available` beside it and the
  monotonic figure kept under the name that means it, `totalCreated`.
- `whatsmyuri` answered a hardcoded `127.0.0.1:0` to every client on every
  connection.
- The comment on `bson.max_nesting_depth` still described the 200-level guess
  the bound was first written under, three commits after `c63d761` replaced it
  with a measured 181 (which puts the boundary at mongod's own 178). The
  README repeated the stale number and its stale reasoning. The constant was
  correct throughout; only the documentation was wrong.

## [0.0.2] — 2026-08-17

A release-engineering patch, not a feature slice.

### Fixed
- `Engine.open`'s failures reached the user as a bare error name. `--db
  ~/multifora/data.log` with no `~/multifora` answered `error: FileNotFound`,
  naming neither the path nor the missing directory — on the very command
  `install.sh` prints. The server still does not create the parent directory
  (mongod does not create its `dbpath` either, and silently building a tree for
  a mistyped path is how a database ends up somewhere nobody meant), so the
  message carries the remedy instead.
- The C API held a second version literal the release gate could not see:
  `mfdb_version` returned a hardcoded `"0.0.1"` independently of
  `build.zig.zon` and `src/commands.zig`. It is derived from the same constant
  now, so the three-way gate in `tools/release.sh` covers it.

## [0.0.1] — 2026-08-17

First published build. Milestones M0–M9 and the C API row were already closed
at this point; the release itself was about distribution, not the engine.

### Added
- `install.sh` — installer and updater. Downloads one prebuilt binary, verifies
  it against the release's `SHA256SUMS`, keeps versions side by side under
  `~/.multiforadb/versions/` and activates one with an atomically renamed
  symlink. `--build-from-source` fetches a pinned Zig 0.16.0 and builds
  instead. Verification runs on the staged binary *before* the link moves.
- `install.ps1` — a refusal pointing at WSL2. There is no Windows build:
  `src/pager.zig` selects an mmap backing for every non-wasm target and Windows
  has no `mmap`/`munmap`/`msync`, so it is a compile failure rather than a
  packaging gap.
- `tools/release.sh` — cross-compiles `x86_64-linux-musl`,
  `aarch64-linux-musl`, `aarch64-macos` and `x86_64-macos` from one host,
  writes `SHA256SUMS`, and publishes to Gitea via `tea` (preferred — no
  credential passes through the script) or `GITEA_TOKEN`. Refuses to build
  unless `build.zig.zon`, `src/commands.zig` and the git tag agree on the
  version.
- `multiforadb --version`, answered before `Engine.open` so that asking does
  not create a database in the current directory. Its output shape is a
  contract: `install.sh` reads field 2.

### Known gaps at this release
Stated because a checksum in an installer reads as more assurance than it is:
`SHA256SUMS` detects a corrupted or truncated transfer and is **not** a
signature — it comes from the same host as the tarballs. No release signing, no
service unit, no LICENSE, and the installer's Linux paths had never been
executed on Linux.

[Unreleased]: https://github.com/shkmv/MultiforaDB/compare/v0.0.2...main
[0.0.2]: https://github.com/shkmv/MultiforaDB/releases/tag/v0.0.2
[0.0.1]: https://github.com/shkmv/MultiforaDB/releases/tag/v0.0.1
