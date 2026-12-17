# Changelog

Notable changes per release. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions are
[semantic](https://semver.org/). Versions below 0.1.0 carry no compatibility
promise.

Two version numbers are easy to confuse. The entries here track the
**library/server version** (`--version`, `mfdb_version`, `build.zig.zon`). The
**MongoDB version reported on the wire** is `4.4.0` and does not change with
them. `buildInfo` reports it, and it makes a driver skip features this engine
does not implement.

## [0.1.0-rc.1] - unreleased

Release candidate for v0.1.0, the first version meant to be deployed (PLAN §3).
This candidate is intended for the first GitHub release.

### Added
- Document checksums. Every document in the slab carries an xxh3 trailer,
  checked on each read. A mismatch is logged and answered with
  `DataCorruptionDetected` (301). The server keeps serving other documents.
  B+tree pages are not covered (SECURITY.md explains why). **Data-file format
  2**: a database written by 0.1.0-beta.1 is refused at open. Move it with
  `mongodump` from the old binary and `mongorestore`.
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
- `vopr-cluster --viz FILE.html` writes a seed's run as a self-contained page
  (`tests/sim/viz.html`). It shows members by role, term, log and commit, the
  bytes each link carried, crashes, partitions and every client operation on a
  scrubbable timeline. Recording does not change the run.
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
- The `$redact` aggregation stage, in a pipeline, `$facet` and `$unionWith`,
  measured against mongod 8.3.7 (`tests/spec/aggregate/redact.json`, 101
  cases). Its walk is iterative and bounded at 178 levels. A deeper tree,
  built by an earlier stage or inserted through an OP_MSG document sequence,
  is refused with Overflow (15) before level 179 is judged. PLAN §6 lists the
  deviations.
- The `$graphLookup` aggregation stage at the top level of a pipeline,
  measured against mongod 8.3.7 (`tests/spec/aggregate/graphlookup.json`,
  143 cases). The search is breadth first and iterative; outside a snapshot
  it reads `connectToField` through an index when one exists, and in a
  transaction or under a snapshot read it reads the transaction's view. It is
  refused inside `$facet` and `$unionWith`; past 100 MiB held (the found
  documents' trees, not only their stored bytes) it is refused with 292
  instead of answering fewer documents; a result nested past 178 levels is
  refused with Overflow (15) as the stage builds it; and a frontier regex
  this server's engine cannot run is refused (2) instead of matching
  nothing. PLAN §6 lists the deviations.

### Removed
- The Russian translation of the site (`site/ru/`) and its language switcher; the
  project's documentation is English only.
- The browser tutorial (`web/`, `zig build tutorial`, `zig build wasm`,
  `tools/serve.zig`). The wasm module stays as the single-node simulator's
  engine (`zig build sim`); its WASI host moved to `tests/wasm/`.

### Fixed
- Transaction commit and `$out` publish all their changes together. A failed
  `$out` preserves the old target and its indexes. On a Raft member the encoded
  command must fit in one journal entry (16 MiB + 64 KiB, up to 100,000
  operations). Larger commands return error 10334 before publication.
- Indexed snapshot reads see documents deleted or moved to another index key
  after the snapshot opened.
- The C library and standalone server share the database lock. A second open of
  the same database returns `DatabaseInUse`.
- Restore macOS release builds by passing typed file-status flags when a replica
  set member opens an outbound peer connection.
- The reply to a legacy `OP_QUERY` handshake carried opcode 2001, which is
  `OP_UPDATE`, instead of `OP_REPLY` (1). The Go driver v2 checks it and could
  not connect (`cannot decode result from OP_UPDATE`); Node and PyMongo did not
  look.
- A replica set whose initiator lost its majority, or crashed, before its first
  append reached another member never elected a primary again. A member that
  had not joined refused to vote, and only a leader's append let it join. A
  candidate now sends such a member the initial config itself. Found by the
  replica-set simulator.
- A power loss before the first checkpoint could leave a database that refused
  to open. The data file's or the log's header had not reached the disk while
  later bytes had (`InvalidDataFile`, `InvalidLog`). Found by the simulator.
- A torn append after an earlier torn append was refused as interior log
  corruption, because recovery left the first one's bytes behind. Replay now
  cuts the log at its last valid block.
- An upsert that violated a unique index failed the whole `update` command
  (`ok: 0`) instead of reporting the statement in `writeErrors`.
- `zig build wasm` compiles again (64-bit atomics on wasm32), and the browser
  shim provides `proc_exit`.
- A full disk no longer kills the server. The data file is mmap'd and was grown
  with `ftruncate`, which leaves a hole. Filling the hole on first write with no
  space left raised SIGBUS inside a `memcpy`, which cannot be caught. The next
  open failed the same way while the volume stayed full. The pager now claims
  disk blocks with `fallocate` when it reserves pages. A shortage is now an
  error reply (`OutOfDiskSpace`, 14031) before the write is logged. The server
  keeps serving reads, and writes resume when space is freed
  (`tests/e2e/diskfull.js`). Linux only: macOS files stay sparse and a full
  disk still raises SIGBUS there. The error code is mongod's published one; it
  was not measured against mongod.
- A write refused for lack of space no longer corrupts the slab accounting of
  its collection. `slab_reserve` charged the abandoned tail of the extent
  before the fallible steps, so every retry charged it again and the second
  retry tripped an assertion. It showed up with the fix above, because clients
  normally retry into a full disk. `OutOfMemory` had the same bug.
- `find` over a whole collection under `readConcern: snapshot` read the present
  state instead of its snapshot.
- `$regex` with a BSON regular expression operand (`{$regex: /^a/}`) matched
  nothing.
- `endSessions` now aborts the ended sessions' open transactions, whose buffered
  writes otherwise held their documents against other transactions.
- `createUser`, `updateUser` and `dropUser` accept a `writeConcern`, as mongod's do.
- A replica set member that restarted numbered its first new writes below the
  snapshots it had already handed out. The change feed counted from 1 again while
  the Engine's write sequence had resumed from its log. A transaction opened after
  the restart saw later updates and inserts. The feed now continues after the
  recovered sequence.
- A prior document version that could not be allocated vanished silently, so a
  snapshot from before that write read the present. It now raises the version
  horizon and the snapshot is refused as too old.
- A full log volume is now detected before the record is applied, not when the
  block is written. The log reserves space ahead of each append (`fallocate`
  with `KEEP_SIZE`, so the length and what replay sees do not change). A full
  volume now gives an `OutOfDiskSpace` reply to that one write. Before, the
  document stayed visible although its insert failed. Linux only. Like the
  pager's reservation, it is skipped on copy-on-write file systems (btrfs,
  bcachefs, ZFS).
- A stage document of other than one field inside `$facet` or a `$unionWith`
  pipeline is refused with 40323, as mongod refuses it. The first field used
  to run and the rest were dropped unread, and `{}` was skipped.
- An aggregate whose result holds a document past 16793600 bytes (16 MiB and
  16 KiB) is refused with BSONObjectTooLarge (10334), as on mongod. It used
  to be answered. A later stage that shrinks the document keeps the pipeline
  answering on both servers.
- An expression's field path reads through arrays as mongod's does:
  `$acl.g` over `{acl: [{g: "a"}, {g: "b"}]}` is `["a", "b"]`, in `$project`,
  `$group`, `$expr`, `$redact` and variables. It used to be missing.
- Malformed field paths and variable names are refused when the pipeline is
  parsed, with mongod's codes (`$a..b` 15998, `$a.` 40353, `$` 16872,
  `$$1` 9, more than 200 parts 15). `$a..b` used to read a field named "",
  and `$$ROOT.` and `$` the whole document.
- `$unionWith` over a missing collection runs its sub-pipeline over an empty
  input, so an error in it is reported instead of skipped.
- A pipeline stage with more than one field, or none, is refused with
  mongod's 40323. The first field used to run and the rest were dropped, and
  `{}` was skipped; a `$lookup` written that way read its `from` collection
  without holding its lock.

### Changed
- The project is public on GitHub (`github.com/shkmv/MultiforaDB`). `install.sh`
  and `tools/release.sh` default to it, releases are published with `gh`, CI runs
  on GitHub Actions, and vulnerabilities are reported through GitHub's private
  reporting. The copyright line reads "The MultiforaDB contributors".
- A replica set member applies entries of document writes through the prepared
  path (`repl_apply.Gate.apply_durable`). Every effect, change event and prior
  version is prepared before the redo record is written, so publication cannot
  fail part way. A shortage of disk or memory now defers the entry and retries it
  instead of rebuilding the member from its journal. Entries with catalog or user
  changes, startup recovery and the primary's own writes keep their paths.
- A collection's first slab extent is 256 KiB, not 8 MiB. Each next extent is
  about as large as the existing slab, up to 8 MiB. Once pages were backed with
  disk blocks, the unwritten end of every extent used real disk space. 40
  collections holding 4 MB took 322 MB with a flat 8 MiB and take 12-13 MB now
  (5-6 MB before the disk-block fix). A single large collection is unchanged
  within noise.

### Known limitations
Measured on 2026-11-06 and not fixed. They affect replica sets only and do not
block this release (decided 2026-12-02):
- When every member builds a snapshot at once on a shared disk, peak disk space
  rises by about 35% and one checkpoint fsync stalled for 24 s.
- The snapshot builder writes its scratch data back to disk without pacing.
- Follower fsyncs take about 1 s while a snapshot is being built.
- On the 20 GiB lifecycle run, the slowest single writes took 5.7-9.0 s during
  builds.
- A 4 MiB batch with majority write concern takes about 0.5 s, bounded by the
  journal fsync. This predates the snapshot work.

## [0.1.0-beta.1] - 2026-10-13

First beta candidate for controlled C library and single-node deployments.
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
- Migrate to Zig 0.17.0, pinned with mise. Build modes are `fast`, `safe`,
  `small`, and `debug`. CI, Docker, release builds, and the source installer
  use the same toolchain. `buildInfo.compilerInfo` reports the compiler that
  built the binary.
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
- **Connection limit.** `--max-connections` (default 1024). The server used a
  thread per connection with no limit, so an unauthenticated peer could open
  connections until the process died. Past the limit a connection is accepted
  and closed with no reply, as mongod does at `maxIncomingConnections`.
  `docs/TIGER_STYLE.md` already required this ("put a limit on everything").
- **Handshake timeout.** `--handshake-timeout-ms` (default 30000). A peer that
  connects and never sends a message is closed. Only the *handshake* is timed,
  not the connection. Drivers keep authenticated sockets open and idle for
  minutes, and closing those would break normal clients. The clock stops at the
  first complete message and never restarts.
- **The server refuses to start with `--auth`, no users, and a network bind.**
  In that state the first client may create the first account without
  credentials. This is meant to be allowed from localhost only. Behind a proxy
  every peer appears to arrive from 127.0.0.1, so the restriction no longer
  holds.
- **Abandoned transactions are aborted after 60 seconds**, matching mongod's
  `transactionLifetimeLimitSeconds`. An open transaction pins a snapshot. A
  pinned snapshot stops the engine from reclaiming space that holds any version
  the snapshot might read. Measured with 2000 documents rewritten eight times:
  +66.9 MB with one transaction open, +9.6 MB with none. A client that opened a
  transaction and went away used that disk for the session's whole 30-minute
  life. The transaction is aborted but the session is kept, so a client that
  comes back gets "transaction aborted" (251) instead of "no such transaction".
- **Idle sessions are reaped.** `session.Table.sweep` existed since M4.5 but
  only its own tests called it, so the session table grew for the life of the
  process. It now runs on the cursor monitor's tick.
- `mfdb_sweep_sessions` in the C API. A library handle has no timer fiber, so
  a C library host had no way to end an abandoned transaction.
- **The first-user exception is restricted to loopback.** With `--auth` and an
  empty user table, `createUser` is allowed without authenticating, so that the
  first account can be created. That exception applied from any address, so a
  server started with `--auth --bind 0.0.0.0` gave its first admin account to
  the first client on the network to connect. mongod calls this rule the
  *localhost* exception, and the localhost check was missing.

### Added
- **`currentOp` and `killOp`.** Before, a running query could not be seen or
  stopped. `currentOp` now lists it with opid, operation type, namespace,
  running time, connection and client address. `killOp` ends it, and the
  killed operation answers `Interrupted` (11601), "operation was interrupted".
  Every reply shape and refusal was measured against mongod 8.3.7 side by side:
  Unauthorized (13) outside the `admin` database, NoSuchKey (4) with no `op`
  field, TypeMismatch (14) for a non-numeric one, and `ok` with "attempting to
  kill op" for an id that matches nothing, as mongod answers.

  The row is short on purpose. mongod's has about thirty-five fields, and most
  describe machinery this engine does not have: `numYields` (this engine does
  not yield), `lockStats` (its lock model differs from mongod's). Sending those
  as zeros would be a silent wrong answer, which amendment A6 forbids, so they
  are omitted.

  `opid` is an int32, as in mongod. A first version used a 51-bit nonce and
  produced ids above 2^53, which JavaScript tools print but cannot round-trip.
- **`maxTimeMS` is honoured.** It was accepted and ignored (the field appeared
  in `src/` once, in an unrelated comment), so a client asking for a one-second
  limit got no limit. An operation past its budget now answers
  `MaxTimeMSExpired` (50), "operation exceeded time limit". A bad value is
  refused with mongod's code: BadValue for a negative or over-`int32` value,
  TypeMismatch for a string or a bool, FailedToParse for a non-integral double.
  `0` and `null` mean "no limit", as in mongod. Each of these was measured
  against mongod 8.3.7 side by side.

  The limit is checked in:
  - the scan loop shared by all read commands;
  - the cursor batch fill and its skip loops;
  - the update and delete apply passes;
  - `distinct` and a transaction's view;
  - aggregation stage boundaries, `$group`, and both of `$lookup`'s nested
    loops (the pipeline's worst case, since it uses no index on the foreign
    side).
- **A documented deployment model in place of TLS.** There is still no
  transport encryption. The supported setup is a TLS-terminating gateway in
  front, with this process on loopback or a private network. TigerBeetle
  documents the same architecture; it also ships without TLS and lists it on a
  roadmap. A non-loopback bind now logs a startup warning that names what
  crosses in clear. `README.md` describes the topology. PLAN records why
  in-process TLS was deferred: the only pure-Zig candidate needs Zig 0.17-dev
  and has no tags, it would be the project's first external dependency, and it
  would add github.com to `install.sh --build-from-source`'s path.
- **Clean shutdown.** SIGTERM and SIGINT are handled. The server logs, waits up
  to `--drain-ms` (default 10s) for open connections, checkpoints, and exits.
  Before, there was no signal handler, so `systemctl stop` killed the process
  abruptly. Recovery handled that, since the log is a write-ahead log, but
  every normal restart paid for a full replay. Measured: a 1.35 MB log became
  16 bytes across a SIGTERM, and all 40,000 documents were present afterwards.

  It drains **operations, not connections**. The first version waited for open
  connections to reach zero. That never happens with a normal client, because
  drivers keep a pool of idle authenticated sockets, so the drain always ran to
  its deadline. `e2e6.js` caught this regression: its five-second wait was
  shorter than the ten-second drain, so the harness continued while the old
  process still held the database.

  Shutdown does not interrupt work in flight. An in-flight command is waited
  for and, past the deadline, abandoned. This is safe: an acknowledged write is
  fsynced before its reply, so the checkpoint only shortens the replay and does
  not affect durability.

  A `shutdown` command was deliberately **not** added. Until authorization
  exists (PLAN P2), any connected client could send it.
- **Config file.** `--config <path>` holds the same flags, one per line, with
  `#` comments. The command line overrides it. The file goes through the same
  argument parser, so every new flag is also a config key and the two cannot
  diverge.
- **Structured logging.** `--log-level` (debug/info/warn/error) and
  `--log-file`, built on `std.log` so a program that links the library can
  install its own `logFn`.
  Before, every message was an unlevelled, untimestamped `std.debug.print` to
  stderr. A routine startup note and a corruption warning looked the same, and
  neither could be correlated with other events. Per-connection protocol errors
  are now `debug`, so one malformed client cannot fill the log at the default
  level. The log file is opened with `O_APPEND`, which keeps lines intact when
  `logrotate --copytruncate` moves it.
- **Deployment files**: `deploy/multiforadb.service`,
  `deploy/vc.codelab.multiforadb.plist`, `deploy/Dockerfile`, and a "How to
  deploy it" section in the README. The plist passes lint. The unit and the
  Dockerfile were written on a machine with neither systemd nor Docker and are
  **unverified**.
- **A measured backup procedure.** Stop the server and copy both files, or use
  `mongodump`. Copying the files of a *running* server is not a backup, and the
  README shows why: a log copied six seconds before its data file produced a
  database that opened without an error and was missing 98,306 documents from
  the middle of its id range.
- **CI** (`.gitea/workflows/ci.yml`) runs the manual steps in the same order.
  It needs a registered Gitea Actions runner, which could not be verified from
  outside the host.
- **Release signing.** `tools/release.sh` signs `SHA256SUMS` with minisign or
  gpg and **refuses to publish unsigned** unless `--unsigned` is passed.
  `install.sh` verifies when a public key is configured and prints a warning
  when it cannot. The distribution review called this the largest gap, and it
  had stayed open for two releases.
- `LICENSE` (MIT). The first two releases shipped tarballs with no license.
  `tools/release.sh` now refuses to build without it; before, it copied the
  file only if present.
- `SECURITY.md`: where to report a vulnerability, and the current limits that
  are documented gaps, not findings.
- This changelog.
- The server reads its peer's address with `getpeername` on the accepted
  socket. The loopback check above uses it, and `whatsmyuri` now returns it.

### Fixed
- **`getCmdLineOpts` reported a hardcoded `dbpath` and `port`** regardless of
  the actual options. It now reports the real argv and mongod's nested `parsed`
  shape (`net.bindIp`, `net.port`, `storage.dbPath`, and
  `security`/`replication` when they apply). With no command line (the C API,
  wasm) the answer is empty.
- **A format mismatch and a corrupt data file gave the same bare error.** Only
  the format mismatch has a remedy, and the startup message now names it. The
  `DatabaseMismatch` message warns *against* deleting the `.data` file to force
  a replay: a checkpoint truncates the log, so below the last watermark the
  data file is the only copy.
- **`serverStatus.connections.current` counted all connections ever accepted**,
  not the open ones, so it only increased. Leak monitoring saw a leak on every
  healthy server, and saturation monitoring never saw a recovery. It is now the
  live count, with `available` beside it. The cumulative count is reported as
  `totalCreated`.
- `whatsmyuri` answered a hardcoded `127.0.0.1:0` to every client on every
  connection.
- The comment on `bson.max_nesting_depth` still described the original
  200-level estimate, three commits after `c63d761` replaced it with a measured
  181 (which puts the boundary at mongod's own 178). The README repeated the
  old number and reasoning. The constant was correct; only the documentation
  was wrong.

## [0.0.2] - 2026-08-17

A release-engineering patch with no new features.

### Fixed
- `Engine.open`'s failures reached the user as a bare error name. `--db
  ~/multifora/data.log` with no `~/multifora` printed `error: FileNotFound`,
  naming neither the path nor the missing directory. That is the command
  `install.sh` prints. The server still does not create the parent directory.
  mongod does not create its `dbpath` either, and creating directories for a
  mistyped path puts the database in the wrong place. The message now states
  the remedy.
- The C API held a second version literal the release gate could not see:
  `mfdb_version` returned a hardcoded `"0.0.1"` independently of
  `build.zig.zon` and `src/commands.zig`. It is derived from the same constant
  now, so the three-way gate in `tools/release.sh` covers it.

## [0.0.1] - 2026-08-17

First published build. Milestones M0–M9 and the C API row were already
closed. The work in this release was on distribution, not on the engine.

### Added
- `install.sh`: installer and updater. Downloads one prebuilt binary, verifies
  it against the release's `SHA256SUMS`, keeps versions side by side under
  `~/.multiforadb/versions/` and activates one with an atomically renamed
  symlink. `--build-from-source` fetches a pinned Zig 0.16.0 and builds
  instead. Verification runs on the staged binary *before* the link moves.
- `install.ps1`: exits with a message pointing at WSL2. There is no Windows
  build. `src/pager.zig` selects an mmap backing for every non-wasm target, and
  Windows has no `mmap`/`munmap`/`msync`, so the build fails to compile.
- `tools/release.sh`: cross-compiles `x86_64-linux-musl`,
  `aarch64-linux-musl`, `aarch64-macos` and `x86_64-macos` from one host,
  writes `SHA256SUMS`, and publishes to Gitea via `tea` (preferred, since no
  credential passes through the script) or `GITEA_TOKEN`. Refuses to build
  unless `build.zig.zon`, `src/commands.zig` and the git tag agree on the
  version.
- `multiforadb --version`, handled before `Engine.open` so that it does not
  create a database in the current directory. Its output shape is a contract:
  `install.sh` reads field 2.

### Known gaps at this release
`SHA256SUMS` detects a corrupted or truncated transfer. It is **not** a
signature, because it comes from the same host as the tarballs. No release
signing, no service unit, no LICENSE, and the installer's Linux paths had never
been run on Linux.

[0.1.0-rc.1]: https://github.com/shkmv/MultiforaDB/releases/tag/v0.1.0-rc.1
[0.0.2]: https://github.com/shkmv/MultiforaDB/releases/tag/v0.0.2
[0.0.1]: https://github.com/shkmv/MultiforaDB/releases/tag/v0.0.1
