# Security

## Reporting a vulnerability

Report it privately through GitHub: **Security → Report a vulnerability** on
<https://github.com/shkmv/MultiforaDB/security/advisories/new>. Please do not
open a public issue for a vulnerability report.

Include what you need to make the problem reproducible: the version
(`multiforadb --version`), the command or wire traffic that triggers it, and
what you expected instead. A proof of concept helps and is not required.

Expect an acknowledgement within a week. This is a small project with no
security team and no bug bounty; what it offers in return is a straight answer
about whether something is a bug or a documented limit, and credit in the
changelog if you want it.

## Supported versions

Only the latest release. There are no backported security fixes below it.

## What is in scope

The engine, the wire protocol, the C API, and the installer. In particular:
crashes or memory-safety failures reachable from a client, a query that reads
or writes data the caller should not reach, anything that makes an
acknowledged write disappear, and anything in `install.sh` that could execute
or install unintended bytes.

## What is a known limit rather than a vulnerability

**These are documented gaps, not findings.** Reporting them is welcome as a
nudge on priority, but they are already recorded — see `README.md`'s
"Not (yet) implemented" and `PLAN.md` §3 phase two.

- **There is no transport encryption.** Every document and every query crosses
  the wire in clear. Said precisely, because the imprecise version is easy to
  repeat and gets the risk wrong in both directions: SCRAM *authentication*
  does not send the password — it sends a proof, and an eavesdropper gets the
  salt, the iteration count and that proof, which is an offline dictionary
  attack rather than a handed-over credential. What does cross in clear is the
  `pwd` field of `createUser`, and all of the data. This is `PLAN.md`'s P1 row.
  Until it lands, the supported deployment is TLS terminated by a gateway in
  front, with the server on loopback or a private network — the default bind is
  `127.0.0.1` for this reason.
- **Authorization is limited to five built-in roles.** With `--auth`, `read`,
  `readWrite`, `dbAdmin`, `userAdmin` are database-scoped and `root` is available
  on `admin`. Unsupported/custom roles are refused; empty roles grant nothing.
  Authentication is SCRAM-SHA-256. User/role changes take effect on existing
  sockets, and pending commits recheck grants. `userAdmin` on `admin` can grant
  `root`, as in MongoDB; reserve it for administrators.
- **Unicode password normalization is unsupported.** Creating/changing a password
  accepts nonempty printable ASCII and refuses other strings before storing a
  credential. Existing credentials are retained. SCRAM escaping of comma/equal
  in usernames is supported.
- **A kill is cooperative, so a few things cannot be interrupted.** `killOp`
  sets a flag the operation notices at its next check. That reaches every loop
  that can run long, but not an operation blocked waiting for a lock, and not
  one inside a sort — those run to completion whatever `killOp` says.
- **Authentication is off by default.** With `--auth` set and an empty user
  table, a standalone server needs `--bootstrap-user NAME` (password in
  `MULTIFORADB_BOOTSTRAP_PASSWORD`) and creates that user, root on `admin`,
  before it listens; without it the server refuses to start. No client may
  create a user or run `replSetInitiate` unauthenticated: the loopback check
  mongod uses is defeated by a gateway on the same host, where every client
  arrives from 127.0.0.1. A replica set member's `--bootstrap-user` is a login
  instead — root on `admin` while the set has no users, which is enough to
  initiate it and create the first real user (it must hold `root`) — because a
  member's users are replicated writes it cannot make at startup.
- **SCRAM credential material is stored unencrypted in both the WAL and the
  checkpoint data file.** The server enforces no permissions on those files.
  Protect the data directory and backups with filesystem permissions.
- **Release signing is available but only as strong as the key you have.**
  `tools/release.sh` signs `SHA256SUMS` (SSH when explicitly selected;
  otherwise minisign or GPG) and *refuses* to publish unsigned unless `--unsigned` is
  passed. `install.sh` verifies when a public key is configured:

  ```sh
  MULTIFORADB_MINISIGN_PUBKEY='RWQ...' sh install.sh   # or MULTIFORADB_GPG_KEY=<id>
  ```

  For GPG, prefer the full fingerprint of the imported public key. The installer
  resolves exactly one key and requires that key's signature (a signing subkey
  is accepted); a valid signature from another key in the keyring is refused.

  SSH signing uses `MULTIFORADB_SSH_KEY=/path/to/signing.key.pub` with an agent
  or a private-key path. Verification uses an independently obtained OpenSSH
  public-key file:

  ```sh
  MULTIFORADB_SSH_PUBKEY=/path/to/release-key.pub sh install.sh --version 0.1.0-beta.1
  ```

  The detached file is `SHA256SUMS.sig`, with namespace `multiforadb-release`.
  The installer accepts exactly the configured key and namespace. A missing
  signature or verifier, another key, a changed manifest or a `git` signature
  is refused. Keep the public key separate from the release host's trust path.

  With no key configured the installer says so and installs anyway on the
  checksum alone — which detects a corrupted transfer and not a compromised
  forge. Getting the public key from somewhere other than the release host is
  the whole point; a key shipped inside a script that host serves proves
  nothing.
- **Replica set peers authenticate, but do not encrypt.** Members prove the
  shared `--key-file` to each other with an HMAC-SHA-256 challenge in both
  directions, bound to both nonces and the set name, before any internal
  command; a client that has not -- including an authenticated user
  administrator -- is refused the replication endpoints. The key file is a
  shared secret: protect it like the data directory (`chmod 600`); a member refuses
  to start with one that group or others can read. Replicated
  data crosses between members in clear, under the same gateway/private-network
  model as client traffic. `--enable-test-commands` exposes fail points that can
  make any command fail or any connection close; never set it in production.
- **B+tree pages are not checksummed.** The file header, both watermark slots
  and every document are hashed: a document carries an xxh3 trailer in the slab
  (data-file format 2), checked on every read, and a mismatch is answered as
  `DataCorruptionDetected` (301) and logged rather than returned. Index node
  pages are not covered -- they are rewritten in place after a checkpoint
  publishes them, so a page hash would report a recoverable crash as damage --
  and a damaged node can give a wrong query answer undetected.

Each of these is being worked. What would make any of them a *report* rather
than a limit is a way to reach further than the description above admits.
