# Security

## Reporting a vulnerability

Report it privately through GitHub: **Security → Report a vulnerability** on
<https://github.com/shkmv/MultiforaDB/security/advisories/new>. Please do not
open a public issue for a vulnerability report.

Include what you need to make the problem reproducible: the version
(`multiforadb --version`), the command or wire traffic that triggers it, and
what you expected instead. A proof of concept helps and is not required.

Expect an acknowledgement within a week. This is a small project with no
security team and no bug bounty. You will get a clear answer on whether the
report is a bug or a documented limit, and credit in the changelog if you want
it.

## Supported versions

Only the latest release. There are no backported security fixes below it.

## What is in scope

The engine, the wire protocol, the C API, and the installer. In particular:
crashes or memory-safety failures reachable from a client, a query that reads
or writes data the caller should not reach, anything that makes an
acknowledged write disappear, and anything in `install.sh` that could execute
or install unintended bytes.

## Known limits (not vulnerabilities)

These are documented gaps, not findings. You may still report them to raise
their priority. They are recorded in `README.md`'s "Not (yet) implemented" and
in `PLAN.md` §3 phase two.

- **No transport encryption.** Every document and every query crosses the
  wire in clear. SCRAM authentication does not send the password. It sends a
  proof. An eavesdropper gets the salt, the iteration count and the proof,
  which allows an offline dictionary attack but does not reveal the password
  directly. The `pwd` field of `createUser` and all data do cross in clear.
  This is `PLAN.md`'s P1 row. Until it lands, the supported deployment is TLS
  terminated by a gateway in front, with the server on loopback or a private
  network. The default bind is `127.0.0.1` for this reason.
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
- **`killOp` is cooperative.** It sets a flag that the operation reads at its
  next check. Every loop that can run long has such a check. An operation
  blocked on a lock, or one inside a sort, does not check, and runs to
  completion regardless of `killOp`.
- **Authentication is off by default.** With `--auth` set and an empty user
  table, a standalone server needs `--bootstrap-user NAME` (password in
  `MULTIFORADB_BOOTSTRAP_PASSWORD`) and creates that user, root on `admin`,
  before it listens. Without it the server refuses to start. No client may
  create a user or run `replSetInitiate` unauthenticated. mongod's loopback
  exception does not work behind a gateway on the same host, because every
  client then arrives from 127.0.0.1. On a replica set member,
  `--bootstrap-user` is a login instead: root on `admin` while the set has no
  users. That is enough to initiate the set and create the first real user,
  which must hold `root`. A member cannot create the user at startup because
  its users are replicated writes.
- **SCRAM credentials are stored unencrypted** in both the WAL and the
  checkpoint data file. The server enforces no permissions on those files.
  Protect the data directory and backups with filesystem permissions.
- **Release signing depends on how you obtain the public key.**
  `tools/release.sh` signs `SHA256SUMS` (SSH when explicitly selected,
  otherwise minisign or GPG). It refuses to publish unsigned unless `--unsigned`
  is passed. `install.sh` verifies when a public key is configured:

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

  With no key configured, the installer prints a warning and installs on the
  checksum alone. A checksum detects a corrupted transfer, not a compromised
  forge. Get the public key from somewhere other than the release host. A key
  shipped inside a script served by that host proves nothing.
- **Replica set peers authenticate but do not encrypt.** Before any internal
  command, members prove the shared `--key-file` to each other with an
  HMAC-SHA-256 challenge in both directions, bound to both nonces and the set
  name. A client without that proof is refused the replication endpoints, even
  an authenticated user administrator. The key file is a shared secret. Protect
  it like the data directory (`chmod 600`). A member refuses to start if group
  or others can read it. Replicated data crosses between members in clear,
  under the same gateway/private-network model as client traffic.
  `--enable-test-commands` exposes fail points that can make any command fail
  or any connection close. Never set it in production.
- **B+tree pages are not checksummed.** The file header, both watermark slots
  and every document are hashed. A document carries an xxh3 trailer in the
  slab (data-file format 2), checked on every read. On a mismatch the server
  logs it and returns `DataCorruptionDetected` (301) instead of the document.
  Index node pages are not covered. They are rewritten in place after a
  checkpoint publishes them, so a page hash would report a recoverable crash as
  damage. A damaged index node can return a wrong query result undetected.

Work on each of these is ongoing. Report one of them as a vulnerability only
if you find a way to go beyond what the description above allows.
