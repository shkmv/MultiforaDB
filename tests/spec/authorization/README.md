# Authorization gate (P2)

`commands.json` contains 522 observed command/role/database outcomes from
mongod 8.3.9 standalone. `security.json` and `security-replicaset.json` contain
21 and 31 observed ownership/revocation outcomes. Inputs are in `cases.js` and
`security.js`; generated JSON is never hand-edited. 8.3.7's startup check refuses
this host's kernel (SERVER-121912); existing 8.3.7 corpora were not rewritten.

```sh
mise exec -- zig build
node tests/spec/authorization/run.js
node tests/spec/authorization/run.js --security --replicaset
node tests/spec/authorization/persistence.js
```

These launch fresh servers and remove only their own files. Ports are 27064
and 27067 by default; override `AUTHZ_PORT`/`AUTHZ_PERSISTENCE_PORT` when needed.
Run the first two commands sequentially when they use the same port.
`AUTHZ_BIN` selects an isolated mutation binary.

For a disposable authenticated reference:

```sh
AUTHZ_REFERENCE_URL='mongodb://.../?directConnection=true&authSource=admin' \
  node tests/spec/authorization/record.js
AUTHZ_REFERENCE_URL='mongodb://.../?directConnection=true&authSource=admin' \
  node tests/spec/authorization/record.js --verify
AUTHZ_REFERENCE_URL='mongodb://.../?directConnection=true&authSource=admin' \
  node tests/spec/authorization/security.js --record
AUTHZ_REFERENCE_URL='mongodb://.../?directConnection=true&authSource=admin' \
  node tests/spec/authorization/security.js
```

The security recorder chooses its file from `hello.setName`; measure both a
standalone and an initialized single-node replica set. It uses raw SCRAM because
the driver overwrites client-supplied `lsid`. UID matches MongoDB's SHA-256 of
`user@db`, verified against r8.3.9's `logical_session_id_helpers.cpp` and commands.
MultiforaDB scopes its existing 16-byte session key with a domain-separated hash
of UID and the client UUID, preserving the WAL/catalog framing.

The replica-set runner passes `--multiforadb-policy` for four explicit divergences.
mongod committed an already-open transaction after role revocation and inserted
its document. The approved P2 design requires a fresh permission check, so this
server answers 13 and does not insert the document. The gate asserts both the
saved reference outcome and the stricter policy. These four are reported
separately from the 27 reference matches and are not counted as MongoDB parity
passes. Empty reads
also retain their namespace permission predicate. Each session holds at most 128
fixed, deduplicated predicates: database plus the complete allowed-role mask for
these five built-ins. No growing allocation is added to transaction reads. This
fixed metadata is additional to the byte budget for retained result/write/read
buffers and is bounded by `--max-sessions`.

The persistence gate checks changed grants through clean checkpoint/truncated
WAL, kill -9/replay and another checkpoint. Unit tests additionally cover
compaction, credential replacement and legacy zero-length grants. Enforcement,
database scope and cursor owner checks are mutation-checked in isolated sources.

Supported user administration is `createUser`, `updateUser`, `dropUser`,
`usersInfo: 1`; role grant/revoke commands and arbitrary usersInfo selectors are
refused. `showPrivileges`, custom data, authentication restrictions and mechanism
overrides are unsupported. `usersInfo` never returns credential material. Direct access to
`admin.system.users`/`admin.system.roles`, including pipelines, is refused with
115 instead of returning an empty collection. Pipeline traversal is bounded to
128 branches. New/changed passwords require nonempty printable ASCII until
Unicode SASLprep is implemented; existing credentials retain their verification
behavior. SCRAM username escaping and missing-account rejection are exercised.

## Migrating pre-P2 users

Existing `roles: []` records retain their credentials and receive **no grants**.
No account is promoted automatically. Before restarting an existing deployment
with P2 and `--auth`:

1. Stop the existing service and take the documented backup.
2. Start the new binary on isolated loopback with authentication disabled,
   pointing at the same database file. Keep the listener private throughout
   maintenance; only one process may own the file.
3. Use `updateUser` to assign an explicit administrator and each application role:

   ```javascript
   db.getSiblingDB('admin').runCommand({updateUser: 'alice', roles: ['root']})
   db.getSiblingDB('admin').runCommand({
     updateUser: 'app', roles: [{role: 'readWrite', db: 'application'}]
   })
   ```

4. Shut down cleanly and restart the normal service with `--auth`.

Use the user's actual authentication database in step 3. New application clients
must start fresh sessions after the upgrade: authenticated retry keys now include
the principal. Do not replay an old in-flight write across that migration. Older
binaries do not enforce roles, so downgrading an authenticated deployment loses
the P2 security boundary.
