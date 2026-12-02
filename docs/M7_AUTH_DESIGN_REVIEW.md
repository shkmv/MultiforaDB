# M7 design review: authentication

M7 is the last milestone before this server can run outside a trusted network.
The correctness order put it last on purpose. PLAN D8 defers a design to its
milestone; this review is that design, written before any code.

Everything in §1 was measured against mongod 8.3.7 with `--auth`, and §2 against
its stored credentials.

---

## 1. What the wire requires

**Three commands answer before authentication; the rest do not.** Measured:

| command | without credentials |
|---|---|
| `ping`, `hello`, `isMaster` | **ok** |
| `find`, `insert`, `buildInfo`, `logout`, `createUser` | Unauthorized (13) `Command <name> requires authentication` |

`buildInfo` looks like a handshake command but is not. A guessed list would have
got it wrong, so the table comes from measurement. It lives beside the command
table, so a new command gets the safe answer by default.

**The refusal names the command.** The message is
`Command find requires authentication`, so it is built per command, the same
way `not_in_transaction` does it.

**Mechanism negotiation uses `hello`.** `{hello: 1, saslSupportedMechs:
"admin.u"}` answers `saslSupportedMechs: ["SCRAM-SHA-1", "SCRAM-SHA-256"]`: the
mechanisms *that user* has credentials for, not the ones the server supports.
A user created without a password would get a different answer, so the field is
a lookup, not a constant.

**The two failures have distinct codes and messages:**

- a payload that does not authenticate → **AuthenticationFailed (18)**,
  `Authentication failed.` The message is deliberately uninformative, and
  reproducing that is part of the contract: a server that says *why*
  authentication failed tells an attacker which half to change.
- a mechanism the user has no credentials for → **MechanismUnavailable (334)**,
  `Received authentication for mechanism NOPE which is not enabled`.

**The exchange is `saslStart` / `saslContinue`**, carrying RFC 5802 SCRAM
messages as BinData, with `conversationId` and `done` on the replies. The driver
marks both commands sensitive, so they do not appear in command monitoring. The
corpus for this row therefore cannot be recorded through the driver's events and
has to drive raw OP_MSG. The retryable-writes row reached the same conclusion
for a similar reason (`tests/spec/retryable/raw.js` already exists).

## 2. What a credential is

`admin.system.users` holds, per user:

```
{ _id: "admin.u", user: "u", db: "admin",
  credentials: {
    "SCRAM-SHA-1":   { iterationCount: 10000, salt: <16 B, b64>, storedKey: <20 B>, serverKey: <20 B> },
    "SCRAM-SHA-256": { iterationCount: 15000, salt: <28 B, b64>, storedKey: <32 B>, serverKey: <32 B> } },
  roles: [ { role: "root", db: "admin" } ] }
```

Two consequences for the design:

- **Neither the password nor anything that verifies it directly is stored.**
  `storedKey = H(clientKey)` and `serverKey = HMAC(saltedPassword, "Server
  Key")`, so a stolen database yields neither the password nor a replayable
  proof for a *different* nonce. This property is why SCRAM is worth
  implementing instead of comparing a hash.
- **The iteration counts differ per mechanism** (10000 / 15000). They are stored
  per credential, not assumed, because a credential created by an older server
  carries its own.

Zig 0.16 has every primitive: `std.crypto.pwhash.pbkdf2` with
`HmacSha1`/`HmacSha256`, `std.crypto.auth.hmac`, `std.crypto.hash`. No
cryptographic code needs to be hand-written, and none should be.

## 3. Where users live

**In a catalog section and a log record, not a collection.** mongod *exposes*
`admin.system.users`, and a client reads it with an ordinary `find`. Storing
credentials as documents in an ordinary collection would put them on the same
write path a client can reach, and "a user is a document you can update" is a
larger surface than this row needs. The engine already has a shape for durable
server-side state that is not a collection: the session table is a catalog
section with its own log record (`record_type_session`). It was added at M4.5
because a log-only record would be lost at a checkpoint.

So: a `record_type_user`, a table in the engine, and `usersInfo` reading it.
Whether `admin.system.users` is also *visible* to `find` is a separate decision.
It should be made after the row works, not designed into it; the spec suite does
not require it.

## 4. Enforcement, and the one place it can go

Authentication is per **connection**, so the state is a field on `Context` beside
`connection_id`. The check belongs in `dispatch`, next to the envelope checks
that already refuse a request by its shape before any lock is taken. `dispatch`
is the only place that sees every command, and this check needs that above all:
a command that forgets to ask answers without credentials.

The table from §1 becomes a `no_auth: bool` on `Command`, defaulting to false, so
a new command requires authentication **by default**. The three exempt commands
are named. Each is exempt because a driver has to send it before it can
authenticate.

`--auth` gates the whole feature. Without it the server behaves as it does
today. Every existing gate stays meaningful, and the new behaviour can be tested
in isolation without rewriting the suite.

## 5. What this row must refuse instead of half-doing

- **Roles.** mongod's authorization is a role graph over databases and actions.
  This row implements *authentication* and a single privilege level. A user is
  either authenticated or not, and `roles` is stored and echoed back but not
  enforced. The README must say so in one sentence: a client that creates a
  read-only user and gets a writable one has been told something false. The
  correct behaviour is to refuse `createUser` with roles this server will not
  enforce, not to accept and ignore them.
- **`speculativeAuthenticate`**, the handshake optimisation that folds a
  `saslStart` into `hello`. Not implementing it costs one round trip.
  Implementing it wrong produces a connection that is treated as authenticated
  without having authenticated.
- **x.509, LDAP, AWS IAM, `MONGODB-OIDC`**: not applicable to a single node with
  no key server. `MechanismUnavailable` is the measured answer for a mechanism a
  user has no credentials for.
- **`authenticate`** (the pre-SCRAM MONGODB-CR command): removed in MongoDB 4.0,
  so refusing it matches mongod.

## 6. Slices, in the order they can be verified

1. **The credential**: derive and store `SCRAM-SHA-1`/`SCRAM-SHA-256` keys from a
   password. A unit test checks the result against the *measured* mongod
   credential for a known password, salt and iteration count. That is the only
   way to know the derivation is correct and not merely self-consistent.
2. **`createUser` / `dropUser` / `usersInfo`**, durable through the log, with the
   measured refusals. Verifiable with `--auth` off.
3. **`hello`'s `saslSupportedMechs`**, a lookup that answers per user.
4. **`saslStart` / `saslContinue`** and the SCRAM state machine, driven by a raw
   OP_MSG harness because the driver hides both commands from monitoring.
5. **Enforcement**: `no_auth` on the three commands, the check in dispatch, and
   `--auth`.
6. **The gate**: the upstream auth suite, and its starting number.

Slices 1-3 change nothing a client can see with `--auth` off, so they are safe to
land first. Slice 5 can lock everyone out, so it lands last.

## 7. Open risks

- **A connection that authenticates and then has its user dropped.** mongod
  keeps the connection working until it re-authenticates. The choice here must be
  deliberate: "the user is gone" and "this connection is still trusted" are both
  defensible, and only one can hold.
- **The session table and the user table will both need catalog sections**, and
  they have different lifetimes: a session is reaped, a user is not. Sharing the
  mechanism is fine; sharing the reaper is not.
- **Timing.** A comparison of `storedKey` must be constant-time
  (`std.crypto.timing_safe.eql`). A missing user must cost the same as a wrong
  password, so that the error code stays the only thing an attacker learns.
  mongod salts a nonexistent user's response for this reason.
- **Every existing gate runs without `--auth`**, so none covers the
  authenticated path. Only the auth suite will. If it needs failpoints the way
  the retryable row did, this milestone needs its own corpus.
