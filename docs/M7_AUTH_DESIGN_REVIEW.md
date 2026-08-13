# M7 design review — authentication

The last milestone before this server can be pointed at anything but a trusted
network, and the one the correctness order deliberately put last. PLAN D8 defers
a design to its milestone; this is that grilling, written before any code.

Everything in §1 was measured against mongod 8.3.7 with `--auth`, and §2 against
its stored credentials.

---

## 1. What the wire actually requires

**Three commands answer before authentication and the rest do not.** Measured,
and the list is shorter than it looks:

| command | without credentials |
|---|---|
| `ping`, `hello`, `isMaster` | **ok** |
| `find`, `insert`, `buildInfo`, `logout`, `createUser` | Unauthorized (13) `Command <name> requires authentication` |

`buildInfo` is the one worth pausing on: it looks like a handshake command and it
is not. Guessing that list would have got it wrong, which is the argument for the
table being generated from measurement rather than from intuition -- and for it
living beside the command table, where a new command inherits the safe answer by
omission.

**The refusal names the command.** `Command find requires authentication`, so the
sentence is built per command rather than shared, exactly as
`not_in_transaction` does it.

**Mechanism negotiation rides on `hello`.** `{hello: 1, saslSupportedMechs:
"admin.u"}` answers `saslSupportedMechs: ["SCRAM-SHA-1", "SCRAM-SHA-256"]` -- the
mechanisms *that user* has credentials for, not the ones the server supports.
A user created without a password would answer differently, which means the field
is a lookup and not a constant.

**The two failures have distinct codes and sentences:**

- a payload that does not authenticate → **AuthenticationFailed (18)**,
  `Authentication failed.` -- deliberately uninformative, and reproducing that
  is part of the contract rather than laziness: a server that says *why*
  authentication failed tells an attacker which half to change.
- a mechanism the user has no credentials for → **MechanismUnavailable (334)**,
  `Received authentication for mechanism NOPE which is not enabled`.

**The exchange is `saslStart` / `saslContinue`** carrying RFC 5802 SCRAM messages
as BinData, with `conversationId` and `done` on the replies. The driver marks
both commands sensitive, so they do not appear in command monitoring -- which
means the corpus for this row cannot be recorded through the driver's events and
has to drive raw OP_MSG, the same conclusion the retryable-writes row reached for
the same kind of reason (`tests/spec/retryable/raw.js` already exists).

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

- **The password is never stored, and neither is anything that verifies it
  directly.** `storedKey = H(clientKey)` and `serverKey = HMAC(saltedPassword,
  "Server Key")`, so a stolen database yields neither the password nor a
  replayable proof for a *different* nonce. That property is the entire reason
  SCRAM is worth implementing rather than comparing a hash.
- **The iteration counts differ per mechanism** (10000 / 15000) and are stored
  per credential rather than assumed, because a credential created by an older
  server carries its own.

Zig 0.16 has every primitive: `std.crypto.pwhash.pbkdf2` with
`HmacSha1`/`HmacSha256`, `std.crypto.auth.hmac`, `std.crypto.hash`. Nothing here
needs a hand-rolled cryptographic anything, and nothing here should have one.

## 3. Where users live

**A catalog section and a log record, not a collection.** `admin.system.users`
is what mongod *exposes*, and a client reads it with an ordinary `find` -- but
storing credentials as documents in an ordinary collection would put them
through the same write path a client can reach, and "a user is a document you
can update" is a larger surface than this row needs. The engine already has the
shape for durable server-side state that is not a collection: the session table
is a catalog section with its own log record (`record_type_session`), added at
M4.5 for exactly the reason that a log-only record would be lost at a
checkpoint.

So: a `record_type_user`, a table in the engine, and `usersInfo` reading it.
Whether `admin.system.users` is also *visible* to `find` is a separate decision
and should be made after the row works, not designed into it -- the spec suite
does not require it.

## 4. Enforcement, and the one place it can go

Authentication is per **connection**, so the state is a field on `Context` beside
`connection_id` -- and the check belongs in `dispatch`, next to the envelope
checks that already refuse for the shape of a request before any lock is taken.
That is the only place that sees every command, which is the property this check
needs above all others: a command that forgets to ask is a command that answers
without credentials.

The table from §1 becomes a `no_auth: bool` on `Command`, defaulting to false, so
a new command requires authentication **by omission**. The three that do not are
named, and the reason each is exempt is that a driver has to send it before it
can authenticate at all.

`--auth` gates the whole thing. Without it the server behaves as it does today,
which keeps every existing gate meaningful and makes the new behaviour testable
in isolation rather than by rewriting the suite.

## 5. What this row must refuse rather than half-do

- **Roles.** mongod's authorization is a role graph over databases and actions;
  this row implements *authentication* and a single privilege level. A user is
  either authenticated or not, and `roles` is stored and echoed back but not
  enforced. That must be said in the README in one sentence, because a client
  that creates a read-only user and gets a writable one has been told something
  false -- and the honest version is to refuse `createUser` with roles this
  server will not enforce, rather than to accept and ignore them.
- **`speculativeAuthenticate`**, the handshake optimisation that folds a
  `saslStart` into `hello`. Not implementing it costs a round trip and nothing
  else; implementing it wrong costs an authenticated connection that never
  authenticated.
- **x.509, LDAP, AWS IAM, `MONGODB-OIDC`**: not applicable to a single node with
  no key server, and `MechanismUnavailable` is the measured answer for a
  mechanism a user has no credentials for.
- **`authenticate`** (the pre-SCRAM MONGODB-CR command): removed in MongoDB 4.0,
  so refusing it is parity rather than a gap.

## 6. Slices, in the order they can be verified

1. **The credential**: derive and store `SCRAM-SHA-1`/`SCRAM-SHA-256` keys from a
   password; a unit test against the *measured* mongod credential for a known
   password, salt and iteration count, which is the only way to know the
   derivation is right rather than merely self-consistent.
2. **`createUser` / `dropUser` / `usersInfo`**, durable through the log, with the
   measured refusals. Verifiable with `--auth` off.
3. **`hello`'s `saslSupportedMechs`**, which is a lookup and answers per user.
4. **`saslStart` / `saslContinue`** and the SCRAM state machine, driven by a raw
   OP_MSG harness because the driver hides both commands from monitoring.
5. **Enforcement**: `no_auth` on the three commands, the check in dispatch, and
   `--auth`.
6. **The gate**: the upstream auth suite, and the number it starts at.

Slices 1-3 change nothing a client can see with `--auth` off, which is what makes
them safe to land first. Slice 5 is the one that can lock everyone out, and it
lands last for that reason.

## 7. What could still be wrong with this

- **A connection that authenticates and then has its user dropped.** mongod
  keeps the connection working until it re-authenticates; whatever is chosen here
  has to be chosen deliberately, because "the user is gone" and "this connection
  is still trusted" are both defensible and only one can be true.
- **The session table and the user table will both want to be catalog
  sections**, and they have different lifetimes: a session is reaped, a user is
  not. Sharing the mechanism is fine; sharing the reaper is not.
- **Timing.** A comparison of `storedKey` must be constant-time
  (`std.crypto.timing_safe.eql`), and the *absence* of a user must cost the same
  as a wrong password, or the error code stops being the only thing an attacker
  learns. mongod salts a nonexistent user's response for exactly this reason.
- **Every existing gate runs without `--auth`**, so none of them covers the
  authenticated path. The auth suite is the only thing that will, and if it turns
  out to need failpoints the way the retryable row did, this milestone needs its
  own corpus rather than a borrowed one.
