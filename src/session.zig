//! Retryable-write session state: what the server has to remember so that the
//! same `(lsid, txnNumber, stmtId)` arriving twice writes once.
//!
//! Pure, in the sense `cursor.zig` next door is pure: it owns state and policy
//! and never executes anything, so it imports neither `db.zig` nor
//! `commands.zig`, and every rule below is testable with no engine, no socket
//! and no allocator beyond its own. What a recorded outcome *means* is the
//! caller's business -- this module only promises that the same key gets the
//! same answer back, and that it cannot forget one silently.
//!
//! ## The four things that decided this shape
//!
//! All measured against mongod 8.3.7 in a single-node replica set over raw
//! OP_MSG on 2026-08-11, the way `docs/M4_5_RETRYABLE_WRITES_DESIGN_REVIEW.md`
//! measured the rest of the feature. None of them is a guess.
//!
//!   - **One live transaction number per session.** A number below the highest
//!     seen answers TransactionTooOld (225) whether or not it was ever used, so
//!     the table holds one row per session rather than one per `(session,
//!     number)`, and a higher number discards the statements under the one
//!     before it.
//!   - **A full table refuses the newcomer and never evicts.** mongod started
//!     with `maxSessions=5` answered every session past the cap with
//!     TooManyLogicalSessions (261), and went on replaying the retries of the
//!     sessions it had already admitted. That is the opposite of what
//!     `cursor.Store` does, and the difference is what the victim loses: an
//!     evicted cursor costs its client a `CursorNotFound` every driver already
//!     handles, an evicted session costs it a second copy of a write that
//!     nothing detects.
//!   - **Ageing out is a silent double-apply in mongod too.** With the session
//!     timeout cut to a minute, the record was reaped somewhere between 60 s and
//!     90 s, and the retry that followed simply ran again: no error, a second
//!     document. So the guarantee has a cliff at the timeout *by design*, and
//!     refusing at the cap is a stronger promise than mongod makes rather than a
//!     weaker one.
//!   - **A second command on a busy session waits.** Two sockets sent the same
//!     key at once; the second answered 13 ms after the first with
//!     `retriedStmtIds` covering all 60000 statements, and the collection held
//!     60000 documents. There is no error code for the collision because there
//!     is no collision -- the loser blocks, then replays.
//!
//! ## Why `reserve` exists
//!
//! A statement must not be able to execute and then fail to be remembered:
//! that is precisely the double-apply this module is here to prevent, and it
//! would arrive as an out-of-memory at the worst possible moment. So room is
//! taken before the write runs and `record` is infallible, with the assertion to
//! say so. Every refusal this module can make happens before anything is
//! written.

const std = @import("std");
const authz = @import("authz.zig");
// Always active, including in the default ReleaseFast build -- see assert.zig.
const assert = @import("assert.zig").assert;
const assert_msg = @import("assert.zig").assert_msg;

/// A logical session id: the 16 bytes of the UUID in the command's `lsid`.
/// Structurally `wire.SessionId`, which is where one comes from; kept separate
/// so this module owes the wire format nothing.
pub const Id = [16]u8;

/// Minutes a session survives untouched. MongoDB's
/// `localLogicalSessionTimeoutMinutes`, and also the number `hello` advertises
/// as `logicalSessionTimeoutMinutes` -- `commands.zig` reads it from here, so
/// the promise on the wire and the reap behind it cannot drift apart.
pub const timeout_minutes: i32 = 30;

pub const default_idle_timeout_ms: i64 = @as(i64, timeout_minutes) * 60 * 1000;

/// How long a transaction may stay open before it is aborted. mongod's
/// `transactionLifetimeLimitSeconds`, and its default of 60 seconds.
///
/// **Why this is not just the session timeout.** An open transaction pins a
/// snapshot, and a pinned snapshot stops the slab reclaiming anything a version
/// it might read lives in -- measured at 2000 documents rewritten eight times,
/// +66.9 MB with one transaction open against +9.6 MB with none. A client that
/// opens a transaction and goes away therefore costs disk for as long as its
/// session survives, and a session survives 30 minutes. Sixty seconds is
/// mongod's answer to the same problem.
pub const default_txn_lifetime_ms: i64 = 60 * 1000;

/// Sessions held at once. The same 4096 as the cursor registry, and for the
/// same reason -- it is a client-driven count, not a data-driven one.
pub const default_capacity: u32 = 4096;
pub const HistoryEpoch = enum { legacy, retained };

/// Recorded statements held across every session, in bytes.
///
/// The second bound, and the one that actually binds: a session is a row, but a
/// row may carry a statement per document in a batch, and mongod accepts 100000
/// documents in one `insert`. At `@sizeOf(Statement)` that is ~2 MB for a single
/// command, so capacity alone would bound this table at gigabytes. 64 MiB is
/// ~30 such batches live at once, which is far past what a client that is
/// actually retrying does.
pub const default_budget_bytes: u64 = 64 * 1024 * 1024;

/// What one statement did, in the shape a reply needs it back.
///
/// `n`/`n_modified` rather than opaque bytes because they are what every one of
/// the four retryable commands reports and what makes the memory bound
/// provable. `doc` is for the two places a value has to come back whole -- an
/// upsert's generated `_id`, and `findAndModify`'s image -- and is empty in the
/// common case.
pub const Outcome = struct {
    n: u32 = 0,
    n_modified: u32 = 0,
    /// Canonical BSON bytes, owned by the table and valid only while the
    /// session is checked out.
    doc: []const u8 = &.{},
    /// The statement ran, and what it answered is not known.
    ///
    /// Only replay produces this, and only from a write record's statement key:
    /// the key says a statement happened, the session record that carried its
    /// reply was lost to a torn commit, and no amount of reading the write back
    /// reconstructs `n` for a multi-document update or the pre-image a
    /// `findAndModify` returned. A retry must not re-execute -- that is the
    /// duplicate the key exists to prevent -- and must not invent an answer
    /// either, so it is told the history is incomplete. mongod answers the same
    /// way when a retryable write's oplog entry is there and its image is not.
    incomplete: bool = false,
};

/// A recorded statement. Offsets into the session's `docs` rather than a slice,
/// so appending to it cannot invalidate what is already stored.
const Statement = struct {
    stmt_id: i32,
    n: u32,
    n_modified: u32,
    doc_off: u32,
    doc_len: u32,
    /// See `Outcome.incomplete`. A byte per statement, and it has to live here
    /// rather than be inferred from `n == 0`: a delete that matched nothing is
    /// a real, complete outcome with `n: 0`, and answering it as incomplete
    /// would turn a correct retry into an error.
    incomplete: bool = false,
};

/// Snapshot/catalog counts are bounded by the table budget, not a single
/// command's statement limit: one session can retain several commands.
pub const statement_bytes = @sizeOf(Statement);

pub const Session = struct {
    id: Id,
    /// The highest transaction number this session has been seen at. Anything
    /// below it is TransactionTooOld; anything above it forgets the statements
    /// recorded here.
    txn_number: i64,
    last_use_ms: i64,
    /// This ID's epoch has canonical journal history. Sticky across memory-only
    /// higher transaction intents; it does not certify their current floor.
    canonical_id: bool = false,
    /// A command holds this session right now. A second one waits rather than
    /// failing, which is what mongod does.
    busy: bool = false,
    /// Commands blocked on `busy`. A session with waiters must survive the
    /// reaper: the waiter is holding a pointer to it across the wait, and the
    /// mutex is dropped while it sleeps.
    waiters: u32 = 0,
    /// Where this session's transaction stands, for the `txn_number` above.
    ///
    /// One transaction per session at most: a *newer* number silently abandons
    /// an open one -- measured, and the same one-live-number shape the
    /// retryable-write statements above already have, which is why the state
    /// hangs off this table rather than a registry of its own
    /// (`docs/M4_LOCK_MODEL_DESIGN_REVIEW.md` §6).
    txn_state: TxnState = .none,
    /// The write sequence this transaction reads as of. Taken when it opens, so
    /// every read it makes sees the same world -- which is what "repeatable"
    /// means and what a snapshot is for. Zero outside a transaction.
    txn_snapshot: u64 = 0,
    /// When this transaction opened, for the lifetime limit. Distinct from
    /// `last_use_ms`, which every operation refreshes: mongod's
    /// `transactionLifetimeLimitSeconds` bounds how long a transaction may be
    /// *open*, not how long it may be idle, so a busy transaction that never
    /// commits is expired just the same. Meaningful only while
    /// `txn_state == .open`.
    txn_started_ms: i64 = 0,
    /// What an open transaction has written and not yet applied.
    ///
    /// A transaction cannot apply as it goes: there is no undo in this engine
    /// -- a write reaches the slab, every index and the log at once, and
    /// `abortTransaction` would have to reverse all three
    /// (`docs/M4_LOCK_MODEL_DESIGN_REVIEW.md` §3). So it buffers, which is the
    /// `$out` shape one size up, and `commitTransaction` applies the whole
    /// buffer under the collection locks `Engine.LockSet` orders.
    ///
    /// Framed rather than structured because the namespace strings arrive in a
    /// message that dies with the command: each entry is
    /// `[u8 kind][u16 db][u16 coll][u16 id][u32 doc]` and their bytes, appended
    /// in the order the client wrote them, which is the order they are applied
    /// in -- and, for a document written twice, the order that decides which
    /// write wins.
    txn_writes: std.ArrayListUnmanaged(u8) = .empty,
    /// How many entries `txn_writes` holds, so a reply can count them without
    /// walking the frame.
    txn_write_count: u32 = 0,
    /// What an open transaction has *read*, so the commit can tell whether any
    /// of it moved underneath.
    ///
    /// This is §5's optimistic half: nothing is locked while the transaction
    /// runs, and at commit every document it read is compared against what is
    /// there now. A document that changed is a WriteConflict; one that did not
    /// is proof the transaction's reasoning still holds.
    ///
    /// Identity and a hash, not the bytes: `[u16 db][u16 coll][u16 id][u64
    /// hash]` and their bytes, where the hash is XxHash3 of the stored
    /// document. Keeping the bytes would make the read set as large as the
    /// documents read, and the only question asked of it is "is this still what
    /// it was".
    ///
    /// **Deliberately a superset of what was returned**: every document the
    /// scan *matched* is recorded, not only the page that came back. A read set
    /// that is too large produces a conflict that need not have happened; one
    /// that is too small misses a real one. Slow beats wrong, which is the same
    /// trade `index.zig`'s candidate rule makes.
    txn_reads: std.ArrayListUnmanaged(u8) = .empty,
    /// Privileges used by a transaction, including reads that matched nothing.
    /// Fixed and deduplicated: no new long-lived allocation on a read path.
    txn_permissions: [128]authz.Required = undefined,
    txn_permission_count: u8 = 0,
    /// Sorted by `stmt_id`, so a lookup is a binary search and the sortedness
    /// itself is an assertion. Usually appended to in order; a client naming its
    /// own `stmtIds` may not.
    statements: std.ArrayListUnmanaged(Statement) = .empty,
    docs: std.ArrayListUnmanaged(u8) = .empty,
    /// Exact committed reply, owned in `docs` and charged by its existing budget.
    txn_reply_off: u32 = 0,
    txn_reply_len: u32 = 0,
    /// What this session is charged against the table's budget: the capacity of
    /// both lists, not their length, because capacity is what is actually held.
    charged: u64 = 0,

    fn deinit(self: *Session, gpa: std.mem.Allocator) void {
        self.statements.deinit(gpa);
        self.docs.deinit(gpa);
        self.txn_writes.deinit(gpa);
        self.txn_reads.deinit(gpa);
    }

    fn footprint(self: *const Session) u64 {
        return self.statements.capacity * @sizeOf(Statement) +
            self.docs.capacity + self.txn_writes.capacity + self.txn_reads.capacity;
    }

    /// Buffer one write for an open transaction. Call it through
    /// `Table.txn_buffer`, which holds the mutex the table's budget is counted
    /// under -- the capacity this grows is charged against it, and `take_room`
    /// asserts that what a session holds is what the table thinks it holds.
    fn txn_buffer(
        self: *Session,
        gpa: std.mem.Allocator,
        op: TxnOp,
        db_name: []const u8,
        coll_name: []const u8,
        id_enc: []const u8,
        doc: []const u8,
    ) !void {
        assert_msg(self.busy, "a transaction write was buffered without checking the session out");
        assert_msg(self.txn_state == .open, "a transaction write was buffered outside an open transaction");
        // u32 lengths: an `_id` has no limit of its own below the document's,
        // and a u16 truncated one past 64 KiB, so the next frame was read out
        // of the middle of the `_id`'s bytes.
        var head: [txn_write_head]u8 = undefined;
        head[0] = @backingInt(op);
        std.mem.writeInt(u32, head[1..5], @intCast(db_name.len), .little);
        std.mem.writeInt(u32, head[5..9], @intCast(coll_name.len), .little);
        std.mem.writeInt(u32, head[9..13], @intCast(id_enc.len), .little);
        std.mem.writeInt(u32, head[13..17], @intCast(doc.len), .little);
        try self.txn_writes.ensureUnusedCapacity(
            gpa,
            head.len + db_name.len + coll_name.len + id_enc.len + doc.len,
        );
        self.txn_writes.appendSliceAssumeCapacity(&head);
        self.txn_writes.appendSliceAssumeCapacity(db_name);
        self.txn_writes.appendSliceAssumeCapacity(coll_name);
        self.txn_writes.appendSliceAssumeCapacity(id_enc);
        self.txn_writes.appendSliceAssumeCapacity(doc);
        self.txn_write_count += 1;
    }

    /// Record one document this transaction read. Idempotent on `(db, coll,
    /// id)`: reading the same document twice records it once, and the *first*
    /// hash is the one kept -- what the transaction saw when it started
    /// reasoning about the document is what has to still be true.
    fn txn_read(
        self: *Session,
        gpa: std.mem.Allocator,
        db_name: []const u8,
        coll_name: []const u8,
        id_enc: []const u8,
        hash: u64,
    ) !void {
        assert_msg(self.busy, "a transaction read was recorded without checking the session out");
        var it = self.read_iter();
        while (it.next()) |e| {
            if (std.mem.eql(u8, e.db, db_name) and
                std.mem.eql(u8, e.coll, coll_name) and
                std.mem.eql(u8, e.id, id_enc)) return;
        }
        var head: [txn_read_head]u8 = undefined;
        std.mem.writeInt(u32, head[0..4], @intCast(db_name.len), .little);
        std.mem.writeInt(u32, head[4..8], @intCast(coll_name.len), .little);
        std.mem.writeInt(u32, head[8..12], @intCast(id_enc.len), .little);
        var hash_bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &hash_bytes, hash, .little);
        try self.txn_reads.ensureUnusedCapacity(
            gpa,
            head.len + db_name.len + coll_name.len + id_enc.len + hash_bytes.len,
        );
        self.txn_reads.appendSliceAssumeCapacity(&head);
        self.txn_reads.appendSliceAssumeCapacity(db_name);
        self.txn_reads.appendSliceAssumeCapacity(coll_name);
        self.txn_reads.appendSliceAssumeCapacity(id_enc);
        self.txn_reads.appendSliceAssumeCapacity(&hash_bytes);
    }

    /// Walk the read set.
    pub const TxnReads = struct {
        bytes: []const u8,
        at: usize = 0,

        pub const Entry = struct {
            db: []const u8,
            coll: []const u8,
            id: []const u8,
            hash: u64,
        };

        pub fn next(self: *TxnReads) ?Entry {
            if (self.at + txn_read_head > self.bytes.len) return null;
            const db_len = std.mem.readInt(u32, self.bytes[self.at..][0..4], .little);
            const coll_len = std.mem.readInt(u32, self.bytes[self.at + 4 ..][0..4], .little);
            const id_len = std.mem.readInt(u32, self.bytes[self.at + 8 ..][0..4], .little);
            var p = self.at + txn_read_head;
            const db_name = self.bytes[p .. p + db_len];
            p += db_len;
            const coll_name = self.bytes[p .. p + coll_len];
            p += coll_len;
            const id_enc = self.bytes[p .. p + id_len];
            p += id_len;
            const hash = std.mem.readInt(u64, self.bytes[p..][0..8], .little);
            self.at = p + 8;
            return .{ .db = db_name, .coll = coll_name, .id = id_enc, .hash = hash };
        }
    };

    pub fn read_iter(self: *const Session) TxnReads {
        return .{ .bytes = self.txn_reads.items };
    }

    /// Walk the buffer in the order it was written.
    /// Frame heads of the two in-memory buffers: an op byte and four u32
    /// lengths, and three u32 lengths.
    const txn_write_head = 17;
    const txn_read_head = 12;

    pub const TxnWrites = struct {
        bytes: []const u8,
        at: usize = 0,

        pub const Entry = struct {
            op: TxnOp,
            db: []const u8,
            coll: []const u8,
            /// `bson.encode_key` of the document's `_id`.
            id: []const u8,
            /// The whole document for an insert or a replace; empty for a
            /// remove, which is named by its `_id` alone.
            doc: []const u8,
        };

        pub fn next(self: *TxnWrites) ?Entry {
            if (self.at + txn_write_head > self.bytes.len) return null;
            const op: TxnOp = @fromBackingInt(@intCast(self.bytes[self.at]));
            const db_len = std.mem.readInt(u32, self.bytes[self.at + 1 ..][0..4], .little);
            const coll_len = std.mem.readInt(u32, self.bytes[self.at + 5 ..][0..4], .little);
            const id_len = std.mem.readInt(u32, self.bytes[self.at + 9 ..][0..4], .little);
            const doc_len = std.mem.readInt(u32, self.bytes[self.at + 13 ..][0..4], .little);
            var p = self.at + txn_write_head;
            const db_name = self.bytes[p .. p + db_len];
            p += db_len;
            const coll_name = self.bytes[p .. p + coll_len];
            p += coll_len;
            const id_enc = self.bytes[p .. p + id_len];
            p += id_len;
            const doc = self.bytes[p .. p + doc_len];
            self.at = p + doc_len;
            return .{ .op = op, .db = db_name, .coll = coll_name, .id = id_enc, .doc = doc };
        }
    };

    pub fn txn_iter(self: *const Session) TxnWrites {
        return .{ .bytes = self.txn_writes.items };
    }

    /// Drop the buffer, on commit as well as on abort: what a committed
    /// transaction wrote is in the engine, and what an aborted one wrote never
    /// happened. Capacity is kept -- the session may open another.
    pub fn txn_clear(self: *Session) void {
        self.txn_writes.clearRetainingCapacity();
        self.txn_write_count = 0;
        self.txn_reads.clearRetainingCapacity();
        self.txn_permission_count = 0;
    }

    pub fn txn_require(self: *Session, required: authz.Required) !void {
        for (self.txn_permissions[0..self.txn_permission_count]) |*existing| {
            if (existing.equal(&required)) return;
        }
        if (self.txn_permission_count == self.txn_permissions.len) return error.PermissionLimit;
        self.txn_permissions[self.txn_permission_count] = required;
        self.txn_permission_count += 1;
    }

    /// Where `stmt_id` sits, or where it would be inserted.
    fn seek(self: *const Session, stmt_id: i32) struct { at: usize, found: bool } {
        var lo: usize = 0;
        var hi: usize = self.statements.items.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const here = self.statements.items[mid].stmt_id;
            if (here == stmt_id) return .{ .at = mid, .found = true };
            if (here < stmt_id) lo = mid + 1 else hi = mid;
        }
        return .{ .at = lo, .found = false };
    }

    /// What this statement did last time, or null if it has not run. Valid only
    /// while the session is checked out, which is what makes the `doc` slice
    /// safe to hand back without copying.
    pub fn recorded(self: *const Session, stmt_id: i32) ?Outcome {
        assert_msg(self.busy, "a session was read without being checked out");
        const hit = self.seek(stmt_id);
        if (!hit.found) return null;
        const st = self.statements.items[hit.at];
        return .{
            .n = st.n,
            .n_modified = st.n_modified,
            .doc = self.docs.items[st.doc_off..][0..st.doc_len],
            .incomplete = st.incomplete,
        };
    }

    /// One recorded statement, for the two places that have to write the table
    /// out: the log record a command appends beside its writes, and the catalog
    /// section a checkpoint writes. Both read it, neither may see the offsets
    /// `Statement` stores it with.
    pub const Recorded = struct { stmt_id: i32, outcome: Outcome };

    pub fn count(self: *const Session) usize {
        return self.statements.items.len;
    }

    pub fn at(self: *const Session, i: usize) Recorded {
        const st = self.statements.items[i];
        return .{ .stmt_id = st.stmt_id, .outcome = .{
            .n = st.n,
            .n_modified = st.n_modified,
            .doc = self.docs.items[st.doc_off..][0..st.doc_len],
            .incomplete = st.incomplete,
        } };
    }

    /// Forget everything recorded, which is what a higher transaction number
    /// does. Capacity is kept, so the charge against the budget does not move.
    fn forget(self: *Session) void {
        // canonical_id survives: an unjournaled higher intent cannot authorize
        // local deletion of an ID whose earlier history still belongs to the journal.
        self.txn_reply_off = 0;
        self.txn_reply_len = 0;
        self.statements.clearRetainingCapacity();
        self.docs.clearRetainingCapacity();
        self.txn_clear();
        // A newer transaction number abandons whatever the old one was doing.
        // Measured: committing the abandoned one afterwards is TransactionTooOld,
        // which the number comparison in `checkout` already answers -- so the
        // state simply goes, rather than being remembered as abandoned.
        self.txn_state = .none;
    }

    pub fn commit_reply(self: *const Session) []const u8 {
        return self.docs.items[self.txn_reply_off..][0..self.txn_reply_len];
    }
};

/// The four states a session's transaction can be in, and the whole of what
/// makes one code rather than another. Measured on a single-node replica set
/// running mongod 8.3.7; every transition is in `tests/spec/transactions/`.
///
/// The asymmetry worth knowing before reading the transitions: **commit is
/// idempotent and abort is not.** Committing twice answers ok both times,
/// which is what makes a retried `commitTransaction` safe and is the same
/// reasoning the retryable writes beside it are built on. Aborting twice is
/// NoSuchTransaction.
/// What one buffered write does. A transaction cannot apply as it goes, so the
/// three verbs the engine has are recorded and replayed at commit.
pub const TxnOp = enum(u8) {
    /// A document that did not exist: `engine.insert`.
    insert = 0,
    /// A document that did, with new contents under the same `_id`. Also what
    /// an update inside a transaction produces -- the operators are applied
    /// here and the *result* is buffered, because the engine has no way to
    /// record "apply these operators later" and re-applying them at commit
    /// would run them against a document that may have moved.
    replace = 1,
    /// A document that should no longer exist: `engine.remove_by_id`.
    remove = 2,
    /// A namespace that should exist. Carries neither a document nor an `_id`:
    /// `create` inside a transaction buffers the *intent*, which is what makes
    /// it possible at all -- the objection to DDL in a transaction is that it
    /// takes the catalog lock exclusively, and a buffered intent takes no lock
    /// until the commit already holds that one.
    create = 3,
    /// An index to build. Carries the spec document; the `_id` slot is unused.
    ///
    /// Only ever on a namespace the transaction itself creates -- which is
    /// mongod's rule, and the reason it is allowed at all: a new collection is
    /// empty, so there is nothing to scan under a lock.
    create_index = 4,
};

pub const TxnState = enum {
    /// No transaction on this number. An operation carrying `autocommit`
    /// without having started one is NoSuchTransaction (251).
    none,
    /// Started and running. Operations join it; commit and abort end it.
    open,
    /// Committed. A further commit is ok; anything else is
    /// TransactionCommitted (256).
    committed,
    /// Aborted, by the client or by a conflict. Everything, commit included,
    /// is NoSuchTransaction (251) -- and mongod's sentence for it says "has
    /// been aborted", which is how a client tells this apart from a
    /// transaction that never existed.
    aborted,
};

pub const CheckoutError = error{
    /// A transaction number below the highest this session has seen. mongod's
    /// TransactionTooOld (225).
    TransactionTooOld,
    /// The table is full, of sessions or of recorded statements. mongod's
    /// TooManyLogicalSessions (261) -- one error for both bounds because mongod
    /// only has the one, and both mean the same thing to a client.
    TooManySessions,
    OutOfMemory,
    Canceled,
};

pub const ReserveError = error{ TooManySessions, OutOfMemory, Canceled };

pub const Table = struct {
    /// Guards every field below, and `Session.busy`/`waiters`. Normally a leaf.
    /// Member lease/retirement publication holds the cluster gate first, then
    /// this mutex through journal/native redo persistence. That path never
    /// acquires catalog/collection locks; checkpoints also take the gate first.
    ///
    /// It is *not* held while a checked-out session's command runs -- `busy` is
    /// what excludes the second command, and it is set and cleared under this
    /// mutex. So the descent is session -> collection -> log, and it cannot
    /// cycle: a command holds at most one session, and a session at most one
    /// command.
    mutex: std.Io.Mutex = .init,
    /// Woken when a session is checked back in.
    idle: std.Io.Condition = std.Io.Condition.init,
    /// Boxed for the same reason cursors are: a checked-out session is held
    /// across a write, and the map may rehash under a concurrent checkout.
    ///
    /// An array map rather than a plain one so `sweep` can remove as it walks:
    /// the reap is the only operation that touches every row, and the ordering
    /// a swap-remove destroys is ordering this table never had.
    map: std.AutoArrayHashMapUnmanaged(Id, *Session) = .empty,
    capacity: u32 = default_capacity,
    budget_bytes: u64 = default_budget_bytes,
    used_bytes: u64 = 0,
    idle_timeout_ms: i64 = default_idle_timeout_ms,
    /// Live members retire rows through ordered journal metadata, never by a
    /// local timer or checkout. Private/legacy recovery keeps its own policy.
    durable_retirement: bool = false,
    /// Milliseconds a transaction may stay open; 0 disables the limit.
    txn_lifetime_ms: i64 = default_txn_lifetime_ms,
    gpa: std.mem.Allocator,

    pub fn init(gpa: std.mem.Allocator, capacity: u32, budget_bytes: u64) Table {
        assert(capacity > 0);
        return .{ .gpa = gpa, .capacity = capacity, .budget_bytes = budget_bytes };
    }

    pub fn deinit(self: *Table) void {
        for (self.map.values()) |s| {
            s.deinit(self.gpa);
            self.gpa.destroy(s);
        }
        self.map.deinit(self.gpa);
        self.used_bytes = 0;
    }

    /// Claim a session for one command, establishing it if this is its first
    /// write and advancing it if the transaction number moved up.
    ///
    /// Blocks while another command holds the same session. Every failure it
    /// can report happens before the caller writes anything.
    pub fn checkout(
        self: *Table,
        io: std.Io,
        id: Id,
        txn: i64,
        now_ms: i64,
    ) CheckoutError!*Session {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);

        const s = try self.entry(id, txn, now_ms);
        // The wait drops the mutex, so the session must be pinned against the
        // reaper for its duration -- `busy` is not set yet and cannot be, since
        // the point of waiting is that someone else holds it.
        while (s.busy) {
            s.waiters += 1;
            defer s.waiters -= 1;
            try self.idle.wait(io, &self.mutex);
        }
        // Re-read rather than trust what `entry` saw: whoever we waited for may
        // have moved the transaction number on.
        if (txn < s.txn_number) return error.TransactionTooOld;
        if (txn > s.txn_number) {
            s.forget();
            // `forget` drops an abandoned transaction's buffer, which is
            // capacity the table is still charging for until it is re-priced.
            self.recharge(s);
            s.txn_number = txn;
        }
        s.busy = true;
        s.last_use_ms = if (self.durable_retirement) @max(s.last_use_ms, now_ms) else now_ms;
        return s;
    }

    /// Hand a session back and wake anything waiting on it.
    pub fn checkin(self: *Table, io: std.Io, s: *Session, now_ms: i64) void {
        self.mutex.lock(io) catch {
            // Cancelled while returning a session would otherwise leave it busy
            // forever: unreachable, un-reapable, and blocking every later write
            // on it. Clearing without the mutex is the lesser evil -- the field
            // is only ever written by the one command that holds it.
            s.busy = false;
            return;
        };
        defer self.mutex.unlock(io);
        assert_msg(s.busy, "a session was checked in that was not checked out");
        s.busy = false;
        s.last_use_ms = if (self.durable_retirement) @max(s.last_use_ms, now_ms) else now_ms;
        self.idle.broadcast(io);
    }

    /// Make room for `count` more statements carrying `doc_bytes` between them.
    ///
    /// Called before the statements execute, so that `record` cannot fail after
    /// the write. An over-estimate is fine and costs only budget.
    /// Buffer one of an open transaction's writes, charged against the table's
    /// budget like everything else a session holds.
    ///
    /// A transaction that outgrows the budget is refused rather than allowed to
    /// push the table past it -- the same answer a session that records too
    /// many statements gets, and for the same reason: the bound is a fact about
    /// this process's memory, not an estimate.
    pub fn txn_buffer(
        self: *Table,
        io: std.Io,
        s: *Session,
        op: TxnOp,
        db_name: []const u8,
        coll_name: []const u8,
        id_enc: []const u8,
        doc: []const u8,
    ) !void {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        const need = 11 + db_name.len + coll_name.len + id_enc.len + doc.len;
        if (self.used_bytes - s.charged + s.footprint() + need > self.budget_bytes) {
            return error.TooManySessions;
        }
        // **Another open transaction's intent on this document is a conflict,
        // now, not at the commit.** This is the check that makes a
        // write-against-write conflict arrive on the statement that caused it,
        // which is where mongod raises it from its snapshot -- and it needs no
        // snapshot, only the knowledge of who else has written to this `_id`
        // and not yet committed. That knowledge is right here: every open
        // transaction's buffer is in this table, under this mutex.
        //
        // It is in `txn_buffer` rather than in the four call sites so that a
        // path which learns to buffer a write cannot forget to ask. Only the
        // document ops are checked: `create` and `create_index` name a
        // namespace rather than a document, and two transactions creating the
        // same collection are settled at the commit by the catalog lock.
        if (op != .create and op != .create_index) {
            if (self.intent_held_by_other(s, db_name, coll_name, id_enc)) return error.WriteConflict;
        }
        try s.txn_buffer(self.gpa, op, db_name, coll_name, id_enc, doc);
        self.recharge(s);
    }

    /// Whether some *other* open transaction has buffered a write to this
    /// document. Caller holds the table mutex.
    ///
    /// Linear in open transactions times their buffered writes, which is the
    /// shape this table already is: it is capped at `capacity` sessions and
    /// each transaction is capped by the byte budget, so the walk is bounded by
    /// construction rather than by hope.
    fn intent_held_by_other(
        self: *Table,
        self_session: *Session,
        db_name: []const u8,
        coll_name: []const u8,
        id_enc: []const u8,
    ) bool {
        for (self.map.values()) |other| {
            if (other == self_session) continue;
            if (other.txn_state != .open) continue;
            var it = other.txn_iter();
            while (it.next()) |e| {
                if (e.op == .create or e.op == .create_index) continue;
                if (!std.mem.eql(u8, e.db, db_name)) continue;
                if (!std.mem.eql(u8, e.coll, coll_name)) continue;
                if (std.mem.eql(u8, e.id, id_enc)) return true;
            }
        }
        return false;
    }

    /// Record one document an open transaction read, charged against the
    /// table's budget. A transaction that reads past it is refused: a read set
    /// this cannot hold is a validation it cannot perform, and performing none
    /// while answering `ok` is the shape §5 refuses.
    /// Whether any session holds an open transaction, which is what the
    /// engine's reclamation horizon asks: while one does, a superseded document
    /// version may still be read and its slab window may not be given back.
    /// The oldest snapshot any open transaction reads as of, or null when none
    /// is open. The reclamation horizon: nothing a snapshot at or above this
    /// could still need may be given back.
    pub fn oldest_snapshot(self: *Table, io: std.Io) ?u64 {
        self.mutex.lock(io) catch return 0;
        defer self.mutex.unlock(io);
        var oldest: ?u64 = null;
        for (self.map.values()) |s| {
            if (s.txn_state != .open) continue;
            const at = s.txn_snapshot;
            if (oldest == null or at < oldest.?) oldest = at;
        }
        return oldest;
    }

    pub fn any_open_transaction(self: *Table, io: std.Io) bool {
        self.mutex.lock(io) catch return true;
        defer self.mutex.unlock(io);
        for (self.map.values()) |s| {
            if (s.txn_state == .open) return true;
        }
        return false;
    }

    pub fn txn_read(
        self: *Table,
        io: std.Io,
        s: *Session,
        db_name: []const u8,
        coll_name: []const u8,
        id_enc: []const u8,
        hash: u64,
    ) !void {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        const need = 14 + db_name.len + coll_name.len + id_enc.len;
        if (self.used_bytes - s.charged + s.footprint() + need > self.budget_bytes) {
            return error.TooManySessions;
        }
        try s.txn_read(self.gpa, db_name, coll_name, id_enc, hash);
        self.recharge(s);
    }

    /// Drop an open transaction's buffer and give its room back.
    pub fn txn_clear(self: *Table, io: std.Io, s: *Session) void {
        self.mutex.lock(io) catch {
            // The same lesser evil `checkin` takes: losing the mutex here
            // would otherwise leave a session holding a buffer nothing will
            // ever apply, and the field is only written by the command that
            // holds the session.
            s.txn_clear();
            return;
        };
        defer self.mutex.unlock(io);
        s.txn_clear();
        self.recharge(s);
    }

    pub fn reserve(
        self: *Table,
        io: std.Io,
        s: *Session,
        count: u32,
        doc_bytes: usize,
    ) ReserveError!void {
        assert_msg(s.busy, "a session was reserved against without being checked out");
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        return self.take_room(s, count, doc_bytes);
    }

    /// The body of `reserve`, with the mutex already held. `restore` shares it,
    /// which is what keeps an open's accounting the same accounting a running
    /// server does rather than a second copy of it. Caller holds the mutex.
    fn take_room(self: *Table, s: *Session, count: u32, doc_bytes: usize) ReserveError!void {
        assert(s.footprint() == s.charged);
        const statements_need = s.statements.items.len + count;
        const docs_need = s.docs.items.len + doc_bytes;
        const after = statements_need * @sizeOf(Statement) + docs_need;

        // Judged before anything grows, so a refusal costs nothing and needs no
        // rollback -- and a rollback here could only shrink the session below
        // room it had already been granted.
        if (after > s.charged and self.used_bytes - s.charged + after > self.budget_bytes) {
            return error.TooManySessions;
        }
        // Precise rather than amortised: a doubling allocator would put the
        // table over its budget by the growth factor, which turns the bound
        // from a fact into an estimate. One command reserves once, so the
        // repeated-growth cost this gives up is not paid on any real path.
        errdefer self.recharge(s);
        try s.statements.ensureTotalCapacityPrecise(self.gpa, statements_need);
        try s.docs.ensureTotalCapacityPrecise(self.gpa, docs_need);
        self.recharge(s);
        assert(self.used_bytes <= self.budget_bytes);
    }

    /// Remember what a statement did. Infallible by construction: `reserve` has
    /// already taken the room, and the assertions below are what say so.
    pub fn record(self: *Table, s: *Session, stmt_id: i32, outcome: Outcome) void {
        assert_msg(s.busy, "a statement was recorded without checking the session out");
        self.write(s, stmt_id, outcome);
    }

    /// Publish a leader's committed reply from room reserved before applying
    /// its writes. The caller retains the cluster gate until journal durability.
    pub fn record_commit(self: *Table, io: std.Io, s: *Session, reply: []const u8) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        assert(s.busy);
        assert(s.txn_state == .open);
        assert(s.txn_reply_len == 0);
        assert(reply.len > 0);
        assert(s.docs.unusedCapacitySlice().len >= reply.len);
        s.txn_reply_off = @intCast(s.docs.items.len);
        s.txn_reply_len = @intCast(reply.len);
        s.docs.appendSliceAssumeCapacity(reply);
        s.txn_state = .committed;
        assert(s.footprint() == s.charged);
    }

    /// Note that a statement ran, without knowing what it answered.
    ///
    /// Replay's own entry point, and it is the reason `write` cannot simply be
    /// reused: the write records carrying a statement key come *before* the
    /// session record that describes the same statements, so replay meets the
    /// same statement twice and the second time is the authoritative one. An
    /// entry that is already there wins, complete or not -- a key repeats once
    /// per write record and a multi-document update emits several.
    pub fn note_ran(self: *Table, s: *Session, stmt_id: i32) void {
        if (s.seek(stmt_id).found) return;
        if (s.statements.items.len >= s.statements.capacity) return;
        self.write(s, stmt_id, .{ .incomplete = true });
    }

    /// Replace a provisional entry with the outcome the session record carried.
    /// Called only by `restore`, and only for a statement `note_ran` left
    /// behind: the record is the truth and the key was a placeholder for it.
    pub fn supersede(self: *Table, s: *Session, stmt_id: i32, outcome: Outcome) void {
        const hit = s.seek(stmt_id);
        if (hit.found) {
            // Already complete: the first writer wins, as it always has.
            if (!s.statements.items[hit.at].incomplete) return;
            // A provisional entry holds a slot and no document bytes, so
            // removing it gives the slot straight back to the write below and
            // the room accounting does not move.
            _ = s.statements.orderedRemove(hit.at);
        }
        self.write(s, stmt_id, outcome);
    }

    /// The body of `record`, without the check-out assertion, so `restore` can
    /// use it during an open when nothing is checked out at all.
    fn write(self: *Table, s: *Session, stmt_id: i32, outcome: Outcome) void {
        const hit = s.seek(stmt_id);
        assert_msg(!hit.found, "a statement was recorded twice under one transaction number");
        assert_msg(
            s.statements.items.len < s.statements.capacity,
            "a statement was recorded past what reserve took room for",
        );
        assert_msg(
            s.docs.items.len + outcome.doc.len <= s.docs.capacity,
            "a statement's document was recorded past what reserve took room for",
        );
        const off: u32 = @intCast(s.docs.items.len);
        s.docs.appendSliceAssumeCapacity(outcome.doc);
        s.statements.insertAssumeCapacity(hit.at, .{
            .stmt_id = stmt_id,
            .n = outcome.n,
            .n_modified = outcome.n_modified,
            .doc_off = off,
            .doc_len = @intCast(outcome.doc.len),
            .incomplete = outcome.incomplete,
        });
        // Capacity cannot have moved -- both appends were assume-capacity -- so
        // the budget the table thinks this session holds is still the truth.
        assert(s.footprint() == s.charged);
        assert(self.used_bytes >= s.charged);
    }

    /// Reap sessions idle past the timeout. Returns how many went.
    ///
    /// This is the double-apply cliff, and it is mongod's too: a retry arriving
    /// after its session is reaped runs a second time, with no error to say so.
    pub fn sweep(self: *Table, io: std.Io, now_ms: i64) u32 {
        self.mutex.lock(io) catch return 0;
        defer self.mutex.unlock(io);
        var reaped: u32 = 0;
        // Backwards, because a swap-remove moves the last row into the hole:
        // walking forwards would step straight over it.
        var i = self.map.count();
        while (i > 0) {
            i -= 1;
            const s = self.map.values()[i];
            if (self.durable_retirement and (s.canonical_id or s.txn_state == .open)) continue;
            if (!self.expired(s, now_ms)) continue;
            self.destroy(s);
            self.map.swapRemoveAt(i);
            reaped += 1;
        }
        return reaped;
    }

    /// An infallible publication after durable history, or while loading a
    /// private catalog/image. A memory-only intent never calls this.
    pub fn mark_canonical(self: *Table, io: std.Io, id: Id) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const found = self.map.get(id);
        assert(found != null);
        const row = found.?;
        row.canonical_id = true;
        assert(row.canonical_id);
    }

    /// Caller owns the mutex. Admission only scans all rows when this ID needs
    /// a new epoch or a new ID needs capacity; ordinary cache hits stay O(1).
    pub fn needs_retirement(self: *const Table, id: Id, now_ms: i64) bool {
        if (self.map.get(id)) |row| {
            return row.txn_state != .open and self.expired(row, now_ms);
        }
        return self.map.count() >= self.capacity;
    }

    /// Snapshot eligible IDs without removing anything. The caller keeps the
    /// mutex through persistence/publication; no unjournaled reap can leak into
    /// a native checkpoint. Rows owned by commands/transactions stay pinned.
    pub fn retirement_candidates(self: *const Table, ids: []Id, now_ms: i64) []const Id {
        assert(ids.len >= self.capacity);
        var count: usize = 0;
        for (self.map.values()) |row| {
            if (row.txn_state == .open or !self.expired(row, now_ms)) continue;
            ids[count] = row.id;
            count += 1;
        }
        const eligible = ids[0..count];
        std.mem.sort(Id, eligible, {}, struct {
            fn less_than(_: void, first: Id, second: Id) bool {
                return std.mem.order(u8, &first, &second) == .lt;
            }
        }.less_than);
        assert(eligible.len <= self.map.count());
        return eligible;
    }

    /// Caller owns the table mutex through persistence and publication. A
    /// retirement cannot consume a row another command or transaction owns.
    pub fn validate_retirement(self: *const Table, ids: []const Id) !void {
        assert(ids.len <= default_capacity);
        for (ids) |id| {
            const row = self.map.get(id) orelse continue;
            if (row.busy or row.waiters != 0 or row.txn_state == .open) return error.SessionBusy;
        }
    }

    /// Publish an explicit durable retirement, never an inferred expiry. The
    /// caller holds the mutex and validated every ID before persisting it.
    pub fn retire_durable(self: *Table, ids: []const Id) void {
        assert(ids.len <= default_capacity);
        for (ids) |id| {
            const row = self.map.get(id) orelse continue;
            assert(!row.busy and row.waiters == 0 and row.txn_state != .open);
            self.destroy(row);
            assert(self.map.swapRemove(id));
        }
    }

    /// A durable lease refresh preserves the canonical history and its floor.
    /// Unknown IDs stay absent: a read-only intent must not invent history.
    /// Caller owns the table mutex.
    pub fn touch_durable(self: *Table, ids: []const Id, now_ms: i64) void {
        assert(ids.len <= default_capacity);
        for (ids) |id| {
            const row = self.map.get(id) orelse continue;
            row.last_use_ms = @max(row.last_use_ms, now_ms);
        }
    }

    /// Abort every transaction that has been open past `txn_lifetime_ms`, and
    /// report how many. mongod's periodic transaction cleanup.
    ///
    /// **Aborted, not reaped.** Removing the session would make a client that
    /// comes back look like one that never had a transaction; leaving the row
    /// in `.aborted` answers NoSuchTransaction (251) with the sentence that
    /// says "has been aborted", which is how a client tells the two apart --
    /// and is what mongod answers after the same timeout. The row itself is
    /// still reaped later by `sweep`, on the session timeout, as it would be
    /// if the transaction had been aborted by its client.
    ///
    /// A busy session is skipped: a command is running inside that transaction
    /// right now, and tearing its buffer out from under it is the failure
    /// `destroy` asserts against.
    pub fn abort_expired_transactions(self: *Table, io: std.Io, now_ms: i64) u32 {
        if (self.txn_lifetime_ms <= 0) return 0;
        self.mutex.lock(io) catch return 0;
        defer self.mutex.unlock(io);
        var aborted: u32 = 0;
        for (self.map.values()) |s| {
            if (s.txn_state != .open) continue;
            if (s.busy or s.waiters > 0) continue;
            if (now_ms -| s.txn_started_ms < self.txn_lifetime_ms) continue;
            s.txn_state = .aborted;
            // The buffered writes go with it -- this is the half that gives the
            // slab its windows back, since the snapshot stops being counted by
            // `oldest_snapshot` the moment the state is no longer `.open`.
            s.txn_clear();
            self.recharge(s);
            aborted += 1;
        }
        return aborted;
    }

    /// Abort open transactions -- every one, or only those of `only` -- the
    /// way `killAllSessions` and `endSessions` do in mongod. A session a
    /// command holds right now is left alone: its transaction ends with that
    /// command's own answer, and the next command finds it aborted anyway.
    pub fn abort_transactions(self: *Table, io: std.Io, only: ?[]const Id) u32 {
        self.mutex.lock(io) catch return 0;
        defer self.mutex.unlock(io);
        var aborted: u32 = 0;
        for (self.map.keys(), self.map.values()) |id, s| {
            if (s.txn_state != .open) continue;
            if (s.busy or s.waiters > 0) continue;
            if (only) |ids| {
                var named = false;
                for (ids) |want| named = named or std.mem.eql(u8, &want, &id);
                if (!named) continue;
            }
            s.txn_state = .aborted;
            s.txn_clear();
            self.recharge(s);
            aborted += 1;
        }
        return aborted;
    }

    /// Put a session back as an open found it: from the catalog section a
    /// checkpoint wrote, or from a log record replayed on top of that.
    ///
    /// Not `checkout`: nothing is claimed, no transaction number is refused,
    /// and no `busy` flag is set. An open is replaying history, and history
    /// does not get to be rejected -- a number *below* what is already restored
    /// is simply an older record, and the newer one already won.
    ///
    /// The whole record is handed over at once so a partially restored session
    /// cannot exist: `reserve` takes the room before anything is written into
    /// it, exactly as the live path does.
    pub fn restore(
        self: *Table,
        io: std.Io,
        id: Id,
        txn: i64,
        last_use_ms: i64,
        stmts: []const Session.Recorded,
    ) CheckoutError!void {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        const s = try self.entry(id, txn, last_use_ms);
        assert_msg(!s.busy, "a session was restored while a command held it");
        try self.restore_statements(s, txn, last_use_ms, stmts);
    }

    /// One journal outcome's history, validated and restored under the leaf
    /// mutex. Legacy records honor recorded per-ID expiry; retained epochs
    /// require explicit retirement. No wall-clock sweep removes other replies.
    pub fn restore_replicated(
        self: *Table,
        io: std.Io,
        id: Id,
        txn: i64,
        last_use_ms: i64,
        stmts: []const Session.Recorded,
        commit_reply: []const u8,
        epoch: HistoryEpoch,
    ) !void {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        if (epoch == .legacy and !self.map.contains(id)) {
            if (self.legacy_victim(last_use_ms)) |victim| self.remove(victim);
        }
        const s = if (epoch == .retained)
            self.map.get(id) orelse try self.entry(id, txn, last_use_ms)
        else
            try self.entry_policy(id, txn, last_use_ms, true);
        if (s.busy or s.waiters != 0 or s.txn_state == .open) return error.SessionBusy;
        if (txn < s.txn_number) return error.StaleReplicationHistory;
        if (txn == s.txn_number) try validate_repeated(s, stmts);
        try self.restore_statements(s, txn, last_use_ms, stmts);
        if (commit_reply.len != 0) try self.restore_commit(s, txn, last_use_ms, commit_reply);
        s.canonical_id = true;
    }

    /// Caller owns the table mutex and the row was found with entry().
    fn restore_statements(
        self: *Table,
        s: *Session,
        txn: i64,
        last_use_ms: i64,
        stmts: []const Session.Recorded,
    ) ReserveError!void {
        assert(!s.busy);
        if (txn < s.txn_number) return;
        if (txn > s.txn_number) {
            s.forget();
            s.txn_number = txn;
        }
        if (last_use_ms > s.last_use_ms) s.last_use_ms = last_use_ms;
        var doc_bytes: usize = 0;
        for (stmts) |st| doc_bytes += st.outcome.doc.len;
        try self.take_room(s, @intCast(stmts.len), doc_bytes);
        for (stmts) |st| {
            // A log record may repeat what the catalog section already held --
            // the checkpoint and the record it overlaps are both truthful. The
            // first writer wins, which is the same statement either way.
            //
            // With one exception, and it is what the statement keys are for: a
            // provisional entry left by `note_ran` says only that the statement
            // ran, so a record that says what it *answered* replaces it. The two
            // do not disagree, one of them simply knows more.
            self.supersede(s, st.stmt_id, st.outcome);
        }
    }

    /// Reserve a fresh restoring row once before streaming its statements.
    /// This keeps snapshot import linear rather than reallocating each reply.
    pub fn reserve_restore(
        self: *Table,
        io: std.Io,
        id: Id,
        txn: i64,
        last_use_ms: i64,
        count: u32,
        doc_bytes: usize,
    ) !void {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        if (self.map.contains(id)) return error.RestoreTargetNotEmpty;
        const row = try self.entry(id, txn, last_use_ms);
        assert(!row.busy);
        assert(row.count() == 0);
        try self.take_room(row, count, doc_bytes);
    }

    /// `note_ran` for replay, which has no session checked out and only the raw
    /// key off a write record. Takes the lock and the room itself, so
    /// `apply_record` stays a one-liner.
    ///
    /// A key below the session's known transaction number is dropped rather than
    /// noted, which is `restore`'s rule and for the same reason: history that a
    /// newer transaction already superseded is history, not a statement anybody
    /// can retry.
    pub fn note_ran_replay(self: *Table, io: std.Io, id: Id, txn: i64, stmt_id: i32) CheckoutError!void {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        const s = try self.entry(id, txn, 0);
        assert_msg(!s.busy, "a statement key was noted while a command held the session");
        if (txn < s.txn_number) return;
        if (txn > s.txn_number) {
            s.forget();
            s.txn_number = txn;
        }
        try self.take_room(s, 1, 0);
        self.note_ran(s, stmt_id);
    }

    /// Strict recovery of a complete transaction result. Allocation can fail
    /// while the Engine is private; a failed row must prevent opening it.
    pub fn restore_committed(
        self: *Table,
        io: std.Io,
        id: Id,
        txn: i64,
        last_use_ms: i64,
        reply: []const u8,
    ) !void {
        if (reply.len == 0) return error.InvalidCommitReply;
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        const s = try self.entry(id, txn, last_use_ms);
        assert_msg(!s.busy, "a committed reply was restored over a checked-out session");
        try self.restore_commit(s, txn, last_use_ms, reply);
    }

    /// Caller owns the table mutex and the row was found with entry().
    fn restore_commit(
        self: *Table,
        s: *Session,
        txn: i64,
        last_use_ms: i64,
        reply: []const u8,
    ) !void {
        assert(!s.busy);
        assert(reply.len != 0);
        if (txn < s.txn_number) return error.StaleReplicationHistory;
        if (txn > s.txn_number) {
            s.forget();
            s.txn_number = txn;
        }
        if (s.txn_reply_len != 0) {
            if (!std.mem.eql(u8, s.commit_reply(), reply)) return error.ConflictingCommitReply;
        } else {
            try self.take_room(s, 0, reply.len);
            s.txn_reply_off = @intCast(s.docs.items.len);
            s.txn_reply_len = @intCast(reply.len);
            s.docs.appendSliceAssumeCapacity(reply);
        }
        s.txn_state = .committed;
        s.last_use_ms = @max(s.last_use_ms, last_use_ms);
        assert(s.footprint() == s.charged);
    }

    pub const Prepared = struct {
        row: *Session,
        previous: ?*Session,
        /// A legacy row reaped at publication to make room; see `legacy_victim`.
        evict: ?*Session = null,
        published: bool = false,

        pub fn deinit(self: *Prepared, gpa: std.mem.Allocator) void {
            if (self.published) return;
            self.row.deinit(gpa);
            gpa.destroy(self.row);
        }
    };

    /// Caller owns this table's mutex until publish/discard; no live row is changed.
    pub fn prepare_restore(
        self: *Table,
        io: std.Io,
        id: Id,
        txn: i64,
        last_use_ms: i64,
        statements: []const Session.Recorded,
        commit_reply: []const u8,
        epoch: HistoryEpoch,
    ) !Prepared {
        const previous = self.map.get(id);
        const replaces_expired = epoch == .legacy and
            (if (previous) |row| self.expired(row, last_use_ms) else false);
        if (previous) |row| {
            if (row.busy or row.waiters != 0 or row.txn_state == .open) return error.SessionBusy;
            if (!replaces_expired) {
                if (txn < row.txn_number) return error.StaleReplicationHistory;
                if (txn == row.txn_number and row.txn_reply_len != 0) {
                    return error.CommittedHistoryReapplied;
                }
                if (txn == row.txn_number) try validate_repeated(row, statements);
            }
        }
        const evict = if (previous == null and epoch == .legacy)
            self.legacy_victim(last_use_ms)
        else
            null;
        if (previous == null and evict == null and self.map.count() >= self.capacity) {
            return error.TooManySessions;
        }
        try self.map.ensureUnusedCapacity(self.gpa, @intFromBool(previous == null));
        const budget = self.budget_bytes - self.used_bytes +
            (if (previous) |row| row.charged else @as(u64, 0)) +
            (if (evict) |row| row.charged else @as(u64, 0));
        var staging = Table.init(self.gpa, 1, budget);
        defer staging.deinit();
        staging.idle_timeout_ms = 0;
        if (previous) |row| if (!replaces_expired) try staging.copy_row(row);
        try staging.restore(io, id, txn, last_use_ms, statements);
        if (commit_reply.len != 0) {
            try staging.restore_committed(io, id, txn, last_use_ms, commit_reply);
        }
        const row = staging.map.get(id).?;
        row.canonical_id = true;
        if (previous) |old| {
            const count = row.statements.items.len -| old.statements.items.len;
            const bytes = row.docs.items.len -| old.docs.items.len;
            try self.take_room(old, @intCast(count), bytes);
        }
        staging.map.clearRetainingCapacity();
        staging.used_bytes = 0;
        return .{ .row = row, .previous = previous, .evict = evict };
    }

    fn copy_row(self: *Table, source: *const Session) !void {
        const row = try self.gpa.create(Session);
        errdefer self.gpa.destroy(row);
        row.* = source.*;
        row.statements = .empty;
        row.docs = .empty;
        row.txn_writes = .empty;
        row.txn_reads = .empty;
        errdefer row.deinit(self.gpa);
        try row.statements.ensureTotalCapacityPrecise(self.gpa, source.statements.items.len);
        try row.docs.ensureTotalCapacityPrecise(self.gpa, source.docs.items.len);
        row.statements.appendSliceAssumeCapacity(source.statements.items);
        row.docs.appendSliceAssumeCapacity(source.docs.items);
        row.charged = row.footprint();
        if (row.charged > self.budget_bytes) return error.TooManySessions;
        try self.map.put(self.gpa, row.id, row);
        self.used_bytes = row.charged;
    }

    /// Caller still owns the table mutex; map capacity and complete row are prepared.
    pub fn publish_prepared(self: *Table, prepared: *Prepared) void {
        assert(!prepared.published and self.map.get(prepared.row.id) == prepared.previous);
        if (prepared.previous) |old| {
            replace_prepared(old, prepared.row);
            return;
        }
        if (prepared.evict) |victim| self.remove(victim);
        self.map.putAssumeCapacity(prepared.row.id, prepared.row);
        self.used_bytes += prepared.row.charged;
        assert(self.used_bytes <= self.budget_bytes);
        prepared.published = true;
    }

    fn replace_prepared(old: *Session, replacement: *const Session) void {
        const statements = old.statements;
        const docs = old.docs;
        const writes = old.txn_writes;
        const reads = old.txn_reads;
        old.* = replacement.*;
        old.statements = statements;
        old.docs = docs;
        old.txn_writes = writes;
        old.txn_reads = reads;
        old.statements.clearRetainingCapacity();
        old.docs.clearRetainingCapacity();
        old.statements.appendSliceAssumeCapacity(replacement.statements.items);
        old.docs.appendSliceAssumeCapacity(replacement.docs.items);
        old.charged = old.footprint();
    }

    /// Every live session, for a checkpoint to write out. Caller holds the
    /// mutex -- the checkpoint holds it across the whole walk, so a writer
    /// cannot record into a session that has already been half serialized.
    pub fn rows(self: *const Table) []const *Session {
        return self.map.values();
    }

    /// The highest transaction number a session has been seen at, which the
    /// TransactionTooOld message has to quote. Only ever read on that error
    /// path, so a second acquisition of the mutex is the right trade for not
    /// threading an out-parameter through the success path -- the same trade
    /// `cursor.Store.ns_of` makes next door.
    pub fn floor(self: *Table, io: std.Io, id: Id) ?i64 {
        self.mutex.lock(io) catch return null;
        defer self.mutex.unlock(io);
        const s = self.map.get(id) orelse return null;
        return s.txn_number;
    }

    pub fn live(self: *Table, io: std.Io) u32 {
        self.mutex.lock(io) catch return 0;
        defer self.mutex.unlock(io);
        return @intCast(self.map.count());
    }

    /// Find or establish the row for `id`. Caller holds the mutex.
    fn entry(self: *Table, id: Id, txn: i64, now_ms: i64) CheckoutError!*Session {
        return self.entry_policy(id, txn, now_ms, !self.durable_retirement);
    }

    /// Version-one replay retains its historical per-ID expiry semantics even
    /// in a live member. New live epochs only end through durable retirement.
    fn entry_policy(
        self: *Table,
        id: Id,
        txn: i64,
        now_ms: i64,
        allow_expiry: bool,
    ) CheckoutError!*Session {
        if (self.map.get(id)) |s| {
            if (!allow_expiry or !self.expired(s, now_ms)) return s;
            // Expired but still here, because the sweep is periodic. Reaping it
            // on the way past is what keeps the cap from being reached by
            // sessions nobody is using.
            self.destroy(s);
            assert(self.map.swapRemove(id));
        }
        if (self.map.count() >= self.capacity) return error.TooManySessions;
        const s = try self.gpa.create(Session);
        errdefer self.gpa.destroy(s);
        s.* = .{ .id = id, .txn_number = txn, .last_use_ms = now_ms };
        try self.map.put(self.gpa, id, s);
        return s;
    }

    /// Room for a new ID of version-one history, which has no durable
    /// retirement: a v1 member reaped rows by their recorded use, and its own
    /// restart could only do the same. Only at capacity, the oldest row already
    /// idle as of the incoming entry's time; null when there is room or none.
    /// Every row is v1-origin then, because v1 entries never follow v2 ones.
    fn legacy_victim(self: *const Table, now_ms: i64) ?*Session {
        if (self.map.count() < self.capacity) return null;
        var oldest: ?*Session = null;
        for (self.map.values()) |s| {
            if (s.txn_state == .open or !self.expired(s, now_ms)) continue;
            if (oldest == null or s.last_use_ms < oldest.?.last_use_ms) oldest = s;
        }
        return oldest;
    }

    /// Caller holds the mutex.
    fn remove(self: *Table, s: *Session) void {
        const id = s.id;
        self.destroy(s);
        assert(self.map.swapRemove(id));
    }

    /// Caller holds the mutex.
    fn expired(self: *const Table, s: *const Session, now_ms: i64) bool {
        if (s.busy or s.waiters > 0 or self.idle_timeout_ms <= 0) return false;
        return now_ms -| s.last_use_ms >= self.idle_timeout_ms;
    }

    /// Free a session and return its charge. Does *not* remove it from the map;
    /// the two callers differ in how they can. Caller holds the mutex.
    fn destroy(self: *Table, s: *Session) void {
        assert_msg(!s.busy, "a session was reaped under the command holding it");
        assert_msg(s.waiters == 0, "a session was reaped under a command waiting for it");
        assert(self.used_bytes >= s.charged);
        self.used_bytes -= s.charged;
        s.deinit(self.gpa);
        self.gpa.destroy(s);
    }

    /// Re-price a session whose capacity moved outside `reserve`'s accounting.
    /// Caller holds the mutex.
    fn recharge(self: *Table, s: *Session) void {
        assert(self.used_bytes >= s.charged);
        self.used_bytes -= s.charged;
        s.charged = s.footprint();
        self.used_bytes += s.charged;
    }
};

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

fn validate_repeated(row: *const Session, statements: []const Session.Recorded) !void {
    var at: usize = 0;
    for (statements) |statement| {
        while (at < row.count() and row.at(at).stmt_id < statement.stmt_id) at += 1;
        if (at == row.count() or row.at(at).stmt_id != statement.stmt_id) continue;
        const previous = row.at(at).outcome;
        const next = statement.outcome;
        if (previous.incomplete or next.incomplete or previous.n != next.n or
            previous.n_modified != next.n_modified or !std.mem.eql(u8, previous.doc, next.doc))
        {
            return error.ConflictingStatementReply;
        }
    }
}

/// A Table with a threaded Io, so the mutex and the condition are real.
const TestTable = struct {
    threaded: std.Io.Threaded,
    table: Table,

    fn init(capacity: u32, budget_bytes: u64) TestTable {
        var self: TestTable = undefined;
        self.threaded = std.Io.Threaded.init(testing.allocator, .{});
        self.table = Table.init(testing.allocator, capacity, budget_bytes);
        return self;
    }

    fn io(self: *TestTable) std.Io {
        return self.threaded.io();
    }

    fn deinit(self: *TestTable) void {
        self.table.deinit();
        self.threaded.deinit();
    }

    /// The whole shape of one retryable statement, so a test can say what it
    /// means rather than how the table is driven.
    fn run(self: *TestTable, id: Id, txn: i64, stmt: i32, now_ms: i64) !?Outcome {
        const s = try self.table.checkout(self.io(), id, txn, now_ms);
        defer self.table.checkin(self.io(), s, now_ms);
        if (s.recorded(stmt)) |seen| return seen;
        try self.table.reserve(self.io(), s, 1, 0);
        self.table.record(s, stmt, .{ .n = 1 });
        return null;
    }
};

fn sid(n: u8) Id {
    var id: Id = @splat(0);
    id[0] = n;
    return id;
}

test "session live retirement disables local deletion and sorts eligible owners" {
    var tt = TestTable.init(8, default_budget_bytes);
    defer tt.deinit();
    tt.table.durable_retirement = true;
    tt.table.idle_timeout_ms = 10;
    for ([_]u8{ 5, 3, 1, 4, 2 }) |id| {
        _ = try tt.run(sid(id), 7, 0, 0);
        tt.table.mark_canonical(tt.io(), sid(id));
    }
    _ = try tt.run(sid(6), 7, 0, 0); // A local-only intent may still expire.
    const busy = try tt.table.checkout(tt.io(), sid(3), 7, 0);
    defer tt.table.checkin(tt.io(), busy, 20);
    const open = tt.table.map.get(sid(4)).?;
    open.txn_state = .open;
    const waiting = tt.table.map.get(sid(5)).?;
    waiting.waiters = 1;
    defer waiting.waiters = 0;
    try testing.expectEqual(@as(u32, 1), tt.table.sweep(tt.io(), 20));
    try testing.expectEqual(@as(u32, 5), tt.table.live(tt.io()));
    try testing.expectError(error.TransactionTooOld, tt.table.checkout(tt.io(), sid(1), 0, 20));
    tt.table.mutex.lockUncancelable(tt.io());
    defer tt.table.mutex.unlock(tt.io());
    var ids: [8]Id = undefined;
    const candidates = tt.table.retirement_candidates(&ids, 20);
    try testing.expectEqualSlices(Id, &.{ sid(1), sid(2) }, candidates);
    try testing.expect(tt.table.needs_retirement(sid(1), 20));
    try testing.expect(!tt.table.needs_retirement(sid(3), 20));
    try testing.expect(!tt.table.needs_retirement(sid(4), 20));
    try testing.expect(!tt.table.needs_retirement(sid(9), 20));
    try tt.table.validate_retirement(candidates);
    tt.table.retire_durable(candidates);
    try testing.expectEqual(@as(usize, 3), tt.table.map.count());
}

test "session live legacy replay keeps recorded expiry independently of local reaping" {
    var tt = TestTable.init(2, default_budget_bytes);
    defer tt.deinit();
    tt.table.durable_retirement = true;
    tt.table.idle_timeout_ms = 10;
    const statements: []const Session.Recorded = &.{.{ .stmt_id = 0, .outcome = .{ .n = 1 } }};
    try tt.table.restore_replicated(tt.io(), sid(1), 7, 0, statements, "", .legacy);
    try tt.table.restore_replicated(tt.io(), sid(1), 0, 10, statements, "", .legacy);
    try testing.expectEqual(@as(?i64, 0), tt.table.floor(tt.io(), sid(1)));
    try testing.expectError(error.StaleReplicationHistory, tt.table.restore_replicated(
        tt.io(),
        sid(1),
        -1,
        20,
        statements,
        "",
        .retained,
    ));
    try testing.expectEqual(@as(?i64, 0), tt.table.floor(tt.io(), sid(1)));
}

test "the same key twice is recorded once and replayed" {
    var tt = TestTable.init(default_capacity, default_budget_bytes);
    defer tt.deinit();

    try testing.expectEqual(@as(?Outcome, null), try tt.run(sid(1), 1, 0, 0));
    const replay = (try tt.run(sid(1), 1, 0, 0)).?;
    try testing.expectEqual(@as(u32, 1), replay.n);
    // A different statement under the same number is a different key.
    try testing.expectEqual(@as(?Outcome, null), try tt.run(sid(1), 1, 1, 0));
    // ...and so is the same statement under a different session.
    try testing.expectEqual(@as(?Outcome, null), try tt.run(sid(2), 1, 0, 0));
}

test "a higher transaction number forgets the one before it" {
    var tt = TestTable.init(default_capacity, default_budget_bytes);
    defer tt.deinit();

    try testing.expectEqual(@as(?Outcome, null), try tt.run(sid(1), 1, 0, 0));
    // Statement 0 exists again at number 2: the record is per transaction
    // number, so it must not replay across one.
    try testing.expectEqual(@as(?Outcome, null), try tt.run(sid(1), 2, 0, 0));
    try testing.expect((try tt.run(sid(1), 2, 0, 0)) != null);
}

test "a transaction number below the highest seen is refused, used or not" {
    var tt = TestTable.init(default_capacity, default_budget_bytes);
    defer tt.deinit();

    _ = try tt.run(sid(1), 5, 0, 0);
    _ = try tt.run(sid(1), 6, 0, 0);
    // 4 was never used and is still too old -- measured on mongod, and the
    // reason the table keeps a floor rather than a set of numbers.
    try testing.expectError(error.TransactionTooOld, tt.run(sid(1), 4, 0, 0));
    try testing.expectError(error.TransactionTooOld, tt.run(sid(1), 5, 0, 0));
    // The floor is per session; another session is untouched by it.
    try testing.expectEqual(@as(?Outcome, null), try tt.run(sid(2), 1, 0, 0));
}

test "a statement's document comes back whole" {
    var tt = TestTable.init(default_capacity, default_budget_bytes);
    defer tt.deinit();
    const image = "\x10\x00\x00\x00\x10v\x00\x07\x00\x00\x00\x00";

    {
        const s = try tt.table.checkout(tt.io(), sid(1), 1, 0);
        defer tt.table.checkin(tt.io(), s, 0);
        try tt.table.reserve(tt.io(), s, 2, image.len);
        tt.table.record(s, 0, .{ .n = 1, .n_modified = 1, .doc = image });
        tt.table.record(s, 1, .{ .n = 3 });
    }
    const s = try tt.table.checkout(tt.io(), sid(1), 1, 0);
    defer tt.table.checkin(tt.io(), s, 0);
    const first = s.recorded(0).?;
    try testing.expectEqual(@as(u32, 1), first.n_modified);
    try testing.expectEqualStrings(image, first.doc);
    // The statement with no document must not borrow its neighbour's bytes,
    // which is the failure an offset-and-length pair invites.
    try testing.expectEqual(@as(usize, 0), s.recorded(1).?.doc.len);
    try testing.expectEqual(@as(u32, 3), s.recorded(1).?.n);
}

test "statements named out of order stay searchable" {
    // A client may supply its own `stmtIds`, and mongod honours them as the key.
    // Nothing makes them arrive sorted, and the binary search needs them to be.
    var tt = TestTable.init(default_capacity, default_budget_bytes);
    defer tt.deinit();

    const s = try tt.table.checkout(tt.io(), sid(1), 1, 0);
    defer tt.table.checkin(tt.io(), s, 0);
    try tt.table.reserve(tt.io(), s, 5, 0);
    for ([_]i32{ 20, 3, 11, 1, 7 }, 0..) |stmt, i| {
        tt.table.record(s, stmt, .{ .n = @intCast(i) });
    }
    for ([_]i32{ 20, 3, 11, 1, 7 }, 0..) |stmt, i| {
        try testing.expectEqual(@as(u32, @intCast(i)), s.recorded(stmt).?.n);
    }
    try testing.expectEqual(@as(?Outcome, null), s.recorded(0));
    try testing.expectEqual(@as(?Outcome, null), s.recorded(21));
    for (s.statements.items[1..], 0..) |st, i| {
        try testing.expect(st.stmt_id > s.statements.items[i].stmt_id);
    }
}

test "a full table refuses the newcomer and keeps replaying the sessions it has" {
    // The measured behaviour, and the opposite of the cursor registry's. An
    // evicted session is a write applied twice with nothing to report it, so a
    // refusal the client can see is the only safe answer.
    var tt = TestTable.init(2, default_budget_bytes);
    defer tt.deinit();

    _ = try tt.run(sid(1), 1, 0, 0);
    _ = try tt.run(sid(2), 1, 0, 0);
    try testing.expectError(error.TooManySessions, tt.run(sid(3), 1, 0, 0));
    // Mutation guard: were this an eviction, session 1's statement would have
    // gone with it and this would record afresh rather than replay.
    try testing.expect((try tt.run(sid(1), 1, 0, 0)) != null);
    try testing.expect((try tt.run(sid(2), 1, 0, 0)) != null);
}

test "the budget refuses before the write, and refusing costs nothing" {
    var tt = TestTable.init(default_capacity, 4096);
    defer tt.deinit();

    const s = try tt.table.checkout(tt.io(), sid(1), 1, 0);
    defer tt.table.checkin(tt.io(), s, 0);
    try tt.table.reserve(tt.io(), s, 1, 0);
    tt.table.record(s, 0, .{ .n = 1 });

    const charged = tt.table.used_bytes;
    try testing.expectError(error.TooManySessions, tt.table.reserve(tt.io(), s, 1, 1 << 20));
    // The refusal must not leave the table paying for room it gave back, or the
    // next caller is refused for a reason that no longer exists.
    try testing.expectEqual(charged, tt.table.used_bytes);
    try testing.expectEqual(tt.table.used_bytes, s.charged);
    // And what was already recorded is still there.
    try testing.expectEqual(@as(u32, 1), s.recorded(0).?.n);
    try testing.expect(tt.table.used_bytes <= tt.table.budget_bytes);
}

test "a reaped session forgets, and the sweep spares one in use" {
    var tt = TestTable.init(default_capacity, default_budget_bytes);
    tt.table.idle_timeout_ms = 1000;
    defer tt.deinit();

    _ = try tt.run(sid(1), 5, 0, 0);
    try testing.expectError(error.TransactionTooOld, tt.run(sid(1), 1, 0, 0));
    try testing.expectEqual(@as(u32, 0), tt.table.sweep(tt.io(), 999));
    try testing.expectEqual(@as(u32, 1), tt.table.sweep(tt.io(), 1000));
    try testing.expectEqual(@as(u32, 0), tt.table.live(tt.io()));

    // The cliff, written down as a test rather than left to be discovered: the
    // retry runs a second time, and the floor that refused number 1 a moment
    // ago is gone with it. mongod does both -- see the module comment.
    try testing.expectEqual(@as(?Outcome, null), try tt.run(sid(1), 1, 0, 1000));

    // Checked out, so the sweep must leave it alone however idle it looks.
    const s = try tt.table.checkout(tt.io(), sid(2), 1, 1000);
    try testing.expectEqual(@as(u32, 1), tt.table.sweep(tt.io(), 900_000));
    try testing.expectEqual(@as(u32, 1), tt.table.live(tt.io()));
    tt.table.checkin(tt.io(), s, 900_000);
}

test "an abandoned transaction is aborted, and stops pinning a snapshot" {
    // The failure this prevents is not a wrong answer, it is a growing file: an
    // open transaction pins a slab snapshot, so a client that opens one and
    // goes away costs disk until something ends it. `oldest_snapshot` is what
    // reclamation asks, so that is what this asserts on.
    var tt = TestTable.init(default_capacity, default_budget_bytes);
    tt.table.txn_lifetime_ms = 1000;
    defer tt.deinit();

    {
        const s = try tt.table.checkout(tt.io(), sid(1), 1, 0);
        defer tt.table.checkin(tt.io(), s, 0);
        s.txn_state = .open;
        s.txn_started_ms = 0;
        s.txn_snapshot = 42;
    }
    try testing.expectEqual(@as(?u64, 42), tt.table.oldest_snapshot(tt.io()));

    // Inside its lifetime: left alone.
    try testing.expectEqual(@as(u32, 0), tt.table.abort_expired_transactions(tt.io(), 999));
    try testing.expectEqual(@as(?u64, 42), tt.table.oldest_snapshot(tt.io()));

    // Past it: aborted, and the snapshot stops being counted.
    try testing.expectEqual(@as(u32, 1), tt.table.abort_expired_transactions(tt.io(), 1000));
    try testing.expectEqual(@as(?u64, null), tt.table.oldest_snapshot(tt.io()));

    // Aborted rather than reaped, so a client that comes back is told the
    // transaction was aborted instead of being told it never existed.
    {
        const s = try tt.table.checkout(tt.io(), sid(1), 1, 1000);
        defer tt.table.checkin(tt.io(), s, 1000);
        try testing.expectEqual(TxnState.aborted, s.txn_state);
    }

    // And a transaction under a running command is spared however old it looks:
    // tearing the buffer out from under it is what `destroy` asserts against.
    const busy = try tt.table.checkout(tt.io(), sid(2), 1, 1000);
    busy.txn_state = .open;
    busy.txn_started_ms = 1000;
    try testing.expectEqual(@as(u32, 0), tt.table.abort_expired_transactions(tt.io(), 900_000));
    try testing.expectEqual(TxnState.open, busy.txn_state);
    tt.table.checkin(tt.io(), busy, 900_000);
}

test "reaping a session gives its budget back" {
    var tt = TestTable.init(default_capacity, default_budget_bytes);
    tt.table.idle_timeout_ms = 1000;
    defer tt.deinit();

    {
        const s = try tt.table.checkout(tt.io(), sid(1), 1, 0);
        defer tt.table.checkin(tt.io(), s, 0);
        try tt.table.reserve(tt.io(), s, 64, 4096);
    }
    try testing.expect(tt.table.used_bytes > 0);
    try testing.expectEqual(@as(u32, 1), tt.table.sweep(tt.io(), 10_000));
    // A leak here is invisible until the table refuses a write months later,
    // which is why it is asserted rather than watched.
    try testing.expectEqual(@as(u64, 0), tt.table.used_bytes);
}

test "a second command on a busy session waits for the first" {
    // Measured: mongod blocks the loser and then replays it, rather than
    // answering an error. Without the wait, both commands see an unrecorded
    // statement and the write lands twice.
    var tt = TestTable.init(default_capacity, default_budget_bytes);
    defer tt.deinit();

    const Racer = struct {
        tt: *TestTable,
        replayed: bool = false,

        fn go(self: *@This()) void {
            const outcome = self.tt.run(sid(1), 1, 0, 0) catch return;
            self.replayed = outcome != null;
        }
    };

    const holder = try tt.table.checkout(tt.io(), sid(1), 1, 0);
    try tt.table.reserve(tt.io(), holder, 1, 0);

    var racer = Racer{ .tt = &tt };
    const thread = try std.Thread.spawn(.{}, Racer.go, .{&racer});
    // Park on `waiters` rather than on a sleep, so the test provably exercises
    // the wait instead of racing the fast path on a slow machine.
    while (true) {
        try tt.table.mutex.lock(tt.io());
        const parked = holder.waiters > 0;
        tt.table.mutex.unlock(tt.io());
        if (parked) break;
        std.atomic.spinLoopHint();
    }

    tt.table.record(holder, 0, .{ .n = 1 });
    tt.table.checkin(tt.io(), holder, 0);
    thread.join();
    try testing.expect(racer.replayed);
}

test "leader commit reply needs reserved budget and survives transaction buffer clear" {
    var tt = TestTable.init(1, 16);
    defer tt.deinit();
    const row = try tt.table.checkout(tt.io(), sid(1), 4, 0);
    defer tt.table.checkin(tt.io(), row, 0);
    row.txn_state = .open;
    var reply = [_]u8{ 17, 0, 0, 0, 1, 'o', 'k', 0, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f, 0 };
    try testing.expectError(error.TooManySessions, tt.table.reserve(tt.io(), row, 0, reply.len));
    try testing.expectEqual(TxnState.open, row.txn_state);
    try testing.expectEqual(@as(u64, 0), tt.table.used_bytes);
    tt.table.budget_bytes = reply.len;
    try tt.table.reserve(tt.io(), row, 0, reply.len);
    const charge = tt.table.used_bytes;
    tt.table.record_commit(tt.io(), row, &reply);
    reply[0] = 0;
    tt.table.txn_clear(tt.io(), row);
    try testing.expectEqual(TxnState.committed, row.txn_state);
    try testing.expectEqual(@as(u8, 17), row.commit_reply()[0]);
    try testing.expectEqual(@as(usize, 17), row.commit_reply().len);
    try testing.expectEqual(charge, tt.table.used_bytes);
    try testing.expectEqual(row.footprint(), row.charged);
}

test "replicated history validates the recorded epoch under the session mutex" {
    var tt = TestTable.init(2, default_budget_bytes);
    defer tt.deinit();
    const first = &[_]Session.Recorded{.{ .stmt_id = 0, .outcome = .{ .n = 1 } }};
    const next = &[_]Session.Recorded{.{ .stmt_id = 0, .outcome = .{ .n = 2 } }};
    try tt.table.restore_replicated(tt.io(), sid(1), 99, 1, first, "", .legacy);
    const timeout = tt.table.idle_timeout_ms;
    try testing.expectError(error.StaleReplicationHistory, tt.table.restore_replicated(
        tt.io(),
        sid(1),
        0,
        timeout,
        next,
        "",
        .legacy,
    ));
    try testing.expectError(error.ConflictingStatementReply, tt.table.restore_replicated(
        tt.io(),
        sid(1),
        99,
        timeout,
        next,
        "",
        .legacy,
    ));
    try tt.table.restore_replicated(tt.io(), sid(1), 0, timeout + 1, next, "", .legacy);
    const row = try tt.table.checkout(tt.io(), sid(1), 0, timeout + 2);
    defer tt.table.checkin(tt.io(), row, timeout + 2);
    try testing.expectError(error.SessionBusy, tt.table.restore_replicated(
        tt.io(),
        sid(1),
        0,
        timeout + 2,
        first,
        "",
        .legacy,
    ));
    try testing.expectEqual(@as(i64, 0), row.txn_number);
    try testing.expectEqual(@as(u32, 2), row.at(0).outcome.n);
}

test "prepared replicated expiry keeps the prior reply until publication" {
    var tt = TestTable.init(1, default_budget_bytes);
    defer tt.deinit();
    const first = &[_]Session.Recorded{.{ .stmt_id = 0, .outcome = .{ .n = 1 } }};
    const next = &[_]Session.Recorded{.{ .stmt_id = 0, .outcome = .{ .n = 2 } }};
    try tt.table.restore_replicated(tt.io(), sid(1), 99, 1, first, "", .legacy);
    try tt.table.mutex.lock(tt.io());
    defer tt.table.mutex.unlock(tt.io());
    const old = tt.table.map.get(sid(1)).?;
    const time_ms = tt.table.idle_timeout_ms + 1;
    // Discarding a prepared replacement must leave the old epoch readable.
    {
        var prepared = try tt.table.prepare_restore(tt.io(), sid(1), 0, time_ms, next, "", .legacy);
        defer prepared.deinit(testing.allocator);
        try testing.expectEqual(@as(i64, 0), prepared.row.txn_number);
        try testing.expectEqual(@as(i64, 99), old.txn_number);
        try testing.expectEqual(@as(u32, 1), old.at(0).outcome.n);
    }
    try testing.expectEqual(@as(i64, 99), old.txn_number);
    var prepared = try tt.table.prepare_restore(tt.io(), sid(1), 0, time_ms, next, "", .legacy);
    defer prepared.deinit(testing.allocator);
    tt.table.publish_prepared(&prepared);
    try testing.expectEqual(old, tt.table.map.get(sid(1)).?);
    try testing.expectEqual(@as(i64, 0), old.txn_number);
    try testing.expectEqual(@as(u32, 2), old.at(0).outcome.n);
    try testing.expectEqual(old.footprint(), tt.table.used_bytes);
}

test "session metadata epochs retain statements until explicit retirement" {
    var tt = TestTable.init(1, default_budget_bytes);
    defer tt.deinit();
    const first = &[_]Session.Recorded{.{ .stmt_id = 0, .outcome = .{ .n = 1 } }};
    const next = &[_]Session.Recorded{.{ .stmt_id = 1, .outcome = .{ .n = 2 } }};
    const later_ms = tt.table.idle_timeout_ms + 2;
    try tt.table.restore_replicated(tt.io(), sid(1), 7, 1, first, "", .retained);
    try tt.table.restore_replicated(tt.io(), sid(1), 7, later_ms, next, "", .retained);
    try testing.expectEqual(@as(usize, 2), tt.table.map.get(sid(1)).?.count());
    try testing.expectError(error.StaleReplicationHistory, tt.table.restore_replicated(
        tt.io(),
        sid(1),
        0,
        later_ms * 2,
        first,
        "",
        .retained,
    ));
    {
        try tt.table.mutex.lock(tt.io());
        defer tt.table.mutex.unlock(tt.io());
        try tt.table.validate_retirement(&.{sid(1)});
        tt.table.retire_durable(&.{sid(1)});
    }
    try tt.table.restore_replicated(tt.io(), sid(1), 0, later_ms * 2, first, "", .retained);
    const row = tt.table.map.get(sid(1)).?;
    try testing.expectEqual(@as(i64, 0), row.txn_number);
    try testing.expectEqual(@as(usize, 1), row.count());
}

test "session metadata epochs retain prepared replies across idle intervals" {
    var tt = TestTable.init(1, default_budget_bytes);
    defer tt.deinit();
    const first = &[_]Session.Recorded{.{ .stmt_id = 0, .outcome = .{ .n = 1 } }};
    const next = &[_]Session.Recorded{.{ .stmt_id = 1, .outcome = .{ .n = 2 } }};
    try tt.table.restore_replicated(tt.io(), sid(1), 7, 1, first, "", .retained);
    try tt.table.mutex.lock(tt.io());
    defer tt.table.mutex.unlock(tt.io());
    const later_ms = tt.table.idle_timeout_ms + 2;
    var prepared = try tt.table.prepare_restore(tt.io(), sid(1), 7, later_ms, next, "", .retained);
    defer prepared.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 1), tt.table.map.get(sid(1)).?.count());
    try testing.expectEqual(@as(usize, 2), prepared.row.count());
    tt.table.publish_prepared(&prepared);
    const row = tt.table.map.get(sid(1)).?;
    try testing.expectEqual(@as(usize, 2), row.count());
    try testing.expectEqual(@as(u32, 1), row.at(0).outcome.n);
    try testing.expectEqual(@as(u32, 2), row.at(1).outcome.n);
}

test "a transaction write with an _id past 64 KiB reads back whole" {
    // The frame lengths were u16. A 70,000-byte `_id` was truncated in the head
    // while all of it was appended, so the walk read its next frame out of the
    // middle of the `_id` -- and commit applied whatever that said.
    const gpa = testing.allocator;
    var s: Session = .{ .id = sid(1), .txn_number = 1, .last_use_ms = 0 };
    defer s.deinit(gpa);
    s.busy = true;
    s.txn_state = .open;
    const long_id = try gpa.alloc(u8, 70_000);
    defer gpa.free(long_id);
    @memset(long_id, 'x');
    try s.txn_buffer(gpa, .insert, "app", "c", long_id, "doc-one");
    try s.txn_buffer(gpa, .insert, "app", "c", "short", "doc-two");
    try s.txn_read(gpa, "app", "c", long_id, 7);
    try s.txn_read(gpa, "app", "c", "short", 8);

    var writes = s.txn_iter();
    const first = writes.next().?;
    try testing.expectEqual(long_id.len, first.id.len);
    try testing.expectEqualStrings("doc-one", first.doc);
    try testing.expectEqualStrings("short", writes.next().?.id);
    try testing.expect(writes.next() == null);
    var reads = s.read_iter();
    try testing.expectEqual(@as(u64, 7), reads.next().?.hash);
    try testing.expectEqual(@as(u64, 8), reads.next().?.hash);
    try testing.expect(reads.next() == null);
}

test "legacy history at capacity reaps the oldest idle row, at publication only" {
    var tt = TestTable.init(2, default_budget_bytes);
    defer tt.deinit();
    const idle = tt.table.idle_timeout_ms;
    const one = &[_]Session.Recorded{.{ .stmt_id = 0, .outcome = .{ .n = 1 } }};
    try tt.table.restore_replicated(tt.io(), sid(1), 0, 0, one, "", .legacy);
    try tt.table.restore_replicated(tt.io(), sid(2), 0, 5, one, "", .legacy);
    try tt.table.mutex.lock(tt.io());
    defer tt.table.mutex.unlock(tt.io());
    {
        // sid(1) is idle as of the new entry; a discarded preparation keeps it.
        var prepared = try tt.table.prepare_restore(tt.io(), sid(3), 0, idle, one, "", .legacy);
        defer prepared.deinit(testing.allocator);
        try testing.expectEqual(tt.table.map.get(sid(1)).?, prepared.evict.?);
    }
    try testing.expect(tt.table.map.contains(sid(1)));
    var prepared = try tt.table.prepare_restore(tt.io(), sid(3), 0, idle, one, "", .legacy);
    defer prepared.deinit(testing.allocator);
    tt.table.publish_prepared(&prepared);
    try testing.expect(!tt.table.map.contains(sid(1)));
    try testing.expect(tt.table.map.contains(sid(2)) and tt.table.map.contains(sid(3)));
    // Nothing idle as of this entry: still refused, never an unexpired reply.
    try testing.expectError(
        error.TooManySessions,
        tt.table.prepare_restore(tt.io(), sid(4), 0, idle + 1, one, "", .legacy),
    );
    // Retained epochs are never reaped by recorded time.
    try testing.expectError(
        error.TooManySessions,
        tt.table.prepare_restore(tt.io(), sid(4), 0, idle * 9, one, "", .retained),
    );
}
