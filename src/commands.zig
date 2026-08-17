//! MongoDB command dispatch. Each command fills `reply` with its result;
//! unknown commands and failures produce error replies with real codes.

const std = @import("std");
const builtin = @import("builtin");
const bson = @import("bson.zig");
const wire = @import("wire.zig");
const db = @import("db.zig");
const Collection = db.Collection;
const query = @import("query.zig");
const update = @import("update.zig");
const index = @import("index.zig");
const cursor = @import("cursor.zig");
const feed_mod = @import("feed.zig");
const auth_mod = @import("auth.zig");
const scram_mod = @import("scram.zig");
const session = @import("session.zig");
const clock = @import("clock.zig");
// Always active, including in the default ReleaseFast build -- see assert.zig.
const assert = @import("assert.zig").assert;
const assert_msg = @import("assert.zig").assert_msg;

pub const Context = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    oid_gen: *bson.ObjectIdGen,
    connection_id: u32,
    client_desc: []const u8,
    engine: *db.Engine,
    server_start: std.Io.Timestamp,
    /// The point in time a read is being served as of, and the namespace it is
    /// reading. Set by a command carrying `readConcern: {level: "snapshot"}`
    /// and by a `getMore` on a cursor that was opened with one, so a cursor's
    /// batches all come from the same instant -- which is the only place a
    /// single-command read could have differed anyway, since one command scans
    /// under the collection lock.
    /// Whether this deployment requires authentication, and whether this
    /// connection has provided it. Per connection, because that is what
    /// authentication is scoped to.
    auth_required: bool = false,
    authenticated: bool = false,
    /// What this connection agreed to compress with in the handshake, if
    /// anything. Per connection, because that is what the negotiation is scoped
    /// to.
    compressor: ?wire.Compressor = null,
    /// The in-flight SCRAM exchange, if one has started.
    conversation: auth_mod.Conversation = .{},
    read_snapshot: ?struct {
        seq: u64,
        /// The cluster time the snapshot was taken at, which is what the reply
        /// reports as `atClusterTime`. Two counters, deliberately: the write
        /// sequence is what the version index is keyed by, and the cluster time
        /// is what a client can compare with the `operationTime` it was given.
        at: u64,
        db: []const u8,
        coll: []const u8,
    } = null,
    /// What an aggregation's last stage asked to be written, and where.
    ///
    /// `$out` and `$merge` write to a collection the pipeline is not reading,
    /// and three things in this file stand against doing that inside the
    /// handler: `aggregate` is a `.read` command, dispatch takes locks from a
    /// static table before the handler runs, and `Collection.lock` allows only
    /// one collection lock at a time. So the handler computes the documents
    /// under the locks it has and leaves them here; the epilogue applies them
    /// once every lock is released, next to the commit and the checkpoint that
    /// already live there.
    ///
    /// Cleared at the top of every dispatch, so a request can never inherit the
    /// one before it.
    pending_write: ?PendingWrite = null,
    /// The session this command's `txnNumber` claimed, when it carried one.
    ///
    /// On the context rather than passed down because its lifetime is the whole
    /// of dispatch and not the handler's: the checkout happens before any lock
    /// is taken, and the check-in only after the commit. Handing the session
    /// back earlier would let a concurrent retry replay a result whose write had
    /// not been synced yet, and answer `ok` for a document that a crash one
    /// moment later would not have.
    ///
    /// Cleared at the top of every dispatch, like `pending_write`.
    retry: ?Retry = null,
    /// The session a command carrying `autocommit` claimed, and the transaction
    /// number it named.
    ///
    /// A slot of its own rather than `retry`'s: a retryable write records what
    /// each statement answered so a duplicate can replay it, and an operation
    /// inside a transaction records nothing -- the transaction is the unit that
    /// succeeds or fails, not the statement. Sharing the slot would have every
    /// transaction op growing the session's statement list for a replay that
    /// can never happen.
    txn: ?TxnClaim = null,
    /// A write concern this deployment cannot honour, to be reported *beside*
    /// the write rather than instead of it.
    ///
    /// Measured, and the reason this is deferred state rather than an early
    /// refusal: mongod performs the write and answers `ok: 1` with a
    /// `writeConcernError` next to it. Refusing up front, which this server did
    /// until now, is a different promise -- it tells the client nothing was
    /// written, and on a replica set that is false.
    ///
    /// Cleared at the top of every dispatch, like `pending_write` and `retry`.
    /// The `$expr` clauses of the filter this command is running, compiled once
    /// and applied to every candidate document.
    ///
    /// On the context for the reason `pending_write` is: the filter is validated
    /// in one place (`refuse_filter`, which every command that takes one calls)
    /// and applied in six, and a command that had to remember to carry them
    /// between the two would eventually not. Cleared at the top of dispatch.
    ///
    /// A `$expr` is *removed* from the filter it was compiled out of rather than
    /// left for the matcher to ignore. Ignoring is one line cheaper and it is the
    /// shape that answers "matched everything" when a later reader forgets --
    /// which is the class of wrong answer amendment A6 is about.
    exprs: []const Expr = &.{},
    /// Where an expression operator writes the sentence it refused with, for
    /// `report_eval_error` to render after the error has travelled out of the
    /// evaluator. On the context because the two are often in different
    /// functions -- the evaluator is called from seven places and reported from
    /// five, and threading a local through the ones that only propagate would
    /// put a parameter on the paths that never look at it.
    expr_diag: ExprDiag = .{},
    write_concern_error: ?WriteConcernError = null,
    /// The replica set this server calls itself a member of, or null to keep
    /// calling itself a standalone.
    ///
    /// Null by default so a Context built without one -- every unit test, and
    /// any embedded caller -- advertises exactly what it did before. The server
    /// sets it from `--repl-set`.
    repl_set: ?[]const u8 = null,
    /// The address this server tells clients to reach it at: `hosts`, `me` and
    /// `primary` are all this one string. It must be the address the client
    /// actually connected to, or a driver rediscovers the server under a second
    /// name and monitors it twice.
    me: []const u8 = "127.0.0.1:27017",
};

/// A write an aggregation pipeline asked the epilogue to perform.
/// A claimed session and the transaction number the command named.
pub const TxnClaim = struct {
    session: *session.Session,
    number: i64,
};

pub const PendingWrite = struct {
    db: []const u8,
    coll: []const u8,
    /// Documents in the reply's arena, which outlives the epilogue.
    docs: []const *const bson.Document,
    mode: enum {
        /// `$out`: the target holds the pipeline's output and nothing else.
        replace,
        /// `$merge`: each document replaces the one with its `_id`, or is
        /// inserted. The default `whenMatched`/`whenNotMatched` pair, which is
        /// the only one this server implements.
        merge,
    },
};

/// A write concern that parsed but cannot be met here.
pub const WriteConcernError = struct {
    code: i32,
    name: []const u8,
    msg: []const u8,
};

/// One command's claim on a session, and the statement ids it answers for.
///
/// The whole of the retryable-write protocol a handler has to know about is the
/// three calls below: `reserve` once before the batch runs, `replay` at the top
/// of each statement, `record` at the bottom. Everything else -- the check-out,
/// the transaction-number floor, the reap, the two bounds -- is `session.zig`'s
/// and dispatch's.
pub const Retry = struct {
    table: *session.Table,
    session: *session.Session,
    /// Statement ids for this command's statements, in order. The client's
    /// `stmtIds` when it supplied one, else `0..n`.
    ids: []const i32,
    /// Statements answered from the record rather than executed. Reported as
    /// `retriedStmtIds`, which is the only part of this feature a client can
    /// observe without losing an acknowledgement first -- so omitting it would
    /// make the whole row unmeasurable from outside.
    replayed: std.ArrayListUnmanaged(i32) = .empty,
    arena: std.mem.Allocator,
    /// One statement, named by `stmtId` rather than `stmtIds` and reported as
    /// `retriedStmtId`. Only `findAndModify`.
    singular: bool = false,
    /// What *this command* recorded, kept a second time so dispatch can append
    /// it to the log. Not read back out of the table: the table holds the whole
    /// session, and the log record wants only what this command added to it.
    fresh: std.ArrayListUnmanaged(session.Session.Recorded) = .empty,

    fn id_of(self: *const Retry, i: usize) i32 {
        return if (i < self.ids.len) self.ids[i] else @intCast(i);
    }

    /// Settle the statement ids for a batch of `count` and take room to record
    /// all of them, both before any statement runs. Answers whether an error
    /// reply was written, in which case the handler is done.
    ///
    /// The room is taken up front on purpose: see `session.Table.reserve`. A
    /// statement that executes and then cannot be remembered is exactly the
    /// double-apply this feature exists to prevent, and it would arrive as an
    /// out-of-memory at the worst possible moment.
    fn begin(
        self: *Retry,
        ctx: *Context,
        reply: *wire.Reply,
        msg: *wire.Message,
        cmd: []const u8,
        count: usize,
        doc_bytes: usize,
    ) !bool {
        // `findAndModify` carries one statement, so its field is the singular
        // `stmtId` -- and the plural is not merely unused there, it is an
        // unknown field. Measured: `{findAndModify: ..., stmtIds: [9]}` is
        // IDLUnknownField, where `stmtId: 9` is accepted.
        if (self.singular) {
            assert(count == 1);
            if (msg.body.get("stmtIds") != null) {
                const text = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "BSON field '{s}.stmtIds' is an unknown field.",
                    .{cmd},
                );
                try reply.put_error(
                    @intFromEnum(ErrorCode.idl_unknown_field),
                    "IDLUnknownField",
                    text,
                );
                return true;
            }
            if (msg.body.get("stmtId")) |v| {
                const id = std.math.cast(i32, int_value(v) orelse {
                    const text = try std.fmt.allocPrint(
                        reply.arena_alloc(),
                        "BSON field '{s}.stmtId' is the wrong type '{s}', expected type 'int'",
                        .{ cmd, v.type_name() },
                    );
                    try reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
                    return true;
                }) orelse {
                    try bad_value(reply, "statement id out of range");
                    return true;
                };
                const ids = try self.arena.alloc(i32, 1);
                ids[0] = id;
                self.ids = ids;
            }
            return self.take_room(ctx, reply, 1, doc_bytes);
        }
        if (msg.body.get("stmtIds")) |v| {
            const given = switch (v) {
                .array => |a| a,
                else => {
                    const text = try std.fmt.allocPrint(
                        reply.arena_alloc(),
                        "BSON field '{s}.stmtIds' is the wrong type '{s}', expected type 'array'",
                        .{ cmd, v.type_name() },
                    );
                    try reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
                    return true;
                },
            };
            if (given.len != count) {
                // Measured, and refused before anything runs: a batch whose ids
                // do not line up with its entries has no key for at least one
                // statement, so half of it could not be deduplicated at all.
                const text = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "Number of statement ids must match the number of batch entries. " ++
                        "Got {d} statement ids but {d} operations.",
                    .{ given.len, count },
                );
                try reply.put_error(
                    @intFromEnum(ErrorCode.invalid_length),
                    "InvalidLength",
                    text,
                );
                return true;
            }
            const ids = try self.arena.alloc(i32, given.len);
            for (given, 0..) |v2, i| {
                ids[i] = std.math.cast(i32, int_value(v2) orelse {
                    const text = try std.fmt.allocPrint(
                        reply.arena_alloc(),
                        "BSON field '{s}.stmtIds.{d}' is the wrong type '{s}', expected type 'int'",
                        .{ cmd, i, v2.type_name() },
                    );
                    try reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
                    return true;
                }) orelse {
                    try bad_value(reply, "statement id out of range");
                    return true;
                };
            }
            self.ids = ids;
        }
        return self.take_room(ctx, reply, @intCast(count), doc_bytes);
    }

    /// Extra room for a statement's stored image, taken at the point the image
    /// is known and still before the write that produces it. `update`'s upsert
    /// is the caller: an `_id` cannot be sized until it has been minted.
    fn reserve_doc(self: *Retry, ctx: *Context, reply: *wire.Reply, bytes: usize) !bool {
        return self.take_room(ctx, reply, 0, bytes);
    }

    fn take_room(self: *Retry, ctx: *Context, reply: *wire.Reply, count: u32, bytes: usize) !bool {
        self.table.reserve(ctx.io, self.session, count, bytes) catch |err| switch (err) {
            error.TooManySessions => {
                try reply.put_error(
                    @intFromEnum(ErrorCode.too_many_logical_sessions),
                    "TooManyLogicalSessions",
                    "cannot remember another retryable write on this session",
                );
                return true;
            },
            else => return err,
        };
        return false;
    }

    /// What statement `i` did last time, if it has already run under this
    /// transaction number. Records the replay for the reply as it goes.
    fn replay(self: *Retry, i: usize) !?session.Outcome {
        const seen = self.session.recorded(self.id_of(i)) orelse return null;
        // The statement ran and nothing knows what it answered: a torn commit
        // took the session record and left the write, and the key on the write
        // record is what says so. Neither of the two available lies is on offer
        // -- running it again duplicates a write the client was never told
        // about, and inventing an `n` reports a number nobody measured -- so the
        // client is told the history is incomplete, which is what it is.
        if (seen.incomplete) return error.IncompleteTransactionHistory;
        try self.replayed.append(self.arena, self.id_of(i));
        return seen;
    }

    /// Publish the statement the next write belongs to, so its log record
    /// carries the key that makes the two inseparable.
    ///
    /// Called at the top of each statement rather than beside each `log_append`:
    /// one statement can produce several write records (a `multi` update writes
    /// one per document it changes) and they all belong to it, which is exactly
    /// what makes replay's rule "the first key for a statement wins" right.
    fn claim_stmt(self: *Retry, ctx: *Context, i: usize) void {
        ctx.engine.stmt_key = .{
            .lsid = self.session.id,
            .txn = self.session.txn_number,
            .stmt_id = self.id_of(i),
        };
    }

    fn record(self: *Retry, i: usize, outcome: session.Outcome) void {
        self.table.record(self.session, self.id_of(i), outcome);
        // Grown from the reply arena, and a failure here is dropped on purpose:
        // the statement is already recorded in memory, so losing its place in
        // the log costs a retry *after a restart* running twice -- the same
        // cliff the thirty-minute reap has. Unwinding a write that has already
        // happened would be worse.
        self.fresh.append(self.arena, .{ .stmt_id = self.id_of(i), .outcome = outcome }) catch {};
    }

    /// Add `retriedStmtIds` to the reply if anything was replayed. The singular
    /// `retriedStmtId` is `findAndModify`'s, which carries one statement.
    fn report(self: *Retry, reply: *wire.Reply) !void {
        if (self.replayed.items.len == 0) return;
        if (self.singular) {
            assert(self.replayed.items.len == 1);
            return reply.put("retriedStmtId", .{ .int32 = self.replayed.items[0] });
        }
        const arr = try self.arena.alloc(bson.Value, self.replayed.items.len);
        for (self.replayed.items, 0..) |id, i| arr[i] = .{ .int32 = id };
        try reply.put("retriedStmtIds", .{ .array = arr });
    }
};

pub const ErrorCode = enum(i32) {
    command_not_found = 59,
    /// `$ifNull` with fewer than two operands. A Location code, so its name is
    /// its number; measured on mongod 8.3.7.
    location_1257300 = 1257300,
    /// An expression naming a variable nothing bound. A Location code, so its
    /// name is its number.
    location_17276 = 17276,
    /// `distinct`'s answer past 16 MB. A Location code, so its name is its
    /// number; measured against mongod 8.3.7 with 20 MB of distinct values.
    distinct_too_big = 17217,
    /// A retryable write this server can see happened and cannot reproduce the
    /// answer to.
    ///
    /// **This was 89 for a day, and 89 is `NetworkTimeout`.** The number was
    /// taken from memory as `IncompleteTransactionHistory`; measured against
    /// mongod 8.3.7 and against the Node driver's own table, 89 is NetworkTimeout
    /// and it is in `MONGODB_ERROR_CODES`' retryable set -- so answering it would
    /// have told every driver to *retry the write again*, which is precisely the
    /// duplicate the statement key exists to prevent. A guessed code did not
    /// merely fail to match mongod, it inverted the fix.
    ///
    /// 5637601 is mongod's own answer for the nearest thing it can suffer: a
    /// retryable `findAndModify` whose stored pre-image is gone answers
    /// `Location5637601`, "image collection no longer contains the complete write
    /// history of this transaction". Measured by deleting
    /// `config.image_collection` under a recorded write and retrying it. A
    /// Location code is a site marker rather than a name, which is what makes
    /// borrowing one defensible: it is the same class of loss, it is not in any
    /// driver's retry list, and the sentence this server sends says what *it*
    /// lost rather than repeating mongod's.
    incomplete_retry_history = 5637601,
    bad_value = 2,
    /// 72 is MongoDB's `InvalidOptions`. There is no `InvalidArgument` in its
    /// table at all, so that is the name this used to send.
    invalid_options = 72,
    namespace_not_found = 26,
    /// The namespace is not merely absent but unusable: the collection name is
    /// not a string, or it is empty. Measured across every collection-targeting
    /// command -- one code for all of them, where this server used to answer a
    /// generic BadValue.
    invalid_namespace = 73,
    index_not_found = 27,
    duplicate_key = 11000,
    namespace_exists = 48,
    failed_to_parse = 9,
    /// `ConflictingUpdateOperators`, measured on mongod 8.3.7: two paths in
    /// one update where either is a prefix of the other, so which of them
    /// decides the result would depend on the order the operators ran in.
    conflicting_update_operators = 40,
    internal_error = 1,
    /// "Unrecognized pipeline stage name". A `Location` code, so mongod names it
    /// `Location40324` rather than after any symbol.
    location_unrecognized_stage = 40324,
    /// `Location40323`, measured on mongod 8.3.7: an array element that packs
    /// two stages into one document, where a pipeline stage is one field.
    location_stage_needs_one_field = 40323,
    /// What a resume point outside the change feed's window owes. mongod's
    /// window is its oplog's; this one is memory, so a restart empties it.
    change_stream_history_lost = 286,
    /// A snapshot older than the retained version history. mongod answers this
    /// for a snapshot outside its oplog window; this one's window is the version
    /// index's.
    snapshot_too_old = 239,
    /// An event that cannot carry its resume token past a pipeline. Fatal to
    /// the stream, and raised when an event flows rather than when the stage is
    /// parsed.
    change_stream_fatal_error = 280,
    authentication_failed = 18,
    mechanism_unavailable = 334,
    protocol_error = 17,
    user_not_found = 11,
    /// `Location51003`, measured: `createUser` for a name that is taken.
    location_user_exists = 51003,
    /// `Location40600`: `$facet`, `$out` and `$merge` inside a `$facet`.
    location_not_allowed_in_facet = 40600,
    /// `Location40169`: a `$facet` specification that is not a non-empty object.
    location_facet_spec = 40169,
    /// `Location40170`: a `$facet` field whose value is not an array.
    location_facet_not_array = 40170,
    /// `Location40602`: `$collStats` anywhere but first in a pipeline.
    location_stage_must_be_first = 40602,
    /// `Location5447000`: a `$collStats` whose argument is not a document.
    location_coll_stats_not_object = 5447000,
    /// `ImmutableField`, measured: what a pipeline-style update answers when a
    /// stage leaves the document with a different `_id` than it started with.
    immutable_field = 66,
    index_options_conflict = 85,
    /// `IndexKeySpecsConflict`, measured on mongod 8.3.7: the same index name
    /// over a different *set of documents*, which is what a differing
    /// `partialFilterExpression` is -- as against a differing option, which is
    /// 85 next door.
    index_key_specs_conflict = 86,
    cannot_create_index = 67,
    /// The transaction state machine's codes, measured on a single-node
    /// replica set: an operation on a transaction that never started or has
    /// been aborted (251), one on a transaction already committed (256), and a
    /// second `startTransaction` on the same number (117).
    no_such_transaction = 251,
    /// What `commitTransaction`/`abortTransaction` answer with no transaction
    /// number at all -- measured, and *not* NoSuchTransaction: 251 says the
    /// number named no transaction, 125 says no number was named.
    command_failed = 125,
    transaction_committed = 256,
    conflicting_operation_in_progress = 117,
    /// What mongod answers for a command that may not run inside a transaction
    /// at all. Measured on the legacy `count`, which a transaction refuses
    /// where `aggregate` -- what a driver's `countDocuments` actually sends --
    /// is allowed.
    operation_not_supported_in_transaction = 263,
    /// What a transaction gets when something it read moved underneath it.
    /// mongod raises this **at the write**, because it holds a snapshot and can
    /// see the document change; this server has no snapshot and raises it at
    /// the commit, from the read set. Same code, later moment -- recorded in
    /// PLAN §6 rather than papered over.
    write_conflict = 112,
    /// `QueryFeatureNotAllowed`, measured: what `$expr` inside `arrayFilters`
    /// answers, where `$where` and `$text` in the same position answer 2.
    query_feature_not_allowed = 224,
    invalid_index_specification_option = 197,
    /// The three hashed-index codes, measured on mongod 8.3.7. They are bare
    /// location numbers with no name in `error_codes.yml`, so the reply's
    /// `codeName` is the generic one -- which is what mongod itself sends.
    hashed_unique = 16764,
    hashed_array_value = 16766,
    hashed_two_components = 31303,
    // Cursor codes. Taken from MongoDB's own error_codes.js rather than
    // recalled -- CursorInUse in particular is 143, not the 12051 that turns up
    // in older notes.
    cursor_not_found = 43,
    cursor_in_use = 143,
    query_plan_killed = 175,
    unauthorized = 13,
    type_mismatch = 14,
    /// `PathNotViable`, measured on mongod 8.3.7: what an update answers when
    /// a path segment names a field inside something that cannot hold one --
    /// in practice, a non-numeric segment applied to an array.
    path_not_viable = 28,
    operation_failed = 96,
    // Session and transaction codes, measured against mongod 8.3.7 with a raw
    // OP_MSG probe -- the driver rewrites `lsid` with its own session, so a
    // malformed one cannot be sent through it and none of this could have been
    // checked the usual way. The two five-digit ones are IDL parser codes: they
    // are what mongod's generated command parsers answer, not hand-written
    // checks, which is why they look unlike the rest of the table.
    illegal_operation = 20,
    /// What a standalone answers a read concern it could only honour with
    /// replication. Not "unknown" and not "unsupported": the level is real and
    /// this deployment is the wrong shape for it.
    not_a_replica_set = 123,
    invalid_uuid = 207,
    idl_failed_to_parse = 40414,
    idl_unknown_field = 40415,
    /// A numeric `w` larger than this deployment has nodes for.
    unsatisfiable_write_concern = 100,
    /// A `w` naming a mode the replica set configuration does not define.
    unknown_repl_write_concern = 79,
    /// A gossiped `$clusterTime` further ahead than the drift bound allows.
    cluster_time_fails_rate_limiter = 205,
    // Retryable-write codes, measured the same way. The two four-digit-and-up
    // ones look unlike the rest for the usual reason: they are what mongod's
    // generated parsers answer rather than hand-written checks.
    //
    /// A `txnNumber` on a command that is not one of the four writes that may
    /// be retried. Five digits and unnamed in older tables, but mongod does
    /// send `NotARetryableWriteCommand` as the `codeName`.
    not_a_retryable_write_command = 50768,
    /// `stmtIds` that does not have one entry per batch entry.
    invalid_length = 16,
    /// A transaction number below the highest this session has been seen at.
    transaction_too_old = 225,
    /// The session table is full. See `session.zig` for why this is a refusal
    /// rather than an eviction, and why that is measured rather than chosen.
    too_many_logical_sessions = 261,
    // Aggregation codes, measured against mongod 8.3.7 rather than recalled --
    // the four-and-five-digit ones are `Location` codes, which mongod names
    // after the number rather than after a symbol.
    //
    // These are what an unimplemented construct answers with, which is the same
    // choice `location_unrecognized_stage` already made for `$addFields`: this
    // server reports what it does not implement using MongoDB's own code for
    // "no such thing", because a code MongoDB never emits would break the
    // error-code parity every milestone is held to. The message names the
    // construct, so the answer is a bug report rather than a wrong number.
    invalid_pipeline_operator = 168,
    location_project_empty = 51272,
    location_project_mixed = 31254,
    location_project_unknown_expression = 31325,
    location_write_stage_not_last = 40601,
    // Expression codes, measured with the corpus recorder against mongod
    // 8.3.7. Note 15983 rather than $group's 40238 for "two operators in one
    // document": mongod distinguishes an expression from an accumulator there,
    // and a client switching on the code would notice if we did not.
    location_two_expression_operators = 15983,
    location_wrong_operand_count = 16020,
    location_switch_no_default = 40069,
    location_divide_by_zero = 4848401,
    location_non_numeric_arithmetic = 7157723,
    location_replace_root_not_document = 40228,
    location_unwind_bad_path = 28818,
    location_unknown_group_operator = 15952,
    location_group_needs_id = 15955,
    location_accumulator_not_object = 40234,
    location_one_accumulator = 40238,
};

/// Which lock (if any) a command needs on the engine. Contract: only
/// `.write` commands may call engine mutation functions (insert, replace,
/// remove, drop*, get_or_create_collection, compact); `.read` commands may
/// only read (`get_collection`, `database_names`, `collection_names`);
/// `.none` commands must not touch the engine at all.
///
/// This describes engine *data* only. The cursor store is a separate resource
/// with its own leaf mutex, and any kind may mutate it: `getMore` is `.read`
/// because it only reads documents, even though it advances cursor state, and
/// `killCursors` is `.none` because the store is all it touches.
const CommandKind = enum { none, read, write };

/// Lock shape for one command, acquired by dispatch: the catalog lock mode
/// and whether the command's target collection is locked (shared for reads,
/// exclusive for writes/DDL). The target collection is the message field
/// named after the command (find/count/insert/...), which every
/// collection-targeting command uses except `getMore` -- see `Command.coll_field`.
const LockShape = struct {
    catalog: enum { none, shared, exclusive } = .none,
    coll: enum { none, shared, exclusive } = .none,
};

/// Which read-concern levels a command supports *at all*, before the question
/// of whether this deployment can honour one. mongod keeps such a table per
/// command and consults it first, which is why `count` refuses `snapshot` with
/// InvalidOptions where `find` refuses it with NotAReplicaSet -- a difference
/// no amount of reasoning about replica sets would predict.
///
/// Measured across every command in this table: only the four that read
/// support anything past `local`, and `count` is alone in supporting
/// `linearizable` without supporting `snapshot`.
const ReadConcerns = enum {
    /// `local` and nothing else. Every write, every DDL, every handshake.
    local_only,
    /// Everything but `snapshot` -- `count` alone.
    no_snapshot,
    /// All five: `find`, `distinct`, `aggregate`, `getMore`.
    all,
    /// The three a transaction may *start* with -- `local`, `majority`,
    /// `snapshot` -- and neither `linearizable` nor `available`.
    /// `abortTransaction` alone, measured: it accepts what a transaction could
    /// have been opened with and refuses the two that a transaction never is.
    /// `commitTransaction` is `local_only`, which is a difference between the
    /// two that nothing but measuring them side by side would suggest.
    transaction_levels,
};

const Command = struct {
    name: []const u8,
    kind: CommandKind,
    locks: LockShape = .{},
    /// See `ReadConcerns`. Defaulted to the answer that is right for all but
    /// five commands, so a new command is conservative by omission.
    read_concerns: ReadConcerns = .local_only,
    /// Whether a `writeConcern` may be named at all. A command that takes one
    /// and cannot honour it is a different (and worse) answer from a command
    /// that says it takes none, so this is per command rather than derived
    /// from `kind`: `aggregate` is a `.read` that accepts one, because `$out`
    /// and `$merge` write.
    write_concern: bool = false,
    /// The command refuses for a reason of its own, whatever it carries, so
    /// the envelope's *verdicts* are moot -- but its *shapes* are not. Only
    /// `commitTransaction` and `abortTransaction`, and the split is measured,
    /// not chosen: `{commitTransaction: 1, readConcern: {level: "bogus"}}` is
    /// BadValue, `{..., readConcern: {level: "majority"}}` is IllegalOperation,
    /// and `{..., writeConcern: {bogus: 1}}` is IDLUnknownField while
    /// `{..., writeConcern: {w: 2}}` is IllegalOperation again. Malformed is
    /// still malformed; unhonourable stops mattering.
    ///
    /// The session fields are the exception, and measured as one:
    /// `{commitTransaction: 1, txnNumber: "nope"}` is IllegalOperation where
    /// the same field on an `insert` is TypeMismatch, so `reject_txn_fields`
    /// skips its *shape* check too. Three consult sites, two policies.
    refuses_regardless: bool = false,
    /// Whether this command *is* a transaction control command -- `commit` and
    /// `abort`, which carry `autocommit` but are not operations inside the
    /// transaction they end.
    transactional: bool = false,
    /// Whether this command may carry a `txnNumber` and be deduplicated by it.
    ///
    /// Closed and small, and measured rather than derived from `kind`: the four
    /// below and nothing else, with every other command -- reads, DDL, even
    /// `drop` -- answering NotARetryableWriteCommand (50768). A retryable write
    /// must be idempotent by construction, which is also why two of the four
    /// refuse *per statement* when the statement they were handed is not (see
    /// `retry_refusal`).
    retryable: bool = false,
    /// Body field naming the target collection, when it is not the command's
    /// own field. Only `getMore` needs it: its own value is an int64 cursor id.
    coll_field: ?[]const u8 = null,
    /// Whether this command answers before a connection has authenticated.
    /// **False by default, which is the point**: a command added later requires
    /// authentication by omission, and the three exceptions are named because a
    /// driver has to send them before it can authenticate at all.
    no_auth: bool = false,
    /// Whether the handler takes its own collection locks. Only `aggregate`: a
    /// pipeline with `$lookup` reads collections the command's own name does not
    /// mention, and they have to be acquired **together, in order**, or two
    /// concurrent lookups (`a -> b` and `b -> a`) deadlock. Dispatch cannot do
    /// that -- it knows one namespace -- so it resolves and validates the name
    /// and leaves the locking to `Engine.LockSet`, which exists for exactly this
    /// and is what a transaction's commit already uses.
    own_coll_locks: bool = false,
    /// Whether this command's value may legally *not* be a collection name.
    /// Only `aggregate`: `db.aggregate([...])` sends `{aggregate: 1}`, which is
    /// a database-level pipeline rather than a malformed namespace. Dispatch
    /// therefore takes no collection lock and lets the handler answer, because
    /// the sentence mongod sends names the *stage* that needed a collection --
    /// "Collection name has invalid type int" would be a true statement about
    /// the BSON and a false one about the mistake.
    db_level: bool = false,
    handler: *const fn (*Context, *wire.Message, *wire.Reply) anyerror!void,
};

/// The one place a command exists: name, lock class, and handler declared
/// together so a new command cannot be given a handler but no lock.
const command_table = [_]Command{
    // Handshake, admin info, no-ops: never touch the engine.
    .{ .name = "hello", .kind = .none, .no_auth = true, .handler = cmd_hello },
    .{ .name = "isMaster", .kind = .none, .no_auth = true, .handler = cmd_is_master },
    .{ .name = "ismaster", .kind = .none, .no_auth = true, .handler = cmd_is_master },
    // The three a driver must be able to send *before* it can authenticate, and
    // the only three. Measured: `buildInfo` looks like one and is not.
    .{ .name = "ping", .kind = .none, .no_auth = true, .handler = cmd_ping },
    .{ .name = "replSetGetStatus", .kind = .none, .handler = cmd_repl_set_status },
    .{ .name = "replSetGetConfig", .kind = .none, .handler = cmd_repl_set_config },
    .{ .name = "saslStart", .kind = .none, .no_auth = true, .handler = cmd_sasl_start },
    .{ .name = "saslContinue", .kind = .none, .no_auth = true, .handler = cmd_sasl_continue },
    .{ .name = "logout", .kind = .none, .handler = cmd_logout },
    .{ .name = "createUser", .kind = .write, .handler = cmd_create_user },
    .{ .name = "dropUser", .kind = .write, .handler = cmd_drop_user },
    .{ .name = "usersInfo", .kind = .read, .handler = cmd_users_info },
    .{ .name = "buildInfo", .kind = .none, .handler = cmd_build_info },
    .{ .name = "getParameter", .kind = .none, .handler = cmd_get_parameter },
    .{ .name = "whatsmyuri", .kind = .none, .handler = cmd_whatsmyuri },
    .{ .name = "hostInfo", .kind = .none, .handler = cmd_host_info },
    .{ .name = "getCmdLineOpts", .kind = .none, .handler = cmd_get_cmd_line_opts },
    .{ .name = "serverStatus", .kind = .none, .handler = cmd_server_status },
    .{ .name = "endSessions", .kind = .none, .handler = cmd_end_sessions },
    .{ .name = "startSession", .kind = .none, .handler = cmd_start_session },
    .{ .name = "refreshSessions", .kind = .none, .handler = cmd_refresh_sessions },
    // Real commands on a standalone, and refusals there: see
    // `cmd_transaction_unsupported`. They are `.none` because a refusal reads
    // nothing.
    .{
        .name = "commitTransaction",
        .kind = .none,
        .refuses_regardless = true,
        .transactional = true,
        .read_concerns = .local_only,
        .handler = cmd_transaction_control,
    },
    .{
        .name = "abortTransaction",
        .kind = .none,
        .refuses_regardless = true,
        .transactional = true,
        .read_concerns = .transaction_levels,
        .handler = cmd_transaction_control,
    },
    .{ .name = "connectionStatus", .kind = .none, .handler = cmd_connection_status },
    // killCursors touches only the cursor store, so it needs no lock -- and its
    // own field really is the collection name, unlike getMore's.
    .{ .name = "killCursors", .kind = .none, .handler = cmd_kill_cursors },
    // Read-only: scan the engine without mutating it.
    .{
        .name = "find",
        .kind = .read,
        .locks = .{ .catalog = .shared, .coll = .shared },
        .read_concerns = .all,
        .handler = cmd_find,
    },
    // getMore is the one command whose collection is not its own field: its
    // value is an int64 cursor id, so dispatch reads `collection` instead.
    .{
        .name = "getMore",
        .kind = .read,
        .locks = .{ .catalog = .shared, .coll = .shared },
        .coll_field = "collection",
        .read_concerns = .all,
        .handler = cmd_get_more,
    },
    .{
        .name = "count",
        .kind = .read,
        .locks = .{ .catalog = .shared, .coll = .shared },
        .read_concerns = .no_snapshot,
        .handler = cmd_count,
    },
    .{
        .name = "distinct",
        .kind = .read,
        .locks = .{ .catalog = .shared, .coll = .shared },
        .read_concerns = .all,
        .handler = cmd_distinct,
    },
    .{
        .name = "aggregate",
        .kind = .read,
        .locks = .{ .catalog = .shared, .coll = .shared },
        .read_concerns = .all,
        .write_concern = true,
        .db_level = true,
        .own_coll_locks = true,
        .handler = cmd_aggregate,
    },
    // `dbStats` declares no locks: `database_stats` takes the catalog shared and
    // each collection's in turn, because a database spans collections and two of
    // their locks may never be held at once.
    .{ .name = "dbStats", .kind = .read, .handler = cmd_db_stats },
    // `collStats` targets one namespace, so dispatch judges the name and holds
    // the collection lock -- the opposite arrangement from `dbStats`, for the
    // opposite reason.
    .{
        .name = "collStats",
        .kind = .read,
        .locks = .{ .catalog = .shared, .coll = .shared },
        .handler = cmd_coll_stats,
    },
    .{ .name = "listDatabases", .kind = .read, .locks = .{ .catalog = .shared }, .handler = cmd_list_databases },
    .{ .name = "listCollections", .kind = .read, .locks = .{ .catalog = .shared }, .handler = cmd_list_collections },
    // Writes: the target collection exclusively; create/drop take the
    // catalog exclusively (they mutate the maps).
    .{
        .name = "create",
        .kind = .write,
        .locks = .{ .catalog = .exclusive, .coll = .exclusive },
        .write_concern = true,
        .handler = cmd_create,
    },
    // `drop` takes the catalog exclusively and **no collection lock**: it frees
    // the very Collection a lock would live in, and dispatch then unlocked the
    // freed memory. That was a use-after-free on an `Io.RwLock`, and under
    // testing.allocator it is a hard SIGSEGV on the first insert-then-drop.
    //
    // Nothing is lost by dropping the lock, because the catalog lock is what
    // actually excludes here: every collection lock in this engine -- dispatch,
    // the TTL sweep, `compact`'s rebuild, `write_catalog`, `slab_stats`,
    // reclamation -- is taken while holding the catalog at least shared, so
    // holding it exclusively already keeps every one of them out. The
    // collection lock was buying exclusion that was already there, and paying
    // for it by locking an object about to cease existing.
    .{
        .name = "drop",
        .kind = .write,
        .locks = .{ .catalog = .exclusive },
        .write_concern = true,
        .handler = cmd_drop,
    },
    .{
        // The catalog exclusively and no collection lock: this moves the maps,
        // which is the same shape `drop` has and for the same reason.
        .name = "renameCollection",
        .kind = .write,
        .locks = .{ .catalog = .exclusive },
        .write_concern = true,
        .handler = cmd_rename_collection,
    },
    .{
        .name = "dropDatabase",
        .kind = .write,
        .locks = .{ .catalog = .exclusive },
        .write_concern = true,
        .handler = cmd_drop_database,
    },
    .{
        .name = "createIndexes",
        .kind = .write,
        .locks = .{ .catalog = .shared, .coll = .exclusive },
        .write_concern = true,
        .handler = cmd_create_indexes,
    },
    .{
        .name = "dropIndexes",
        .kind = .write,
        .locks = .{ .catalog = .shared, .coll = .exclusive },
        .write_concern = true,
        .handler = cmd_drop_indexes,
    },
    .{
        .name = "insert",
        .kind = .write,
        .locks = .{ .catalog = .shared, .coll = .exclusive },
        .write_concern = true,
        .retryable = true,
        .handler = cmd_insert,
    },
    .{
        .name = "update",
        .kind = .write,
        .locks = .{ .catalog = .shared, .coll = .exclusive },
        .write_concern = true,
        .retryable = true,
        .handler = cmd_update,
    },
    .{
        .name = "delete",
        .kind = .write,
        .locks = .{ .catalog = .shared, .coll = .exclusive },
        .write_concern = true,
        .retryable = true,
        .handler = cmd_delete,
    },
    .{
        .name = "findAndModify",
        .kind = .write,
        .locks = .{ .catalog = .shared, .coll = .exclusive },
        .write_concern = true,
        .retryable = true,
        .handler = cmd_find_and_modify,
    },
    .{ .name = "listIndexes", .kind = .read, .locks = .{ .catalog = .shared, .coll = .shared }, .handler = cmd_list_indexes },
};

/// Command name to its index in `command_table`, resolved at comptime so a
/// request costs one hash instead of a walk down the whole table comparing
/// strings.
const command_index = blk: {
    var kvs: [command_table.len]struct { []const u8, usize } = undefined;
    for (&command_table, 0..) |c, i| kvs[i] = .{ c.name, i };
    break :blk std.StaticStringMap(usize).initComptime(kvs);
};

/// The table entry for a name known at comptime to be in it. For a handler
/// that needs its own entry: the alternative is passing the name as a literal,
/// which drifts silently when the table is edited.
fn command_for(comptime name: []const u8) *const Command {
    return &command_table[comptime command_index.get(name).?];
}

pub fn dispatch(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const name = msg.command_name();
    const cmd = if (command_index.get(name)) |i| &command_table[i] else {
        var buf: [256]u8 = undefined;
        const errmsg = try std.fmt.bufPrint(&buf, "no such command: '{s}'", .{name});
        return reply.put_error(@intFromEnum(ErrorCode.command_not_found), "CommandNotFound", errmsg);
    };

    // The envelope, in mongod's order, and all of it before any lock is taken:
    // a command that is refused for the shape of its envelope must not have
    // touched the engine, and must not have held anything while deciding not
    // to.
    //
    // The order is measured rather than reasoned. The command is looked up
    // first -- mongod answers CommandNotFound to an unknown command carrying a
    // malformed lsid. Then `readConcern`, which beats both `lsid` and
    // `txnNumber`: an insert carrying a bad level and a bad transaction number
    // is answered for the level. Then the session fields. Then `writeConcern`.
    //
    // That last placement is the one deliberate divergence, and it is here
    // rather than in a comment further away because it is a choice. mongod
    // answers a `w: 2` beside a malformed `lsid` for the `w`, and a `w: 2`
    // beside a bad `txnNumber` for the number -- write-concern parsing sits
    // between the two session checks, which are one check here. A client sends
    // one malformed field at a time, so both orders answer every realistic
    // request identically; PLAN §6 records it.
    // The gossiped clock, before everything: it is an envelope field rather
    // than a command argument, and mongod refuses one that is too far ahead
    // whatever command carried it.
    // Cleared before the envelope, not after it: the write-concern check below
    // is what *sets* this, and clearing it further down -- where
    // `pending_write` is cleared, after the checks -- threw away the very flag
    // it had just raised.
    ctx.write_concern_error = null;
    // Cleared here and not further down, for the same reason the write-concern
    // error is: the read-concern check below is what *sets* it, and clearing it
    // after that check threw away the snapshot it had just taken.
    ctx.read_snapshot = null;
    // **Authentication, before anything else looks at the request.** Dispatch is
    // the only place that sees every command, which is the property this check
    // needs above all others: a command that forgets to ask is a command that
    // answers without credentials.
    //
    // The empty-table exception is mongod's localhost one, narrowed: with `--auth`
    // and no users at all, `createUser` is allowed, or there would be no way to
    // create the first user and the server would be a brick.
    if (ctx.auth_required and !ctx.authenticated and !cmd.no_auth) {
        const first_user = std.mem.eql(u8, cmd.name, "createUser") and
            ctx.engine.users.is_empty(ctx.io);
        if (!first_user) {
            const text = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "Command {s} requires authentication",
                .{cmd.name},
            );
            return reply.put_error(@intFromEnum(ErrorCode.unauthorized), "Unauthorized", text);
        }
    }
    // **Collation, refused unless it asks for what this server already does.**
    // It used to be accepted and ignored on every command: `{locale: "en_US",
    // strength: 2}` answered `ok` and compared bytes, so a client asking for
    // case-insensitive matching got case-sensitive results and was told nothing.
    // That is the exact shape amendment A6 exists for, and it is refused here --
    // in the one place that sees every command -- rather than in the eight
    // handlers that take the option.
    //
    // `{locale: "simple"}` *is* byte comparison, which is what every comparison
    // in this server does, so it is accepted and changes nothing. Anything else
    // is a promise the comparator, the sort and the index key encoder would all
    // have to keep.
    if (try refuse_collation(msg, reply)) return;
    if (try take_gossiped_time(ctx, msg, reply)) return;
    if (try reject_bad_read_concern(ctx, msg, reply, cmd)) return;
    if (try reject_bad_session_fields(msg, reply, cmd)) return;
    if (try reject_bad_write_concern(ctx, msg, reply, cmd)) return;

    // Lock the catalog (shared for most commands, exclusive for DDL), then
    // the target collection, then run the handler. The collection lock is
    // taken while the catalog lock is held, so a concurrent drop can never
    // free the collection out from under us.
    // Resolve the namespace *before* taking any lock. It used to happen after
    // the catalog lock, with `orelse return` on both parts -- and a plain
    // `return` is not an error return, so it ran neither the errdefer below nor
    // the explicit unlocks after the handler. The catalog lock was simply
    // leaked, shared, forever.
    //
    // A database-level command reaches it: `db.aggregate(...)` sends
    // `{aggregate: 1}`, whose value is not a string, so str_arg returns null.
    // The symptom was baffling because a leaked *shared* lock is invisible to
    // readers -- ping and listDatabases kept answering in microseconds -- while
    // the next write that needs the catalog exclusive to create a collection
    // blocks forever. It presented as an unrelated client-side timeout one
    // command later.
    // Nothing carries over: a handler that errors before it sets one must not
    // leave the previous command's write to be applied below.
    ctx.pending_write = null;
    ctx.exprs = &.{};

    // A retryable write claims its session here, before any lock: the descent
    // is session -> catalog -> collection -> log. The claim is also what makes
    // two commands carrying one key serialize instead of both finding the
    // statement unrecorded and both executing it.
    ctx.retry = null;
    if (try begin_retry(ctx, msg, reply, cmd)) return;
    errdefer end_retry(ctx);

    var ns: ?struct { db: []const u8, coll: []const u8 } = null;
    if (cmd.locks.coll != .none) {
        const db_name = msg.db_name() orelse
            return bad_value(reply, "command requires a $db");
        // **Two shapes, and mongod answers them differently because they are
        // validated in different places.** When the collection name *is* the
        // command's value it goes through namespace parsing: a non-string is
        // InvalidNamespace "Collection name has invalid type <t>" and an empty
        // one is "Invalid namespace specified: <db>". When it is a named field
        // -- only `getMore` -- it goes through the IDL first, so a missing field
        // is IDLFailedToParse, a non-string is *TypeMismatch* rather than
        // InvalidNamespace, and only the empty string reaches the namespace
        // check, with a third sentence again. Measured across thirteen
        // commands; every one of them answered a generic BadValue here.
        if (cmd.coll_field) |field| {
            const v = msg.body.get(field) orelse
                return missing_required_field(reply, name, field);
            const qualified = try std.fmt.allocPrint(reply.arena_alloc(), "{s}.{s}", .{ name, field });
            const coll_name = str_arg(v) orelse
                return wrong_type_dynamic(reply, qualified, v, "string");
            if (coll_name.len == 0) return empty_collection_name(reply);
            ns = .{ .db = db_name, .coll = coll_name };
        } else {
            // Present by construction: the command was looked up by this key.
            // `db_level` and not a string: no namespace, so no collection lock,
            // and the handler answers for itself.
            if (cmd.db_level and str_arg(msg.body.get(name).?) == null) {
                // Leaves `ns` null.
            } else {
                // An empty collection name used to be *served*: `{insert: "",
                // documents: [...]}` created a collection whose name was the
                // empty string, `listCollections` reported it, and no driver
                // call could address it again. A wrong code would have been the
                // smaller half of that bug.
                const coll_name = try own_collection_name(reply, msg, name, db_name) orelse return;
                ns = .{ .db = db_name, .coll = coll_name };
                // The read-concern check ran before the namespace was resolved,
                // so it could only record the database. The version index is
                // keyed by both.
                if (ctx.read_snapshot) |*snap| snap.coll = coll_name;
            }
        }
    }

    // **The oplog, which this server advertises and does not have.**
    //
    // Before this, `local.oplog.rs` behaved like any namespace nobody created: a
    // read answered *zero documents* and a write was accepted. Both are wrong in
    // the way P0's decision is about. A monitoring tool measuring replication lag
    // from the last oplog entry reads an empty collection as "no lag"; a client
    // tailing it waits forever for operations that will never appear; and a write
    // lands in a namespace whose name means something specific.
    //
    // mongod cannot be in this state -- a set always has an oplog and a
    // standalone does not advertise a set -- so there is no answer to copy for
    // the read. Amendment A6 decides it: refuse, and say which kind of gap it is.
    // The *write* refusal is mongod's exactly, code 73 and its sentence,
    // measured against the single-node reference.
    if (ns) |n| {
        if (ctx.repl_set != null and std.mem.eql(u8, n.db, "local") and std.mem.eql(u8, n.coll, "oplog.rs")) {
            if (cmd.kind == .write) {
                return reply.put_error(
                    @intFromEnum(ErrorCode.invalid_namespace),
                    "InvalidNamespace",
                    "cannot write to local.oplog.rs",
                );
            }
            return reply.put_error(
                @intFromEnum(ErrorCode.illegal_operation),
                "IllegalOperation",
                "local.oplog.rs does not exist on this server: it advertises a replica set but keeps a " ++
                    "write-ahead log rather than an oplog. The namespace is refused rather than read as empty, " ++
                    "because an empty oplog and no oplog are different answers to every question worth asking of one.",
            );
        }
    }

    switch (cmd.locks.catalog) {
        .none => {},
        .shared => try ctx.engine.lock_catalog(false),
        .exclusive => try ctx.engine.lock_catalog(true),
    }
    var catalog_held = cmd.locks.catalog != .none;
    var coll: ?*Collection = null;
    errdefer {
        if (coll) |c| ctx.engine.unlock_collection(c, cmd.locks.coll == .exclusive);
        if (catalog_held) ctx.engine.unlock_catalog(cmd.locks.catalog == .exclusive);
    }

    if (ns) |n| {
        // Write commands may create the collection on first use; the catalog
        // lock is upgraded to exclusive for that, then restored to shared.
        //
        // **Never inside a transaction.** A namespace created here exists
        // whether or not the transaction commits: an aborted transaction that
        // inserted into a new collection left the collection behind, and
        // `createIndexes` saw its own target as pre-existing and refused. The
        // transaction creates what it touches in `apply_transaction`, under the
        // catalog lock the commit already takes.
        const create = cmd.kind == .write and cmd.locks.catalog == .shared and ctx.txn == null;
        // `own_coll_locks` keeps the *resolution* -- the namespace was judged
        // above -- and skips the acquisition, because this command's pipeline may
        // name collections dispatch has never heard of and they must be taken as
        // one ordered set. See `Command.own_coll_locks`.
        if (!cmd.own_coll_locks) {
            if (try ctx.engine.lock_collection(n.db, n.coll, cmd.locks.coll == .exclusive, create)) |c| {
                coll = c;
            }
        }
    }

    const result = cmd.handler(ctx, msg, reply);
    // The statement key belongs to the handler's writes and to nothing after
    // them. The `$out`/`$merge` epilogue below writes with no statement of its
    // own, and a stale key there would file its records under the last
    // statement of an unrelated batch.
    ctx.engine.stmt_key = null;

    // **An error inside a transaction aborts it**, which is measured and is not
    // a courtesy: mongod answers the *next* operation NoSuchTransaction with a
    // TransientTransactionError label, so a driver retries the whole
    // transaction. Without it a client that hit a duplicate key writes three
    // more statements against a transaction that can never commit, and is told
    // `ok` for each.
    //
    // A failed *statement* counts, not only a failed command: an insert reports
    // a duplicate key as a `writeErrors` entry beside `ok: 1`, and that is
    // exactly the case the rule exists for.
    if (ctx.txn) |claim| {
        // A write conflict travels as an *error* rather than a reply, so it is
        // caught here where the claim is still held: `end_retry` runs from the
        // errdefer below and clears `ctx.txn`, so by the time `execute` renders
        // the conflict there is no session left to mark. This is what makes the
        // conflicted transaction's next command NoSuchTransaction.
        const conflicted = if (result) |_| false else |err| err == error.WriteConflict;
        if (!cmd.transactional and claim.session.txn_state == .open and
            (conflicted or reply_failed(reply)))
        {
            claim.session.txn_state = .aborted;
            ctx.engine.sessions.txn_clear(ctx.io, claim.session);
        }
    }

    // Release the collection and catalog locks before the commit: the
    // commit may block on other writers' appends, and must never do so
    // while holding a collection lock.
    if (coll) |c| ctx.engine.unlock_collection(c, cmd.locks.coll == .exclusive);
    coll = null;
    if (catalog_held) ctx.engine.unlock_catalog(cmd.locks.catalog == .exclusive);
    catalog_held = false;
    // Here, and only here: no lock is held, so taking the target's is not a
    // second one. See `Context.pending_write`.
    if (ctx.pending_write) |pending| {
        ctx.pending_write = null;
        apply_pending_write(ctx, pending) catch |err| {
            // The pipeline's own answer is already in `reply`; replace it with
            // the failure, because a client told `ok: 1` would believe the
            // collection had been written. The pairs go, the arena stays --
            // resetting it would free the very strings this message is built
            // from.
            const detail = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "the pipeline's output could not be written to {s}.{s}: {s}",
                .{ pending.db, pending.coll, @errorName(err) },
            );
            reply.pairs.clearRetainingCapacity();
            try reply.put_error(@intFromEnum(ErrorCode.operation_failed), "OperationFailed", detail);
        };
        try ctx.engine.commit();
    }
    // Keyed on what the command *is*, not on which lock it happened to take.
    // These two agreed for every command until `drop` gave up its collection
    // lock, at which point the old `locks.coll == .exclusive` would have
    // silently stopped committing and checkpointing after a drop. It was
    // already wrong for `dropDatabase`, the one write that never held a
    // collection lock: it has been skipping this epilogue all along, so a
    // dropped database waited for some later write to trigger a checkpoint
    // before the catalog recording it was written.
    if (cmd.kind == .write) {
        // After the writes and before the commit, so the record reaches disk in
        // the same fsync they do. `storage.Log.append_session` records why it
        // goes after them rather than before, and what that costs.
        if (ctx.retry) |*r| {
            if (r.fresh.items.len > 0) {
                ctx.engine.log_session(
                    r.session.id,
                    r.session.txn_number,
                    now_ms(ctx),
                    r.fresh.items,
                ) catch |err| {
                    // The writes are appended and about to be committed, so
                    // this cannot become a failure the client acts on. What it
                    // costs is a retry after a restart running a second time,
                    // said out loud rather than swallowed.
                    std.debug.print(
                        "multiforadb: WARNING: a retryable write was not logged as one ({s}); " ++
                            "a retry of it after a restart will run a second time\n",
                        .{@errorName(err)},
                    );
                };
            }
        }
        // Durability (seal + fsync) coalesces across concurrent writers. A
        // commit error deliberately wins over the handler's captured `result`:
        // whether the write reached disk matters more to the client than why
        // the write itself was unhappy.
        // commit() asserts its own postcondition (committed_seq >= this
        // command's seq) internally. Re-checking it here is not possible
        // without the log lock, and taking it just to assert would add a real
        // race in exchange for a weaker check than the one already made.
        try ctx.engine.commit();
        // The write is durable by now, so a compaction failure is a maintenance
        // problem and not the client's. Report it and hand the request back
        // rather than turning an applied write into an error the client retries.
        // A checkpoint reclaims the log, so an open stops paying for every write
        // ever made. Runs here, with no lock held, for the same reason
        // compaction does: it takes the log lock and must not do that while
        // holding a collection lock.
        if (ctx.engine.take_checkpoint()) {
            ctx.engine.checkpoint() catch |err| {
                // Durability is unaffected -- the log still holds everything.
                // The cost is a slower next open, which is not the client's
                // problem, so report and carry on.
                std.debug.print("multiforadb: checkpoint failed: {s}\n", .{@errorName(err)});
            };
        }
        if (ctx.engine.take_compact()) {
            ctx.engine.compact() catch |err| {
                std.debug.print("multiforadb: compaction failed: {s}\n", .{@errorName(err)});
                ctx.engine.request_compact();
            };
        }
    }
    // After the commit, never before it: a second command carrying the same key
    // is waiting on this session, and letting it replay a result whose write was
    // not yet synced would answer `ok` for a document a crash a moment later
    // would not have.
    end_retry(ctx);
    return result;
}

/// Run one command and complete its reply's envelope.
///
/// Everything a front-end must do around `dispatch` and must not get wrong: the
/// partial-reply discard when dispatch fails, and the two envelope fields that
/// belong on *every* reply including error ones.
///
/// It lives here rather than in either front-end because there are two of them --
/// `src/server.zig` over TCP and `src/wasm.zig` in a browser -- and PLAN D1 has a
/// third coming in the C API. Written once per front-end, the sequence had already
/// drifted: the wasm copy reported `@errorName(err)` where the server reports
/// `"internal error"`. A divergence here means the same command answered
/// differently depending on how the bytes arrived, which is the one thing a second
/// front-end must never introduce.
///
/// Returns the error dispatch failed with -- already turned into an error reply --
/// rather than logging it, because that is the part the front-ends legitimately do
/// differently: the server names the connection, the browser has no connection to
/// name.
pub fn execute(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) ?anyerror {
    var failed: ?anyerror = null;
    dispatch(ctx, msg, reply) catch |err| {
        // Discard any partial reply -- the client would read the first `ok`
        // field, which may already say 1 -- and answer one clean error.
        reply.pairs.clearRetainingCapacity();
        // **A write conflict is an answer, not a failure.** It travels as an
        // error because it can be raised from any of the seven places a
        // transaction buffers a write, and rendering it in each of them is how
        // one of them ends up not rendering it. mongod's sentence here names
        // WiredTiger internals, so this one says the thing rather than copying
        // it -- codes and labels are what a driver reads, and both are exact.
        //
        // The transaction is left aborted by the same rule every other error
        // inside one follows, which is what makes the client's next command
        // NoSuchTransaction rather than a second conflict.
        if (err == error.SnapshotTooOld) {
            // The transaction cannot be served the world it began in, so it
            // cannot be served at all. Transient, because retrying it takes a
            // fresh snapshot and that one is inside the window.
            put_transient_error(
                reply,
                .snapshot_too_old,
                "SnapshotTooOld",
                "the version history this transaction reads as of is no longer retained",
            ) catch {};
            if (ctx.txn) |claim| {
                if (claim.session.txn_state == .open) {
                    claim.session.txn_state = .aborted;
                    ctx.engine.sessions.txn_clear(ctx.io, claim.session);
                }
            }
        } else if (err == error.WriteConflict) {
            put_transient_error(
                reply,
                .write_conflict,
                "WriteConflict",
                "another transaction has an uncommitted write on this document",
            ) catch {};
            if (ctx.txn) |claim| {
                if (claim.session.txn_state == .open) {
                    claim.session.txn_state = .aborted;
                    ctx.engine.sessions.txn_clear(ctx.io, claim.session);
                }
            }
        } else if (err == error.IncompleteTransactionHistory) {
            // Not transient and deliberately not labelled: a driver must not
            // retry this, because retrying is the thing that cannot be done
            // safely. The write happened; only its reply is gone.
            reply.put_error(
                @intFromEnum(ErrorCode.incomplete_retry_history),
                "Location5637601",
                "this retryable write was applied and what it answered was not recorded: " ++
                    "its session record was lost to a torn commit, so the statement cannot " ++
                    "be replayed and must not be run again",
            ) catch {};
        } else if (is_eval_error(err)) {
            // **An expression refusal that escaped its stage.** The aggregate
            // walk reports these itself, but a `$match` carrying `$expr` runs the
            // evaluator from inside the *read* paths -- `find`, `delete`,
            // `update`, `count` -- and none of them had a reply to report to, so
            // every one of them answered code 1, "internal error".
            //
            // Measured: eight refusals inside `$match: {$expr: ...}`, and all
            // eight said "internal error" where mongod says 2, 14, 17124, 28714,
            // 241, 28765, 28651 and 16006. The whole `$expr` surface reported one
            // useless sentence, and every family added to the evaluator since
            // widened it. One catch here rather than a report at each of six call
            // sites, because the set of paths that can reach the evaluator is the
            // thing that keeps growing.
            report_eval_error_diag(reply, @errorCast(err), &ctx.expr_diag) catch {};
        } else {
            failed = err;
            reply.put_error(
                @intFromEnum(ErrorCode.internal_error),
                "InternalError",
                "internal error",
            ) catch {};
        }
    };
    // After every path through dispatch including the ones that wrote an error:
    // measured, a replica set puts these on an error reply too, so they belong to
    // the envelope rather than to any result.
    add_write_concern_error(ctx, reply) catch {};
    add_at_cluster_time(ctx, reply) catch {};
    add_cluster_time(ctx, reply) catch {};
    return failed;
}

/// Claim the session a `txnNumber` names, or write the refusal. Answers whether
/// dispatch is done.
///
/// Runs before any lock is taken. `reject_txn_fields` has already established
/// that a `txnNumber` here is well formed, is accompanied by an `lsid`, and is
/// on a command that may carry one, so the only judgements left are the two the
/// table makes: the transaction-number floor, and its own bounds.
fn begin_retry(ctx: *Context, msg: *wire.Message, reply: *wire.Reply, cmd: *const Command) !bool {
    // A command carrying `autocommit` is part of a transaction whatever else it
    // is, and every command may carry one -- `find` and `create` included --
    // where a retryable write is one of four. So the session is claimed for
    // either reason, and which of the two it was decides what happens next.
    const in_txn = msg.body.get("autocommit") != null or cmd.transactional;
    if (!cmd.retryable and !in_txn) return false;
    const txn = switch (msg.body.get("txnNumber") orelse return false) {
        .int64 => |n| n,
        else => return false,
    };
    const id = (try msg.lsid()) orelse return false;
    // **A server that does not call itself a set refuses the whole transaction
    // surface**, which is what a standalone mongod does -- measured, code 20 for
    // a retryable write and for `startTransaction` alike. This sentence has been
    // in the file since M4 and unused since M4.5 removed the gate with it: the
    // flag changed `hello` and nothing else, so a client could use set-only
    // features against a server that had just told it there was no set. P0's
    // decision is that the advertisement means something in both directions.
    if (ctx.repl_set == null) {
        try reply.put_error(@intFromEnum(ErrorCode.illegal_operation), "IllegalOperation", not_a_replica_set_txn);
        return true;
    }
    const claimed = ctx.engine.sessions.checkout(ctx.io, id, txn, now_ms(ctx)) catch |err| switch (err) {
        error.TransactionTooOld => {
            var uuid: [36]u8 = undefined;
            write_uuid(&uuid, id);
            // mongod's sentence, with one thing left out on purpose. It names
            // the session as `<uuid> - <uid> -  - `, where the uid is a base64
            // SHA-256 of the credentials that own the session; on a server with
            // no authentication that is the hash of the empty string, and
            // printing a constant hash of nothing would be reproducing the
            // shape of the answer rather than its meaning.
            const newer = ctx.engine.sessions.floor(ctx.io, id) orelse txn;
            // mongod has two sentences for one code, and which it sends depends
            // on what the command was: a transaction names the transaction, a
            // retryable write names the write. Measured on both.
            const text = if (msg.body.get("autocommit") != null or cmd.transactional)
                try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "Cannot start transaction with {{ txnNumber: {d} }} on session {s} because a " ++
                        "transaction with {{ txnNumber: {d} }} has already started on this session.",
                    .{ txn, uuid, newer },
                )
            else
                try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "Retryable write with txnNumber {d} is prohibited on session {s} because a " ++
                        "newer retryable write with txnNumber {d} has already started on this session.",
                    .{ txn, uuid, newer },
                );
            try reply.put_error(
                @intFromEnum(ErrorCode.transaction_too_old),
                "TransactionTooOld",
                text,
            );
            return true;
        },
        error.TooManySessions => {
            try reply.put_error(
                @intFromEnum(ErrorCode.too_many_logical_sessions),
                "TooManyLogicalSessions",
                "cannot add session into the cache",
            );
            return true;
        },
        else => return err,
    };
    if (in_txn) {
        ctx.txn = .{ .session = claimed, .number = txn };
        if (!try transaction_step(ctx, msg, reply, cmd)) return false;
        // Dispatch's early `return` is not an error return, so its `errdefer
        // end_retry` does not run -- the same trap the namespace resolution
        // above this carries a paragraph about. A session left claimed is
        // worse than a leaked lock: every later command on it waits forever.
        end_retry(ctx);
        return true;
    }
    ctx.retry = .{
        .table = &ctx.engine.sessions,
        .session = claimed,
        .ids = &.{},
        .arena = reply.arena_alloc(),
        // Compared against the table entry rather than against the name, so it
        // cannot drift from the command it is about.
        .singular = cmd == command_for("findAndModify"),
    };
    return false;
}

/// Where a command carrying `autocommit` leaves the session's transaction.
///
/// Every code here was measured on a single-node replica set running mongod
/// 8.3.7, over raw wire -- the driver owns `lsid` and `txnNumber` and will not
/// send the ones a state machine needs to be asked about. The transitions the
/// review had are in `docs/M4_LOCK_MODEL_DESIGN_REVIEW.md` §2b; three more came
/// out of measuring it again here, and they are the ones worth naming:
///
/// - **`abort` is not idempotent, and `commit` is.** Committing twice answers
///   ok both times; aborting twice is NoSuchTransaction, and its sentence says
///   "has been aborted", which is how a client tells that apart from a
///   transaction that never existed.
/// - **A commit after an abort is NoSuchTransaction**, with the same sentence.
/// - **`commitTransaction` and `abortTransaction` only run against `admin`**,
///   which this file already enforced for a different reason.
///
/// Returns true when it has written the reply and dispatch should stop.
/// Whether a reply reports a failure -- as a command error, or as a per-statement
/// `writeErrors` entry beside `ok: 1`, which is how a write batch reports one.
fn reply_failed(reply: *const wire.Reply) bool {
    if (bson.get_pair(reply.pairs.items, "ok")) |ok| {
        if (ok == .double and ok.double == 0) return true;
    }
    if (bson.get_pair(reply.pairs.items, "writeErrors")) |we| {
        if (we == .array and we.array.len > 0) return true;
    }
    return false;
}

/// Whether a `collation` was refused. Absent, or `{locale: "simple"}` with
/// nothing else, is fine; everything else is a construct this server does not
/// implement and says so.
fn refuse_collation(msg: *wire.Message, reply: *wire.Reply) !bool {
    if (msg.body.get("collation")) |v| {
        if (try refuse_collation_spec(v, reply)) return true;
    }
    // **Three commands carry it per statement rather than per command**, and a
    // check that only read the top level would refuse `find` while `update` went
    // on quietly ignoring the same option -- a half-refusal, which is worse than
    // either whole, because a client cannot learn the rule from it.
    for ([_][]const u8{ "updates", "deletes", "indexes" }) |field| {
        const stmts = switch (msg.body.get(field) orelse continue) {
            .array => |a| a,
            else => continue, // the handler owns the type error for its own field
        };
        for (stmts) |stmt| {
            const doc = switch (stmt) {
                .doc => |d| d,
                else => continue,
            };
            for (doc) |pair| {
                if (!std.mem.eql(u8, pair.key, "collation")) continue;
                if (try refuse_collation_spec(pair.value, reply)) return true;
            }
        }
    }
    return false;
}

/// One `collation` value, wherever it was found.
fn refuse_collation_spec(value: bson.Value, reply: *wire.Reply) !bool {
    const spec = switch (value) {
        .doc => |d| d,
        else => |v| {
            try wrong_type_dynamic(reply, "collation", v, "object");
            return true;
        },
    };
    var simple = false;
    for (spec) |pair| {
        if (std.mem.eql(u8, pair.key, "locale")) {
            const locale = str_arg(pair.value) orelse "";
            simple = std.mem.eql(u8, locale, "simple");
            if (!simple) {
                const text = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "collation locale '{s}' is not implemented by this server. Only 'simple' is, " ++
                        "which is byte comparison -- the ordering every read here already uses. A " ++
                        "locale is refused rather than ignored, because a client that asks for one " ++
                        "and is given byte comparison is given a different answer than it asked for.",
                    .{locale},
                );
                try reply.put_error(@intFromEnum(ErrorCode.bad_value), "BadValue", text);
                return true;
            }
            continue;
        }
        // `strength`, `caseLevel`, `numericOrdering` and the rest all change the
        // ordering, so none of them can ride along with `simple` unremarked.
        const text = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "collation field '{s}' is not implemented by this server; it is refused rather " ++
                "than ignored, because every one of them changes the ordering a read answers with.",
            .{pair.key},
        );
        try reply.put_error(@intFromEnum(ErrorCode.bad_value), "BadValue", text);
        return true;
    }
    if (!simple) {
        try bad_value(reply, "a collation must name a locale, and 'simple' is the only one implemented");
        return true;
    }
    return false;
}

fn transaction_step(
    ctx: *Context,
    msg: *wire.Message,
    reply: *wire.Reply,
    cmd: *const Command,
) !bool {
    const claim = ctx.txn.?;
    const s = claim.session;
    const starting = query.truthy(msg.body.get("startTransaction") orelse .null);

    if (cmd.transactional) {
        // The database check comes first and is not a transaction matter at
        // all: `commitTransaction` and `abortTransaction` may only be run
        // against `admin`, Unauthorized (13) otherwise, on a replica set where
        // no deployment check fires. It lived in the handler until the state
        // machine started answering before the handler runs -- which turned it
        // into a commit that answered `ok` on the wrong database.
        if (try wrong_transaction_db(msg, reply)) return true;
        const committing = std.mem.eql(u8, cmd.name, "commitTransaction");
        switch (s.txn_state) {
            .open => {
                if (committing) {
                    apply_transaction(ctx, s) catch |err| {
                        if (err == error.WriteConflict) {
                            // The transaction is dead, which is mongod's answer
                            // too: after a conflict, a later commit on the same
                            // number is NoSuchTransaction "has been aborted".
                            s.txn_state = .aborted;
                            ctx.engine.sessions.txn_clear(ctx.io, s);
                            try put_transient_error(
                                reply,
                                .write_conflict,
                                "WriteConflict",
                                "a document this transaction read was changed by another " ++
                                    "write before it committed",
                            );
                            return true;
                        }
                        // The transaction is over either way: what it buffered
                        // is either in the engine or gone, and neither leaves
                        // it open. Reported rather than swallowed -- a client
                        // told `ok` would believe its writes had landed.
                        s.txn_state = .aborted;
                        ctx.engine.sessions.txn_clear(ctx.io, s);
                        const text = try std.fmt.allocPrint(
                            reply.arena_alloc(),
                            "the transaction could not be applied: {s}",
                            .{@errorName(err)},
                        );
                        try reply.put_error(
                            @intFromEnum(ErrorCode.operation_failed),
                            "OperationFailed",
                            text,
                        );
                        return true;
                    };
                    // Durable before the client is told: the same rule every
                    // other acknowledged write here follows.
                    try ctx.engine.commit();
                }
                s.txn_state = if (committing) .committed else .aborted;
                s.txn_snapshot = 0;
                ctx.engine.sessions.txn_clear(ctx.io, s);
                try reply.put_ok();
            },
            .committed => if (committing) {
                // Idempotent on purpose: a retried commit is the shape the
                // whole retryable-write row is built on.
                try reply.put_ok();
            } else try txn_committed(reply, claim.number),
            .aborted => try txn_aborted(reply, claim.number),
            .none => try no_such_transaction(ctx, reply, msg, claim.number),
        }
        return true;
    }

    switch (s.txn_state) {
        .committed => {
            try txn_committed(reply, claim.number);
            return true;
        },
        .aborted => {
            try txn_aborted(reply, claim.number);
            return true;
        },
        .open => if (starting) {
            // mongod's sentence names sharding, which is not the reason here
            // and is the reason there; the code is what a driver reads.
            try reply.put_error(
                @intFromEnum(ErrorCode.conflicting_operation_in_progress),
                "ConflictingOperationInProgress",
                "Cannot start a transaction that is already running",
            );
            return true;
        },
        .none => if (!starting) {
            try no_such_transaction(ctx, reply, msg, claim.number);
            return true;
        } else {
            s.txn_state = .open;
            // **The snapshot is taken here, when the transaction opens.** Taking
            // it at the first read would be closer to mongod, which defers it,
            // but it would also mean two reads in one transaction could straddle
            // a commit -- and the transaction's *own* first write already fixes
            // what it must not see. Recorded in PLAN §6 as the narrower choice.
            s.txn_snapshot = ctx.engine.last_write_seq;
        },
    }

    // What runs inside a transaction, and what does not.
    //
    // `insert` buffers: the documents are held on the session and applied
    // together at commit, which is the only shape this engine can offer --
    // there is no undo, so a write that reached the slab could not be taken
    // back by `abortTransaction` (§3 of the review).
    //
    // Everything else is **refused**, and each refusal says what is missing
    // rather than pretending. A read inside a transaction owes a stable
    // snapshot this engine has no version chain to build; an update or a
    // delete owes the same snapshot to decide *which* documents it touches.
    // Answering either from committed state would be a transaction that reads
    // outside itself, which is not a weaker transaction but a different thing
    // wearing its name.
    // Adding a name here is a claim that the command's writes go through the
    // transaction's buffer. `findAndModify` was on this list once *without*
    // that being true -- it has its own write path, so inside a transaction it
    // wrote straight to the engine, answered `ok` and survived the abort. It is
    // back because its three write points now buffer; the list and the code
    // have to move together.
    const runs_in_txn = [_][]const u8{
        "insert",        "find",      "update",        "delete",
        "distinct",      "aggregate", "findAndModify", "create",
        "createIndexes",
        // A cursor opened inside a transaction is continued inside it --
        // measured, mongod allows this. It works here for a reason worth
        // naming: a transaction's `find` answers from a *snapshot* source
        // holding serialized documents, so the cursor is self-contained and
        // resuming it needs neither the buffer nor the slab.
        "getMore",
    };
    // **`count` is not on that list, and not because of anything missing
    // here.** mongod refuses it inside a transaction outright --
    // OperationNotSupportedInTransaction (263) -- and it is the *legacy* count:
    // a driver's `countDocuments` sends an aggregate, which is allowed. So the
    // compatible answer and the easy one point the same way for once, and the
    // view code written for it came back out.
    if (std.mem.eql(u8, cmd.name, "count")) {
        try reply.put_error(
            @intFromEnum(ErrorCode.operation_not_supported_in_transaction),
            "OperationNotSupportedInTransaction",
            "Cannot run 'count' in a multi-document transaction. Please see " ++
                "http://dochub.mongodb.org/core/transaction-count for a recommended alternative.",
        );
        return true;
    }
    for (runs_in_txn) |name| if (std.mem.eql(u8, cmd.name, name)) return false;
    // Everything else is refused with **mongod's own code for this class**,
    // 263, rather than the IllegalOperation this used to send. Measured: a
    // transaction refuses `ping`, `hello`, `listCollections`, `killCursors`,
    // `dropIndexes` and `collStats` with 263 too, so the code is not about DDL
    // -- it is "this command does not run in a transaction", and a client that
    // handles the class handles ours.
    //
    // One deliberate divergence inside it: mongod **allows `create`**. Here it
    // would take the catalog lock exclusively and apply at once, which is the
    // one lock a design built on deferring writes cannot defer (§2b called it a
    // divergence waiting to happen). Refusing is the honest answer; answering
    // `ok` for a namespace that exists whether or not the transaction commits
    // is not.
    return try not_in_transaction(reply, cmd.name);
}

/// Discard a `bool` a caller has no use for. `not_in_transaction` answers
/// "stop" to `transaction_step`, and a handler that calls it has already
/// stopped by returning.
fn void_from(_: bool) void {}

/// mongod's refusal for a command that has no meaning inside a transaction.
fn not_in_transaction(reply: *wire.Reply, name: []const u8) !bool {
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "Cannot run '{s}' in a multi-document transaction.",
        .{name},
    );
    try reply.put_error(
        @intFromEnum(ErrorCode.operation_not_supported_in_transaction),
        "OperationNotSupportedInTransaction",
        text,
    );
    return true;
}

/// Apply everything an open transaction buffered, under the collection locks
/// `Engine.LockSet` orders, or refuse the whole transaction.
///
/// This is where the all-or-nothing lives: the locks are taken together, every
/// buffered write is applied, and only then are they released. A failure part
/// way through is the one case this cannot make atomic yet -- the writes
/// already applied stay -- so it is reported as it is rather than as a clean
/// abort, and `tests/spec/transactions/` has the case.
fn apply_transaction(ctx: *Context, s: *session.Session) !void {
    // A transaction that wrote nothing has nothing to validate *for*: there is
    // no write whose correctness depended on what it read, so a document that
    // moved underneath changes no outcome. mongod commits these too -- it does
    // not validate reads at all -- so the cheap answer and the compatible one
    // agree here.
    if (s.txn_write_count == 0) return;
    var set = db.Engine.LockSet.init(ctx.engine, true);
    var it = s.txn_iter();
    while (it.next()) |e| try set.add(e.db, e.coll);

    try ctx.engine.lock_catalog(true);
    defer ctx.engine.unlock_catalog(true);
    // Create anything the transaction writes to before the set is acquired:
    // `acquire` skips a namespace that does not exist, and a buffered insert
    // into a new collection has to have one.
    var mk = s.txn_iter();
    while (mk.next()) |e| _ = try ctx.engine.get_or_create_collection(e.db, e.coll);

    try set.acquire();
    defer set.release();
    // Validate before applying anything, and under the locks: between the
    // check and the write nothing else may commit, which is what makes the
    // answer still true when the write lands. This is §5's optimistic half --
    // the transaction took no lock while it ran, so the proof that its
    // reasoning survived is here.
    var reads = s.read_iter();
    while (reads.next()) |e| {
        const now = ctx.engine.get_doc(e.db, e.coll, e.id);
        const unchanged = now != null and std.hash.XxHash3.hash(0, now.?) == e.hash;
        if (!unchanged) return error.WriteConflict;
    }
    var apply = s.txn_iter();
    while (apply.next()) |e| {
        switch (e.op) {
            .insert => {
                var doc = try bson.Document.parse(ctx.gpa, e.doc);
                defer doc.deinit();
                try ctx.engine.insert(e.db, e.coll, &doc, ctx.oid_gen);
            },
            .replace => {
                var doc = try bson.Document.parse(ctx.gpa, e.doc);
                defer doc.deinit();
                _ = try ctx.engine.replace(e.db, e.coll, &doc, ctx.oid_gen);
            },
            .remove => _ = try ctx.engine.remove_by_id_key(e.db, e.coll, e.id),
            // Already created by the loop above, which makes every namespace
            // the transaction touched exist before the locks are taken. This
            // arm is what makes a `create` with no writes still create.
            .create => {},
            .create_index => {
                var spec = try bson.Document.parse(ctx.gpa, e.doc);
                defer spec.deinit();
                _ = try ctx.engine.create_index(e.db, e.coll, &spec);
            },
        }
    }
}

fn txn_committed(reply: *wire.Reply, number: i64) !void {
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "Transaction with {{ txnNumber: {d} }} has been committed.",
        .{number},
    );
    return reply.put_error(
        @intFromEnum(ErrorCode.transaction_committed),
        "TransactionCommitted",
        text,
    );
}

/// A transaction error the driver is expected to retry the whole transaction
/// for. Measured: mongod attaches `errorLabels: ["TransientTransactionError"]`
/// to both WriteConflict and NoSuchTransaction, and that label is the whole
/// retry protocol -- without it a driver hands the error to the application
/// instead of running the transaction again.
///
/// It matters more here than there, because this server's conflict detection is
/// *stricter* than mongod's: it validates what a transaction read, where
/// mongod holds a snapshot and only conflicts write-against-write. A refusal
/// mongod would not have made is safe exactly as long as the driver retries it.
fn put_transient_error(
    reply: *wire.Reply,
    code: ErrorCode,
    name: []const u8,
    message: []const u8,
) !void {
    try reply.put_error(@intFromEnum(code), name, message);
    const labels = try reply.arena_alloc().alloc(bson.Value, 1);
    labels[0] = .{ .string = "TransientTransactionError" };
    try reply.put("errorLabels", .{ .array = labels });
}

fn txn_aborted(reply: *wire.Reply, number: i64) !void {
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "Transaction with {{ txnNumber: {d} }} has been aborted.",
        .{number},
    );
    return put_transient_error(reply, .no_such_transaction, "NoSuchTransaction", text);
}

fn no_such_transaction(ctx: *Context, reply: *wire.Reply, msg: *wire.Message, number: i64) !void {
    _ = ctx;
    var uuid: [36]u8 = undefined;
    if (try msg.lsid()) |id| write_uuid(&uuid, id) else @memset(&uuid, '0');
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "Given transaction number {d} does not match any in-progress transactions on session {s}.",
        .{ number, uuid },
    );
    return put_transient_error(reply, .no_such_transaction, "NoSuchTransaction", text);
}

/// Hand the session back. Idempotent, because dispatch's error path and its
/// success path both reach it.
fn end_retry(ctx: *Context) void {
    if (ctx.txn) |claim| {
        ctx.txn = null;
        ctx.engine.sessions.checkin(ctx.io, claim.session, now_ms(ctx));
    }
    const r = ctx.retry orelse return;
    ctx.retry = null;
    r.table.checkin(ctx.io, r.session, now_ms(ctx));
}

/// A session id as mongod prints one: the canonical 8-4-4-4-12 UUID.
fn write_uuid(out: *[36]u8, id: session.Id) void {
    const hex = "0123456789abcdef";
    var w: usize = 0;
    for (id, 0..) |b, i| {
        if (i == 4 or i == 6 or i == 8 or i == 10) {
            out[w] = '-';
            w += 1;
        }
        out[w] = hex[b >> 4];
        out[w + 1] = hex[b & 0x0f];
        w += 2;
    }
    assert(w == out.len);
}

// ---------------------------------------------------------------------------
// Handshake / administration
// ---------------------------------------------------------------------------

/// What mongod answers on a set that has never held an election past its
/// first: `ObjectId("7fffffff0000000000000001")`, measured. A driver pairs it
/// with `setVersion` to spot a primary that has been deposed and is still
/// answering, so a server that cannot be deposed answers the same one forever.
const election_id: [12]u8 = .{ 0x7f, 0xff, 0xff, 0xff } ++ .{0} ** 7 ++ .{0x01};

fn add_server_info(ctx: *Context, reply: *wire.Reply) !void {
    try reply.put("isWritablePrimary", .{ .bool = true });
    // The replica-set advertisement. Everything in this block is measured
    // against a single-node `rs0` on mongod 8.3.7, and what is *absent* from it
    // is the part worth reading: no `topologyVersion` (see the note at the
    // bottom of this function, which predates this and still decides it), no
    // `$clusterTime`/`operationTime` (the cluster clock is its own row, and
    // without them causal consistency stays off rather than being faked), and
    // no `lastWrite` (drivers use it for `maxStalenessSeconds`, which needs a
    // secondary to be stale against).
    if (ctx.repl_set) |name| {
        try reply.put("setName", .{ .string = name });
        try reply.put("setVersion", .{ .int32 = 1 });
        try reply.put("secondary", .{ .bool = false });
        const hosts = try reply.arena_alloc().alloc(bson.Value, 1);
        hosts[0] = .{ .string = ctx.me };
        try reply.put("hosts", .{ .array = hosts });
        try reply.put("primary", .{ .string = ctx.me });
        try reply.put("me", .{ .string = ctx.me });
        try reply.put("electionId", .{ .object_id = election_id });
    }
    try reply.put("maxBsonObjectSize", .{ .int32 = wire.max_bson_object_size });
    try reply.put("maxMessageSizeBytes", .{ .int32 = 48000000 });
    try reply.put("maxWriteBatchSize", .{ .int32 = 100000 });
    const now = std.Io.Timestamp.now(ctx.io, .real);
    try reply.put("localTime", .{ .datetime = now.toMilliseconds() });
    // The number the session table actually reaps at, not a second copy of it:
    // this is a promise about how long a retryable write stays deduplicated,
    // and a promise that outlived the behaviour would be worse than none.
    try reply.put("logicalSessionTimeoutMinutes", .{ .int32 = session.timeout_minutes });
    try reply.put("connectionId", .{ .int32 = @intCast(ctx.connection_id) });
    try reply.put("minWireVersion", .{ .int32 = 0 });
    // 9, because this server calls itself 4.4.0 in `buildInfo` and 4.4 is
    // wire 9. Reporting 8 was reporting 4.2, and a driver believes the wire
    // version over the string: it refused client-side to send `hint` on an
    // unacknowledged delete or findAndModify (ten spec cases), and withheld
    // `comment` from getMore, listCollections and listDatabases. Both are
    // things this engine handles.
    try reply.put("maxWireVersion", .{ .int32 = 9 });
    try reply.put("readOnly", .{ .bool = false });

    // Deliberately no `topologyVersion`. A driver treats its presence as
    // "this server supports the streaming (awaitable) hello protocol" and
    // switches monitoring to an exhaust hello: it sends one hello with
    // maxAwaitTimeMS and the OP_MSG exhaustAllowed flag, then expects a
    // stream of unsolicited replies each carrying moreToCome. We answer
    // once with moreToCome clear and go back to reading, so the driver
    // fails the heartbeat ("Server ended moreToCome unexpectedly"), drops
    // the connection and resets its pool — a connect/disconnect loop once
    // per heartbeat, which is what MongoDB Compass showed. Omitting the
    // field keeps monitoring on the polling path, which we do implement.
    //
    // This is the whole of the mechanism, and it does not depend on the wire
    // version: `useStreamingProtocol` (driver lib/sdam/monitor.js:154) polls
    // whenever `topologyVersion` is absent, whatever else the handshake said.
    // Checked when maxWireVersion went to 9 above, since the old comment here
    // leaned on 8 as a second line of defence that never existed.
}

fn cmd_hello(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    try add_server_info(ctx, reply);
    try negotiate_compression(ctx, msg, reply);
    try reply.put_ok();
}

/// The handshake's compression half. A client offers a list; the reply names the
/// intersection with what this server can actually *produce*, and the connection
/// remembers it.
///
/// Answering with something this server cannot compress a reply in would be the
/// worst kind of agreement: the client would send OP_COMPRESSED and get an error
/// per command. So the intersection is computed against `Compressor.from_name`,
/// which is the same function the framing uses -- one list, not two that drift.
fn negotiate_compression(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const offered = switch (msg.body.get("compression") orelse return) {
        .array => |a| a,
        else => return,
    };
    var agreed: std.ArrayListUnmanaged(bson.Value) = .empty;
    for (offered) |v| {
        const name = str_arg(v) orelse continue;
        const codec = wire.Compressor.from_name(name) orelse continue;
        // `noop` is a real MongoDB compressor and a useless one: agreeing to it
        // would wrap every message for nothing. It is recognised so a client that
        // offers only it gets an honest empty list rather than a mismatch.
        if (codec == .noop) continue;
        if (ctx.compressor == null) ctx.compressor = codec;
        try agreed.append(reply.arena_alloc(), .{ .string = try reply.arena_alloc().dupe(u8, name) });
    }
    // Always present when the client asked, even empty: an absent field and an
    // empty list mean the same thing to a driver, and the empty one says the
    // negotiation happened.
    try reply.put("compression", .{ .array = agreed.items });
}

fn cmd_is_master(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    try add_server_info(ctx, reply);
    try negotiate_compression(ctx, msg, reply);
    try reply.put("ismaster", .{ .bool = true });
    try reply.put("helloOk", .{ .bool = true });
    try reply.put_ok();
}

/// `replSetGetStatus` and `replSetGetConfig`.
///
/// **These answer truthfully for a set of one**, which is P0's decision made
/// concrete: everything the advertisement implies and this server *can* deliver
/// is delivered rather than qualified in a README a driver never reads. A
/// single-node set has one member, that member is the primary, and its state is
/// 1 -- there is nothing approximate about any of it, and mongod on the same
/// configuration answers the same three facts.
///
/// What is deliberately *not* here is anything that would need an oplog:
/// `optimes`, `lastHeartbeat`, `syncSourceHost`, `electionCandidateMetrics`. A
/// monitoring tool reading a zero from a fabricated `optime` would report no
/// replication lag, which is the silent wrong answer A6 forbids -- so the fields
/// are absent and a client that needs them sees they are missing.
fn cmd_repl_set_status(ctx: *Context, _: *wire.Message, reply: *wire.Reply) !void {
    const name = ctx.repl_set orelse return not_running_with_repl_set(reply);
    const arena = reply.arena_alloc();
    try reply.put("set", .{ .string = name });
    const now = std.Io.Timestamp.now(ctx.io, .real);
    try reply.put("date", .{ .datetime = now.toMilliseconds() });
    // 1 is PRIMARY. The one member of a one-member set is always it.
    try reply.put("myState", .{ .int32 = 1 });
    try reply.put("term", .{ .int64 = 1 });
    const member = try arena.alloc(bson.Pair, 6);
    member[0] = .{ .key = "_id", .value = .{ .int32 = 0 } };
    member[1] = .{ .key = "name", .value = .{ .string = ctx.me } };
    member[2] = .{ .key = "health", .value = .{ .double = 1 } };
    member[3] = .{ .key = "state", .value = .{ .int32 = 1 } };
    member[4] = .{ .key = "stateStr", .value = .{ .string = "PRIMARY" } };
    member[5] = .{ .key = "self", .value = .{ .bool = true } };
    const members = try arena.alloc(bson.Value, 1);
    members[0] = .{ .doc = member };
    try reply.put("members", .{ .array = members });
    try reply.put_ok();
}

fn cmd_repl_set_config(ctx: *Context, _: *wire.Message, reply: *wire.Reply) !void {
    const name = ctx.repl_set orelse return not_running_with_repl_set(reply);
    try reply.put("config", .{ .doc = try repl_set_config(reply.arena_alloc(), name, ctx.me) });
    try reply.put_ok();
}

/// The configuration document, which is also what `local.system.replset` holds.
/// One place, because a client may read it either way and the two disagreeing
/// would be worse than either being wrong.
fn repl_set_config(arena: std.mem.Allocator, name: []const u8, me: []const u8) ![]const bson.Pair {
    const member = try arena.alloc(bson.Pair, 2);
    member[0] = .{ .key = "_id", .value = .{ .int32 = 0 } };
    member[1] = .{ .key = "host", .value = .{ .string = me } };
    const members = try arena.alloc(bson.Value, 1);
    members[0] = .{ .doc = member };
    const config = try arena.alloc(bson.Pair, 3);
    config[0] = .{ .key = "_id", .value = .{ .string = name } };
    config[1] = .{ .key = "version", .value = .{ .int32 = 1 } };
    config[2] = .{ .key = "members", .value = .{ .array = members } };
    return config;
}

/// Measured from a standalone mongod: code 76, and the sentence names the flag.
fn not_running_with_repl_set(reply: *wire.Reply) !void {
    try reply.put_error(76, "NotYetInitialized", "not running with --replSet");
}

fn cmd_ping(_: *Context, _: *wire.Message, reply: *wire.Reply) !void {
    try reply.put_ok();
}

/// The message a standalone gives for the whole transaction surface.
const not_a_replica_set_txn = "Transaction numbers are only allowed on a replica set member or mongos";

/// `commitTransaction` and `abortTransaction`, which a standalone has but
/// cannot run. Both answered CommandNotFound here until now, which is a
/// different claim: that this server has never heard of transactions, rather
/// than that this deployment cannot hold one. A driver's retry logic reads the
/// two differently, and mongod says the second.
///
/// The answer is *uniform*, which is the part worth measuring rather than
/// assuming. Against mongod 8.3.7 it is IllegalOperation for every combination
/// of database (`admin` or not), `txnNumber` (absent, long, int, double, even
/// a string, where `insert` would answer TypeMismatch), `autocommit`,
/// `startTransaction` and `writeConcern`. Everything past the session id is
/// short-circuited, so `reject_txn_fields` steps aside for these two and lets
/// this handler answer -- see the note there.
/// `commitTransaction` and `abortTransaction`.
///
/// The state transition happens in `transaction_step`, before any lock and
/// while the session is claimed; by the time this runs the reply is written
/// and this is only reached when the command carried no transaction at all --
/// which is the database check below, and then the same NoSuchTransaction a
/// commit for an unknown number gets.
/// `commitTransaction` and `abortTransaction` are admin-database commands.
/// Measured on a replica set: Unauthorized (13) anywhere else, whatever
/// transaction state the session is in.
fn wrong_transaction_db(msg: *wire.Message, reply: *wire.Reply) !bool {
    const db_name = msg.db_name() orelse "";
    if (std.mem.eql(u8, db_name, "admin")) return false;
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "{s} may only be run against the admin database.",
        .{msg.command_name()},
    );
    try reply.put_error(@intFromEnum(ErrorCode.unauthorized), "Unauthorized", text);
    return true;
}

fn cmd_transaction_control(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    // The database check comes first, and it is not a deployment matter at all.
    // A standalone answered these with the not-a-replica-set refusal whatever
    // database they arrived on, which hid the fact that mongod refuses them for
    // the *database* as well -- Unauthorized (13), on a replica set, where the
    // deployment check no longer fires. Found by re-recording the concerns
    // corpus against a replica set, which is exactly what re-recording is for.
    if (try wrong_transaction_db(msg, reply)) return;
    // `transaction_step` never ran, which means no `txnNumber` reached it --
    // and that is its own answer. Measured: a commit carrying a number that
    // names no transaction is NoSuchTransaction (251), and a commit carrying
    // no number at all is CommandFailed (125). The two are worth keeping
    // apart: the first says the transaction is gone, the second says the
    // client never named one.
    _ = ctx;
    return reply.put_error(
        @intFromEnum(ErrorCode.command_failed),
        "CommandFailed",
        try std.fmt.allocPrint(
            reply.arena_alloc(),
            "{s} must be run within a transaction",
            .{msg.command_name()},
        ),
    );
}

/// This server's own version, beside the MongoDB one it reports.
///
/// `version` has to stay MongoDB's: drivers gate features on it, and 4.4.0 is
/// the wire behaviour this server implements. That leaves nothing in a
/// `buildInfo` reply saying *which build of this database* answered, which a
/// bug report needs and a release needs more. Kept in step with
/// `build.zig.zon` by hand -- there is one caller and one place to change.
pub const multifora_version = "0.0.1";

fn cmd_build_info(_: *Context, _: *wire.Message, reply: *wire.Reply) !void {
    try reply.put("version", .{ .string = "4.4.0" });
    try reply.put("gitVersion", .{ .string = "multiforadb" });
    try reply.put("multiforadbVersion", .{ .string = multifora_version });
    try reply.put("versionArray", .{ .array = try int_array(reply, &.{ 4, 4, 0, 0 }) });
    try reply.put("openssl", .{ .doc = &.{} });
    try reply.put("loaderFlags", .{ .string = "" });
    try reply.put("compilerInfo", .{ .string = "zig 0.16.0" });
    try reply.put("allocator", .{ .string = "system" });
    try reply.put("javascriptEngine", .{ .string = "none" });
    try reply.put("bits", .{ .int32 = 64 });
    try reply.put("debug", .{ .bool = false });
    try reply.put("maxBsonObjectSize", .{ .int32 = wire.max_bson_object_size });
    try reply.put("storageEngines", .{ .array = try str_array(reply, &.{"wiredTiger"}) });
    try reply.put_ok();
}

fn cmd_get_parameter(_: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    // mongosh probes featureCompatibilityVersion; respond per requested key.
    const params = doc_arg(msg.body.get("getParameter")) orelse
        return invalid_arg(reply, "getParameter requires a document");
    if (bson.get_pair(params, "featureCompatibilityVersion") == null) {
        return invalid_arg(reply, "no option found to get");
    }
    const fcv = try reply.arena_alloc().alloc(bson.Pair, 1);
    fcv[0] = .{ .key = "version", .value = .{ .string = "4.4" } };
    try reply.put("featureCompatibilityVersion", .{ .doc = fcv });
    try reply.put_ok();
}

fn cmd_whatsmyuri(ctx: *Context, _: *wire.Message, reply: *wire.Reply) !void {
    try reply.put("you", .{ .string = ctx.client_desc });
    try reply.put_ok();
}

fn cmd_host_info(ctx: *Context, _: *wire.Message, reply: *wire.Reply) !void {
    const now = std.Io.Timestamp.now(ctx.io, .real);
    const cpu_count: usize = std.Thread.getCpuCount() catch 1;

    const system = try reply.arena_alloc().alloc(bson.Pair, 6);
    system[0] = .{ .key = "currentTime", .value = .{ .datetime = now.toMilliseconds() } };
    system[1] = .{ .key = "hostname", .value = .{ .string = "localhost" } };
    system[2] = .{ .key = "cpuAddrSize", .value = .{ .int32 = 64 } };
    system[3] = .{ .key = "memSizeMB", .value = .{ .int32 = 0 } };
    system[4] = .{ .key = "numCores", .value = .{ .int32 = @intCast(cpu_count) } };
    system[5] = .{ .key = "cpuArch", .value = .{ .string = @tagName(builtin.cpu.arch) } };
    try reply.put("system", .{ .doc = system });

    const os = try reply.arena_alloc().alloc(bson.Pair, 3);
    os[0] = .{ .key = "type", .value = .{ .string = @tagName(builtin.os.tag) } };
    os[1] = .{ .key = "name", .value = .{ .string = @tagName(builtin.os.tag) } };
    os[2] = .{ .key = "version", .value = .{ .string = "unknown" } };
    try reply.put("os", .{ .doc = os });

    try reply.put("extra", .{ .doc = &.{} });
    try reply.put_ok();
}

fn cmd_get_cmd_line_opts(_: *Context, _: *wire.Message, reply: *wire.Reply) !void {
    const argv = try reply.arena_alloc().alloc(bson.Pair, 2);
    argv[0] = .{ .key = "dbpath", .value = .{ .string = "multiforadb.log" } };
    argv[1] = .{ .key = "port", .value = .{ .int32 = 27017 } };
    try reply.put("argv", .{ .array = &.{} });
    try reply.put("parsed", .{ .doc = argv });
    try reply.put_ok();
}

fn cmd_server_status(ctx: *Context, _: *wire.Message, reply: *wire.Reply) !void {
    const now = std.Io.Timestamp.now(ctx.io, .real);
    const uptime: i64 = std.Io.Timestamp.durationTo(ctx.server_start, now).toSeconds();

    try reply.put("host", .{ .string = "localhost" });
    try reply.put("version", .{ .string = "4.4.0" });
    try reply.put("process", .{ .string = "mongod" });
    try reply.put("uptime", .{ .double = @floatFromInt(uptime) });
    try reply.put("localTime", .{ .datetime = now.toMilliseconds() });
    const connections = try reply.arena_alloc().alloc(bson.Pair, 1);
    connections[0] = .{ .key = "current", .value = .{ .int32 = @intCast(ctx.connection_id) } };
    try reply.put("connections", .{ .doc = connections });

    // Not a MongoDB section, and named so nobody mistakes it for one. It is
    // what the churn gate reads: a steady-state size ratio can look healthy
    // while reclamation does nothing at all -- the file grows, a rebuild
    // periodically halves it, and the average comes out respectable.
    // `reclaimedBytes` rising while `allocTail` stays put is the shape that
    // says the free list is carrying the workload, and no ratio shows that.
    const s = ctx.engine.slab_stats();
    const mf = try reply.arena_alloc().alloc(bson.Pair, 10);
    mf[0] = .{ .key = "liveBytes", .value = .{ .int64 = @intCast(s.live_bytes) } };
    mf[1] = .{ .key = "deadBytes", .value = .{ .int64 = @intCast(s.dead_bytes) } };
    mf[2] = .{ .key = "slabBytes", .value = .{ .int64 = @intCast(s.slab_bytes) } };
    mf[3] = .{ .key = "reclaimedBytes", .value = .{ .int64 = @intCast(s.reclaimed_bytes) } };
    mf[4] = .{ .key = "slabRuns", .value = .{ .int64 = @intCast(s.slab_runs) } };
    mf[5] = .{ .key = "freeReadyBytes", .value = .{ .int64 = @intCast(s.free_ready_bytes) } };
    mf[6] = .{ .key = "allocTailBytes", .value = .{ .int64 = @intCast(s.alloc_tail_bytes) } };
    mf[7] = .{ .key = "compactions", .value = .{ .int64 = @intCast(s.compactions) } };
    // **Who is holding reclamation still.** A snapshot pins the slab windows a
    // version it may read lives in, so a transaction nobody commits makes every
    // other write cost file: measured at 2000 documents rewritten eight times,
    // +66.9 MB with one open against +9.6 MB with none. That is the failure a
    // benchmark never sees and an operator always does, so it is a number here
    // rather than a paragraph in a document nobody reads at 3am.
    const oldest = ctx.engine.sessions.oldest_snapshot(ctx.io);
    mf[8] = .{ .key = "reclamationHeld", .value = .{ .bool = oldest != null } };
    mf[9] = .{
        .key = "oldestSnapshotWritesBehind",
        .value = .{ .int64 = if (oldest) |at| @intCast(ctx.engine.last_write_seq -| at) else 0 },
    };
    try reply.put("multifora", .{ .doc = mf });
    try reply.put_ok();
}

// ---------------------------------------------------------------------------
// Sessions
//
// This server keeps no session registry, and that is a decision rather than an
// omission: a session here would own nothing. There are no transactions to
// scope, no cursors that outlive their connection differently because of one,
// and no retryable writes -- a driver disables those for a standalone. A
// registry would be a mutex on the dispatch path guarding state nothing reads.
// M4 gets to design it, when the transaction state machine says what it needs.
//
// What is *not* optional is telling the truth about the fields a driver sends
// anyway. `lsid` rides on every acknowledged command already, because
// `add_server_info` advertises `logicalSessionTimeoutMinutes`. Accepting it and
// doing nothing is honest -- there is nothing to do. Accepting `txnNumber` and
// doing nothing is not: it would run a transactional write non-transactionally
// and answer ok, and the client would only find out at `commitTransaction`,
// long after the data was on disk.
// ---------------------------------------------------------------------------

/// mongod's name for a binary subtype, for the one message that quotes it.
fn subtype_name(subtype: u8) []const u8 {
    return switch (subtype) {
        0x00 => "general",
        0x01 => "function",
        0x02 => "binary",
        0x03 => "uuid_old",
        0x04 => "UUID",
        0x05 => "MD5",
        0x06 => "encrypt",
        else => "unknown",
    };
}

/// The first `lsid` field this server does not know, for the message that has
/// to name it. Walked again on the error path only, so that `Message.lsid`
/// stays a yes-or-no answer.
fn unknown_lsid_field(msg: *wire.Message) []const u8 {
    const doc = switch (msg.body.get("lsid") orelse return "?") {
        .doc => |d| d,
        else => return "?",
    };
    for (doc) |pair| {
        const known = std.mem.eql(u8, pair.key, "id") or std.mem.eql(u8, pair.key, "uid") or
            std.mem.eql(u8, pair.key, "txnNumber") or std.mem.eql(u8, pair.key, "txnUUID");
        if (!known) return pair.key;
    }
    return "?";
}

/// Writes the reply for a malformed `lsid` and answers whether it did.
fn reject_bad_lsid(msg: *wire.Message, reply: *wire.Reply, cmd: []const u8) !bool {
    _ = msg.lsid() catch |err| {
        const arena = reply.arena_alloc();
        const text = switch (err) {
            error.LsidNotDocument => try std.fmt.allocPrint(
                arena,
                "BSON field '{s}.lsid' is the wrong type '{s}', expected type 'object'",
                .{ cmd, msg.body.get("lsid").?.type_name() },
            ),
            error.LsidIdMissing => try std.fmt.allocPrint(
                arena,
                "BSON field '{s}.lsid.id' is missing but a required field",
                .{cmd},
            ),
            error.LsidIdNotBinary => try std.fmt.allocPrint(
                arena,
                "BSON field '{s}.lsid.id' is the wrong type '{s}', expected type 'binData'",
                .{ cmd, bson.get_pair(msg.body.get("lsid").?.doc, "id").?.type_name() },
            ),
            error.LsidIdNotUuid => try std.fmt.allocPrint(
                arena,
                "BSON field '{s}.lsid.id' is the wrong binData type '{s}', expected type 'UUID'",
                .{ cmd, subtype_name(bson.get_pair(msg.body.get("lsid").?.doc, "id").?.binary.subtype) },
            ),
            error.LsidUnknownField => try std.fmt.allocPrint(
                arena,
                "BSON field '{s}.lsid.{s}' is an unknown field.",
                .{ cmd, unknown_lsid_field(msg) },
            ),
            else => "",
        };
        switch (err) {
            error.LsidNotDocument, error.LsidIdNotBinary, error.LsidIdNotUuid => try reply.put_error(
                @intFromEnum(ErrorCode.type_mismatch),
                "TypeMismatch",
                text,
            ),
            error.LsidIdMissing => try reply.put_error(
                @intFromEnum(ErrorCode.idl_failed_to_parse),
                "IDLFailedToParse",
                text,
            ),
            error.LsidUnknownField => try reply.put_error(
                @intFromEnum(ErrorCode.idl_unknown_field),
                "IDLUnknownField",
                text,
            ),
            error.LsidIdWrongLength => try reply.put_error(
                @intFromEnum(ErrorCode.invalid_uuid),
                "InvalidUUID",
                "uuid must be a 16-byte binary field with UUID (4) subtype",
            ),
            error.LsidTxnNumberWithoutTxnUuid => try invalid_arg(
                reply,
                "Cannot specify txnNumber in lsid without specifying txnUUID",
            ),
            error.LsidInternalSession => try invalid_arg(
                reply,
                "Internal sessions are not supported outside of transactions",
            ),
        }
        return true;
    };
    return false;
}

/// Writes the reply for a transaction field this server cannot honour, and
/// answers whether it did.
///
/// Refusing rather than ignoring is the whole point. A driver that is told
/// `ok` for a write carrying a `txnNumber` has been told the write is part of
/// a transaction; it is not, it is already durable, and the first the client
/// hears of it is a failing `commitTransaction`. The order of the checks and
/// every message below are mongod 8.3.7's, measured.
fn reject_txn_fields(msg: *wire.Message, reply: *wire.Reply, cmd: *const Command) !bool {
    // The two transaction commands answer IllegalOperation whatever they carry,
    // and their handler is where that lives. Measured: a `txnNumber: "7"` on
    // `commitTransaction` is IllegalOperation, where the same field on `insert`
    // is TypeMismatch -- so these checks are not merely redundant here, they
    // would give the wrong answer. The `lsid` checks above still apply, also
    // measured: a malformed session id on `commitTransaction` is answered as a
    // malformed session id, not as a missing replica set.
    // This used to return early for `commitTransaction`/`abortTransaction`,
    // on the grounds that their answer was uniform whatever they carried.
    // That was measured against a *standalone*, where the not-a-replica-set
    // refusal fired before any shape check could matter. Re-measured against a
    // replica set now that this server has transactions, the shape checks
    // below are exactly what these two answer with: a `txnNumber` of the wrong
    // type is TypeMismatch (14) here as on `insert`, and `autocommit` without
    // a number is InvalidOptions (72).
    const txn_number = msg.body.get("txnNumber");
    if (msg.body.get("startTransaction") != null and msg.body.get("autocommit") == null) {
        try invalid_arg(reply, "'startTransaction' field requires 'autocommit' field to also be specified");
        return true;
    }
    if (msg.body.get("autocommit") != null and txn_number == null) {
        try invalid_arg(reply, "'autocommit' field requires a transaction number to also be specified");
        return true;
    }
    const n = txn_number orelse return false;
    // A long, and only a long. This accepted `.int32` as well until the
    // concerns corpus sent one by accident -- plain JSON has no syntax for a
    // long, so `txnNumber: 5` reached the driver as an int32 and mongod
    // answered TypeMismatch where this answered IllegalOperation. Measured
    // since: int32, double and non-integral double are all TypeMismatch, and
    // only an int64 gets as far as the standalone refusal. M1 checked this
    // with a long and never with anything else.
    if (n != .int64) {
        const text = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "BSON field '{s}.txnNumber' is the wrong type '{s}', expected type 'long'",
            .{ cmd.name, n.type_name() },
        );
        try reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
        return true;
    }
    if (msg.body.get("lsid") == null) {
        try invalid_arg(reply, "Transaction number requires a session ID to also be specified");
        return true;
    }
    // `autocommit` beside a transaction number is a multi-document transaction,
    // and this server now has a state machine for one: `begin_retry` claims the
    // session and `transaction_step` decides what the command means. The
    // refusal that used to live here -- the standalone's "transaction numbers
    // are only allowed on a replica set member" -- outlived the advertisement
    // that made it false by a milestone.
    if (msg.body.get("autocommit") != null) return false;
    // A transaction number on one of the four writes is a retryable write, and
    // this server now honours it -- dispatch checks the session out and the
    // handler replays or records. Everything else keeps a refusal, and it is
    // mongod's own rather than the standalone one: a `find` carrying a
    // transaction number is wrong on every deployment, not just this one.
    if (cmd.retryable) return false;
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "txnNumber may only be provided for multi-document transactions and retryable " ++
            "write commands. autocommit:false was not provided, and {s} is not a retryable " ++
            "write command.",
        .{cmd.name},
    );
    try reply.put_error(
        @intFromEnum(ErrorCode.not_a_retryable_write_command),
        "NotARetryableWriteCommand",
        text,
    );
    return true;
}

/// The five levels mongod's `readConcern.level` enumeration admits. The
/// spelling is the wire spelling; nothing here is stored.
const ReadLevel = enum { local, majority, available, linearizable, snapshot };

/// Judges `readConcern` and answers whether it wrote an error reply.
///
/// This server honours exactly one level, `local`, because it is one node with
/// one copy of the data and no oplog -- every other level is a promise about
/// replication. Until now all five were accepted and discarded, so a client
/// asking for `snapshot` was told it got a snapshot. That is the M2 class of
/// lie rather than a missing feature, and it is removed the same way: answer
/// what the real server answers.
///
/// The order below is mongod's and was measured, because it is not the order
/// the rules suggest. *Shape* first (is it a document, are the fields known,
/// is the level one of the five), then the *per-command support table*, then
/// the *deployment*. That is why `count` refuses `snapshot` with
/// InvalidOptions and `find` refuses it with NotAReplicaSet: `count` never
/// supported the level, so the second question answers before the third is
/// asked.
/// Fold a client's `$clusterTime` into this server's, or refuse it.
///
/// Accepted from any client and unsigned, which is what mongod does without a
/// key server -- and measured: gossiping +1 s, +10 s, +60 s, +600 s and
/// +3600 s all moved the clock, and only +400 days was refused. So the bound is
/// not an authorization check, and this is not the place a signature would be
/// verified if there were one.
///
/// A malformed `$clusterTime` is ignored rather than refused: it is an envelope
/// a proxy or an older client may attach, and mongod does not fail a command
/// over one.
fn take_gossiped_time(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !bool {
    const gossip = switch (msg.body.get("$clusterTime") orelse return false) {
        .doc => |d| d,
        else => return false,
    };
    const t = switch (bson.get_pair(gossip, "clusterTime") orelse return false) {
        .timestamp => |v| v,
        else => return false,
    };
    ctx.engine.clock.gossip(ctx.io, t, wall_secs(ctx)) catch {
        try reply.put_error(
            @intFromEnum(ErrorCode.cluster_time_fails_rate_limiter),
            "ClusterTimeFailsRateLimiter",
            "Cache Reader No keys found for HMAC that is valid for time",
        );
        return true;
    };
    return false;
}

fn wall_secs(ctx: *Context) u32 {
    const ms = std.Io.Timestamp.now(ctx.io, .real).toMilliseconds();
    return if (ms <= 0) 0 else @intCast(@divFloor(ms, 1000));
}

/// The two fields every reply carries on a replica set and none carries on a
/// standalone, measured -- including on error replies, which is why this is
/// called from one place at the end of dispatch rather than from each handler.
///
/// The signature is the unauthenticated one mongod itself sends: twenty zero
/// bytes and `keyId: 0`. Reproducing it is not faking a signature; it becomes
/// real only with a key server, which this project does not have.
/// `atClusterTime`: the instant a `readConcern: "snapshot"` read was served as
/// of. From the envelope rather than the handlers, like the cluster time beside
/// it -- and in two places, because mongod puts it *inside* the cursor for
/// `find` and `aggregate` and at the top level for `distinct`. Measured; there
/// is no reading of the documentation that produces that split.
fn add_at_cluster_time(ctx: *Context, reply: *wire.Reply) !void {
    const snap = ctx.read_snapshot orelse return;
    if (snap.at == 0) return;
    // Never beside a refusal: a command that failed for its own reasons served
    // no read, so there is no instant it was served as of.
    if (bson.get_pair(reply.pairs.items, "code") != null) return;
    if (bson.get_pair(reply.pairs.items, "cursor")) |cur| {
        if (cur != .doc) return;
        if (bson.get_pair(cur.doc, "atClusterTime") != null) return;
        const grown = try reply.arena_alloc().alloc(bson.Pair, cur.doc.len + 1);
        @memcpy(grown[0..cur.doc.len], cur.doc);
        grown[cur.doc.len] = .{ .key = "atClusterTime", .value = .{ .timestamp = snap.at } };
        for (reply.pairs.items) |*p| {
            if (std.mem.eql(u8, p.key, "cursor")) p.value = .{ .doc = grown };
        }
        return;
    }
    if (bson.get_pair(reply.pairs.items, "values") != null) {
        try reply.put("atClusterTime", .{ .timestamp = snap.at });
    }
}

pub fn add_cluster_time(ctx: *Context, reply: *wire.Reply) !void {
    if (ctx.repl_set == null) return;
    const now = ctx.engine.clock.read(ctx.io);
    if (now == 0) return;
    try reply.put("operationTime", .{ .timestamp = now });
    const sig = try reply.arena_alloc().alloc(bson.Pair, 2);
    sig[0] = .{ .key = "hash", .value = .{ .binary = .{ .subtype = 0, .data = &(.{0} ** 20) } } };
    sig[1] = .{ .key = "keyId", .value = .{ .int64 = 0 } };
    const ct = try reply.arena_alloc().alloc(bson.Pair, 2);
    ct[0] = .{ .key = "clusterTime", .value = .{ .timestamp = now } };
    ct[1] = .{ .key = "signature", .value = .{ .doc = sig } };
    try reply.put("$clusterTime", .{ .doc = ct });
}

/// Judge an `afterClusterTime`, which is the whole of causal consistency on a
/// single node.
///
/// **Nothing waits here, and that is measured rather than simplified.** mongod
/// on a primary refuses a timestamp it has not reached, at 0 ms and one second
/// ahead, before it so much as looks at `maxTimeMS`. There is nothing for a
/// primary to catch up to -- the primary is the clock -- and waiting is a
/// secondary's problem that a single-node set does not have.
///
/// This engine satisfies the *guarantee* without any of it: a write is
/// published before it is acknowledged (`db.zig:5`) and there is one node, so a
/// read that begins after an acknowledged write already sees it. What is left
/// is the comparison.
fn judge_after_cluster_time(
    ctx: *Context,
    reply: *wire.Reply,
    level: ?ReadLevel,
    after: ?clock.Time,
) !bool {
    const want = after orelse return false;
    // A deployment with no clock of its own has nothing to compare against.
    // Measured: a standalone refuses this outright, while still accepting a
    // gossiped `$clusterTime` -- the two halves are independent.
    if (ctx.repl_set == null) {
        try reply.put_error(
            @intFromEnum(ErrorCode.illegal_operation),
            "IllegalOperation",
            "Cannot specify afterClusterTime readConcern without replication enabled",
        );
        return true;
    }
    if (level) |lvl| {
        if (lvl != .local and lvl != .majority and lvl != .snapshot) {
            try invalid_arg(
                reply,
                "afterClusterTime field can be set only if level is equal to majority, " ++
                    "local, or snapshot",
            );
            return true;
        }
    }
    const now = ctx.engine.clock.read(ctx.io);
    if (want > now) {
        const text = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "readConcern afterClusterTime value must not be greater than the current " ++
                "clusterTime. Requested clusterTime: {{ ts: Timestamp({d}, {d}) }}; " ++
                "current clusterTime: {{ ts: Timestamp({d}, {d}) }}",
            .{ clock.secs_of(want), clock.ordinal_of(want), clock.secs_of(now), clock.ordinal_of(now) },
        );
        try invalid_arg(reply, text);
        return true;
    }
    return false;
}

fn reject_bad_read_concern(
    ctx: *Context,
    msg: *wire.Message,
    reply: *wire.Reply,
    cmd: *const Command,
) !bool {
    const rc = msg.body.get("readConcern") orelse return false;

    const pairs = switch (rc) {
        .doc => |d| d,
        else => {
            // `find` names an IDL request type here and every other command
            // names itself. Reproduced rather than tidied, for the reason the
            // `endSessionsFromClient` comment gives: a field path that differs
            // from the real server's is worse than an odd one.
            const owner = if (std.mem.eql(u8, cmd.name, "find")) "FindCommandRequest" else cmd.name;
            const field = try std.fmt.allocPrint(reply.arena_alloc(), "{s}.readConcern", .{owner});
            try wrong_type_dynamic(reply, field, rc, "object");
            return true;
        },
    };

    var level: ?ReadLevel = null;
    var after: ?clock.Time = null;
    if (try reject_bad_read_concern_shape(pairs, reply, &level, &after)) return true;
    if (try judge_after_cluster_time(ctx, reply, level, after)) return true;

    // An empty `readConcern` names no level, so it claims nothing and is
    // accepted everywhere -- measured, including on commands that support no
    // level but `local`.
    const want = level orelse return false;
    // The verdict used to be skipped for `commitTransaction`/`abortTransaction`
    // -- they refused whatever they carried, so what the concern said could not
    // matter. It matters now: measured against a replica set, `commit` accepts
    // only `local` and `abort` accepts the three a transaction can be opened
    // with, which is a difference between the two that only measuring them side
    // by side would produce.
    if (want == .local) return false;

    const supported = switch (cmd.read_concerns) {
        .local_only => false,
        .no_snapshot => want != .snapshot,
        .transaction_levels => want == .majority or want == .snapshot,
        .all => true,
    };
    if (!supported) {
        const text = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "Command {s} does not support {{ readConcern: {{ level: \"{s}\", " ++
                "provenance: \"clientSupplied\" }} }} :: caused by :: " ++
                "read concern {s} not supported",
            .{ cmd.name, @tagName(want), @tagName(want) },
        );
        try invalid_arg(reply, text);
        return true;
    }

    // Supported by the command, and unavailable here.
    //
    // `linearizable` left this branch when the advertisement landed: on a set
    // whose primary cannot be deposed it is trivially satisfiable, and a server
    // calling itself a replica set has no business answering NotAReplicaSet to
    // it. Measured -- a real single-node set accepts it.
    //
    // `snapshot` stays, and stays as a **refusal to fix** rather than a gap: it
    // needs MVCC, which this engine does not have, and accepting it would serve
    // a non-snapshot read under a name that promises one. That is the lie M4's
    // review would not ship for transactions, and it is the same lie here.
    // `majority` and `available` are in neither branch: on one node they mean
    // what `local` means, and mongod accepts both rather than pretending.
    // `snapshot` used to be refused here, and the refusal was right for as long
    // as it was true: accepting it would have served an ordinary read under a
    // name that promises a point in time. There is a point in time now -- the
    // version index (`docs/M4_5_MVCC_DESIGN_REVIEW.md`) -- so the level is
    // accepted, and what it promises is kept: the snapshot is taken here and
    // carried on the cursor, so every batch of a `getMore` comes from the same
    // instant. What it does *not* promise is a point in time of the client's
    // choosing: `atClusterTime` is still refused above, and a snapshot older
    // than the retained history answers SnapshotTooOld rather than the present.
    if (want == .snapshot) {
        ctx.read_snapshot = .{
            .seq = ctx.engine.last_write_seq,
            .at = ctx.engine.clock.read(ctx.io),
            .db = msg.db_name() orelse "",
            .coll = "",
        };
    }
    return false;
}

/// The first of `reject_bad_read_concern`'s three phases: what the document
/// says, before anyone asks whether it can be honoured. Hands back the level
/// it found, if it found one.
fn reject_bad_read_concern_shape(
    pairs: []const bson.Pair,
    reply: *wire.Reply,
    level: *?ReadLevel,
    after: *?clock.Time,
) !bool {
    const arena = reply.arena_alloc();
    for (pairs) |pair| {
        // `provenance` is how mongod labels where a concern came from, and it
        // accepts one on the way in. `atClusterTime` and `afterClusterTime`
        // are the causal-consistency fields; both are refused here, but as
        // themselves rather than as unknown fields.
        if (std.mem.eql(u8, pair.key, "provenance")) continue;
        if (std.mem.eql(u8, pair.key, "afterClusterTime")) {
            after.* = switch (pair.value) {
                .timestamp => |t| t,
                else => {
                    try wrong_type(reply, "readConcern.afterClusterTime", pair.value, "timestamp");
                    return true;
                },
            };
            continue;
        }
        if (std.mem.eql(u8, pair.key, "atClusterTime")) {
            try invalid_arg(
                reply,
                "atClusterTime field can be set only if level is equal to snapshot",
            );
            return true;
        }
        if (!std.mem.eql(u8, pair.key, "level")) {
            const text = try std.fmt.allocPrint(
                arena,
                "BSON field 'readConcern.{s}' is an unknown field.",
                .{pair.key},
            );
            try reply.put_error(@intFromEnum(ErrorCode.idl_unknown_field), "IDLUnknownField", text);
            return true;
        }
        const name = switch (pair.value) {
            .string => |v| v,
            else => {
                try wrong_type(reply, "readConcern.level", pair.value, "string");
                return true;
            },
        };
        level.* = std.meta.stringToEnum(ReadLevel, name) orelse {
            const text = try std.fmt.allocPrint(
                arena,
                "Enumeration value '{s}' for field 'readConcern.level' is not a valid value.",
                .{name},
            );
            try bad_value(reply, text);
            return true;
        };
    }
    return false;
}

/// Judges `writeConcern` and answers whether it wrote an error reply.
///
/// Same shape as the read side and for the same reason: `{w: 2}` was accepted
/// and discarded, so a client asking for two acknowledgements was told it got
/// them by a server that is one node. The order is again shape, then the
/// command's support, then the deployment -- measured, since a `find` carrying
/// `{w: 51}` answers FailedToParse while a `find` carrying `{w: 2}` answers
/// "Command does not support writeConcern".
fn reject_bad_write_concern(
    ctx: *Context,
    msg: *wire.Message,
    reply: *wire.Reply,
    cmd: *const Command,
) !bool {
    const wc = msg.body.get("writeConcern") orelse return false;

    const pairs = switch (wc) {
        .doc => |d| d,
        else => {
            const arena = reply.arena_alloc();
            const field = try std.fmt.allocPrint(arena, "{s}.writeConcern", .{cmd.name});
            try wrong_type_dynamic(reply, field, wc, "object");
            return true;
        },
    };

    var w: ?bson.Value = null;
    if (try reject_bad_write_concern_fields(pairs, reply, &w)) return true;

    // The numeric range is part of parsing, so it is judged before the command
    // is asked whether it takes a write concern at all.
    var acknowledgements: ?i64 = null;
    if (w) |v| {
        if (try reject_bad_w(v, reply, &acknowledgements)) return true;
    }

    // `refuses_regardless` says the command refuses for a reason of its own, so
    // "this command takes no write concern" is moot for it -- but the *deferred*
    // verdicts below are not. The flag was set when `commitTransaction` refused
    // every transaction; it now commits one, and a commit that cannot meet the
    // concern it was given owes the client that answer beside the commit.
    if (!cmd.refuses_regardless and !cmd.write_concern) {
        try invalid_arg(reply, "Command does not support writeConcern");
        return true;
    }

    // Neither of the two below refuses the command any more, and that is the
    // whole change: a write concern this deployment cannot meet is reported
    // *beside* the write, not instead of it. Measured on a single-node replica
    // set -- `{w: 2}` inserts the document and answers `ok: 1` with a
    // writeConcernError. The old behaviour said nothing had been written, which
    // on a replica set is simply untrue.
    if (acknowledgements) |n| {
        if (n > 1) ctx.write_concern_error = .{
            .code = @intFromEnum(ErrorCode.unsatisfiable_write_concern),
            .name = "UnsatisfiableWriteConcern",
            .msg = "Not enough data-bearing nodes",
        };
        return false;
    }
    // A mode rather than a count. `majority` of one node is that node, so it
    // is honoured by arriving; every other mode names a tag set this
    // deployment has no members for.
    const mode: []const u8 = switch (w orelse return false) {
        .string => |s| s,
        .null => "",
        else => return false,
    };
    if (!std.mem.eql(u8, mode, "majority")) {
        ctx.write_concern_error = .{
            .code = @intFromEnum(ErrorCode.unknown_repl_write_concern),
            .name = "UnknownReplWriteConcern",
            .msg = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "No write concern mode named '{s}' found in replica set configuration",
                .{mode},
            ),
        };
        return false;
    }
    return false;
}

/// Attach a deferred write-concern failure to whatever the command answered.
///
/// From one place at the end of the request, like the cluster time next to it:
/// it belongs to the reply rather than to any handler, and the handler that
/// produced the reply does not know the concern was unmeetable.
pub fn add_write_concern_error(ctx: *Context, reply: *wire.Reply) !void {
    const wce = ctx.write_concern_error orelse return;
    ctx.write_concern_error = null;
    // Only beside a reply the command actually produced. A command that failed
    // for its own reasons never reached the write, so there is no write for the
    // concern to have failed on.
    if (bson.get_pair(reply.pairs.items, "code") != null) return;
    const e = try reply.arena_alloc().alloc(bson.Pair, 3);
    e[0] = .{ .key = "code", .value = .{ .int32 = wce.code } };
    e[1] = .{ .key = "codeName", .value = .{ .string = wce.name } };
    e[2] = .{ .key = "errmsg", .value = .{ .string = wce.msg } };
    try reply.put("writeConcernError", .{ .doc = e });
}

/// The field grammar: which keys may appear and what types they may hold.
/// Hands back `w`, which is judged separately because its rule is its own.
fn reject_bad_write_concern_fields(
    pairs: []const bson.Pair,
    reply: *wire.Reply,
    w: *?bson.Value,
) !bool {
    for (pairs) |pair| {
        if (std.mem.eql(u8, pair.key, "w")) {
            w.* = pair.value;
            continue;
        }
        // `wtimeout` is not type-checked at all -- measured with a string, a
        // bool, a double and a null, all accepted. It is a duration this
        // server never waits out, so there is nothing to check it against.
        if (std.mem.eql(u8, pair.key, "wtimeout")) continue;
        if (std.mem.eql(u8, pair.key, "fsync")) continue;
        if (std.mem.eql(u8, pair.key, "provenance")) continue;
        if (std.mem.eql(u8, pair.key, "j")) {
            switch (pair.value) {
                .bool, .int32, .int64, .double => continue,
                else => {
                    // Not `wrong_type`: mongod lists the accepted types here,
                    // plural, where every other field names one.
                    const text = try std.fmt.allocPrint(
                        reply.arena_alloc(),
                        "BSON field 'WriteConcernOptions.j' is the wrong type '{s}', " ++
                            "expected types '[decimal, int, bool, long, double]'",
                        .{pair.value.type_name()},
                    );
                    const code = @intFromEnum(ErrorCode.type_mismatch);
                    try reply.put_error(code, "TypeMismatch", text);
                    return true;
                },
            }
        }
        const text = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "BSON field 'WriteConcernOptions.{s}' is an unknown field.",
            .{pair.key},
        );
        try reply.put_error(@intFromEnum(ErrorCode.idl_unknown_field), "IDLUnknownField", text);
        return true;
    }
    return false;
}

/// `w` alone: a count, a mode, or a tag set. Hands back the count when it is
/// one, so the caller can ask whether this deployment can reach it.
fn reject_bad_w(v: bson.Value, reply: *wire.Reply, acknowledgements: *?i64) !bool {
    switch (v) {
        .int32, .int64, .double => {
            // Truncated toward zero before anything is judged, and measured
            // that way rather than assumed: `w: 1.9` is accepted, `w: 2.0` is
            // not, `w: -0.5` is accepted, and the out-of-range message quotes
            // the *truncated* value ("found: 51" for 51.5). A count of
            // acknowledgements is an integer, and mongod makes one first.
            const raw: f64 = switch (v) {
                .int32 => |x| @floatFromInt(x),
                .int64 => |x| @floatFromInt(x),
                .double => |x| x,
                else => unreachable,
            };
            // NaN fails every comparison, so it is caught by the negated test
            // rather than by a range it could pass.
            const n: i64 = if (raw >= -9e18 and raw <= 9e18) @intFromFloat(@trunc(raw)) else 51;
            if (n < 0 or n > 50) {
                const text = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "w has to be a non-negative number and not greater than 50; found: {d}",
                    .{n},
                );
                try failed_to_parse(reply, text);
                return true;
            }
            acknowledgements.* = n;
        },
        .string, .null => {},
        // A document is a tagged write concern. Measured: a standalone accepts
        // one with tags in it and refuses an empty one, which reads as odd
        // until you notice it is a parse rule rather than a deployment one.
        .doc => |d| if (d.len == 0) {
            try failed_to_parse(reply, "tagged write concern requires tags");
            return true;
        },
        else => {
            const text = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "w has to be a number, string, or object; found: {s}",
                .{v.type_name()},
            );
            try failed_to_parse(reply, text);
            return true;
        },
    }
    return false;
}

/// Answers whether an error reply was written, in which case dispatch is done.
fn reject_bad_session_fields(msg: *wire.Message, reply: *wire.Reply, cmd: *const Command) !bool {
    if (try reject_bad_lsid(msg, reply, cmd.name)) return true;
    return reject_txn_fields(msg, reply, cmd);
}

/// Still a no-op -- there is nothing to end -- but no longer a blind `ok`.
///
/// A driver sends this on close for every session it handed out, so it is the
/// one session command that arrives in normal operation. Validating an array
/// we then discard looks like ceremony; it is not. `ok: 1` to a malformed
/// `endSessions` is the same class of answer as `ok: 1` to a transactional
/// write: the client is told the server understood, and it did not. mongod's
/// field path is `endSessions.endSessionsFromClient`, an IDL artefact -- the
/// command's own field is `endSessions` and the parsed argument has a
/// different name -- and it is reproduced rather than tidied, because a name
/// that differs from the real server's is worse than an odd one.
fn cmd_end_sessions(_: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    return judge_session_list(msg, reply, command_for("endSessions"));
}

/// `refreshSessions` keeps a session alive past its idle timeout. There is no
/// registry to keep anything alive in -- PLAN §6 records why, and M4.5's
/// transaction state machine is what gets to say what shape one needs -- so
/// this is the same no-op `endSessions` is, and validates for the same reason.
///
/// It is here at all because the design review found the M1 reasoning was
/// about the wrong server: CommandNotFound was called honest because no driver
/// calls this, which is true of us and not of mongod, where it answers.
fn cmd_refresh_sessions(_: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    return judge_session_list(msg, reply, command_for("refreshSessions"));
}

/// The shared body of `endSessions` and `refreshSessions`, which differ only
/// in the name mongod's IDL gives the parsed argument: `<cmd>FromClient` for a
/// member and the bare command name for the array itself. Both are reproduced
/// rather than tidied -- a field path that differs from the real server's is
/// worse than an odd one.
fn judge_session_list(msg: *wire.Message, reply: *wire.Reply, cmd: *const Command) !void {
    const arena = reply.arena_alloc();
    // The command's own name, from the table dispatch already matched, so the
    // two derived field paths cannot drift from the entry that routed here.
    const name = cmd.name;
    const sessions = switch (msg.body.get(name).?) {
        .array => |a| a,
        else => |v| {
            const field = try std.fmt.allocPrint(arena, "{s}.{s}", .{ name, name });
            return wrong_type_dynamic(reply, field, v, "array");
        },
    };
    if (sessions.len == 0) return reply.put_ok();

    const prefix = try std.fmt.allocPrint(arena, "BSON field '{s}.{s}FromClient", .{ name, name });
    for (sessions, 0..) |entry, i| {
        if (try reject_bad_session_entry(entry, i, prefix, reply)) return;
    }
    try reply.put_ok();
}

/// Hands out a session id the client is free to use and this server does not
/// record. That is not a shortcut: a driver generates its own id locally and
/// never calls this, and a session here would own nothing -- no transaction to
/// scope, no retryable write, and cursors that outlive their connection for
/// reasons of their own (PLAN §6).
///
/// What it buys is that the answer is mongod's. Measured: `{id: {id: <UUID>},
/// timeoutMinutes: 30, ok: 1}`, from any database, and unknown fields beside
/// the command are ignored rather than refused.
fn cmd_start_session(ctx: *Context, _: *wire.Message, reply: *wire.Reply) !void {
    var uuid: [16]u8 = undefined;
    ctx.io.random(&uuid);
    // Version 4, variant 1: a client is entitled to parse what it is handed as
    // the UUID the field is typed as, and 16 random bytes are not one.
    uuid[6] = (uuid[6] & 0x0f) | 0x40;
    uuid[8] = (uuid[8] & 0x3f) | 0x80;
    // `copy_pairs` deep-copies into the arena, which is what makes handing it
    // a stack array safe: the reply outlives this frame and the bytes move.
    try reply.put("id", .{ .doc = try bson.copy_pairs(reply.arena_alloc(), &.{
        .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
    }) });
    try reply.put("timeoutMinutes", .{ .int32 = 30 });
    try reply.put_ok();
}

/// One element of `endSessions`. Answers whether an error reply was written.
fn reject_bad_session_entry(entry: bson.Value, i: usize, prefix: []const u8, reply: *wire.Reply) !bool {
    const arena = reply.arena_alloc();
    const doc = switch (entry) {
        .doc => |d| d,
        else => {
            const text = try std.fmt.allocPrint(
                arena,
                "{s}.{d}' is the wrong type '{s}', expected type 'object'",
                .{ prefix, i, entry.type_name() },
            );
            try reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
            return true;
        },
    };

    var seen_id = false;
    for (doc) |pair| {
        if (std.mem.eql(u8, pair.key, "uid")) continue;
        if (!std.mem.eql(u8, pair.key, "id")) {
            const text = try std.fmt.allocPrint(
                arena,
                "{s}.{s}' is an unknown field.",
                .{ prefix, pair.key },
            );
            try reply.put_error(@intFromEnum(ErrorCode.idl_unknown_field), "IDLUnknownField", text);
            return true;
        }
        seen_id = true;
        const bin = switch (pair.value) {
            .binary => |b| b,
            else => {
                const text = try std.fmt.allocPrint(
                    arena,
                    "{s}.id' is the wrong type '{s}', expected type 'binData'",
                    .{ prefix, pair.value.type_name() },
                );
                try reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
                return true;
            },
        };
        if (bin.subtype != 4) {
            const text = try std.fmt.allocPrint(
                arena,
                "{s}.id' is the wrong binData type '{s}', expected type 'UUID'",
                .{ prefix, subtype_name(bin.subtype) },
            );
            try reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
            return true;
        }
        if (bin.data.len != 16) {
            try reply.put_error(
                @intFromEnum(ErrorCode.invalid_uuid),
                "InvalidUUID",
                "uuid must be a 16-byte binary field with UUID (4) subtype",
            );
            return true;
        }
    }
    if (!seen_id) {
        try reply.put_error(
            @intFromEnum(ErrorCode.idl_failed_to_parse),
            "IDLFailedToParse",
            "BSON field 'endSessions.endSessionsFromClient.id' is missing but a required field",
        );
        return true;
    }
    return false;
}

fn cmd_connection_status(_: *Context, _: *wire.Message, reply: *wire.Reply) !void {
    const auth_info = try reply.arena_alloc().alloc(bson.Pair, 2);
    auth_info[0] = .{ .key = "authenticatedUsers", .value = .{ .array = &.{} } };
    auth_info[1] = .{ .key = "authenticatedUserRoles", .value = .{ .array = &.{} } };
    try reply.put("authInfo", .{ .doc = auth_info });
    try reply.put_ok();
}

fn cmd_list_databases(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    // **Only on `admin`.** Measured, and it used to answer from anywhere.
    const db_name = msg.db_name() orelse return invalid_arg(reply, "listDatabases requires $db");
    if (!std.mem.eql(u8, db_name, "admin")) {
        return reply.put_error(
            @intFromEnum(ErrorCode.unauthorized),
            "Unauthorized",
            "listDatabases may only be run against the admin database.",
        );
    }

    // Every one of these used to be accepted and ignored. `filter` is the one
    // that mattered: a `{filter: {name: "x"}}` answered with *every* database is
    // not a lenient parse, it is a wrong answer to the question asked -- and one
    // the client cannot detect, because a list is a plausible answer to any
    // filter.
    const name_only = switch (msg.body.get("nameOnly") orelse bson.Value{ .bool = false }) {
        .bool => |b| b,
        .int32 => |i| i != 0,
        .int64 => |i| i != 0,
        .double => |d| d != 0,
        else => |v| {
            const text = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "BSON field 'listDatabases.nameOnly' is the wrong type '{s}', " ++
                    "expected types '[decimal, bool, long, double, int]'",
                .{v.type_name()},
            );
            return reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
        },
    };
    if (msg.body.get("authorizedDatabases")) |v| switch (v) {
        // Accepted and does nothing, which is the whole truth: this server has
        // no authentication, so every database is an authorized one. Its
        // *shape* is still judged, because a client that sends the wrong type
        // has made a mistake either way.
        .bool, .null => {},
        else => return wrong_type_dynamic(reply, "listDatabases.authorizedDatabases", v, "bool"),
    };
    const filter: ?[]const bson.Pair = switch (msg.body.get("filter") orelse bson.Value.null) {
        .doc => |d| if (d.len == 0) null else d,
        .null => null,
        else => |v| return wrong_type_dynamic(reply, "listDatabases.filter", v, "object"),
    };
    // Judged by the same rules a `find` filter is, so `{$nosuch: 1}` in it is
    // refused with the same sentence rather than quietly matching nothing.
    if (filter) |f| {
        var pairs = f;
        if (try refuse_filter_ctx(ctx, reply, &pairs)) return;
    }

    var names: std.ArrayListUnmanaged([]const u8) = .empty;
    defer names.deinit(ctx.gpa);
    try ctx.engine.database_names(&names);

    const arena = reply.arena_alloc();
    var entries: std.ArrayListUnmanaged(bson.Value) = .empty;
    var total: u64 = 0;
    for (names.items) |n| {
        // **`nameOnly` does not merely trim the output -- it changes what the
        // filter can see.** Measured: `{nameOnly: true, filter: {empty: false}}`
        // answers an empty list on mongod, because the entry being matched has
        // only a `name`. So the entry is built first and matched second, which
        // is the only arrangement that reproduces it.
        const pairs = if (name_only) blk: {
            const p = try arena.alloc(bson.Pair, 1);
            p[0] = .{ .key = "name", .value = .{ .string = try arena.dupe(u8, n) } };
            break :blk p;
        } else blk: {
            const s = ctx.engine.database_stats_locked(n);
            const size = s.storage_size + s.index_bytes;
            const p = try arena.alloc(bson.Pair, 3);
            p[0] = .{ .key = "name", .value = .{ .string = try arena.dupe(u8, n) } };
            p[1] = .{ .key = "sizeOnDisk", .value = .{ .int64 = @intCast(size) } };
            p[2] = .{ .key = "empty", .value = .{ .bool = ctx.engine.database_is_empty(n) } };
            break :blk p;
        };
        if (filter) |f| {
            const entry: bson.Document = .{ .arena = undefined, .pairs = pairs };
            if (!try query.matches(ctx.gpa, &.{ .arena = undefined, .pairs = f }, &entry)) continue;
        }
        // Totalled from what is reported, so `totalSize` always accounts for
        // exactly the entries beside it.
        if (!name_only) total += @intCast(bson.get_pair(pairs, "sizeOnDisk").?.int64);
        try entries.append(arena, .{ .doc = pairs });
    }

    try reply.put("databases", .{ .array = entries.items });
    // Absent under `nameOnly`, which is measured and is the one place the reply
    // loses a field rather than a value.
    if (!name_only) {
        try reply.put("totalSize", .{ .int64 = @intCast(total) });
        try reply.put("totalSizeMb", .{ .int64 = @intCast(total / (1024 * 1024)) });
    }
    try reply.put_ok();
}

/// The collection part of the namespace a `listCollections` cursor reports.
/// mongod uses this pseudo-collection, and the exact string matters: the previous
/// `"<db>."` had an *empty* collection part, and the driver throws client-side
/// when it tries to build a getMore or killCursors from a namespace like that --
/// so the moment such a cursor stopped being id 0 it would have broken.
const list_collections_ns: []const u8 = "$cmd.listCollections";

fn cmd_list_collections(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "listCollections requires $db");
    const batch_size = (try aggregate_batch_size(reply, msg) orelse return).value;
    var names: std.ArrayListUnmanaged([]const u8) = .empty;
    defer names.deinit(ctx.gpa);
    try ctx.engine.collection_names(db_name, &names);

    const arena = reply.arena_alloc();
    const docs = try arena.alloc(*const bson.Document, names.items.len);
    for (names.items, 0..) |n, i| {
        const entry = try arena.alloc(bson.Pair, 3);
        entry[0] = .{ .key = "name", .value = .{ .string = try arena.dupe(u8, n) } };
        entry[1] = .{ .key = "type", .value = .{ .string = "collection" } };
        entry[2] = .{ .key = "options", .value = .{ .doc = &.{} } };
        docs[i] = try doc_from_pairs(arena, entry);
    }
    try emit_first_batch(ctx, reply, db_name, list_collections_ns, null, docs, batch_size);
    try reply.put_ok();
}

// ---------------------------------------------------------------------------
// Statistics
//
// `dbStats` and `collStats` report the counters the engine already maintains --
// `doc_count`, `live_bytes`, `slab_used`, and a page count per index -- so
// neither reads a document. A `collStats` that scanned would be a command an
// operator learns not to run, and the numbers would be no truer.
//
// **`fsTotalSize` and `fsUsedSize` are not reported.** mongod sends both, and
// they are the filesystem's free space rather than anything this engine knows.
// Zig 0.16 has no portable `statfs` -- only the Linux syscall number, no darwin
// binding -- and a hand-declared struct whose layout is wrong yields a
// plausible number for how much disk is left, which is the one kind of wrong
// answer a client cannot detect. Absent fields it can. PLAN §6 records it.
// ---------------------------------------------------------------------------

/// mongod's `appendNumber`: the smallest integer type that holds the value.
/// Sizes come back as int32 while they fit, which is why a 258-byte collection
/// reports `$numberInt` and a 968-GB filesystem `$numberLong`.
fn number_value(v: u64) bson.Value {
    if (v <= std.math.maxInt(i32)) return .{ .int32 = @intCast(v) };
    return .{ .int64 = @intCast(v) };
}

/// A size divided by the scale factor. Measured: the quotient is an integer when
/// it divides exactly and a double when it does not -- `dataSize` at
/// `scale: 1024` is 0.251953125, while `storageSize` beside it stays an int.
fn scaled_value(v: u64, scale: u64) bson.Value {
    if (scale <= 1) return number_value(v);
    if (v % scale == 0) return number_value(v / scale);
    return .{ .double = @as(f64, @floatFromInt(v)) / @as(f64, @floatFromInt(scale)) };
}

/// A size divided by the scale factor, **truncated** -- which is what
/// `collStats` does where `dbStats` keeps the remainder. 89 bytes at
/// `scale: 1024` is 0 here and 0.0869140625 there, and at `scale: 2.5` (which
/// truncates to 2) it is 44 here and 44.5 there. The same asymmetry as
/// `avgObjSize`, in the same pair of commands, and measured the same way.
fn scaled_int(v: u64, scale: u64) bson.Value {
    return number_value(v / scale);
}

/// Which command is asking for a scale factor. They disagree about what an
/// out-of-range one is, and the disagreement is measured rather than chosen:
/// `dbStats` refuses anything above 2^50, while `collStats` parses its `scale`
/// as an int and *saturates* -- `scale: 2^51` there answers ok with
/// `scaleFactor: 2147483647`. Their sentences for a scale below 1 differ too.
const ScaleOwner = enum { db_stats, coll_stats };

/// The `scale` argument. Null on a refusal already written; 1 when absent.
fn stats_scale(
    reply: *wire.Reply,
    msg: *wire.Message,
    owner: ScaleOwner,
) !?u64 {
    const v = msg.body.get("scale") orelse return 1;
    // Measured: an explicit null is accepted and means no scaling.
    if (v == .null) return 1;
    const raw: f64 = switch (v) {
        .int32 => |i| @floatFromInt(i),
        .int64 => |i| @floatFromInt(i),
        .double => |d| d,
        .decimal128 => {
            // mongod accepts a decimal here and this server does not decode
            // decimal128 at all (README says so of `$mod` too). Sending
            // mongod's sentence would list `decimal` among the types accepted
            // while refusing one, so this says what is actually true.
            try bad_value(
                reply,
                "a decimal128 scale is not supported: this server stores decimal128 but does not decode it",
            );
            return null;
        },
        else => {
            const field = switch (owner) {
                .db_stats => "dbStats.scale",
                .coll_stats => "collStats.scale",
            };
            const text = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "BSON field '{s}' is the wrong type '{s}', expected types '[long, double, decimal, int]'",
                .{ field, v.type_name() },
            );
            try reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
            return null;
        },
    };
    // Truncated toward zero and *then* judged, which is why `scale: 0.5` is
    // refused for being 0 -- and why collStats' sentence quotes 0 rather than
    // the 0.5 the client sent.
    const truncated = std.math.trunc(raw);
    if (!std.math.isFinite(truncated)) {
        try bad_value(reply, "Scale factor must be greater than zero and less than or equal to 2^50");
        return null;
    }
    switch (owner) {
        .db_stats => {
            const max_scale: f64 = 1 << 50;
            if (truncated < 1 or truncated > max_scale) {
                try bad_value(
                    reply,
                    "Scale factor must be greater than zero and less than or equal to 2^50",
                );
                return null;
            }
            return @intFromFloat(truncated);
        },
        .coll_stats => {
            if (truncated < 1) {
                const text = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "BSON field 'scale' value must be >= 1, actual value '{d}'",
                    .{@as(i64, @intFromFloat(truncated))},
                );
                try reply.put_error(@intFromEnum(ErrorCode.bad_value), "BadValue", text);
                return null;
            }
            // Saturating, not refusing: measured.
            const max_scale: f64 = std.math.maxInt(i32);
            if (truncated > max_scale) return std.math.maxInt(i32);
            return @intFromFloat(truncated);
        },
    }
}

/// Whether a `freeStorage`-style flag is on. mongod accepts the numeric types
/// as well as bool here, and treats zero as off.
fn flag_arg(v: ?bson.Value) bool {
    return switch (v orelse return false) {
        .bool => |b| b,
        .int32 => |i| i != 0,
        .int64 => |i| i != 0,
        .double => |d| d != 0,
        else => false,
    };
}

fn cmd_db_stats(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "dbStats requires $db");
    const scale = try stats_scale(reply, msg, .db_stats) orelse return;
    const free_storage = flag_arg(msg.body.get("freeStorage"));

    // Takes the catalog lock shared and each collection's in turn, so this
    // command declares none: a database spans collections, and holding two of
    // their locks at once is the thing `Collection.lock` forbids.
    const s = ctx.engine.database_stats(db_name);

    // mongod's field order, which costs nothing to match and makes a reply
    // diffable against one of its own.
    try reply.put("db", .{ .string = db_name });
    try reply.put("collections", .{ .int64 = @intCast(s.collections) });
    // No views here, and 0 is what mongod reports for a database without any.
    try reply.put("views", .{ .int64 = 0 });
    try reply.put("objects", .{ .int64 = @intCast(s.objects) });
    // **Not scaled, and not truncated either** -- where `collStats` truncates
    // the same quotient to an int. Two commands, one meaning, two answers;
    // measured with 100 bytes in 3 documents, which is 33 there and
    // 33.333333333333336 here.
    if (s.objects == 0) {
        try reply.put("avgObjSize", .{ .int32 = 0 });
    } else {
        const avg = @as(f64, @floatFromInt(s.data_size)) / @as(f64, @floatFromInt(s.objects));
        try reply.put("avgObjSize", if (avg == std.math.trunc(avg))
            number_value(@intFromFloat(avg))
        else
            .{ .double = avg });
    }
    try reply.put("dataSize", scaled_value(s.data_size, scale));
    try reply.put("storageSize", scaled_value(s.storage_size, scale));
    if (free_storage) try reply.put("freeStorageSize", scaled_value(s.free_storage, scale));
    try reply.put("indexes", .{ .int64 = @intCast(s.indexes) });
    try reply.put("indexSize", scaled_value(s.index_bytes, scale));
    // The engine reclaims index pages through the pager's free list rather than
    // per index, so there is no per-index garbage figure to report. Zero is the
    // true answer to "how much of this index's storage is known to be free",
    // not a placeholder.
    if (free_storage) try reply.put("indexFreeStorageSize", .{ .int32 = 0 });
    try reply.put("totalSize", scaled_value(s.storage_size + s.index_bytes, scale));
    if (free_storage) try reply.put("totalFreeStorageSize", scaled_value(s.free_storage, scale));
    try reply.put("scaleFactor", .{ .int64 = @intCast(scale) });
    try reply.put_ok();
}

/// The fields `collStats` reports about a collection that exists, in mongod's
/// order and without `ns` or `ok`.
///
/// Shared with the `$collStats` aggregation stage, whose `storageStats`
/// sub-document is exactly this list -- measured field for field. Sharing it is
/// the point: two emitters would drift, and the stage is what `mongosh`'s
/// `db.c.stats()` actually calls, so a drift would show up as the shell
/// disagreeing with the command about the same collection.
fn coll_stats_pairs(
    arena: std.mem.Allocator,
    coll: *const Collection,
    scale: u64,
) ![]bson.Pair {
    const s = db.Engine.collection_stats(coll);
    var out: std.ArrayListUnmanaged(bson.Pair) = .empty;
    try out.append(arena, .{ .key = "size", .value = scaled_int(s.data_size, scale) });
    try out.append(arena, .{ .key = "count", .value = number_value(s.doc_count) });
    if (s.doc_count > 0) {
        try out.append(arena, .{
            .key = "avgObjSize",
            .value = number_value(s.data_size / s.doc_count),
        });
    }
    try out.append(arena, .{ .key = "numOrphanDocs", .value = .{ .int32 = 0 } });
    try out.append(arena, .{ .key = "storageSize", .value = scaled_int(s.storage_size, scale) });
    try out.append(arena, .{ .key = "freeStorageSize", .value = scaled_int(s.free_storage, scale) });
    try out.append(arena, .{ .key = "capped", .value = .{ .bool = false } });
    try out.append(arena, .{ .key = "nindexes", .value = .{ .int32 = @intCast(s.index_count) } });
    try out.append(arena, .{ .key = "indexDetails", .value = .{ .doc = &.{} } });
    try out.append(arena, .{ .key = "indexBuilds", .value = .{ .array = &.{} } });
    try out.append(arena, .{ .key = "totalIndexSize", .value = scaled_int(s.index_bytes, scale) });
    const sizes = try arena.alloc(bson.Pair, s.index_count);
    sizes[0] = .{
        .key = try arena.dupe(u8, coll.id_index.name),
        .value = scaled_int(coll.id_index.stored_bytes(), scale),
    };
    for (coll.indexes.items, 1..) |ix, i| {
        sizes[i] = .{
            .key = try arena.dupe(u8, ix.name),
            .value = scaled_int(ix.stored_bytes(), scale),
        };
    }
    try out.append(arena, .{ .key = "indexSizes", .value = .{ .doc = sizes } });
    try out.append(arena, .{
        .key = "totalSize",
        .value = scaled_int(s.storage_size + s.index_bytes, scale),
    });
    try out.append(arena, .{ .key = "scaleFactor", .value = .{ .int32 = @intCast(scale) } });
    return out.items;
}

/// Which sections a `$collStats` spec asked for.
const CollStatsSections = struct {
    /// The scale factor, when `storageStats` was asked for at all.
    storage: ?u64 = null,
    count: bool = false,

    fn any(self: CollStatsSections) bool {
        return self.storage != null or self.count;
    }

    /// The section named in mongod's NamespaceNotFound sentence, which names the
    /// *first* one it failed to retrieve.
    fn first_name(self: CollStatsSections) []const u8 {
        if (self.storage != null) return "storageStats";
        return "count";
    }
};

/// The document a `$collStats` stage produces. Null on a refusal already
/// written.
///
/// `coll` is null when the namespace does not exist, which is where this stage
/// and the `collStats` *command* part company: the command answers ok with
/// zeros, and the stage answers NamespaceNotFound -- unless the spec asked for
/// no section at all, in which case there is nothing it failed to retrieve and
/// mongod answers the bare document for a namespace that is not there. All
/// three measured.
fn coll_stats_stage_doc(
    ctx: *Context,
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    db_name: []const u8,
    coll_name: []const u8,
    coll: ?*const Collection,
    sections: CollStatsSections,
) !?*const bson.Document {
    const ns = try std.fmt.allocPrint(arena, "{s}.{s}", .{ db_name, coll_name });
    if (coll == null and sections.any()) {
        const text = try std.fmt.allocPrint(
            arena,
            "Executor error during aggregate command on namespace: {s} :: caused by :: " ++
                "Unable to retrieve {s} in $collStats stage :: caused by :: Collection [{s}] not found.",
            .{ ns, sections.first_name(), ns },
        );
        try reply.put_error(@intFromEnum(ErrorCode.namespace_not_found), "NamespaceNotFound", text);
        return null;
    }
    var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
    try pairs.append(arena, .{ .key = "ns", .value = .{ .string = ns } });
    try pairs.append(arena, .{ .key = "host", .value = .{ .string = try arena.dupe(u8, ctx.me) } });
    try pairs.append(arena, .{
        .key = "localTime",
        .value = .{ .datetime = std.Io.Timestamp.now(ctx.io, .real).toMilliseconds() },
    });
    // Measured: `storageStats` precedes `count` whatever order the spec named
    // them in.
    if (sections.storage) |scale| {
        try pairs.append(arena, .{
            .key = "storageStats",
            .value = .{ .doc = try coll_stats_pairs(arena, coll.?, scale) },
        });
    }
    if (sections.count) {
        try pairs.append(arena, .{
            .key = "count",
            .value = number_value(db.Engine.collection_stats(coll.?).doc_count),
        });
    }
    return try doc_from_pairs(arena, pairs.items);
}

/// The spec of a leading `$collStats` stage, or null if the first stage is
/// something else.
fn leading_coll_stats(stages: []const bson.Value) ?bson.Value {
    if (stages.len == 0) return null;
    const first = switch (stages[0]) {
        .doc => |d| d,
        else => return null,
    };
    if (first.len != 1) return null;
    if (!std.mem.eql(u8, first[0].key, "$collStats")) return null;
    return first[0].value;
}

/// A scalar rendered the way mongod's error sentences render one. Only the
/// scalars appear in this message in practice; anything else gets its type name,
/// which is the same choice the update refusals make about mongod's messages
/// that embed rendered BSON.
fn rendered_scalar(arena: std.mem.Allocator, v: bson.Value) ![]const u8 {
    return switch (v) {
        .int32 => |i| try std.fmt.allocPrint(arena, "{d}", .{i}),
        .int64 => |i| try std.fmt.allocPrint(arena, "{d}", .{i}),
        .double => |d| try std.fmt.allocPrint(arena, "{d}", .{d}),
        .string => |s| try std.fmt.allocPrint(arena, "\"{s}\"", .{s}),
        .bool => |b| if (b) "true" else "false",
        .null => "null",
        .array => |a| if (a.len == 0) "[]" else "[ ... ]",
        // An empty document renders as itself, which is what mongod prints for
        // `$facet: {}` -- the type name would be true and unhelpful.
        .doc => |d| if (d.len == 0) "{}" else "{ ... }",
        else => v.type_name(),
    };
}

/// Parses a `$collStats` spec. Null on a refusal already written.
fn coll_stats_sections(reply: *wire.Reply, spec: bson.Value) !?CollStatsSections {
    const arena = reply.arena_alloc();
    const doc = switch (spec) {
        .doc => |d| d,
        else => {
            const text = try std.fmt.allocPrint(
                arena,
                "$collStats must take a nested object but found: $collStats: {s}",
                .{try rendered_scalar(arena, spec)},
            );
            try reply.put_error(@intFromEnum(ErrorCode.location_coll_stats_not_object), "Location5447000", text);
            return null;
        },
    };
    var out: CollStatsSections = .{};
    for (doc) |pair| {
        if (std.mem.eql(u8, pair.key, "storageStats")) {
            const sub = switch (pair.value) {
                .doc => |d| d,
                else => {
                    try wrong_type_dynamic(reply, "$collStats.storageStats", pair.value, "object");
                    return null;
                },
            };
            // Its own `scale`, judged by collStats' rule -- the sentence mongod
            // sends here is collStats', not dbStats'.
            var scale: u64 = 1;
            if (bson.get_pair(sub, "scale")) |v| {
                if (v != .null) {
                    const n = switch (v) {
                        .int32 => |i| @as(f64, @floatFromInt(i)),
                        .int64 => |i| @as(f64, @floatFromInt(i)),
                        .double => |d| d,
                        else => {
                            try wrong_type_dynamic(reply, "$collStats.storageStats.scale", v, "number");
                            return null;
                        },
                    };
                    const truncated = std.math.trunc(n);
                    if (!(truncated >= 1)) {
                        const text = try std.fmt.allocPrint(
                            arena,
                            "BSON field 'scale' value must be >= 1, actual value '{d}'",
                            .{@as(i64, @intFromFloat(truncated))},
                        );
                        try reply.put_error(@intFromEnum(ErrorCode.bad_value), "BadValue", text);
                        return null;
                    }
                    const max_scale: f64 = std.math.maxInt(i32);
                    scale = if (truncated > max_scale) std.math.maxInt(i32) else @intFromFloat(truncated);
                }
            }
            out.storage = scale;
        } else if (std.mem.eql(u8, pair.key, "count")) {
            switch (pair.value) {
                .doc => {},
                else => {
                    try wrong_type_dynamic(reply, "$collStats.count", pair.value, "object");
                    return null;
                },
            }
            out.count = true;
        } else if (std.mem.eql(u8, pair.key, "latencyStats") or
            std.mem.eql(u8, pair.key, "queryExecStats"))
        {
            // Refused rather than answered with zeros, which is amendment A6's
            // rule: this server keeps no per-collection latency histogram and no
            // scan counters, and a section full of zeros would say that nothing
            // has ever read this collection -- a statement a client cannot tell
            // apart from the truth.
            const text = try std.fmt.allocPrint(
                arena,
                "$collStats {s} is a section this server does not implement. It is refused " ++
                    "rather than answered, because zeros here would be indistinguishable from a " ++
                    "collection nothing has touched.",
                .{pair.key},
            );
            // BadValue, which is the code every other A6 refusal here carries.
            try reply.put_error(@intFromEnum(ErrorCode.bad_value), "BadValue", text);
            return null;
        } else {
            const text = try std.fmt.allocPrint(
                arena,
                "BSON field '$collStats.{s}' is an unknown field.",
                .{pair.key},
            );
            try reply.put_error(@intFromEnum(ErrorCode.idl_unknown_field), "IDLUnknownField", text);
            return null;
        }
    }
    return out;
}

fn cmd_coll_stats(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "collStats requires $db");
    // Judged by dispatch, which also holds this collection's lock shared -- so
    // the counters below are read under it and `coll` cannot be dropped
    // underneath them.
    const coll_name = str_arg(msg.body.get("collStats")).?;
    const scale = try stats_scale(reply, msg, .coll_stats) orelse return;
    const arena = reply.arena_alloc();
    const ns = try std.fmt.allocPrint(arena, "{s}.{s}", .{ db_name, coll_name });

    const coll = ctx.engine.get_collection(db_name, coll_name) orelse {
        // **A collection that does not exist answers ok**, not
        // NamespaceNotFound -- measured, and it is the sort of thing only a
        // comparison settles. It answers a *smaller* document: no `capped`, no
        // `avgObjSize`, no `freeStorageSize`, no `indexBuilds`. The absence of
        // `capped` is the only thing distinguishing this reply from an empty
        // collection's, since every number is zero in both. mongod's field
        // order here differs from the populated one too, and is reproduced.
        //
        // The `$collStats` *aggregation stage* answers NamespaceNotFound for
        // the same namespace. Two commands, one question, two answers; see
        // `run_coll_stats_stage`.
        try reply.put("ns", .{ .string = ns });
        try reply.put("size", .{ .int32 = 0 });
        try reply.put("count", .{ .int32 = 0 });
        try reply.put("numOrphanDocs", .{ .int32 = 0 });
        try reply.put("storageSize", .{ .int32 = 0 });
        try reply.put("totalSize", .{ .int32 = 0 });
        try reply.put("nindexes", .{ .int32 = 0 });
        try reply.put("totalIndexSize", .{ .int32 = 0 });
        try reply.put("indexDetails", .{ .doc = &.{} });
        try reply.put("indexSizes", .{ .doc = &.{} });
        try reply.put("scaleFactor", .{ .int32 = @intCast(scale) });
        return reply.put_ok();
    };

    const s = db.Engine.collection_stats(coll);
    try reply.put("ns", .{ .string = ns });
    try reply.put("size", scaled_int(s.data_size, scale));
    try reply.put("count", number_value(s.doc_count));
    // **Truncated to an integer, where `dbStats` reports the same quotient as a
    // double**, and omitted entirely when the collection holds nothing -- both
    // measured. Neither is scaled.
    if (s.doc_count > 0) {
        try reply.put("avgObjSize", number_value(s.data_size / s.doc_count));
    }
    // No sharding here, so no orphans -- 0 is the true answer rather than a
    // placeholder.
    try reply.put("numOrphanDocs", .{ .int32 = 0 });
    try reply.put("storageSize", scaled_int(s.storage_size, scale));
    try reply.put("freeStorageSize", scaled_int(s.free_storage, scale));
    // Capped collections are not implemented, and `false` is what this
    // collection is rather than a stand-in for the answer.
    try reply.put("capped", .{ .bool = false });
    try reply.put("nindexes", .{ .int32 = @intCast(s.index_count) });
    // mongod fills this with per-index storage-engine details. There is no
    // WiredTiger here to describe, and an empty document says exactly that --
    // where the `wiredTiger` section mongod sends beside it is omitted
    // altogether, because naming a storage engine this server does not use
    // would be the one lie in an otherwise measured reply.
    try reply.put("indexDetails", .{ .doc = &.{} });
    // Index builds are synchronous here, so none can be in progress while this
    // reply is being written.
    try reply.put("indexBuilds", .{ .array = &.{} });
    try reply.put("totalIndexSize", scaled_int(s.index_bytes, scale));
    // Every index, `_id_` included, which is how `nindexes` counts them.
    const sizes = try arena.alloc(bson.Pair, s.index_count);
    sizes[0] = .{
        .key = try arena.dupe(u8, coll.id_index.name),
        .value = scaled_int(coll.id_index.stored_bytes(), scale),
    };
    for (coll.indexes.items, 1..) |ix, i| {
        sizes[i] = .{
            .key = try arena.dupe(u8, ix.name),
            .value = scaled_int(ix.stored_bytes(), scale),
        };
    }
    try reply.put("indexSizes", .{ .doc = sizes });
    try reply.put("totalSize", scaled_int(s.storage_size + s.index_bytes, scale));
    try reply.put("scaleFactor", .{ .int32 = @intCast(scale) });
    try reply.put_ok();
}

/// `renameCollection`, which is a catalog move and not a copy: the documents stay
/// where they are in the slab and the indexes stay attached to the same
/// collection. Measured against mongod 8.3.7 across twelve shapes.
fn cmd_rename_collection(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    // **Only on `admin`**, like `listDatabases` -- measured, and the sentence is
    // mongod's.
    const on = msg.db_name() orelse return invalid_arg(reply, "renameCollection requires $db");
    if (!std.mem.eql(u8, on, "admin")) {
        return reply.put_error(
            @intFromEnum(ErrorCode.unauthorized),
            "Unauthorized",
            "renameCollection may only be run against the admin database.",
        );
    }
    const from = str_arg(msg.body.get("renameCollection")) orelse
        return wrong_type_dynamic(
            reply,
            "renameCollection.renameCollection",
            msg.body.get("renameCollection") orelse .null,
            "string",
        );
    const to_value = msg.body.get("to") orelse
        return missing_required_field(reply, "renameCollection", "to");
    const to = str_arg(to_value) orelse
        return wrong_type_dynamic(reply, "renameCollection.to", to_value, "string");
    const drop_target = query.truthy(msg.body.get("dropTarget") orelse .{ .bool = false });

    // Both names are *fully qualified*, and an unqualified one is
    // InvalidNamespace naming the source -- which is the only place in this
    // server where a command takes a namespace as one string.
    const from_dot = std.mem.indexOfScalar(u8, from, '.') orelse
        return invalid_namespace_named(reply, "source", from);
    const to_dot = std.mem.indexOfScalar(u8, to, '.') orelse
        return invalid_namespace_named(reply, "target", to);
    const from_db = from[0..from_dot];
    const from_coll = from[from_dot + 1 ..];
    const to_db = to[0..to_dot];
    const to_coll = to[to_dot + 1 ..];
    if (from_coll.len == 0) return invalid_namespace_named(reply, "source", from);
    if (to_coll.len == 0) return invalid_namespace_named(reply, "target", to);

    if (std.mem.eql(u8, from, to)) {
        return reply.put_error(
            @intFromEnum(ErrorCode.illegal_operation),
            "IllegalOperation",
            "Can't rename a collection to itself",
        );
    }

    ctx.engine.rename_collection(from_db, from_coll, to_db, to_coll, drop_target) catch |err| switch (err) {
        error.SourceMissing => {
            const text = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "Source collection {s} does not exist",
                .{from},
            );
            return reply.put_error(
                @intFromEnum(ErrorCode.namespace_not_found),
                "NamespaceNotFound",
                text,
            );
        },
        error.TargetExists => return reply.put_error(
            @intFromEnum(ErrorCode.namespace_exists),
            "NamespaceExists",
            "target namespace exists",
        ),
        else => return err,
    };
    try reply.put_ok();
}

/// `Invalid source namespace: a` / `Invalid target namespace: b`, which is what
/// an unqualified name answers.
fn invalid_namespace_named(reply: *wire.Reply, which: []const u8, ns: []const u8) !void {
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "Invalid {s} namespace: {s}",
        .{ which, ns },
    );
    return reply.put_error(@intFromEnum(ErrorCode.invalid_namespace), "InvalidNamespace", text);
}

// ---------------------------------------------------------------------------
// Authentication
// ---------------------------------------------------------------------------

/// `createUser`. Roles are **refused rather than stored and ignored**: this
/// server authenticates and does not authorize, so a client that asks for a
/// read-only user and is told `ok` has been told something false
/// (`docs/M7_AUTH_DESIGN_REVIEW.md` §5).
fn cmd_create_user(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "createUser requires $db");
    const name = str_arg(msg.body.get("createUser")) orelse
        return wrong_type_dynamic(reply, "createUser.createUser", msg.body.get("createUser") orelse .null, "string");
    const pwd = str_arg(msg.body.get("pwd")) orelse
        return missing_required_field(reply, "createUser", "pwd");
    if (msg.body.get("roles")) |roles| {
        const empty = switch (roles) {
            .array => |a| a.len == 0,
            else => false,
        };
        if (!empty) {
            return bad_value(
                reply,
                "this server authenticates but does not authorize: roles are refused rather " ++
                    "than stored and ignored, because a read-only user that can write is a " ++
                    "worse answer than a refusal. Pass 'roles: []'.",
            );
        }
    }
    // A fresh salt per user, from the same source the ObjectIds come from.
    var salt: [scram_mod.max_salt]u8 = undefined;
    ctx.io.random(salt[0..]);
    const cred = scram_mod.derive(
        .sha256,
        name,
        pwd,
        salt[0..scram_mod.Mechanism.sha256.salt_len()],
        scram_mod.Mechanism.sha256.default_iterations(),
    ) catch return bad_value(reply, "the password could not be salted");

    ctx.engine.create_user(db_name, name, cred, &.{}) catch |err| switch (err) {
        error.UserExists => return reply.put_error(
            @intFromEnum(ErrorCode.location_user_exists),
            "Location51003",
            "User already exists",
        ),
        error.TooManyUsers => return bad_value(reply, "this server holds no more users"),
        else => return err,
    };
    try reply.put_ok();
}

fn cmd_drop_user(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "dropUser requires $db");
    const name = str_arg(msg.body.get("dropUser")) orelse
        return wrong_type_dynamic(reply, "dropUser.dropUser", msg.body.get("dropUser") orelse .null, "string");
    const gone = ctx.engine.drop_user(db_name, name) catch return bad_value(reply, "the user could not be dropped");
    if (!gone) {
        const text = try std.fmt.allocPrint(reply.arena_alloc(), "User '{s}@{s}' not found", .{ name, db_name });
        return reply.put_error(@intFromEnum(ErrorCode.user_not_found), "UserNotFound", text);
    }
    try reply.put_ok();
}

/// `usersInfo`. Credentials are **never** in the reply -- mongod omits them
/// unless `showCredentials` is asked for, and this server omits them always,
/// because there is no reason for a wire protocol to carry a stored key.
fn cmd_users_info(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "usersInfo requires $db");
    const arena = reply.arena_alloc();
    var found: std.ArrayListUnmanaged(auth_mod.Table.Row) = .empty;
    try ctx.engine.users.list(ctx.io, arena, db_name, &found);
    const values = try arena.alloc(bson.Value, found.items.len);
    for (found.items, 0..) |u, i| {
        const pairs = try arena.alloc(bson.Pair, 4);
        pairs[0] = .{ .key = "_id", .value = .{ .string = try std.fmt.allocPrint(arena, "{s}.{s}", .{ u.db, u.name }) } };
        pairs[1] = .{ .key = "user", .value = .{ .string = u.name } };
        pairs[2] = .{ .key = "db", .value = .{ .string = u.db } };
        pairs[3] = .{ .key = "roles", .value = .{ .array = &.{} } };
        values[i] = .{ .doc = pairs };
    }
    try reply.put("users", .{ .array = values });
    try reply.put_ok();
}

/// The client-first half of SCRAM. A user that does not exist and a wrong
/// password must cost the same and say the same, so a missing user is *not*
/// answered here -- the conversation proceeds against a credential derived from
/// nothing, and the proof fails at `saslContinue` like any other wrong proof.
fn cmd_sasl_start(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "saslStart requires $db");
    const mech = str_arg(msg.body.get("mechanism")) orelse
        return missing_required_field(reply, "saslStart", "mechanism");
    if (!std.mem.eql(u8, mech, "SCRAM-SHA-256")) {
        const text = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "Received authentication for mechanism {s} which is not enabled",
            .{mech},
        );
        return reply.put_error(@intFromEnum(ErrorCode.mechanism_unavailable), "MechanismUnavailable", text);
    }
    const payload = switch (msg.body.get("payload") orelse bson.Value.null) {
        .binary => |b| b.data,
        else => return authentication_failed(reply),
    };

    // The user name is inside the payload, so it is parsed before the table is
    // consulted -- and the table is consulted with a *decoy* on a miss.
    var conv: auth_mod.Conversation = .{ .id = 1 };
    const probe = auth_mod.peek_user(payload) orelse return authentication_failed(reply);
    const cred = ctx.engine.users.credential(ctx.io, db_name, probe) orelse blk: {
        // A credential nothing can prove, derived so that a nonexistent user
        // costs what a real one does -- the timing and the sentence are the only
        // things an attacker gets, and neither may differ.
        var salt: [scram_mod.max_salt]u8 = undefined;
        ctx.io.random(salt[0..]);
        break :blk scram_mod.derive(
            .sha256,
            probe,
            "",
            salt[0..scram_mod.Mechanism.sha256.salt_len()],
            scram_mod.Mechanism.sha256.default_iterations(),
        ) catch return authentication_failed(reply);
    };

    var nonce_bytes: [18]u8 = undefined;
    ctx.io.random(&nonce_bytes);
    var nonce_b64: [32]u8 = undefined;
    const nonce = std.base64.standard.Encoder.encode(&nonce_b64, &nonce_bytes);

    var out: [512]u8 = undefined;
    const len = auth_mod.start(&conv, payload, nonce, cred, &out) catch return authentication_failed(reply);
    if (db_name.len <= conv.db.len) {
        @memcpy(conv.db[0..db_name.len], db_name);
        conv.db_len = @intCast(db_name.len);
    }
    ctx.conversation = conv;

    try reply.put("conversationId", .{ .int32 = 1 });
    try reply.put("done", .{ .bool = false });
    try reply.put("payload", .{ .binary = .{ .subtype = 0, .data = try reply.arena_alloc().dupe(u8, out[0..len]) } });
    try reply.put_ok();
}

fn cmd_sasl_continue(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const payload = switch (msg.body.get("payload") orelse bson.Value.null) {
        .binary => |b| b.data,
        else => return authentication_failed(reply),
    };
    const cid = int_value(msg.body.get("conversationId")) orelse 0;
    if (ctx.conversation.id == 0 or cid != ctx.conversation.id) {
        // A continue naming a conversation that never started is a protocol
        // mistake rather than a failed proof, and mongod separates the two.
        return reply.put_error(
            @intFromEnum(ErrorCode.protocol_error),
            "ProtocolError",
            "No SASL session state found",
        );
    }
    var out: [256]u8 = undefined;
    const len = auth_mod.finish(&ctx.conversation, payload, &out) catch return authentication_failed(reply);
    ctx.authenticated = true;
    try reply.put("conversationId", .{ .int32 = ctx.conversation.id });
    try reply.put("done", .{ .bool = true });
    try reply.put("payload", .{ .binary = .{ .subtype = 0, .data = try reply.arena_alloc().dupe(u8, out[0..len]) } });
    try reply.put_ok();
}

fn cmd_logout(ctx: *Context, _: *wire.Message, reply: *wire.Reply) !void {
    ctx.authenticated = false;
    ctx.conversation = .{};
    try reply.put_ok();
}

/// mongod's single sentence for every authentication failure. Deliberately
/// uninformative: a server that says which half was wrong tells an attacker
/// which half to change.
fn authentication_failed(reply: *wire.Reply) !void {
    return reply.put_error(
        @intFromEnum(ErrorCode.authentication_failed),
        "AuthenticationFailed",
        "Authentication failed.",
    );
}

fn cmd_create(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "create requires $db");
    const coll_name = str_arg(msg.body.get("create")) orelse return bad_value(reply, "create requires a collection name");
    if (ctx.txn) |claim| {
        // **Inside a transaction an existing namespace is an error**, where
        // outside one `create` is idempotent and answers `ok` -- on mongod as
        // well as here. Measured, and it is the sort of rule only a comparison
        // produces: nothing about a transaction suggests that the same command
        // should become stricter inside one.
        if (ctx.engine.get_collection(db_name, coll_name) != null) {
            return reply.put_error(
                @intFromEnum(ErrorCode.namespace_exists),
                "NamespaceExists",
                "Collection already exists.",
            );
        }
        // The intent, not the collection. `apply_transaction` creates every
        // namespace the transaction touched under the catalog lock it takes for
        // the commit -- so the DDL that "cannot be deferred" is deferred by
        // never running here at all.
        try ctx.engine.sessions.txn_buffer(
            ctx.io,
            claim.session,
            .create,
            db_name,
            coll_name,
            "",
            "",
        );
        return reply.put_ok();
    }
    _ = try ctx.engine.get_or_create_collection(db_name, coll_name);
    try reply.put_ok();
}

fn cmd_drop(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "drop requires $db");
    // Judged here rather than in dispatch: `drop` takes the catalog
    // exclusively and no collection lock, so dispatch resolves no namespace
    // for it. Same rule, same sentences -- see `own_collection_name`.
    const coll_name = try own_collection_name(reply, msg, "drop", db_name) orelse return;
    if (!try ctx.engine.drop_collection(db_name, coll_name)) {
        return reply.put_error(@intFromEnum(ErrorCode.namespace_not_found), "NamespaceNotFound", "ns not found");
    }
    try reply.put_ok();
}

fn cmd_drop_database(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "dropDatabase requires $db");
    _ = try ctx.engine.drop_database(db_name);
    try reply.put("dropped", .{ .string = try reply.arena_alloc().dupe(u8, db_name) });
    try reply.put_ok();
}

// ---------------------------------------------------------------------------
// Indexes
// ---------------------------------------------------------------------------

/// The type name mongod's refusal carries: the first key-pattern value that is
/// neither a number nor a string. Re-derived here rather than threaded out of
/// `key_component`, which answers about one value and has no room to say which.
/// The name of the pipeline's write stage, or null. Only the last stage may be
/// one, but this looks at all of them: a `$out` in the middle is refused
/// elsewhere, and a refusal that depended on *where* it was would be a second
/// rule to keep in step with the first.
fn write_stage_name(stages: []const bson.Value) ?[]const u8 {
    for (stages) |stage| {
        if (stage != .doc or stage.doc.len == 0) continue;
        const key = stage.doc[0].key;
        if (std.mem.eql(u8, key, "$out")) return "$out";
        if (std.mem.eql(u8, key, "$merge")) return "$merge";
    }
    return null;
}

/// The read concern a command asked for, by level, or `.local` when it asked
/// for none. Shape errors are somebody else's: this runs after the envelope has
/// judged them.
fn read_concern_level(msg: *wire.Message) ReadLevel {
    const rc = doc_arg(msg.body.get("readConcern")) orelse return .local;
    const level = bson.get_pair(rc, "level") orelse return .local;
    if (level != .string) return .local;
    return std.meta.stringToEnum(ReadLevel, level.string) orelse .local;
}

/// mongod wraps every `createIndexes` refusal in the spec the client sent:
/// "Error in specification { key: { x: "bogus" }, name: "x_1" } :: caused by ::
/// Unknown index plugin 'bogus'". Measured on 8.3.7, and the spacing is the
/// *other* one -- `render_doc_spaced`, not the tight form an update's refusal
/// uses. Same server, two rules, one measurement apart.
fn index_spec_refusal(reply: *wire.Reply, spec: []const bson.Pair, because: []const u8) !void {
    const arena = reply.arena_alloc();
    var text: std.ArrayListUnmanaged(u8) = .empty;
    try text.appendSlice(arena, "Error in specification ");
    try bson.render_doc_spaced(spec, arena, &text);
    try text.appendSlice(arena, " :: caused by :: ");
    try text.appendSlice(arena, because);
    return reply.put_error(
        @intFromEnum(ErrorCode.cannot_create_index),
        "CannotCreateIndex",
        text.items,
    );
}

/// The string a key pattern named as its index type, for the sentence that
/// quotes it back. Empty when the offending value is not a string, which the
/// caller's error already established it is.
fn unknown_plugin_name(key_pairs: []const bson.Pair) []const u8 {
    for (key_pairs) |p| if (p.value == .string) return p.value.string;
    return "";
}

fn bad_key_type(key_pairs: []const bson.Pair) []const u8 {
    for (key_pairs) |p| switch (p.value) {
        .int32, .int64, .double, .string => {},
        else => return p.value.type_name(),
    };
    return "unknown";
}

fn cmd_create_indexes(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "createIndexes requires $db");
    const coll_name = str_arg(msg.body.get("createIndexes")) orelse return bad_value(reply, "createIndexes requires a collection name");
    const indexes = switch (msg.body.get("indexes") orelse return bad_value(reply, "createIndexes requires indexes")) {
        .array => |a| a,
        else => return bad_value(reply, "indexes must be an array"),
    };

    const existed = ctx.engine.get_collection(db_name, coll_name) != null;
    if (ctx.txn) |claim| {
        // **Only on a namespace this transaction itself brings into being.**
        // Measured: mongod allows `createIndexes` inside a transaction on a
        // collection created in it or on one that does not exist, and refuses
        // it with 263 on a pre-existing one. The rule follows from what an
        // index build costs -- a new collection is empty, so there is nothing
        // to scan under a lock, which is the whole objection to DDL here.
        if (existed) return void_from(try not_in_transaction(reply, "createIndexes"));
        var num: i32 = 1; // the implicit `_id_`
        for (indexes) |spec_v| {
            const spec = switch (spec_v) {
                .doc => |p| p,
                else => return bad_value(reply, "indexes must be documents"),
            };
            const bytes = try serialize_pairs(reply.arena_alloc(), spec);
            try ctx.engine.sessions.txn_buffer(
                ctx.io,
                claim.session,
                .create_index,
                db_name,
                coll_name,
                "",
                bytes,
            );
            num += 1;
        }
        try reply.put("numIndexesBefore", .{ .int32 = 1 });
        try reply.put("numIndexesAfter", .{ .int32 = num });
        try reply.put("createdCollectionAutomatically", .{ .bool = true });
        try reply.put("commitQuorum", .{ .string = "votingMembers" });
        return reply.put_ok();
    }
    const coll = try ctx.engine.get_or_create_collection(db_name, coll_name);
    const num_before: i32 = @intCast(coll.indexes.items.len + 1); // + the _id_ index

    for (indexes) |spec_v| {
        const spec = switch (spec_v) {
            .doc => |p| p,
            else => return bad_value(reply, "indexes must be documents"),
        };
        const key_value = bson.get_pair(spec, "key") orelse return bad_value(reply, "index spec requires key");
        const key_pairs = switch (key_value) {
            .doc => |p| p,
            else => return bad_value(reply, "key must be a document"),
        };
        if (key_pairs.len == 0) return bad_value(reply, "cannot create index with an empty key");

        // {_id: 1} is the implicit index: an idempotent no-op. Any other
        // secondary index touching _id is rejected.
        var has_id = false;
        for (key_pairs) |p| {
            if (std.mem.eql(u8, p.key, "_id")) has_id = true;
        }
        if (has_id) {
            const only = key_pairs[0].value;
            const is_id_index = key_pairs.len == 1 and ((only == .int32 and only.int32 == 1) or
                (only == .int64 and only.int64 == 1) or
                (only == .double and only.double == 1.0));
            if (is_id_index) {
                // The no-op must not swallow options that would change what
                // the index does — MongoDB rejects a TTL _id index rather
                // than quietly ignoring the expiry.
                if (bson.get_pair(spec, "expireAfterSeconds") != null) {
                    return reply.put_error(
                        @intFromEnum(ErrorCode.invalid_index_specification_option),
                        "InvalidIndexSpecificationOption",
                        "the field 'expireAfterSeconds' is not valid for an _id " ++
                            "index specification",
                    );
                }
                continue;
            }
            return bad_value(reply, "cannot create a secondary index on the _id field");
        }
        const name = bson.get_pair(spec, "name") orelse bson.Value.null;
        if (name == .string and std.mem.eql(u8, name.string, "_id_")) {
            return bad_value(reply, "cannot create index with name '_id_'");
        }
        const spec_doc = bson.Document{ .arena = undefined, .pairs = spec };
        _ = ctx.engine.create_index(db_name, coll_name, &spec_doc) catch |err| switch (err) {
            error.InvalidIndexSpec => return bad_value(reply, "invalid index spec"),
            // The three ways a key-pattern *value* can be wrong, all
            // CannotCreateIndex (67) where this server used to answer 2.
            // mongod prefixes each with the whole spec rendered back, and that
            // prefix is now sent too -- see `index_spec_refusal`.
            error.ZeroKeyDirection => return index_spec_refusal(
                reply,
                spec,
                "Values in the index key pattern cannot be 0.",
            ),
            error.NaNKeyDirection => return index_spec_refusal(
                reply,
                spec,
                "Values in the index key pattern cannot be NaN.",
            ),
            error.KeyTypeNotAllowed => return index_spec_refusal(reply, spec, try std.fmt.allocPrint(
                reply.arena_alloc(),
                "Values in v:2 index key pattern cannot be of type {s}. " ++
                    "Only numbers > 0, numbers < 0, and strings are allowed.",
                .{bad_key_type(key_pairs)},
            )),
            // A filter mongod would not accept either. It restricts the
            // operators because every one of them narrows a set in a way
            // another predicate can be checked against -- which is what a
            // future implication test needs. `$ne` and `$regex` do not.
            error.PartialFilterUnsupported => return reply.put_error(
                @intFromEnum(ErrorCode.cannot_create_index),
                "CannotCreateIndex",
                "unsupported expression in partialFilterExpression",
            ),
            error.UnknownIndexPlugin => return index_spec_refusal(reply, spec, try std.fmt.allocPrint(
                reply.arena_alloc(),
                "Unknown index plugin '{s}'",
                .{unknown_plugin_name(key_pairs)},
            )),
            error.TwoHashedComponents => return reply.put_error(
                @intFromEnum(ErrorCode.hashed_two_components),
                "Location31303",
                "A maximum of one index field is allowed to be hashed",
            ),
            error.UniqueHashed => return reply.put_error(
                @intFromEnum(ErrorCode.hashed_unique),
                "Location16764",
                "Currently hashed indexes cannot guarantee uniqueness. Use a regular index.",
            ),
            error.PartialFilterNotDocument => return reply.put_error(
                @intFromEnum(ErrorCode.type_mismatch),
                "TypeMismatch",
                "partialFilterExpression must be a document",
            ),
            error.PartialAndSparse => return reply.put_error(
                @intFromEnum(ErrorCode.cannot_create_index),
                "CannotCreateIndex",
                "cannot mix sparse and partialFilterExpression: a sparse index is a partial " ++
                    "one whose filter is {<path>: {$exists: true}}, and a document satisfying " ++
                    "one and not the other has no defined answer",
            ),
            error.TtlOnCompoundIndex => return reply.put_error(
                @intFromEnum(ErrorCode.cannot_create_index),
                "CannotCreateIndex",
                "TTL indexes are single-field indexes, compound indexes do not support TTL",
            ),
            error.InvalidExpireAfterSeconds => return reply.put_error(
                @intFromEnum(ErrorCode.cannot_create_index),
                "CannotCreateIndex",
                "TTL index 'expireAfterSeconds' option must be a whole number " ++
                    "between 0 and 2147483647",
            ),
            error.IndexOptionsConflict => return reply.put_error(@intFromEnum(ErrorCode.index_options_conflict), "IndexOptionsConflict", "index already exists with a different specification"),
            error.IndexKeySpecsConflict => return reply.put_error(
                @intFromEnum(ErrorCode.index_key_specs_conflict),
                "IndexKeySpecsConflict",
                "an index with the same name exists over a different set of documents",
            ),
            error.DuplicateKeyIndex => {
                const ix_name = if (name == .string) name.string else "index";
                const msg_text = try e11000_message(reply, db_name, coll_name, ix_name, try render_spec_key(reply, key_pairs));
                return reply.put_error(@intFromEnum(ErrorCode.duplicate_key), "DuplicateKey", msg_text);
            },
            error.ParallelArrays => return bad_value(reply, "cannot index parallel arrays"),
            // Reachable here as well as on insert: a collection can already
            // hold the array the new index cannot hash.
            error.HashedArray => return hashed_array_error(reply),
            else => return err,
        };
    }

    try reply.put("createdCollectionAutomatically", .{ .bool = !existed });
    try reply.put("numIndexesBefore", .{ .int32 = num_before });
    try reply.put("numIndexesAfter", .{ .int32 = @intCast(coll.indexes.items.len + 1) });
    // How many members had to agree before the build was committed. A replica
    // set answers it and a standalone does not, so it appeared the moment this
    // server started calling itself one -- found by re-recording the concerns
    // corpus, which had a write-concern case that happened to run createIndexes.
    //
    // `votingMembers` is the default and, on a set of one, is also the truth:
    // the one voting member agreed by building it. Measured.
    if (ctx.repl_set != null) try reply.put("commitQuorum", .{ .string = "votingMembers" });
    try reply.put_ok();
}

fn cmd_list_indexes(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "listIndexes requires $db");
    const coll_name = str_arg(msg.body.get("listIndexes")) orelse return bad_value(reply, "listIndexes requires a collection name");
    const coll = ctx.engine.get_collection(db_name, coll_name) orelse
        return reply.put_error(@intFromEnum(ErrorCode.namespace_not_found), "NamespaceNotFound", "ns not found");

    const batch_size = (try aggregate_batch_size(reply, msg) orelse return).value;
    // The _id_ index first, then the secondaries.
    const arena = reply.arena_alloc();
    const values = try arena.alloc(*const bson.Document, coll.indexes.items.len + 1);
    const id_pairs = try arena.alloc(bson.Pair, 2);
    id_pairs[0] = .{ .key = "v", .value = .{ .int32 = 2 } };
    id_pairs[1] = .{ .key = "key", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} } };
    values[0] = try doc_from_pairs(arena, try index_pairs_append(reply, id_pairs, "_id_"));
    for (coll.indexes.items, 0..) |ix, i| {
        // The pairs live in the reply arena (freed with it); the docs array
        // below references them.
        var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
        try ix.spec_pairs(arena, &pairs);
        values[1 + i] = try doc_from_pairs(arena, pairs.items);
    }
    try emit_first_batch(ctx, reply, db_name, coll_name, null, values, batch_size);
    try reply.put_ok();
}

/// The _id_ index entry: {v, key: {_id: 1}, name: "_id_"}.
fn index_pairs_append(
    reply: *wire.Reply,
    pairs: []const bson.Pair,
    name: []const u8,
) ![]const bson.Pair {
    const arena = reply.arena_alloc();
    const with_name = try arena.alloc(bson.Pair, pairs.len + 1);
    @memcpy(with_name[0..pairs.len], pairs);
    with_name[pairs.len] = .{ .key = "name", .value = .{ .string = try arena.dupe(u8, name) } };
    return with_name;
}

fn cmd_drop_indexes(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "dropIndexes requires $db");
    const coll_name = str_arg(msg.body.get("dropIndexes")) orelse return bad_value(reply, "dropIndexes requires a collection name");
    const coll = ctx.engine.get_collection(db_name, coll_name) orelse
        return reply.put_error(@intFromEnum(ErrorCode.namespace_not_found), "NamespaceNotFound", "ns not found");
    const n_indexes_was: i32 = @intCast(coll.indexes.items.len + 1);

    const arg = msg.body.get("index") orelse return bad_value(reply, "dropIndexes requires index");
    if (arg == .string and std.mem.eql(u8, arg.string, "*")) {
        // Drop every secondary index. Copy the names first: each drop
        // mutates the collection's index list.
        var names: std.ArrayListUnmanaged([]const u8) = .empty;
        defer names.deinit(ctx.gpa);
        for (coll.indexes.items) |ix| try names.append(ctx.gpa, ix.name);
        for (names.items) |nm| _ = try ctx.engine.drop_index(db_name, coll_name, nm);
    } else if (arg == .string) {
        if (std.mem.eql(u8, arg.string, "_id_")) {
            return invalid_arg(reply, "cannot drop the _id index");
        }
        if (!try ctx.engine.drop_index(db_name, coll_name, arg.string)) {
            return reply.put_error(@intFromEnum(ErrorCode.index_not_found), "IndexNotFound", "index not found with name");
        }
    } else if (arg == .doc) {
        // A key document: drop the index with a matching key pattern.
        const key_value = bson.get_pair(arg.doc, "key") orelse bson.Value{ .doc = arg.doc };
        const key_pairs = switch (key_value) {
            .doc => |p| p,
            else => return bad_value(reply, "dropIndexes index must be a name, key document, or '*'"),
        };
        const target = index.find_by_key_pattern(coll.indexes.items, key_pairs) orelse
            return reply.put_error(@intFromEnum(ErrorCode.index_not_found), "IndexNotFound", "index not found with key pattern");
        _ = try ctx.engine.drop_index(db_name, coll_name, target.name);
    } else {
        return bad_value(reply, "dropIndexes index must be a name, key document, or '*'");
    }

    try reply.put("nIndexesWas", .{ .int32 = n_indexes_was });
    try reply.put_ok();
}

/// The E11000 text drivers parse. One definition for both create-time and
/// write-time conflicts; they differ only in how the dup key is rendered.
fn e11000_message(
    reply: *wire.Reply,
    db_name: []const u8,
    coll_name: []const u8,
    index_name: []const u8,
    key_text: []const u8,
) ![]const u8 {
    return std.fmt.allocPrint(
        reply.arena_alloc(),
        "E11000 duplicate key error collection: {s}.{s} index: {s} dup key: {s}",
        .{ db_name, coll_name, index_name, key_text },
    );
}

/// Field names a document may not carry, for the version this server reports.
///
/// **MongoDB relaxed this in 5.0 and this server reports 4.4.0**, so the rule it
/// owes is the older, stricter one -- and it was not enforced at all: a document
/// with a top-level `$a` was stored, and a client could then never address it,
/// because `{$a: 1}` in a filter is an operator position and not a field. A
/// document nothing can query again is the kind of wrong answer that only shows
/// up much later.
///
/// The two rules differ by path, which is mongod's own asymmetry and not a
/// simplification here:
///
///   - **an insert** refuses a `$`-prefixed name at the *top level*, and any
///     `$`-prefixed name inside `_id`. An embedded document may hold one --
///     `{a: {$b: 1}}` is accepted, and so is the DBRef-shaped `{a: {$db: "x"}}`.
///   - **a replacement** refuses a `$`-prefixed name at *any depth* except the
///     DBRef trio, because pre-5.0 the replacement travelled through the update
///     machinery, which could not tell a field named `$b` from an operator.
///
/// Dots are legal everywhere in both, which is the half a reader expects to be
/// symmetric with dollars and is not.
///
/// The sentence is mongod's shape and the code is `BadValue`; the corpus asserts
/// only that the error is the server's, and mongod 8.3.7 accepts every one of
/// these, so neither could be read off the wire. PLAN §6 records that.
const dbref_keys = [_][]const u8{ "$ref", "$id", "$db" };

fn is_dbref_key(name: []const u8) bool {
    for (dbref_keys) |k| if (std.mem.eql(u8, name, k)) return true;
    return false;
}

fn dollar_prefixed(name: []const u8) bool {
    return name.len > 0 and name[0] == '$';
}

/// The first `$`-prefixed name at any depth, skipping the DBRef trio.
fn nested_dollar_key(pairs: []const bson.Pair, depth: usize) ?[]const u8 {
    if (depth > 16) return null;
    for (pairs) |p| {
        if (dollar_prefixed(p.key) and !is_dbref_key(p.key)) return p.key;
        switch (p.value) {
            .doc => |sub| if (nested_dollar_key(sub, depth + 1)) |bad| return bad,
            .array => |items| for (items) |item| {
                if (item == .doc) {
                    if (nested_dollar_key(item.doc, depth + 1)) |bad| return bad;
                }
            },
            else => {},
        }
    }
    return null;
}

/// The offending name in a document about to be inserted, or null.
fn insert_storage_violation(pairs: []const bson.Pair) ?[]const u8 {
    for (pairs) |p| {
        if (dollar_prefixed(p.key)) return p.key;
        // `_id` is the one field whose *interior* is judged: it is the key the
        // whole database addresses a document by, and a `$`-prefixed name in it
        // is one no filter can spell.
        if (std.mem.eql(u8, p.key, "_id") and p.value == .doc) {
            for (p.value.doc) |sub| if (dollar_prefixed(sub.key)) return sub.key;
        }
    }
    return null;
}

/// The offending name in a replacement document, or null.
fn replacement_storage_violation(pairs: []const bson.Pair) ?[]const u8 {
    return nested_dollar_key(pairs, 0);
}

/// mongod's sentence for both, with the name it refused.
fn storage_refusal(reply: *wire.Reply, name: []const u8) ![]const u8 {
    return std.fmt.allocPrint(
        reply.arena_alloc(),
        "The dollar ($) prefixed field '{s}' in '{s}' is not valid for storage.",
        .{ name, name },
    );
}

/// Render the key pattern with placeholder values for a createIndexes
/// duplicate-key error (no specific document is involved).
fn render_spec_key(reply: *wire.Reply, key_pairs: []const bson.Pair) ![]const u8 {
    const arena = reply.arena_alloc();
    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(arena);
    try out.append(arena, '{');
    for (key_pairs, 0..) |p, i| {
        if (i > 0) try out.appendSlice(arena, ", ");
        try out.appendSlice(arena, p.key);
        try out.appendSlice(arena, ": ?");
    }
    try out.append(arena, '}');
    return out.toOwnedSlice(arena);
}

// ---------------------------------------------------------------------------
// CRUD
// ---------------------------------------------------------------------------

fn cmd_insert(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "insert requires $db");
    const coll_name = str_arg(msg.body.get("insert")) orelse return bad_value(reply, "insert requires a collection name");

    const docs = try batch_arg(msg, reply, "insert", "documents") orelse return;
    if (ctx.retry) |*r| {
        if (try r.begin(ctx, reply, msg, "insert", docs.len, 0)) return;
    }

    const ordered = ordered_arg(msg);
    var inserted: i64 = 0;
    var write_errors: std.ArrayListUnmanaged(bson.Value) = .empty;
    defer write_errors.deinit(reply.arena_alloc());

    // Group commit: one fsync for the whole batch instead of one per document.
    // Nothing to open or close here -- appends never sync, and the dispatch
    // epilogue is the single commit point. It runs on every return path, so a
    // failed doc (writeErrors) or a hard error still syncs what was appended,
    // and does it after the collection lock is released.
    for (docs, 0..) |*doc, i| {
        // Judged before anything else this statement does: a name this server
        // will not store is a per-statement failure, so the rest of the batch
        // still runs and `ordered` still decides where it stops.
        if (insert_storage_violation(doc.pairs)) |bad| {
            const mark = reply.pairs.items.len;
            try bad_value(reply, try storage_refusal(reply, bad));
            try write_errors.append(reply.arena_alloc(), try take_write_error(reply, mark, i));
            if (ordered) break;
            continue;
        }
        // A statement this session has already run under this transaction
        // number answers from the record without touching the engine -- which
        // is what keeps a retried insert from minting a second `_id` for a
        // document that arrived without one.
        if (ctx.retry) |*r| {
            if (try r.replay(i)) |seen| {
                inserted += seen.n;
                continue;
            }
            r.claim_stmt(ctx, i);
        }
        // Inside a transaction the document is buffered rather than inserted:
        // it becomes visible when `commitTransaction` applies the whole buffer,
        // and disappears if the transaction aborts. The `_id` is minted here
        // so the reply can name it and so two buffered documents cannot end up
        // sharing one.
        if (ctx.txn) |claim| {
            const bytes = try ctx.engine.serialize_with_id(doc, ctx.oid_gen);
            defer ctx.gpa.free(bytes);
            var id_arena = std.heap.ArenaAllocator.init(ctx.gpa);
            defer id_arena.deinit();
            const id = (try encoded_id(id_arena.allocator(), bytes)).?;
            // **A duplicate `_id` is answered here, not at the commit.**
            // Deferring it was the design's simplification and it is the wrong
            // one: mongod raises E11000 on the statement, and a client that is
            // told `ok` writes three more statements against a transaction that
            // can no longer commit. Detected against the transaction's own view
            // -- the committed `_id_` index *and* what this transaction has
            // already buffered -- because both are duplicates and only the
            // second is invisible to the engine.
            if (try txn_duplicate_id(ctx, claim, db_name, coll_name, id)) {
                const e = try reply.arena_alloc().alloc(bson.Pair, 5);
                e[0] = .{ .key = "index", .value = .{ .int32 = @intCast(i) } };
                e[1] = .{ .key = "code", .value = .{ .int32 = @intFromEnum(ErrorCode.duplicate_key) } };
                e[2] = .{ .key = "errmsg", .value = .{ .string = try duplicate_key_message(ctx, reply, db_name, coll_name, doc) } };
                put_dup_key(e, 3, try dup_key_fields(ctx, reply, db_name, coll_name, doc));
                try write_errors.append(reply.arena_alloc(), .{ .doc = e });
                if (ordered) break;
                continue;
            }
            try ctx.engine.sessions.txn_buffer(
                ctx.io,
                claim.session,
                .insert,
                db_name,
                coll_name,
                id,
                bytes,
            );
            inserted += 1;
            continue;
        }
        if (ctx.engine.insert(db_name, coll_name, doc, ctx.oid_gen)) |_| {
            inserted += 1;
            // Only what succeeded: a statement that failed is not recorded, so
            // the retry re-executes and fails again rather than replaying a
            // success that never happened. Measured.
            if (ctx.retry) |*r| r.record(i, .{ .n = 1 });
        } else |err| {
            switch (err) {
                error.DuplicateKey, error.DuplicateKeyIndex => {
                    const e = try reply.arena_alloc().alloc(bson.Pair, 5);
                    e[0] = .{ .key = "index", .value = .{ .int32 = @intCast(i) } };
                    e[1] = .{ .key = "code", .value = .{ .int32 = @intFromEnum(ErrorCode.duplicate_key) } };
                    e[2] = .{ .key = "errmsg", .value = .{ .string = try duplicate_key_message(ctx, reply, db_name, coll_name, doc) } };
                    put_dup_key(e, 3, try dup_key_fields(ctx, reply, db_name, coll_name, doc));
                    try write_errors.append(reply.arena_alloc(), .{ .doc = e });
                },
                // Measured: a per-document writeError with `ok: 1`, not a
                // command error -- the rest of the batch still goes in.
                error.HashedArray => try write_errors.append(
                    reply.arena_alloc(),
                    try hashed_array_write_error(reply, i),
                ),
                else => return err,
            }
            if (ordered) break;
        }
    }

    try reply.put("n", .{ .int32 = @intCast(inserted) });
    if (write_errors.items.len > 0) {
        // Copy into the reply arena: write_errors is freed when this command
        // returns, before the reply is serialized.
        const arr = try reply.arena_alloc().alloc(bson.Value, write_errors.items.len);
        @memcpy(arr, write_errors.items);
        try reply.put("writeErrors", .{ .array = arr });
    }
    if (ctx.retry) |*r| try r.report(reply);
    try reply.put_ok();
}

/// Parse a `batchSize`-shaped option. Null means the error reply is already
/// written. `zero_is_default` distinguishes `find`, where 0 is a real request for
/// an empty batch, from `getMore`, where mongod reads it as "no document target"
/// -- which is also what an absent field means.
fn batch_size_arg(
    reply: *wire.Reply,
    v: bson.Value,
    label: []const u8,
    zero_is_default: bool,
) !??u32 {
    const n = int_value(v) orelse {
        const text = try std.fmt.allocPrint(reply.arena_alloc(), "{s} must be a number", .{label});
        try bad_value(reply, text);
        return null;
    };
    if (n < 0) {
        const text = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "{s} value must be non-negative",
            .{label},
        );
        try bad_value(reply, text);
        return null;
    }
    if (n == 0 and zero_is_default) return @as(?u32, null);
    return @as(?u32, std.math.cast(u32, n) orelse std.math.maxInt(u32));
}

/// The `find` options that shape the cursor rather than the query.
const CursorOpts = struct {
    batch_size: ?u32 = null,
    /// One batch and no cursor. Set explicitly, and also by a negative `limit`.
    single_batch: bool = false,
    no_timeout: bool = false,
};

/// Parse the cursor-shaping options, or write an error reply and return null.
fn parse_cursor_opts(reply: *wire.Reply, msg: *wire.Message) !?CursorOpts {
    // Every tailable form is refused, and that is parity rather than a gap:
    // mongod rejects a tailable cursor on a non-capped collection, and this
    // engine has no capped collections at all. Silently ignoring the flag would
    // be worse than erroring -- the cursor would report EOF and a driver's tail
    // loop would exit, which reads to the application as data loss.
    if (bool_arg(msg.body.get("tailable")) orelse false) {
        try bad_value(reply, "tailable cursor requested on non capped collection");
        return null;
    }
    if (bool_arg(msg.body.get("awaitData")) orelse false) {
        try bad_value(reply, "Cannot set 'awaitData' without also setting 'tailable'");
        return null;
    }

    var opts = CursorOpts{};
    if (msg.body.get("batchSize")) |v| {
        opts.batch_size = try batch_size_arg(reply, v, "batchSize", false) orelse return null;
    }
    opts.single_batch = bool_arg(msg.body.get("singleBatch")) orelse false;
    opts.no_timeout = bool_arg(msg.body.get("noCursorTimeout")) orelse false;
    return opts;
}

/// Whether a source may outlive the request that built it.
///
/// Only a snapshot can fail this: it is the one arm that pins bytes proportional
/// to the result set, and holding a large one for the idle timeout times the
/// number of live cursors is exactly what `cursor_buffer_max` exists to prevent.
/// Over the bound the caller emits everything in one batch instead -- which is
/// what this server did before cursors existed.
fn source_keepable(source: cursor.Source) bool {
    const buffered = switch (source) {
        .buffered => |b| b,
        else => return true,
    };
    var total: u64 = 0;
    for (buffered.docs) |d| total += d.len;
    return total <= cursor_buffer_max;
}

fn cmd_find(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    if (try refuse_let(msg, reply, "Unrecognized field 'let'")) return;
    const db_name = msg.db_name() orelse return invalid_arg(reply, "find requires $db");
    const coll_name = str_arg(msg.body.get("find")) orelse return bad_value(reply, "find requires a collection name");
    // A missing `filter` is `{}` -- measured, and recorded in PLAN §6 as a
    // divergence since M4: this answered BadValue where mongod defaults it. It
    // surfaced through the transaction suite, which sends `find` without one.
    // A `filter` that is present and not a document is still an error.
    var filter = if (msg.body.get("filter")) |f| doc_arg(f) orelse {
        // TypeMismatch, not BadValue, and the field path is the IDL request
        // type's -- `find` names `FindCommandRequest` where every other command
        // names itself, which this file already reproduces for `readConcern`.
        // The other half of the same PLAN §6 row.
        return wrong_type_dynamic(reply, "FindCommandRequest.filter", f, "object");
    } else &.{};
    if (try refuse_filter_ctx(ctx, reply, &filter)) return;
    const sort_keys = try parse_sort_keys(reply, msg.body.get("sort"));
    const proj_pairs = doc_arg(msg.body.get("projection"));
    const skip: u64 = int_arg(msg.body.get("skip")) orelse 0;
    const limit_raw = int_value(msg.body.get("limit")) orelse 0;
    const opts = try parse_cursor_opts(reply, msg) orelse return;

    // A negative limit is the historical `ntoreturn` shape: this many documents
    // in exactly one batch. Drivers translate it before sending, but the wire
    // form is still legal.
    const single_batch = opts.single_batch or limit_raw < 0;
    const limit: u64 = @abs(limit_raw);
    const target = cursor.batch_target(opts.batch_size, true);

    // A find on a namespace that does not exist is an empty cursor, not an
    // error, and the ordinary path below says exactly that.
    const coll = ctx.engine.get_collection(db_name, coll_name);

    var arena = std.heap.ArenaAllocator.init(ctx.gpa);
    var arena_owned = false;
    defer if (!arena_owned) arena.deinit();

    // Whether this reply is the whole answer, which is what makes the top-k
    // sort shortcut legal -- it leaves everything past k unspecified, and an
    // open cursor would later need those documents.
    const closes_here = single_batch or (limit > 0 and limit <= (target orelse 0));

    var feed = try find_feed(ctx, reply, &arena, coll, .{
        .db_name = db_name,
        .coll_name = coll_name,
        .filter = filter,
        .sort_keys = sort_keys,
        .skip = skip,
        .limit = limit,
        .closes_here = closes_here,
    });

    var values: std.ArrayListUnmanaged(bson.Value) = .empty;
    const exhausted = try fill_batch(ctx, reply, coll, &feed, filter, proj_pairs, target, &values);

    var cursor_id: i64 = 0;
    if (!exhausted and !single_batch and source_keepable(feed.source)) {
        cursor_id = keep_find_cursor(ctx, &arena, coll, &feed, .{
            .db = db_name,
            .coll = coll_name,
        }, filter, proj_pairs, opts);
        arena_owned = cursor_id != 0;
    }
    // No cursor, but documents still to come: one batch holding the rest.
    if (cursor_id == 0 and !exhausted and !single_batch) {
        _ = try fill_batch(ctx, reply, coll, &feed, filter, proj_pairs, null, &values);
    }

    const ns = try format_namespace(reply, db_name, coll_name);
    const batch = try cursor_doc(reply, cursor_id, ns, "firstBatch", values.items);
    try reply.put("cursor", .{ .doc = batch });
    try reply.put_ok();
}

/// Register the remainder of a `find` as a cursor, returning its id or 0.
fn keep_find_cursor(
    ctx: *Context,
    arena: *std.heap.ArenaAllocator,
    coll: ?*Collection,
    feed: *const Feed,
    ns: cursor.Ns,
    filter: []const bson.Pair,
    proj_pairs: ?[]const bson.Pair,
    opts: CursorOpts,
) i64 {
    // Serialized before the arena is handed over: `open_cursor` takes it by
    // value, so anything allocated after that call would be invisible to the copy
    // the cursor keeps.
    const a = arena.allocator();
    const filter_bytes = serialize_pairs(a, filter) catch return 0;
    const proj_bytes = if (proj_pairs) |pp| (serialize_pairs(a, pp) catch return 0) else "";
    return open_cursor(ctx, arena.*, .{
        .ns = ns,
        .layout_epoch = if (coll) |c| c.layout_epoch else 0,
        .filter_bytes = filter_bytes,
        .proj_bytes = proj_bytes,
        .remaining_limit = feed.remaining_limit,
        .batch_size = opts.batch_size,
        .no_timeout = opts.no_timeout,
        // feed.source, not the source it started as: the first batch advanced it,
        // and for a stream that advance *is* the resume point.
        .source = feed.source,
    });
}

/// Everything `find_feed` needs that is not a lock or an arena.
const FindRequest = struct {
    db_name: []const u8,
    coll_name: []const u8,
    filter: []const bson.Pair,
    sort_keys: []const query.SortKey,
    skip: u64,
    limit: u64,
    closes_here: bool,
};

/// Choose the source for a `find` and open the feed that fills its first batch.
///
/// A whole-index walk is served without materializing anything: the cursor
/// remembers a key and an offset, so this is what makes `find({})` over a
/// collection larger than memory possible at all. Every other shape collects its
/// matches first, exactly as before cursors existed.
fn find_feed(
    ctx: *Context,
    reply: *wire.Reply,
    arena: *std.heap.ArenaAllocator,
    coll: ?*Collection,
    req: FindRequest,
) !Feed {
    const remaining: ?u64 = if (req.limit == 0) null else req.limit;

    // One plan for the whole request: `stream_shape` reads it to decide whether a
    // resumable walk is possible, and the fallback scan reuses it instead of
    // planning the same query a second time.
    var plan_opt = if (coll) |c|
        try index.plan(ctx.gpa, &c.id_index, c.indexes.items, req.filter, req.sort_keys)
    else
        null;
    defer if (plan_opt) |*p| p.deinit(ctx.gpa);
    const plan: ?*const index.Plan = if (plan_opt) |*p| p else null;

    // A transaction's `find` cannot stream: the answer is the committed matches
    // *plus* this transaction's own unapplied writes, and a resumable walk over
    // index offsets has nowhere to put a document that is not in the index yet.
    // So it materializes, which is the same arm a sort no index provides takes.
    if (coll != null and ctx.txn == null) {
        const c = coll.?;
        if (stream_shape(c, plan, req.sort_keys)) |st| {
            var feed = Feed{ .source = .{ .stream = st }, .remaining_limit = remaining };
            feed.scan = open_scan(c, &feed.source.stream);
            // `skip` is consumed once, here, through the same anchor the batch
            // uses -- which is what lets a cursor whose entire first batch falls
            // inside the skipped prefix still resume from the right place.
            try stream_skip(ctx, c, &feed, req.filter, req.skip);
            return feed;
        }
    }

    // Documents needed to fill the page, counting the skipped prefix; 0 means
    // unbounded. Only an index-ordered scan may stop there.
    const page_end: usize = if (req.limit == 0) 0 else blk: {
        // Both cast, and both fall back to unbounded when they do not fit. On a
        // 64-bit target `usize` is `u64` and neither cast can fail, so this is the
        // same arithmetic it always was; on a 32-bit one a `skip` or `limit` past
        // 4 billion means "do not stop early", which is slower and never wrong.
        // `req.limit` was added at `u64` and assigned to a `usize`, which only ever
        // type-checked because the two happened to be the same width.
        const skip_usize = std.math.cast(usize, req.skip) orelse break :blk 0;
        const limit_usize = std.math.cast(usize, req.limit) orelse break :blk 0;
        break :blk skip_usize +| limit_usize;
    };
    // Lives only until `find_source` copies what it needs into `arena`.
    var matched: std.ArrayListUnmanaged(u64) = .empty;
    defer matched.deinit(ctx.gpa);
    var index_sorted = false;
    _ = try scan_planned(
        ctx,
        req.db_name,
        req.coll_name,
        req.filter,
        page_end,
        &matched,
        req.sort_keys,
        &index_sorted,
        plan,
    );
    if (coll == null) {
        assert_msg(matched.items.len == 0, "find matched in a collection that does not exist");
    }
    const shape = SourceShape{
        .sort_keys = req.sort_keys,
        .index_sorted = index_sorted,
        .skip = req.skip,
        .page_end = page_end,
        .closes_here = req.closes_here,
    };
    if (ctx.txn) |claim| {
        const source = try transaction_source(
            ctx,
            reply,
            arena,
            coll,
            matched.items,
            shape,
            claim,
            req,
        );
        return .{ .source = source, .remaining_limit = remaining };
    }
    const source = try find_source(reply, arena, coll, matched.items, shape);
    return .{ .source = source, .remaining_limit = remaining };
}

/// How `find_source` should turn a match list into a source.
const SourceShape = struct {
    sort_keys: []const query.SortKey,
    index_sorted: bool,
    skip: u64,
    page_end: usize,
    closes_here: bool,
};

/// Build the source `find` pulls from, with `skip` already consumed.
///
/// The query shape decides which source is possible. An index-ordered scan
/// yields offsets -- 8 bytes apiece, and valid until the collection is rebuilt.
/// A sort no index provides had to materialize and order every match, so there
/// is no ordered offset list to point at and the remainder is snapshotted.
fn find_source(
    reply: *wire.Reply,
    arena: *std.heap.ArenaAllocator,
    coll: ?*Collection,
    matched: []const u64,
    shape: SourceShape,
) !cursor.Source {
    const c = coll orelse return .{ .offsets = .{ .items = &.{} } };

    // A slice index is `usize` and `skip` is `u64`. The two are the same width on a
    // 64-bit target, which is why neither of the two slicings below ever needed
    // saying until 32-bit entered the picture. Saturating at `maxInt` rather than at
    // either length keeps one cast for both: a skip that does not fit `usize` is
    // larger than any list this can be holding, so both comparisons take their else
    // branch and skip everything -- which is the same answer.
    const skip: usize = std.math.cast(usize, shape.skip) orelse std.math.maxInt(usize);

    if (shape.sort_keys.len == 0 or shape.index_sorted) {
        // Already in the order the client asked for, so skip is a slice.
        const rest = if (skip < matched.len) matched[skip..] else &.{};
        return .{ .offsets = .{ .items = try arena.allocator().dupe(u64, rest) } };
    }

    // Ordering needs the values: materialize into the reply arena and sort.
    const reply_arena = reply.arena_alloc();
    var tree_docs: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    for (matched) |off| try tree_docs.append(reply_arena, try doc_tree(reply_arena, c, off));
    if (shape.closes_here and shape.page_end > 0 and shape.page_end *| 4 <= tree_docs.items.len) {
        try query.sort_docs_top_k(reply_arena, tree_docs.items, shape.sort_keys, shape.page_end);
    } else {
        try query.sort_docs(reply_arena, tree_docs.items, shape.sort_keys);
    }
    const rest = if (skip < tree_docs.items.len) tree_docs.items[skip..] else &.{};
    return buffered_source(arena.allocator(), rest);
}

/// What a `find` inside a transaction answers: the committed matches, plus the
/// transaction's own writes that match the same filter.
///
/// Additive, because only inserts are buffered -- an insert cannot hide or
/// change a committed document, so the overlay never has to remove one. The
/// moment updates and deletes join the buffer this becomes a merge, and the
/// comment is here so that is a deliberate step rather than a surprise.
///
/// Every committed match is recorded in the read set on the way past. Recorded
/// here rather than in `scan_planned` because this is the one place that knows
/// the read belongs to a transaction *and* still has the bytes: a hash needs
/// the document, and by the time a batch is filled the offsets are gone.
fn transaction_source(
    ctx: *Context,
    reply: *wire.Reply,
    arena: *std.heap.ArenaAllocator,
    coll: ?*Collection,
    matched: []const u64,
    shape: SourceShape,
    claim: TxnClaim,
    req: FindRequest,
) !cursor.Source {
    const reply_arena = reply.arena_alloc();
    var view: std.ArrayListUnmanaged(ViewDoc) = .empty;
    try transaction_view(
        ctx,
        claim,
        reply_arena,
        req.db_name,
        req.coll_name,
        req.filter,
        matched,
        coll,
        &view,
    );
    var docs: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    for (view.items) |d| try docs.append(reply_arena, try doc_tree_bytes(reply_arena, d.bytes));

    if (shape.sort_keys.len > 0) {
        // Always the full sort, never the top-k shortcut: the overlay means the
        // list is not the one `page_end` was computed against.
        try query.sort_docs(reply_arena, docs.items, shape.sort_keys);
    }
    const skip: usize = std.math.cast(usize, shape.skip) orelse std.math.maxInt(usize);
    const rest = if (skip < docs.items.len) docs.items[skip..] else &.{};
    return buffered_source(arena.allocator(), rest);
}

/// What one update statement inside a transaction was asked to do.
const TxnUpdate = struct {
    db: []const u8,
    coll: []const u8,
    filter: []const bson.Pair,
    u_doc: []const bson.Pair,
    u_pipeline: ?[]const bson.Value,
    opts: update.Options,
    multi: bool,
    upsert: bool,
    /// Committed candidates, already matched by the scan.
    matched: []const u64,
    diag: *update.Diagnostic,
    fdiag: *query.FilterDiagnostic,
    /// Where an upsert leaves the `_id` it minted, for the caller's `upserted`
    /// array. Null stays null when the statement upserted nothing.
    upserted: *?bson.Value,
};

/// An update inside a transaction: apply the operators now, buffer the result.
///
/// The operators run here rather than at commit for a reason worth stating: a
/// buffered `{$inc: {n: 1}}` re-applied at commit would run against whatever
/// the document had become by then, which is a different update from the one
/// the client wrote. So the *result* is buffered, and whether the document it
/// was computed from still exists is the read set's question.
///
/// Returns null when it has written an error reply.
fn transaction_update(
    ctx: *Context,
    reply: *wire.Reply,
    claim: TxnClaim,
    req: TxnUpdate,
) !?struct { matched: i64, modified: i64 } {
    const arena = reply.arena_alloc();
    var view: std.ArrayListUnmanaged(ViewDoc) = .empty;
    try transaction_view(
        ctx,
        claim,
        arena,
        req.db,
        req.coll,
        req.filter,
        req.matched,
        ctx.engine.get_collection(req.db, req.coll),
        &view,
    );

    if (view.items.len == 0) {
        if (!req.upsert) return .{ .matched = 0, .modified = 0 };
        // The document an upsert would have inserted, buffered as an insert --
        // which is what it is, and it makes `n`/`nModified` come out the way
        // the non-transactional path reports them.
        const new_doc = (try build_upsert_doc(
            reply,
            ctx,
            req.filter,
            req.u_doc,
            req.u_pipeline,
            req.opts,
            req.diag,
        )) orelse return null;
        const bytes = try ctx.engine.serialize_with_id(new_doc, ctx.oid_gen);
        defer ctx.gpa.free(bytes);
        const id = (try encoded_id(arena, bytes)).?;
        try ctx.engine.sessions.txn_buffer(ctx.io, claim.session, .insert, req.db, req.coll, id, bytes);
        // Reported exactly as the non-transactional upsert reports itself:
        // `n: 1`, `nModified: 0`, and an `upserted` entry naming the `_id` --
        // measured on mongod, where a transaction changes none of that. The
        // `_id` has to come from the serialized bytes rather than the tree,
        // because that is where it was minted.
        var stored = try bson.Document.parse(arena, bytes);
        req.upserted.* = stored.get("_id") orelse bson.Value.null;
        return .{ .matched = 1, .modified = 0 };
    }

    const limit: usize = if (req.multi) view.items.len else 1;
    var modified: i64 = 0;
    for (view.items[0..limit]) |d| {
        const doc = try doc_tree_bytes(arena, d.bytes);
        const copy = if (req.u_pipeline) |stages|
            (try apply_update_pipeline(ctx, reply, stages, doc, null)) orelse return null
        else blk: {
            const c = try clone_doc(reply, doc);
            update.apply(c, &.{ .arena = undefined, .pairs = req.u_doc }, req.opts) catch |err| {
                try update_refusal_filter(reply, err, req.diag.*, req.fdiag.*);
                return null;
            };
            break :blk c;
        };
        const bytes = try ctx.engine.serialize_with_id(copy, ctx.oid_gen);
        defer ctx.gpa.free(bytes);
        // `nModified` counts documents the update altered, and the comparison
        // is the same one the storage layer makes for a non-transactional
        // write: identical bytes are not a modification.
        if (!std.mem.eql(u8, bytes, d.bytes)) modified += 1;
        try ctx.engine.sessions.txn_buffer(
            ctx.io,
            claim.session,
            .replace,
            req.db,
            req.coll,
            d.id,
            bytes,
        );
    }
    return .{ .matched = @intCast(limit), .modified = modified };
}

/// A delete inside a transaction: every document its own view matches, buffered
/// by `_id`.
fn transaction_delete(
    ctx: *Context,
    reply: *wire.Reply,
    claim: TxnClaim,
    db_name: []const u8,
    coll_name: []const u8,
    filter: []const bson.Pair,
    matched: []const u64,
    limit_one: bool,
) !i64 {
    const arena = reply.arena_alloc();
    var view: std.ArrayListUnmanaged(ViewDoc) = .empty;
    try transaction_view(
        ctx,
        claim,
        arena,
        db_name,
        coll_name,
        filter,
        matched,
        ctx.engine.get_collection(db_name, coll_name),
        &view,
    );
    if (view.items.len == 0) return 0;
    const limit: usize = if (limit_one) 1 else view.items.len;
    for (view.items[0..limit]) |d| {
        try ctx.engine.sessions.txn_buffer(
            ctx.io,
            claim.session,
            .remove,
            db_name,
            coll_name,
            d.id,
            "",
        );
    }
    return @intCast(limit);
}

/// Buffer one write for the transaction this command belongs to, taking the
/// `_id` from the document itself.
///
/// `findAndModify` is the caller: it has three write points and its own reply
/// to build around them, so routing it through `transaction_update` would mean
/// teaching that function to return document images. Buffering in place keeps
/// the branch structure -- and the reply -- exactly as the non-transactional
/// path has it.
/// Whether this `_id` is already present in the transaction's view of the
/// namespace: committed, or buffered by this transaction and not since removed.
///
/// The buffer is walked in write order and the *last* entry wins, because a
/// transaction that inserted a document and then deleted it may insert it
/// again -- which the upstream `bulk` case does in its first three statements.
fn txn_duplicate_id(
    ctx: *Context,
    claim: TxnClaim,
    db_name: []const u8,
    coll_name: []const u8,
    id: []const u8,
) !bool {
    var present = false;
    if (ctx.engine.get_collection(db_name, coll_name)) |c| {
        present = c.id_index.lookup_exact(id) != null;
    }
    var it = claim.session.txn_iter();
    while (it.next()) |e| {
        if (!std.mem.eql(u8, e.db, db_name)) continue;
        if (!std.mem.eql(u8, e.coll, coll_name)) continue;
        if (!std.mem.eql(u8, e.id, id)) continue;
        present = switch (e.op) {
            .remove => false,
            .insert, .replace => true,
            .create, .create_index => present,
        };
    }
    return present;
}

fn buffer_txn_write(
    ctx: *Context,
    claim: TxnClaim,
    op: session.TxnOp,
    db_name: []const u8,
    coll_name: []const u8,
    doc: *const bson.Document,
) !void {
    const bytes = try ctx.engine.serialize_with_id(doc, ctx.oid_gen);
    defer ctx.gpa.free(bytes);
    var id_arena = std.heap.ArenaAllocator.init(ctx.gpa);
    defer id_arena.deinit();
    const id = (try encoded_id(id_arena.allocator(), bytes)).?;
    try ctx.engine.sessions.txn_buffer(
        ctx.io,
        claim.session,
        op,
        db_name,
        coll_name,
        id,
        if (op == .remove) "" else bytes,
    );
}

/// One document as a transaction sees it.
const ViewDoc = struct {
    /// `bson.encode_key` of the `_id`, owned by the caller's arena.
    id: []const u8,
    bytes: []const u8,
    /// Whether this document is in the engine. A committed one goes into the
    /// read set; one the transaction wrote cannot conflict with itself.
    committed: bool,
};

/// Every document in one namespace that a transaction can see and that matches
/// `filter`: the committed ones with its own buffer applied over them, plus the
/// documents the buffer added.
///
/// This is the merge the append-only overlay became once updates and deletes
/// could be buffered. A buffered `replace` supersedes the committed document
/// under the same `_id`; a buffered `remove` hides it; a buffered `insert`
/// adds one. Later entries win over earlier ones, which is what makes two
/// updates to one document inside a transaction mean the second.
///
/// The filter is applied *after* the buffer, not before: a document the
/// transaction changed matches on what it changed it to, which is the whole
/// point of reading your own writes.
fn transaction_view(
    ctx: *Context,
    claim: TxnClaim,
    arena: std.mem.Allocator,
    db_name: []const u8,
    coll_name: []const u8,
    filter: []const bson.Pair,
    matched: []const u64,
    coll: ?*Collection,
    out: *std.ArrayListUnmanaged(ViewDoc),
) !void {
    // Committed matches first, in the order the scan produced them.
    if (coll) |c| {
        for (matched) |off| {
            const bytes = c.doc_bytes(off);
            const id = try encoded_id(arena, bytes) orelse continue;
            // **What this document was when the transaction began.** The scan
            // found what is current; a transaction must see its own world, so a
            // document written after the snapshot resolves to the version before
            // that write -- or to nothing, if the write was its insert. This is
            // what makes a second transaction's read still answer nothing after
            // the first one commits.
            switch (ctx.engine.doc_versions.as_of(
                ctx.io,
                db_name,
                coll_name,
                id,
                claim.session.txn_snapshot,
            )) {
                .current => try out.append(arena, .{ .id = id, .bytes = bytes, .committed = true }),
                .older => |old_off| try out.append(arena, .{
                    .id = id,
                    .bytes = c.doc_bytes(old_off),
                    .committed = true,
                }),
                // It did not exist yet, so it is not in this transaction's view.
                .absent => {},
                // The history this read needed is gone. Refused rather than
                // answered from the present, which is the whole point of having
                // a horizon.
                .too_old => return error.SnapshotTooOld,
            }
        }
    }

    // Then the buffer, in write order, over the top.
    var it = claim.session.txn_iter();
    while (it.next()) |e| {
        if (!std.mem.eql(u8, e.db, db_name)) continue;
        if (!std.mem.eql(u8, e.coll, coll_name)) continue;
        var found: ?usize = null;
        for (out.items, 0..) |have, i| {
            if (std.mem.eql(u8, have.id, e.id)) found = i;
        }
        switch (e.op) {
            // A namespace or an index, not a document: nothing to merge into a
            // view of one.
            .create, .create_index => {},
            .remove => {
                if (found) |i| _ = out.orderedRemove(i);
            },
            // **Copied, not aliased.** `e.doc` is a slice *into the session's
            // transaction buffer*, and a caller that walks this view while
            // buffering more writes -- `transaction_update` with `multi: true`
            // is exactly that -- grows the buffer under its own feet. The
            // failure it produced was not a wrong answer but an InvalidBson
            // from parsing freed memory, and it depended on when the list
            // happened to reallocate: six documents failed, eight passed,
            // twelve failed again. A committed document needs no copy -- it
            // lives in the slab, under the collection lock this holds.
            .insert, .replace => if (found) |i| {
                out.items[i] = .{
                    .id = out.items[i].id,
                    .bytes = try arena.dupe(u8, e.doc),
                    .committed = false,
                };
            } else {
                try out.append(arena, .{
                    .id = try arena.dupe(u8, e.id),
                    .bytes = try arena.dupe(u8, e.doc),
                    .committed = false,
                });
            },
        }
    }

    // Filter last, and drop what no longer matches -- a document the
    // transaction changed out of the filter is not in its own view of it.
    var w: usize = 0;
    for (out.items) |d| {
        if (!try doc_matches(ctx, filter, d.bytes)) continue;
        out.items[w] = d;
        w += 1;
    }
    out.shrinkRetainingCapacity(w);

    // Everything committed that survived is what this transaction is relying
    // on, so it goes into the read set.
    for (out.items) |d| {
        if (!d.committed) continue;
        try ctx.engine.sessions.txn_read(
            ctx.io,
            claim.session,
            db_name,
            coll_name,
            d.id,
            std.hash.XxHash3.hash(0, d.bytes),
        );
    }
}

/// `bson.encode_key` of a stored document's `_id`, in `arena`.
fn encoded_id(arena: std.mem.Allocator, bytes: []const u8) !?[]const u8 {
    const id_value = (try bson.get_at(arena, bytes, "_id")) orelse return null;
    var enc: std.ArrayListUnmanaged(u8) = .empty;
    try bson.encode_key(id_value, arena, &enc);
    return enc.items;
}

/// Put one document the transaction read into its read set, keyed by `_id`.
fn record_transaction_read(
    ctx: *Context,
    claim: TxnClaim,
    db_name: []const u8,
    coll_name: []const u8,
    bytes: []const u8,
) !void {
    var id_arena = std.heap.ArenaAllocator.init(ctx.gpa);
    defer id_arena.deinit();
    const id_value = (try bson.get_at(id_arena.allocator(), bytes, "_id")) orelse return;
    var id_enc: std.ArrayListUnmanaged(u8) = .empty;
    defer id_enc.deinit(ctx.gpa);
    try bson.encode_key(id_value, ctx.gpa, &id_enc);
    try ctx.engine.sessions.txn_read(
        ctx.io,
        claim.session,
        db_name,
        coll_name,
        id_enc.items,
        std.hash.XxHash3.hash(0, bytes),
    );
}

/// Serialize `pairs` into `arena`. A cursor cannot keep the parsed form: those
/// pairs point into the per-request message arena.
fn serialize_pairs(arena: std.mem.Allocator, pairs: []const bson.Pair) ![]const u8 {
    var buf: std.ArrayListUnmanaged(u8) = .empty;
    try bson.write_doc(pairs, arena, &buf);
    return buf.items;
}

/// Collect the documents in `db_name.coll_name` matching `filter`, stopping
/// after `limit` matches (0 = unlimited). Returns the number matched; `out`
/// may be null when only the count is wanted. Every command that scans a
/// collection goes through here, so an index only needs this one call site.
///
/// Candidate generation order: the _id_ fast path (docs map lookup), then a
/// secondary-index plan, then a plain scan. Every candidate is re-checked
/// with the unchanged filter, so an index that over-approximates is merely
/// slow — never wrong. With no index created and no usable _id clause, the
/// plain-scan path is the only one reached.
fn scan_matching(
    ctx: *Context,
    db_name: []const u8,
    coll_name: []const u8,
    filter: []const bson.Pair,
    limit: usize,
    out: ?*std.ArrayListUnmanaged(u64),
) !usize {
    return scan_sorted(ctx, db_name, coll_name, filter, limit, out, &.{}, null);
}

/// `scan_matching` plus the option of having an index produce the ordering.
/// When `sorted` is given it reports whether the candidates came out in
/// `sort` order, in which case the caller must not sort them again — and
/// `limit` is then a genuine early stop rather than an arbitrary subset.
fn scan_sorted(
    ctx: *Context,
    db_name: []const u8,
    coll_name: []const u8,
    filter: []const bson.Pair,
    limit: usize,
    out: ?*std.ArrayListUnmanaged(u64),
    sort: []const query.SortKey,
    sorted: ?*bool,
) !usize {
    return scan_planned(ctx, db_name, coll_name, filter, limit, out, sort, sorted, null);
}

/// `scan_sorted` with the plan supplied. `find` decides between a resumable walk
/// and a materializing scan by looking at the plan, so without this it would plan
/// once to choose and `scan_sorted` would plan the identical query again --
/// `index.plan` flattens the filter's clauses and evaluates every index, both
/// allocating, on the hot read path.
///
/// `prebuilt` is borrowed: the caller keeps ownership, including its `deinit`.
fn scan_planned(
    ctx: *Context,
    db_name: []const u8,
    coll_name: []const u8,
    filter: []const bson.Pair,
    limit: usize,
    out: ?*std.ArrayListUnmanaged(u64),
    sort: []const query.SortKey,
    sorted: ?*bool,
    prebuilt: ?*const index.Plan,
) !usize {
    if (sorted) |flag| flag.* = false;
    // Stopping early is only meaningful when the candidates come out in the
    // order the caller asked for. Without a sort any subset of that size is
    // a valid page; with one, the limit is honoured only if an index turns
    // out to supply the ordering.
    var lim: usize = if (sort.len == 0) limit else 0;
    const coll = ctx.engine.get_collection(db_name, coll_name) orelse return 0;
    var n: usize = 0;

    // Index plan (the implicit _id_ index first, then the secondaries):
    // candidates in index order, re-filtered. A candidate *is* a slab offset
    // now, so the map lookup that used to translate an id into one is gone --
    // and so is the accidental safety net it provided: a stale entry used to be
    // dropped silently by `orelse continue`, where now it resolves to
    // superseded-but-parseable bytes that the re-applied filter might accept.
    // Loud beats silent: a wrong answer a test can see beats a missing
    // candidate nothing can.
    // Candidates arrive as a stream so that a whole-index read never
    // materializes: at the tens-of-GB target a `countDocuments({})` would
    // otherwise build a list of every offset in the collection before the
    // first one is examined. A narrowed plan still materializes, because its
    // multikey/$in dedupe genuinely needs the whole set, and it is bounded by
    // selectivity.
    var offs: std.ArrayListUnmanaged(u64) = .empty;
    defer offs.deinit(ctx.gpa);
    var cands: index.Candidates = undefined;
    // Only plan here when the caller did not; theirs is borrowed, so only ours
    // is freed.
    var owned_plan = if (prebuilt != null)
        null
    else
        try index.plan(ctx.gpa, &coll.id_index, coll.indexes.items, filter, sort);
    defer if (owned_plan) |*p| p.deinit(ctx.gpa);
    const plan_opt: ?*const index.Plan = prebuilt orelse if (owned_plan) |*p| p else null;

    if (plan_opt) |plan| {
        if (sorted) |flag| flag.* = plan.provides_sort;
        if (plan.provides_sort) lim = limit;
        if (plan.full_scan()) {
            cands = if (plan.backward)
                .{ .scan_rev = plan.index.iter_reverse() }
            else
                .{ .scan = plan.index.iter() };
        } else {
            try plan.search(ctx.gpa, &offs);
            cands = .{ .list = .{ .items = offs.items } };
        }
    } else {
        // No usable predicate: every document, in _id order. The docs map was
        // the fallback here, and its iteration order was the hash's; walking
        // the _id_ index instead is ordered, streams, and does not depend on a
        // structure that is going away.
        cands = .{ .scan = coll.id_index.iter() };
    }

    while (cands.next()) |off| {
        if (!try doc_matches(ctx, filter, coll.doc_bytes(off))) continue;
        if (out) |list| try list.append(ctx.gpa, off);
        n += 1;
        if (lim != 0 and n >= lim) break;
    }
    return n;
}

/// A stored document (a slab offset) materialized as a borrowed spine in
/// `arena`: keys and leaf values point into the slab's stable bytes, only
/// the pair/value skeleton is allocated. The arena owns the skeleton, so
/// the result is never deinit'd — the reply arena frees it with the reply.
fn doc_tree(arena: std.mem.Allocator, coll: *const Collection, off: u64) !*const bson.Document {
    return doc_tree_bytes(arena, coll.doc_bytes(off));
}

/// The same borrowed spine over bytes that are already in hand -- the slab for a
/// live scan, or a cursor's own snapshot for a buffered one.
fn doc_tree_bytes(arena: std.mem.Allocator, bytes: []const u8) !*const bson.Document {
    const doc = try arena.create(bson.Document);
    doc.* = bson.Document{ .arena = undefined, .pairs = try bson.spine(arena, bytes) };
    return doc;
}

// ---------------------------------------------------------------------------
// Cursors: filling a batch, and the sources a batch pulls from
// ---------------------------------------------------------------------------

/// Largest snapshot a cursor will copy into its own arena. Mirrors MongoDB's
/// 32 MiB in-memory sort limit, and only the shapes that had to materialize
/// anyway can reach it.
///
/// Over the bound the cursor is *declined* and the whole result goes out in one
/// batch -- exactly what this server did before cursors existed. Declining is
/// the right direction to fail: the alternative, holding the snapshot anyway,
/// pins it for the idle timeout times the number of live cursors.
const cursor_buffer_max: u64 = 32 * 1024 * 1024;

/// The part of a cursor that a batch consumes. Kept separate from
/// `cursor.Cursor` so `find` can fill its first batch and only then decide
/// whether a cursor needs to exist at all.
const Feed = struct {
    source: cursor.Source,
    /// Documents still owed across every remaining batch; null is unbounded.
    remaining_limit: ?u64,
    /// A `.stream` source's live position in the tree, valid for **this request
    /// only**. It is deliberately not part of `cursor.Source`: a tree position
    /// must never outlive the collection lock that made it safe to hold, which is
    /// the whole reason the stored form is a value-typed anchor instead.
    scan: ?Scan = null,

    fn limit_exhausted(self: *const Feed) bool {
        const rem = self.remaining_limit orelse return false;
        return rem == 0;
    }
};

/// A walk over one index, in one direction, for the duration of one request.
const Scan = struct {
    walk: union(enum) {
        fwd: index.Index.Iter,
        rev: index.Index.RevIter,
    },
    /// The entry `peek_bytes` has produced but the batch has not yet accepted.
    /// Held because a batch that turns out to be full must not consume it.
    pending: ?index.Index.Positioned = null,

    fn next(self: *Scan) ?index.Index.Positioned {
        return switch (self.walk) {
            .fwd => |*it| it.positioned(),
            .rev => |*it| it.positioned(),
        };
    }
};

/// The next document the source will yield, *without* consuming it -- a batch
/// that turns out to be full must not swallow a document it cannot carry.
///
/// Candidates whose document no longer matches are consumed and skipped here.
/// That re-check is the index invariant (`src/index.zig`) applied per batch, and
/// it is also what makes a saved offset safe once documents start being
/// recycled: a reused offset either fails the filter or resolves to a document
/// that genuinely matches it.
fn peek_bytes(
    ctx: *Context,
    coll: ?*Collection,
    filter: []const bson.Pair,
    feed: *Feed,
) !?[]const u8 {
    switch (feed.source) {
        // A change stream never reaches this walk: its `getMore` reads the
        // change feed directly, because an event is not a document in a
        // collection and there is nothing here to re-filter it against.
        .change => return null,
        // A snapshot of documents that already matched, and that nothing can
        // mutate underneath us -- so it is not re-filtered.
        .buffered => |*b| {
            if (b.next >= b.docs.len) return null;
            return b.docs[b.next];
        },
        .offsets => |*o| {
            const c = coll orelse return null;
            while (o.next < o.items.len) {
                var bytes = c.doc_bytes(o.items[o.next]);
                // Under a snapshot the scan's answer is only a candidate: what
                // this reader should see is what the document was at its
                // instant. A document written since resolves to its earlier
                // version, and one *inserted* since is not there at all -- which
                // is why the filter runs on the resolved bytes rather than the
                // current ones.
                if (ctx.read_snapshot) |snap| {
                    var id_arena = std.heap.ArenaAllocator.init(ctx.gpa);
                    defer id_arena.deinit();
                    if (try encoded_id(id_arena.allocator(), bytes)) |id| {
                        switch (ctx.engine.doc_versions.as_of(ctx.io, snap.db, snap.coll, id, snap.seq)) {
                            .current => {},
                            .older => |off| bytes = c.doc_bytes(off),
                            .absent => {
                                o.next += 1;
                                continue;
                            },
                            .too_old => return error.SnapshotTooOld,
                        }
                    }
                }
                if (try doc_matches(ctx, filter, bytes)) return bytes;
                o.next += 1;
            }
            return null;
        },
        .stream => {
            const c = coll orelse return null;
            const sc = &(feed.scan orelse return null);
            if (sc.pending) |p| return c.doc_bytes(p.off);
            while (sc.next()) |p| {
                const bytes = c.doc_bytes(p.off);
                if (!try doc_matches(ctx, filter, bytes)) {
                    // A candidate the filter rejects is still progress: the
                    // anchor must move past it, or a resume would walk it again.
                    feed.source.stream.advance(p.key, p.off, p.leaf, p.slot);
                    continue;
                }
                sc.pending = p;
                return bytes;
            }
            return null;
        },
    }
}

fn consume_one(feed: *Feed) void {
    switch (feed.source) {
        // A change stream is read from the feed, never from this walk:
        // `peek_bytes` answers null for it, so nothing is ever consumed. An
        // assertion rather than `unreachable`, which is undefined behaviour in
        // ReleaseFast -- the one build where being wrong about this would be
        // silent.
        .change => assert_msg(false, "a change-stream cursor reached the document walk"),
        .buffered => |*b| b.next += 1,
        .offsets => |*o| o.next += 1,
        .stream => |*st| {
            const sc = &(feed.scan orelse return);
            const p = sc.pending orelse return;
            st.advance(p.key, p.off, p.leaf, p.slot);
            sc.pending = null;
        },
    }
}

/// Resolve the index a `.stream` cursor names. Empty is the implicit `_id_`,
/// which is deliberately kept out of `Collection.indexes` and so is not findable
/// by name.
fn stream_index(coll: *Collection, name: []const u8) ?*const index.Index {
    if (name.len == 0) return &coll.id_index;
    return coll.find_index(name);
}

/// Open this request's walk over the index a `.stream` cursor is following.
///
/// Null means the cursor can never produce another document: the index it was
/// following is gone. The caller turns that into `QueryPlanKilled` rather than
/// an empty batch, because an empty batch would claim the result set ended.
fn open_scan(coll: *Collection, st: *cursor.Stream) ?Scan {
    const ix = stream_index(coll, st.index_name()) orelse return null;
    // A hint is a node id plus a slot, and `reset_tree` recycles ids 0 and 1 as
    // different nodes -- so the hint is only meaningful at the epoch it was
    // taken. The *anchor* is unaffected: it is key bytes and an offset, both
    // values, so an epoch change costs a band walk rather than correctness.
    const trusted = st.index_epoch == ix.epoch;
    st.index_epoch = ix.epoch;

    if (!st.started()) {
        // `batchSize: 0` leaves a cursor with no anchor yet, so a first getMore
        // starts the walk from the beginning rather than resuming.
        return .{ .walk = if (st.backward)
            .{ .rev = ix.iter_reverse() }
        else
            .{ .fwd = ix.iter() } };
    }
    if (st.backward) {
        const r = ix.resume_reverse(
            st.anchor_key(),
            st.anchor_off,
            st.hint_leaf,
            st.hint_slot,
            trusted,
        );
        if (r.capped) return null;
        return .{ .walk = .{ .rev = r.it } };
    }
    const r = ix.resume_forward(
        st.anchor_key(),
        st.anchor_off,
        st.band_index,
        st.hint_leaf,
        st.hint_slot,
        trusted,
    );
    if (r.capped) return null;
    return .{ .walk = .{ .fwd = r.it } };
}

/// Whether this query can be served by walking one index end to end, and if so
/// which index and in which direction.
///
/// This is the shape that lets a cursor outlive its result set: it holds a key
/// and an offset instead of a list, so `find({})` over a collection larger than
/// memory costs O(key) of cursor state rather than 8 bytes per matching
/// document. Everything else keeps the materialized sources.
///
/// Two shapes qualify. A query the planner declines outright (`{}` with no sort)
/// walks the `_id_` index forward -- every document has an `_id` and the index is
/// not sparse, so a full walk cannot miss one. And a plan whose `full_scan()`
/// holds is by construction a whole-index walk in the requested order; note that
/// `full_scan()` implies `provides_sort`, since a plan with no run, no range and
/// no sort direction is declined before it is built.
///
/// A narrowed plan is excluded on purpose: it dedupes `$in` and multikey
/// candidates across the whole set, which a stream cannot do without remembering
/// what it has already emitted.
fn stream_shape(
    coll: *Collection,
    plan_opt: ?*const index.Plan,
    sort: []const query.SortKey,
) ?cursor.Stream {
    var st = cursor.Stream{};
    if (plan_opt) |plan| {
        if (!plan.full_scan()) return null;
        st.backward = plan.backward;
        if (plan.index != &coll.id_index) {
            if (plan.index.name.len > cursor.index_name_max) return null;
            @memcpy(st.index_name_buf[0..plan.index.name.len], plan.index.name);
            st.index_name_len = @intCast(plan.index.name.len);
        }
        st.index_epoch = plan.index.epoch;
        return st;
    }
    // No usable predicate and no ordering to honour: every document in _id
    // order, which is what the old materializing fallback did too.
    if (sort.len != 0) return null;
    st.index_epoch = coll.id_index.epoch;
    return st;
}

/// Consume `skip` matching documents without emitting them, advancing the anchor
/// as it goes so a resume does not walk them again.
fn stream_skip(
    ctx: *Context,
    coll: *Collection,
    feed: *Feed,
    filter: []const bson.Pair,
    skip: u64,
) !void {
    var left = skip;
    while (left > 0) {
        _ = try peek_bytes(ctx, coll, filter, feed) orelse return;
        consume_one(feed);
        left -= 1;
    }
}

/// Fill one batch from `feed`, projecting into the reply arena. Returns whether
/// the source is **exhausted**.
///
/// Exhaustion is observed, never predicted: a batch that reached its document
/// target returns false even when the source happens to have nothing left, so
/// the cursor stays open and the client gets one more (possibly empty) batch.
/// Predicting it here would close the cursor a round trip early and break the
/// command-count assertions in the pinned spec suites.
fn fill_batch(
    ctx: *Context,
    reply: *wire.Reply,
    coll: ?*Collection,
    feed: *Feed,
    filter: []const bson.Pair,
    proj_pairs: ?[]const bson.Pair,
    target: ?u32,
    out: *std.ArrayListUnmanaged(bson.Value),
) !bool {
    var builder = cursor.BatchBuilder.init(target);
    const arena = reply.arena_alloc();
    while (true) {
        // Checked before the target so the batch that takes the last document
        // the limit allows is itself the one that closes the cursor. This is
        // what lets `batchSize == limit` finish in a single round trip.
        if (feed.limit_exhausted()) return true;
        if (builder.full()) return false;
        const bytes = try peek_bytes(ctx, coll, filter, feed) orelse return true;
        // The stored length is exact with no projection and an upper bound with
        // one, since `query.project` only ever drops fields.
        if (builder.offer(bytes.len) == .batch_full) return false;
        const doc = try doc_tree_bytes(arena, bytes);
        try out.append(arena, try project_doc(reply, doc, proj_pairs));
        consume_one(feed);
        if (feed.remaining_limit) |rem| feed.remaining_limit = rem - 1;
    }
}

/// Register `feed`'s remainder as a cursor and return its id, or 0 when no
/// cursor is needed or one could not be had.
///
/// Every "could not" path degrades to `id: 0` rather than to an error: the
/// client then has the batch it was given and no cursor, which is precisely how
/// this server behaved before cursors existed.
// ---------------------------------------------------------------------------
// Change streams
//
// A change stream is an ordinary `aggregate` and an ordinary `getMore`
// (`docs/M5_CHANGE_STREAMS_DESIGN_REVIEW.md` §1). What is new is three things:
// the cursor id survives an empty batch, every cursor reply carries a
// `postBatchResumeToken`, and an `invalidate` closes the stream.
// ---------------------------------------------------------------------------

/// How long a `getMore` on a change stream parks before answering an empty
/// batch. mongod's default await is a second; answering immediately is correct
/// but makes every driver spin `next()` at full speed, burning a core per idle
/// stream.
const change_stream_await_ns: u64 = 1_000 * std.time.ns_per_ms;

/// `{_data: "<token>"}` for a feed position.
fn resume_token(ctx: *Context, reply: *wire.Reply, seq: u64) ![]const bson.Pair {
    const pairs = try reply.arena_alloc().alloc(bson.Pair, 1);
    pairs[0] = .{ .key = "_data", .value = .{ .string = try ctx.engine.feed.token(reply.arena_alloc(), seq) } };
    return pairs;
}

/// The cursor document a change stream answers with. Unlike `cursor_doc` it
/// carries `postBatchResumeToken`, which rides **every** reply including an
/// empty first one -- it is how a client that has seen no events still knows
/// where it is, and it is what lets a filtered stream resume past events it was
/// never shown.
fn change_cursor_doc(
    ctx: *Context,
    reply: *wire.Reply,
    cursor_id: i64,
    ns: []const u8,
    batch_key: []const u8,
    docs: []const bson.Value,
    at: u64,
) ![]const bson.Pair {
    const c = try reply.arena_alloc().alloc(bson.Pair, 4);
    c[0] = .{ .key = batch_key, .value = .{ .array = docs } };
    c[1] = .{ .key = "postBatchResumeToken", .value = .{ .doc = try resume_token(ctx, reply, at) } };
    c[2] = .{ .key = "id", .value = .{ .int64 = cursor_id } };
    c[3] = .{ .key = "ns", .value = .{ .string = ns } };
    return c;
}

/// Apply the stages a change stream carries -- a `$match` and a `$project` --
/// to a batch of events, and turn them into reply values. Null on a refusal
/// already written.
///
/// **Projecting `_id` away is fatal to the stream, at read time rather than at
/// parse time.** Measured: mongod accepts the pipeline and then kills the
/// stream when the first event flows through it, because an event without a
/// resume token is one the client cannot resume past. So the check is here,
/// where the projected event is in hand, and not where the stage was parsed.
/// The document an event refers to, as it was at that event. Null when there is
/// nothing to look up -- a `drop` names no document, and a `delete`'s document
/// is gone by construction, which is why mongod leaves `fullDocument` off both.
fn event_lookup(ctx: *Context, arena: std.mem.Allocator, ev: []const bson.Pair) !?bson.Value {
    const op = str_arg(bson.get_pair(ev, "operationType")) orelse return null;
    if (std.mem.eql(u8, op, "delete") or std.mem.eql(u8, op, "drop") or
        std.mem.eql(u8, op, "invalidate") or std.mem.eql(u8, op, "dropDatabase"))
    {
        return null;
    }
    const ns = switch (bson.get_pair(ev, "ns") orelse return null) {
        .doc => |d| d,
        else => return null,
    };
    const db_name = str_arg(bson.get_pair(ns, "db")) orelse return null;
    const coll_name = str_arg(bson.get_pair(ns, "coll")) orelse return null;
    const key = switch (bson.get_pair(ev, "documentKey") orelse return null) {
        .doc => |d| d,
        else => return null,
    };
    const id_value = bson.get_pair(key, "_id") orelse return null;
    var enc: std.ArrayListUnmanaged(u8) = .empty;
    defer enc.deinit(ctx.gpa);
    try bson.encode_key(id_value, ctx.gpa, &enc);
    const coll = ctx.engine.get_collection(db_name, coll_name) orelse return .null;

    // **The document as it is now, not as it was at the event** -- and this is
    // the one place in the milestone where measuring overruled the design. The
    // version index makes the point-in-time answer possible, and the first
    // implementation gave it: two updates in a row reported `v: 2` and then
    // `v: 3`. mongod reports `v: 3` for *both*, because `updateLookup` promises
    // the current document and says so; the exact version at the change is what
    // 6.0's pre- and post-images are for, and they are gated above the version
    // this server reports.
    //
    // Being more precise than the contract is still not the contract: a client
    // that reads `fullDocument` after two updates expects what mongod hands it.
    // So the lookup is a lookup, the version index is not consulted, and the
    // divergence that would have been invisible is recorded in PLAN §6 instead.
    const off = coll.id_index.lookup_exact(enc.items) orelse return .null;
    return .{ .doc = (try bson.Document.parse(arena, coll.doc_bytes(off))).pairs };
}

fn shape_events(
    ctx: *Context,
    reply: *wire.Reply,
    docs: []const []const u8,
    filter: []const bson.Pair,
    proj: ?[]const bson.Pair,
    lookup: bool,
) !?[]bson.Value {
    const arena = reply.arena_alloc();
    var out: std.ArrayListUnmanaged(bson.Value) = .empty;
    for (docs) |raw| {
        var ev = try bson.Document.parse(arena, raw);
        // `fullDocument: "updateLookup"` -- the document as of *this* event, not
        // as of now. An update's event carries only what changed, so the lookup
        // is what makes the whole document available; asking the version index
        // at the event's own sequence is what makes it the right one.
        if (lookup and bson.get_pair(ev.pairs, "fullDocument") == null) {
            if (try event_lookup(ctx, arena, ev.pairs)) |full| {
                const grown = try arena.alloc(bson.Pair, ev.pairs.len + 1);
                @memcpy(grown[0..ev.pairs.len], ev.pairs);
                grown[ev.pairs.len] = .{ .key = "fullDocument", .value = full };
                ev = .{ .arena = ev.arena, .pairs = grown };
            }
        }
        if (filter.len > 0) {
            if (!try query.matches(ctx.gpa, &.{ .arena = undefined, .pairs = filter }, &ev)) continue;
        }
        if (proj) |pp| {
            // The **aggregate** `$project`, not `find`'s: a change stream's
            // pipeline is a pipeline, so `{optype: "$operationType"}` renames a
            // field and `{newField: "literal"}` adds one. Sharing the walk's own
            // `compile_rewrite`/`apply_rewrite` is what keeps the two from
            // drifting -- and a find-projection here silently dropped every
            // computed field, which reads as an event missing its fields.
            const rewrite = try compile_rewrite(ctx, reply, arena, "$project", .{ .doc = pp }) orelse return null;
            var built: std.ArrayListUnmanaged(*const bson.Document) = .empty;
            const ev_ptr = &ev;
            const ec: EvalCtx = .{ .arena = arena, .coll = null, .src = .{ .docs = (&ev_ptr)[0..1] }, .i = 0, .diag = &ctx.expr_diag };
            apply_rewrite(ec, rewrite, &ev, &built, ctx.gpa) catch |err| {
                try report_eval(ctx, reply, err);
                return null;
            };
            if (built.items.len == 0) continue;
            const projected: struct { items: []const bson.Pair } = .{ .items = built.items[0].pairs };
            if (bson.get_pair(projected.items, "_id") == null) {
                try reply.put_error(
                    @intFromEnum(ErrorCode.change_stream_fatal_error),
                    "ChangeStreamFatalError",
                    "Encountered an event whose _id field, which contains the resume token, was " ++
                        "modified by the pipeline. Modifying the _id field of an event makes it " ++
                        "impossible to resume the stream from that point. Only transformations " ++
                        "that retain the unmodified _id field are allowed.",
                );
                // **The label is the contract, not the code.** A driver retries
                // a change stream on any error it does not recognise as final;
                // without this label it would reopen the stream, hit the same
                // pipeline, and loop. `TransientTransactionError` is the same
                // mechanism on the transaction side.
                const labels = try reply.arena_alloc().alloc(bson.Value, 1);
                labels[0] = .{ .string = "NonResumableChangeStreamError" };
                try reply.put("errorLabels", .{ .array = labels });
                return null;
            }
            try out.append(arena, .{ .doc = projected.items });
            continue;
        }
        try out.append(arena, .{ .doc = ev.pairs });
    }
    return out.items;
}

/// Turn serialized events into reply values.
fn change_values(reply: *wire.Reply, docs: []const []const u8) ![]bson.Value {
    const out = try reply.arena_alloc().alloc(bson.Value, docs.len);
    for (docs, 0..) |raw, i| {
        out[i] = .{ .doc = (try bson.Document.parse(reply.arena_alloc(), raw)).pairs };
    }
    return out;
}

/// `ChangeStreamHistoryLost`, which is what a resume point outside the window
/// owes. mongod's window is its oplog's; this one is memory and a restart
/// empties it, which the README says.
fn history_lost(reply: *wire.Reply) !void {
    return reply.put_error(
        @intFromEnum(ErrorCode.change_stream_history_lost),
        "ChangeStreamHistoryLost",
        "Resume of change stream was not possible, as the resume point may no longer be in the oplog.",
    );
}

/// The `$changeStream` stage's own options.
const ChangeSpec = struct {
    at: u64,
    /// Whether an event should carry the document as it was at that event.
    lookup: bool = false,
    /// Whether the position came from a token the client handed back.
    resumed: bool = false,
};

/// Parses `{$changeStream: {...}}`. Null on a refusal already written.
fn change_stream_spec(ctx: *Context, reply: *wire.Reply, spec: bson.Value) !?ChangeSpec {
    const doc = switch (spec) {
        .doc => |d| d,
        else => {
            try bad_value(reply, "$changeStream must take a nested object");
            return null;
        },
    };
    var out: ChangeSpec = .{ .at = ctx.engine.feed.head_seq(ctx.io) };
    for (doc) |pair| {
        if (std.mem.eql(u8, pair.key, "resumeAfter") or std.mem.eql(u8, pair.key, "startAfter")) {
            const token_doc = switch (pair.value) {
                .doc => |d| d,
                else => {
                    try wrong_type_dynamic(reply, "$changeStream.resumeAfter", pair.value, "object");
                    return null;
                },
            };
            const data = str_arg(bson.get_pair(token_doc, "_data")) orelse {
                try bad_value(reply, "resume token must contain a string '_data' field");
                return null;
            };
            // A token this process never issued -- from another server, or from
            // before a restart -- is history lost rather than a silent restart
            // from now, which would hand the client a stream missing everything
            // it was resuming for.
            out.at = ctx.engine.feed.parse_token(data) orelse {
                try history_lost(reply);
                return null;
            };
            out.resumed = true;
        } else if (std.mem.eql(u8, pair.key, "fullDocument")) {
            const mode = str_arg(pair.value) orelse {
                try wrong_type_dynamic(reply, "$changeStream.fullDocument", pair.value, "string");
                return null;
            };
            if (std.mem.eql(u8, mode, "default")) continue;
            // **`updateLookup` is answered now, and from the right instant.**
            // It was refused while there was no way to read a document as of a
            // point in time -- answering with the *current* document would have
            // been a lie about a value at the moment of the event, and a client
            // cannot tell those apart. The version index makes it answerable,
            // and the event's own sequence is the instant to ask about, which is
            // why the feed and the index share one counter.
            if (std.mem.eql(u8, mode, "updateLookup")) {
                out.lookup = true;
                continue;
            }
            const text = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "$changeStream fullDocument '{s}' is not implemented by this server. It is refused " ++
                    "rather than answered with the document's current value, which would be a " ++
                    "different document than the event describes.",
                .{mode},
            );
            try reply.put_error(@intFromEnum(ErrorCode.bad_value), "BadValue", text);
            return null;
        } else if (std.mem.eql(u8, pair.key, "allChangesForCluster") or
            std.mem.eql(u8, pair.key, "showExpandedEvents"))
        {
            // Accepted and inert: the first is how a client-wide watch spells
            // its scope (which the namespace already carries here), and the
            // second asks for events this server does not emit at all.
            continue;
        } else {
            const text = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "BSON field '$changeStream.{s}' is an unknown field.",
                .{pair.key},
            );
            try reply.put_error(@intFromEnum(ErrorCode.idl_unknown_field), "IDLUnknownField", text);
            return null;
        }
    }
    return out;
}

/// The whole of `aggregate` when the pipeline opens with `$changeStream`.
fn run_change_stream(
    ctx: *Context,
    reply: *wire.Reply,
    db_name: []const u8,
    coll_name: ?[]const u8,
    stages: []const bson.Value,
    batch_size: ?u32,
) !void {
    const spec = try change_stream_spec(ctx, reply, stages[0].doc[0].value) orelse return;

    // Stages after `$changeStream` filter and shape *events*, not documents --
    // and they have to keep doing it on every later `getMore`, so they are
    // stored on the cursor rather than applied once. `$match` and `$project`
    // are exactly the cursor's existing `filter_bytes` and `proj_bytes`, which
    // is why they need no new state.
    //
    // Anything else is refused rather than ignored: a stage that was silently
    // dropped would hand the client events it asked not to see, or fields it
    // removed -- both are answers that look right.
    var post_filter: []const bson.Pair = &.{};
    var post_proj: ?[]const bson.Pair = null;
    for (stages[1..]) |stage_v| {
        const stage = switch (stage_v) {
            .doc => |d| d,
            else => return bad_value(reply, "pipeline stages must be documents"),
        };
        if (stage.len != 1) {
            return reply.put_error(
                @intFromEnum(ErrorCode.location_stage_needs_one_field),
                "Location40323",
                "A pipeline stage specification object must contain exactly one field.",
            );
        }
        const name = stage[0].key;
        if (std.mem.eql(u8, name, "$match")) {
            var f = doc_arg(stage[0].value) orelse return bad_value(reply, "$match requires a document");
            if (try refuse_filter_ctx(ctx, reply, &f)) return;
            post_filter = f;
        } else if (std.mem.eql(u8, name, "$project")) {
            post_proj = doc_arg(stage[0].value) orelse
                return bad_value(reply, "$project requires a document");
        } else {
            // The walk's own sentence for a stage this server does not have, so
            // a change stream and an ordinary pipeline answer an unknown stage
            // the same way.
            const text = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "Unrecognized pipeline stage name: '{s}'",
                .{name},
            );
            return reply.put_error(
                @intFromEnum(ErrorCode.location_unrecognized_stage),
                "Location40324",
                text,
            );
        }
    }

    var arena = std.heap.ArenaAllocator.init(ctx.gpa);
    var owned = false;
    defer if (!owned) arena.deinit();

    const scope: feed_mod.Feed.Scope = .{
        .db = if (coll_name == null and std.mem.eql(u8, db_name, "admin")) null else db_name,
        .coll = coll_name,
    };
    const batch = ctx.engine.feed.read(ctx.io, reply.arena_alloc(), spec.at, scope, cursor.batch_target(batch_size, true) orelse 101) catch |err| switch (err) {
        error.HistoryLost => return history_lost(reply),
        error.OutOfMemory => return error.OutOfMemory,
    };

    var source: cursor.Source = .{ .change = .{ .at = batch.next, .lookup = spec.lookup } };
    if (scope.db) |d| {
        @memcpy(source.change.db_buf[0..d.len], d);
        source.change.db_len = @intCast(d.len);
    }
    if (scope.coll) |c| {
        @memcpy(source.change.coll_buf[0..c.len], c);
        source.change.coll_len = @intCast(c.len);
    }
    const shaped = try shape_events(ctx, reply, batch.docs, post_filter, post_proj, spec.lookup) orelse return;
    const ns_name = coll_name orelse "$cmd.aggregate";
    // **Never closed on an empty batch**, which is the whole of tailability
    // here. The one exception is an invalidate, below.
    const cursor_id = if (batch.invalidated) 0 else open_cursor(ctx, arena, .{
        .ns = .{ .db = db_name, .coll = ns_name },
        .layout_epoch = 0,
        .batch_size = batch_size,
        .filter_bytes = serialize_pairs(arena.allocator(), post_filter) catch "",
        .proj_bytes = if (post_proj) |pp| (serialize_pairs(arena.allocator(), pp) catch "") else "",
        .source = source,
    });
    owned = cursor_id != 0;
    const ns = try format_namespace(reply, db_name, ns_name);
    try reply.put("cursor", .{ .doc = try change_cursor_doc(
        ctx,
        reply,
        cursor_id,
        ns,
        "firstBatch",
        shaped,
        batch.next,
    ) });
    try reply.put_ok();
}

fn open_cursor(ctx: *Context, arena: std.heap.ArenaAllocator, spec: cursor.OpenSpec) i64 {
    var owned = arena;
    // Stamped here rather than at each call site: a cursor opened while a
    // snapshot is in force must keep it, and there are five places that open
    // one.
    var stamped = spec;
    if (ctx.read_snapshot) |snap| stamped.snapshot = snap.seq;
    return ctx.engine.cursors.open(ctx.io, now_ms(ctx), owned, stamped) catch |err| switch (err) {
        // A namespace too long for the fixed buffers, a store whose every slot
        // is pinned, or an allocation failure. None is worth failing a query
        // whose documents are already in the reply.
        error.NameTooLong, error.TooManyCursors, error.OutOfMemory, error.Canceled => {
            owned.deinit();
            return 0;
        },
    };
}

fn now_ms(ctx: *Context) i64 {
    return std.Io.Timestamp.now(ctx.io, .real).toMilliseconds();
}

/// Copy `docs` into `arena` as canonical BSON, for a result with no stable
/// backing store to point at.
fn buffered_source(
    arena: std.mem.Allocator,
    docs: []const *const bson.Document,
) !cursor.Source {
    const out = try arena.alloc([]const u8, docs.len);
    for (docs, 0..) |d, i| out[i] = try serialize_pairs(arena, d.pairs);
    return .{ .buffered = .{ .docs = out } };
}

/// Wrap pairs already living in an arena as a borrowed document, so generated
/// results can go through the same batch path as stored ones.
fn doc_from_pairs(arena: std.mem.Allocator, pairs: []const bson.Pair) !*const bson.Document {
    const doc = try arena.create(bson.Document);
    doc.* = bson.Document{ .arena = undefined, .pairs = pairs };
    return doc;
}

/// Emit a first batch from documents already materialized in the reply arena,
/// registering a cursor for whatever does not fit in it.
///
/// The snapshot source is the only one available here: these documents are either
/// generated (`$group`, a listing) or the output of a pipeline that has already
/// materialized its window, so there is no stable structure to point back into.
/// That also makes the resulting cursor independent of its collection, which is
/// what lets a listing hold a cursor over a `$cmd.*` namespace.
///
/// `ns_coll` is the collection part of the reported namespace and the one a
/// `getMore` must name -- for a listing that is `$cmd.listCollections`, not the
/// empty string that used to be reported. An empty collection part makes the
/// driver throw client-side before it even sends the getMore.
fn emit_first_batch(
    ctx: *Context,
    reply: *wire.Reply,
    ns_db: []const u8,
    ns_coll: []const u8,
    proj_pairs: ?[]const bson.Pair,
    docs: []const *const bson.Document,
    batch_size: ?u32,
) !void {
    var arena = std.heap.ArenaAllocator.init(ctx.gpa);
    var arena_owned = false;
    defer if (!arena_owned) arena.deinit();

    const source = try buffered_source(arena.allocator(), docs);
    var feed = Feed{ .source = source, .remaining_limit = null };
    var values: std.ArrayListUnmanaged(bson.Value) = .empty;
    const target = cursor.batch_target(batch_size, true);
    const exhausted = try fill_batch(ctx, reply, null, &feed, &.{}, proj_pairs, target, &values);

    var cursor_id: i64 = 0;
    if (!exhausted and source_keepable(feed.source)) {
        cursor_id = open_cursor(ctx, arena, .{
            .ns = .{ .db = ns_db, .coll = ns_coll },
            // Nothing about this cursor depends on the collection's layout.
            .layout_epoch = 0,
            .batch_size = batch_size,
            .source = feed.source,
        });
        arena_owned = cursor_id != 0;
    }
    if (cursor_id == 0 and !exhausted) {
        _ = try fill_batch(ctx, reply, null, &feed, &.{}, proj_pairs, null, &values);
    }

    const ns = try format_namespace(reply, ns_db, ns_coll);
    const batch = try cursor_doc(reply, cursor_id, ns, "firstBatch", values.items);
    try reply.put("cursor", .{ .doc = batch });
}

/// `batchSize` out of an `aggregate`'s `cursor` option. A bare `cursor: {}` means
/// the default; a missing `cursor` is accepted as the same thing, which is looser
/// than mongod (it requires the field) but cannot surprise any driver.
fn aggregate_batch_size(reply: *wire.Reply, msg: *wire.Message) !?struct { value: ?u32 } {
    const spec = doc_arg(msg.body.get("cursor")) orelse return .{ .value = null };
    const v = bson.get_pair(spec, "batchSize") orelse return .{ .value = null };
    const parsed = try batch_size_arg(reply, v, "cursor.batchSize", false) orelse return null;
    return .{ .value = parsed };
}

fn project_doc(
    reply: *wire.Reply,
    doc: *const bson.Document,
    proj_pairs: ?[]const bson.Pair,
) !bson.Value {
    if (proj_pairs) |pp| {
        var out: std.ArrayListUnmanaged(bson.Pair) = .empty;
        errdefer out.deinit(reply.arena_alloc());
        try query.project(reply.arena_alloc(), doc, &.{ .arena = undefined, .pairs = pp }, &out);
        return .{ .doc = out.items };
    }
    return .{ .doc = try bson.copy_pairs(reply.arena_alloc(), doc.pairs) };
}

/// Refuse a `let`, which this server does not implement and which the version it
/// reports does not have.
///
/// **`aggregate` used to accept it and throw it away**, which is the shape
/// amendment A6 exists about: a client that parameterises a pipeline with `let`
/// got a pipeline evaluated without the parameters, answering documents that
/// were never asked for. The other three refused nothing because nothing looked.
///
/// Four sentences for one option, and they are mongod's own: its IDL names the
/// field differently per command, and the crud corpus asserts the text. Recorded
/// rather than measured -- mongod 8.3.7 *supports* `let`, so these are the
/// answers a pre-5.0 server gives, which is the version this server reports and
/// therefore the answer it owes. The code is `IDLUnknownField` (40415), which
/// the corpus does not assert and no probe here can produce.
fn refuse_let(msg: *wire.Message, reply: *wire.Reply, sentence: []const u8) !bool {
    if (msg.body.get("let") == null) return false;
    try reply.put_error(@intFromEnum(ErrorCode.idl_unknown_field), "IDLUnknownField", sentence);
    return true;
}

fn cmd_update(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    if (try refuse_let(msg, reply, "BSON field 'update.let' is an unknown field.")) return;
    const db_name = msg.db_name() orelse return invalid_arg(reply, "update requires $db");
    const coll_name = str_arg(msg.body.get("update")) orelse return bad_value(reply, "update requires a collection name");

    const specs = try batch_arg(msg, reply, "update", "updates") orelse return;
    if (ctx.retry) |*r| {
        if (try r.begin(ctx, reply, msg, "update", specs.len, 0)) return;
    }

    const ordered = ordered_arg(msg);
    var n_matched: i64 = 0;
    var n_modified: i64 = 0;
    var upserted: std.ArrayListUnmanaged(bson.Pair) = .empty;
    defer upserted.deinit(reply.arena_alloc());
    var write_errors: std.ArrayListUnmanaged(bson.Value) = .empty;
    defer write_errors.deinit(reply.arena_alloc());

    // Group commit for multi-document updates: one fsync per command, issued
    // by the dispatch epilogue once the collection lock is released.
    for (specs, 0..) |*spec, si| {
        // Everything this statement contributes is measured as a delta across
        // the block below, so one recording covers all four of its exits.
        const was_matched = n_matched;
        const was_modified = n_modified;
        const was_errors = write_errors.items.len;
        if (ctx.retry) |*r| {
            if (try r.replay(si)) |seen| {
                n_matched += seen.n;
                n_modified += seen.n_modified;
                // A replayed upsert has to name the same `_id` it minted the
                // first time, or the client would take the retry for a second
                // document. The index is this batch position's, not the
                // recorded one's -- `upserted` indexes into *this* command.
                if (seen.doc.len > 0) {
                    var stored = try bson.Document.parse(reply.arena_alloc(), seen.doc);
                    const u = try reply.arena_alloc().alloc(bson.Pair, 2);
                    u[0] = .{ .key = "index", .value = .{ .int32 = @intCast(si) } };
                    u[1] = .{ .key = "_id", .value = stored.get("_id") orelse bson.Value.null };
                    try upserted.append(reply.arena_alloc(), .{ .key = "u", .value = .{ .doc = u } });
                }
                continue;
            }
            // A multi update is not idempotent, so it may not be retried.
            if (bool_arg(spec.get("multi")) orelse false) {
                try write_errors.append(reply.arena_alloc(), try retry_refusal(reply, si, "multi=true"));
                continue;
            }
            r.claim_stmt(ctx, si);
        }
        var q = doc_arg(spec.get("q")) orelse return bad_value(reply, "update spec requires q");
        // A malformed statement is *this statement's* error: the ones around
        // it still run, and under `ordered: false` so do the ones after it.
        // Answering a command error instead lost the good statements too.
        {
            const mark = reply.pairs.items.len;
            if (try refuse_filter_ctx(ctx, reply, &q)) {
                try write_errors.append(reply.arena_alloc(), try take_write_error(reply, mark, si));
                if (ordered) break;
                continue;
            }
        }
        // `u` is a document of operators, a replacement document, or an array
        // of aggregation stages. The third is a different machine from the
        // first two and stays separate all the way down.
        const u_value = spec.get("u") orelse return bad_value(reply, "update spec requires u");
        const u_pipeline: ?[]const bson.Value = switch (u_value) {
            .array => |a| a,
            else => null,
        };
        const u_doc = if (u_pipeline == null)
            doc_arg(u_value) orelse return bad_value(reply, "update spec requires u")
        else
            &.{};
        const multi = bool_arg(spec.get("multi")) orelse false;
        const upsert = bool_arg(spec.get("upsert")) orelse false;
        // `sort` on an update spec picks *which* match to write when the filter
        // matches several -- a MongoDB 8.0 addition. This server advertises 4.4,
        // and ignoring the field would be the worst of the three possible
        // answers: the client asked for a specific document and would silently
        // get a different one. So refuse it, which is also what a real 4.4 does
        // with an unknown update-spec field.
        if (spec.get("sort") != null) {
            return failed_to_parse(reply, "Unknown option to update: sort");
        }
        // A replacement describes one document, so there is no coherent meaning
        // for applying it to many: every match would end up identical apart from
        // its `_id`. MongoDB rejects the combination rather than doing that.
        if (u_pipeline == null and multi and update.is_replacement(u_doc)) {
            return failed_to_parse(reply, "multi update is not supported for replacement-style update");
        }
        // A replacement is judged by the stricter of the two storage rules --
        // `$` at any depth rather than only at the top -- because pre-5.0 a
        // replacement travelled through the update machinery, which cannot tell
        // a field named `$b` from an operator. Per statement, like every other
        // way a statement can be malformed here.
        if (u_pipeline == null and update.is_replacement(u_doc)) {
            if (replacement_storage_violation(u_doc)) |bad| {
                const mark = reply.pairs.items.len;
                try bad_value(reply, try storage_refusal(reply, bad));
                try write_errors.append(reply.arena_alloc(), try take_write_error(reply, mark, si));
                if (ordered) break;
                continue;
            }
        }

        var diag: update.Diagnostic = .{};
        var fdiag: query.FilterDiagnostic = .{};
        const opts = update.Options{
            .filter_diag = &fdiag,
            .array_filters = try parse_array_filters(
                reply,
                spec.get("arrayFilters"),
                "update.updates.arrayFilters",
            ) orelse return,
            .query = q,
            .now_ms = std.Io.Timestamp.now(ctx.io, .real).toMilliseconds(),
            .diag = &diag,
        };
        // Before the scan, not after: an update naming an identifier nothing
        // binds is refused whether or not it would have matched anything, and
        // an array filter the update never uses is refused even when the whole
        // command was a no-op. Both measured.
        if (u_pipeline == null) {
            update.validate(u_doc, opts) catch |err| {
                const mark = reply.pairs.items.len;
                try update_refusal_filter(reply, err, diag, fdiag);
                try write_errors.append(reply.arena_alloc(), try take_write_error(reply, mark, si));
                if (ordered) break;
                continue;
            };
        } else if (opts.array_filters.len > 0) {
            // Not "ignored": an identifier a pipeline cannot spell would be a
            // silently different update from the one the client wrote.
            return failed_to_parse(reply, "arrayFilters may not be specified for pipeline-style updates");
        }

        var matched: std.ArrayListUnmanaged(u64) = .empty;
        defer matched.deinit(ctx.gpa);
        // A transaction matches against its own view, so it cannot stop at the
        // first committed match: the document it wants may be one this
        // transaction itself changed into the filter, or one it changed out.
        _ = try scan_matching(
            ctx,
            db_name,
            coll_name,
            q,
            if (multi or ctx.txn != null) 0 else 1,
            &matched,
        );

        if (ctx.txn) |claim| {
            var upserted_id: ?bson.Value = null;
            const counts = try transaction_update(ctx, reply, claim, .{
                .db = db_name,
                .coll = coll_name,
                .filter = q,
                .u_doc = u_doc,
                .u_pipeline = u_pipeline,
                .opts = opts,
                .multi = multi,
                .upsert = upsert,
                .matched = matched.items,
                .diag = &diag,
                .fdiag = &fdiag,
                .upserted = &upserted_id,
            }) orelse return;
            n_matched += counts.matched;
            n_modified += counts.modified;
            if (upserted_id) |id| {
                const u = try reply.arena_alloc().alloc(bson.Pair, 2);
                u[0] = .{ .key = "index", .value = .{ .int32 = @intCast(si) } };
                u[1] = .{ .key = "_id", .value = id };
                try upserted.append(reply.arena_alloc(), .{ .key = "u", .value = .{ .doc = u } });
            }
            continue;
        }

        if (matched.items.len == 0) {
            if (upsert) {
                const new_doc = (try build_upsert_doc(reply, ctx, q, u_doc, u_pipeline, opts, &diag)) orelse return;
                // The `_id` is minted here and taken room for *before* the
                // insert that stores it: an upsert whose result could not be
                // remembered would mint a second document on the retry, which
                // is the one outcome this feature exists to make impossible.
                const id_bytes = if (ctx.retry == null)
                    ""
                else
                    try upserted_id_bytes(reply, new_doc);
                if (ctx.retry) |*r| {
                    if (try r.reserve_doc(ctx, reply, id_bytes.len)) return;
                }
                ctx.engine.insert(db_name, coll_name, new_doc, ctx.oid_gen) catch |err| switch (err) {
                    error.DuplicateKey, error.DuplicateKeyIndex => return duplicate_key_error(ctx, reply, db_name, coll_name, new_doc),
                    error.HashedArray => return hashed_array_error(reply),
                    else => return err,
                };
                const id = new_doc.get("_id") orelse bson.Value.null;
                const u = try reply.arena_alloc().alloc(bson.Pair, 2);
                u[0] = .{ .key = "index", .value = .{ .int32 = @intCast(si) } };
                u[1] = .{ .key = "_id", .value = try bson.copy_value(reply.arena_alloc(), id) };
                try upserted.append(reply.arena_alloc(), .{ .key = "u", .value = .{ .doc = u } });
                n_matched += 1;
                if (ctx.retry) |*r| r.record(si, .{ .n = 1, .doc = id_bytes });
            } else if (ctx.retry) |*r| {
                // Matching nothing is still having run. Without this the retry
                // would scan again, and a document inserted in between would be
                // updated by a statement that had already reported no match.
                r.record(si, .{});
            }
            continue;
        }

        n_matched += @intCast(matched.items.len);
        const coll = ctx.engine.get_collection(db_name, coll_name) orelse return;
        for (matched.items) |off| {
            // Work on a copy: the log write must precede any visible change,
            // and a rejected update must not corrupt the stored document.
            const doc = try doc_tree(reply.arena_alloc(), coll, off);
            const copy = if (u_pipeline) |stages|
                (try apply_update_pipeline(ctx, reply, stages, doc, coll)) orelse return
            else blk: {
                const c = try clone_doc(reply, doc);
                update.apply(c, &.{ .arena = undefined, .pairs = u_doc }, opts) catch |err|
                    return update_refusal(reply, err, diag);
                break :blk c;
            };
            // A replacement document is a `replace` to a watcher; operators and
            // a pipeline are an `update`. The engine cannot tell -- both store
            // a document -- so the verb is decided here, where it is known.
            // Operators and a pipeline both make an `update`; a bare
            // replacement document makes a `replace`. `u_doc[0].key` starting
            // with `$` is exactly the distinction the update path already draws.
            const is_update = u_pipeline != null or (u_doc.len > 0 and u_doc[0].key.len > 0 and u_doc[0].key[0] == '$');
            const written = (if (is_update)
                ctx.engine.update_in_place(db_name, coll_name, copy, ctx.oid_gen)
            else
                ctx.engine.replace(db_name, coll_name, copy, ctx.oid_gen)) catch |err| switch (err) {
                error.DuplicateKey, error.DuplicateKeyIndex => {
                    const e = try reply.arena_alloc().alloc(bson.Pair, 5);
                    e[0] = .{ .key = "index", .value = .{ .int32 = @intCast(si) } };
                    e[1] = .{ .key = "code", .value = .{ .int32 = @intFromEnum(ErrorCode.duplicate_key) } };
                    e[2] = .{ .key = "errmsg", .value = .{ .string = try duplicate_key_message(ctx, reply, db_name, coll_name, copy) } };
                    put_dup_key(e, 3, try dup_key_fields(ctx, reply, db_name, coll_name, copy));
                    try write_errors.append(reply.arena_alloc(), .{ .doc = e });
                    break;
                },
                error.HashedArray => {
                    try write_errors.append(
                        reply.arena_alloc(),
                        try hashed_array_write_error(reply, si),
                    );
                    break;
                },
                else => return err,
            };
            // `n` counts matches, `nModified` counts documents the update
            // actually altered. A write that would store the same bytes is
            // neither logged nor counted here.
            if (written == .modified) n_modified += 1;
        }
        // Only if nothing in this statement failed: a duplicate key leaves a
        // writeError behind and must re-execute on the retry rather than
        // replay a success that did not happen.
        if (ctx.retry) |*r| {
            if (write_errors.items.len == was_errors) r.record(si, .{
                .n = @intCast(n_matched - was_matched),
                .n_modified = @intCast(n_modified - was_modified),
            });
        }
    }

    try reply.put("n", .{ .int32 = @intCast(n_matched) });
    try reply.put("nModified", .{ .int32 = @intCast(n_modified) });
    if (write_errors.items.len > 0) {
        const arr = try reply.arena_alloc().alloc(bson.Value, write_errors.items.len);
        @memcpy(arr, write_errors.items);
        try reply.put("writeErrors", .{ .array = arr });
    }
    if (upserted.items.len > 0) {
        const arr = try reply.arena_alloc().alloc(bson.Value, upserted.items.len);
        for (upserted.items, 0..) |u, i| arr[i] = u.value;
        try reply.put("upserted", .{ .array = arr });
    }
    if (ctx.retry) |*r| try r.report(reply);
    try reply.put_ok();
}

/// The `_id` an upsert minted, as a one-field document, so the session table
/// can hold it as opaque bytes and a replay can name the same one.
fn upserted_id_bytes(reply: *wire.Reply, doc: *const bson.Document) ![]const u8 {
    const arena = reply.arena_alloc();
    const pairs = try arena.alloc(bson.Pair, 1);
    pairs[0] = .{ .key = "_id", .value = doc.get("_id") orelse bson.Value.null };
    var out: std.ArrayListUnmanaged(u8) = .empty;
    try bson.write_doc(pairs, arena, &out);
    return out.items;
}

fn cmd_delete(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    if (try refuse_let(msg, reply, "BSON field 'delete.let' is an unknown field.")) return;
    const db_name = msg.db_name() orelse return invalid_arg(reply, "delete requires $db");
    const coll_name = str_arg(msg.body.get("delete")) orelse return bad_value(reply, "delete requires a collection name");

    const specs = try batch_arg(msg, reply, "delete", "deletes") orelse return;
    if (ctx.retry) |*r| {
        if (try r.begin(ctx, reply, msg, "delete", specs.len, 0)) return;
    }

    const ordered = ordered_arg(msg);
    var n_deleted: i64 = 0;
    var write_errors: std.ArrayListUnmanaged(bson.Value) = .empty;
    defer write_errors.deinit(reply.arena_alloc());
    // Group commit for multi-document deletes: one fsync per command, issued
    // by the dispatch epilogue once the collection lock is released.
    for (specs, 0..) |*spec, si| {
        var q = doc_arg(spec.get("q")) orelse return bad_value(reply, "delete spec requires q");
        {
            const mark = reply.pairs.items.len;
            if (try refuse_filter_ctx(ctx, reply, &q)) {
                try write_errors.append(reply.arena_alloc(), try take_write_error(reply, mark, si));
                if (ordered) break;
                continue;
            }
        }
        const limit = int_value(spec.get("limit")) orelse 1;

        if (ctx.retry) |*r| {
            if (try r.replay(si)) |seen| {
                n_deleted += seen.n;
                continue;
            }
            r.claim_stmt(ctx, si);
            // A delete of everything is not idempotent, so it may not be
            // retried, and mongod refuses it *per statement* beside `ok: 1`
            // rather than failing the command -- the rest of the batch lands.
            if (limit == 0) {
                try write_errors.append(reply.arena_alloc(), try retry_refusal(reply, si, "limit=0"));
                continue;
            }
        }

        var matched: std.ArrayListUnmanaged(u64) = .empty;
        defer matched.deinit(ctx.gpa);
        // As for update: a transaction cannot stop at the first committed match,
        // because its own buffer may have changed which documents match.
        _ = try scan_matching(
            ctx,
            db_name,
            coll_name,
            q,
            if (limit == 1 and ctx.txn == null) 1 else 0,
            &matched,
        );
        if (ctx.txn) |claim| {
            n_deleted += try transaction_delete(
                ctx,
                reply,
                claim,
                db_name,
                coll_name,
                q,
                matched.items,
                limit == 1,
            );
            continue;
        }
        var removed: u32 = 0;
        if (ctx.engine.get_collection(db_name, coll_name)) |coll| {
            var id_arena = std.heap.ArenaAllocator.init(ctx.gpa);
            defer id_arena.deinit();
            for (matched.items) |off| {
                const id = (try bson.get_at(id_arena.allocator(), coll.doc_bytes(off), "_id")) orelse continue;
                if (try ctx.engine.remove_by_id(db_name, coll_name, id)) removed += 1;
            }
        }
        n_deleted += removed;
        if (ctx.retry) |*r| r.record(si, .{ .n = removed });
    }

    try reply.put("n", .{ .int32 = @intCast(n_deleted) });
    if (write_errors.items.len > 0) {
        const arr = try reply.arena_alloc().alloc(bson.Value, write_errors.items.len);
        @memcpy(arr, write_errors.items);
        try reply.put("writeErrors", .{ .array = arr });
    }
    if (ctx.retry) |*r| try r.report(reply);
    try reply.put_ok();
}

/// The per-statement refusal a non-idempotent write gets when it carries a
/// transaction number: `multi=true` on an update, `limit=0` on a delete.
///
/// A writeError beside `ok: 1` rather than a command error, measured: the legal
/// statements in the same batch still land. Same shape this file already uses
/// for a hashed index meeting an array.
fn retry_refusal(reply: *wire.Reply, at: usize, what: []const u8) !bson.Value {
    const arena = reply.arena_alloc();
    const e = try arena.alloc(bson.Pair, 3);
    e[0] = .{ .key = "index", .value = .{ .int32 = @intCast(at) } };
    e[1] = .{ .key = "code", .value = .{ .int32 = @intFromEnum(ErrorCode.invalid_options) } };
    e[2] = .{ .key = "errmsg", .value = .{ .string = try std.fmt.allocPrint(
        arena,
        "Cannot use (or request) retryable writes with {s}",
        .{what},
    ) } };
    return .{ .doc = e };
}

fn cmd_find_and_modify(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    if (try refuse_let(msg, reply, "BSON field 'let' is an unknown field.")) return;
    const db_name = msg.db_name() orelse return invalid_arg(reply, "findAndModify requires $db");
    const coll_name = str_arg(msg.body.get("findAndModify")) orelse return bad_value(reply, "findAndModify requires a collection name");

    var q = doc_arg(msg.body.get("query")) orelse &.{};
    if (try refuse_filter_ctx(ctx, reply, &q)) return;
    const sort_keys = try parse_sort_keys(reply, msg.body.get("sort"));
    const remove = bool_arg(msg.body.get("remove")) orelse false;
    const do_update = msg.body.get("update") != null;
    const upsert = bool_arg(msg.body.get("upsert")) orelse false;
    const ret_new = bool_arg(msg.body.get("new")) orelse false;
    const proj_pairs = doc_arg(msg.body.get("fields"));

    if (remove and do_update) return bad_value(reply, "remove and update are mutually exclusive");
    if (!remove and !do_update) return bad_value(reply, "must specify update or remove");

    // Replayed before the scan, and after the shape checks above: a retry of a
    // malformed command is still malformed, but a retry of a good one must not
    // read the collection at all -- the answer it is owed is the one it got.
    if (ctx.retry) |*r| {
        if (try r.begin(ctx, reply, msg, "findAndModify", 1, 0)) return;
        if (try r.replay(0)) |seen| return replay_find_and_modify(reply, r, seen);
        r.claim_stmt(ctx, 0);
    }

    var diag: update.Diagnostic = .{};
    var fdiag: query.FilterDiagnostic = .{};
    const opts = update.Options{
        .filter_diag = &fdiag,
        .array_filters = try parse_array_filters(
            reply,
            msg.body.get("arrayFilters"),
            "findAndModify.arrayFilters",
        ) orelse return,
        .query = q,
        .now_ms = std.Io.Timestamp.now(ctx.io, .real).toMilliseconds(),
        .diag = &diag,
    };
    // The same three shapes `update`'s `u` takes, read once here.
    const u_pipeline: ?[]const bson.Value = switch (msg.body.get("update") orelse bson.Value.null) {
        .array => |a| a,
        else => null,
    };
    const u_doc: []const bson.Pair = if (u_pipeline != null) &.{} else doc_arg(msg.body.get("update")) orelse &.{};
    // The replacement rule, as `update` applies it. `findAndModify` carries one
    // statement, so its failure is the command's rather than an entry beside
    // `ok: 1`.
    if (u_pipeline == null and update.is_replacement(u_doc)) {
        if (replacement_storage_violation(u_doc)) |bad| {
            return bad_value(reply, try storage_refusal(reply, bad));
        }
    }
    if (u_pipeline == null) {
        if (do_update and doc_arg(msg.body.get("update")) == null) {
            return bad_value(reply, "update must be a document");
        }
        update.validate(u_doc, opts) catch |err| return update_refusal_filter(reply, err, diag, fdiag);
    } else if (opts.array_filters.len > 0) {
        return failed_to_parse(reply, "arrayFilters may not be specified for pipeline-style updates");
    }

    var matched: std.ArrayListUnmanaged(u64) = .empty;
    defer matched.deinit(ctx.gpa);
    // Without a sort, only the first match is ever used.
    _ = try scan_matching(ctx, db_name, coll_name, q, if (sort_keys.len > 0) 0 else 1, &matched);
    const arena = reply.arena_alloc();
    // Optional, and it has to be: dispatch no longer creates a namespace for a
    // write command inside a transaction, so an upsert into a collection that
    // does not exist yet reaches here with nothing to read. This was a bare
    // `return` -- a reply with no `ok` at all, which a driver reports as
    // `MongoServerError: n/a`, and which the aggregate path above carries a
    // paragraph about for the same reason.
    const coll = ctx.engine.get_collection(db_name, coll_name);
    // findAndModify reads and rewrites the document, so materialize the
    // (usually tiny) match set as trees in the reply arena.
    var matched_docs: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    if (ctx.txn) |claim| {
        // The transaction's own view, so the document this modifies may be one
        // the transaction itself wrote or changed into the filter -- and the
        // one it deleted is not there to be found.
        var view: std.ArrayListUnmanaged(ViewDoc) = .empty;
        try transaction_view(ctx, claim, arena, db_name, coll_name, q, matched.items, coll, &view);
        for (view.items) |d| try matched_docs.append(arena, try doc_tree_bytes(arena, d.bytes));
    } else if (coll) |c| {
        for (matched.items) |off| try matched_docs.append(arena, try doc_tree(arena, c, off));
    }
    if (sort_keys.len > 0) {
        try query.sort_docs(arena, matched_docs.items, sort_keys);
    }

    const target = if (matched_docs.items.len > 0) matched_docs.items[0] else null;

    // Each branch decides what the reply says; the tail below emits it once.
    var n: i32 = 0;
    var updated_existing = false;
    var upserted_id: ?bson.Value = null;
    var value: bson.Value = .null;
    // The reply's two variable parts, serialized for the session table. Built
    // in each branch *before* that branch's write, which is possible because
    // what this command answers is decided by what it read and never by what
    // the write returned -- see `fam_image_bytes`.
    var image: []const u8 = "";

    if (target == null and do_update and upsert) {
        const new_doc = (try build_upsert_doc(reply, ctx, q, u_doc, u_pipeline, opts, &diag)) orelse return;
        upserted_id = try bson.copy_value(arena, new_doc.get("_id") orelse bson.Value.null);
        if (ret_new) value = try project_doc(reply, new_doc, proj_pairs);
        if (ctx.retry) |*r| {
            image = try fam_image_bytes(reply, value, upserted_id);
            if (try r.reserve_doc(ctx, reply, image.len)) return;
        }
        if (ctx.txn) |claim| {
            try buffer_txn_write(ctx, claim, .insert, db_name, coll_name, new_doc);
        } else {
            ctx.engine.insert(db_name, coll_name, new_doc, ctx.oid_gen) catch |err| switch (err) {
                error.DuplicateKey, error.DuplicateKeyIndex => return duplicate_key_error(ctx, reply, db_name, coll_name, new_doc),
                error.HashedArray => return hashed_array_error(reply),
                else => return err,
            };
        }
        n = 1;
    } else if (target != null and remove) {
        n = 1;
        // Project before removing: this reads the stored document.
        value = try project_doc(reply, target.?, proj_pairs);
        if (ctx.retry) |*r| {
            image = try fam_image_bytes(reply, value, null);
            if (try r.reserve_doc(ctx, reply, image.len)) return;
        }
        if (ctx.txn) |claim| {
            try buffer_txn_write(ctx, claim, .remove, db_name, coll_name, target.?);
        } else {
            _ = try ctx.engine.remove_by_id(db_name, coll_name, target.?.get("_id") orelse unreachable);
        }
    } else if (target != null and do_update) {
        const before = try bson.copy_pairs(arena, target.?.pairs);
        const copy = if (u_pipeline) |stages|
            (try apply_update_pipeline(ctx, reply, stages, target.?, coll)) orelse return
        else blk: {
            const c = try clone_doc(reply, target.?);
            update.apply(c, &.{ .arena = undefined, .pairs = u_doc }, opts) catch |err|
                return update_refusal(reply, err, diag);
            break :blk c;
        };
        value = if (ret_new) try project_doc(reply, copy, proj_pairs) else .{ .doc = before };
        if (ctx.retry) |*r| {
            image = try fam_image_bytes(reply, value, null);
            if (try r.reserve_doc(ctx, reply, image.len)) return;
        }
        // findAndModify reports `n` (matched) and `updatedExisting`, neither of
        // which distinguishes a no-op, so whether it wrote is not needed here.
        // It has no writeErrors array either, so a document a hashed index
        // cannot take is a command error here rather than a per-write one.
        if (ctx.txn) |claim| {
            try buffer_txn_write(ctx, claim, .replace, db_name, coll_name, copy);
        } else {
            _ = ctx.engine.replace(db_name, coll_name, copy, ctx.oid_gen) catch |err| switch (err) {
                error.HashedArray => return hashed_array_error(reply),
                else => return err,
            };
        }
        n = 1;
        updated_existing = true;
    } else if (ctx.retry) |*r| {
        // No match and no upsert. Nothing was written, but the statement ran,
        // and a retry that scanned again could find a document inserted since
        // and modify it -- which the first attempt reported it had not.
        image = try fam_image_bytes(reply, .null, null);
        if (try r.reserve_doc(ctx, reply, image.len)) return;
    }

    var leo: std.ArrayListUnmanaged(bson.Pair) = .empty;
    defer leo.deinit(arena);
    try leo.append(arena, .{ .key = "n", .value = .{ .int32 = n } });
    // A `remove` sends no `updatedExisting` at all -- measured, and it is the
    // shape rather than the value: an update that matched nothing still sends
    // `updatedExisting: false`, so this is not "false is omitted", it is "a
    // remove does not answer that question". Found by comparing the
    // transactional path against mongod, and it was wrong on the plain path
    // too.
    if (!remove) {
        try leo.append(arena, .{ .key = "updatedExisting", .value = .{ .bool = updated_existing } });
    }
    if (upserted_id) |id| try leo.append(arena, .{ .key = "upserted", .value = id });
    try reply.put("value", value);
    try reply.put("lastErrorObject", .{ .doc = try leo.toOwnedSlice(arena) });
    if (ctx.retry) |*r| r.record(0, .{
        .n = @intCast(n),
        // `updatedExisting` is the one part of this reply that is neither a
        // count nor a document, and it rides in the counter a single-statement
        // command has no other use for.
        .n_modified = @intFromBool(updated_existing),
        .doc = image,
    });
    try reply.put_ok();
}

/// A `findAndModify` reply's two variable parts as one document, so the session
/// table can hold them as opaque bytes. `n` and `updatedExisting` are counters
/// and travel in the outcome beside it.
fn fam_image_bytes(reply: *wire.Reply, value: bson.Value, upserted_id: ?bson.Value) ![]const u8 {
    const arena = reply.arena_alloc();
    var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
    try pairs.append(arena, .{ .key = "value", .value = value });
    if (upserted_id) |id| try pairs.append(arena, .{ .key = "upserted", .value = id });
    var out: std.ArrayListUnmanaged(u8) = .empty;
    try bson.write_doc(pairs.items, arena, &out);
    return out.items;
}

/// Answer a `findAndModify` from the record: the same `value` and the same
/// `lastErrorObject`, and the update applied once however many times it is
/// sent. The one thing that differs from the first reply is `retriedStmtId`,
/// which is what tells the client the record is talking.
fn replay_find_and_modify(reply: *wire.Reply, r: *Retry, seen: session.Outcome) !void {
    const arena = reply.arena_alloc();
    var stored = try bson.Document.parse(arena, seen.doc);
    var leo: std.ArrayListUnmanaged(bson.Pair) = .empty;
    try leo.append(arena, .{ .key = "n", .value = .{ .int32 = @intCast(seen.n) } });
    try leo.append(arena, .{ .key = "updatedExisting", .value = .{ .bool = seen.n_modified != 0 } });
    if (stored.get("upserted")) |id| try leo.append(arena, .{ .key = "upserted", .value = id });
    try reply.put("value", stored.get("value") orelse bson.Value.null);
    try reply.put("lastErrorObject", .{ .doc = try leo.toOwnedSlice(arena) });
    try r.report(reply);
    try reply.put_ok();
}

fn cmd_count(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "count requires $db");
    const coll_name = str_arg(msg.body.get("count")) orelse return bad_value(reply, "count requires a collection name");
    var q = doc_arg(msg.body.get("query")) orelse &.{};
    if (try refuse_filter_ctx(ctx, reply, &q)) return;
    // `count` takes skip and limit like `find` does, and ignoring them was a
    // silent wrong answer for `countDocuments(f, {limit})`.
    const skip: u64 = int_arg(msg.body.get("skip")) orelse 0;
    const limit: u64 = @abs(int_value(msg.body.get("limit")) orelse 0);

    // Counting only needs to know whether the matches reach skip + limit, so the
    // scan may stop there. Unlike `find` this needs no index to be an early stop:
    // the *count* of a window does not depend on which documents fall in it.
    const ceiling: usize = if (limit == 0) 0 else blk: {
        const s = std.math.cast(usize, skip) orelse break :blk 0;
        const l = std.math.cast(usize, limit) orelse break :blk 0;
        break :blk s +| l;
    };
    const matched = try scan_matching(ctx, db_name, coll_name, q, ceiling, null);
    const after_skip = matched -| (std.math.cast(usize, skip) orelse matched);
    const n = if (limit == 0) after_skip else @min(after_skip, limit);
    try reply.put("n", .{ .int32 = @intCast(n) });
    try reply.put_ok();
}

/// `distinct` is the one read command whose answer is a *set*, and both halves
/// of what that means were measured against mongod 8.3.7 rather than recalled:
///
///   - the values come back **sorted in canonical BSON order**, not in the
///     order they were met. `{s: "a"}, {s: "b"}, {s: null}` answers
///     `[null, "a", "b"]` -- null ahead of the strings, because that is where
///     its type ranks.
///   - deduping uses the same comparator, so an int32 `1` and a double `1.0`
///     collapse into one value while `null` and `"1"` stay distinct.
///
/// Both fall out of `bson.compare`, the comparator `$sort` and `$min` already
/// use, and that is not a coincidence: mongod accumulates into a
/// `BSONElementSet` ordered by the same `woCompare`. Sorting was the part
/// worth measuring -- insertion order is the obvious guess and it is wrong.
///
/// Unbounded in memory, like `$group` and `$sort`: every value at the key is
/// held before the answer is deduped. mongod caps the reply at 16 MB instead;
/// recorded in PLAN §6 with the other two rather than solved here.
fn cmd_distinct(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "distinct requires $db");
    // A non-string collection name never reaches here: dispatch refuses it
    // with BadValue while resolving the lock target, where mongod answers
    // InvalidNamespace (73). Left alone deliberately -- that answer is
    // dispatch's for every command, and changing it is its own measurement.
    const coll_name = str_arg(msg.body.get("distinct")) orelse
        return bad_value(reply, "distinct requires a collection name");

    const key_value = msg.body.get("key") orelse return reply.put_error(
        @intFromEnum(ErrorCode.idl_failed_to_parse),
        "IDLFailedToParse",
        "BSON field 'distinctCommandRequest.key' is missing but a required field",
    );
    const key = str_arg(key_value) orelse return distinct_wrong_type(reply, "key", key_value, "string");

    // `query` absent, and `query: null`, are both an empty filter -- measured,
    // and the second is not guessable from the first. Anything else that is
    // not a document is a TypeMismatch, which is stricter than `count` is
    // about its own `query`, because mongod parses this one through its IDL.
    const query_value: bson.Value = msg.body.get("query") orelse .null;
    var filter: []const bson.Pair = switch (query_value) {
        .doc => |pairs| pairs,
        .null => &.{},
        else => return distinct_wrong_type(reply, "query", query_value, "object"),
    };
    if (try refuse_filter_ctx(ctx, reply, &filter)) return;

    // An absent collection -- or database -- is an empty set, not an error.
    // Measured, and the same answer `aggregate` gives.
    const coll = ctx.engine.get_collection(db_name, coll_name) orelse {
        try reply.put("values", .{ .array = &.{} });
        return reply.put_ok();
    };
    var offs: std.ArrayListUnmanaged(u64) = .empty;
    defer offs.deinit(ctx.gpa);
    _ = try scan_matching(ctx, db_name, coll_name, filter, 0, &offs);

    // The values outlive this frame inside the reply, so they are built in its
    // arena; the collection lock dispatch is holding is what keeps the slab
    // bytes they were read from mapped for the duration.
    const arena = reply.arena_alloc();
    // Inside a transaction the documents are the merged view's rather than the
    // slab's, which is also why this walks *bytes* either way: a buffered
    // document has no offset, and `collect_values_bytes` never needed one.
    var sources: std.ArrayListUnmanaged([]const u8) = .empty;
    if (ctx.txn) |claim| {
        var view: std.ArrayListUnmanaged(ViewDoc) = .empty;
        try transaction_view(ctx, claim, arena, db_name, coll_name, filter, offs.items, coll, &view);
        for (view.items) |d| try sources.append(arena, d.bytes);
    } else {
        for (offs.items) |off| try sources.append(arena, coll.doc_bytes(off));
    }
    var values: std.ArrayListUnmanaged(bson.Value) = .empty;
    var at_key: std.ArrayListUnmanaged(bson.Value) = .empty;
    for (sources.items) |bytes| {
        at_key.clearRetainingCapacity();
        // Byte-walked, and the same traversal the matcher and the index use:
        // a path through an array of subdocuments collects from each of them.
        try query.collect_values_bytes(arena, bytes, key, &at_key, 0);
        for (at_key.items) |v| switch (v) {
            // A terminal array contributes its elements rather than itself,
            // and exactly one level deep: `[[7, 8], 9]` answers `[7, 8]` and
            // `9`, never 7 and 8. The interior of the path is already unwound
            // by `collect_values_bytes`, so this only ever sees the last
            // segment's value.
            .array => |items| try values.appendSlice(arena, items),
            else => try values.append(arena, v),
        };
    }

    // Sort, then collapse equal neighbours -- see the note above for why both
    // steps use `bson.compare`. `std.mem.sort` is stable, so when several
    // documents spell one value differently (`1` and `1.0`) the representation
    // that survives is the one the scan met first.
    std.mem.sort(bson.Value, values.items, {}, value_less);
    var n: usize = 0;
    for (values.items) |v| {
        if (n > 0 and bson.compare(values.items[n - 1], v) == .eq) continue;
        values.items[n] = v;
        n += 1;
    }
    // **The 16 MB cap, which is the answer mongod gives instead of spilling.**
    // Measured against 8.3.7: 20 MB of distinct values answers code 17217,
    // codeName `Location17217`, "Executor error during distinct command on
    // namespace: <ns> :: caused by :: distinct too big, 16mb cap". The check is
    // on the *deduped* set and not on what the scan met, which is the part worth
    // getting right: 20 MB of one repeated value is one value, and refusing it
    // would be a wrong answer where mongod returns a one-element array.
    {
        var total: usize = 0;
        for (values.items[0..n]) |v| {
            var sink: std.ArrayListUnmanaged(u8) = .empty;
            defer sink.deinit(ctx.gpa);
            try bson.write_value(v, ctx.gpa, &sink);
            total += sink.items.len;
            if (total > max_distinct_bytes) {
                return reply.put_error(
                    @intFromEnum(ErrorCode.distinct_too_big),
                    "Location17217",
                    try std.fmt.allocPrint(
                        arena,
                        "Executor error during distinct command on namespace: {s}.{s} " ++
                            ":: caused by :: distinct too big, 16mb cap",
                        .{ db_name, coll_name },
                    ),
                );
            }
        }
    }
    try reply.put("values", .{ .array = values.items[0..n] });
    try reply.put_ok();
}

/// What `distinct` may answer with, before mongod stops it. Its own constant
/// rather than `max_bson_object_size`: this is the size of a *reply field*, and
/// the two only happen to be the same number.
const max_distinct_bytes: usize = 16 * 1024 * 1024;

fn value_less(_: void, a: bson.Value, b: bson.Value) bool {
    return bson.compare(a, b) == .lt;
}

/// The shape mongod's IDL parser reports a wrong-typed command field in. A
/// driver that matches on the text is matching on this, so it is reproduced
/// rather than paraphrased.
fn distinct_wrong_type(
    reply: *wire.Reply,
    field: []const u8,
    got: bson.Value,
    want: []const u8,
) !void {
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "BSON field 'distinctCommandRequest.{s}' is the wrong type '{s}', expected type '{s}'",
        .{ field, got.type_name(), want },
    );
    return reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
}

const BucketAuto = struct {
    group_by: Expr,
    buckets: i64,
    /// The `output` accumulators, already in `$group` shape so `run_group` can
    /// take them unchanged -- the point being that the accumulator surface here
    /// is the same one `$group` has, not a second implementation of it.
    output: ?[]const bson.Pair,
};

fn parse_bucket_auto(
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    spec: bson.Value,
    what: []const u8,
) !?BucketAuto {
    const d = doc_arg(spec) orelse {
        try reply.put_error(40240, "Location40240", try std.fmt.allocPrint(
            reply.arena_alloc(),
            "The argument to $bucketAuto must be an object, but found type: {s}",
            .{spec.type_name()},
        ));
        return null;
    };
    for (d) |p| {
        const known = [_][]const u8{ "groupBy", "buckets", "output", "granularity" };
        for (known) |k| {
            if (std.mem.eql(u8, p.key, k)) break;
        } else {
            try reply.put_error(40245, "Location40245", try std.fmt.allocPrint(
                reply.arena_alloc(),
                "Unrecognized option to $bucketAuto: {s}",
                .{p.key},
            ));
            return null;
        }
    }
    const group_by_v = bson.get_pair(d, "groupBy");
    const buckets_v = bson.get_pair(d, "buckets");
    if (group_by_v == null or buckets_v == null) {
        try reply.put_error(40246, "Location40246", "$bucketAuto requires 'groupBy' and 'buckets' to be specified");
        return null;
    }
    if (!buckets_v.?.is_number()) {
        try reply.put_error(40241, "Location40241", try std.fmt.allocPrint(
            reply.arena_alloc(),
            "The $bucketAuto 'buckets' field must be a numeric value, but found type: {s}",
            .{buckets_v.?.type_name()},
        ));
        return null;
    }
    const n = Num.from(buckets_v.?).?;
    if (n == .double and n.double != @trunc(n.double)) {
        try reply.put_error(40242, "Location40242", try std.fmt.allocPrint(
            reply.arena_alloc(),
            "The $bucketAuto 'buckets' field must be representable as a 32-bit integer, but found {s}",
            .{try render(reply, buckets_v.?)},
        ));
        return null;
    }
    const buckets: i64 = @intFromFloat(n.f());
    if (buckets <= 0) {
        try reply.put_error(40243, "Location40243", try std.fmt.allocPrint(
            reply.arena_alloc(),
            "The $bucketAuto 'buckets' field must be greater than 0, but found: {d}",
            .{buckets},
        ));
        return null;
    }
    if (bson.get_pair(d, "granularity")) |g| {
        if (g != .string) {
            try reply.put_error(40261, "Location40261", try std.fmt.allocPrint(
                reply.arena_alloc(),
                "The $bucketAuto 'granularity' field must be a string, but found type: {s}",
                .{g.type_name()},
            ));
            return null;
        }
        // **Refused rather than ignored.** `granularity` rounds every boundary to
        // a preferred-number series (R5, E12, 1-2-5, ...) and it *changes the
        // answer*: measured, `R5` moved a boundary from 1 to 0.63. Accepting and
        // dropping it would answer a different question than the one asked, which
        // is what A6 forbids -- so the option is refused until the series are
        // implemented, and the sentence says which of the two it is.
        try reply.put_error(40257, "Location40257", try std.fmt.allocPrint(
            reply.arena_alloc(),
            "the $bucketAuto 'granularity' option is not implemented by this server; " ++
                "'{s}' would round every boundary to a preferred-number series and change the answer, " ++
                "so it is refused rather than ignored",
            .{g.string},
        ));
        return null;
    }
    var output: ?[]const bson.Pair = null;
    if (bson.get_pair(d, "output")) |o| {
        output = doc_arg(o) orelse {
            try reply.put_error(40244, "Location40244", try std.fmt.allocPrint(
                reply.arena_alloc(),
                "The $bucketAuto 'output' field must be an object, but found type: {s}",
                .{o.type_name()},
            ));
            return null;
        };
    }
    const compiled = (try compile_expr(reply, arena, group_by_v.?, what, &.{})) orelse return null;
    return BucketAuto{ .group_by = compiled, .buckets = buckets, .output = output };
}

/// `$bucketAuto`, whose distribution rule was recovered from thirty-two
/// measurements rather than read anywhere:
///
///   1. the target size is **`round(n / k)` computed once**, rounding half away
///      from zero -- so 5 documents in 2 buckets is 3 and 2, not 2 and 3;
///   2. every bucket takes the target except the last, which takes the rest;
///   3. a bucket **may not split equal values**, so after taking the target it
///      keeps taking while the next value equals the last one taken;
///   4. buckets that would be empty are dropped -- 6 documents in 4 buckets is
///      *three* buckets of 2.
///
/// A per-bucket `round(remaining / remaining_buckets)` also fits the 7-document
/// cases and fails at 9; that near-miss is why the rule is written down here.
fn run_bucket_auto(
    ctx: *Context,
    reply: *wire.Reply,
    auto: BucketAuto,
    input: []const *const bson.Document,
) !?[]const *const bson.Document {
    const arena = reply.arena_alloc();
    if (input.len == 0) return &.{};

    // Each document with its group value, sorted by that value.
    const Keyed = struct { key: bson.Value, doc: *const bson.Document };
    const keyed = try arena.alloc(Keyed, input.len);
    for (input, 0..) |doc, i| {
        const one = [_]*const bson.Document{doc};
        const ec = EvalCtx{ .arena = arena, .coll = null, .src = .{ .docs = &one }, .i = 0, .diag = &ctx.expr_diag };
        // A missing group value is null and is bucketed with the other nulls,
        // which sort below every number -- measured.
        keyed[i] = .{ .key = (eval_expr(ec, auto.group_by) catch |err| {
            try report_eval(ctx, reply, err);
            return null;
        }) orelse .null, .doc = doc };
    }
    std.mem.sort(Keyed, keyed, {}, struct {
        fn lt(_: void, a: Keyed, b: Keyed) bool {
            return bson.compare(a.key, b.key) == .lt;
        }
    }.lt);

    const target: usize = @intFromFloat(@max(1, @round(@as(f64, @floatFromInt(keyed.len)) /
        @as(f64, @floatFromInt(auto.buckets)))));

    // Bucket boundaries as index ranges, so the accumulators below can be run
    // over each range without copying the documents again.
    var ranges: std.ArrayListUnmanaged(struct { from: usize, to: usize }) = .empty;
    var at: usize = 0;
    var made: i64 = 0;
    while (at < keyed.len) {
        made += 1;
        var to = if (made == auto.buckets) keyed.len else @min(keyed.len, at + target);
        // Rule 3: never split equal values.
        while (to < keyed.len and bson.compare(keyed[to - 1].key, keyed[to].key) == .eq) to += 1;
        try ranges.append(arena, .{ .from = at, .to = to });
        at = to;
    }

    var out: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    for (ranges.items, 0..) |r, i| {
        // `max` is the *next* bucket's minimum, except for the last bucket,
        // whose max is its own largest value.
        const max_v = if (i + 1 < ranges.items.len) keyed[ranges.items[i + 1].from].key else keyed[r.to - 1].key;
        const id_pairs = try arena.alloc(bson.Pair, 2);
        id_pairs[0] = .{ .key = "min", .value = try bson.copy_value(arena, keyed[r.from].key) };
        id_pairs[1] = .{ .key = "max", .value = try bson.copy_value(arena, max_v) };
        const id_value = bson.Value{ .doc = id_pairs };

        const docs = try arena.alloc(*const bson.Document, r.to - r.from);
        for (r.from..r.to, 0..) |k, j| docs[j] = keyed[k].doc;

        // The bucket's own `_id` is a constant for the documents in it, so the
        // accumulators run through `run_group` unchanged -- `output` is a
        // `$group` body and is treated as one rather than reimplemented.
        var group_spec: std.ArrayListUnmanaged(bson.Pair) = .empty;
        try group_spec.append(arena, .{ .key = "_id", .value = .{ .doc = try one_pair(arena, "$literal", id_value) } });
        if (auto.output) |o| {
            try group_spec.appendSlice(arena, o);
        } else {
            try group_spec.append(arena, .{ .key = "count", .value = .{ .doc = try one_pair(arena, "$sum", .{ .int32 = 1 }) } });
        }
        const grouped = (try run_group(ctx, reply, null, group_spec.items, .{ .docs = docs })) orelse return null;
        try out.appendSlice(arena, grouped.items);
    }
    return out.items;
}

/// `$unionWith` takes a collection name or `{coll, pipeline?}`. Every refusal is
/// measured, and the two type errors are IDL-shaped (14) rather than Location
/// codes because that is where mongod parses this one.
fn union_target(reply: *wire.Reply, spec: bson.Value) !?struct { coll: []const u8, pipeline: []const bson.Value } {
    switch (spec) {
        .string => |name| return .{ .coll = name, .pipeline = &.{} },
        .doc => |d| {
            for (d) |p| {
                if (std.mem.eql(u8, p.key, "coll") or std.mem.eql(u8, p.key, "pipeline")) continue;
                try reply.put_error(40415, "Location40415", try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "BSON field '$unionWith.{s}' is an unknown field.",
                    .{p.key},
                ));
                return null;
            }
            const coll_v = bson.get_pair(d, "coll") orelse {
                try reply.put_error(9, "FailedToParse", "$unionWith stage without explicit collection must have a pipeline with $documents as first stage");
                return null;
            };
            const coll = switch (coll_v) {
                .string => |x| x,
                else => {
                    try reply.put_error(
                        @intFromEnum(ErrorCode.type_mismatch),
                        "TypeMismatch",
                        try std.fmt.allocPrint(
                            reply.arena_alloc(),
                            "BSON field '$unionWith.coll' is the wrong type '{s}', expected type 'string'",
                            .{coll_v.type_name()},
                        ),
                    );
                    return null;
                },
            };
            const pipeline = switch (bson.get_pair(d, "pipeline") orelse bson.Value{ .array = &.{} }) {
                .array => |a| a,
                else => {
                    try reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", "A pipeline must be an array of objects");
                    return null;
                },
            };
            for (pipeline) |st| {
                if (st == .doc and st.doc.len == 1 and std.mem.eql(u8, st.doc[0].key, "$out")) {
                    try reply.put_error(31441, "Location31441", "$out is not allowed within a $unionWith's sub-pipeline");
                    return null;
                }
            }
            return .{ .coll = coll, .pipeline = pipeline };
        },
        else => {
            try reply.put_error(9, "FailedToParse", try std.fmt.allocPrint(
                reply.arena_alloc(),
                "the $unionWith stage specification must be an object or string, but found {s}",
                .{spec.type_name()},
            ));
            return null;
        },
    }
}

/// Expand the stages that mongod itself implements as other stages.
///
/// `$sortByCount` **is** `{$group: {_id: <expr>, count: {$sum: 1}}}` followed by
/// `{$sort: {count: -1}}`, and `$bucket` **is** a `$group` whose `_id` is a
/// `$switch` over the boundaries, followed by a sort. Neither is a guess:
/// mongod's own refusal for a `$bucket` with no `default` is **7158303,
/// "$switch could not find a matching branch for an input, and no default was
/// specified"** -- the desugaring leaks through the error, so reproducing the
/// desugaring reproduces the error for free rather than by transcription.
///
/// Runs before the walk, so every stage below sees only stages it implements.
fn desugar_pipeline(
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    stages: []const bson.Value,
) !?[]const bson.Value {
    var any = false;
    for (stages) |v| {
        if (v != .doc or v.doc.len != 1) continue;
        const name = v.doc[0].key;
        if (std.mem.eql(u8, name, "$sortByCount") or std.mem.eql(u8, name, "$bucket")) {
            any = true;
            break;
        }
    }
    if (!any) return stages;

    var out: std.ArrayListUnmanaged(bson.Value) = .empty;
    for (stages) |v| {
        const one = v == .doc and v.doc.len == 1;
        const name = if (one) v.doc[0].key else "";
        if (one and std.mem.eql(u8, name, "$sortByCount")) {
            const spec = v.doc[0].value;
            switch (spec) {
                // Measured: a string or an object -- an expression either way --
                // and anything else is 40149.
                .string, .doc => {},
                else => {
                    try reply.put_error(40149, "Location40149", "the sortByCount field must be specified as a string or as an object");
                    return null;
                },
            }
            const group = try arena.alloc(bson.Pair, 2);
            group[0] = .{ .key = "_id", .value = spec };
            group[1] = .{ .key = "count", .value = .{ .doc = try one_pair(arena, "$sum", .{ .int32 = 1 }) } };
            try out.append(arena, .{ .doc = try one_pair(arena, "$group", .{ .doc = group }) });
            try out.append(arena, .{ .doc = try one_pair(arena, "$sort", .{
                .doc = try one_pair(arena, "count", .{ .int32 = -1 }),
            }) });
            continue;
        }
        if (one and std.mem.eql(u8, name, "$bucket")) {
            const expanded = (try desugar_bucket(reply, arena, v.doc[0].value)) orelse return null;
            try out.appendSlice(arena, expanded);
            continue;
        }
        try out.append(arena, v);
    }
    return out.items;
}

/// A value as a refusal quotes it. `render_value` is the same renderer the
/// expression errors use, so a number reads the same wherever it is reported.
fn render(reply: *wire.Reply, v: bson.Value) ![]const u8 {
    var buf: std.ArrayListUnmanaged(u8) = .empty;
    bson.render_value(v, reply.arena_alloc(), &buf) catch {};
    return buf.items;
}

fn one_pair(arena: std.mem.Allocator, key: []const u8, value: bson.Value) ![]bson.Pair {
    const p = try arena.alloc(bson.Pair, 1);
    p[0] = .{ .key = key, .value = value };
    return p;
}

/// `{$bucket: {groupBy, boundaries, default?, output?}}` becomes a `$group` over
/// a `$switch` and a `$sort`. Every refusal below is measured, and each has its
/// own code: they are not one shape with a substituted noun.
fn desugar_bucket(
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    spec: bson.Value,
) !?[]const bson.Value {
    const d = doc_arg(spec) orelse {
        try reply.put_error(40201, "Location40201", "Argument to $bucket stage must be an object");
        return null;
    };
    const known = [_][]const u8{ "groupBy", "boundaries", "default", "output" };
    for (d) |p| {
        for (known) |k| {
            if (std.mem.eql(u8, p.key, k)) break;
        } else {
            // The trailing full stop is mongod's.
            try reply.put_error(40197, "Location40197", try std.fmt.allocPrint(
                reply.arena_alloc(),
                "Unrecognized option to $bucket: {s}.",
                .{p.key},
            ));
            return null;
        }
    }
    const group_by = bson.get_pair(d, "groupBy");
    const boundaries_v = bson.get_pair(d, "boundaries");
    if (group_by == null or boundaries_v == null) {
        try reply.put_error(40198, "Location40198", "$bucket requires 'groupBy' and 'boundaries' to be specified.");
        return null;
    }
    const bounds = switch (boundaries_v.?) {
        .array => |a| a,
        else => {
            try reply.put_error(40200, "Location40200", try std.fmt.allocPrint(
                reply.arena_alloc(),
                "The $bucket 'boundaries' field must be an array, but found type: {s}.",
                .{boundaries_v.?.type_name()},
            ));
            return null;
        },
    };
    if (bounds.len < 2) {
        try reply.put_error(40192, "Location40192", try std.fmt.allocPrint(
            reply.arena_alloc(),
            "The $bucket 'boundaries' field must have at least 2 values, but found {d} value(s).",
            .{bounds.len},
        ));
        return null;
    }
    for (bounds[1..], 0..) |b, i| {
        const prev = bounds[i];
        if (bson.rank(prev) != bson.rank(b)) {
            try reply.put_error(40193, "Location40193", try std.fmt.allocPrint(
                reply.arena_alloc(),
                "All values in the the 'boundaries' option to $bucket must have the same type. " ++
                    "Found conflicting types {s} and {s}.",
                .{ prev.type_name(), b.type_name() },
            ));
            return null;
        }
        if (bson.compare(prev, b) != .lt) {
            try reply.put_error(40194, "Location40194", try std.fmt.allocPrint(
                reply.arena_alloc(),
                "The 'boundaries' option to $bucket must be sorted, but elements {d} and {d} are not in ascending order ({s} is not less than {s}).",
                .{ i, i + 1, try render(reply, prev), try render(reply, b) },
            ));
            return null;
        }
    }
    // `_id` is `{$switch: {branches: [{case: <in bucket i>, then: <lower i>}...]}}`
    // with `default` becoming the switch's own default -- which is why a missing
    // one answers `$switch`'s error and not one of $bucket's.
    var branches: std.ArrayListUnmanaged(bson.Value) = .empty;
    for (bounds[0 .. bounds.len - 1], 0..) |lower, i| {
        const upper = bounds[i + 1];
        const gte = try arena.alloc(bson.Value, 2);
        gte[0] = group_by.?;
        gte[1] = lower;
        const lt = try arena.alloc(bson.Value, 2);
        lt[0] = group_by.?;
        lt[1] = upper;
        const both = try arena.alloc(bson.Value, 2);
        both[0] = .{ .doc = try one_pair(arena, "$gte", .{ .array = gte }) };
        both[1] = .{ .doc = try one_pair(arena, "$lt", .{ .array = lt }) };
        const branch = try arena.alloc(bson.Pair, 2);
        branch[0] = .{ .key = "case", .value = .{ .doc = try one_pair(arena, "$and", .{ .array = both }) } };
        branch[1] = .{ .key = "then", .value = .{ .doc = try one_pair(arena, "$literal", lower) } };
        try branches.append(arena, .{ .doc = branch });
    }
    var switch_spec: std.ArrayListUnmanaged(bson.Pair) = .empty;
    try switch_spec.append(arena, .{ .key = "branches", .value = .{ .array = branches.items } });
    if (bson.get_pair(d, "default")) |dflt| {
        try switch_spec.append(arena, .{ .key = "default", .value = .{ .doc = try one_pair(arena, "$literal", dflt) } });
    }

    // `output` replaces the default `{count: {$sum: 1}}` rather than adding to it.
    var group: std.ArrayListUnmanaged(bson.Pair) = .empty;
    try group.append(arena, .{ .key = "_id", .value = .{ .doc = try one_pair(arena, "$switch", .{ .doc = switch_spec.items }) } });
    if (bson.get_pair(d, "output")) |out_spec| {
        const od = doc_arg(out_spec) orelse {
            try reply.put_error(40196, "Location40196", "The 'output' field to $bucket must be an object");
            return null;
        };
        try group.appendSlice(arena, od);
    } else {
        try group.append(arena, .{ .key = "count", .value = .{ .doc = try one_pair(arena, "$sum", .{ .int32 = 1 }) } });
    }

    const out = try arena.alloc(bson.Value, 2);
    out[0] = .{ .doc = try one_pair(arena, "$group", .{ .doc = group.items }) };
    // Sorted by `_id`, which puts a `default` bucket wherever BSON order puts it
    // -- measured: a string default sorts after the numbers, a negative number
    // before them.
    out[1] = .{ .doc = try one_pair(arena, "$sort", .{ .doc = try one_pair(arena, "_id", .{ .int32 = 1 }) }) };
    return out;
}

fn cmd_aggregate(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    if (try refuse_let(msg, reply, "unrecognized field 'let'")) return;
    const db_name = msg.db_name() orelse return invalid_arg(reply, "aggregate requires $db");
    // May be absent: `db.aggregate([...])` sends `{aggregate: 1}`. Dispatch let
    // it through without a collection lock (`Command.db_level`), so nothing
    // below may touch a collection until this is known to be a name.
    const maybe_coll = str_arg(msg.body.get("aggregate").?);

    const batch_size = (try aggregate_batch_size(reply, msg) orelse return).value;
    const pipeline_value = msg.body.get("pipeline") orelse
        return missing_required_field(reply, "aggregate", "pipeline");
    var stages = switch (pipeline_value) {
        .array => |a| a,
        else => return bad_value(reply, "pipeline must be an array"),
    };
    // `$sortByCount` and `$bucket` become the stages they *are* before anything
    // else looks at the pipeline. Done here rather than in the walk so that the
    // write-stage scan, the lock set and the count fast path below all see the
    // expansion -- a `$bucket` is a `$group`, and every one of them needs to know
    // that.
    stages = (try desugar_pipeline(reply, reply.arena_alloc(), stages)) orelse return;

    // **`linearizable` and a write stage are refused together**, and only
    // together: measured on mongod 8.3.7, a plain pipeline under a linearizable
    // read concern is accepted and one carrying `$out` or `$merge` is not. The
    // reason is the promise -- linearizable says "no stale primary read this",
    // and a stage that then *writes* what it read cannot be given it. The
    // three-phase read-concern judgement above cannot see this: it knows the
    // command, and this depends on the pipeline.
    if (write_stage_name(stages)) |stage| {
        if (read_concern_level(msg) == .linearizable) {
            return invalid_arg(reply, try std.fmt.allocPrint(
                reply.arena_alloc(),
                "Command aggregate does not support {{ readConcern: {{ level: \"linearizable\", " ++
                    "provenance: \"clientSupplied\" }} }} :: caused by :: {s} cannot be used " ++
                    "with a 'linearizable' read concern level",
                .{stage},
            ));
        }
    }

    // A database-level pipeline, refused here because this server implements no
    // stage that can run without a collection. The order is measured: mongod
    // answers a missing `pipeline` and a bad `cursor.batchSize` *before* this,
    // which is why those two are parsed above.
    // **Every collection this pipeline reads, locked together and in order.**
    // Dispatch resolved the namespace but did not take its lock
    // (`Command.own_coll_locks`), because a `$lookup` names collections it has
    // never heard of -- and taking those one at a time admits the `a -> b` /
    // `b -> a` cycle that `Engine.LockSet` exists to prevent. The set is built
    // from the pipeline before anything reads a document.
    var locks = db.Engine.LockSet.init(ctx.engine, false);
    defer locks.release();
    if (maybe_coll) |c| locks.add(db_name, c) catch {};
    for (stages) |stage_v| {
        const stage = switch (stage_v) {
            .doc => |d| d,
            else => continue,
        };
        if (stage.len != 1) continue;
        // **Every collection the pipeline reads, not only `$lookup`'s.**
        // `$unionWith` reads a second one too, and it was not in this set: the
        // stage read a collection whose lock nobody held, which is the shape of
        // the bug `drop` taught this file. Its name is either the bare string or
        // the `coll` field, and both forms are added here so the *lock* does not
        // depend on which spelling the client used.
        const from: ?[]const u8 = blk: {
            if (std.mem.eql(u8, stage[0].key, "$lookup")) {
                const spec = doc_arg(stage[0].value) orelse break :blk null;
                break :blk str_arg(bson.get_pair(spec, "from"));
            }
            if (std.mem.eql(u8, stage[0].key, "$unionWith")) {
                if (stage[0].value == .string) break :blk stage[0].value.string;
                const spec = doc_arg(stage[0].value) orelse break :blk null;
                break :blk str_arg(bson.get_pair(spec, "coll"));
            }
            break :blk null;
        };
        if (from) |name| {
            locks.add(db_name, name) catch {
                return bad_value(
                    reply,
                    "a pipeline may not read more collections than this server can lock at once",
                );
            };
        }
    }
    locks.acquire() catch return error.Canceled;

    // `$changeStream` is a source stage like `$collStats`, and it is handled
    // before the collection is looked up for the same reason: a stream over a
    // namespace that does not exist yet is legal -- the collection may be
    // created while the client is watching.
    if (stages.len > 0 and stages[0] == .doc and stages[0].doc.len == 1 and
        std.mem.eql(u8, stages[0].doc[0].key, "$changeStream"))
    {
        if (ctx.txn != null) {
            return reply.put_error(
                @intFromEnum(ErrorCode.operation_not_supported_in_transaction),
                "OperationNotSupportedInTransaction",
                "Stage not supported inside of a multi-document transaction: $changeStream",
            );
        }
        if (ctx.repl_set == null) {
            // Measured against a standalone mongod: 40573, and the sentence
            // names mongos as the other place it works.
            return reply.put_error(
                40573,
                "Location40573",
                "The $changeStream stage is only supported on replica sets or mongos",
            );
        }
        return run_change_stream(ctx, reply, db_name, maybe_coll, stages, batch_size);
    }

    const coll_name = maybe_coll orelse return db_level_refusal(reply, stages);

    // countDocuments() reaches us as [{$match: F}?, {$group: {_id: <literal>,
    // n: {$sum: 1}}}]. The general path answers that by materializing every
    // matching document and then throwing them all away, so recognize the
    // shape and answer it from a counting scan instead.
    if (try count_only_pipeline(reply, stages)) |shape| {
        // The fast path answers the filter without going through the branch
        // below that judges one, so it judges its own -- countDocuments() is
        // how a driver spells `count`, and a `$bogus` in it must not be the
        // one shape that still answers zero.
        var shape_filter = shape.filter;
        if (try refuse_filter_ctx(ctx, reply, &shape_filter)) return;
        const n = try scan_matching(ctx, db_name, coll_name, shape_filter, 0, null);
        // No documents means no groups at all, not a group holding zero —
        // same as the general path, which builds groups per document.
        var docs: []const *const bson.Document = &.{};
        if (n > 0) {
            const arena = reply.arena_alloc();
            const pairs = try arena.alloc(bson.Pair, 1 + shape.accs.len);
            pairs[0] = .{ .key = "_id", .value = try bson.copy_value(arena, shape.id_value) };
            for (shape.accs, 0..) |acc, i| {
                // Mirrors run_group's coercion exactly: an integral sum in
                // int32 range comes back as int32, otherwise a double.
                const sum: f64 = @as(f64, @floatFromInt(n)) * acc.term;
                pairs[1 + i] = .{
                    .key = acc.key,
                    .value = if (sum == @floor(sum) and sum <= 2_147_483_647 and sum >= -2_147_483_648)
                        .{ .int32 = @intFromFloat(sum) }
                    else
                        .{ .double = sum },
                };
            }
            const doc = try doc_from_pairs(arena, pairs);
            const one = try arena.alloc(*const bson.Document, 1);
            one[0] = doc;
            docs = one;
        }
        try emit_first_batch(ctx, reply, db_name, coll_name, null, docs, batch_size);
        return reply.put_ok();
    }

    // The pipeline operates on a stream of documents; each stage transforms
    // the current window [start, end). Before $group the stream holds slab
    // offsets (matched in place, never materialized); $group replaces it
    // with generated group documents, so the stream flips to tree form.
    var offs: std.ArrayListUnmanaged(u64) = .empty;
    defer offs.deinit(ctx.gpa);
    var trees: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    defer trees.deinit(ctx.gpa);
    var in_trees = false;
    // No such collection is an empty result, not an absent one. A bare
    // `return` here sent a reply with no `ok` field at all, which the driver
    // reports as the uninformative `MongoServerError: n/a` -- and it is what
    // `db.aggregate(...)` hits, because a database-level aggregate names no
    // collection. MongoDB answers an aggregate over a missing collection with
    // an empty cursor.
    // `$collStats` is a *source* stage: it generates a document instead of
    // reading one, so it is parsed before the collection is looked up -- for it,
    // a missing collection is not an empty result. What it produces is seeded
    // into the materialized stream below, so every stage after it runs through
    // the ordinary walk rather than a path of its own.
    const stats_spec = leading_coll_stats(stages);
    if (stats_spec != null and ctx.txn != null) {
        // Measured against a single-node replica set: the *stage* is refused
        // with a sentence of its own, where the `collStats` command inside a
        // transaction says "Cannot run 'collStats' in a multi-document
        // transaction." Same code, two sentences, and the difference is which
        // of the two the client actually sent.
        //
        // It is also the answer this engine needs: a transaction's pipeline
        // reads the merged view, and a `count` that reported the committed
        // number while the transaction held unapplied writes would be wrong in
        // the direction nobody checks.
        return reply.put_error(
            @intFromEnum(ErrorCode.operation_not_supported_in_transaction),
            "OperationNotSupportedInTransaction",
            "Stage not supported inside of a multi-document transaction: $collStats",
        );
    }
    const stats_sections: ?CollStatsSections = if (stats_spec) |spec|
        (try coll_stats_sections(reply, spec) orelse return)
    else
        null;

    const coll: ?*Collection = coll_blk: {
        break :coll_blk ctx.engine.get_collection(db_name, coll_name) orelse {
            if (stats_sections) |sections| {
                const arena = reply.arena_alloc();
                const doc = try coll_stats_stage_doc(ctx, reply, arena, db_name, coll_name, null, sections) orelse
                    return;
                // A bare `{$collStats: {}}` over a namespace that does not exist is
                // the one shape that gets here, and this server cannot carry it
                // through the stages that may follow: the walk below reads documents
                // through a collection it does not have. Refused rather than
                // answered without them -- ignoring a stage is how a pipeline
                // silently means something else. PLAN §6 records it.
                if (stages.len > 1) {
                    return bad_value(
                        reply,
                        "a $collStats pipeline over a namespace that does not exist supports no " ++
                            "further stages in this server; the stages are refused rather than skipped",
                    );
                }
                const one = try arena.alloc(*const bson.Document, 1);
                one[0] = doc;
                try emit_first_batch(ctx, reply, db_name, coll_name, null, one, batch_size);
                return reply.put_ok();
            }
            // **Not an early reply.** A pipeline over a collection that does not
            // exist answers an empty cursor, but it is still *judged* first: an
            // unbound `$$q`, an unknown operator, `{$eq: "x"}` -- mongod refuses
            // every one of them here, and returning early spelled all six as `[]`.
            // That is A6's silent zero, and it hid because every corpus creates its
            // collection before aggregating over it.
            //
            // So the walk runs, over an empty stream. Every stage still parses and
            // still refuses; no stage reads a document, because there are none.
            break :coll_blk null;
        };
    };
    // The stage's document, seeded into the stream. `in_trees` is the switch the
    // pipeline already had for stages that must materialize; this arrives at it
    // before the first stage instead of in the middle.
    if (stats_sections) |sections| {
        const arena = reply.arena_alloc();
        const doc = try coll_stats_stage_doc(ctx, reply, arena, db_name, coll_name, coll, sections) orelse
            return;
        try trees.append(ctx.gpa, doc);
        in_trees = true;
        stages = stages[1..];
    }

    // A leading $match is pushed down into an indexed candidate scan; the
    // stage is then dropped from the pipeline so it is not applied twice.
    var pushed_down: []const bson.Pair = &.{};
    if (in_trees) {
        // The stream is already materialized -- `$collStats` seeded it -- so
        // there is nothing to push a `$match` down *into*. Without this guard a
        // `$match` after `$collStats` would be answered by scanning the
        // collection and would replace the stage's document with the documents
        // it was reporting on.
    } else if (stages.len > 0 and stages[0] == .doc and stages[0].doc.len > 0 and std.mem.eql(u8, stages[0].doc[0].key, "$match")) {
        var filter = doc_arg(stages[0].doc[0].value) orelse return bad_value(reply, "$match requires a document");
        if (try refuse_filter_ctx(ctx, reply, &filter)) return;
        _ = try scan_matching(ctx, db_name, coll_name, filter, 0, &offs);
        // Kept for the transaction path below: the stage is gone from the
        // pipeline, so a buffered document would never be filtered by it, and
        // an aggregate inside a transaction would see documents its own
        // `$match` excluded.
        pushed_down = filter;
        stages = stages[1..];
    } else {
        // Every document, in _id order. A pipeline materializes its stream
        // anyway (stages need random access to the window), so this one stays a
        // list -- but it comes from the _id_ index rather than the docs map,
        // which is ordered and does not depend on a structure that is going
        // away. Streaming the whole pipeline is M1's cursor work.
        // Null only when the collection does not exist, and then there is
        // nothing to walk -- the stream stays empty and every stage below still
        // parses, which is the whole point of not returning early.
        if (coll) |c| {
            var it = c.id_index.iter();
            while (it.next()) |e| try offs.append(ctx.gpa, e.off);
        }
    }

    // Inside a transaction the pipeline's input is the merged view, so it
    // starts already materialized: a buffered document has no offset, and every
    // stage below that walks `offs` reads the slab. `in_trees` is the switch the
    // pipeline already had for the stages that must materialize -- this just
    // arrives at it one step earlier.
    if (ctx.txn) |claim| {
        const arena = reply.arena_alloc();
        var view: std.ArrayListUnmanaged(ViewDoc) = .empty;
        try transaction_view(ctx, claim, arena, db_name, coll_name, pushed_down, offs.items, coll, &view);
        for (view.items) |d| try trees.append(ctx.gpa, try doc_tree_bytes(arena, d.bytes));
        in_trees = true;
    }

    var start: usize = 0;
    var end: usize = if (in_trees) trees.items.len else offs.items.len;
    var count_stage: ?[]const u8 = null;

    for (stages) |stage_v| {
        const stage = switch (stage_v) {
            .doc => |pairs| pairs,
            else => return bad_value(reply, "pipeline stages must be documents"),
        };
        if (stage.len == 0) continue;
        const stage_name = stage[0].key;
        if (std.mem.eql(u8, stage_name, "$match")) {
            var filter = doc_arg(stage[0].value) orelse return bad_value(reply, "$match requires a document");
            if (try refuse_filter_ctx(ctx, reply, &filter)) return;
            if (!in_trees) {
                var kept: std.ArrayListUnmanaged(u64) = .empty;
                defer kept.deinit(ctx.gpa);
                for (offs.items[start..end]) |off| {
                    if (try doc_matches(ctx, filter, coll.?.doc_bytes(off))) {
                        try kept.append(ctx.gpa, off);
                    }
                }
                offs.deinit(ctx.gpa);
                offs = kept;
                kept = .empty;
            } else {
                var kept: std.ArrayListUnmanaged(*const bson.Document) = .empty;
                defer kept.deinit(ctx.gpa);
                for (trees.items[start..end]) |d| {
                    if (try query.matches(ctx.gpa, &.{ .arena = undefined, .pairs = filter }, d)) {
                        try kept.append(ctx.gpa, d);
                    }
                }
                trees.deinit(ctx.gpa);
                trees = kept;
                kept = .empty;
            }
            start = 0;
            end = (if (in_trees) trees.items.len else offs.items.len);
        } else if (std.mem.eql(u8, stage_name, "$bucketAuto")) {
            const arena = reply.arena_alloc();
            const auto = (try parse_bucket_auto(reply, arena, stage[0].value, "the groupBy of a $bucketAuto")) orelse return;
            if (!in_trees) {
                var all: std.ArrayListUnmanaged(*const bson.Document) = .empty;
                errdefer all.deinit(ctx.gpa);
                for (offs.items[start..end]) |off| try all.append(ctx.gpa, try doc_tree(arena, coll.?, off));
                trees.deinit(ctx.gpa);
                trees = all;
                all = .empty;
                in_trees = true;
                start = 0;
                end = trees.items.len;
            }
            const bucketed = (try run_bucket_auto(ctx, reply, auto, trees.items[start..end])) orelse return;
            trees.deinit(ctx.gpa);
            trees = .empty;
            try trees.appendSlice(ctx.gpa, bucketed);
            in_trees = true;
            start = 0;
            end = trees.items.len;
        } else if (std.mem.eql(u8, stage_name, "$sample")) {
            const spec = doc_arg(stage[0].value) orelse {
                return reply.put_error(28745, "Location28745", "the $sample stage specification must be an object");
            };
            for (spec) |p| {
                if (std.mem.eql(u8, p.key, "size")) continue;
                return reply.put_error(28748, "Location28748", try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "unrecognized option to $sample: {s}",
                    .{p.key},
                ));
            }
            const size_v = bson.get_pair(spec, "size") orelse {
                return reply.put_error(28749, "Location28749", "$sample stage must specify a size");
            };
            if (!size_v.is_number()) {
                return reply.put_error(28746, "Location28746", "size argument to $sample must be a number");
            }
            // **Truncated, not rounded**: measured, `{size: 2.9}` returns two
            // documents. And a non-positive size is refused rather than answered
            // with an empty batch.
            const want_f = @trunc(Num.from(size_v).?.f());
            if (want_f <= 0) {
                return reply.put_error(28747, "Location28747", "size argument to $sample must be a positive integer");
            }
            const want: usize = @intFromFloat(@min(want_f, @as(f64, @floatFromInt(end - start))));
            // A partial Fisher-Yates over the window, which takes `want`
            // documents uniformly without materializing a permutation of the
            // whole stream. The seed comes from the clock rather than from a
            // fixed number: two `$sample` stages in one pipeline must not agree.
            var prng = std.Random.DefaultPrng.init(@bitCast(std.Io.Timestamp.now(ctx.io, .real).toMilliseconds() +% @as(i64, @intCast(start))));
            const rand = prng.random();
            var i: usize = 0;
            while (i < want) : (i += 1) {
                const j = start + i + rand.uintLessThan(usize, end - start - i);
                if (in_trees) {
                    std.mem.swap(*const bson.Document, &trees.items[start + i], &trees.items[j]);
                } else {
                    std.mem.swap(u64, &offs.items[start + i], &offs.items[j]);
                }
            }
            end = start + want;
        } else if (std.mem.eql(u8, stage_name, "$unionWith")) {
            const arena = reply.arena_alloc();
            const other = (try union_target(reply, stage[0].value)) orelse return;
            // Materialize this side first: the union appends, so the stream has
            // to be in tree form before anything is added to it -- and it has to
            // be *collapsed to its window*, because appending past `end` would
            // resurrect the documents a preceding `$limit` or `$skip` removed.
            // Measured: `$sort`, `$limit: 2`, `$unionWith` is four documents, and
            // without this it was nine.
            {
                var all: std.ArrayListUnmanaged(*const bson.Document) = .empty;
                errdefer all.deinit(ctx.gpa);
                if (in_trees) {
                    try all.appendSlice(ctx.gpa, trees.items[start..end]);
                } else {
                    for (offs.items[start..end]) |off| try all.append(ctx.gpa, try doc_tree(arena, coll.?, off));
                }
                trees.deinit(ctx.gpa);
                trees = all;
                all = .empty;
                in_trees = true;
                start = 0;
                end = trees.items.len;
            }
            // A collection that is not there contributes nothing -- measured,
            // and it is the same rule `$lookup` follows.
            if (ctx.engine.get_collection(db_name, other.coll)) |target| {
                var input: std.ArrayListUnmanaged(*const bson.Document) = .empty;
                var it = target.id_index.iter();
                while (it.next()) |e| try input.append(arena, try doc_tree(arena, target, e.off));
                // The sub-pipeline runs over the other collection through the
                // same runner `$facet` uses, so a stage this server refuses is
                // refused there too rather than being skipped.
                const produced = if (other.pipeline.len == 0)
                    input.items
                else
                    (try run_facet_pipeline(ctx, reply, target, other.pipeline, input.items)) orelse return;
                for (produced) |d| try trees.append(ctx.gpa, d);
                end = trees.items.len;
            }
        } else if (std.mem.eql(u8, stage_name, "$sort")) {
            const keys = try parse_sort_keys(reply, stage[0].value);
            if (keys.len > 0) {
                const arena = reply.arena_alloc();
                if (!in_trees) {
                    // Sorting needs the values; materialize and switch the
                    // stream to tree form for the rest of the pipeline.
                    //
                    // The list buffer must come from `ctx.gpa`, because that is
                    // what frees it: ownership moves to `trees`, and `trees` is
                    // released by this function's `defer trees.deinit(ctx.gpa)`
                    // and by the $match branch above. Building it from the
                    // reply arena instead handed a gpa-free an arena-owned
                    // pointer -- a remote, client-triggerable invalid free that
                    // macOS malloc turns into SIGTRAP with no panic text, so it
                    // read as "the connection closed". Any pipeline with $sort
                    // and no preceding $group reached it.
                    //
                    // The *documents* stay in the arena on purpose: it outlives
                    // the command, and only the ArrayList's own allocator has
                    // to match its deinit.
                    var all: std.ArrayListUnmanaged(*const bson.Document) = .empty;
                    errdefer all.deinit(ctx.gpa);
                    for (offs.items) |off| try all.append(ctx.gpa, try doc_tree(arena, coll.?, off));
                    trees.deinit(ctx.gpa);
                    trees = all;
                    all = .empty;
                    in_trees = true;
                }
                try query.sort_docs(arena, trees.items[start..end], keys);
            }
        } else if (std.mem.eql(u8, stage_name, "$skip")) {
            const n = try stage_count(reply, stage[0].value, "$skip") orelse return;
            start = @min(start + n, end);
        } else if (std.mem.eql(u8, stage_name, "$limit")) {
            const n = try stage_count(reply, stage[0].value, "$limit") orelse return;
            end = @min(end, start + n);
        } else if (std.mem.eql(u8, stage_name, "$lookup")) {
            const spec = doc_arg(stage[0].value) orelse {
                const text = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "the $lookup stage specification must be an object, but found {s}",
                    .{stage[0].value.type_name()},
                );
                return reply.put_error(@intFromEnum(ErrorCode.failed_to_parse), "FailedToParse", text);
            };
            const arena = reply.arena_alloc();
            var materialized: std.ArrayListUnmanaged(*const bson.Document) = .empty;
            if (in_trees) {
                try materialized.appendSlice(arena, trees.items[start..end]);
            } else {
                for (offs.items[start..end]) |off| {
                    try materialized.append(arena, try doc_tree(arena, coll.?, off));
                }
            }
            const joined = try run_lookup(ctx, reply, db_name, spec, materialized.items) orelse return;
            offs.deinit(ctx.gpa);
            offs = .empty;
            trees.deinit(ctx.gpa);
            trees = .empty;
            try trees.appendSlice(ctx.gpa, joined);
            in_trees = true;
            start = 0;
            end = trees.items.len;
        } else if (std.mem.eql(u8, stage_name, "$facet")) {
            // Every sub-pipeline sees the *same* input, so the stream is
            // materialized once and each facet gets the whole list. That is also
            // why a facet cannot be pushed down or streamed: it is N pipelines
            // over one window, and the window has to exist before any of them
            // runs.
            const spec = switch (stage[0].value) {
                .doc => |d| if (d.len > 0) d else null,
                else => null,
            } orelse {
                const text = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "the $facet specification must be a non-empty object, but found: $facet: {s}",
                    .{try rendered_scalar(reply.arena_alloc(), stage[0].value)},
                );
                return reply.put_error(
                    @intFromEnum(ErrorCode.location_facet_spec),
                    "Location40169",
                    text,
                );
            };
            const arena = reply.arena_alloc();
            var materialized: std.ArrayListUnmanaged(*const bson.Document) = .empty;
            if (in_trees) {
                try materialized.appendSlice(arena, trees.items[start..end]);
            } else {
                for (offs.items[start..end]) |off| {
                    try materialized.append(arena, try doc_tree(arena, coll.?, off));
                }
            }
            const out_pairs = try arena.alloc(bson.Pair, spec.len);
            for (spec, 0..) |facet, fi| {
                const sub = switch (facet.value) {
                    .array => |a| a,
                    else => |v| {
                        const text = try std.fmt.allocPrint(
                            arena,
                            "arguments to $facet must be arrays, {s} is type {s}",
                            .{ facet.key, v.type_name() },
                        );
                        return reply.put_error(
                            @intFromEnum(ErrorCode.location_facet_not_array),
                            "Location40170",
                            text,
                        );
                    },
                };
                const produced = try run_facet_pipeline(ctx, reply, coll, sub, materialized.items) orelse return;
                const values = try arena.alloc(bson.Value, produced.len);
                for (produced, 0..) |d, i| values[i] = .{ .doc = d.pairs };
                out_pairs[fi] = .{ .key = try arena.dupe(u8, facet.key), .value = .{ .array = values } };
            }
            // One document out, whatever came in: later stages see it and the
            // cursor reports a batch of one.
            offs.deinit(ctx.gpa);
            offs = .empty;
            trees.deinit(ctx.gpa);
            trees = .empty;
            try trees.append(ctx.gpa, try doc_from_pairs(arena, out_pairs));
            in_trees = true;
            start = 0;
            end = trees.items.len;
        } else if (std.mem.eql(u8, stage_name, "$group")) {
            const gp = doc_arg(stage[0].value) orelse return bad_value(reply, "$group requires a document");
            const src: Stream = if (in_trees)
                .{ .docs = trees.items[start..end] }
            else
                .{ .offsets = offs.items[start..end] };
            const grouped_opt = try run_group(ctx, reply, coll, gp, src);
            var grouped = grouped_opt orelse return;
            // Group results replace the stream: later stages see groups.
            offs.deinit(ctx.gpa);
            offs = .empty;
            trees.deinit(ctx.gpa);
            trees = grouped;
            grouped = .empty;
            in_trees = true;
            start = 0;
            end = trees.items.len;
        } else if (std.mem.eql(u8, stage_name, "$addFields") or std.mem.eql(u8, stage_name, "$set") or
            std.mem.eql(u8, stage_name, "$unset") or std.mem.eql(u8, stage_name, "$replaceRoot") or
            std.mem.eql(u8, stage_name, "$replaceWith") or
            std.mem.eql(u8, stage_name, "$unwind") or std.mem.eql(u8, stage_name, "$project"))
        {
            // The stages that rewrite a document, all one shape: read the
            // window, build a new list, replace the stream. The design review
            // expected these to need a per-stage iterator because `$unwind` is
            // 1->N -- true of the window as it stood, and no longer true once a
            // stage rebuilds the list rather than moving bounds over it.
            const arena = reply.arena_alloc();
            var built: std.ArrayListUnmanaged(*const bson.Document) = .empty;
            errdefer built.deinit(ctx.gpa);
            const rewrite = try compile_rewrite(ctx, reply, arena, stage_name, stage[0].value) orelse return;
            var w: usize = start;
            while (w < end) : (w += 1) {
                const doc = if (in_trees) trees.items[w] else try doc_tree(arena, coll.?, offs.items[w]);
                const ec: EvalCtx = .{
                    .arena = arena,
                    .coll = coll,
                    .src = .{ .docs = (&doc)[0..1] },
                    .i = 0,
                    .diag = &ctx.expr_diag,
                };
                apply_rewrite(ec, rewrite, doc, &built, ctx.gpa) catch |err| {
                    try report_eval(ctx, reply, err);
                    return;
                };
            }
            offs.deinit(ctx.gpa);
            offs = .empty;
            trees.deinit(ctx.gpa);
            trees = built;
            built = .empty;
            in_trees = true;
            start = 0;
            end = trees.items.len;
        } else if (std.mem.eql(u8, stage_name, "$out") or std.mem.eql(u8, stage_name, "$merge")) {
            // Refused inside a transaction, and not only for parity: this
            // stage's write goes through `Context.pending_write`, which the
            // dispatch epilogue applies *after* every lock is released and
            // regardless of whether the transaction ever commits. Accepting it
            // would be the `findAndModify` mistake again -- a write inside a
            // transaction that is neither invisible nor undoable. mongod
            // refuses it with 263, measured.
            if (ctx.txn != null) {
                _ = try not_in_transaction(reply, stage_name);
                return;
            }
            const is_out = std.mem.eql(u8, stage_name, "$out");
            // MongoDB requires either to be last, and this server needs it too:
            // the stage does not produce a stream for a later one to read.
            if (!std.mem.eql(u8, stage_name, stages[stages.len - 1].doc[0].key)) {
                const detail = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "{s} can only be the final stage in the pipeline",
                    .{stage_name},
                );
                return reply.put_error(@intFromEnum(ErrorCode.location_write_stage_not_last), "Location40601", detail);
            }
            const target = (try write_stage_target(reply, db_name, stage[0].value, is_out)) orelse return;
            const arena = reply.arena_alloc();
            var out_docs: std.ArrayListUnmanaged(*const bson.Document) = .empty;
            if (in_trees) {
                for (trees.items[start..end]) |d| try out_docs.append(arena, d);
            } else {
                for (offs.items[start..end]) |off| try out_docs.append(arena, try doc_tree(arena, coll.?, off));
            }
            // Handed to the epilogue rather than written here: see
            // `Context.pending_write`. The documents live in the reply's arena,
            // which outlives it.
            ctx.pending_write = .{
                .db = target.db,
                .coll = target.coll,
                .docs = out_docs.items,
                .mode = if (is_out) .replace else .merge,
            };
            // Both stages answer an empty cursor, as mongod does: the output
            // went to a collection, not to the client.
            try emit_first_batch(ctx, reply, db_name, coll_name, null, &.{}, batch_size);
            return reply.put_ok();
        } else if (std.mem.eql(u8, stage_name, "$count")) {
            count_stage = switch (stage[0].value) {
                .string => |s| s,
                else => return bad_value(reply, "$count requires a string"),
            };
        } else if (std.mem.eql(u8, stage_name, "$collStats")) {
            // Reachable only when it is *not* first: a leading one was consumed
            // above. mongod's sentence says exactly that, and it is not the
            // "unrecognized stage" the else arm would otherwise send for a stage
            // this server does implement.
            return reply.put_error(
                @intFromEnum(ErrorCode.location_stage_must_be_first),
                "Location40602",
                "$collStats is only valid as the first stage in a pipeline",
            );
        } else {
            const msg_text = try std.fmt.allocPrint(reply.arena_alloc(), "Unrecognized pipeline stage name: '{s}'", .{stage_name});
            // 40324 is right for "unrecognized stage" but its name is not
            // `InvalidPipelineOperator` (that is 168). mongod reports numeric
            // Location codes under a `Location<n>` name -- verified by asking a
            // real mongod for an unknown stage.
            const code = @intFromEnum(ErrorCode.location_unrecognized_stage);
            return reply.put_error(code, "Location40324", msg_text);
        }
    }

    if (count_stage) |name| {
        const len = if (in_trees) trees.items[start..end].len else offs.items[start..end].len;
        const c = try reply.arena_alloc().alloc(bson.Pair, 1);
        c[0] = .{ .key = try reply.arena_alloc().dupe(u8, name), .value = .{ .int32 = @intCast(len) } };
        const one = try reply.arena_alloc().alloc(*const bson.Document, 1);
        one[0] = try doc_from_pairs(reply.arena_alloc(), c);
        try emit_first_batch(ctx, reply, db_name, coll_name, null, one, batch_size);
    } else {
        const arena = reply.arena_alloc();
        if (in_trees) {
            const window = trees.items[start..end];
            try emit_first_batch(ctx, reply, db_name, coll_name, null, window, batch_size);
        } else {
            var page: std.ArrayListUnmanaged(*const bson.Document) = .empty;
            for (offs.items[start..end]) |off| try page.append(arena, try doc_tree(arena, coll.?, off));
            const window = page.items;
            try emit_first_batch(ctx, reply, db_name, coll_name, null, window, batch_size);
        }
    }
    try reply.put_ok();
}

/// A pipeline whose whole answer is the number of matching documents.
const CountShape = struct {
    filter: []const bson.Pair,
    /// The literal every document groups under.
    id_value: bson.Value,
    accs: []const Acc,

    const Acc = struct { key: []const u8, term: f64 };
};

/// Recognize `[{$match: F}?, {$group: {_id: <literal>, k: {$sum: <number>}}}]`
/// — the shape a driver sends for countDocuments().
///
/// Deliberately conservative: a `_id` of `"$field"`, an accumulator over a
/// field, or any other stage needs the documents themselves, so anything
/// that is not exactly this shape returns null and takes the general path.
fn count_only_pipeline(reply: *wire.Reply, stages: []const bson.Value) !?CountShape {
    if (stages.len == 0 or stages.len > 2) return null;

    var filter: []const bson.Pair = &.{};
    if (stages.len == 2) {
        const first = switch (stages[0]) {
            .doc => |p| p,
            else => return null,
        };
        if (first.len != 1 or !std.mem.eql(u8, first[0].key, "$match")) return null;
        filter = doc_arg(first[0].value) orelse return null;
    }

    const last = switch (stages[stages.len - 1]) {
        .doc => |p| p,
        else => return null,
    };
    if (last.len != 1 or !std.mem.eql(u8, last[0].key, "$group")) return null;
    const gp = doc_arg(last[0].value) orelse return null;

    const id_value = bson.get_pair(gp, "_id") orelse return null;
    switch (id_value) {
        // A field path or a computed id groups per document.
        .string => |s| if (s.len > 0 and s[0] == '$') return null,
        .doc, .array => return null,
        else => {},
    }

    var accs: std.ArrayListUnmanaged(CountShape.Acc) = .empty;
    for (gp) |p| {
        if (std.mem.eql(u8, p.key, "_id")) continue;
        const spec = switch (p.value) {
            .doc => |d| d,
            else => return null,
        };
        if (spec.len != 1 or !std.mem.eql(u8, spec[0].key, "$sum")) return null;
        const term: f64 = switch (spec[0].value) {
            .int32 => |i| @floatFromInt(i),
            .int64 => |i| @floatFromInt(i),
            .double => |d| d,
            // $sum over a field depends on the documents.
            else => return null,
        };
        try accs.append(reply.arena_alloc(), .{ .key = p.key, .term = term });
    }

    return .{ .filter = filter, .id_value = id_value, .accs = accs.items };
}

/// Refuse a `$project` that mixes inclusion with exclusion, which mongod
/// refuses too -- so this is parity rather than a limitation of this server.
/// Judged on the *flattened* flags, so a nested spec is treated the same way a
/// dotted one is.
///
/// The rest of what this used to refuse -- computed fields and nested specs --
/// is implemented now. They were refused because both read as falsy, which put
/// the whole projection into its exclusion branch and returned the entire
/// document minus that field.
fn refuse_mixed_projection(reply: *wire.Reply, flags: []const bson.Pair) !bool {
    var include: ?bool = null;
    for (flags) |p| {
        // `_id` is the one field that may be excluded from an inclusion
        // projection, so it never decides which kind this is.
        if (std.mem.eql(u8, p.key, "_id")) continue;
        const flag = query.truthy(p.value);
        if (include) |want| {
            if (want != flag) {
                const detail = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "Invalid $project :: caused by :: Cannot do {s} on field {s} in {s} projection",
                    .{
                        if (flag) "inclusion" else "exclusion",
                        p.key,
                        if (want) "inclusion" else "exclusion",
                    },
                );
                try reply.put_error(@intFromEnum(ErrorCode.location_project_mixed), "Location31254", detail);
                return true;
            }
        } else include = flag;
    }
    return false;
}

/// One document put through a projection, as a tree the rest of the pipeline
/// can read. This is what makes `$project` a stage rather than a note about how
/// to print the answer.
fn projected_tree(
    arena: std.mem.Allocator,
    doc: *const bson.Document,
    pp: []const bson.Pair,
) !*const bson.Document {
    var out: std.ArrayListUnmanaged(bson.Pair) = .empty;
    try query.project(arena, doc, &.{ .arena = undefined, .pairs = pp }, &out);
    const projected = try arena.create(bson.Document);
    projected.* = .{ .arena = undefined, .pairs = out.items };
    return projected;
}

/// Where a `$out` or `$merge` writes, or null once the client has been told
/// why not.
///
/// `$out` takes a collection name or `{db, coll}`; `$merge` takes `into` in
/// either of those shapes. Everything past that -- `whenMatched`,
/// `whenNotMatched`, `on`, `let` -- selects behaviour this server does not
/// have, so it is refused rather than ignored: a `whenMatched: "fail"` that
/// silently merged would be the same lie Tier 0 spent three commits removing.
fn write_stage_target(
    reply: *wire.Reply,
    db_name: []const u8,
    v: bson.Value,
    is_out: bool,
) !?struct { db: []const u8, coll: []const u8 } {
    var spec = v;
    if (!is_out) {
        const d = doc_arg(v) orelse {
            // mongod's IDL parser answers for the whole stage document.
            try reply.put_error(
                @intFromEnum(ErrorCode.idl_failed_to_parse),
                "IDLFailedToParse",
                "BSON field '$merge.into' is missing but a required field",
            );
            return null;
        };
        for (d) |p| {
            if (std.mem.eql(u8, p.key, "into")) continue;
            const detail = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "$merge does not support '{s}' on this server: only the default " ++
                    "whenMatched/whenNotMatched behaviour is implemented",
                .{p.key},
            );
            try reply.put_error(@intFromEnum(ErrorCode.idl_unknown_field), "IDLUnknownField", detail);
            return null;
        }
        spec = bson.get_pair(d, "into") orelse {
            try reply.put_error(
                @intFromEnum(ErrorCode.idl_failed_to_parse),
                "IDLFailedToParse",
                "BSON field '$merge.into' is missing but a required field",
            );
            return null;
        };
    }
    switch (spec) {
        .string => |name| return .{ .db = db_name, .coll = name },
        .doc => |d| {
            const coll = str_arg(bson.get_pair(d, "coll")) orelse {
                try bad_value(reply, "the target of a write stage needs a coll");
                return null;
            };
            return .{ .db = str_arg(bson.get_pair(d, "db")) orelse db_name, .coll = coll };
        },
        else => {
            try bad_value(reply, "the target of a write stage must be a string or a document");
            return null;
        },
    }
}

/// Apply what an aggregation's last stage asked for. The caller holds no lock.
///
/// Not atomic, and that has to be said out loud: mongod replaces an `$out`
/// target atomically, and this engine has no cross-collection atomicity and no
/// rename to build one out of. A crash between the drop and the last insert
/// leaves the target holding part of the new output where MongoDB would leave
/// the whole of the old. Recorded in `docs/M2_DESIGN_REVIEW.md` as the open
/// half of this decision rather than papered over: the shape that fixes it is
/// write-to-temp-and-rename, and rename is a command this server does not have.
fn apply_pending_write(ctx: *Context, pending: PendingWrite) !void {
    // **The catalog lock, exclusively, and this used to be `engine.lock()`.**
    // That is the legacy whole-engine lock, and `db.zig`'s field comment says
    // what it is: something the unit tests take and no production path does. So
    // this excluded nobody. What it does here is drop a collection -- freeing a
    // `*Collection` other fibers hold pointers to -- and then create and write
    // one, all of which mutate the maps every other command reads under the
    // catalog lock. An `$out` concurrent with a `drop`, a `create`, or a write
    // to the target was the same use-after-free `drop` itself had at `3c5eee2`,
    // reachable from any pipeline.
    //
    // Exclusive on the catalog is enough and a collection lock is not also
    // needed, for the reason `cmd_drop` gives: every collection lock in the
    // engine is taken while holding the catalog at least shared, so holding it
    // exclusively already keeps every one of them out.
    //
    // Taking it here is not a second lock: the epilogue released the command's
    // own locks two statements ago, precisely so this could be a fresh
    // acquisition in the declared order (session -> catalog -> collection -> log).
    try ctx.engine.lock_catalog(true);
    defer ctx.engine.unlock_catalog(true);
    if (pending.mode == .replace) {
        // `$out` means "the target holds this and nothing else". A missing
        // target is not an error here -- `drop_collection` answers false --
        // and the drop is logged now, so an `$out` that replaced a collection
        // survives the next open the same way it survives this one.
        _ = try ctx.engine.drop_collection(pending.db, pending.coll);
    }
    for (pending.docs) |d| {
        // The pairs belong to the reply's arena; this Document is only a
        // carrier, so its own arena is empty and frees nothing that matters.
        var doc: bson.Document = .{ .arena = std.heap.ArenaAllocator.init(ctx.gpa), .pairs = d.pairs };
        defer doc.arena.deinit();
        // `$out` writes into a collection it has just emptied, so every write
        // is an insert; `$merge`'s default pair is "replace the document with
        // this `_id`, or insert it", which is what `replace` already means.
        _ = try ctx.engine.replace(pending.db, pending.coll, &doc, ctx.oid_gen);
    }
}

/// Where a pipeline stage reads its input.
///
/// A pipeline starts as slab offsets -- matched and reordered in place, never
/// materialized -- and flips to generated documents the moment a stage
/// produces something that is not in the slab. Both forms are real and a stage
/// that reads only one of them reads the wrong list.
///
/// `$group` used to take `[]const u64` and be handed `offs.items[start..end]`
/// unconditionally, with `start`/`end` set from whichever list was live. After
/// a stage that materializes, `offs` is empty and the bounds are the tree
/// count, so a second `$group` sliced an empty list with a non-zero end and
/// panicked the server. Any client could send it.
const Stream = union(enum) {
    offsets: []const u64,
    docs: []const *const bson.Document,
    /// Raw documents the caller already holds. Added for `$expr`, which
    /// evaluates an aggregation expression against the document a *filter* is
    /// being matched against -- there is no slab offset there and no
    /// materialized tree, only bytes.
    bytes: []const []const u8,

    fn len(self: Stream) usize {
        return switch (self) {
            .offsets => |o| o.len,
            .docs => |d| d.len,
            .bytes => |b| b.len,
        };
    }
};

/// A dotted path resolved against a document tree, the counterpart of
/// `query_path_value_bytes` for the materialized half of a stream.
fn path_in_pairs(pairs: []const bson.Pair, path: []const u8) ?bson.Value {
    var it = std.mem.splitScalar(u8, path, '.');
    var cur = bson.get_pair(pairs, it.next() orelse return null) orelse return null;
    while (it.next()) |seg| {
        cur = switch (cur) {
            .doc => |p| bson.get_pair(p, seg) orelse return null,
            else => return null,
        };
    }
    return cur;
}

/// One item of a stream, resolved along `path`, whichever form the stream is
/// in. The slab side stays byte-walked: `$group` over a million documents does
/// not build a million trees to read one field.
fn stream_path(
    gpa: std.mem.Allocator,
    /// Null when the stream is materialized. An `.offsets` stream is the only
    /// form that needs one, because only it reads the slab -- which is what
    /// lets a pipeline-style update evaluate expressions against a document
    /// held in memory, before the collection it will be inserted into exists.
    coll: ?*const Collection,
    src: Stream,
    i: usize,
    path: []const u8,
) !?bson.Value {
    // The empty path is the document itself, which is what `$$ROOT` compiles to.
    if (path.len == 0) {
        return switch (src) {
            .offsets => |o| bson.Value{ .doc = try bson.spine(gpa, coll.?.doc_bytes(o[i])) },
            .docs => |d| bson.Value{ .doc = d[i].pairs },
            .bytes => |b| bson.Value{ .doc = try bson.spine(gpa, b[i]) },
        };
    }
    return switch (src) {
        .offsets => |o| try query_path_value_bytes(gpa, coll.?.doc_bytes(o[i]), path),
        .docs => |d| path_in_pairs(d[i].pairs, path),
        .bytes => |b| try query_path_value_bytes(gpa, b[i], path),
    };
}

/// A compiled aggregation expression.
///
/// Compiled once per pipeline and evaluated per document, and that split is
/// what preserves the property M2's refusals bought: a pipeline that cannot be
/// answered is refused before a single document is read, rather than half way
/// through with part of the work already reported.
const Expr = union(enum) {
    /// A `$`-prefixed string, holding the path without its sigil.
    path: []const u8,
    constant: bson.Value,
    /// `{a: <expr>, b: <expr>}`: a document whose values are expressions. This
    /// is what a compound `$group` `_id` is, and it used to collapse every
    /// document into one group keyed by the unevaluated document.
    fields: []const Field,
    array: []const Expr,
    op: Operator,
    /// `$$name`, keeping any subpath: `$$o.v` inside a `$filter` binding `o`.
    /// `$$ROOT` is *not* one of these -- it compiles to a plain path, because
    /// over a top-level document `$$ROOT.a` and `$a` are the same read.
    variable: Variable,

    const Field = struct { key: []const u8, value: Expr };
    const Variable = struct { name: []const u8, path: []const u8 };
};

/// Every named argument the date family takes, across all twenty-one operators.
/// One struct shared rather than one per operator: the overlap is heavy
/// (`timezone` appears in nine of them) and a single `compile_date` can then
/// read a field list per kind instead of a shape per kind.
const DateArgs = struct {
    /// `date` for most, `startDate` for `$dateAdd`/`$dateSubtract`/`$dateDiff`.
    date: ?Expr = null,
    end_date: ?Expr = null,
    unit: ?Expr = null,
    amount: ?Expr = null,
    timezone: ?Expr = null,
    format: ?Expr = null,
    date_string: ?Expr = null,
    on_error: ?Expr = null,
    on_null: ?Expr = null,
    iso8601: ?Expr = null,
    bin_size: ?Expr = null,
    start_of_week: ?Expr = null,
    year: ?Expr = null,
    month: ?Expr = null,
    day: ?Expr = null,
    iso_week_year: ?Expr = null,
    iso_week: ?Expr = null,
    iso_day_of_week: ?Expr = null,
    hour: ?Expr = null,
    minute: ?Expr = null,
    second: ?Expr = null,
    millisecond: ?Expr = null,
};

/// One variable an enclosing operator bound, for the length of its body.
/// `value` is optional because a bound element can be *absent*: `$map` over
/// `[1, null]` binds a null, but `$$this.missing` binds nothing at all, and
/// the two are different to every comparison in the evaluator.
const Binding = struct { name: []const u8, value: ?bson.Value };

const OpKind = enum {
    literal,
    add,
    subtract,
    multiply,
    divide,
    mod,
    eq,
    ne,
    lt,
    lte,
    gt,
    gte,
    cmp,
    all_of,
    any_of,
    not,
    cond,
    if_null,
    switch_,
    // The string family. Every one of them was measured against mongod 8.3.7
    // rather than derived, because the family has **five different answers for a
    // null operand** and no rule connecting them: `$toUpper` gives "",
    // `$concat` gives null, `$strLenCP` raises, `$strcasecmp` treats it as "",
    // and `$substrCP` gives "". A single "null in, null out" implementation
    // would be wrong four times.
    to_upper,
    to_lower,
    concat,
    str_len_cp,
    str_len_bytes,
    substr_cp,
    substr_bytes,
    split,
    trim,
    ltrim,
    rtrim,
    strcasecmp,
    index_of_cp,
    index_of_bytes,
    replace_one,
    replace_all,
    // The array family. Measured the same way and just as irregular: a null
    // input is the whole answer for `$slice`, `$setUnion` and `$map`, but it
    // *raises* for `$size` (17124), `$in` (40081), `$setEquals` (17044) and
    // `$allElementsTrue` (17040) -- four operators over arrays that disagree
    // about whether a missing array is a question or a mistake.
    size,
    is_array,
    array_elem_at,
    first_elem,
    last_elem,
    in_array,
    index_of_array,
    slice_array,
    concat_arrays,
    reverse_array,
    range,
    object_to_array,
    array_to_object,
    all_elements_true,
    any_element_true,
    set_union,
    set_intersection,
    set_difference,
    set_equals,
    set_is_subset,
    filter,
    map,
    reduce,
    // The rest of arithmetic, and trigonometry. This family is the *regular*
    // one for a change -- almost every operator shares code 28765 for a
    // non-numeric operand and answers null for a null one -- but its **return
    // types are not**: `$abs`, `$ceil`, `$floor`, `$trunc` and `$round` hand
    // back the type they were given, while `$sqrt`, `$exp`, the logarithms and
    // every trigonometric function always answer a double.
    abs,
    ceil,
    floor,
    trunc,
    round,
    sqrt,
    pow,
    exp,
    ln,
    log,
    log10,
    is_number,
    sin,
    cos,
    tan,
    asin,
    acos,
    atan,
    atan2,
    sinh,
    cosh,
    tanh,
    asinh,
    acosh,
    atanh,
    degrees_to_radians,
    radians_to_degrees,
    // Type inspection and conversion. The nine `$to*` shorthands and `$convert`
    // are one operation: `$toInt` *is* `{$convert: {to: "int"}}`, and mongod says
    // so in its refusals -- every conversion failure names `$convert` whichever
    // spelling was used.
    type_of,
    convert,
    to_string,
    to_int,
    to_long,
    to_double,
    to_bool,
    to_date,
    to_object_id,
    to_decimal,
    // The date family. The thirteen extractors take either a bare date or a
    // `{date, timezone}` document, which is why they share a compile path; the
    // six that follow take documents of their own.
    year,
    month,
    day_of_month,
    day_of_week_op,
    day_of_year_op,
    hour,
    minute,
    second,
    millisecond,
    week,
    iso_week,
    iso_week_year,
    iso_day_of_week,
    date_to_parts,
    date_from_parts,
    date_to_string,
    date_from_string,
    date_add,
    date_subtract,
    date_diff,
    date_trunc,
};

/// Whether this is one of the thirteen operators that pull a single number out
/// of a date. They all accept a bare date *or* `{date, timezone}`, and they all
/// answer an int32 -- except `$isoWeekYear`, which answers a long. Measured, and
/// there is no reason for it beyond mongod having chosen that.
fn date_extractor(kind: OpKind) bool {
    return switch (kind) {
        .year, .month, .day_of_month, .day_of_week_op, .day_of_year_op => true,
        .hour, .minute, .second, .millisecond => true,
        .week, .iso_week, .iso_week_year, .iso_day_of_week => true,
        else => false,
    };
}

/// The whole family, extractors and document-form alike.
fn date_operator(kind: OpKind) bool {
    if (date_extractor(kind)) return true;
    return switch (kind) {
        .date_to_parts, .date_from_parts, .date_to_string, .date_from_string => true,
        .date_add, .date_subtract, .date_diff, .date_trunc => true,
        else => false,
    };
}

fn date_op_name(kind: OpKind) []const u8 {
    return switch (kind) {
        .year => "$year",
        .month => "$month",
        .day_of_month => "$dayOfMonth",
        .day_of_week_op => "$dayOfWeek",
        .day_of_year_op => "$dayOfYear",
        .hour => "$hour",
        .minute => "$minute",
        .second => "$second",
        .millisecond => "$millisecond",
        .week => "$week",
        .iso_week => "$isoWeek",
        .iso_week_year => "$isoWeekYear",
        .iso_day_of_week => "$isoDayOfWeek",
        .date_to_parts => "$dateToParts",
        .date_from_parts => "$dateFromParts",
        .date_to_string => "$dateToString",
        .date_from_string => "$dateFromString",
        .date_add => "$dateAdd",
        .date_subtract => "$dateSubtract",
        .date_diff => "$dateDiff",
        .date_trunc => "$dateTrunc",
        else => unreachable,
    };
}

/// The fixed target behind each `$to*` shorthand, or null for anything else.
fn shorthand_target(kind: OpKind) ?ConvertTo {
    return switch (kind) {
        .to_string => .string,
        .to_int => .int,
        .to_long => .long,
        .to_double => .double,
        .to_bool => .bool,
        .to_date => .date,
        .to_object_id => .object_id,
        .to_decimal => .decimal,
        else => null,
    };
}

/// Whether this operator takes `{input: ..., ...}` rather than an array of
/// operands. `$trim`'s family and `$replace*` do; everything else does not.
fn op_takes_document(kind: OpKind) bool {
    return switch (kind) {
        .trim, .ltrim, .rtrim, .replace_one, .replace_all => true,
        .filter, .map, .reduce => true,
        else => false,
    };
}

const Operator = struct {
    kind: OpKind,
    args: []const Expr,
    /// `$switch` only, and only when it had one. Kept apart from `args`,
    /// because "no default" and "a default of null" are different answers --
    /// the first is an error, measured as 40069.
    fallback: ?*const Expr = null,
    /// `$convert` only: whether `onError` and `onNull` were given at all.
    ///
    /// Two flags rather than optional slots, because **absent and present-but-
    /// null are different answers**: `{onError: null}` turns a failed conversion
    /// into null, while no `onError` at all lets it refuse. The same distinction
    /// `$switch`'s `fallback` needed, for the same reason.
    has_on_error: bool = false,
    has_on_null: bool = false,
    /// The date family's named arguments, or null for every other operator.
    ///
    /// A struct of optionals rather than positions in `args`, because these
    /// operators have up to eleven named fields of which almost all are
    /// optional -- `$dateFromParts` alone has ten. Flattening that into `args`
    /// with presence flags would need a flag per field and would put the reader
    /// two lookups away from knowing which slot meant what.
    date: ?*const DateArgs = null,
    /// The variables this operator binds while evaluating its body: `$filter`
    /// and `$map` bind one, `$reduce` binds `this` and `value` in that order.
    /// Empty for every other operator.
    binds: []const []const u8 = &.{},
};

fn op_kind(name: []const u8) ?OpKind {
    const table = .{
        .{ "$literal", OpKind.literal },
        .{ "$add", OpKind.add },
        .{ "$subtract", OpKind.subtract },
        .{ "$multiply", OpKind.multiply },
        .{ "$divide", OpKind.divide },
        .{ "$mod", OpKind.mod },
        .{ "$eq", OpKind.eq },
        .{ "$ne", OpKind.ne },
        .{ "$lt", OpKind.lt },
        .{ "$lte", OpKind.lte },
        .{ "$gt", OpKind.gt },
        .{ "$gte", OpKind.gte },
        .{ "$cmp", OpKind.cmp },
        .{ "$and", OpKind.all_of },
        .{ "$or", OpKind.any_of },
        .{ "$not", OpKind.not },
        .{ "$cond", OpKind.cond },
        .{ "$ifNull", OpKind.if_null },
        .{ "$switch", OpKind.switch_ },
        .{ "$toUpper", OpKind.to_upper },
        .{ "$toLower", OpKind.to_lower },
        .{ "$concat", OpKind.concat },
        .{ "$strLenCP", OpKind.str_len_cp },
        .{ "$strLenBytes", OpKind.str_len_bytes },
        .{ "$substrCP", OpKind.substr_cp },
        .{ "$substrBytes", OpKind.substr_bytes },
        // `$substr` is `$substrBytes` and not a third implementation: measured,
        // a `$substr` that splits a UTF-8 character reports itself as
        // `$substrBytes` in the error, which is mongod saying the same thing.
        .{ "$substr", OpKind.substr_bytes },
        .{ "$split", OpKind.split },
        .{ "$trim", OpKind.trim },
        .{ "$ltrim", OpKind.ltrim },
        .{ "$rtrim", OpKind.rtrim },
        .{ "$strcasecmp", OpKind.strcasecmp },
        .{ "$indexOfCP", OpKind.index_of_cp },
        .{ "$indexOfBytes", OpKind.index_of_bytes },
        .{ "$replaceOne", OpKind.replace_one },
        .{ "$replaceAll", OpKind.replace_all },
        .{ "$size", OpKind.size },
        .{ "$isArray", OpKind.is_array },
        .{ "$arrayElemAt", OpKind.array_elem_at },
        .{ "$first", OpKind.first_elem },
        .{ "$last", OpKind.last_elem },
        .{ "$in", OpKind.in_array },
        .{ "$indexOfArray", OpKind.index_of_array },
        .{ "$slice", OpKind.slice_array },
        .{ "$concatArrays", OpKind.concat_arrays },
        .{ "$reverseArray", OpKind.reverse_array },
        .{ "$range", OpKind.range },
        .{ "$objectToArray", OpKind.object_to_array },
        .{ "$arrayToObject", OpKind.array_to_object },
        .{ "$allElementsTrue", OpKind.all_elements_true },
        .{ "$anyElementTrue", OpKind.any_element_true },
        .{ "$setUnion", OpKind.set_union },
        .{ "$setIntersection", OpKind.set_intersection },
        .{ "$setDifference", OpKind.set_difference },
        .{ "$setEquals", OpKind.set_equals },
        .{ "$setIsSubset", OpKind.set_is_subset },
        .{ "$filter", OpKind.filter },
        .{ "$map", OpKind.map },
        .{ "$reduce", OpKind.reduce },
        .{ "$abs", OpKind.abs },
        .{ "$ceil", OpKind.ceil },
        .{ "$floor", OpKind.floor },
        .{ "$trunc", OpKind.trunc },
        .{ "$round", OpKind.round },
        .{ "$sqrt", OpKind.sqrt },
        .{ "$pow", OpKind.pow },
        .{ "$exp", OpKind.exp },
        .{ "$ln", OpKind.ln },
        .{ "$log", OpKind.log },
        .{ "$log10", OpKind.log10 },
        .{ "$isNumber", OpKind.is_number },
        .{ "$sin", OpKind.sin },
        .{ "$cos", OpKind.cos },
        .{ "$tan", OpKind.tan },
        .{ "$asin", OpKind.asin },
        .{ "$acos", OpKind.acos },
        .{ "$atan", OpKind.atan },
        .{ "$atan2", OpKind.atan2 },
        .{ "$sinh", OpKind.sinh },
        .{ "$cosh", OpKind.cosh },
        .{ "$tanh", OpKind.tanh },
        .{ "$asinh", OpKind.asinh },
        .{ "$acosh", OpKind.acosh },
        .{ "$atanh", OpKind.atanh },
        .{ "$degreesToRadians", OpKind.degrees_to_radians },
        .{ "$radiansToDegrees", OpKind.radians_to_degrees },
        .{ "$type", OpKind.type_of },
        .{ "$convert", OpKind.convert },
        .{ "$toString", OpKind.to_string },
        .{ "$toInt", OpKind.to_int },
        .{ "$toLong", OpKind.to_long },
        .{ "$toDouble", OpKind.to_double },
        .{ "$toBool", OpKind.to_bool },
        .{ "$toDate", OpKind.to_date },
        .{ "$toObjectId", OpKind.to_object_id },
        .{ "$toDecimal", OpKind.to_decimal },
        .{ "$year", OpKind.year },
        .{ "$month", OpKind.month },
        .{ "$dayOfMonth", OpKind.day_of_month },
        .{ "$dayOfWeek", OpKind.day_of_week_op },
        .{ "$dayOfYear", OpKind.day_of_year_op },
        .{ "$hour", OpKind.hour },
        .{ "$minute", OpKind.minute },
        .{ "$second", OpKind.second },
        .{ "$millisecond", OpKind.millisecond },
        .{ "$week", OpKind.week },
        .{ "$isoWeek", OpKind.iso_week },
        .{ "$isoWeekYear", OpKind.iso_week_year },
        .{ "$isoDayOfWeek", OpKind.iso_day_of_week },
        .{ "$dateToParts", OpKind.date_to_parts },
        .{ "$dateFromParts", OpKind.date_from_parts },
        .{ "$dateToString", OpKind.date_to_string },
        .{ "$dateFromString", OpKind.date_from_string },
        .{ "$dateAdd", OpKind.date_add },
        .{ "$dateSubtract", OpKind.date_subtract },
        .{ "$dateDiff", OpKind.date_diff },
        .{ "$dateTrunc", OpKind.date_trunc },
    };
    inline for (table) |e| {
        if (std.mem.eql(u8, name, e[0])) return e[1];
    }
    return null;
}

/// Operands an operator takes, or null when it is variadic. mongod checks this
/// at parse time and answers 16020, which is why this is a compile-time table
/// rather than a runtime length test.
///
/// **The six comparisons were missing from it and the evaluator reads
/// `args[1]` for all of them**, so `{$eq: "x"}` -- a string where an array of
/// two belongs -- compiled to one argument and then indexed past the end. In
/// ReleaseFast that is not a panic, it is the process: an ordinary `aggregate`
/// from any client killed the server. Found by probing 154 operator names and
/// watching the connection die at `$eq`.
///
/// The rule for reading this table: **an entry is owed by every operator whose
/// evaluation indexes `args` at a fixed position.** `.cond` takes 3 and reads
/// three, `.literal` and `.not` take 1 and read one, `.subtract`/`.divide`/
/// `.mod`/`.cmp` and now the six comparisons take 2 and read two. `.all_of`,
/// `.any_of` and the arithmetic pair iterate instead, which is what makes them
/// legitimately variadic.
fn op_arity(kind: OpKind) ?usize {
    return switch (kind) {
        .literal, .not => 1,
        .subtract, .divide, .mod, .cmp => 2,
        .eq, .ne, .lt, .lte, .gt, .gte => 2,
        .to_upper, .to_lower, .str_len_cp, .str_len_bytes => 1,
        .split, .strcasecmp => 2,
        .substr_cp, .substr_bytes => 3,
        .cond => 3,
        .size, .is_array, .first_elem, .last_elem, .reverse_array => 1,
        .object_to_array, .array_to_object, .all_elements_true, .any_element_true => 1,
        .array_elem_at, .in_array, .set_difference, .set_is_subset => 2,
        .abs, .ceil, .floor, .sqrt, .exp, .ln, .log10, .is_number => 1,
        .sin, .cos, .tan, .asin, .acos, .atan, .sinh, .cosh, .tanh => 1,
        .asinh, .acosh, .atanh, .degrees_to_radians, .radians_to_degrees => 1,
        .pow, .log, .atan2 => 2,
        .type_of, .to_string, .to_int, .to_long, .to_double => 1,
        .to_bool, .to_date, .to_object_id, .to_decimal => 1,
        else => null,
    };
}

/// Operators taking a *span* of operands rather than one count. mongod gives
/// these their own code, 28667, and a sentence that names both ends -- so this
/// is a second table and not a pair of bounds folded into the first, which
/// would have to answer 16020 and be wrong about it.
fn op_arity_span(kind: OpKind) ?struct { min: usize, max: usize } {
    return switch (kind) {
        .slice_array, .range => .{ .min = 2, .max = 3 },
        // `{$round: 2.5}` and `{$round: [2.5, 1]}` are both legal; the bare
        // form arrives as a one-element `args` from `compile_operator`.
        .round, .trunc => .{ .min = 1, .max = 2 },
        .index_of_array => .{ .min = 2, .max = 4 },
        else => null,
    };
}

/// Compilation allocates and reports; it reads no documents, so nothing else
/// can go wrong. Written out rather than inferred because `compile_expr` and
/// `compile_operator` call each other, and Zig cannot infer a cycle.
const CompileError = std.mem.Allocator.Error;

/// Compile `v` into an expression, or answer the client and return null.
///
/// `what` names the position, because a refusal that does not say what it
/// refused is only half an improvement on a silent zero.
/// `scope` is the variables an enclosing operator has bound -- `$filter`'s
/// `as`, `$reduce`'s `$$value`. mongod refuses an unbound `$$name` at *parse*
/// time, which is why this is a compile-time list rather than a lookup that
/// fails while evaluating: a pipeline naming a variable nobody bound is an
/// error over an empty collection too.
fn compile_expr(reply: *wire.Reply, arena: std.mem.Allocator, v: bson.Value, what: []const u8, scope: []const []const u8) CompileError!?Expr {
    switch (v) {
        .string => |str| {
            // "$x" is a path; "x" is the string itself. The one place that
            // distinction is made, where it used to be open-coded per use.
            //
            // `$$NAME` is a *variable*, and the only one this server binds is
            // `$$ROOT` -- the document itself, which is what `$expr` and a
            // `$lookup`'s `let` reach for. `$$ROOT` alone is the whole document
            // and `$$ROOT.a.b` is a path into it, which for a top-level document
            // is the same thing as `$a.b`; the compiler rewrites it to that
            // rather than teaching the evaluator a second addressing mode.
            // Anything else `$$`-prefixed is refused rather than read as a
            // field named `$NAME`, which is what it used to become.
            if (str.len > 1 and str[0] == '$' and str[1] == '$') {
                const name = str[2..];
                if (std.mem.eql(u8, name, "ROOT")) return Expr{ .path = "" };
                if (std.mem.startsWith(u8, name, "ROOT.")) return Expr{ .path = name["ROOT.".len..] };
                // `$$o.v` names the variable `o` and a path within it. mongod
                // reports the *head* in the refusal below, not the whole
                // string -- measured, `$$q.a` says "undefined variable: q".
                const head = name[0 .. std.mem.indexOfScalar(u8, name, '.') orelse name.len];
                for (scope) |bound| {
                    if (!std.mem.eql(u8, bound, head)) continue;
                    return Expr{ .variable = .{
                        .name = head,
                        .path = if (head.len == name.len) "" else name[head.len + 1 ..],
                    } };
                }
                try reply.put_error(
                    @intFromEnum(ErrorCode.location_17276),
                    "Location17276",
                    try std.fmt.allocPrint(
                        reply.arena_alloc(),
                        "Use of undefined variable: {s}",
                        .{name[0 .. std.mem.indexOfScalar(u8, name, '.') orelse name.len]},
                    ),
                );
                return null;
            }
            if (str.len > 0 and str[0] == '$') return Expr{ .path = str[1..] };
            return Expr{ .constant = v };
        },
        .array => |items| {
            const out = try arena.alloc(Expr, items.len);
            for (items, 0..) |item, i| {
                out[i] = (try compile_expr(reply, arena, item, what, scope)) orelse return null;
            }
            return Expr{ .array = out };
        },
        .doc => |d| {
            const leads_with_op = d.len > 0 and d[0].key.len > 0 and d[0].key[0] == '$';
            if (!leads_with_op) {
                // A compound expression: every value is itself an expression.
                const out = try arena.alloc(Expr.Field, d.len);
                for (d, 0..) |p, i| {
                    const sub = (try compile_expr(reply, arena, p.value, what, scope)) orelse return null;
                    out[i] = .{ .key = p.key, .value = sub };
                }
                return Expr{ .fields = out };
            }
            if (d.len != 1) {
                // 15983, and deliberately not `$group`'s 40238: mongod uses a
                // different code for an expression than for an accumulator, and
                // a client that switches on the code would notice.
                const detail = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "an expression specification must contain exactly one field, the name of the expression",
                    .{},
                );
                try reply.put_error(@intFromEnum(ErrorCode.location_two_expression_operators), "Location15983", detail);
                return null;
            }
            const kind = op_kind(d[0].key) orelse {
                const detail = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "Unrecognized expression '{s}'",
                    .{d[0].key},
                );
                try reply.put_error(@intFromEnum(ErrorCode.invalid_pipeline_operator), "InvalidPipelineOperator", detail);
                return null;
            };
            return compile_operator(reply, arena, kind, d[0].key, d[0].value, what, scope);
        },
        else => return Expr{ .constant = v },
    }
}

fn compile_operator(
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    kind: OpKind,
    name: []const u8,
    spec: bson.Value,
    what: []const u8,
    scope: []const []const u8,
) CompileError!?Expr {
    // `$literal` is the one operator whose argument is *not* an expression --
    // that is the whole of what it does.
    if (kind == .literal) {
        const one = try arena.alloc(Expr, 1);
        one[0] = .{ .constant = spec };
        return Expr{ .op = .{ .kind = kind, .args = one } };
    }
    if (kind == .switch_) return compile_switch(reply, arena, spec, what, scope);
    // `$cond` has a document form as well as its three-element array.
    if (kind == .cond and spec == .doc and spec.doc.len > 0 and spec.doc[0].key[0] != '$') {
        const args = try arena.alloc(Expr, 3);
        const names = [_][]const u8{ "if", "then", "else" };
        for (names, 0..) |field, i| {
            const sub = bson.get_pair(spec.doc, field) orelse {
                const detail = try std.fmt.allocPrint(reply.arena_alloc(), "Missing '{s}' parameter to $cond", .{field});
                try reply.put_error(@intFromEnum(ErrorCode.location_wrong_operand_count), "Location16020", detail);
                return null;
            };
            args[i] = (try compile_expr(reply, arena, sub, what, scope)) orelse return null;
        }
        return Expr{ .op = .{ .kind = kind, .args = args } };
    }
    if (kind == .convert) return compile_convert(reply, arena, spec, what, scope);
    if (date_operator(kind)) return compile_date(reply, arena, kind, spec, what, scope);
    if (kind == .filter or kind == .map or kind == .reduce) return compile_binder(reply, arena, kind, name, spec, what, scope);
    // `$trim`'s family and `$replace*` take a *document* of named fields, like
    // `$cond` above. The names are flattened into `args` in a fixed order so the
    // evaluator reads positions and not a second shape.
    if (op_takes_document(kind)) {
        const d = doc_arg(spec) orelse {
            const detail = try std.fmt.allocPrint(reply.arena_alloc(), "{s} only supports an object as an argument, found {s}", .{ name, spec.type_name() });
            try reply.put_error(@intFromEnum(ErrorCode.location_wrong_operand_count), "Location16020", detail);
            return null;
        };
        const fields: []const []const u8 = switch (kind) {
            .trim, .ltrim, .rtrim => &.{ "input", "chars" },
            else => &.{ "input", "find", "replacement" },
        };
        const out = try arena.alloc(Expr, fields.len);
        var n: usize = 0;
        for (fields, 0..) |field, i| {
            const sub = bson.get_pair(d, field) orelse {
                // `chars` is the one optional field; every other name is
                // required, and each has its own code -- measured.
                if (i == 1 and kind != .replace_one and kind != .replace_all) break;
                const code: i32 = if (std.mem.eql(u8, field, "input"))
                    (if (kind == .replace_one or kind == .replace_all) 51746 else 50695)
                else
                    51747;
                const detail = try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "{s} requires {s}'{s}'{s}",
                    .{
                        name,
                        if (kind == .replace_one or kind == .replace_all) "" else "an ",
                        field,
                        if (kind == .replace_one or kind == .replace_all) " to be specified" else " field",
                    },
                );
                try reply.put_error(code, try std.fmt.allocPrint(reply.arena_alloc(), "Location{d}", .{code}), detail);
                return null;
            };
            out[i] = (try compile_expr(reply, arena, sub, what, scope)) orelse return null;
            n = i + 1;
        }
        return Expr{ .op = .{ .kind = kind, .args = out[0..n] } };
    }
    // Everything else takes its operands as an array, or as a bare value when
    // there is one of them -- `{$not: "$f"}` is as legal as `{$not: ["$f"]}`.
    var args: []const Expr = undefined;
    if (spec == .array) {
        const out = try arena.alloc(Expr, spec.array.len);
        for (spec.array, 0..) |item, i| {
            out[i] = (try compile_expr(reply, arena, item, what, scope)) orelse return null;
        }
        args = out;
    } else {
        const one = try arena.alloc(Expr, 1);
        one[0] = (try compile_expr(reply, arena, spec, what, scope)) orelse return null;
        args = one;
    }
    // `$ifNull` is variadic with a floor rather than a fixed count, and it has
    // its own code and sentence -- measured, because the obvious guess is that
    // it shares 16020 with the fixed-arity operators and it does not. The floor
    // is also what stops `o.args[o.args.len - 1]` underflowing on an empty
    // operand list, which is the same crash `$eq` had by a different route.
    // `$setEquals` has a floor rather than a count, like `$ifNull`, and its own
    // code again -- 17045, measured, where `$setIsSubset` next to it answers
    // 16020 for the same shape of mistake.
    if (kind == .set_equals and args.len < 2) {
        const detail = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "$setEquals needs at least two arguments had: {d}",
            .{args.len},
        );
        try reply.put_error(17045, "Location17045", detail);
        return null;
    }
    if (kind == .if_null and args.len < 2) {
        const detail = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "$ifNull needs at least two arguments, had: {d}",
            .{args.len},
        );
        try reply.put_error(@intFromEnum(ErrorCode.location_1257300), "Location1257300", detail);
        return null;
    }
    if (op_arity_span(kind)) |span| {
        if (args.len < span.min or args.len > span.max) {
            const detail = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "Expression {s} takes at least {d} arguments, and at most {d}, but {d} were passed in.",
                .{ name, span.min, span.max, args.len },
            );
            try reply.put_error(28667, "Location28667", detail);
            return null;
        }
    }
    if (op_arity(kind)) |want| {
        if (args.len != want) {
            const detail = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "Expression {s} takes exactly {d} arguments. {d} were passed in.",
                .{ name, want, args.len },
            );
            try reply.put_error(@intFromEnum(ErrorCode.location_wrong_operand_count), "Location16020", detail);
            return null;
        }
    }
    return Expr{ .op = .{ .kind = kind, .args = args } };
}

/// `{$convert: {input, to, onError?, onNull?}}`. The four flatten into `args` in
/// that order, with the two optional ones recorded by flag so that giving them
/// null is distinguishable from not giving them.
fn compile_convert(
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    spec: bson.Value,
    what: []const u8,
    scope: []const []const u8,
) CompileError!?Expr {
    const d = doc_arg(spec) orelse {
        try reply.put_error(9, "FailedToParse", try std.fmt.allocPrint(
            reply.arena_alloc(),
            "$convert expects an object of named arguments but found: {s}",
            .{spec.type_name()},
        ));
        return null;
    };
    const known = [_][]const u8{ "input", "to", "onError", "onNull" };
    for (d) |p| {
        for (known) |k| {
            if (std.mem.eql(u8, p.key, k)) break;
        } else {
            try reply.put_error(9, "FailedToParse", try std.fmt.allocPrint(
                reply.arena_alloc(),
                "$convert found an unknown argument: {s}",
                .{p.key},
            ));
            return null;
        }
    }
    const args = try arena.alloc(Expr, 4);
    var n: usize = 0;
    for (known[0..2]) |k| {
        const v = bson.get_pair(d, k) orelse {
            try reply.put_error(9, "FailedToParse", try std.fmt.allocPrint(
                reply.arena_alloc(),
                "Missing '{s}' parameter to $convert",
                .{k},
            ));
            return null;
        };
        args[n] = (try compile_expr(reply, arena, v, what, scope)) orelse return null;
        n += 1;
    }
    var has_on_error = false;
    var has_on_null = false;
    if (bson.get_pair(d, "onError")) |v| {
        args[n] = (try compile_expr(reply, arena, v, what, scope)) orelse return null;
        n += 1;
        has_on_error = true;
    }
    if (bson.get_pair(d, "onNull")) |v| {
        args[n] = (try compile_expr(reply, arena, v, what, scope)) orelse return null;
        n += 1;
        has_on_null = true;
    }
    return Expr{ .op = .{
        .kind = .convert,
        .args = args[0..n],
        .has_on_error = has_on_error,
        .has_on_null = has_on_null,
    } };
}

/// Every date operator's named arguments, compiled from the field list its kind
/// declares. An unknown field is refused with the operator's own code -- three
/// different ones across the family, measured.
fn compile_date(
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    kind: OpKind,
    spec: bson.Value,
    what: []const u8,
    scope: []const []const u8,
) CompileError!?Expr {
    const name = date_op_name(kind);
    const out = try arena.create(DateArgs);
    out.* = .{};

    // An extractor takes a bare date as well as a document, and the bare form is
    // anything that is not a document of named fields -- including an expression
    // that yields a date, so `{$year: {$toDate: "$s"}}` is the bare form too.
    if (date_extractor(kind)) {
        const d: ?[]const bson.Pair = blk: {
            const doc = doc_arg(spec) orelse break :blk null;
            if (doc.len == 0) break :blk doc;
            if (doc[0].key.len > 0 and doc[0].key[0] == '$') break :blk null;
            break :blk doc;
        };
        if (d == null) {
            out.date = (try compile_expr(reply, arena, spec, what, scope)) orelse return null;
            return Expr{ .op = .{ .kind = kind, .args = &.{}, .date = out } };
        }
    }

    const fields: []const []const u8 = switch (kind) {
        .date_to_parts => &.{ "date", "timezone", "iso8601" },
        .date_from_parts => &.{
            "year",         "month", "day",    "isoWeekYear", "isoWeek",
            "isoDayOfWeek", "hour",  "minute", "second",      "millisecond",
            "timezone",
        },
        .date_to_string => &.{ "date", "format", "timezone", "onNull" },
        .date_from_string => &.{ "dateString", "format", "timezone", "onError", "onNull" },
        .date_add, .date_subtract => &.{ "startDate", "unit", "amount", "timezone" },
        .date_diff => &.{ "startDate", "endDate", "unit", "timezone", "startOfWeek" },
        .date_trunc => &.{ "date", "unit", "binSize", "timezone", "startOfWeek" },
        // The extractors, having reached here, are in their document form.
        else => &.{ "date", "timezone" },
    };
    const d = doc_arg(spec) orelse {
        // Only the extractors accept a non-document, and they were handled
        // above, so anything here is a shape error.
        try bad_value(reply, try std.fmt.allocPrint(reply.arena_alloc(), "{s} requires an object", .{name}));
        return null;
    };
    for (d) |p| {
        for (fields) |f| {
            if (std.mem.eql(u8, p.key, f)) break;
        } else {
            const code: i32 = if (date_extractor(kind)) 40535 else 40518;
            var rendered: std.ArrayListUnmanaged(u8) = .empty;
            bson.render_element(name, spec, reply.arena_alloc(), &rendered) catch {};
            const detail = if (date_extractor(kind))
                try std.fmt.allocPrint(reply.arena_alloc(), "unrecognized option to {s}: \"{s}\"", .{ name, p.key })
            else
                try std.fmt.allocPrint(reply.arena_alloc(), "Unrecognized argument to {s}: {s}", .{ name, p.key });
            try reply.put_error(code, try std.fmt.allocPrint(reply.arena_alloc(), "Location{d}", .{code}), detail);
            return null;
        }
        const compiled = (try compile_expr(reply, arena, p.value, what, scope)) orelse return null;
        // The one place the field list becomes a struct field. A chain rather
        // than a table because the names differ from the field names in three
        // places -- `startDate` is `date`, `dateString` is its own slot.
        if (std.mem.eql(u8, p.key, "date") or std.mem.eql(u8, p.key, "startDate")) {
            out.date = compiled;
        } else if (std.mem.eql(u8, p.key, "endDate")) {
            out.end_date = compiled;
        } else if (std.mem.eql(u8, p.key, "dateString")) {
            out.date_string = compiled;
        } else if (std.mem.eql(u8, p.key, "unit")) {
            out.unit = compiled;
        } else if (std.mem.eql(u8, p.key, "amount")) {
            out.amount = compiled;
        } else if (std.mem.eql(u8, p.key, "timezone")) {
            out.timezone = compiled;
        } else if (std.mem.eql(u8, p.key, "format")) {
            out.format = compiled;
        } else if (std.mem.eql(u8, p.key, "onError")) {
            out.on_error = compiled;
        } else if (std.mem.eql(u8, p.key, "onNull")) {
            out.on_null = compiled;
        } else if (std.mem.eql(u8, p.key, "iso8601")) {
            out.iso8601 = compiled;
        } else if (std.mem.eql(u8, p.key, "binSize")) {
            out.bin_size = compiled;
        } else if (std.mem.eql(u8, p.key, "startOfWeek")) {
            out.start_of_week = compiled;
        } else if (std.mem.eql(u8, p.key, "year")) {
            out.year = compiled;
        } else if (std.mem.eql(u8, p.key, "month")) {
            out.month = compiled;
        } else if (std.mem.eql(u8, p.key, "day")) {
            out.day = compiled;
        } else if (std.mem.eql(u8, p.key, "isoWeekYear")) {
            out.iso_week_year = compiled;
        } else if (std.mem.eql(u8, p.key, "isoWeek")) {
            out.iso_week = compiled;
        } else if (std.mem.eql(u8, p.key, "isoDayOfWeek")) {
            out.iso_day_of_week = compiled;
        } else if (std.mem.eql(u8, p.key, "hour")) {
            out.hour = compiled;
        } else if (std.mem.eql(u8, p.key, "minute")) {
            out.minute = compiled;
        } else if (std.mem.eql(u8, p.key, "second")) {
            out.second = compiled;
        } else if (std.mem.eql(u8, p.key, "millisecond")) {
            out.millisecond = compiled;
        }
    }

    // The required fields, each with its own code and sentence. `$dateAdd`'s
    // names all three in one message where `$dateToString` names the one that is
    // missing, which is measured rather than tidied into a single shape.
    switch (kind) {
        .date_add, .date_subtract => {
            if (out.date == null or out.unit == null or out.amount == null) {
                const code: i32 = if (kind == .date_add) 5166402 else 5166402;
                try reply.put_error(code, try std.fmt.allocPrint(reply.arena_alloc(), "Location{d}", .{code}), try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "{s} requires startDate, unit, and amount to be present",
                    .{name},
                ));
                return null;
            }
        },
        .date_diff => {
            if (out.date == null or out.end_date == null or out.unit == null) {
                try reply.put_error(5166301, "Location5166301", try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "$dateDiff requires startDate, endDate and unit to be present",
                    .{},
                ));
                return null;
            }
        },
        .date_trunc => {
            if (out.date == null or out.unit == null) {
                try reply.put_error(5439007, "Location5439007", try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "$dateTrunc requires 'date' and 'unit' to be present",
                    .{},
                ));
                return null;
            }
        },
        .date_from_string => {
            if (out.date_string == null) {
                try reply.put_error(40542, "Location40542", try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "Missing 'dateString' parameter to $dateFromString",
                    .{},
                ));
                return null;
            }
        },
        .date_to_string => {
            if (out.date == null) {
                try reply.put_error(18628, "Location18628", try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "Missing 'date' parameter to $dateToString",
                    .{},
                ));
                return null;
            }
        },
        .date_from_parts => {
            if (out.year == null and out.iso_week_year == null) {
                try reply.put_error(40516, "Location40516", try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "$dateFromParts requires either 'year' or 'isoWeekYear' to be present",
                    .{},
                ));
                return null;
            }
            if (out.year != null and out.iso_week_year != null) {
                try reply.put_error(40489, "Location40489", try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "$dateFromParts does not allow mixing natural dates with ISO dates",
                    .{},
                ));
                return null;
            }
        },
        else => {
            if (out.date == null) {
                // The refusal quotes the whole specification back, which is why
                // it renders rather than naming the field alone.
                // Spaced braces: mongod writes `$year: { timezone: "+02:00" }`,
                // which is the second of the two document spellings this
                // codebase already had measured -- and the one a refusal uses.
                var rendered: std.ArrayListUnmanaged(u8) = .empty;
                if (spec == .doc) {
                    bson.render_doc_spaced(spec.doc, reply.arena_alloc(), &rendered) catch {};
                } else {
                    bson.render_value(spec, reply.arena_alloc(), &rendered) catch {};
                }
                try reply.put_error(40539, "Location40539", try std.fmt.allocPrint(
                    reply.arena_alloc(),
                    "missing 'date' argument to {s}, provided: {s}: {s}",
                    .{ name, name, rendered.items },
                ));
                return null;
            }
        },
    }
    return Expr{ .op = .{ .kind = kind, .args = &.{}, .date = out } };
}

/// `$filter`, `$map` and `$reduce`: the operators that *bind* a variable for
/// the length of their body. Each takes a document, and each flattens into
/// `args` in a fixed order so the evaluator reads positions:
///
///   `$filter` -> input, cond, limit?   binding `as` (default `this`)
///   `$map`    -> input, in             binding `as` (default `this`)
///   `$reduce` -> input, initialValue, in   binding `this` and `value`
///
/// The scope is extended only for the *body*. `$reduce`'s `initialValue` is
/// compiled outside it, because measured, `{$reduce: {initialValue: "$$this"}}`
/// is 17276 -- the accumulator does not exist until the fold starts.
fn compile_binder(
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    kind: OpKind,
    name: []const u8,
    spec: bson.Value,
    what: []const u8,
    scope: []const []const u8,
) CompileError!?Expr {
    const d = doc_arg(spec) orelse {
        const code: i32 = switch (kind) {
            .filter => 28646,
            .map => 16878,
            else => 40075,
        };
        const detail = if (kind == .reduce)
            try std.fmt.allocPrint(reply.arena_alloc(), "$reduce requires an object as an argument, found: {s}", .{spec.type_name()})
        else
            try std.fmt.allocPrint(reply.arena_alloc(), "{s} only supports an object as its argument", .{name});
        try reply.put_error(code, try std.fmt.allocPrint(reply.arena_alloc(), "Location{d}", .{code}), detail);
        return null;
    };
    // An unknown field is refused rather than ignored: measured, mongod answers
    // 28647 for `{$filter: {input: ..., cond: ..., zz: 1}}`, and a silently
    // dropped `limit` would be a wrong answer of exactly the kind A6 forbids.
    const known: []const []const u8 = switch (kind) {
        .filter => &.{ "input", "cond", "as", "limit" },
        .map => &.{ "input", "in", "as" },
        else => &.{ "input", "in", "initialValue", "as" },
    };
    for (d) |p| {
        for (known) |k| {
            if (std.mem.eql(u8, p.key, k)) break;
        } else {
            const code: i32 = switch (kind) {
                .filter => 28647,
                .map => 16879,
                else => 40076,
            };
            const detail = if (kind == .reduce)
                try std.fmt.allocPrint(reply.arena_alloc(), "$reduce found an unknown argument: {s}", .{p.key})
            else
                try std.fmt.allocPrint(reply.arena_alloc(), "Unrecognized parameter to {s}: {s}", .{ name, p.key });
            try reply.put_error(code, try std.fmt.allocPrint(reply.arena_alloc(), "Location{d}", .{code}), detail);
            return null;
        }
    }
    const input_v = bson.get_pair(d, "input") orelse {
        const code: i32 = switch (kind) {
            .filter => 28648,
            .map => 16880,
            else => 40077,
        };
        const detail = try std.fmt.allocPrint(reply.arena_alloc(), "Missing 'input' parameter to {s}", .{name});
        try reply.put_error(code, try std.fmt.allocPrint(reply.arena_alloc(), "Location{d}", .{code}), detail);
        return null;
    };
    // `$reduce` binds two fixed names; the other two bind one, whose name the
    // caller may choose. `as` is validated the way mongod does -- measured, a
    // name starting with a digit is code 9, which is `FailedToParse` and not a
    // Location code at all.
    var bound: [2][]const u8 = .{ "this", "value" };
    const bound_n: usize = if (kind == .reduce) 2 else 1;
    {
        // `$reduce` takes `as` too, and it *binds* -- undocumented, and found
        // only because the shape was in the comparison: `{$reduce: {in: "$$x",
        // as: "x"}}` answers where we refused. It renames `$$this`; `$$value`
        // keeps its name whatever `as` says.
        if (bson.get_pair(d, "as")) |as_v| {
            switch (as_v) {
                .string => |as| {
                    if (as.len == 0 or !(std.ascii.isLower(as[0]) or as[0] == '_')) {
                        const detail = try std.fmt.allocPrint(
                            reply.arena_alloc(),
                            "'{s}' starts with an invalid character for a user variable name",
                            .{as},
                        );
                        try reply.put_error(9, "FailedToParse", detail);
                        return null;
                    }
                    bound[0] = as;
                },
                // A null `as` is the default name, matching a null `limit`.
                .null => {},
                else => {
                    // Measured: a non-string `as` is not a type error, it is an
                    // *empty* variable name -- mongod coerces first and
                    // complains second, with code 9 either way.
                    try reply.put_error(9, "FailedToParse", try std.fmt.allocPrint(reply.arena_alloc(), "empty variable names are not allowed", .{}));
                    return null;
                },
            }
        }
    }
    const inner = try arena.alloc([]const u8, scope.len + bound_n);
    @memcpy(inner[0..scope.len], scope);
    @memcpy(inner[scope.len..], bound[0..bound_n]);

    const args = try arena.alloc(Expr, 3);
    var n: usize = 1;
    args[0] = (try compile_expr(reply, arena, input_v, what, scope)) orelse return null;
    if (kind == .reduce) {
        const init_v = bson.get_pair(d, "initialValue") orelse {
            try reply.put_error(40078, "Location40078", try std.fmt.allocPrint(reply.arena_alloc(), "$reduce requires 'initialValue' to be specified", .{}));
            return null;
        };
        args[1] = (try compile_expr(reply, arena, init_v, what, scope)) orelse return null;
        n = 2;
    }
    const body_key: []const u8 = if (kind == .filter) "cond" else "in";
    const body_v = bson.get_pair(d, body_key) orelse {
        const code: i32 = switch (kind) {
            .filter => 28650,
            .map => 16882,
            else => 40079,
        };
        const detail = try std.fmt.allocPrint(reply.arena_alloc(), "Missing '{s}' parameter to {s}", .{ body_key, name });
        try reply.put_error(code, try std.fmt.allocPrint(reply.arena_alloc(), "Location{d}", .{code}), detail);
        return null;
    };
    args[n] = (try compile_expr(reply, arena, body_v, what, inner)) orelse return null;
    n += 1;
    if (kind == .filter) {
        // A null `limit` is *no* limit, not a limit of null -- measured; and a
        // limit of zero is 327392 rather than an empty array, which is the
        // difference between refusing a nonsense request and answering it.
        if (bson.get_pair(d, "limit")) |lim| {
            if (lim != .null) {
                args[n] = (try compile_expr(reply, arena, lim, what, scope)) orelse return null;
                n += 1;
            }
        }
    }
    return Expr{ .op = .{ .kind = kind, .args = args[0..n], .binds = try arena.dupe([]const u8, bound[0..bound_n]) } };
}

/// `{$switch: {branches: [{case, then}, ...], default: <expr>}}`. The branches
/// flatten into `args` as case, then, case, then; the default stays apart, so
/// that having none is distinguishable from having one that is null.
fn compile_switch(reply: *wire.Reply, arena: std.mem.Allocator, spec: bson.Value, what: []const u8, scope: []const []const u8) CompileError!?Expr {
    // **Ten refusals, all measured, and eight of them were wrong here.** This
    // operator answered a generic BadValue for seven shapes mongod gives seven
    // distinct Location codes to, and *silently accepted* two more -- an unknown
    // argument at the top level and an unknown key inside a branch, both of which
    // A6 forbids being ignored. Found by desugaring `$bucket` into a `$switch`,
    // which is what mongod does: its `$bucket` refusals leak the switch through.
    const switch_error = struct {
        fn f(r: *wire.Reply, code: i32, comptime fmt: []const u8, args: anytype) !void {
            try r.put_error(
                code,
                try std.fmt.allocPrint(r.arena_alloc(), "Location{d}", .{code}),
                try std.fmt.allocPrint(r.arena_alloc(), fmt, args),
            );
        }
    }.f;
    const d = doc_arg(spec) orelse {
        try switch_error(reply, 40060, "$switch requires an object as an argument, found: {s}", .{spec.type_name()});
        return null;
    };
    for (d) |p| {
        if (std.mem.eql(u8, p.key, "branches") or std.mem.eql(u8, p.key, "default")) continue;
        try switch_error(reply, 40067, "$switch found an unknown argument: {s}", .{p.key});
        return null;
    }
    const branches = switch (bson.get_pair(d, "branches") orelse bson.Value{ .array = &.{} }) {
        .array => |a| a,
        else => |v| {
            try switch_error(reply, 40061, "$switch expected an array for 'branches', found: {s}", .{v.type_name()});
            return null;
        },
    };
    // An absent `branches` and an empty one are the same refusal, which is why
    // the lookup above defaults to empty rather than branching twice.
    if (branches.len == 0) {
        try switch_error(reply, 40068, "$switch requires at least one branch", .{});
        return null;
    }
    const args = try arena.alloc(Expr, branches.len * 2);
    for (branches, 0..) |b, i| {
        const bd = doc_arg(b) orelse {
            try switch_error(reply, 40062, "$switch expected each branch to be an object, found: {s}", .{b.type_name()});
            return null;
        };
        for (bd) |p| {
            if (std.mem.eql(u8, p.key, "case") or std.mem.eql(u8, p.key, "then")) continue;
            try switch_error(reply, 40063, "$switch found an unknown argument to a branch: {s}", .{p.key});
            return null;
        }
        const case_v = bson.get_pair(bd, "case") orelse {
            try switch_error(reply, 40064, "$switch requires each branch have a 'case' expression", .{});
            return null;
        };
        // The trailing full stop is on this one and not on 40064. Both measured.
        const then_v = bson.get_pair(bd, "then") orelse {
            try switch_error(reply, 40065, "$switch requires each branch have a 'then' expression.", .{});
            return null;
        };
        args[i * 2] = (try compile_expr(reply, arena, case_v, what, scope)) orelse return null;
        args[i * 2 + 1] = (try compile_expr(reply, arena, then_v, what, scope)) orelse return null;
    }
    var fallback: ?*const Expr = null;
    if (bson.get_pair(d, "default")) |dv| {
        const boxed = try arena.create(Expr);
        boxed.* = (try compile_expr(reply, arena, dv, what, scope)) orelse return null;
        fallback = boxed;
    } else {
        // **A switch every one of whose cases is a *constant* false, with no
        // default, is refused at parse time** -- 40069, and a sentence that is
        // not the runtime one. Measured: `{case: false}` is 40069 before a
        // document is read, while a case that depends on a field is the runtime
        // 40066. mongod is constant-folding, and the two errors are how it shows.
        var all_constant_false = true;
        for (branches, 0..) |_, i| {
            const case_expr = args[i * 2];
            if (case_expr != .constant or expr_truthy(case_expr.constant)) {
                all_constant_false = false;
                break;
            }
        }
        if (all_constant_false) {
            try switch_error(
                reply,
                40069,
                "Cannot execute a switch statement where all the cases evaluate to false without a default",
                .{},
            );
            return null;
        }
    }
    return Expr{ .op = .{ .kind = .switch_, .args = args, .fallback = fallback } };
}

/// A failure only a document can produce, so it cannot be caught at compile
/// time. Both codes measured against mongod.
const EvalError = error{ DivideByZero, SwitchNoDefault, NonNumericArithmetic, ReplaceRootNotDocument, ExprRefused } ||
    std.mem.Allocator.Error || error{ EndOfStream, Overflow, InvalidBson };

/// A `$project` taken apart: the inclusion/exclusion flags flattened to dotted
/// paths, and the computed fields as expressions.
///
/// Flattening is what lets a nested spec work without touching
/// `query.project`, which `find` shares: `{n: {x: 1}}` *is* `{"n.x": 1}`, and a
/// dotted path is something the projection already narrows correctly. The
/// nested form used to read as *falsy*, which flipped the whole projection into
/// its exclusion branch and returned every document minus that field.
const ProjectSpec = struct {
    flags: []const bson.Pair,
    computed: []const Expr.Field,
    /// A projection that only computes -- `{$project: {b: <expr>}}` -- keeps
    /// `_id` and nothing else. `query.project` cannot say that: with no
    /// non-`_id` flag it reads the spec as an *exclusion* and returns the whole
    /// document, so this case is built directly instead.
    id_only: bool = false,
};

fn compile_project(
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    pp: []const bson.Pair,
) !?ProjectSpec {
    var flags: std.ArrayListUnmanaged(bson.Pair) = .empty;
    var computed: std.ArrayListUnmanaged(Expr.Field) = .empty;
    if (try flatten_project(reply, arena, pp, "", &flags, &computed)) return null;
    if (flags.items.len == 0 and computed.items.len == 0) {
        try reply.put_error(
            @intFromEnum(ErrorCode.location_project_empty),
            "Location51272",
            "Invalid $project :: caused by :: projection specification must have at least one field",
        );
        return null;
    }
    return ProjectSpec{
        .flags = flags.items,
        .computed = computed.items,
        .id_only = flags.items.len == 0,
    };
}

/// Walk a projection spec into flags and computed fields. Returns true when it
/// has already answered the client.
fn flatten_project(
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    pp: []const bson.Pair,
    prefix: []const u8,
    flags: *std.ArrayListUnmanaged(bson.Pair),
    computed: *std.ArrayListUnmanaged(Expr.Field),
) CompileError!bool {
    for (pp) |p| {
        const key = if (prefix.len == 0)
            p.key
        else
            try std.fmt.allocPrint(arena, "{s}.{s}", .{ prefix, p.key });
        switch (p.value) {
            .bool, .int32, .int64, .double => try flags.append(arena, .{ .key = key, .value = p.value }),
            .doc => |d| {
                // `{a: {$op: ...}}` computes; `{a: {b: 1}}` narrows.
                if (d.len > 0 and d[0].key.len > 0 and d[0].key[0] == '$') {
                    const e = (try compile_expr(reply, arena, p.value, "a $project value", &.{})) orelse return true;
                    try computed.append(arena, .{ .key = key, .value = e });
                } else if (try flatten_project(reply, arena, d, key, flags, computed)) {
                    return true;
                }
            },
            // A bare path is a rename, which is a computed field like any other.
            else => {
                const e = (try compile_expr(reply, arena, p.value, "a $project value", &.{})) orelse return true;
                try computed.append(arena, .{ .key = key, .value = e });
            },
        }
    }
    return false;
}

/// A compiled document-rewriting stage.
const Rewrite = union(enum) {
    /// `$addFields` and `$set`, which are the same stage under two names.
    add_fields: []const Expr.Field,
    unset: []const []const u8,
    replace_root: Expr,
    unwind: UnwindSpec,
    project: ProjectSpec,
};

fn compile_rewrite(
    ctx: *Context,
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    name: []const u8,
    spec: bson.Value,
) !?Rewrite {
    _ = ctx;
    if (std.mem.eql(u8, name, "$project")) {
        const pp = doc_arg(spec) orelse {
            try bad_value(reply, "$project requires a document");
            return null;
        };
        const parsed = (try compile_project(reply, arena, pp)) orelse return null;
        // Mixed inclusion and exclusion is judged on the *flattened* flags, so
        // a nested spec is treated the same way a dotted one is.
        if (try refuse_mixed_projection(reply, parsed.flags)) return null;
        return Rewrite{ .project = parsed };
    }
    if (std.mem.eql(u8, name, "$unwind")) {
        return Rewrite{ .unwind = (try unwind_spec(reply, spec)) orelse return null };
    }
    if (std.mem.eql(u8, name, "$unset")) {
        return Rewrite{ .unset = (try unset_paths(reply, arena, spec)) orelse return null };
    }
    if (std.mem.eql(u8, name, "$replaceRoot")) {
        const d = doc_arg(spec) orelse {
            try bad_value(reply, "$replaceRoot requires a document");
            return null;
        };
        const new_root = bson.get_pair(d, "newRoot") orelse {
            try bad_value(reply, "$replaceRoot requires newRoot");
            return null;
        };
        return Rewrite{ .replace_root = (try compile_expr(reply, arena, new_root, "$replaceRoot's newRoot", &.{})) orelse return null };
    }
    // `$replaceWith` is `$replaceRoot` with the expression in place of the
    // `{newRoot: ...}` wrapper -- one stage under two spellings, like
    // `$addFields` and `$set`. Reached from `aggregate` as well as from a
    // pipeline-style update, since the compiler is shared.
    if (std.mem.eql(u8, name, "$replaceWith")) {
        return Rewrite{ .replace_root = (try compile_expr(reply, arena, spec, "$replaceWith's expression", &.{})) orelse return null };
    }
    const d = doc_arg(spec) orelse {
        try bad_value(reply, "$addFields requires a document");
        return null;
    };
    const fields = try arena.alloc(Expr.Field, d.len);
    for (d, 0..) |p, i| {
        const sub = (try compile_expr(reply, arena, p.value, "an $addFields value", &.{})) orelse return null;
        fields[i] = .{ .key = p.key, .value = sub };
    }
    return Rewrite{ .add_fields = fields };
}

/// Put one document through a rewrite, appending whatever it produces. A stage
/// may emit no documents (`$unwind` of an empty array) or several.
fn apply_rewrite(
    ec: EvalCtx,
    rewrite: Rewrite,
    doc: *const bson.Document,
    out: *std.ArrayListUnmanaged(*const bson.Document),
    gpa: std.mem.Allocator,
) EvalError!void {
    switch (rewrite) {
        .add_fields => |fields| {
            var pairs: []const bson.Pair = doc.pairs;
            for (fields) |f| {
                // A value that resolves to nothing leaves the field out
                // entirely, rather than setting it to null.
                const v = (try eval_expr(ec, f.value)) orelse continue;
                pairs = try set_path(ec.arena, pairs, f.key, v);
            }
            try out.append(gpa, try tree_of(ec.arena, pairs));
        },
        .unset => |paths| {
            var pairs: []const bson.Pair = doc.pairs;
            for (paths) |path| pairs = try unset_path(ec.arena, pairs, path);
            try out.append(gpa, try tree_of(ec.arena, pairs));
        },
        .replace_root => |e| {
            const v = (try eval_expr(ec, e)) orelse return error.ReplaceRootNotDocument;
            const pairs = switch (v) {
                .doc => |p| p,
                else => return error.ReplaceRootNotDocument,
            };
            try out.append(gpa, try tree_of(ec.arena, pairs));
        },
        .project => |spec| {
            var kept: std.ArrayListUnmanaged(bson.Pair) = .empty;
            if (spec.id_only) {
                if (bson.get_pair(doc.pairs, "_id")) |id| try kept.append(ec.arena, .{ .key = "_id", .value = id });
            } else {
                query.project(ec.arena, doc, &.{ .arena = undefined, .pairs = spec.flags }, &kept) catch
                    return error.OutOfMemory;
            }
            var pairs: []const bson.Pair = kept.items;
            for (spec.computed) |f| {
                // Same rule as `$addFields`: an expression that resolves to
                // nothing leaves the field out rather than setting it null.
                const v = (try eval_expr(ec, f.value)) orelse continue;
                pairs = try set_path(ec.arena, pairs, f.key, v);
            }
            try out.append(gpa, try tree_of(ec.arena, pairs));
        },
        .unwind => |spec| {
            const found = try eval_expr(ec, .{ .path = spec.path });
            const items: []const bson.Value = switch (found orelse bson.Value.null) {
                .array => |a| a,
                // A non-array is kept whole, and a missing or null field is
                // dropped unless the caller asked to keep it.
                .null => if (spec.keep_empty) &.{} else return,
                else => {
                    try out.append(gpa, doc);
                    return;
                },
            };
            if (items.len == 0) {
                if (!spec.keep_empty) return;
                var pairs = try unset_path(ec.arena, doc.pairs, spec.path);
                if (spec.index_field) |f| pairs = try set_path(ec.arena, pairs, f, .null);
                try out.append(gpa, try tree_of(ec.arena, pairs));
                return;
            }
            for (items, 0..) |item, i| {
                var pairs = try set_path(ec.arena, doc.pairs, spec.path, item);
                if (spec.index_field) |f| {
                    pairs = try set_path(ec.arena, pairs, f, .{ .int64 = @intCast(i) });
                }
                try out.append(gpa, try tree_of(ec.arena, pairs));
            }
        },
    }
}

fn tree_of(arena: std.mem.Allocator, pairs: []const bson.Pair) EvalError!*const bson.Document {
    const d = try arena.create(bson.Document);
    d.* = .{ .arena = undefined, .pairs = pairs };
    return d;
}

/// A document with `path` set to `v`, creating the intermediate documents a
/// dotted path names. Siblings are kept and an existing field is replaced where
/// it stands, which is what makes `$addFields` "add or overwrite" rather than
/// "append".
fn set_path(
    arena: std.mem.Allocator,
    pairs: []const bson.Pair,
    path: []const u8,
    v: bson.Value,
) EvalError![]const bson.Pair {
    const dot = std.mem.indexOfScalar(u8, path, '.');
    const head = if (dot) |d| path[0..d] else path;
    const value: bson.Value = if (dot) |d| blk: {
        const existing = switch (bson.get_pair(pairs, head) orelse bson.Value.null) {
            .doc => |sub| sub,
            // A non-document in the way is replaced by one, as mongod does.
            else => &.{},
        };
        break :blk .{ .doc = try set_path(arena, existing, path[d + 1 ..], v) };
    } else v;

    for (pairs, 0..) |p, i| {
        if (!std.mem.eql(u8, p.key, head)) continue;
        const out = try arena.alloc(bson.Pair, pairs.len);
        @memcpy(out, pairs);
        out[i] = .{ .key = head, .value = value };
        return out;
    }
    const out = try arena.alloc(bson.Pair, pairs.len + 1);
    @memcpy(out[0..pairs.len], pairs);
    out[pairs.len] = .{ .key = head, .value = value };
    return out;
}

/// The same document without `path`. A path naming nothing changes nothing.
fn unset_path(
    arena: std.mem.Allocator,
    pairs: []const bson.Pair,
    path: []const u8,
) EvalError![]const bson.Pair {
    const dot = std.mem.indexOfScalar(u8, path, '.');
    const head = if (dot) |d| path[0..d] else path;
    var out: std.ArrayListUnmanaged(bson.Pair) = .empty;
    try out.ensureTotalCapacity(arena, pairs.len);
    for (pairs) |p| {
        if (!std.mem.eql(u8, p.key, head)) {
            out.appendAssumeCapacity(p);
            continue;
        }
        const d = dot orelse continue; // a leaf: drop it
        const sub = switch (p.value) {
            .doc => |x| x,
            else => {
                out.appendAssumeCapacity(p);
                continue;
            },
        };
        out.appendAssumeCapacity(.{
            .key = p.key,
            .value = .{ .doc = try unset_path(arena, sub, path[d + 1 ..]) },
        });
    }
    return out.items;
}

/// The paths a `$unset` names: one string, or an array of them.
fn unset_paths(reply: *wire.Reply, arena: std.mem.Allocator, v: bson.Value) !?[]const []const u8 {
    switch (v) {
        .string => |str| {
            const one = try arena.alloc([]const u8, 1);
            one[0] = str;
            return one;
        },
        .array => |items| {
            const out = try arena.alloc([]const u8, items.len);
            for (items, 0..) |item, i| {
                out[i] = switch (item) {
                    .string => |str| str,
                    else => {
                        try bad_value(reply, "$unset takes field names");
                        return null;
                    },
                };
            }
            return out;
        },
        else => {
            try bad_value(reply, "$unset takes a field name or an array of them");
            return null;
        },
    }
}

/// What a `$unwind` was asked to do. Both spellings land here: the bare
/// `"$path"` string and the document form.
const UnwindSpec = struct {
    path: []const u8,
    keep_empty: bool = false,
    index_field: ?[]const u8 = null,
};

fn unwind_spec(reply: *wire.Reply, v: bson.Value) !?UnwindSpec {
    const raw: bson.Value = switch (v) {
        .doc => |d| bson.get_pair(d, "path") orelse {
            try bad_value(reply, "$unwind requires a path");
            return null;
        },
        else => v,
    };
    const str = switch (raw) {
        .string => |x| x,
        else => {
            try bad_value(reply, "$unwind requires a string path");
            return null;
        },
    };
    if (str.len == 0 or str[0] != '$') {
        const detail = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "path option to $unwind stage should be prefixed with a '$': {s}",
            .{str},
        );
        try reply.put_error(@intFromEnum(ErrorCode.location_unwind_bad_path), "Location28818", detail);
        return null;
    }
    var spec: UnwindSpec = .{ .path = str[1..] };
    if (v == .doc) {
        if (bson.get_pair(v.doc, "preserveNullAndEmptyArrays")) |b| spec.keep_empty = query.truthy(b);
        if (bson.get_pair(v.doc, "includeArrayIndex")) |f| {
            spec.index_field = switch (f) {
                .string => |x| x,
                else => null,
            };
        }
    }
    return spec;
}

/// Turn a failure only a document could produce into the reply mongod gives.
/// Whether an error escaping a handler is an expression refusal rather than a
/// fault. Written out rather than inferred with `@errorSetCast`, which cannot
/// answer the question without succeeding at it.
fn is_eval_error(err: anyerror) bool {
    return switch (err) {
        error.DivideByZero,
        error.SwitchNoDefault,
        error.NonNumericArithmetic,
        error.ReplaceRootNotDocument,
        error.ExprRefused,
        => true,
        else => false,
    };
}

fn report_eval_error(reply: *wire.Reply, err: EvalError) !void {
    return report_eval_error_diag(reply, err, null);
}

/// The form every command uses: the diagnostic is the context's.
fn report_eval(ctx: *Context, reply: *wire.Reply, err: EvalError) !void {
    return report_eval_error_diag(reply, err, &ctx.expr_diag);
}

fn report_eval_error_diag(reply: *wire.Reply, err: EvalError, diag: ?*const ExprDiag) !void {
    if (err == error.ExprRefused) {
        const d = diag orelse return reply.put_error(
            @intFromEnum(ErrorCode.bad_value),
            "BadValue",
            "an expression refused this document",
        );
        const name = try std.fmt.allocPrint(reply.arena_alloc(), "Location{d}", .{d.code});
        return reply.put_error(d.code, name, d.text());
    }
    switch (err) {
        error.DivideByZero => try reply.put_error(
            @intFromEnum(ErrorCode.location_divide_by_zero),
            "Location4848401",
            "can't $divide by zero",
        ),
        error.SwitchNoDefault => try reply.put_error(
            @intFromEnum(ErrorCode.location_switch_no_default),
            "Location40069",
            "$switch could not find a matching branch for an input, and no default was specified.",
        ),
        error.ReplaceRootNotDocument => try reply.put_error(
            @intFromEnum(ErrorCode.location_replace_root_not_document),
            "Location40228",
            "$replaceRoot requires a document as its newRoot",
        ),
        error.NonNumericArithmetic => try reply.put_error(
            @intFromEnum(ErrorCode.location_non_numeric_arithmetic),
            "Location7157723",
            "only numbers are allowed in an $add or $subtract expression",
        ),
        else => return err,
    }
}

/// A value as `$toUpper` and friends read it: absent and null are "", a number
/// is its own text, and a document or an array is a type error. Measured --
/// `{$toUpper: "$num"}` over `42` answers `"42"`, which is not what "requires a
/// string" would suggest, and `{$toUpper: "$doc"}` is 16007.
fn string_coerced(ec: EvalCtx, v: ?bson.Value) EvalError![]const u8 {
    const present = v orelse return "";
    return switch (present) {
        .null => "",
        .string => |str| str,
        .int32 => |n| try std.fmt.allocPrint(ec.arena, "{d}", .{n}),
        .int64 => |n| try std.fmt.allocPrint(ec.arena, "{d}", .{n}),
        .double => |n| try std.fmt.allocPrint(ec.arena, "{d}", .{n}),
        .bool => |b| if (b) "true" else "false",
        else => expr_refuse(ec, 16007, "can't convert from BSON type {s} to String", .{present.type_name()}),
    };
}

/// `$substrCP`/`$substrBytes`'s index arguments, which are judged before the
/// string is touched. Their codes differ by operator and by which argument, and
/// all four were measured.
fn substr_index(ec: EvalCtx, name: []const u8, v: bson.Value, is_start: bool) EvalError!usize {
    const by_cp = std.mem.eql(u8, name, "$substrCP");
    if (!v.is_number()) {
        const code: i32 = if (by_cp) (if (is_start) 34450 else 34452) else 5155700;
        return expr_refuse(ec, code, "{s}: {s} must be a numeric type", .{ name, if (is_start) "starting index" else "length" });
    }
    const n = v.as_f128();
    if (n != @trunc(n)) {
        const code: i32 = if (by_cp) (if (is_start) 34451 else 34453) else 5155701;
        return expr_refuse(ec, code, "{s}: {s} cannot be represented as a 32-bit integral value", .{ name, if (is_start) "starting index" else "length" });
    }
    if (n < 0) {
        if (by_cp) {
            const code: i32 = if (is_start) 34455 else 34454;
            return expr_refuse(ec, code, "{s}: {s} must be a nonnegative integer.", .{ name, if (is_start) "starting index" else "length" });
        }
        // `$substrBytes` allows a negative *length*, which means "to the end",
        // and refuses a negative start with a sentence that quotes the number.
        if (is_start) {
            return expr_refuse(ec, 50752, "{s}:  starting index must be non-negative (got: {d})", .{ name, @as(i64, @intFromFloat(n)) });
        }
        return std.math.maxInt(u32);
    }
    return @intFromFloat(n);
}

/// How many code points a UTF-8 string holds. A continuation byte is one that
/// is not the start of a character, which is the whole of the difference
/// between `$strLenCP` and `$strLenBytes`.
fn codepoint_len(text: []const u8) usize {
    var n: usize = 0;
    for (text) |b| {
        if (b & 0xC0 != 0x80) n += 1;
    }
    return n;
}

fn utf8_continuation(text: []const u8, at: usize) bool {
    if (at >= text.len) return false;
    return text[at] & 0xC0 == 0x80;
}

/// The byte offset of code point `want`, or the end of the string.
fn byte_of_codepoint(text: []const u8, want: usize) usize {
    var seen: usize = 0;
    for (text, 0..) |b, i| {
        if (b & 0xC0 == 0x80) continue;
        if (seen == want) return i;
        seen += 1;
    }
    return text.len;
}

fn substr_by_codepoint(text: []const u8, start: usize, length: usize) []const u8 {
    const from = byte_of_codepoint(text, start);
    if (from >= text.len) return "";
    if (length == std.math.maxInt(u32)) return text[from..];
    const to = byte_of_codepoint(text[from..], length);
    return text[from..][0..to];
}

/// A refusal an expression operator writes for itself.
///
/// The older errors in `EvalError` each stand for one fixed sentence, which
/// works while every operator has exactly one way to fail. The string family
/// does not: `$strLenCP` names the *type* it was handed, `$substrBytes` names
/// the index, `$trim` names the value and its type. So the sentence is built
/// where the failure happens and carried out by `error.ExprRefused`.
const ExprDiag = struct {
    code: i32 = 0,
    /// The sentence, in a fixed buffer rather than an allocation. The evaluator
    /// runs inside a per-document arena that is freed before the reply is
    /// built, so an allocated message would dangle exactly when it is needed --
    /// and mongod's longest sentence here is under two hundred bytes.
    buf: [256]u8 = undefined,
    len: usize = 0,

    fn text(self: *const ExprDiag) []const u8 {
        return self.buf[0..self.len];
    }
};

/// Refuse with a sentence of this operator's own. The code is mongod's, and its
/// codeName is the number -- every one of these is a `Location`.
fn expr_refuse(ec: EvalCtx, code: i32, comptime fmt: []const u8, args: anytype) EvalError {
    if (ec.diag) |d| {
        d.code = code;
        const written = std.fmt.bufPrint(&d.buf, fmt, args) catch d.buf[0..0];
        d.len = written.len;
    }
    return error.ExprRefused;
}

/// Where an expression reads its document from.
const EvalCtx = struct {
    arena: std.mem.Allocator,
    coll: ?*const Collection,
    src: Stream,
    i: usize,
    /// Null in the paths that predate the string family; those operators only
    /// raise the fixed-sentence errors.
    diag: ?*ExprDiag = null,
    /// True while evaluating a `$group`'s `_id` or an accumulator argument.
    ///
    /// mongod runs those in its **slot-based engine**, which has its own codes
    /// and its own wording for a *type* error while agreeing exactly on every
    /// *domain* error. Measured across `$project`, `$match`'s `$expr` and
    /// `$group`: `{$sqrt: -1}` is 28714 in all three, but `{$abs: "x"}` is 28765
    /// in the first two and 7157700 in the third -- and the trigonometric
    /// functions swap the words, "supports only numeric types" where everything
    /// else says "only supports numeric types".
    ///
    /// This is mongod's implementation showing through, and it is reproduced
    /// rather than smoothed over: a client switching on the code sees both
    /// numbers from a real server, so a server that answered one of them
    /// everywhere would be wrong half the time. `see sbe_type_error`.
    grouped: bool = false,
    /// Variables bound by enclosing operators, innermost last -- so a nested
    /// `$map` shadows the outer `$$this` by being found first when scanned
    /// backwards, which is what mongod does.
    vars: []const Binding = &.{},

    /// A copy of this context with `extra` bound on top. The evaluator passes
    /// contexts by value, so a binding lasts exactly as long as the call that
    /// made it -- which is the scoping rule, enforced by the shape rather than
    /// by remembering to pop.
    fn binding(ec: EvalCtx, extra: []const Binding) !EvalCtx {
        const all = try ec.arena.alloc(Binding, ec.vars.len + extra.len);
        @memcpy(all[0..ec.vars.len], ec.vars);
        @memcpy(all[ec.vars.len..], extra);
        var out = ec;
        out.vars = all;
        return out;
    }
};

/// Evaluate `e` against one document. `null` is *absent*, which several
/// operators distinguish from a present BSON null -- `$ifNull` treats them
/// alike, `$push` does not.
fn eval_expr(ec: EvalCtx, e: Expr) EvalError!?bson.Value {
    switch (e) {
        .path => |path| return stream_path(ec.arena, ec.coll, ec.src, ec.i, path),
        .constant => |v| return v,
        .fields => |fs| {
            const pairs = try ec.arena.alloc(bson.Pair, fs.len);
            var n: usize = 0;
            for (fs) |f| {
                // A field whose expression resolves to nothing is left out,
                // which is how a compound `_id` drops a missing path.
                const v = (try eval_expr(ec, f.value)) orelse continue;
                pairs[n] = .{ .key = f.key, .value = v };
                n += 1;
            }
            return bson.Value{ .doc = pairs[0..n] };
        },
        .array => |items| {
            const out = try ec.arena.alloc(bson.Value, items.len);
            for (items, 0..) |item, i| out[i] = (try eval_expr(ec, item)) orelse .null;
            return bson.Value{ .array = out };
        },
        .op => |o| return eval_operator(ec, o),
        .variable => |v| {
            var i = ec.vars.len;
            while (i > 0) {
                i -= 1;
                if (!std.mem.eql(u8, ec.vars[i].name, v.name)) continue;
                const bound = ec.vars[i].value orelse return null;
                if (v.path.len == 0) return bound;
                return switch (bound) {
                    .doc => |pairs| path_in_pairs(pairs, v.path),
                    else => null,
                };
            }
            // Unreachable on any input: the compiler refuses a name nothing
            // bound, which is why this is absent rather than a refusal.
            return null;
        },
    }
}

/// Compare two evaluated expressions, where `null` is *absent* rather than a
/// BSON null.
///
/// **This used to coerce absent to null, and the comment said so as if it were
/// the rule.** Measured against mongod 8.3.7: `{$eq: ["$missing", null]}` is
/// **false**, `{$eq: ["$missing", "$alsoMissing"]}` is **true**, and
/// `{$cmp: ["$missing", null]}` is **-1** -- missing is its own value, equal
/// only to itself and ranked *below* null. The old rule made the first of those
/// true, which is a wrong answer in `$project` as much as in `$expr`, and no
/// corpus covered it: the aggregate corpus compares fields that exist.
fn compare_absent(a: ?bson.Value, b: ?bson.Value) std.math.Order {
    if (a == null and b == null) return .eq;
    if (a == null) return .lt;
    if (b == null) return .gt;
    return bson.compare(a.?, b.?);
}

/// The name mongod gives a value's type in a refusal, where an *absent* value
/// is its own type. `{$size: "$nope"}` says "of type: missing" and
/// `{$size: "$isNull"}` says "of type: null": one operator, two sentences, and
/// a `?bson.Value` collapsed to null before formatting would print the second
/// for both.
fn operand_type(v: ?bson.Value) []const u8 {
    return if (v) |x| x.type_name() else "missing";
}

/// Whether this operand is the "no answer" case that most of the array family
/// passes straight through: `$slice` of a missing field is null, not an error.
/// Which operators take that path and which raise instead is measured per
/// operator, not derived -- `$size` and `$in` raise on exactly this input.
fn absent_or_null(v: ?bson.Value) bool {
    return v == null or v.? == .null;
}

fn array_operand(v: ?bson.Value) ?[]const bson.Value {
    const x = v orelse return null;
    return switch (x) {
        .array => |a| a,
        else => null,
    };
}

/// An index operand, checked the way `$arrayElemAt` checks one: numeric, and
/// exactly representable in 32 bits. `1.5` is refused rather than truncated.
const IndexError = enum { not_numeric, not_integral };
fn index_operand(v: bson.Value) union(enum) { ok: i64, err: IndexError } {
    switch (v) {
        .int32 => |i| return .{ .ok = i },
        .int64 => |i| return if (i >= std.math.minInt(i32) and i <= std.math.maxInt(i32))
            .{ .ok = i }
        else
            .{ .err = .not_integral },
        .double => |d| {
            if (d != @trunc(d) or d < std.math.minInt(i32) or d > std.math.maxInt(i32)) return .{ .err = .not_integral };
            return .{ .ok = @intFromFloat(d) };
        },
        else => return .{ .err = .not_numeric },
    }
}

/// Sort and deduplicate, which is what every `$set*` operator answers with --
/// measured: `$setUnion` of `[3, "a", null, true]` comes back
/// `[null, 3, "a", true]`, BSON canonical type order and not input order.
fn set_of(arena: std.mem.Allocator, items: []const bson.Value) ![]bson.Value {
    const out = try arena.dupe(bson.Value, items);
    std.mem.sort(bson.Value, out, {}, struct {
        fn lt(_: void, a: bson.Value, b: bson.Value) bool {
            return bson.compare(a, b) == .lt;
        }
    }.lt);
    var n: usize = 0;
    for (out) |v| {
        if (n > 0 and bson.compare(out[n - 1], v) == .eq) continue;
        out[n] = v;
        n += 1;
    }
    return out[0..n];
}

fn set_contains(hay: []const bson.Value, needle: bson.Value) bool {
    for (hay) |v| {
        if (bson.compare(v, needle) == .eq) return true;
    }
    return false;
}

/// The array family. Every code and sentence below was compared against
/// mongod 8.3.7 rather than derived; the family is irregular enough that the
/// only reliable way to write it was to ask.
fn eval_array_op(ec: EvalCtx, o: Operator) EvalError!?bson.Value {
    switch (o.kind) {
        .size => {
            const v = try eval_expr(ec, o.args[0]);
            const a = array_operand(v) orelse return expr_refuse(ec, 17124, "The argument to $size must be an array, but was of type: {s}", .{operand_type(v)});
            return bson.Value{ .int32 = @intCast(a.len) };
        },
        .is_array => {
            const v = try eval_expr(ec, o.args[0]);
            return bson.Value{ .bool = array_operand(v) != null };
        },
        .array_elem_at, .first_elem, .last_elem => {
            const name: []const u8 = switch (o.kind) {
                .first_elem => "$first",
                .last_elem => "$last",
                else => "$arrayElemAt",
            };
            const v = try eval_expr(ec, o.args[0]);
            if (absent_or_null(v)) return bson.Value.null;
            // One code, two sentences: `$arrayElemAt` says "first argument"
            // and `$first` says just "argument", because it has only one.
            const a = array_operand(v) orelse return expr_refuse(ec, 28689, "{s}'s {s}argument must be an array, but is {s}", .{
                name,
                if (o.kind == .array_elem_at) "first " else "",
                operand_type(v),
            });
            var idx: i64 = switch (o.kind) {
                .first_elem => 0,
                .last_elem => -1,
                else => 0,
            };
            if (o.kind == .array_elem_at) {
                const iv = try eval_expr(ec, o.args[1]);
                if (absent_or_null(iv)) return bson.Value.null;
                switch (index_operand(iv.?)) {
                    .ok => |n| idx = n,
                    .err => |e| switch (e) {
                        .not_numeric => return expr_refuse(ec, 28690, "$arrayElemAt's second argument must be a numeric value, but is {s}", .{operand_type(iv)}),
                        .not_integral => {
                            var buf: std.ArrayListUnmanaged(u8) = .empty;
                            bson.render_value(iv.?, ec.arena, &buf) catch {};
                            return expr_refuse(ec, 28691, "$arrayElemAt's second argument must be representable as a 32-bit integer: {s}", .{buf.items});
                        },
                    },
                }
            }
            const at: i64 = if (idx < 0) @as(i64, @intCast(a.len)) + idx else idx;
            if (at < 0 or at >= a.len) return null;
            return a[@intCast(at)];
        },
        .in_array => {
            const needle = try eval_expr(ec, o.args[0]);
            const hay = try eval_expr(ec, o.args[1]);
            // The one operator in the family for which a missing array is an
            // error rather than an answer -- measured, and the reason
            // `absent_or_null` is consulted per operator and not up front.
            const a = array_operand(hay) orelse return expr_refuse(ec, 40081, "$in requires an array as a second argument, found: {s}", .{operand_type(hay)});
            const n = needle orelse bson.Value.null;
            return bson.Value{ .bool = set_contains(a, n) };
        },
        .index_of_array => {
            const v = try eval_expr(ec, o.args[0]);
            if (absent_or_null(v)) return bson.Value.null;
            const a = array_operand(v) orelse return expr_refuse(ec, 40090, "$indexOfArray requires an array as a first argument, found: {s}", .{operand_type(v)});
            const needle = (try eval_expr(ec, o.args[1])) orelse bson.Value.null;
            var start: usize = 0;
            var end: usize = a.len;
            if (o.args.len > 2) start = @min(a.len, try bound_operand(ec, o.args[2], "$indexOfArray"));
            if (o.args.len > 3) end = @min(a.len, try bound_operand(ec, o.args[3], "$indexOfArray"));
            if (start > end) return bson.Value{ .int32 = -1 };
            for (a[start..end], start..) |item, i| {
                if (bson.compare(item, needle) == .eq) return bson.Value{ .int32 = @intCast(i) };
            }
            return bson.Value{ .int32 = -1 };
        },
        .slice_array => {
            const v = try eval_expr(ec, o.args[0]);
            if (absent_or_null(v)) return bson.Value.null;
            const a = array_operand(v) orelse return expr_refuse(ec, 28724, "First argument to $slice must be an array, but is of type: {s}", .{operand_type(v)});
            const first = try int_operand(ec, o.args[1]);
            var from: usize = 0;
            var take: usize = 0;
            if (o.args.len == 2) {
                // Two operands: a count, negative meaning "from the end".
                if (first < 0) {
                    const want: usize = @intCast(-first);
                    from = a.len -| want;
                    take = a.len - from;
                } else {
                    take = @min(a.len, @as(usize, @intCast(first)));
                }
            } else {
                const count = try slice_count(ec, o.args[2]);
                if (count <= 0) return expr_refuse(ec, 28729, "Third argument to $slice must be positive: {d}", .{count});
                from = if (first < 0) a.len -| @as(usize, @intCast(-first)) else @min(a.len, @as(usize, @intCast(first)));
                take = @min(a.len - from, @as(usize, @intCast(count)));
            }
            return bson.Value{ .array = a[from .. from + take] };
        },
        .concat_arrays => {
            var total: usize = 0;
            const parts = try ec.arena.alloc([]const bson.Value, o.args.len);
            for (o.args, 0..) |arg, i| {
                const v = try eval_expr(ec, arg);
                if (absent_or_null(v)) return bson.Value.null;
                parts[i] = array_operand(v) orelse return expr_refuse(ec, 28664, "$concatArrays only supports arrays, not {s}", .{operand_type(v)});
                total += parts[i].len;
            }
            const out = try ec.arena.alloc(bson.Value, total);
            var n: usize = 0;
            for (parts) |part| {
                @memcpy(out[n .. n + part.len], part);
                n += part.len;
            }
            return bson.Value{ .array = out };
        },
        .reverse_array => {
            const v = try eval_expr(ec, o.args[0]);
            if (absent_or_null(v)) return bson.Value.null;
            const a = array_operand(v) orelse return expr_refuse(ec, 34435, "The argument to $reverseArray must be an array, but was of type: {s}", .{operand_type(v)});
            const out = try ec.arena.alloc(bson.Value, a.len);
            for (a, 0..) |item, i| out[a.len - 1 - i] = item;
            return bson.Value{ .array = out };
        },
        .range => {
            const names = [_][]const u8{ "starting", "ending", "step" };
            var nums: [3]i64 = .{ 0, 0, 1 };
            for (o.args, 0..) |arg, i| {
                const v = try eval_expr(ec, arg);
                const x = v orelse bson.Value.null;
                switch (index_operand(x)) {
                    .ok => |n| nums[i] = n,
                    .err => |e| switch (e) {
                        // 34443/34445/34447 by position, and the step's
                        // sentence really does lack the space after "type:".
                        .not_numeric => return expr_refuse(ec, 34443 + 2 * @as(i32, @intCast(i)), "$range requires a numeric {s} value, found value of type:{s}{s}", .{ names[i], if (i == 2) "" else " ", operand_type(v) }),
                        .not_integral => {
                            var buf: std.ArrayListUnmanaged(u8) = .empty;
                            bson.render_value(x, ec.arena, &buf) catch {};
                            return expr_refuse(ec, 34444 + 2 * @as(i32, @intCast(i)), "$range requires {s} {s} value that can be represented as a 32-bit integer, found value: {s}", .{ if (i == 1) "an" else "a", names[i], buf.items });
                        },
                    },
                }
            }
            if (nums[2] == 0) return expr_refuse(ec, 34449, "$range requires a non-zero step value", .{});
            var out: std.ArrayListUnmanaged(bson.Value) = .empty;
            var at = nums[0];
            while (if (nums[2] > 0) at < nums[1] else at > nums[1]) : (at += nums[2]) {
                try out.append(ec.arena, .{ .int32 = @intCast(at) });
            }
            return bson.Value{ .array = out.items };
        },
        .object_to_array => {
            const v = try eval_expr(ec, o.args[0]);
            if (absent_or_null(v)) return bson.Value.null;
            const d = switch (v.?) {
                .doc => |d| d,
                else => return expr_refuse(ec, 40390, "$objectToArray requires a document input, found: {s}", .{operand_type(v)}),
            };
            const out = try ec.arena.alloc(bson.Value, d.len);
            for (d, 0..) |pair, i| {
                const kv = try ec.arena.alloc(bson.Pair, 2);
                kv[0] = .{ .key = "k", .value = .{ .string = pair.key } };
                kv[1] = .{ .key = "v", .value = pair.value };
                out[i] = .{ .doc = kv };
            }
            return bson.Value{ .array = out };
        },
        .array_to_object => {
            const v = try eval_expr(ec, o.args[0]);
            if (absent_or_null(v)) return bson.Value.null;
            const a = array_operand(v) orelse return expr_refuse(ec, 40386, "$arrayToObject requires an array input, found: {s}", .{operand_type(v)});
            var out: std.ArrayListUnmanaged(bson.Pair) = .empty;
            for (a) |item| {
                // Both spellings are accepted -- `{k: ..., v: ...}` and the
                // two-element `[k, v]` -- and a repeated key keeps the *last*
                // value, measured rather than assumed.
                const pair: bson.Pair = switch (item) {
                    .doc => |d| blk: {
                        const k = bson.get_pair(d, "k") orelse return missing_kv(ec, item);
                        const val = bson.get_pair(d, "v") orelse return missing_kv(ec, item);
                        if (k != .string) return expr_refuse(ec, 40394, "$arrayToObject requires an object with keys 'k' and 'v', where the value of 'k' must be of type string. Found type: {s}", .{k.type_name()});
                        break :blk .{ .key = k.string, .value = val };
                    },
                    .array => |kv| blk: {
                        if (kv.len != 2) return expr_refuse(ec, 40397, "$arrayToObject requires an array of size 2 arrays,found array of size: {d}", .{kv.len});
                        if (kv[0] != .string) return expr_refuse(ec, 40395, "$arrayToObject requires an array of key-value pairs, where the key must be of type string. Found key type: {s}", .{kv[0].type_name()});
                        break :blk .{ .key = kv[0].string, .value = kv[1] };
                    },
                    else => return expr_refuse(ec, 40398, "Unrecognised input type format for $arrayToObject: {s}", .{item.type_name()}),
                };
                for (out.items) |*existing| {
                    if (std.mem.eql(u8, existing.key, pair.key)) {
                        existing.value = pair.value;
                        break;
                    }
                } else try out.append(ec.arena, pair);
            }
            return bson.Value{ .doc = out.items };
        },
        .all_elements_true, .any_element_true => {
            const all = o.kind == .all_elements_true;
            const v = try eval_expr(ec, o.args[0]);
            const a = array_operand(v) orelse return expr_refuse(
                ec,
                if (all) 17040 else 17041,
                "{s}'s argument must be an array, but is {s}",
                .{ if (all) "$allElementsTrue" else "$anyElementTrue", operand_type(v) },
            );
            for (a) |item| {
                if (expr_truthy(item) != all) return bson.Value{ .bool = !all };
            }
            return bson.Value{ .bool = all };
        },
        .set_union, .set_intersection, .set_difference, .set_equals, .set_is_subset => return eval_set_op(ec, o),
        .filter, .map, .reduce => return eval_binder(ec, o),
        else => unreachable,
    }
}

/// `$slice`'s third operand: the same check as the second, with a third and
/// fourth code and a differently-worded sentence -- "must be numeric" rather
/// than "must be a numeric value".
fn slice_count(ec: EvalCtx, e: Expr) EvalError!i64 {
    const v = try eval_expr(ec, e);
    const x = v orelse bson.Value.null;
    return switch (index_operand(x)) {
        .ok => |n| n,
        .err => |err| switch (err) {
            .not_numeric => expr_refuse(ec, 28727, "Third argument to $slice must be numeric, but is of type: {s}", .{operand_type(v)}),
            .not_integral => blk: {
                var buf: std.ArrayListUnmanaged(u8) = .empty;
                bson.render_value(x, ec.arena, &buf) catch {};
                break :blk expr_refuse(ec, 28728, "Third argument to $slice can't be represented as a 32-bit integer: {s}", .{buf.items});
            },
        },
    };
}

/// `$arrayToObject`'s refusal quotes the offending document back, which is why
/// it renders rather than naming a type.
fn missing_kv(ec: EvalCtx, item: bson.Value) EvalError {
    var buf: std.ArrayListUnmanaged(u8) = .empty;
    bson.render_value(item, ec.arena, &buf) catch {};
    return expr_refuse(ec, 40393, "$arrayToObject requires an object with keys 'k' and 'v'. Missing either or both keys from: {s}", .{buf.items});
}

/// An operand that is an index into an array and may be absent, which is the
/// shape `$indexOfArray`'s optional start and end take.
fn bound_operand(ec: EvalCtx, e: Expr, name: []const u8) EvalError!usize {
    const v = try eval_expr(ec, e);
    const x = v orelse return 0;
    var buf: std.ArrayListUnmanaged(u8) = .empty;
    bson.render_value(x, ec.arena, &buf) catch {};
    return switch (index_operand(x)) {
        // A negative index is refused rather than clamped, and the sentence
        // below is missing a space between the name and "requires" in mongod
        // 8.3.7 -- reproduced, because a client matching on the text would
        // otherwise see two different servers.
        .ok => |n| if (n < 0)
            expr_refuse(ec, 9711601, "{s} requires a nonnegative starting index, found: {d}", .{ name, n })
        else
            @intCast(n),
        .err => expr_refuse(ec, 9711600, "{s}requires an integral starting index, found a value of type: {s}, with value: {s}", .{ name, operand_type(v), buf.items }),
    };
}

/// `$slice`'s count operands, which have their own pair of codes: one for a
/// string where a number belongs, another for a number that will not fit.
fn int_operand(ec: EvalCtx, e: Expr) EvalError!i64 {
    const v = try eval_expr(ec, e);
    const x = v orelse bson.Value.null;
    return switch (index_operand(x)) {
        .ok => |n| n,
        .err => |err| switch (err) {
            .not_numeric => expr_refuse(ec, 28725, "Second argument to $slice must be a numeric value, but is of type: {s}", .{operand_type(v)}),
            .not_integral => blk: {
                var buf: std.ArrayListUnmanaged(u8) = .empty;
                bson.render_value(x, ec.arena, &buf) catch {};
                break :blk expr_refuse(ec, 28726, "Second argument to $slice can't be represented as a 32-bit integer: {s}", .{buf.items});
            },
        },
    };
}

/// `$setUnion` and friends. They split two ways at once: union and
/// intersection answer *null* for a null operand while equals, difference and
/// isSubset *raise*, and each raiser has its own code and its own sentence.
fn eval_set_op(ec: EvalCtx, o: Operator) EvalError!?bson.Value {
    // Three of the five answer null for a null operand; `$setEquals` and
    // `$setIsSubset` raise instead. Measured, not derived.
    const soft = o.kind != .set_equals and o.kind != .set_is_subset;
    const sets = try ec.arena.alloc([]const bson.Value, o.args.len);
    for (o.args, 0..) |arg, i| {
        const v = try eval_expr(ec, arg);
        if (soft and absent_or_null(v)) return bson.Value.null;
        sets[i] = array_operand(v) orelse switch (o.kind) {
            .set_union => return expr_refuse(ec, 17043, "All operands of $setUnion must be arrays. One argument is of type: {s}", .{operand_type(v)}),
            .set_intersection => return expr_refuse(ec, 17047, "All operands of $setIntersection must be arrays. One argument is of type: {s}", .{operand_type(v)}),
            .set_equals => return expr_refuse(ec, 17044, "All operands of $setEquals must be arrays. {d}-th argument is of type: {s}", .{ i + 1, operand_type(v) }),
            .set_difference => return expr_refuse(ec, if (i == 0) 17048 else 17049, "both operands of $setDifference must be arrays. {s} argument is of type: {s}", .{ if (i == 0) "First" else "Second", operand_type(v) }),
            else => return expr_refuse(ec, 17042, "both operands of $setIsSubset must be arrays. {s} argument is of type: {s}", .{ if (i == 0) "First" else "Second", operand_type(v) }),
        };
    }
    switch (o.kind) {
        .set_union => {
            var all: std.ArrayListUnmanaged(bson.Value) = .empty;
            for (sets) |set| try all.appendSlice(ec.arena, set);
            return bson.Value{ .array = try set_of(ec.arena, all.items) };
        },
        .set_intersection => {
            if (sets.len == 0) return bson.Value{ .array = &.{} };
            var keep: std.ArrayListUnmanaged(bson.Value) = .empty;
            for (sets[0]) |item| {
                for (sets[1..]) |other| {
                    if (!set_contains(other, item)) break;
                } else try keep.append(ec.arena, item);
            }
            return bson.Value{ .array = try set_of(ec.arena, keep.items) };
        },
        .set_difference => {
            var keep: std.ArrayListUnmanaged(bson.Value) = .empty;
            for (sets[0]) |item| {
                if (!set_contains(sets[1], item)) try keep.append(ec.arena, item);
            }
            return bson.Value{ .array = try set_of(ec.arena, keep.items) };
        },
        .set_equals => {
            const first = try set_of(ec.arena, sets[0]);
            for (sets[1..]) |other| {
                const b = try set_of(ec.arena, other);
                if (b.len != first.len) return bson.Value{ .bool = false };
                for (first, b) |x, y| {
                    if (bson.compare(x, y) != .eq) return bson.Value{ .bool = false };
                }
            }
            return bson.Value{ .bool = true };
        },
        else => {
            for (sets[0]) |item| {
                if (!set_contains(sets[1], item)) return bson.Value{ .bool = false };
            }
            return bson.Value{ .bool = true };
        },
    }
}

/// `$filter`, `$map` and `$reduce`: bind, evaluate the body once per element,
/// unbind. The binding lives in a context copied for the call, so an inner
/// `$map` shadows an outer `$$this` and the outer one is intact afterwards.
fn eval_binder(ec: EvalCtx, o: Operator) EvalError!?bson.Value {
    const v = try eval_expr(ec, o.args[0]);
    if (absent_or_null(v)) return bson.Value.null;
    const a = array_operand(v) orelse switch (o.kind) {
        .filter => return expr_refuse(ec, 28651, "input to $filter must be an array not {s}", .{operand_type(v)}),
        .map => return expr_refuse(ec, 16883, "input to $map must be an array not {s}", .{operand_type(v)}),
        else => {
            // `$reduce` names the offending *value*, where the rest of the
            // family names its type. Measured: "found: 42", not "found: int".
            var buf: std.ArrayListUnmanaged(u8) = .empty;
            bson.render_value(v.?, ec.arena, &buf) catch {};
            return expr_refuse(ec, 40080, "$reduce requires that 'input' be an array, found: {s}", .{buf.items});
        },
    };
    switch (o.kind) {
        .filter => {
            var limit: usize = a.len;
            if (o.args.len > 2) {
                const n = try eval_expr(ec, o.args[2]);
                switch (index_operand(n orelse bson.Value.null)) {
                    .ok => |x| {
                        if (x <= 0) return expr_refuse(ec, 327392, "$filter: limit must be greater than 0: {d}", .{x});
                        limit = @intCast(x);
                    },
                    .err => {
                        var buf: std.ArrayListUnmanaged(u8) = .empty;
                        bson.render_value(n orelse bson.Value.null, ec.arena, &buf) catch {};
                        return expr_refuse(ec, 327391, "$filter: limit must be represented as a 32-bit integral value: {s}", .{buf.items});
                    },
                }
            }
            var keep: std.ArrayListUnmanaged(bson.Value) = .empty;
            for (a) |item| {
                if (keep.items.len >= limit) break;
                const inner = try ec.binding(&.{.{ .name = o.binds[0], .value = item }});
                if (expr_truthy(try eval_expr(inner, o.args[1]))) try keep.append(ec.arena, item);
            }
            return bson.Value{ .array = keep.items };
        },
        .map => {
            const out = try ec.arena.alloc(bson.Value, a.len);
            for (a, 0..) |item, i| {
                const inner = try ec.binding(&.{.{ .name = o.binds[0], .value = item }});
                // A body that resolves to nothing becomes a null *element*:
                // an array cannot have a hole, and measured, `{$map: {in:
                // "$nope"}}` over three elements gives three nulls.
                out[i] = (try eval_expr(inner, o.args[1])) orelse .null;
            }
            return bson.Value{ .array = out };
        },
        else => {
            var acc = try eval_expr(ec, o.args[1]);
            for (a) |item| {
                const inner = try ec.binding(&.{
                    .{ .name = o.binds[0], .value = item },
                    .{ .name = o.binds[1], .value = acc },
                });
                acc = try eval_expr(inner, o.args[2]);
            }
            return acc orelse bson.Value.null;
        },
    }
}

/// The code and sentence a *type* error carries inside a `$group`, or null for
/// an operator whose refusal is the same in every context.
///
/// Every entry measured against mongod 8.3.7 in all three contexts. Note what is
/// *not* here: `$sqrt`'s negative argument, `$ln`'s non-positive one, `$asin`'s
/// out-of-range one, `$round`'s precision, `$abs` of long-min, `$add`'s two
/// dates, `$log`'s base. Those are domain errors and they are identical
/// everywhere -- the split is type-versus-domain, not operator-by-operator.
fn sbe_type_error(kind: OpKind) ?SbeTypeError {
    return switch (kind) {
        // The five arithmetic operators each get a bespoke sentence, and the two
        // divide-by-zero refusals keep their wording but change their code.
        .add => .{ .code = 7157723, .text = "only numbers and dates are allowed in an $add expression" },
        .subtract => .{ .code = 7157720, .text = "Only numbers and dates are allowed in an $subtract expression. To subtract a number from a date, the date must be the first argument." },
        .multiply => .{ .code = 7157721, .text = "only numbers are allowed in an $multiply expression" },
        .divide => .{ .code = 7157719, .text = "$divide only supports numeric types" },
        .mod => .{ .code = 7157718, .text = "$mod only supports numeric types" },
        // The unary maths keep the classic wording without naming the type.
        .abs => .{ .code = 7157700, .text = "$abs only supports numeric types" },
        .ceil => .{ .code = 7157702, .text = "$ceil only supports numeric types" },
        .floor => .{ .code = 7157703, .text = "$floor only supports numeric types" },
        .exp => .{ .code = 7157704, .text = "$exp only supports numeric types" },
        .ln => .{ .code = 7157705, .text = "$ln only supports numeric types" },
        .log10 => .{ .code = 7157707, .text = "$log10 only supports numeric types" },
        .sqrt => .{ .code = 7157709, .text = "$sqrt only supports numeric types" },
        // `$round` and `$trunc` share one code, and it is not in the 71577xx run.
        .round => .{ .code = 5155300, .text = "$round only supports numeric types" },
        .trunc => .{ .code = 5155300, .text = "$trunc only supports numeric types" },
        .pow => .{ .code = 5154200, .text = "$pow only supports numeric types" },
        // Trigonometry says "supports only", and splits across two codes on a
        // line nothing in the names explains -- so it is a list, not a rule.
        .sin, .cos, .tan, .asin, .acos, .acosh, .atanh => .{ .code = 7157802, .text = "supports only numeric types", .lead_with_name = true },
        .atan, .sinh, .cosh, .tanh, .asinh, .degrees_to_radians, .radians_to_degrees => .{ .code = 7157800, .text = "supports only numeric types", .lead_with_name = true },
        .atan2 => .{ .code = 7157801, .text = "supports only numeric types", .lead_with_name = true },
        // Not a type error, but the same split: `$switch` finding no branch is
        // 40066 in a `$project` and 7158303 in a `$group`, with one sentence.
        .switch_ => .{ .code = 7158303, .text = "$switch could not find a matching branch for an input, and no default was specified." },
        else => null,
    };
}

/// `lead_with_name` because the trigonometric entries hold the *tail* of their
/// sentence: every one of them reads "<operator> supports only numeric types",
/// so the shared half is stored once and the name is put in front of it.
///
/// This used to be inferred from whether the text began with a `$`, which was
/// wrong in a way that took the server down: `$add`'s bespoke sentence begins
/// "only numbers and dates...", so it took the name-leading branch and asked
/// `math_op_name` for a name it has no entry for -- `unreachable`, which in
/// ReleaseFast is not a panic but whatever follows it. A flag cannot be
/// mis-inferred.
const SbeTypeError = struct { code: i32, text: []const u8, lead_with_name: bool = false };

/// Refuse a type error in whichever engine's terms the caller is standing in.
/// `classic_code` and the formatted sentence are the `$project` answer; the
/// `$group` answer comes from the table above.
fn type_refuse(ec: EvalCtx, kind: OpKind, classic_code: i32, comptime fmt: []const u8, args: anytype) EvalError {
    if (ec.grouped) {
        if (sbe_type_error(kind)) |sbe| {
            if (sbe.lead_with_name) {
                return expr_refuse(ec, sbe.code, "{s} {s}", .{ math_op_name(kind), sbe.text });
            }
            return expr_refuse(ec, sbe.code, "{s}", .{sbe.text});
        }
    }
    return expr_refuse(ec, classic_code, fmt, args);
}

/// The date family's shared preamble: read the timezone, then the date.
///
/// A null or missing *timezone* makes the whole expression null, before the date
/// is even looked at -- measured, `{$year: {date: "$dt", timezone: null}}` is
/// null. Returning null here rather than an offset is what carries that.
fn date_zone(ec: EvalCtx, args: *const DateArgs) EvalError!?Tz {
    const e = args.timezone orelse return Tz{};
    const v = try eval_expr(ec, e);
    if (absent_or_null(v)) return null;
    const name = switch (v.?) {
        .string => |x| x,
        else => return expr_refuse(ec, 40517, "timezone must evaluate to a string", .{}),
    };
    return Tz.parse(name) orelse {
        // A named zone this server cannot resolve is refused rather than read as
        // UTC. mongod answers 40485 for a zone that does not exist; this says
        // which kind of gap it is, because claiming `America/New_York` is not a
        // zone would be false.
        if (std.mem.indexOfScalar(u8, name, '/') != null) {
            return expr_refuse(
                ec,
                40485,
                "named time zone \"{s}\" needs a zone database this server does not carry; only UTC and fixed offsets such as \"+02:00\" are supported",
                .{name},
            );
        }
        return expr_refuse(ec, 40485, "unrecognized time zone identifier: \"{s}\"", .{name});
    };
}

/// A value used as a date. ObjectId and Timestamp are accepted, which is worth
/// saying because neither is a date: an ObjectId's first four bytes and a
/// Timestamp's high word are both second counts, and mongod reads them.
fn date_operand(ec: EvalCtx, kind: OpKind, v: bson.Value) EvalError!i64 {
    return switch (v) {
        .datetime => |ms| ms,
        .object_id => |oid| @as(i64, std.mem.readInt(u32, oid[0..4], .big)) * 1000,
        .timestamp => |ts| @as(i64, @intCast(ts >> 32)) * 1000,
        // Inside a `$group` this family answers in the slot-based engine's
        // terms like every other type error, but with a *third* sentence shape:
        // the thirteen extractors share 5157904 and name themselves **without
        // the `$`** ("year parameter 'date' must be coercible to date"), while
        // `$dateToString` and `$dateTrunc` have codes of their own and keep the
        // sigil. Measured across all fifteen.
        else => if (ec.grouped) blk: {
            const name = date_op_name(kind);
            const code: i32 = switch (kind) {
                .date_to_string => 4997901,
                .date_trunc => 7157932,
                else => 5157904,
            };
            const shown = if (date_extractor(kind)) name[1..] else name;
            break :blk expr_refuse(ec, code, "{s} parameter 'date' must be coercible to date", .{shown});
        } else expr_refuse(ec, 16006, "can't convert from BSON type {s} to Date", .{v.type_name()}),
    };
}

/// An integral named argument -- `amount`, `binSize`, and every field of
/// `$dateFromParts`. The refusal names the field, the type *and* the value.
fn date_int_arg(ec: EvalCtx, e: Expr, field: []const u8) EvalError!?i64 {
    const v = try eval_expr(ec, e);
    if (absent_or_null(v)) return null;
    const n = Num.from(v.?) orelse return expr_refuse(ec, 40515, "'{s}' must evaluate to an integer, found {s}", .{ field, v.?.type_name() });
    if (n == .double and n.double != @trunc(n.double)) {
        var buf: std.ArrayListUnmanaged(u8) = .empty;
        bson.render_value(v.?, ec.arena, &buf) catch {};
        return expr_refuse(ec, 40515, "'{s}' must evaluate to an integer, found double with value {s}", .{ field, buf.items });
    }
    return @intFromFloat(n.f());
}

fn eval_date_op(ec: EvalCtx, o: Operator) EvalError!?bson.Value {
    const args = o.date.?;
    const tz = (try date_zone(ec, args)) orelse return bson.Value.null;
    switch (o.kind) {
        .date_from_parts => return eval_date_from_parts(ec, args, tz),
        .date_from_string => return eval_date_from_string(ec, args, tz),
        else => {},
    }

    const date_v = try eval_expr(ec, args.date.?);
    if (absent_or_null(date_v)) {
        // `$dateToString`'s `onNull` is the only fallback in the family that
        // covers a null *date*; the rest answer null and have no way to say
        // otherwise.
        if (o.kind == .date_to_string) {
            if (args.on_null) |e| return eval_expr(ec, e);
        }
        return bson.Value.null;
    }
    const utc_ms = try date_operand(ec, o.kind, date_v.?);
    const ms = tz.local(utc_ms);
    const days = @divFloor(ms, 86_400_000);
    const b = Broken.of(ms);

    if (date_extractor(o.kind)) {
        const n: i64 = switch (o.kind) {
            .year => b.y,
            .month => b.month,
            .day_of_month => b.day,
            // 1 = Sunday, where `$isoDayOfWeek` counts 7 = Sunday.
            .day_of_week_op => @as(i64, day_of_week(days)) + 1,
            .day_of_year_op => day_of_year(days),
            .hour => b.hour,
            .minute => b.minute,
            .second => b.second,
            .millisecond => b.millis,
            .week => week_of_year(days),
            .iso_week => iso_week_of(days).week,
            .iso_week_year => iso_week_of(days).year,
            .iso_day_of_week => iso_week_of(days).day,
            else => unreachable,
        };
        // Every extractor answers an int32 except `$isoWeekYear`, which answers
        // a long. Measured; there is no rule behind it.
        if (o.kind == .iso_week_year) return bson.Value{ .int64 = n };
        return bson.Value{ .int32 = @intCast(n) };
    }

    switch (o.kind) {
        .date_to_parts => {
            var iso = false;
            if (args.iso8601) |e| {
                const v = try eval_expr(ec, e);
                if (absent_or_null(v)) return bson.Value.null;
                if (v.? != .bool) return expr_refuse(ec, 40521, "iso8601 must evaluate to a bool, found {s}", .{v.?.type_name()});
                iso = v.?.bool;
            }
            const pairs = try ec.arena.alloc(bson.Pair, 7);
            if (iso) {
                const w = iso_week_of(days);
                // An int32 here, where the `$isoWeekYear` *operator* answers a
                // long for the same number. Measured; the two disagree.
                pairs[0] = .{ .key = "isoWeekYear", .value = .{ .int32 = @intCast(w.year) } };
                pairs[1] = .{ .key = "isoWeek", .value = .{ .int32 = w.week } };
                pairs[2] = .{ .key = "isoDayOfWeek", .value = .{ .int32 = w.day } };
            } else {
                pairs[0] = .{ .key = "year", .value = .{ .int32 = @intCast(b.y) } };
                pairs[1] = .{ .key = "month", .value = .{ .int32 = b.month } };
                pairs[2] = .{ .key = "day", .value = .{ .int32 = b.day } };
            }
            pairs[3] = .{ .key = "hour", .value = .{ .int32 = b.hour } };
            pairs[4] = .{ .key = "minute", .value = .{ .int32 = b.minute } };
            pairs[5] = .{ .key = "second", .value = .{ .int32 = b.second } };
            pairs[6] = .{ .key = "millisecond", .value = .{ .int32 = b.millis } };
            return bson.Value{ .doc = pairs };
        },
        .date_to_string => {
            var format: []const u8 = if (args.timezone == null)
                "%Y-%m-%dT%H:%M:%S.%LZ"
            else
                // Measured: giving a timezone drops the trailing `Z` from the
                // default format, because the instant is no longer in UTC.
                "%Y-%m-%dT%H:%M:%S.%L";
            if (args.format) |e| {
                const v = try eval_expr(ec, e);
                if (absent_or_null(v)) return bson.Value.null;
                if (v.? != .string) {
                    var buf: std.ArrayListUnmanaged(u8) = .empty;
                    bson.render_value(v.?, ec.arena, &buf) catch {};
                    return expr_refuse(ec, 18533, "$dateToString requires that 'format' be a string, found: {s} with value {s}", .{ v.?.type_name(), buf.items });
                }
                format = v.?.string;
            }
            return bson.Value{ .string = try format_date(ec, format, ms, tz) };
        },
        .date_add, .date_subtract => {
            const unit = try date_unit(ec, args.unit.?, date_op_name(o.kind));
            const raw = try eval_expr(ec, args.amount.?);
            if (absent_or_null(raw)) return bson.Value.null;
            const n = Num.from(raw.?) orelse return expr_refuse(ec, 5166405, "{s} expects integer amount of time units", .{date_op_name(o.kind)});
            if (n == .double and n.double != @trunc(n.double)) {
                return expr_refuse(ec, 5166405, "{s} expects integer amount of time units", .{date_op_name(o.kind)});
            }
            const amount: i64 = if (o.kind == .date_subtract) -@as(i64, @intFromFloat(n.f())) else @intFromFloat(n.f());
            return bson.Value{ .datetime = tz.utc(date_shift(ms, unit, amount)) };
        },
        .date_diff => {
            const unit = try date_unit(ec, args.unit.?, "$dateDiff");
            const end_v = try eval_expr(ec, args.end_date.?);
            if (absent_or_null(end_v)) return bson.Value.null;
            const end_ms = tz.local(try date_operand(ec, o.kind, end_v.?));
            var sow: u8 = 0;
            if (args.start_of_week) |e| {
                const v = try eval_expr(ec, e);
                if (absent_or_null(v)) return bson.Value.null;
                if (v.? != .string) return expr_refuse(ec, 5439013, "$dateDiff requires 'startOfWeek' to be a string, but got {s}", .{v.?.type_name()});
                sow = start_of_week(v.?.string) orelse
                    return expr_refuse(ec, 5439016, "$dateDiff parameter 'startOfWeek' value cannot be recognized as a day of a week: {s}", .{v.?.string});
            }
            return bson.Value{ .int64 = date_diff(ms, end_ms, unit, sow) };
        },
        .date_trunc => {
            const unit = try date_unit(ec, args.unit.?, "$dateTrunc");
            var bin: i64 = 1;
            if (args.bin_size) |e| {
                bin = (try date_int_arg(ec, e, "binSize")) orelse return bson.Value.null;
                if (bin <= 0) return expr_refuse(ec, 5439018, "$dateTrunc requires 'binSize' to be greater than 0, but got value {d}", .{bin});
            }
            var sow: u8 = 0;
            if (args.start_of_week) |e| {
                const v = try eval_expr(ec, e);
                if (absent_or_null(v)) return bson.Value.null;
                if (v.? != .string) return expr_refuse(ec, 5439013, "$dateTrunc requires 'startOfWeek' to be a string, but got {s}", .{v.?.type_name()});
                sow = start_of_week(v.?.string) orelse
                    return expr_refuse(ec, 5439017, "$dateTrunc parameter 'startOfWeek' value cannot be recognized as a day of a week: {s}", .{v.?.string});
            }
            return bson.Value{ .datetime = tz.utc(date_truncate(ms, unit, bin, sow)) };
        },
        else => unreachable,
    }
}

fn date_unit(ec: EvalCtx, e: Expr, name: []const u8) EvalError!TimeUnit {
    _ = name;
    const v = try eval_expr(ec, e);
    if (absent_or_null(v)) return error.ExprRefused;
    if (v.? != .string) return expr_refuse(ec, 9, "unknown time unit value: {s}", .{v.?.type_name()});
    return TimeUnit.parse(v.?.string) orelse
        expr_refuse(ec, 9, "unknown time unit value: {s}", .{v.?.string});
}

/// Add whole units to a local instant.
///
/// The calendar units cannot be milliseconds, and the reason shows at a month
/// end: **31 January plus one month is 29 February**, not 2 March -- measured,
/// and the day is *clamped* to the target month's length rather than rolling
/// over. `$dateFromParts` does the opposite and rolls; they are different
/// operations and this is the one that clamps.
fn date_shift(ms: i64, unit: TimeUnit, amount: i64) i64 {
    if (unit.fixed_ms()) |per| return ms + amount * per;
    const b = Broken.of(ms);
    const months: i64 = switch (unit) {
        .year => amount * 12,
        .quarter => amount * 3,
        else => amount,
    };
    const total = (b.y * 12 + (@as(i64, b.month) - 1)) + months;
    const y = @divFloor(total, 12);
    const m: i64 = @mod(total, 12) + 1;
    const last = days_in_month(y, @intCast(m));
    const day = @min(@as(i64, b.day), @as(i64, last));
    const time_of_day = ms - @divFloor(ms, 86_400_000) * 86_400_000;
    return days_from_civil(y, m, day) * 86_400_000 + time_of_day;
}

fn days_in_month(y: i64, m: u8) u8 {
    const leap = (@rem(y, 4) == 0 and @rem(y, 100) != 0) or @rem(y, 400) == 0;
    return switch (m) {
        1, 3, 5, 7, 8, 10, 12 => 31,
        4, 6, 9, 11 => 30,
        else => if (leap) 29 else 28,
    };
}

/// `$dateDiff` counts **boundary crossings**, not elapsed time: from
/// 2019-01-31 to 2020-03-15 is 14 months, because fourteen month boundaries lie
/// between them, and it is 1 year rather than 1.1. Measured -- an elapsed-time
/// division would have said 13 months and 1 year and looked right.
fn date_diff(start: i64, end: i64, unit: TimeUnit, sow: u8) i64 {
    switch (unit) {
        .year, .quarter, .month => {
            const a = Broken.of(start);
            const b = Broken.of(end);
            const months = (b.y * 12 + b.month) - (a.y * 12 + a.month);
            return switch (unit) {
                .year => @divTrunc(months, 12),
                .quarter => @divTrunc(months, 3),
                else => months,
            };
        },
        .week => {
            // Boundaries again: the count of week-starts crossed, where the week
            // starts on `sow`.
            const a = week_start(@divFloor(start, 86_400_000), sow);
            const b = week_start(@divFloor(end, 86_400_000), sow);
            return @divTrunc(b - a, 7);
        },
        .day => return @divFloor(end, 86_400_000) - @divFloor(start, 86_400_000),
        else => {
            const per = unit.fixed_ms().?;
            return @divFloor(end, per) - @divFloor(start, per);
        },
    }
}

/// The day the week containing `days` begins on, for a week starting on `sow`.
fn week_start(days: i64, sow: u8) i64 {
    const dow = day_of_week(days);
    const back = @mod(@as(i64, dow) - @as(i64, sow) + 7, 7);
    return days - back;
}

/// The first day on or after `days` that begins a week starting on `sow`.
fn week_next(days: i64, sow: u8) i64 {
    return days + @mod(@as(i64, sow) - @as(i64, day_of_week(days)) + 7, 7);
}

fn date_truncate(ms: i64, unit: TimeUnit, bin: i64, sow: u8) i64 {
    // The reference point every bin is counted from. mongod uses
    // 2000-01-01T00:00:00Z, which is why `{unit: "month", binSize: 3}` lands on
    // January and not on the month the date happens to be in.
    const ref_days = days_from_civil(2000, 1, 1);
    const ref_ms = ref_days * 86_400_000;
    switch (unit) {
        .year, .quarter, .month => {
            const b = Broken.of(ms);
            const per: i64 = switch (unit) {
                .year => 12,
                .quarter => 3,
                else => 1,
            };
            const months = (b.y * 12 + (@as(i64, b.month) - 1)) - 2000 * 12;
            const binned = @divFloor(months, per * bin) * per * bin + 2000 * 12;
            const y = @divFloor(binned, 12);
            const m: i64 = @mod(binned, 12) + 1;
            return days_from_civil(y, m, 1) * 86_400_000;
        },
        .week => {
            // The reference week snaps **forward**: 2000-01-01 was a Saturday, so
            // a Sunday-based week counts from 2000-01-02 and not from the
            // 1999-12-26 a backward snap would give. Measured -- with `binSize:
            // 2` the two differ by exactly one week, and nothing else shows it.
            const start = week_start(@divFloor(ms, 86_400_000), sow);
            const ref = week_next(ref_days, sow);
            const weeks = @divFloor(start - ref, 7);
            return (ref + @divFloor(weeks, bin) * bin * 7) * 86_400_000;
        },
        else => {
            const per = unit.fixed_ms().? * bin;
            return ref_ms + @divFloor(ms - ref_ms, per) * per;
        },
    }
}

/// `$dateFromParts`: the fields **roll over** rather than being range-checked.
/// Measured: `{year: 2020, month: 14, day: 1}` is 2021-02-01, and
/// `{year: 2020, month: 0, day: 0}` is 2019-11-30 -- month 0 is the December
/// before, and day 0 is the day before the first. That is the opposite of
/// `$dateAdd`, which clamps a month end rather than rolling it.
fn eval_date_from_parts(ec: EvalCtx, args: *const DateArgs, tz: Tz) EvalError!?bson.Value {
    const part = struct {
        fn get(e: EvalCtx, expr: ?Expr, field: []const u8, dflt: i64, seen: *bool) EvalError!?i64 {
            const x = expr orelse return dflt;
            seen.* = true;
            return (try date_int_arg(e, x, field)) orelse null;
        }
    }.get;
    var seen = false;

    var days: i64 = undefined;
    if (args.iso_week_year) |_| {
        const wy = (try part(ec, args.iso_week_year, "isoWeekYear", 0, &seen)) orelse return bson.Value.null;
        const wk = (try part(ec, args.iso_week, "isoWeek", 1, &seen)) orelse return bson.Value.null;
        const wd = (try part(ec, args.iso_day_of_week, "isoDayOfWeek", 1, &seen)) orelse return bson.Value.null;
        // The Monday of ISO week 1 is the Monday of the week holding 4 January.
        const jan4 = days_from_civil(wy, 1, 4);
        const jan4_iso_dow: i64 = blk: {
            const dow = day_of_week(jan4);
            break :blk if (dow == 0) 7 else dow;
        };
        const week1_monday = jan4 - (jan4_iso_dow - 1);
        days = week1_monday + (wk - 1) * 7 + (wd - 1);
    } else {
        const y = (try part(ec, args.year, "year", 1970, &seen)) orelse return bson.Value.null;
        const mo = (try part(ec, args.month, "month", 1, &seen)) orelse return bson.Value.null;
        const dy = (try part(ec, args.day, "day", 1, &seen)) orelse return bson.Value.null;
        // Roll the month into the year first, then let the day carry: a day of 0
        // is the last day of the previous month, which falls out of adding
        // `day - 1` to the first of the month rather than validating it.
        const total = y * 12 + (mo - 1);
        days = days_from_civil(@divFloor(total, 12), @intCast(@mod(total, 12) + 1), 1) + (dy - 1);
    }

    const h = (try part(ec, args.hour, "hour", 0, &seen)) orelse return bson.Value.null;
    const mi = (try part(ec, args.minute, "minute", 0, &seen)) orelse return bson.Value.null;
    const sec = (try part(ec, args.second, "second", 0, &seen)) orelse return bson.Value.null;
    const milli = (try part(ec, args.millisecond, "millisecond", 0, &seen)) orelse return bson.Value.null;

    const local = days * 86_400_000 + h * 3_600_000 + mi * 60_000 + sec * 1_000 + milli;
    return bson.Value{ .datetime = tz.utc(local) };
}

/// `$dateFromString`. Without a `format` it takes the ISO-8601 forms `$toDate`
/// takes; with one it reads the string through the same specifiers
/// `$dateToString` writes.
fn eval_date_from_string(ec: EvalCtx, args: *const DateArgs, tz: Tz) EvalError!?bson.Value {
    const v = try eval_expr(ec, args.date_string.?);
    if (absent_or_null(v)) {
        if (args.on_null) |e| return eval_expr(ec, e);
        return bson.Value.null;
    }
    const failed = blk: {
        if (v.? != .string) {
            var buf: std.ArrayListUnmanaged(u8) = .empty;
            bson.render_value(v.?, ec.arena, &buf) catch {};
            break :blk expr_refuse(ec, 241, "$dateFromString requires that 'dateString' be a string, found: {s} with value {s}", .{ v.?.type_name(), buf.items });
        }
        const str = v.?.string;
        const parsed: ?i64 = if (args.format) |fe| p: {
            const fv = try eval_expr(ec, fe);
            if (absent_or_null(fv)) return bson.Value.null;
            if (fv.? != .string) break :blk expr_refuse(ec, 40684, "$dateFromString requires that 'format' be a string, found: {s}", .{fv.?.type_name()});
            break :p parse_date_format(str, fv.?.string, tz);
        } else p: {
            // The unformatted path keeps the string's own offset if it carries
            // one, so `timezone` applies only to a string that has none.
            const naive = parse_iso8601(str) orelse break :p null;
            const has_zone = str.len > 10 and
                (str[str.len - 1] == 'Z' or str[str.len - 1] == 'z' or
                    std.mem.lastIndexOfScalar(u8, str[11..], '+') != null or
                    std.mem.lastIndexOfScalar(u8, str[11..], '-') != null);
            break :p if (has_zone) naive else tz.utc(naive);
        };
        if (parsed) |ms| return bson.Value{ .datetime = ms };
        break :blk expr_refuse(ec, 241, "an incomplete date/time string has been found, with elements missing: \"{s}\"", .{str});
    };
    if (args.on_error) |e| return eval_expr(ec, e);
    return failed;
}

/// Read a date out of `str` according to `format`, which uses the same
/// specifiers `$dateToString` writes.
fn parse_date_format(str: []const u8, format: []const u8, tz: Tz) ?i64 {
    var y: i64 = 1970;
    var mo: i64 = 1;
    var d: i64 = 1;
    var h: i64 = 0;
    var mi: i64 = 0;
    var sec: i64 = 0;
    var milli: i64 = 0;
    var si: usize = 0;
    var fi: usize = 0;
    const digits = struct {
        fn take(s: []const u8, i: *usize, n: usize) ?i64 {
            if (i.* + n > s.len) return null;
            var acc: i64 = 0;
            for (s[i.* .. i.* + n]) |c| {
                if (!std.ascii.isDigit(c)) return null;
                acc = acc * 10 + (c - '0');
            }
            i.* += n;
            return acc;
        }
    }.take;
    while (fi < format.len) {
        if (format[fi] != '%') {
            if (si >= str.len or str[si] != format[fi]) return null;
            si += 1;
            fi += 1;
            continue;
        }
        if (fi + 1 >= format.len) return null;
        const spec = format[fi + 1];
        fi += 2;
        switch (spec) {
            'Y' => y = digits(str, &si, 4) orelse return null,
            'm' => mo = digits(str, &si, 2) orelse return null,
            'd' => d = digits(str, &si, 2) orelse return null,
            'H' => h = digits(str, &si, 2) orelse return null,
            'M' => mi = digits(str, &si, 2) orelse return null,
            'S' => sec = digits(str, &si, 2) orelse return null,
            'L' => milli = digits(str, &si, 3) orelse return null,
            '%' => {
                if (si >= str.len or str[si] != '%') return null;
                si += 1;
            },
            else => return null,
        }
    }
    if (si != str.len) return null;
    if (mo < 1 or mo > 12 or d < 1 or d > 31) return null;
    const local = days_from_civil(y, mo, d) * 86_400_000 + h * 3_600_000 + mi * 60_000 + sec * 1_000 + milli;
    return tz.utc(local);
}

/// `$dateToString`'s format specifiers, all measured against mongod 8.3.7.
/// `%w` counts Sunday as 1 while `%u` counts Monday as 1, `%U` is the
/// Sunday-based week and `%V` the ISO one, and `%Z` is the offset **in
/// minutes** where `%z` is the `+HHMM` text.
fn format_date(ec: EvalCtx, format: []const u8, ms: i64, tz: Tz) EvalError![]const u8 {
    const b = Broken.of(ms);
    const days = @divFloor(ms, 86_400_000);
    var out: std.ArrayListUnmanaged(u8) = .empty;
    var i: usize = 0;
    while (i < format.len) {
        if (format[i] != '%') {
            try out.append(ec.arena, format[i]);
            i += 1;
            continue;
        }
        if (i + 1 >= format.len) return expr_refuse(ec, 18535, "Unmatched '%' at end of format string", .{});
        const spec = format[i + 1];
        i += 2;
        const w = iso_week_of(days);
        switch (spec) {
            'Y' => try out.print(ec.arena, "{d:0>4}", .{@as(u64, @intCast(@max(0, b.y)))}),
            'm' => try out.print(ec.arena, "{d:0>2}", .{b.month}),
            'd' => try out.print(ec.arena, "{d:0>2}", .{b.day}),
            'H' => try out.print(ec.arena, "{d:0>2}", .{b.hour}),
            'M' => try out.print(ec.arena, "{d:0>2}", .{b.minute}),
            'S' => try out.print(ec.arena, "{d:0>2}", .{b.second}),
            'L' => try out.print(ec.arena, "{d:0>3}", .{b.millis}),
            'j' => try out.print(ec.arena, "{d:0>3}", .{day_of_year(days)}),
            'w' => try out.print(ec.arena, "{d}", .{day_of_week(days) + 1}),
            'u' => try out.print(ec.arena, "{d}", .{w.day}),
            'U' => try out.print(ec.arena, "{d:0>2}", .{week_of_year(days)}),
            'V' => try out.print(ec.arena, "{d:0>2}", .{w.week}),
            'G' => try out.print(ec.arena, "{d:0>4}", .{@as(u64, @intCast(@max(0, w.year)))}),
            'z' => try out.print(ec.arena, "{c}{d:0>2}{d:0>2}", .{
                @as(u8, if (tz.minutes < 0) '-' else '+'),
                @divTrunc(@abs(tz.minutes), 60),
                @rem(@abs(tz.minutes), 60),
            }),
            'Z' => try out.print(ec.arena, "{d}", .{tz.minutes}),
            '%' => try out.append(ec.arena, '%'),
            else => return expr_refuse(ec, 18536, "Invalid format character '%{c}' in format string", .{spec}),
        }
    }
    return out.items;
}

/// `$type`, the nine `$to*` shorthands and `$convert`.
fn eval_convert_op(ec: EvalCtx, o: Operator) EvalError!?bson.Value {
    if (o.kind == .type_of) {
        // The only operator in the family that answers for an *absent* value
        // rather than passing it through: `$type` of a missing field is the
        // string "missing", which is a name no BSON value carries.
        const v = try eval_expr(ec, o.args[0]);
        return bson.Value{ .string = if (v) |x| x.type_name() else "missing" };
    }
    const input = try eval_expr(ec, o.args[0]);
    if (o.kind != .convert) {
        // A shorthand answers null for a null or missing input and has no way
        // to say otherwise -- that is what `$convert`'s `onNull` is for.
        if (absent_or_null(input)) return bson.Value.null;
        return try convert_value(ec, input.?, shorthand_target(o.kind).?);
    }

    // `args` is input, to, then whichever of onError and onNull were given.
    var next: usize = 2;
    const on_error: ?Expr = if (o.has_on_error) blk: {
        const e = o.args[next];
        next += 1;
        break :blk e;
    } else null;
    const on_null: ?Expr = if (o.has_on_null) o.args[next] else null;

    const to_v = try eval_expr(ec, o.args[1]);
    // A null `to` makes the whole conversion null, and it does so *before*
    // `onNull` is consulted -- measured: `{input: "42", to: null}` is null even
    // though the input was not.
    if (absent_or_null(to_v)) return bson.Value.null;
    const to: ConvertTo = switch (to_v.?) {
        .string => |name| ConvertTo.from_name(name) orelse
            return expr_refuse(ec, 2, "Unknown type name: {s}", .{name}),
        .int32, .int64, .double => blk: {
            const n = Num.from(to_v.?).?;
            break :blk ConvertTo.from_number(@intFromFloat(n.f())) orelse
                return expr_refuse(ec, 9, "In $convert, numeric value for 'to' does not correspond to a BSON type: {d}", .{@as(i64, @intFromFloat(n.f()))});
        },
        else => return expr_refuse(ec, 9, "$convert's 'to' argument must be a string or number, but is {s}", .{to_v.?.type_name()}),
    };

    if (absent_or_null(input)) {
        if (on_null) |e| return eval_expr(ec, e);
        return bson.Value.null;
    }
    return convert_value(ec, input.?, to) catch |err| {
        if (err != error.ExprRefused) return err;
        // `onError` replaces the refusal, whatever it was -- including with
        // null, which is why its presence is a flag and not a null check.
        if (on_error) |e| return eval_expr(ec, e);
        return err;
    };
}

/// The rest of arithmetic, and trigonometry.
///
/// Almost every operator here shares one refusal -- 28765, "$X only supports
/// numeric types, not Y" -- and answers null for a null or missing operand.
/// What they do *not* share is the return type, which is the part that had to be
/// measured: `$abs`, `$ceil`, `$floor`, `$trunc` and `$round` hand back the type
/// they were given (so `$ceil` of `2.5` is the **double** `3`, not the int `3`),
/// while everything else answers a double whatever it was handed.
fn eval_math_op(ec: EvalCtx, o: Operator) EvalError!?bson.Value {
    const name = math_op_name(o.kind);
    const first = try eval_expr(ec, o.args[0]);
    if (o.kind == .is_number) {
        return bson.Value{ .bool = if (first) |v| Num.from(v) != null else false };
    }
    if (absent_or_null(first)) return bson.Value.null;
    const a = Num.from(first.?) orelse return type_refuse(ec, o.kind, 28765, "{s} only supports numeric types, not {s}", .{ name, first.?.type_name() });

    switch (o.kind) {
        .abs => return switch (a) {
            // `-int32min` does not fit an int32, so it widens rather than
            // wrapping. `-int64min` has nowhere left to go and is 28680.
            .int32 => |x| Num.integral(@as(i64, @intCast(@abs(@as(i64, x)))), x != std.math.minInt(i32)).value(),
            .int64 => |x| if (x == std.math.minInt(i64))
                expr_refuse(ec, 28680, "can't take $abs of long long min", .{})
            else
                bson.Value{ .int64 = @intCast(@abs(x)) },
            .double => |x| bson.Value{ .double = @abs(x) },
        },
        .ceil, .floor => {
            // An integer is already whole, and comes back untouched *as an
            // integer*; a double comes back a double even though it is whole.
            if (a != .double) return a.value();
            return bson.Value{ .double = if (o.kind == .ceil) @ceil(a.double) else @floor(a.double) };
        },
        .round, .trunc => {
            var place: i64 = 0;
            if (o.args.len > 1) {
                const p = try eval_expr(ec, o.args[1]);
                if (absent_or_null(p)) return bson.Value.null;
                const pn = Num.from(p.?) orelse return expr_refuse(ec, 16004, "can't convert from BSON type {s} to long", .{p.?.type_name()});
                place = @intFromFloat(pn.f());
                // Measured range, and the sentence names the operator -- the
                // one place in this family where the two share a code (51083)
                // but not a wording.
                if (place < -20 or place > 100) {
                    return expr_refuse(ec, 51083, "cannot apply {s} with precision value {d} value must be in [-20, 100]", .{ name, place });
                }
            }
            if (a != .double and place >= 0) return a.value();
            const scale = std.math.pow(f64, 10, @floatFromInt(place));
            const scaled = a.f() * scale;
            const whole = if (o.kind == .round) round_half_even(scaled) else @trunc(scaled);
            const out = whole / scale;
            if (a == .double) return bson.Value{ .double = out };
            return Num.integral(@intFromFloat(out), a == .int32).value();
        },
        .pow => {
            const e_v = try eval_expr(ec, o.args[1]);
            if (absent_or_null(e_v)) return bson.Value.null;
            const b = Num.from(e_v.?) orelse return type_refuse(ec, o.kind, 28763, "$pow's exponent must be numeric, not {s}", .{e_v.?.type_name()});
            if (a.f() == 0 and b.f() < 0) return expr_refuse(ec, 28764, "$pow cannot take a base of 0 and a negative exponent", .{});
            // Two integers and a non-negative exponent stay integral, widening
            // through int64 to a double exactly as multiplication does -- which
            // is what this is, so it reuses `num_binop` rather than repeating
            // the rule and drifting from it.
            if (a != .double and b != .double and b.i() >= 0) {
                var acc: Num = .{ .int32 = 1 };
                var k: i64 = 0;
                const narrow = a == .int32 and b == .int32;
                while (k < b.i()) : (k += 1) {
                    acc = num_binop(acc, a, .mul);
                    if (acc == .double) break;
                }
                if (acc != .double) return Num.integral(acc.i(), narrow).value();
                return bson.Value{ .double = std.math.pow(f64, a.f(), b.f()) };
            }
            return bson.Value{ .double = std.math.pow(f64, a.f(), b.f()) };
        },
        .sqrt => {
            if (a.f() < 0) return expr_refuse(ec, 28714, "$sqrt's argument must be greater than or equal to 0", .{});
            return bson.Value{ .double = @sqrt(a.f()) };
        },
        // `@exp` and not `std.math.exp`: measured, the latter answers
        // 2.7182818284590455 for `{$exp: 1}` where mongod answers
        // 2.718281828459045 -- one ULP, and one ULP is a different document.
        .exp => return bson.Value{ .double = @exp(a.f()) },
        .ln, .log10 => {
            if (!(a.f() > 0)) {
                var buf: std.ArrayListUnmanaged(u8) = .empty;
                bson.render_value(first.?, ec.arena, &buf) catch {};
                return expr_refuse(
                    ec,
                    if (o.kind == .ln) 28766 else 28761,
                    "{s}'s argument must be a positive number, but is {s}",
                    .{ name, buf.items },
                );
            }
            return bson.Value{ .double = if (o.kind == .ln) @log(a.f()) else @log10(a.f()) };
        },
        .log => {
            const base_v = try eval_expr(ec, o.args[1]);
            if (absent_or_null(base_v)) return bson.Value.null;
            const base = Num.from(base_v.?) orelse return expr_refuse(ec, 28757, "$log's base must be numeric, not {s}", .{base_v.?.type_name()});
            if (!(a.f() > 0)) {
                var buf: std.ArrayListUnmanaged(u8) = .empty;
                bson.render_value(first.?, ec.arena, &buf) catch {};
                return expr_refuse(ec, 28758, "$log's argument must be a positive number, but is {s}", .{buf.items});
            }
            if (!(base.f() > 0) or base.f() == 1) {
                var buf: std.ArrayListUnmanaged(u8) = .empty;
                bson.render_value(base_v.?, ec.arena, &buf) catch {};
                return expr_refuse(ec, 28759, "$log's base must be a positive number not equal to 1, but is {s}", .{buf.items});
            }
            return bson.Value{ .double = @log(a.f()) / @log(base.f()) };
        },
        .atan2 => {
            const y_v = try eval_expr(ec, o.args[1]);
            if (absent_or_null(y_v)) return bson.Value.null;
            const y = Num.from(y_v.?) orelse return type_refuse(ec, o.kind, 28765, "$atan2 only supports numeric types, not {s}", .{y_v.?.type_name()});
            return bson.Value{ .double = std.math.atan2(a.f(), y.f()) };
        },
        // The bounded inverse functions share one code and one sentence shape,
        // differing only in the interval they name.
        .asin, .acos, .atanh, .acosh => {
            const x = a.f();
            const ok = switch (o.kind) {
                .acosh => x >= 1,
                else => x >= -1 and x <= 1,
            };
            if (!ok) {
                var buf: std.ArrayListUnmanaged(u8) = .empty;
                bson.render_value(first.?, ec.arena, &buf) catch {};
                return expr_refuse(ec, 50989, "cannot apply {s} to {s}, value must be in {s}", .{
                    name,
                    buf.items,
                    if (o.kind == .acosh) "[1,inf]" else "[-1,1]",
                });
            }
            return bson.Value{ .double = switch (o.kind) {
                .asin => std.math.asin(x),
                .acos => std.math.acos(x),
                .atanh => std.math.atanh(x),
                else => std.math.acosh(x),
            } };
        },
        .sin => return bson.Value{ .double = @sin(a.f()) },
        .cos => return bson.Value{ .double = @cos(a.f()) },
        .tan => return bson.Value{ .double = @tan(a.f()) },
        .atan => return bson.Value{ .double = std.math.atan(a.f()) },
        .sinh => return bson.Value{ .double = std.math.sinh(a.f()) },
        .cosh => return bson.Value{ .double = std.math.cosh(a.f()) },
        .tanh => return bson.Value{ .double = std.math.tanh(a.f()) },
        .asinh => return bson.Value{ .double = std.math.asinh(a.f()) },
        .degrees_to_radians => return bson.Value{ .double = a.f() * std.math.pi / 180.0 },
        .radians_to_degrees => return bson.Value{ .double = a.f() * 180.0 / std.math.pi },
        else => unreachable,
    }
}

/// The name each math operator calls itself in a refusal. A table rather than
/// `@tagName`, because the tags are snake_case house style and the sentences
/// have to be mongod's exactly.
fn math_op_name(kind: OpKind) []const u8 {
    return switch (kind) {
        .abs => "$abs",
        .ceil => "$ceil",
        .floor => "$floor",
        .trunc => "$trunc",
        .round => "$round",
        .sqrt => "$sqrt",
        .pow => "$pow",
        .exp => "$exp",
        .ln => "$ln",
        .log => "$log",
        .log10 => "$log10",
        .is_number => "$isNumber",
        .sin => "$sin",
        .cos => "$cos",
        .tan => "$tan",
        .asin => "$asin",
        .acos => "$acos",
        .atan => "$atan",
        .atan2 => "$atan2",
        .sinh => "$sinh",
        .cosh => "$cosh",
        .tanh => "$tanh",
        .asinh => "$asinh",
        .acosh => "$acosh",
        .atanh => "$atanh",
        .degrees_to_radians => "$degreesToRadians",
        .radians_to_degrees => "$radiansToDegrees",
        else => unreachable,
    };
}

fn eval_operator(ec: EvalCtx, o: Operator) EvalError!?bson.Value {
    switch (o.kind) {
        .size,
        .is_array,
        .array_elem_at,
        .first_elem,
        .last_elem,
        .in_array,
        .index_of_array,
        .slice_array,
        .concat_arrays,
        .reverse_array,
        .range,
        .object_to_array,
        .array_to_object,
        .all_elements_true,
        .any_element_true,
        .set_union,
        .set_intersection,
        .set_difference,
        .set_equals,
        .set_is_subset,
        .filter,
        .map,
        .reduce,
        => return eval_array_op(ec, o),
        .type_of,
        .convert,
        .to_string,
        .to_int,
        .to_long,
        .to_double,
        .to_bool,
        .to_date,
        .to_object_id,
        .to_decimal,
        => return eval_convert_op(ec, o),
        .year,
        .month,
        .day_of_month,
        .day_of_week_op,
        .day_of_year_op,
        .hour,
        .minute,
        .second,
        .millisecond,
        .week,
        .iso_week,
        .iso_week_year,
        .iso_day_of_week,
        .date_to_parts,
        .date_from_parts,
        .date_to_string,
        .date_from_string,
        .date_add,
        .date_subtract,
        .date_diff,
        .date_trunc,
        => return eval_date_op(ec, o),
        .abs,
        .ceil,
        .floor,
        .trunc,
        .round,
        .sqrt,
        .pow,
        .exp,
        .ln,
        .log,
        .log10,
        .is_number,
        .sin,
        .cos,
        .tan,
        .asin,
        .acos,
        .atan,
        .atan2,
        .sinh,
        .cosh,
        .tanh,
        .asinh,
        .acosh,
        .atanh,
        .degrees_to_radians,
        .radians_to_degrees,
        => return eval_math_op(ec, o),
        .literal => return o.args[0].constant,
        .add, .multiply, .subtract, .divide, .mod => return eval_arithmetic(ec, o),
        .eq, .ne, .lt, .lte, .gt, .gte, .cmp => {
            const a = try eval_expr(ec, o.args[0]);
            const b = try eval_expr(ec, o.args[1]);
            const ord = compare_absent(a, b);
            if (o.kind == .cmp) return bson.Value{ .int32 = switch (ord) {
                .lt => -1,
                .eq => 0,
                .gt => 1,
            } };
            return bson.Value{ .bool = switch (o.kind) {
                .eq => ord == .eq,
                .ne => ord != .eq,
                .lt => ord == .lt,
                .lte => ord != .gt,
                .gt => ord == .gt,
                .gte => ord != .lt,
                else => unreachable,
            } };
        },
        .all_of, .any_of => {
            const want = o.kind == .any_of;
            for (o.args) |arg| {
                if (expr_truthy(try eval_expr(ec, arg)) == want) return bson.Value{ .bool = want };
            }
            return bson.Value{ .bool = !want };
        },
        .not => return bson.Value{ .bool = !expr_truthy(try eval_expr(ec, o.args[0])) },
        .cond => {
            const take: usize = if (expr_truthy(try eval_expr(ec, o.args[0]))) 1 else 2;
            return eval_expr(ec, o.args[take]);
        },
        .if_null => {
            // Every operand but the last is a candidate; the last is the
            // fallback, and is returned whether or not it is itself null.
            for (o.args[0 .. o.args.len - 1]) |arg| {
                const v = try eval_expr(ec, arg);
                if (v) |present| {
                    if (present != .null) return present;
                }
            }
            return eval_expr(ec, o.args[o.args.len - 1]);
        },
        // -- the string family ---------------------------------------------
        //
        // **Five different answers to a null operand, and no rule connecting
        // them.** Measured against mongod 8.3.7, one operator at a time:
        //
        //     $toUpper/$toLower/$strcasecmp   null and missing read as ""
        //     $concat/$split/$trim/$replace*  one null makes the whole result null
        //     $strLenCP/$strLenBytes          null is a *type error*
        //     $indexOfCP/$indexOfBytes        null answers null
        //     $substrCP/$substrBytes          null answers ""
        //
        // An implementation that picked one policy would be wrong four times, so
        // each branch below carries the one it was measured with.
        .to_upper, .to_lower => {
            const text = try string_coerced(ec, try eval_expr(ec, o.args[0]));
            const out = try ec.arena.alloc(u8, text.len);
            for (text, 0..) |ch, i| {
                out[i] = if (o.kind == .to_upper) std.ascii.toUpper(ch) else std.ascii.toLower(ch);
            }
            return bson.Value{ .string = out };
        },
        .concat => {
            var out: std.ArrayListUnmanaged(u8) = .empty;
            for (o.args) |arg| {
                const v = try eval_expr(ec, arg);
                const present = v orelse return bson.Value.null;
                if (present == .null) return bson.Value.null;
                if (present != .string) {
                    return expr_refuse(ec, 16702, "$concat only supports strings, not {s}", .{present.type_name()});
                }
                try out.appendSlice(ec.arena, present.string);
            }
            return bson.Value{ .string = out.items };
        },
        .str_len_cp, .str_len_bytes => {
            const name = if (o.kind == .str_len_cp) "$strLenCP" else "$strLenBytes";
            const code: i32 = if (o.kind == .str_len_cp) 34471 else 34473;
            const v = try eval_expr(ec, o.args[0]);
            const present = v orelse return expr_refuse(ec, code, "{s} requires a string argument, found: missing", .{name});
            if (present != .string) {
                return expr_refuse(ec, code, "{s} requires a string argument, found: {s}", .{ name, present.type_name() });
            }
            const n = if (o.kind == .str_len_cp) codepoint_len(present.string) else present.string.len;
            return bson.Value{ .int32 = @intCast(n) };
        },
        .substr_cp, .substr_bytes => {
            const by_cp = o.kind == .substr_cp;
            const name = if (by_cp) "$substrCP" else "$substrBytes";
            const v = try eval_expr(ec, o.args[0]);
            const present = v orelse return bson.Value{ .string = "" };
            if (present == .null) return bson.Value{ .string = "" };
            const text = try string_coerced(ec, present);
            const start_v = (try eval_expr(ec, o.args[1])) orelse bson.Value.null;
            const len_v = (try eval_expr(ec, o.args[2])) orelse bson.Value.null;
            const start = try substr_index(ec, name, start_v, true);
            const length = try substr_index(ec, name, len_v, false);
            if (by_cp) return bson.Value{ .string = substr_by_codepoint(text, start, length) };
            if (start > text.len) return bson.Value{ .string = "" };
            const end = @min(text.len, start + length);
            // Splitting a character is an error rather than a truncation, and
            // the sentence has two spaces after the colon -- mongod's, not a typo.
            if (utf8_continuation(text, start) or utf8_continuation(text, end)) {
                return expr_refuse(ec, 28657, "$substrBytes:  Invalid range, ending index is in the middle of a UTF-8 character.", .{});
            }
            return bson.Value{ .string = text[start..end] };
        },
        .split => {
            const input = (try eval_expr(ec, o.args[0])) orelse return bson.Value.null;
            const sep = (try eval_expr(ec, o.args[1])) orelse return bson.Value.null;
            if (input == .null or sep == .null) return bson.Value.null;
            if (input != .string) {
                return expr_refuse(ec, 40085, "$split requires an expression that evaluates to a string as a first argument, found: {s}", .{input.type_name()});
            }
            if (sep != .string) {
                return expr_refuse(ec, 40086, "$split requires an expression that evaluates to a string or regular expression as a second argument, found: {s}", .{sep.type_name()});
            }
            if (sep.string.len == 0) return expr_refuse(ec, 40087, "$split requires a non-empty separator", .{});
            var parts: std.ArrayListUnmanaged(bson.Value) = .empty;
            var it = std.mem.splitSequence(u8, input.string, sep.string);
            while (it.next()) |part| try parts.append(ec.arena, .{ .string = part });
            return bson.Value{ .array = parts.items };
        },
        .trim, .ltrim, .rtrim => {
            const input = (try eval_expr(ec, o.args[0])) orelse return bson.Value.null;
            if (input == .null) return bson.Value.null;
            const text = try string_coerced(ec, input);
            var cut: []const u8 = " \t\n\r\x0b\x0c";
            if (o.args.len > 1) {
                const chars = (try eval_expr(ec, o.args[1])) orelse bson.Value.null;
                if (chars != .null) {
                    if (chars != .string) {
                        const what = if (o.kind == .trim) "$trim" else if (o.kind == .ltrim) "$ltrim" else "$rtrim";
                        var rendered: std.ArrayListUnmanaged(u8) = .empty;
                        bson.render_value(chars, ec.arena, &rendered) catch return error.OutOfMemory;
                        return expr_refuse(ec, 50700, "{s} requires 'chars' to be a string, got {s} (of type {s}) instead.", .{ what, rendered.items, chars.type_name() });
                    }
                    cut = chars.string;
                }
            }
            const left = o.kind != .rtrim;
            const right = o.kind != .ltrim;
            var out = text;
            if (left) {
                var i: usize = 0;
                while (i < out.len and std.mem.indexOfScalar(u8, cut, out[i]) != null) i += 1;
                out = out[i..];
            }
            if (right) {
                var j: usize = out.len;
                while (j > 0 and std.mem.indexOfScalar(u8, cut, out[j - 1]) != null) j -= 1;
                out = out[0..j];
            }
            return bson.Value{ .string = out };
        },
        .strcasecmp => {
            const a = try string_coerced(ec, try eval_expr(ec, o.args[0]));
            const b = try string_coerced(ec, try eval_expr(ec, o.args[1]));
            var i: usize = 0;
            while (i < a.len and i < b.len) : (i += 1) {
                const ca = std.ascii.toUpper(a[i]);
                const cb = std.ascii.toUpper(b[i]);
                if (ca != cb) return bson.Value{ .int32 = if (ca < cb) -1 else 1 };
            }
            if (a.len == b.len) return bson.Value{ .int32 = 0 };
            return bson.Value{ .int32 = if (a.len < b.len) -1 else 1 };
        },
        .index_of_cp, .index_of_bytes => {
            const by_cp = o.kind == .index_of_cp;
            const name = if (by_cp) "$indexOfCP" else "$indexOfBytes";
            const bad_first: i32 = if (by_cp) 40093 else 40091;
            const bad_start: i32 = if (by_cp) 40097 else 40096;
            const input = (try eval_expr(ec, o.args[0])) orelse return bson.Value.null;
            if (input == .null) return bson.Value.null;
            if (input != .string) {
                return expr_refuse(ec, bad_first, "{s} requires a string as the first argument, found: {s}", .{ name, input.type_name() });
            }
            const sub = (try eval_expr(ec, o.args[1])) orelse bson.Value.null;
            if (sub != .string) {
                return expr_refuse(ec, bad_first + 1, "{s} requires a string as the second argument, found: {s}", .{ name, sub.type_name() });
            }
            var from: usize = 0;
            if (o.args.len > 2) {
                const st = (try eval_expr(ec, o.args[2])) orelse bson.Value.null;
                const n = st.as_f128();
                if (!st.is_number() or n < 0) {
                    return expr_refuse(ec, bad_start, "{s} requires a nonnegative starting index, found: {d}", .{ name, @as(i64, @intFromFloat(n)) });
                }
                from = @intFromFloat(n);
            }
            var upto: usize = input.string.len;
            if (o.args.len > 3) {
                const en = (try eval_expr(ec, o.args[3])) orelse bson.Value.null;
                if (en.is_number()) upto = @min(input.string.len, @as(usize, @intFromFloat(@max(0, en.as_f128()))));
            }
            const start_byte = if (by_cp) byte_of_codepoint(input.string, from) else from;
            if (start_byte > upto) return bson.Value{ .int32 = -1 };
            const hit = std.mem.indexOfPos(u8, input.string[0..upto], start_byte, sub.string) orelse
                return bson.Value{ .int32 = -1 };
            return bson.Value{ .int32 = @intCast(if (by_cp) codepoint_len(input.string[0..hit]) else hit) };
        },
        .replace_one, .replace_all => {
            const name = if (o.kind == .replace_one) "$replaceOne" else "$replaceAll";
            const input = (try eval_expr(ec, o.args[0])) orelse return bson.Value.null;
            const find = (try eval_expr(ec, o.args[1])) orelse return bson.Value.null;
            const repl = (try eval_expr(ec, o.args[2])) orelse return bson.Value.null;
            if (input == .null or find == .null or repl == .null) return bson.Value.null;
            if (find != .string) {
                var rendered: std.ArrayListUnmanaged(u8) = .empty;
                bson.render_value(find, ec.arena, &rendered) catch return error.OutOfMemory;
                return expr_refuse(ec, 10503903, "{s} requires that 'find' be a string or regular expression, found: {s}", .{ name, rendered.items });
            }
            if (input != .string) {
                return expr_refuse(ec, 51746, "{s} requires that 'input' be a string, found: {s}", .{ name, input.type_name() });
            }
            if (repl != .string) {
                return expr_refuse(ec, 51748, "{s} requires that 'replacement' be a string, found: {s}", .{ name, repl.type_name() });
            }
            if (find.string.len == 0) return input;
            var out: std.ArrayListUnmanaged(u8) = .empty;
            var rest = input.string;
            while (std.mem.indexOf(u8, rest, find.string)) |at| {
                try out.appendSlice(ec.arena, rest[0..at]);
                try out.appendSlice(ec.arena, repl.string);
                rest = rest[at + find.string.len ..];
                if (o.kind == .replace_one) break;
            }
            try out.appendSlice(ec.arena, rest);
            return bson.Value{ .string = out.items };
        },
        .switch_ => {
            var i: usize = 0;
            while (i < o.args.len) : (i += 2) {
                if (expr_truthy(try eval_expr(ec, o.args[i]))) return eval_expr(ec, o.args[i + 1]);
            }
            const fallback = o.fallback orelse return type_refuse(
                ec,
                .switch_,
                // 40066 in a `$project` or a `$match`, 7158303 inside a
                // `$group` -- the same two-engine split the arithmetic family
                // has, and the same sentence either way. This used to answer
                // 40069, which is mongod's *parse-time* code for a switch whose
                // cases are all constant false; the two are different errors and
                // `compile_switch` now raises that one where it belongs.
                40066,
                "$switch could not find a matching branch for an input, and no default was specified.",
                .{},
            );
            return eval_expr(ec, fallback.*);
        },
    }
}

/// `doc_matches` for a materialized document, which is what a pipeline stage
/// past the first one holds. Same two halves in the same order.
fn doc_matches_tree(ctx: *Context, filter: []const bson.Pair, doc: *const bson.Document) !bool {
    if (!try query.matches(ctx.gpa, &.{ .arena = undefined, .pairs = filter }, doc)) return false;
    if (ctx.exprs.len == 0) return true;
    var arena = std.heap.ArenaAllocator.init(ctx.gpa);
    defer arena.deinit();
    const one = [_]*const bson.Document{doc};
    const ec = EvalCtx{ .arena = arena.allocator(), .coll = null, .src = .{ .docs = &one }, .i = 0, .diag = &ctx.expr_diag };
    for (ctx.exprs) |e| {
        if (!expr_truthy(try eval_expr(ec, e))) return false;
    }
    return true;
}

/// MongoDB's truthiness: false, null, absent and any numeric zero are false,
/// and everything else -- including a negative number and an empty string --
/// is true.
///
/// Re-measured on 8.3.7 through `$expr` with a literal filter, which is the one
/// place a client can see this rule directly: `{$expr: false}`, `{$expr: 0}` and
/// `{$expr: null}` match nothing; `{$expr: true}`, `{$expr: 1}` and
/// `{$expr: ""}` match everything. The empty string is the one a reader guesses
/// wrong.
fn expr_truthy(v: ?bson.Value) bool {
    return switch (v orelse return false) {
        .bool => |b| b,
        .null => false,
        .int32 => |n| n != 0,
        .int64 => |n| n != 0,
        .double => |n| n != 0,
        else => true,
    };
}

/// Days since 1970-01-01 for a proleptic-Gregorian date, and back again.
///
/// Howard Hinnant's `days_from_civil` / `civil_from_days`, which are the two
/// everybody uses because they are branch-free and correct across the whole
/// range rather than only near the epoch. Written out rather than pulled from
/// `std`, which has no civil-calendar conversion.
fn days_from_civil(y_in: i64, m: i64, d: i64) i64 {
    const y = y_in - @as(i64, if (m <= 2) 1 else 0);
    const era = @divFloor(if (y >= 0) y else y - 399, 400);
    const yoe = y - era * 400;
    const doy = @divTrunc(153 * (m + (if (m > 2) @as(i64, -3) else 9)) + 2, 5) + d - 1;
    const doe = yoe * 365 + @divTrunc(yoe, 4) - @divTrunc(yoe, 100) + doy;
    return era * 146097 + doe - 719468;
}

const Civil = struct { y: i64, m: u8, d: u8 };

fn civil_from_days(z_in: i64) Civil {
    const z = z_in + 719468;
    const era = @divFloor(if (z >= 0) z else z - 146096, 146097);
    const doe = z - era * 146097;
    const yoe = @divTrunc(doe - @divTrunc(doe, 1460) + @divTrunc(doe, 36524) - @divTrunc(doe, 146096), 365);
    const y = yoe + era * 400;
    const doy = doe - (365 * yoe + @divTrunc(yoe, 4) - @divTrunc(yoe, 100));
    const mp = @divTrunc(5 * doy + 2, 153);
    const d = doy - @divTrunc(153 * mp + 2, 5) + 1;
    const m = mp + (if (mp < 10) @as(i64, 3) else -9);
    return .{ .y = y + @as(i64, if (m <= 2) 1 else 0), .m = @intCast(m), .d = @intCast(d) };
}

/// Milliseconds since the epoch, broken out. Floor division throughout, so a
/// date before 1970 gives a positive time of day rather than a negative one --
/// which is the bug every hand-rolled version of this has.
const Broken = struct {
    y: i64,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    millis: u16,

    fn of(ms: i64) Broken {
        const days = @divFloor(ms, 86_400_000);
        const rem = ms - days * 86_400_000;
        const civil = civil_from_days(days);
        return .{
            .y = civil.y,
            .month = civil.m,
            .day = civil.d,
            .hour = @intCast(@divTrunc(rem, 3_600_000)),
            .minute = @intCast(@divTrunc(@rem(rem, 3_600_000), 60_000)),
            .second = @intCast(@divTrunc(@rem(rem, 60_000), 1_000)),
            .millis = @intCast(@rem(rem, 1_000)),
        };
    }
};

/// A date as `$toString` writes it: `2020-01-02T03:04:05.678Z`, always with
/// milliseconds and always in UTC -- measured, mongod prints the three digits
/// even when they are zero.
fn format_iso8601(ms: i64, buf: *[64]u8) []const u8 {
    const b = Broken.of(ms);
    // The year is printed unsigned: `{d:0>4}` over a signed integer writes a
    // leading `+`, which put a plus in front of every date this ever formatted.
    return std.fmt.bufPrint(buf, "{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}.{d:0>3}Z", .{
        @as(u64, @intCast(@max(0, b.y))), b.month, b.day, b.hour, b.minute, b.second, b.millis,
    }) catch buf[0..0];
}

/// The date strings `$toDate` accepts, measured against mongod 8.3.7:
///
///   2020-01-02                    midnight UTC
///   2020-01-02T03:04:05           no zone means UTC
///   2020-01-02T03:04:05.678Z
///   2020-01-02T03:04:05+02:00     an offset is *subtracted* to reach UTC
///
/// Returns null for anything else, which the caller turns into 241.
fn parse_iso8601(str: []const u8) ?i64 {
    const num = struct {
        fn at(s: []const u8, off: usize, len: usize) ?i64 {
            if (off + len > s.len) return null;
            var acc: i64 = 0;
            for (s[off .. off + len]) |ch| {
                if (ch < '0' or ch > '9') return null;
                acc = acc * 10 + (ch - '0');
            }
            return acc;
        }
    }.at;
    if (str.len < 10 or str[4] != '-' or str[7] != '-') return null;
    const y = num(str, 0, 4) orelse return null;
    const mo = num(str, 5, 2) orelse return null;
    const d = num(str, 8, 2) orelse return null;
    if (mo < 1 or mo > 12 or d < 1 or d > 31) return null;
    var ms: i64 = days_from_civil(y, mo, d) * 86_400_000;
    if (str.len == 10) return ms;
    if (str[10] != 'T' and str[10] != ' ') return null;
    if (str.len < 19 or str[13] != ':' or str[16] != ':') return null;
    const h = num(str, 11, 2) orelse return null;
    const mi = num(str, 14, 2) orelse return null;
    const sec = num(str, 17, 2) orelse return null;
    if (h > 23 or mi > 59 or sec > 60) return null;
    ms += h * 3_600_000 + mi * 60_000 + sec * 1_000;
    var i: usize = 19;
    if (i < str.len and str[i] == '.') {
        i += 1;
        var digits: usize = 0;
        var frac: i64 = 0;
        while (i < str.len and str[i] >= '0' and str[i] <= '9') : (i += 1) {
            // Only the first three digits land in a BSON date; the rest are
            // read and dropped rather than making the string invalid.
            if (digits < 3) frac = frac * 10 + (str[i] - '0');
            digits += 1;
        }
        if (digits == 0) return null;
        while (digits < 3) : (digits += 1) frac *= 10;
        ms += frac;
    }
    if (i == str.len) return ms;
    if (str[i] == 'Z' or str[i] == 'z') return if (i + 1 == str.len) ms else null;
    if (str[i] != '+' and str[i] != '-') return null;
    const sign: i64 = if (str[i] == '-') 1 else -1;
    i += 1;
    const oh = num(str, i, 2) orelse return null;
    var om: i64 = 0;
    if (i + 2 < str.len) {
        const rest = str[i + 2 ..];
        if (rest.len == 3 and rest[0] == ':') {
            om = num(str, i + 3, 2) orelse return null;
        } else if (rest.len == 2) {
            om = num(str, i + 2, 2) orelse return null;
        } else return null;
    }
    return ms + sign * (oh * 3_600_000 + om * 60_000);
}

/// A time zone, as far as this server goes: **a fixed offset**.
///
/// mongod carries the IANA database and resolves `America/New_York` to -4 or -5
/// depending on the instant. This server does not ship a zone database, so a
/// named zone other than UTC is **refused** rather than silently treated as UTC
/// -- which would be a wrong answer of exactly the kind amendment A6 forbids,
/// and a quiet one: `$hour` would be off by hours with no sign of it.
///
/// The three offset spellings mongod accepts are all accepted here, measured:
/// `+02:00`, `+0200` and `+02`. `Z` is **not** one of them -- it is a zone
/// identifier nowhere in the database, and mongod refuses it.
const Tz = struct {
    minutes: i32 = 0,

    fn parse(name: []const u8) ?Tz {
        if (std.mem.eql(u8, name, "UTC") or std.mem.eql(u8, name, "GMT")) return .{};
        if (name.len < 3 or (name[0] != '+' and name[0] != '-')) return null;
        const sign: i32 = if (name[0] == '-') -1 else 1;
        const body = name[1..];
        const two = struct {
            fn at(s: []const u8, off: usize) ?i32 {
                if (off + 2 > s.len) return null;
                if (!std.ascii.isDigit(s[off]) or !std.ascii.isDigit(s[off + 1])) return null;
                return @as(i32, s[off] - '0') * 10 + @as(i32, s[off + 1] - '0');
            }
        }.at;
        const h = two(body, 0) orelse return null;
        var m: i32 = 0;
        if (body.len == 2) {
            // `+02`
        } else if (body.len == 4) {
            m = two(body, 2) orelse return null;
        } else if (body.len == 5 and body[2] == ':') {
            m = two(body, 3) orelse return null;
        } else return null;
        if (h > 23 or m > 59) return null;
        return .{ .minutes = sign * (h * 60 + m) };
    }

    /// The instant shifted into this zone, so the calendar helpers can read it
    /// as if it were UTC. Everything that formats or extracts goes through here.
    fn local(tz: Tz, ms: i64) i64 {
        return ms + @as(i64, tz.minutes) * 60_000;
    }

    fn utc(tz: Tz, local_ms: i64) i64 {
        return local_ms - @as(i64, tz.minutes) * 60_000;
    }
};

/// Days since the epoch to the day of the week, 0 = Sunday. 1970-01-01 was a
/// Thursday, which is where the 4 comes from.
fn day_of_week(days: i64) u8 {
    return @intCast(@mod(days + 4, 7));
}

/// ISO-8601 week numbering: the week containing the year's first Thursday is
/// week 1, and a date in early January can belong to the *previous* ISO year --
/// measured, 2021-01-01 is week 53 of 2020.
const IsoWeek = struct { year: i64, week: u8, day: u8 };

fn iso_week_of(days: i64) IsoWeek {
    // ISO counts Monday as 1 and Sunday as 7, where `day_of_week` counts Sunday
    // as 0.
    const dow = day_of_week(days);
    const iso_dow: i64 = if (dow == 0) 7 else dow;
    // The Thursday of this week decides which ISO year the week belongs to.
    const thursday = days - iso_dow + 4;
    const year = civil_from_days(thursday).y;
    const jan1 = days_from_civil(year, 1, 1);
    return .{
        .year = year,
        .week = @intCast(@divFloor(thursday - jan1, 7) + 1),
        .day = @intCast(iso_dow),
    };
}

/// `$week`: weeks start on Sunday and the days before the year's first Sunday
/// are week **0** -- measured, 2021-01-01 is week 0.
fn week_of_year(days: i64) u8 {
    const civil = civil_from_days(days);
    const doy = days - days_from_civil(civil.y, 1, 1);
    return @intCast(@divFloor(doy + 6 - @as(i64, day_of_week(days)), 7));
}

fn day_of_year(days: i64) u16 {
    const civil = civil_from_days(days);
    return @intCast(days - days_from_civil(civil.y, 1, 1) + 1);
}

/// The units `$dateAdd`, `$dateDiff` and `$dateTrunc` share.
const TimeUnit = enum {
    year,
    quarter,
    month,
    week,
    day,
    hour,
    minute,
    second,
    millisecond,

    fn parse(name: []const u8) ?TimeUnit {
        const table = .{
            .{ "year", TimeUnit.year },               .{ "quarter", TimeUnit.quarter },
            .{ "month", TimeUnit.month },             .{ "week", TimeUnit.week },
            .{ "day", TimeUnit.day },                 .{ "hour", TimeUnit.hour },
            .{ "minute", TimeUnit.minute },           .{ "second", TimeUnit.second },
            .{ "millisecond", TimeUnit.millisecond },
        };
        inline for (table) |e| {
            if (std.mem.eql(u8, name, e[0])) return e[1];
        }
        return null;
    }

    /// Milliseconds per unit, for the units that have a fixed length. Null for
    /// the calendar ones -- a month is not a number of milliseconds, which is
    /// the whole reason `$dateAdd` cannot be a multiplication.
    fn fixed_ms(u: TimeUnit) ?i64 {
        return switch (u) {
            .week => 7 * 86_400_000,
            .day => 86_400_000,
            .hour => 3_600_000,
            .minute => 60_000,
            .second => 1_000,
            .millisecond => 1,
            else => null,
        };
    }
};

/// Day names for `startOfWeek`, which `$dateTrunc` and `$dateDiff` both take.
fn start_of_week(name: []const u8) ?u8 {
    const table = .{
        .{ "sunday", @as(u8, 0) },    .{ "monday", @as(u8, 1) },   .{ "tuesday", @as(u8, 2) },
        .{ "wednesday", @as(u8, 3) }, .{ "thursday", @as(u8, 4) }, .{ "friday", @as(u8, 5) },
        .{ "saturday", @as(u8, 6) },
    };
    inline for (table) |e| {
        if (std.ascii.eqlIgnoreCase(name, e[0])) return e[1];
    }
    return null;
}

/// A `$convert` target. The name and the BSON type number both reach it,
/// because `to` accepts either -- measured, `{to: "int"}` and `{to: 16}` are the
/// same request.
///
/// Four targets are **refused rather than converted**, each for the same reason:
/// this server cannot produce the value. `decimal` needs decimal128 arithmetic
/// and a decimal is sixteen opaque bytes here; `array` and `object` are parsed
/// out of JSON by mongod 8.3.7, which needs a JSON reader this has no use for
/// elsewhere; `binData` needs a `format` argument that is its own small design.
/// A refusal is the honest answer -- see PLAN amendment A6 -- and PLAN §6 lists
/// them so the gap is written down rather than discovered.
const ConvertTo = enum {
    double,
    string,
    object,
    array,
    bin_data,
    object_id,
    bool,
    date,
    null,
    regex,
    int,
    timestamp,
    long,
    decimal,
    min_key,
    max_key,

    fn from_name(name: []const u8) ?ConvertTo {
        const table = .{
            .{ "double", ConvertTo.double },    .{ "string", ConvertTo.string },
            .{ "object", ConvertTo.object },    .{ "array", ConvertTo.array },
            .{ "binData", ConvertTo.bin_data }, .{ "objectId", ConvertTo.object_id },
            .{ "bool", ConvertTo.bool },        .{ "date", ConvertTo.date },
            .{ "null", ConvertTo.null },        .{ "regex", ConvertTo.regex },
            .{ "int", ConvertTo.int },          .{ "timestamp", ConvertTo.timestamp },
            .{ "long", ConvertTo.long },        .{ "decimal", ConvertTo.decimal },
            .{ "minKey", ConvertTo.min_key },   .{ "maxKey", ConvertTo.max_key },
        };
        inline for (table) |e| {
            if (std.mem.eql(u8, name, e[0])) return e[1];
        }
        return null;
    }

    fn from_number(n: i64) ?ConvertTo {
        return switch (n) {
            1 => .double,
            2 => .string,
            3 => .object,
            4 => .array,
            5 => .bin_data,
            7 => .object_id,
            8 => .bool,
            9 => .date,
            10 => .null,
            11 => .regex,
            16 => .int,
            17 => .timestamp,
            18 => .long,
            19 => .decimal,
            -1 => .min_key,
            127 => .max_key,
            else => null,
        };
    }

    fn text(to: ConvertTo) []const u8 {
        return switch (to) {
            .double => "double",
            .string => "string",
            .object => "object",
            .array => "array",
            .bin_data => "binData",
            .object_id => "objectId",
            .bool => "bool",
            .date => "date",
            .null => "null",
            .regex => "regex",
            .int => "int",
            .timestamp => "timestamp",
            .long => "long",
            .decimal => "decimal",
            .min_key => "minKey",
            .max_key => "maxKey",
        };
    }
};

/// Every conversion failure carries code 241 and the same nine words, and they
/// sit **in the middle**: "<reason> in $convert with no onError value: <detail>".
/// Getting that wrong put the phrase at the end of all fifteen sentences at
/// once, which is why it is built in one place from two parts.
fn convert_failed(ec: EvalCtx, reason: []const u8, detail: ?[]const u8) EvalError {
    if (detail) |d| {
        return expr_refuse(ec, 241, "{s} in $convert with no onError value: {s}", .{ reason, d });
    }
    return expr_refuse(ec, 241, "{s} in $convert with no onError value", .{reason});
}

/// A double as C++'s `operator<<` writes it: `%g` at the default precision of
/// six significant digits. Measured from the overflow message -- `1e11` is
/// "1e+11", `1234567890123` is "1.23457e+12" and `3e9` is "3e+09", so the
/// exponent is signed and at least two digits.
fn format_g6(gpa: std.mem.Allocator, x: f64) ![]const u8 {
    if (x == 0) return gpa.dupe(u8, "0");
    const exp: i32 = @intFromFloat(@floor(@log10(@abs(x))));
    if (exp >= -4 and exp < 6) {
        // The plain branch, where %g keeps six significant digits and drops a
        // trailing zero run.
        const digits: usize = @intCast(@max(0, 5 - exp));
        var buf: [64]u8 = undefined;
        const text = try std.fmt.bufPrint(&buf, "{d:.[1]}", .{ x, digits });
        return gpa.dupe(u8, trim_trailing_zeros(text));
    }
    var buf: [64]u8 = undefined;
    const text = try std.fmt.bufPrint(&buf, "{e:.5}", .{x});
    const at = std.mem.indexOfScalar(u8, text, 'e').?;
    const mantissa = trim_trailing_zeros(text[0..at]);
    const e = std.fmt.parseInt(i32, text[at + 1 ..], 10) catch 0;
    return std.fmt.allocPrint(gpa, "{s}e{c}{d:0>2}", .{ mantissa, @as(u8, if (e < 0) '-' else '+'), @abs(e) });
}

fn trim_trailing_zeros(text: []const u8) []const u8 {
    if (std.mem.indexOfScalar(u8, text, '.') == null) return text;
    var end = text.len;
    while (end > 0 and text[end - 1] == '0') end -= 1;
    if (end > 0 and text[end - 1] == '.') end -= 1;
    return text[0..end];
}

fn unsupported_conversion(ec: EvalCtx, from: bson.Value, to: ConvertTo) EvalError {
    return convert_failed(ec, try std.fmt.allocPrint(
        ec.arena,
        "Unsupported conversion from {s} to {s}",
        .{ from.type_name(), to.text() },
    ), null);
}

/// Parse a number out of a string the way `$convert` does: **strictly**.
/// Measured -- `" 42"` and `"2.5"` to an int are both "Did not consume whole
/// string.", `""` is "No digits", a `0x` prefix has a sentence of its own, and
/// `"+42"` is fine.
fn convert_parse_int(ec: EvalCtx, str: []const u8, to: ConvertTo) EvalError!i64 {
    // The empty string has its own tail -- "No digits" rather than "Did not
    // consume whole string." -- so it cannot go through the parser below.
    if (str.len == 0) return convert_failed(ec, "Failed to parse number ''", "No digits");
    if (std.mem.startsWith(u8, str, "0x") or std.mem.startsWith(u8, str, "0X") or
        std.mem.startsWith(u8, str, "-0x") or std.mem.startsWith(u8, str, "+0x"))
    {
        return convert_failed(ec, "Illegal hexadecimal input", str);
    }
    const parsed = std.fmt.parseInt(i64, str, 10) catch |err| switch (err) {
        error.Overflow => return overflow_refusal(ec, std.fmt.parseFloat(f64, str) catch 0),
        error.InvalidCharacter => return convert_failed(
            ec,
            try std.fmt.allocPrint(ec.arena, "Failed to parse number '{s}'", .{str}),
            "Did not consume whole string.",
        ),
    };
    if (to == .int and (parsed > std.math.maxInt(i32) or parsed < std.math.minInt(i32))) {
        return overflow_refusal(ec, @floatFromInt(parsed));
    }
    return parsed;
}

/// The overflow refusal names the offending value **as a double**, whichever
/// type it arrived as: `$toInt` of the long 99999999999 says "1e+11".
fn overflow_refusal(ec: EvalCtx, x: f64) EvalError {
    return convert_failed(ec, "Conversion would overflow target type", format_g6(ec.arena, x) catch "");
}

/// An integral target reached from a double: NaN, infinity and out-of-range each
/// have their own sentence, and only the double one renders the value.
fn convert_double_to_int(ec: EvalCtx, x: f64, to: ConvertTo) EvalError!i64 {
    if (std.math.isNan(x)) return convert_failed(ec, "Attempt to convert NaN value to integer type", null);
    if (std.math.isInf(x)) return convert_failed(ec, "Attempt to convert infinity value to integer type", null);
    const limit: f64 = if (to == .int) 2147483648.0 else 9223372036854775808.0;
    if (@trunc(x) >= limit or @trunc(x) < -limit) return overflow_refusal(ec, x);
    return @intFromFloat(@trunc(x));
}

/// The whole conversion matrix, in one place, because `$convert` and the nine
/// `$to*` shorthands are the same operation with a different way of naming the
/// target.
fn convert_value(ec: EvalCtx, v: bson.Value, to: ConvertTo) EvalError!bson.Value {
    switch (to) {
        // The four this server does not produce. Refused with a sentence that
        // says so rather than with mongod's, because mongod *can* do these and
        // answering in its words would claim we had.
        .decimal, .array, .object, .bin_data => return expr_refuse(
            ec,
            241,
            "converting to {s} is not implemented by this server; the conversion is refused rather than approximated",
            .{to.text()},
        ),
        .regex, .null, .min_key, .max_key, .timestamp => return unsupported_conversion(ec, v, to),
        .bool => {
            // Every value except a numeric zero is true -- including the empty
            // string, which is the one most likely to be assumed otherwise.
            return bson.Value{ .bool = switch (v) {
                .double => |x| x != 0,
                .int32 => |x| x != 0,
                .int64 => |x| x != 0,
                .bool => |x| x,
                else => true,
            } };
        },
        .string => {
            var buf: [64]u8 = undefined;
            const text: []const u8 = switch (v) {
                .string => |x| return bson.Value{ .string = x },
                .int32 => |x| try std.fmt.allocPrint(ec.arena, "{d}", .{x}),
                .int64 => |x| try std.fmt.allocPrint(ec.arena, "{d}", .{x}),
                .double => |x| try format_double(ec.arena, x),
                .bool => |x| if (x) "true" else "false",
                .datetime => |ms| try ec.arena.dupe(u8, format_iso8601(ms, &buf)),
                .object_id => |oid| try std.fmt.allocPrint(ec.arena, "{x}", .{oid}),
                // Two more that reach a string, and each writes itself the way
                // the shell does rather than the way BSON stores it.
                .regex => |re| try std.fmt.allocPrint(ec.arena, "/{s}/{s}", .{ re.pattern, re.options }),
                .timestamp => |ts| try std.fmt.allocPrint(ec.arena, "Timestamp({d}, {d})", .{ ts >> 32, @as(u32, @truncate(ts)) }),
                else => return unsupported_conversion(ec, v, to),
            };
            return bson.Value{ .string = text };
        },
        .int, .long => {
            const n: i64 = switch (v) {
                .int32 => |x| x,
                .int64 => |x| x,
                .double => |x| try convert_double_to_int(ec, x, to),
                .bool => |x| @intFromBool(x),
                .string => |str| try convert_parse_int(ec, str, to),
                // A date reaches a long and a double but *not* an int --
                // measured, and the asymmetry is mongod's, not an oversight.
                .datetime => |ms| if (to == .long) ms else return unsupported_conversion(ec, v, to),
                else => return unsupported_conversion(ec, v, to),
            };
            if (to == .int) {
                if (n > std.math.maxInt(i32) or n < std.math.minInt(i32)) {
                    return overflow_refusal(ec, @floatFromInt(n));
                }
                return bson.Value{ .int32 = @intCast(n) };
            }
            return bson.Value{ .int64 = n };
        },
        .double => {
            return bson.Value{ .double = switch (v) {
                .double => |x| x,
                .int32 => |x| @floatFromInt(x),
                .int64 => |x| @floatFromInt(x),
                .bool => |x| @floatFromInt(@intFromBool(x)),
                .datetime => |ms| @floatFromInt(ms),
                .string => |str| std.fmt.parseFloat(f64, str) catch
                    return convert_failed(ec, try std.fmt.allocPrint(ec.arena, "Failed to parse number '{s}'", .{str}), "Invalid number"),
                else => return unsupported_conversion(ec, v, to),
            } };
        },
        .date => {
            switch (v) {
                .datetime => return v,
                .int64 => |ms| return bson.Value{ .datetime = ms },
                .double => |x| return bson.Value{ .datetime = @intFromFloat(@trunc(x)) },
                // An ObjectId's first four bytes are its timestamp in seconds.
                .object_id => |oid| {
                    const secs = std.mem.readInt(u32, oid[0..4], .big);
                    return bson.Value{ .datetime = @as(i64, secs) * 1000 };
                },
                .timestamp => |ts| return bson.Value{ .datetime = @as(i64, @intCast(ts >> 32)) * 1000 },
                .string => |str| return bson.Value{ .datetime = parse_iso8601(str) orelse
                    return expr_refuse(ec, 241, "an incomplete date/time string has been found, with elements missing: \"{s}\"", .{str}) },
                // An int32 is *not* accepted where an int64 is, which is the
                // second place this matrix is asymmetric on width.
                else => return unsupported_conversion(ec, v, to),
            }
        },
        .object_id => {
            const str = switch (v) {
                .object_id => return v,
                .string => |x| x,
                else => return unsupported_conversion(ec, v, to),
            };
            if (str.len != 24) {
                return convert_failed(
                    ec,
                    try std.fmt.allocPrint(ec.arena, "Failed to parse objectId '{s}'", .{str}),
                    try std.fmt.allocPrint(ec.arena, "Invalid string length for parsing to OID, expected 24 but found {d}", .{str.len}),
                );
            }
            var oid: [12]u8 = undefined;
            for (0..12) |i| {
                const hi = hex_nibble(str[i * 2]) orelse return bad_oid_char(ec, str, str[i * 2]);
                const lo = hex_nibble(str[i * 2 + 1]) orelse return bad_oid_char(ec, str, str[i * 2 + 1]);
                oid[i] = hi * 16 + lo;
            }
            return bson.Value{ .object_id = oid };
        },
    }
}

fn bad_oid_char(ec: EvalCtx, str: []const u8, c: u8) EvalError {
    return convert_failed(
        ec,
        try std.fmt.allocPrint(ec.arena, "Failed to parse objectId '{s}'", .{str}),
        try std.fmt.allocPrint(ec.arena, "Invalid character found in hex string: {c}", .{c}),
    );
}

fn hex_nibble(c: u8) ?u8 {
    return switch (c) {
        '0'...'9' => c - '0',
        'a'...'f' => c - 'a' + 10,
        'A'...'F' => c - 'A' + 10,
        else => null,
    };
}

/// A double as `$toString` writes it: the shortest text that reads back to the
/// same value, and an integral double without a `.0` -- measured, `2.5` is
/// "2.5" and a whole `7` is "7".
fn format_double(gpa: std.mem.Allocator, x: f64) ![]const u8 {
    if (x == @trunc(x) and @abs(x) < 1e15) {
        return std.fmt.allocPrint(gpa, "{d}", .{@as(i64, @intFromFloat(x))});
    }
    return std.fmt.allocPrint(gpa, "{d}", .{x});
}

/// A number as the arithmetic operators carry it.
///
/// The three BSON numeric types are a *tower*: int32 widens to int64 widens to
/// double, and mongod returns the narrowest type that held every operand --
/// except where the result does not fit, which **widens one more step rather
/// than failing**. Measured: `int32max + 1` is a *long*, `int64max + 1` is a
/// *double*, and neither is an error.
///
/// This replaced an accumulator that was an `f64` throughout. That was wrong in
/// two directions at once: `{$divide: [6, 3]}` came back int32 where mongod
/// answers double, and `{$add: [<two large longs>]}` lost the low bits of a
/// value both servers can represent exactly.
///
/// `decimal128` is deliberately absent. mongod computes with it and lets it
/// infect the result type; this server stores it as sixteen opaque bytes and has
/// no arithmetic for it, so a decimal operand is **refused** rather than
/// silently read as something else. PLAN §6 records the divergence.
const Num = union(enum) {
    int32: i32,
    int64: i64,
    double: f64,

    fn from(v: bson.Value) ?Num {
        return switch (v) {
            .int32 => |x| .{ .int32 = x },
            .int64 => |x| .{ .int64 = x },
            .double => |x| .{ .double = x },
            else => null,
        };
    }

    fn f(n: Num) f64 {
        return switch (n) {
            .int32 => |x| @floatFromInt(x),
            .int64 => |x| @floatFromInt(x),
            .double => |x| x,
        };
    }

    fn is_double(n: Num) bool {
        return n == .double;
    }

    fn i(n: Num) i64 {
        return switch (n) {
            .int32 => |x| x,
            .int64 => |x| x,
            .double => unreachable,
        };
    }

    fn value(n: Num) bson.Value {
        return switch (n) {
            .int32 => |x| .{ .int32 = x },
            .int64 => |x| .{ .int64 = x },
            .double => |x| .{ .double = x },
        };
    }

    /// An integral result, narrowed to the type the operands justify: int32
    /// only when both were int32 *and* it still fits, int64 otherwise.
    fn integral(x: i64, both_narrow: bool) Num {
        if (both_narrow and x >= std.math.minInt(i32) and x <= std.math.maxInt(i32)) {
            return .{ .int32 = @intCast(x) };
        }
        return .{ .int64 = x };
    }
};

const NumOp = enum { add, sub, mul };

fn num_binop(a: Num, b: Num, op: NumOp) Num {
    if (a.is_double() or b.is_double()) {
        const x = a.f();
        const y = b.f();
        return .{ .double = switch (op) {
            .add => x + y,
            .sub => x - y,
            .mul => x * y,
        } };
    }
    const narrow = a == .int32 and b == .int32;
    const r = switch (op) {
        .add => @addWithOverflow(a.i(), b.i()),
        .sub => @subWithOverflow(a.i(), b.i()),
        .mul => @mulWithOverflow(a.i(), b.i()),
    };
    // Past int64 the answer becomes a double rather than an error -- measured,
    // and the reason this is not a checked arithmetic error.
    if (r[1] != 0) return .{ .double = switch (op) {
        .add => a.f() + b.f(),
        .sub => a.f() - b.f(),
        .mul => a.f() * b.f(),
    } };
    return Num.integral(r[0], narrow);
}

/// Half-to-even, which is what `$round` does and what neither `@round` nor a
/// `+0.5` truncation gives: measured, 3.5 rounds to 4 and **2.5 rounds to 2**.
fn round_half_even(x: f64) f64 {
    const down = @floor(x);
    const frac = x - down;
    if (frac > 0.5) return down + 1;
    if (frac < 0.5) return down;
    return if (@rem(down, 2) == 0) down else down + 1;
}

fn eval_arithmetic(ec: EvalCtx, o: Operator) EvalError!?bson.Value {
    // `$add` and `$multiply` are variadic and check each operand as they go;
    // `$subtract`, `$divide` and `$mod` are binary and name *both* types in
    // their refusals, so they must read both before judging either.
    if (o.kind == .add or o.kind == .multiply) {
        // No operands at all is the identity, not an error: measured, `{$add:
        // []}` is 0 and `{$multiply: []}` is 1.
        var acc: Num = if (o.kind == .multiply) .{ .int32 = 1 } else .{ .int32 = 0 };
        var date: ?i64 = null;
        for (o.args) |arg| {
            const v = try eval_expr(ec, arg);
            const present = v orelse return bson.Value.null;
            if (present == .null) return bson.Value.null;
            if (present == .datetime) {
                if (o.kind == .multiply) return type_refuse(ec, o.kind, 14, "$multiply only supports numeric types, not date", .{});
                // One date and any number of numbers is a date shifted by their
                // sum; two dates is 16612 rather than a number twice as large.
                if (date != null) return expr_refuse(ec, 16612, "only one date allowed in an $add expression", .{});
                date = present.datetime;
                continue;
            }
            const n = Num.from(present) orelse return type_refuse(
                ec,
                o.kind,
                14,
                "{s} only supports numeric{s} types, not {s}",
                .{ if (o.kind == .add) "$add" else "$multiply", if (o.kind == .add) " or date" else "", present.type_name() },
            );
            acc = num_binop(acc, n, if (o.kind == .add) .add else .mul);
        }
        if (date) |ms| return bson.Value{ .datetime = ms + @as(i64, @intFromFloat(acc.f())) };
        return acc.value();
    }

    const a_v = try eval_expr(ec, o.args[0]);
    const b_v = try eval_expr(ec, o.args[1]);
    if (a_v == null or b_v == null) return bson.Value.null;
    const a = a_v.?;
    const b = b_v.?;
    if (a == .null or b == .null) return bson.Value.null;

    if (o.kind == .subtract) {
        // Three legal shapes, and the fourth -- a number minus a date -- is the
        // one that reads as a mistake. `date - date` is the elapsed
        // milliseconds as a *long*, which is why it is not run through `Num`.
        if (a == .datetime and b == .datetime) return bson.Value{ .int64 = a.datetime - b.datetime };
        if (a == .datetime) {
            const n = Num.from(b) orelse return subtract_refusal(ec, a, b);
            return bson.Value{ .datetime = a.datetime - @as(i64, @intFromFloat(n.f())) };
        }
        const x = Num.from(a) orelse return subtract_refusal(ec, a, b);
        const y = Num.from(b) orelse return subtract_refusal(ec, a, b);
        return num_binop(x, y, .sub).value();
    }

    const code: i32 = if (o.kind == .divide) 14 else 16611;
    const x = Num.from(a) orelse return pair_refusal(ec, o.kind, code, a, b);
    const y = Num.from(b) orelse return pair_refusal(ec, o.kind, code, a, b);
    if (o.kind == .divide) {
        // `$divide` is the one arithmetic operator whose answer is **always a
        // double**, even where the division is exact: measured, `{$divide: [6,
        // 3]}` is `2.0` and not `2`. The old implementation ran every result
        // through the accumulator's int-if-integral rule and got this wrong.
        if (y.f() == 0) return expr_refuse(ec, if (ec.grouped) 4848401 else 2, "can't $divide by zero", .{});
        return bson.Value{ .double = x.f() / y.f() };
    }
    if (y.f() == 0) return expr_refuse(ec, if (ec.grouped) 4848403 else 16610, "can't $mod by zero", .{});
    if (x.is_double() or y.is_double()) return bson.Value{ .double = @rem(x.f(), y.f()) };
    // Truncated toward zero, so `-7 % 3` is -1 -- which is what `@rem` gives
    // and what mongod answers; `@mod` would give 2.
    return Num.integral(@rem(x.i(), y.i()), x == .int32 and y == .int32).value();
}

/// `$subtract`'s refusal names both types and reads as a sentence: "can't
/// $subtract string from int". The order is *operand two from operand one*.
fn subtract_refusal(ec: EvalCtx, a: bson.Value, b: bson.Value) EvalError {
    return type_refuse(ec, .subtract, 14, "can't $subtract {s} from {s}", .{ b.type_name(), a.type_name() });
}

/// `$divide` and `$mod` name both types in a list rather than a sentence, and
/// they name them even when only one is at fault.
fn pair_refusal(ec: EvalCtx, kind: OpKind, code: i32, a: bson.Value, b: bson.Value) EvalError {
    return type_refuse(ec, kind, code, "{s} only supports numeric types, not {s} and {s}", .{
        if (kind == .divide) "$divide" else "$mod",
        a.type_name(),
        b.type_name(),
    });
}

/// A running total as MongoDB reports it: an integral value inside int32 range
/// comes back an int32, anything else a double. The count fast path in
/// `cmd_aggregate` mirrors this exactly, and a divergence between them would
/// make `countDocuments` disagree with the pipeline it is a shortcut for.
fn numeric_value(x: f64) bson.Value {
    if (x == @floor(x) and x <= 2_147_483_647 and x >= -2_147_483_648) {
        return .{ .int32 = @intFromFloat(x) };
    }
    return .{ .double = x };
}

/// The accumulators this server implements. Every one of them takes a single
/// value per document -- a path or a constant -- so none of them needs the
/// expression evaluator, which is why they land before it rather than after:
/// the corpus said nine of its ten failures were reachable without one.
const AccKind = enum { sum, avg, min, max, first, last, push, add_to_set, count };

fn acc_kind(name: []const u8) ?AccKind {
    const table = .{
        .{ "$sum", AccKind.sum },     .{ "$avg", AccKind.avg },
        .{ "$min", AccKind.min },     .{ "$max", AccKind.max },
        .{ "$first", AccKind.first }, .{ "$last", AccKind.last },
        .{ "$push", AccKind.push },   .{ "$addToSet", AccKind.add_to_set },
        .{ "$count", AccKind.count },
    };
    inline for (table) |e| {
        if (std.mem.eql(u8, name, e[0])) return e[1];
    }
    return null;
}

/// One output field of a `$group`, with its argument already classified.
const Accumulator = struct {
    key: []const u8,
    kind: AccKind,
    arg: Expr,
};

/// What one accumulator has seen of one group so far.
///
/// One struct rather than a union: the fields are small, the branches are
/// per-kind anyway, and a union would need a tag test at every site that a
/// switch on `kind` already makes.
const AccState = struct {
    /// `$sum`'s running total, and `$avg`'s numerator.
    total: f64 = 0,
    /// Documents seen for `$count`; *numeric values* seen for `$avg`, which is
    /// what makes `$avg` ignore the non-numbers rather than average them in as
    /// zeroes.
    n: u64 = 0,
    /// `$min`/`$max`/`$first`/`$last`. Null means nothing qualified, which is
    /// the answer mongod gives for all four.
    value: ?bson.Value = null,
    /// `$push` and `$addToSet`.
    items: std.ArrayListUnmanaged(bson.Value) = .empty,
};

/// Minimal $group: `_id` of a constant or "$field", and `$sum` accumulators
/// over the same. Everything else is refused rather than answered.
/// A terminal array contributes its elements *as well as* itself, which is the
/// multikey equality this engine already applies to filters -- and measured for
/// `$lookup`: a document whose `localField` is `["a", "b"]` joins to the foreign
/// documents for `a` and for `b`, and one whose field is the array itself would
/// still join to a foreign array equal to it.
///
/// Without it the array is compared whole and matches nothing, which is a join
/// that silently returns fewer documents than it should -- the shape of wrongness
/// this repository refuses.
fn expand_arrays(arena: std.mem.Allocator, values: *std.ArrayListUnmanaged(bson.Value)) !void {
    const original = values.items.len;
    var i: usize = 0;
    while (i < original) : (i += 1) {
        switch (values.items[i]) {
            .array => |elems| for (elems) |e| try values.append(arena, e),
            else => {},
        }
    }
}

/// `$lookup`, equality form. Null on a refusal already written.
///
/// The foreign collection is already locked: `cmd_aggregate` took every
/// collection the pipeline names as one ordered set before any document was
/// read, which is the whole reason this stage waited for that machinery.
fn run_lookup(
    ctx: *Context,
    reply: *wire.Reply,
    db_name: []const u8,
    spec: []const bson.Pair,
    input: []const *const bson.Document,
) !?[]const *const bson.Document {
    const arena = reply.arena_alloc();
    var from: ?[]const u8 = null;
    var local: ?[]const u8 = null;
    var foreign: ?[]const u8 = null;
    var as_path: ?[]const u8 = null;
    for (spec) |pair| {
        const which = pair.key;
        if (std.mem.eql(u8, which, "from")) {
            from = str_arg(pair.value) orelse {
                const text = try std.fmt.allocPrint(
                    arena,
                    "$lookup 'from' field must be a string, but found {s}",
                    .{pair.value.type_name()},
                );
                try reply.put_error(@intFromEnum(ErrorCode.failed_to_parse), "FailedToParse", text);
                return null;
            };
        } else if (std.mem.eql(u8, which, "localField")) {
            local = str_arg(pair.value);
        } else if (std.mem.eql(u8, which, "foreignField")) {
            foreign = str_arg(pair.value);
        } else if (std.mem.eql(u8, which, "as")) {
            as_path = str_arg(pair.value);
        } else if (std.mem.eql(u8, which, "pipeline") or std.mem.eql(u8, which, "let")) {
            // A sub-pipeline per input document, which this does not do. Refused
            // rather than ignored: a lookup whose `pipeline` was dropped joins on
            // everything and answers a longer array than was asked for.
            try bad_value(
                reply,
                "$lookup with a 'pipeline' is not implemented by this server; the equality form " ++
                    "(localField/foreignField) is. It is refused rather than ignored, because a " ++
                    "dropped pipeline joins more documents than the client asked for.",
            );
            return null;
        } else {
            const text = try std.fmt.allocPrint(
                arena,
                "BSON field '$lookup.{s}' is an unknown field.",
                .{which},
            );
            try reply.put_error(@intFromEnum(ErrorCode.idl_unknown_field), "IDLUnknownField", text);
            return null;
        }
    }
    // Measured: a missing `from` complains about `pipeline`, a missing `as` is the
    // IDL's, and one of localField/foreignField without the other is its own
    // sentence.
    const from_name = from orelse {
        try reply.put_error(
            @intFromEnum(ErrorCode.failed_to_parse),
            "FailedToParse",
            "must specify 'pipeline' when 'from' is empty",
        );
        return null;
    };
    const as_name = as_path orelse {
        try missing_required_field(reply, "$lookup", "as");
        return null;
    };
    if ((local == null) != (foreign == null)) {
        try reply.put_error(
            @intFromEnum(ErrorCode.failed_to_parse),
            "FailedToParse",
            "$lookup requires both or neither of 'localField' and 'foreignField' to be specified",
        );
        return null;
    }
    const local_path = local orelse "_id";
    const foreign_path = foreign orelse "_id";

    // A collection that does not exist joins to nothing, which is mongod's
    // answer -- an empty array rather than an error.
    const foreign_coll = ctx.engine.get_collection(db_name, from_name);
    var out: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    for (input) |doc| {
        var matched: std.ArrayListUnmanaged(bson.Value) = .empty;
        if (foreign_coll) |fc| {
            // The values on the left, which is where the array semantics live: an
            // array `localField` matches on *any* element, and a path that is not
            // there at all contributes `null` -- so a missing local field joins to
            // foreign nulls, measured.
            var locals: std.ArrayListUnmanaged(bson.Value) = .empty;
            try query.collect_values(arena, doc.pairs, local_path, &locals, 0);
            try expand_arrays(arena, &locals);
            if (locals.items.len == 0) try locals.append(arena, .null);

            var it = fc.id_index.iter();
            while (it.next()) |e| {
                const bytes = fc.doc_bytes(e.off);
                var theirs: std.ArrayListUnmanaged(bson.Value) = .empty;
                try query.collect_values_bytes(arena, bytes, foreign_path, &theirs, 0);
                try expand_arrays(arena, &theirs);
                if (theirs.items.len == 0) try theirs.append(arena, .null);
                const hit = blk: {
                    for (locals.items) |l| {
                        for (theirs.items) |r| {
                            if (bson.compare(l, r) == .eq) break :blk true;
                        }
                    }
                    break :blk false;
                };
                if (!hit) continue;
                try matched.append(arena, .{ .doc = (try bson.Document.parse(arena, bytes)).pairs });
            }
        }
        // `as` overwrites, and may be dotted -- both measured. Applied as a
        // `$set` rather than by hand, so a dotted `as` builds exactly the shape
        // `$set` builds and there is one implementation of that walk rather than
        // two that drift.
        const joined = try clone_doc(reply, doc);
        const set_pairs = try arena.alloc(bson.Pair, 1);
        set_pairs[0] = .{ .key = as_name, .value = .{ .array = matched.items } };
        const setter = try arena.alloc(bson.Pair, 1);
        setter[0] = .{ .key = "$set", .value = .{ .doc = set_pairs } };
        update.apply(joined, &.{ .arena = undefined, .pairs = setter }, .{}) catch {
            try bad_value(reply, "$lookup could not write its result at the 'as' path");
            return null;
        };
        try out.append(arena, joined);
    }
    return out.items;
}

/// One `$facet` sub-pipeline, run over documents the outer pipeline has already
/// materialized. Null on a refusal already written.
///
/// **A small runner rather than a recursive call into the walk**, and the reason
/// is worth stating: the outer walk owns a stream that may be slab offsets, a
/// `$match` push-down, a transaction's merged view and a cursor's resume point,
/// none of which a sub-pipeline has or needs. What a facet needs is a list of
/// documents and the stages that reshape one -- which are exactly the pieces the
/// walk already factors out (`compile_rewrite`, `run_group`, `sort_docs`), so
/// this shares those and not the bookkeeping around them.
///
/// Everything it does not implement is refused, never ignored: a facet whose
/// stage was dropped answers a plausible list that is not the one asked for.
fn run_facet_pipeline(
    ctx: *Context,
    reply: *wire.Reply,
    coll: ?*Collection,
    stages: []const bson.Value,
    input: []const *const bson.Document,
) !?[]const *const bson.Document {
    const arena = reply.arena_alloc();
    var docs: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    try docs.appendSlice(arena, input);

    for (stages) |stage_v| {
        const stage = switch (stage_v) {
            .doc => |d| d,
            else => {
                try bad_value(reply, "pipeline stages must be documents");
                return null;
            },
        };
        if (stage.len == 0) continue;
        const name = stage[0].key;
        if (std.mem.eql(u8, name, "$match")) {
            var filter = doc_arg(stage[0].value) orelse {
                try bad_value(reply, "$match requires a document");
                return null;
            };
            if (try refuse_filter_ctx(ctx, reply, &filter)) return null;
            var kept: std.ArrayListUnmanaged(*const bson.Document) = .empty;
            for (docs.items) |d| {
                if (try doc_matches_tree(ctx, filter, d)) {
                    try kept.append(arena, d);
                }
            }
            docs = kept;
        } else if (std.mem.eql(u8, name, "$sort")) {
            const keys = try parse_sort_keys(reply, stage[0].value);
            if (keys.len > 0) try query.sort_docs(arena, docs.items, keys);
        } else if (std.mem.eql(u8, name, "$skip")) {
            const n: usize = @intCast(@max(0, int_value(stage[0].value) orelse 0));
            docs.items = docs.items[@min(n, docs.items.len)..];
        } else if (std.mem.eql(u8, name, "$limit")) {
            const n: usize = @intCast(@max(0, int_value(stage[0].value) orelse 0));
            docs.items = docs.items[0..@min(n, docs.items.len)];
        } else if (std.mem.eql(u8, name, "$count")) {
            const field = switch (stage[0].value) {
                .string => |v| v,
                else => {
                    try bad_value(reply, "$count requires a string");
                    return null;
                },
            };
            // `$count` of nothing is *nothing*, not zero -- the same rule the
            // outer walk follows, because a count is a group and no documents
            // make no groups.
            var out: std.ArrayListUnmanaged(*const bson.Document) = .empty;
            if (docs.items.len > 0) {
                const pairs = try arena.alloc(bson.Pair, 1);
                pairs[0] = .{ .key = try arena.dupe(u8, field), .value = number_value(docs.items.len) };
                try out.append(arena, try doc_from_pairs(arena, pairs));
            }
            docs = out;
        } else if (std.mem.eql(u8, name, "$group")) {
            const gp = doc_arg(stage[0].value) orelse {
                try bad_value(reply, "$group requires a document");
                return null;
            };
            const grouped = try run_group(ctx, reply, coll, gp, .{ .docs = docs.items }) orelse return null;
            docs = .empty;
            try docs.appendSlice(arena, grouped.items);
        } else if (std.mem.eql(u8, name, "$addFields") or std.mem.eql(u8, name, "$set") or
            std.mem.eql(u8, name, "$unset") or std.mem.eql(u8, name, "$replaceRoot") or
            std.mem.eql(u8, name, "$replaceWith") or std.mem.eql(u8, name, "$unwind") or
            std.mem.eql(u8, name, "$project"))
        {
            const rewrite = try compile_rewrite(ctx, reply, arena, name, stage[0].value) orelse return null;
            var built: std.ArrayListUnmanaged(*const bson.Document) = .empty;
            for (docs.items, 0..) |d, i| {
                const ec: EvalCtx = .{ .arena = arena, .coll = coll, .src = .{ .docs = docs.items }, .i = i, .diag = &ctx.expr_diag };
                apply_rewrite(ec, rewrite, d, &built, ctx.gpa) catch |err| {
                    try report_eval(ctx, reply, err);
                    return null;
                };
            }
            docs = built;
        } else if (std.mem.eql(u8, name, "$facet") or std.mem.eql(u8, name, "$out") or
            std.mem.eql(u8, name, "$merge"))
        {
            // mongod's sentence, measured: these three are refused *for being
            // inside a facet* rather than for being unknown.
            const text = try std.fmt.allocPrint(
                arena,
                "{s} is not allowed to be used within a $facet stage",
                .{name},
            );
            try reply.put_error(
                @intFromEnum(ErrorCode.location_not_allowed_in_facet),
                "Location40600",
                text,
            );
            return null;
        } else {
            const text = try std.fmt.allocPrint(
                arena,
                "Unrecognized pipeline stage name: '{s}'",
                .{name},
            );
            try reply.put_error(
                @intFromEnum(ErrorCode.location_unrecognized_stage),
                "Location40324",
                text,
            );
            return null;
        }
    }
    return docs.items;
}

fn run_group(
    ctx: *Context,
    reply: *wire.Reply,
    coll: ?*Collection,
    group_pairs: []const bson.Pair,
    src: Stream,
) !?std.ArrayListUnmanaged(*const bson.Document) {
    const arena = reply.arena_alloc();
    const id_expr = bson.get_pair(group_pairs, "_id") orelse {
        try reply.put_error(
            @intFromEnum(ErrorCode.location_group_needs_id),
            "Location15955",
            "a group specification must include an _id",
        );
        return null;
    };
    const id_class = (try compile_expr(reply, arena, id_expr, "the _id of a $group", &.{})) orelse return null;

    // Every accumulator is validated before a single document is read, so a
    // pipeline that cannot be answered is refused rather than half-answered.
    var accs: std.ArrayListUnmanaged(Accumulator) = .empty;
    defer accs.deinit(arena);
    for (group_pairs) |p| {
        if (std.mem.eql(u8, p.key, "_id")) continue;
        const spec = switch (p.value) {
            .doc => |d| d,
            else => {
                const detail = try std.fmt.allocPrint(
                    arena,
                    "The field '{s}' must be an accumulator object",
                    .{p.key},
                );
                try reply.put_error(@intFromEnum(ErrorCode.location_accumulator_not_object), "Location40234", detail);
                return null;
            },
        };
        if (spec.len != 1) {
            const detail = try std.fmt.allocPrint(
                arena,
                "The field '{s}' must specify one accumulator",
                .{p.key},
            );
            try reply.put_error(@intFromEnum(ErrorCode.location_one_accumulator), "Location40238", detail);
            return null;
        }
        const kind = acc_kind(spec[0].key) orelse {
            // Still the honest answer for the ones that remain unimplemented --
            // `$stdDevPop`, `$mergeObjects`, `$top` -- reported with MongoDB's
            // own code for "no such operator". See the note on the codes.
            const detail = try std.fmt.allocPrint(
                arena,
                "unknown group operator '{s}'",
                .{spec[0].key},
            );
            try reply.put_error(@intFromEnum(ErrorCode.location_unknown_group_operator), "Location15952", detail);
            return null;
        };
        // `$count` takes `{}` and nothing else, so it never reaches the
        // expression classifier -- an empty document is exactly what that
        // refuses.
        const arg: Expr = if (kind == .count)
            .{ .constant = .null }
        else blk: {
            const what = try std.fmt.allocPrint(arena, "the argument of '{s}'", .{p.key});
            break :blk (try compile_expr(reply, arena, spec[0].value, what, &.{})) orelse return null;
        };
        try accs.append(arena, .{ .key = p.key, .kind = kind, .arg = arg });
    }

    const Group = struct {
        id_value: bson.Value,
        states: []AccState,
    };
    var groups: std.StringHashMapUnmanaged(Group) = .empty;
    defer groups.deinit(ctx.gpa);
    // StringHashMapUnmanaged does not copy keys; keep them alive until done.
    var keys_owned: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (keys_owned.items) |k| ctx.gpa.free(k);
        keys_owned.deinit(ctx.gpa);
    }

    var id_key_buf: std.ArrayListUnmanaged(u8) = .empty;
    defer id_key_buf.deinit(ctx.gpa);
    // Byte-walk materializations (nested group keys) live here.
    var walk_arena = std.heap.ArenaAllocator.init(ctx.gpa);
    defer walk_arena.deinit();
    var i: usize = 0;
    while (i < src.len()) : (i += 1) {
        // `grouped`: this is the one evaluator call inside a `$group`, so it is
        // the one that answers in the slot-based engine's terms. See
        // `sbe_type_error` for what that changes and what it does not.
        const ec: EvalCtx = .{ .arena = walk_arena.allocator(), .coll = coll, .src = src, .i = i, .diag = &ctx.expr_diag, .grouped = true };
        const id_value: bson.Value = (eval_expr(ec, id_class) catch |err| {
            try report_eval(ctx, reply, err);
            return null;
        }) orelse .null;
        id_key_buf.clearRetainingCapacity();
        try bson.write_value(id_value, ctx.gpa, &id_key_buf);

        const gop = try groups.getOrPut(ctx.gpa, id_key_buf.items);
        if (!gop.found_existing) {
            // Only a new group needs an owned copy of the key; the map
            // borrows it, so keys_owned keeps it alive until we are done.
            const key = try ctx.gpa.dupe(u8, id_key_buf.items);
            try keys_owned.append(ctx.gpa, key);
            gop.key_ptr.* = key;
            const states = try ctx.gpa.alloc(AccState, accs.items.len);
            @memset(states, .{});
            gop.value_ptr.* = .{ .id_value = id_value, .states = states };
        }
        for (accs.items, 0..) |acc, a| {
            const st = &gop.value_ptr.states[a];
            if (acc.kind == .count) {
                st.n += 1;
                continue;
            }
            // A path that resolves to nothing is *absent*, which several of
            // these treat differently from a present null: `$push` skips it
            // where it would push an explicit null, and `$min` ignores it.
            const found: ?bson.Value = eval_expr(ec, acc.arg) catch |err| {
                try report_eval(ctx, reply, err);
                return null;
            };
            switch (acc.kind) {
                .count => unreachable,
                .sum, .avg => {
                    // A number or nothing. `{$sum: "$name"}` over strings really
                    // is zero -- MongoDB's rule, not a stand-in for something
                    // unimplemented -- and `$avg`'s divisor counts only what it
                    // added, which is what makes it ignore the rest rather than
                    // average them in as zeroes.
                    const num: ?f64 = switch (found orelse bson.Value.null) {
                        .int32 => |n| @as(f64, @floatFromInt(n)),
                        .int64 => |n| @as(f64, @floatFromInt(n)),
                        .double => |n| n,
                        else => null,
                    };
                    if (num) |x| {
                        st.total += x;
                        st.n += 1;
                    }
                },
                .min, .max => {
                    const v = found orelse continue;
                    // Canonical BSON order, across types: the smaller of a
                    // number and a string is the number, which is a type rule
                    // rather than a value one.
                    if (st.value) |cur| {
                        const ord = bson.compare(v, cur);
                        const take = if (acc.kind == .min) ord == .lt else ord == .gt;
                        if (!take) continue;
                    }
                    st.value = try bson.copy_value(arena, v);
                },
                .first => {
                    if (st.n == 0) {
                        if (found) |v| st.value = try bson.copy_value(arena, v);
                        st.n = 1;
                    }
                },
                .last => {
                    st.value = if (found) |v| try bson.copy_value(arena, v) else null;
                },
                .push => {
                    const v = found orelse continue;
                    try st.items.append(arena, try bson.copy_value(arena, v));
                },
                .add_to_set => {
                    const v = found orelse continue;
                    // Linear, because a set of BSON values has no cheap hash
                    // that respects canonical equality, and because a group key
                    // with thousands of distinct values in one set is not the
                    // shape this is for.
                    for (st.items.items) |seen| {
                        if (bson.compare(seen, v) == .eq) break;
                    } else try st.items.append(arena, try bson.copy_value(arena, v));
                },
            }
        }
    }

    var out: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    errdefer out.deinit(ctx.gpa);
    var it = groups.iterator();
    // The state arrays are the gpa's; the values inside them are the reply
    // arena's and outlive this function with the documents they end up in.
    defer {
        var git = groups.iterator();
        while (git.next()) |e| ctx.gpa.free(e.value_ptr.states);
    }
    while (it.next()) |entry| {
        const npairs = 1 + accs.items.len;
        const pairs = try arena.alloc(bson.Pair, npairs);
        pairs[0] = .{ .key = "_id", .value = try bson.copy_value(arena, entry.value_ptr.id_value) };
        for (accs.items, 0..) |acc, a| {
            const st = entry.value_ptr.states[a];
            pairs[1 + a] = .{
                .key = acc.key,
                .value = switch (acc.kind) {
                    .sum => numeric_value(st.total),
                    // Nothing numeric seen is `null`, not zero: an average of no
                    // values is not an average of zero.
                    .avg => if (st.n == 0) .null else numeric_value(st.total / @as(f64, @floatFromInt(st.n))),
                    .count => numeric_value(@floatFromInt(st.n)),
                    .min, .max, .first, .last => st.value orelse .null,
                    .push, .add_to_set => .{ .array = st.items.items },
                },
            };
        }
        const doc = try arena.create(bson.Document);
        doc.* = bson.Document{ .arena = undefined, .pairs = pairs };
        try out.append(ctx.gpa, doc);
    }
    return out;
}

/// Resolve a simple "$field" path expression inside a document.
fn query_path_value_bytes(
    gpa: std.mem.Allocator,
    bytes: []const u8,
    path: []const u8,
) !?bson.Value {
    var cur: bson.Value = undefined;
    var it = std.mem.splitScalar(u8, path, '.');
    const first = it.next() orelse return null;
    cur = (try bson.get_at(gpa, bytes, first)) orelse return null;
    while (it.next()) |seg| {
        cur = switch (cur) {
            .doc => |pairs| bson.get_pair(pairs, seg) orelse return null,
            else => return null,
        };
    }
    return cur;
}

/// A cursor id from the wire. Accepts int32 as well as int64, so a hand-written
/// `runCommand` is not rejected on a technicality; the driver always sends a
/// long.
fn cursor_id_arg(v: ?bson.Value) ?i64 {
    return switch (v orelse return null) {
        .int64 => |i| i,
        .int32 => |i| i,
        else => null,
    };
}

fn cursor_not_found(reply: *wire.Reply, id: i64) !void {
    const text = try std.fmt.allocPrint(reply.arena_alloc(), "cursor id {d} not found", .{id});
    return reply.put_error(@intFromEnum(ErrorCode.cursor_not_found), "CursorNotFound", text);
}

fn query_plan_killed(reply: *wire.Reply, why: []const u8) !void {
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "query plan killed :: caused by :: {s}",
        .{why},
    );
    const code = @intFromEnum(ErrorCode.query_plan_killed);
    return reply.put_error(code, "QueryPlanKilled", text);
}

/// Whether this cursor can still be answered from `coll`, or why not.
///
/// What a rebuild since the cursor was created costs depends entirely on what the
/// cursor remembers. `.offsets` holds slab offsets and a rebuild moved every
/// document, so those offsets now name unrelated bytes. `.stream` holds key
/// bytes, and a repack changes no key -- only the anchor's offset and position
/// hint go stale, and both are checked before they are believed, so the walk
/// resumes at the right key and the offsets it yields come fresh out of the tree.
/// `.buffered` holds copies of the documents and needs no collection at all,
/// which is what lets a listing hold a cursor over a `$cmd.*` namespace.
fn cursor_still_valid(c: *cursor.Cursor, coll: ?*Collection) ?[]const u8 {
    const live = coll orelse {
        // A snapshot needs no collection at all, which is what lets a listing
        // hold a cursor over a `$cmd.*` namespace nothing backs.
        return if (c.source == .buffered) null else "collection dropped";
    };
    if (live.layout_epoch == c.layout_epoch) return null;
    if (c.source == .offsets) return "collection rebuilt";
    // Survived the rebuild: adopt the new layout so the next getMore does not
    // re-examine it.
    c.layout_epoch = live.layout_epoch;
    return null;
}

/// The stored filter and projection, reparsed for this request. They were
/// serialized into the cursor's own arena because the parsed forms pointed into
/// the request that created them; `spine` parses the structure and borrows the
/// leaf bytes, so this costs no copy of the filter's strings.
fn cursor_query(reply: *wire.Reply, c: *const cursor.Cursor) !struct {
    filter: []const bson.Pair,
    proj: ?[]const bson.Pair,
} {
    const arena = reply.arena_alloc();
    return .{
        .filter = if (c.filter_bytes.len == 0) &.{} else try bson.spine(arena, c.filter_bytes),
        .proj = if (c.proj_bytes.len == 0) null else try bson.spine(arena, c.proj_bytes),
    };
}

/// The shape of a `getMore` request, or null once the error reply is written.
fn parse_get_more(reply: *wire.Reply, msg: *wire.Message) !?struct { id: i64, batch_size: ?u32 } {
    const id = cursor_id_arg(msg.body.get("getMore")) orelse {
        const text = "BSON field 'getMore.getMore' is the wrong type";
        try reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
        return null;
    };
    var batch_size: ?u32 = null;
    if (msg.body.get("batchSize")) |v| {
        batch_size = try batch_size_arg(reply, v, "batchSize", true) orelse return null;
    }
    return .{ .id = id, .batch_size = batch_size };
}

/// Claim the cursor for this request, or write the error reply and return null.
///
/// The namespace check inside `pin` is load-bearing rather than cosmetic:
/// dispatch locks the collection the *message* names, so a getMore quoting one
/// cursor's id and another collection's name would otherwise iterate the first
/// collection's index while holding the second collection's lock.
fn pin_cursor(ctx: *Context, reply: *wire.Reply, id: i64, ns: cursor.Ns) !?*cursor.Cursor {
    return ctx.engine.cursors.pin(ctx.io, id, ns, now_ms(ctx)) catch |err| switch (err) {
        error.CursorNotFound => {
            try cursor_not_found(reply, id);
            return null;
        },
        error.CursorNamespaceMismatch => {
            var found: cursor.NsBuf = .{};
            const arena = reply.arena_alloc();
            const text = if (ctx.engine.cursors.ns_of(ctx.io, id, &found))
                try std.fmt.allocPrint(
                    arena,
                    "Requested getMore on namespace '{s}.{s}', but cursor belongs to" ++
                        " a different namespace {s}.{s}",
                    .{ ns.db, ns.coll, found.ns().db, found.ns().coll },
                )
            else
                try std.fmt.allocPrint(
                    arena,
                    "Requested getMore on namespace '{s}.{s}', but cursor belongs to" ++
                        " a different namespace",
                    .{ ns.db, ns.coll },
                );
            try reply.put_error(@intFromEnum(ErrorCode.unauthorized), "Unauthorized", text);
            return null;
        },
        error.CursorInUse => {
            const text = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "cursor id {d} is already in use",
                .{id},
            );
            try reply.put_error(@intFromEnum(ErrorCode.cursor_in_use), "CursorInUse", text);
            return null;
        },
        error.Canceled => return err,
    };
}

fn cmd_get_more(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "getMore requires $db");
    // Dispatch checks both of these first, with the codes mongod sends
    // (IDLFailedToParse, TypeMismatch, InvalidNamespace). They stay because this
    // handler must not depend on that having happened -- and the code here was
    // BadValue, which is not what an empty namespace answers.
    const coll_name = str_arg(msg.body.get("collection")) orelse
        return wrong_type(reply, "getMore.collection", msg.body.get("collection") orelse .null, "string");
    if (coll_name.len == 0) return empty_collection_name(reply);
    const req = try parse_get_more(reply, msg) orelse return;
    const id = req.id;

    const ns = cursor.Ns{ .db = db_name, .coll = coll_name };
    const c = try pin_cursor(ctx, reply, id, ns) orelse return;
    // Set to true by every path that must not leave the cursor behind, including
    // the error paths below: a cursor whose collection is gone can never answer
    // again, so keeping it would only occupy a slot until the idle sweep.
    var done = false;
    defer ctx.engine.cursors.release(ctx.io, c, now_ms(ctx), done);

    // A change stream reads the feed, not the collection: its namespace may not
    // even exist, and the layout-epoch check below is about documents moving,
    // which cannot invalidate a position in a feed.
    if (c.source == .change) {
        // The stages this stream carries, read here rather than below: the
        // ordinary path's `cursor_query` runs after a collection check that a
        // change stream must not make.
        const q = try cursor_query(reply, c);
        const cs = &c.source.change;
        const scope: feed_mod.Feed.Scope = .{ .db = cs.scope_db(), .coll = cs.scope_coll() };
        const want = cursor.batch_target(req.batch_size orelse c.batch_size, false) orelse 101;
        var batch = ctx.engine.feed.read(ctx.io, reply.arena_alloc(), cs.at, scope, want) catch |err| switch (err) {
            error.HistoryLost => {
                done = true;
                return history_lost(reply);
            },
            error.OutOfMemory => return error.OutOfMemory,
        };
        // **Parked holding nothing.** The catalog and collection locks were
        // released before the handler ran for a read of this shape, and the
        // feed's own mutex is taken and dropped inside `wait` -- a reader
        // parked while holding the catalog lock stops every writer, which is
        // the deadlock the M4 lock work exists to prevent.
        if (batch.docs.len == 0) {
            ctx.engine.feed.wait(ctx.io, cs.at, change_stream_await_ns);
            batch = ctx.engine.feed.read(ctx.io, reply.arena_alloc(), cs.at, scope, want) catch |err| switch (err) {
                error.HistoryLost => {
                    done = true;
                    return history_lost(reply);
                },
                error.OutOfMemory => return error.OutOfMemory,
            };
        }
        cs.at = batch.next;
        // The one moment a change-stream cursor closes. Everything else --
        // including an empty batch -- keeps the id, which is what "tailable"
        // means on this wire.
        if (batch.invalidated) done = true;
        const ns_str = try format_namespace(reply, c.ns().db, c.ns().coll);
        try reply.put("cursor", .{
            .doc = try change_cursor_doc(
                ctx,
                reply,
                if (batch.invalidated) 0 else id,
                ns_str,
                "nextBatch",
                // The cursor remembers the stream's `fullDocument` mode the same way
                // it remembers its filter: a change stream's later batches must be
                // shaped like its first.
                try shape_events(ctx, reply, batch.docs, q.filter, q.proj, c.source.change.lookup) orelse return,
                batch.next,
            ),
        });
        return reply.put_ok();
    }

    // The cursor's own instant, restored before anything reads through it, so
    // every batch of a snapshot cursor comes from the point in time the first
    // one did.
    if (c.snapshot != 0) {
        ctx.read_snapshot = .{
            .seq = c.snapshot,
            .at = ctx.engine.clock.read(ctx.io),
            .db = db_name,
            .coll = coll_name,
        };
    }

    const coll = ctx.engine.get_collection(db_name, coll_name);
    if (cursor_still_valid(c, coll)) |why| {
        done = true;
        return query_plan_killed(reply, why);
    }
    const q = try cursor_query(reply, c);

    var feed = Feed{ .source = c.source, .remaining_limit = c.remaining_limit };
    // Persist on every exit, not just the success path. For a stream the advance
    // *is* the resume anchor, so an early return that skipped this would report a
    // batch and then hand the same documents out again on the next getMore.
    // Registered after `release`'s defer, so it runs before it.
    defer {
        c.source = feed.source;
        c.remaining_limit = feed.remaining_limit;
    }
    if (feed.source == .stream) {
        // Only a stream needs the collection here; `open_scan` walks its index.
        assert_msg(coll != null, "a streaming cursor reached getMore with no collection");
        // Reopening the walk is where a resume actually happens. Null means the
        // index the cursor was following is gone, or its anchor could not be
        // located within the walk bound -- either way there is no honest way to
        // continue, and an empty batch would falsely claim the result ended.
        feed.scan = open_scan(coll.?, &feed.source.stream);
        if (feed.scan == null) {
            done = true;
            return query_plan_killed(reply, "the index this cursor was following is gone");
        }
    }
    var values: std.ArrayListUnmanaged(bson.Value) = .empty;
    // Deliberately not `batch_size orelse c.batch_size`: mongod does not carry
    // the find's batchSize into a bare getMore. Measured -- find with
    // batchSize 2 then a bare getMore returns 4998 of 5000 documents.
    const target = cursor.batch_target(req.batch_size, false);
    done = try fill_batch(ctx, reply, coll, &feed, q.filter, q.proj, target, &values);

    const ns_str = try format_namespace(reply, db_name, coll_name);
    const live_id: i64 = if (done) 0 else id;
    const batch = try cursor_doc(reply, live_id, ns_str, "nextBatch", values.items);
    try reply.put("cursor", .{ .doc = batch });
    try reply.put_ok();
}

fn cmd_kill_cursors(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "killCursors requires $db");
    // Unlike getMore, killCursors' own field really is the collection name --
    // so it is judged by the command-value rule, and judged here because this
    // command takes no lock at all for dispatch to have resolved one.
    const coll_name = try own_collection_name(reply, msg, "killCursors", db_name) orelse return;
    const cursors_arg = msg.body.get("cursors") orelse
        return bad_value(reply, "killCursors requires a cursors array");
    const ids = switch (cursors_arg) {
        .array => |a| a,
        else => return bad_value(reply, "cursors must be an array"),
    };

    const arena = reply.arena_alloc();
    var killed: std.ArrayListUnmanaged(bson.Value) = .empty;
    var not_found: std.ArrayListUnmanaged(bson.Value) = .empty;
    const ns = cursor.Ns{ .db = db_name, .coll = coll_name };
    for (ids) |v| {
        const id = cursor_id_arg(v) orelse {
            try not_found.append(arena, v);
            continue;
        };
        // A namespace mismatch reports not-found rather than erroring:
        // killCursors is best-effort by design, and the driver ignores its reply
        // entirely.
        switch (ctx.engine.cursors.kill(ctx.io, id, ns)) {
            .killed => try killed.append(arena, .{ .int64 = id }),
            .not_found => try not_found.append(arena, .{ .int64 = id }),
        }
    }

    try reply.put("cursorsKilled", .{ .array = killed.items });
    try reply.put("cursorsNotFound", .{ .array = not_found.items });
    // Empty by construction: a cursor pinned by an in-flight getMore is marked
    // and reported killed, since the client's intent is satisfied and the
    // request frees it on release. `cursorsUnknown` exists for shape -- every
    // outcome here is classified.
    try reply.put("cursorsAlive", .{ .array = &.{} });
    try reply.put("cursorsUnknown", .{ .array = &.{} });
    try reply.put_ok();
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Deep-copy a stored document into the reply arena so updates can be
/// applied off the live doc.
fn clone_doc(reply: *wire.Reply, doc: *const bson.Document) !*bson.Document {
    const arena = reply.arena_alloc();
    const owned = try arena.create(bson.Document);
    owned.* = .{
        .arena = std.heap.ArenaAllocator.init(arena),
        .pairs = try bson.copy_pairs(arena, doc.pairs),
    };
    return owned;
}

/// The reply an update refusal turns into.
///
/// Shared by all four places that apply an update, because a refusal wired
/// into three of them would be a silent divergence between `update`,
/// `findAndModify` and the upsert path -- and the two new ones exist to stop
/// a silent divergence in the first place.
///
/// Every message here was measured on mongod 8.3.7 and is reproduced verbatim,
/// except where mongod's text embeds a shell-syntax rendering of the offending
/// BSON (`Cannot create field 'nope' in element {y: [ { b: 3 } ]}`): there is
/// no formatter here that produces it, and a half-copy would be worse than a
/// clear sentence that does not pretend. Codes are exact throughout, and codes
/// are what the corpus asserts.
///
/// mongod wraps the refusals it only reaches with a document in hand in
/// `Plan executor error during update :: caused by :: `. That prefix is
/// dropped here: it names a mongod component this server does not have.
fn update_refusal_filter(
    reply: *wire.Reply,
    err: anyerror,
    diag: update.Diagnostic,
    fdiag: query.FilterDiagnostic,
) !void {
    if (err == error.BadPullCondition) return filter_refusal(reply, fdiag);
    return update_refusal(reply, err, diag);
}

fn update_refusal(reply: *wire.Reply, err: anyerror, diag: update.Diagnostic) !void {
    const arena = reply.arena_alloc();
    switch (err) {
        error.PositionalFirst => return bad_value(reply, if (std.mem.eql(u8, diag.segment, "$"))
            try std.fmt.allocPrint(
                arena,
                "Cannot have positional (i.e. '$') element in the first position in path '{s}'",
                .{diag.path},
            )
        else
            try std.fmt.allocPrint(
                arena,
                "Cannot have array filter identifier (i.e. '$[<id>]') element in the " ++
                    "first position in path '{s}'",
                .{diag.path},
            )),
        error.TooManyPositional => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "Too many positional (i.e. '$') elements found in path '{s}'",
            .{diag.path},
        )),
        error.NoArrayFilter => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "No array filter found for identifier '{s}' in path '{s}'",
            .{ diag.segment, diag.path },
        )),
        error.BadArrayFilterIdentifier => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "Error parsing array filter :: caused by :: The top-level field name must be an " ++
                "alphanumeric string beginning with a lowercase letter, found '{s}'",
            .{diag.segment},
        )),
        error.NoPositionalMatch => return bad_value(
            reply,
            "The positional operator did not find the match needed from the query.",
        ),
        error.ArrayPathRequired => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "The path '{s}' must exist in the document in order to apply array updates.",
            .{diag.path},
        )),
        error.NotAnArrayPath => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "Cannot apply array updates to non-array element at path '{s}'",
            .{diag.path},
        )),
        error.RenameDynamicSource => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "The source field for $rename may not be dynamic: {s}",
            .{diag.path},
        )),
        error.RenameDestinationNotString => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "The 'to' field for $rename must be a string: {s}",
            .{diag.path},
        )),
        error.RenameDynamicDestination => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "The destination field for $rename may not be dynamic: {s}",
            .{diag.path},
        )),
        error.UnusedArrayFilter => return failed_to_parse(reply, try std.fmt.allocPrint(
            arena,
            "The array filter for identifier '{s}' was not used in the update",
            .{diag.segment},
        )),
        error.DuplicateArrayFilter => return failed_to_parse(reply, try std.fmt.allocPrint(
            arena,
            "Found multiple array filters with the same top-level field name {s}",
            .{diag.segment},
        )),
        error.EmptyArrayFilter => return failed_to_parse(
            reply,
            "Cannot use an expression without a top-level field name in arrayFilters",
        ),
        error.MultipleArrayFilterIdentifiers => return failed_to_parse(reply, try std.fmt.allocPrint(
            arena,
            "Error parsing array filter :: caused by :: Expected a single top-level field " ++
                "name, found '{s}' and '{s}'",
            .{ diag.segment, diag.other },
        )),
        // mongod has a sentence of its own for `$not`, pointing at the operator
        // that does what the client meant. Measured, tail included.
        error.UnknownArrayFilterOperator => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "Error parsing array filter :: caused by :: unknown top level operator: {s}. {s}",
            .{
                diag.segment,
                if (std.mem.eql(u8, diag.segment, "$not"))
                    "If you are trying to negate an entire expression, use $nor."
                else
                    "If you have a field name that starts with a '$' symbol, consider " ++
                        "using $getField or $setField.",
            },
        )),
        // One sentence, two codes: `$expr` answers QueryFeatureNotAllowed
        // where `$where` and `$text` answer BadValue. Measured on 8.3.7, and
        // not a rule anything else here would predict.
        error.ArrayFilterOperatorNotAllowed => {
            const msg = try std.fmt.allocPrint(
                arena,
                "Error parsing array filter :: caused by :: {s} is not allowed in this context",
                .{diag.segment},
            );
            if (!std.mem.eql(u8, diag.segment, "$expr")) return bad_value(reply, msg);
            return reply.put_error(
                @intFromEnum(ErrorCode.query_feature_not_allowed),
                "QueryFeatureNotAllowed",
                msg,
            );
        },
        error.ArrayFilterOperandNotArray => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "Error parsing array filter :: caused by :: {s} argument must be an array",
            .{diag.segment},
        )),
        error.ArrayFilterOperandEmpty => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "Error parsing array filter :: caused by :: {s} argument must be a non-empty array",
            .{diag.segment},
        )),
        error.ArrayFilterBranchNotDocument => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "Error parsing array filter :: caused by :: {s} argument's entries must be objects",
            .{diag.segment},
        )),
        // No measured counterpart: mongod's own nesting limit is far past
        // anything this refuses, so the sentence says what happened rather
        // than borrowing one.
        error.ArrayFilterTooDeep => return failed_to_parse(
            reply,
            "Error parsing array filter :: caused by :: too many nested logical operators",
        ),
        error.NotNumericField => return reply.put_error(
            @intFromEnum(ErrorCode.type_mismatch),
            "TypeMismatch",
            try std.fmt.allocPrint(
                arena,
                "Cannot apply {s} to a value of non-numeric type. The field '{s}' is of " ++
                    "non-numeric type {s}",
                .{ diag.segment, diag.path, diag.other },
            ),
        ),
        error.NotNumericOperand => return reply.put_error(
            @intFromEnum(ErrorCode.type_mismatch),
            "TypeMismatch",
            try std.fmt.allocPrint(
                arena,
                "Cannot {s} with non-numeric argument at field '{s}'",
                .{ if (std.mem.eql(u8, diag.segment, "$inc")) "increment" else "multiply", diag.path },
            ),
        ),
        error.NotAnArrayField => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "Cannot apply {s} to non-array field. Field named '{s}' has non-array type",
            .{ diag.segment, diag.path },
        )),
        error.NotAnArrayPathElement => return reply.put_error(
            @intFromEnum(ErrorCode.type_mismatch),
            "TypeMismatch",
            try std.fmt.allocPrint(
                arena,
                "Path '{s}' contains an element of non-array type",
                .{diag.path},
            ),
        ),
        // mongod has two sentences here -- "$pop expects 1 or -1, found: 2"
        // and "Expected a number in: t: \"x\"" -- both code 9, and both about
        // an argument that is not one of the two values `$pop` takes. One
        // sentence covering both says the same thing without rendering the
        // operand, which no formatter here does.
        error.BadPopArgument => return failed_to_parse(reply, try std.fmt.allocPrint(
            arena,
            "$pop expects 1 or -1, at field '{s}'",
            .{diag.path},
        )),
        error.PullAllNeedsArray => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "$pullAll requires an array argument but was given a {s}",
            .{diag.other},
        )),
        // `$push` and `$addToSet` disagree about the code for the identical
        // mistake: 2 and 14. Measured on both, and not derivable from either.
        error.BadEach => if (std.mem.eql(u8, diag.segment, "$addToSet")) return reply.put_error(
            @intFromEnum(ErrorCode.type_mismatch),
            "TypeMismatch",
            "The argument to $each in $addToSet must be an array",
        ) else return bad_value(reply, "The argument to $each in $push must be an array"),
        error.BadPushModifier => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "Unrecognized or invalid $push modifier '{s}' at field '{s}'",
            .{ diag.segment, diag.path },
        )),
        // Six sentences for one modifier, measured on 8.3.7. The two that
        // differ only in a `$` are mongod's own: the whole-element form and a
        // field of one are validated by different code there.
        error.BadPushSortOperand => return bad_value(
            reply,
            "The $sort is invalid: use 1/-1 to sort the whole element, or " ++
                "{field:1/-1} to sort embedded fields",
        ),
        error.BadPushSortWhole => return bad_value(
            reply,
            "The $sort element value must be either 1 or -1",
        ),
        error.EmptySortPattern => return bad_value(
            reply,
            "The sort pattern is empty when it should be a set of fields.",
        ),
        error.EmptySortField => return bad_value(reply, "The sort field cannot be empty"),
        error.DottedSortFieldEmptyPart => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "The sort field is a dotted field but has an empty part: {s}",
            .{diag.segment},
        )),
        error.BadSortElementValue => return bad_value(
            reply,
            "The sort element value must be either 1 or -1",
        ),
        error.BadCurrentDateType => return bad_value(
            reply,
            "The '$type' string field is required to be 'date' or 'timestamp': " ++
                "{$currentDate: {field : {$type: 'date'}}}",
        ),
        error.BadCurrentDateOperand => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "{s} is not valid type for $currentDate. Please use a boolean ('true') or a " ++
                "$type expression ({{$type: 'timestamp/date'}}).",
            .{diag.other},
        )),
        error.UnknownModifier => return failed_to_parse(reply, try std.fmt.allocPrint(
            arena,
            "Unknown modifier: {s}. Expected a valid update modifier or pipeline-style " ++
                "update specified as an array",
            .{diag.segment},
        )),
        error.ModifierNeedsFields => return failed_to_parse(reply, try std.fmt.allocPrint(
            arena,
            "Modifiers operate on fields but we found type {s} instead",
            .{diag.segment},
        )),
        error.ConflictingUpdate => return reply.put_error(
            @intFromEnum(ErrorCode.conflicting_update_operators),
            "ConflictingUpdateOperators",
            try std.fmt.allocPrint(
                arena,
                "Updating the path '{s}' would create a conflict at '{s}'",
                .{ diag.path, diag.segment },
            ),
        ),
        // No mongod code to copy: it has no such limit. `BadValue` is what it
        // answers for an update it will not parse, and the sentence says the
        // number rather than leaving a client to guess which field was too
        // many.
        error.TooManyUpdatePaths => return reply.put_error(
            @intFromEnum(ErrorCode.bad_value),
            "BadValue",
            try std.fmt.allocPrint(
                arena,
                "an update may name at most {d} distinct paths; '{s}' is past that, " ++
                    "and the conflict check cannot be skipped for the rest",
                .{ update.max_written_paths, diag.path },
            ),
        ),
        // mongod renders the offending *element* here rather than naming its
        // type, and it wraps the sentence: "Plan executor error during update ::
        // caused by :: Cannot create field 'b' in element {a: 7}". Measured on
        // 8.3.7 across nine value shapes; `bson.render_element` is the half that
        // could not be derived. When the element is unknown -- a refusal from a
        // path walk that never held one -- the older sentence naming the type is
        // still the honest answer.
        // `$bit`'s four sentences, every one measured on mongod 8.3.7. They share
        // `BadValue` and share nothing else, which is why the operator has four
        // errors rather than one with a parameter.
        error.BitNeedsDocument => return bad_value(reply, try std.fmt.allocPrint(
            arena,
            "The $bit modifier is not compatible with a {s}. You must pass in an embedded " ++
                "document: {{$bit: {{field: {{and/or/xor: #}}}}",
            .{diag.other},
        )),
        error.BitUnknownOperator => {
            var text: std.ArrayListUnmanaged(u8) = .empty;
            try text.print(
                arena,
                "The $bit modifier only supports 'and', 'or', and 'xor', not '{s}' which is " ++
                    "an unknown operator: ",
                .{diag.segment},
            );
            if (diag.element) |elem| try bson.render_element(elem.key, elem.value, arena, &text);
            return bad_value(reply, text.items);
        },
        error.BitOperandNotIntegral => {
            var text: std.ArrayListUnmanaged(u8) = .empty;
            try text.print(
                arena,
                "The $bit modifier field must be an Integer(32/64 bit); a '{s}' is not " ++
                    "supported here: ",
                .{diag.other},
            );
            if (diag.element) |elem| try bson.render_element(elem.key, elem.value, arena, &text);
            return bad_value(reply, text.items);
        },
        // The one that names the document it failed on. mongod renders the
        // `_id` element *without* braces here, which is a third spacing rule in
        // one server and the reason this is written out rather than shared.
        error.BitOnNonIntegral => {
            var text: std.ArrayListUnmanaged(u8) = .empty;
            try text.appendSlice(arena, "Plan executor error during update :: caused by :: ");
            try text.appendSlice(arena, "Cannot apply $bit to a value of non-integral type.");
            if (diag.element) |elem| try bson.render_pair(elem.key, elem.value, arena, &text);
            try text.print(
                arena,
                " has the field {s} of non-integer type {s}",
                .{ diag.segment, diag.other },
            );
            return bad_value(reply, text.items);
        },
        error.PathNotViable => return reply.put_error(
            @intFromEnum(ErrorCode.path_not_viable),
            "PathNotViable",
            if (diag.element) |elem| blk: {
                var text: std.ArrayListUnmanaged(u8) = .empty;
                try text.appendSlice(arena, "Plan executor error during update :: caused by :: ");
                try text.print(arena, "Cannot create field '{s}' in element ", .{diag.segment});
                try bson.render_element(elem.key, elem.value, arena, &text);
                break :blk text.items;
            } else try std.fmt.allocPrint(
                arena,
                "Cannot create field '{s}' in {s} element, at path '{s}'",
                .{ diag.segment, diag.other, diag.path },
            ),
        ),
        error.ImmutableId, error.InvalidUpdate => return bad_value(reply, "bad update"),
        else => return err,
    }
}

/// Read an `arrayFilters` argument into the bindings `$[<identifier>]`
/// resolves against.
///
/// Only the shape is the command's business, and only the shape is checked
/// here: which identifier a filter names, whether it is spelled legally and
/// whether the update ever uses it all belong to `update.validate`, which is
/// the half that can see the update's paths. `field` is the dotted name
/// mongod puts in the message, and it differs between the two callers.
///
/// Returns null having written the error reply, like the other `*_arg`
/// helpers.
fn parse_array_filters(
    reply: *wire.Reply,
    value: ?bson.Value,
    comptime field: []const u8,
) !?[]update.ArrayFilter {
    const v = value orelse return &.{};
    const arr = switch (v) {
        .array => |a| a,
        else => {
            try wrong_type(reply, field, v, "array");
            return null;
        },
    };
    const out = try reply.arena_alloc().alloc(update.ArrayFilter, arr.len);
    for (arr, 0..) |elem, i| {
        out[i] = .{ .pairs = switch (elem) {
            .doc => |d| d,
            else => {
                const arena = reply.arena_alloc();
                const name = try std.fmt.allocPrint(arena, field ++ ".{d}", .{i});
                try wrong_type_dynamic(reply, name, elem, "object");
                return null;
            },
        } };
    }
    return out;
}

/// Stages this server implements. Every one of them reads a collection, which
/// is the only thing this list is consulted for: which sentence a
/// database-level `{aggregate: 1}` gets. A stage missing from it falls through
/// to the walk's "Unrecognized pipeline stage name", so the list going stale
/// costs a message and never a result -- the walk, not this, decides what runs.
const collection_stages = [_][]const u8{
    "$match",     "$sort",    "$skip",  "$limit",       "$group",
    "$addFields", "$set",     "$unset", "$replaceRoot", "$replaceWith",
    "$unwind",    "$project", "$out",   "$merge",       "$count",
    "$facet",
};

/// `{aggregate: 1}` -- a pipeline with no collection. mongod names the stage
/// that needed one, and has a separate sentence for the empty pipeline.
fn db_level_refusal(reply: *wire.Reply, stages: []const bson.Value) !void {
    if (stages.len == 0) {
        return reply.put_error(
            @intFromEnum(ErrorCode.invalid_namespace),
            "InvalidNamespace",
            "{aggregate: 1} is not valid for an empty pipeline.",
        );
    }
    const first: ?[]const u8 = switch (stages[0]) {
        .doc => |d| if (d.len == 1) d[0].key else null,
        else => null,
    };
    if (first) |stage_name| {
        if (contains_name(&collection_stages, stage_name)) {
            const text = try std.fmt.allocPrint(
                reply.arena_alloc(),
                "{{aggregate: 1}} is not valid for '{s}'; a collection is required.",
                .{stage_name},
            );
            return reply.put_error(
                @intFromEnum(ErrorCode.invalid_namespace),
                "InvalidNamespace",
                text,
            );
        }
        // Not a stage this server has. Its own refusal is the honest one and it
        // already exists, so send that rather than blaming the missing
        // collection: mongod runs `$documents` at the database level, and
        // "a collection is required" would be a false explanation of why this
        // server will not.
        const text = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "Unrecognized pipeline stage name: '{s}'",
            .{stage_name},
        );
        return reply.put_error(
            @intFromEnum(ErrorCode.location_unrecognized_stage),
            "Location40324",
            text,
        );
    }
    return reply.put_error(
        @intFromEnum(ErrorCode.location_stage_needs_one_field),
        "Location40323",
        "A pipeline stage specification object must contain exactly one field.",
    );
}

/// The collection name a command carries as its own value, judged the way
/// mongod judges it: a non-string is InvalidNamespace naming the type it got, an
/// empty string is InvalidNamespace naming the database. Returns null having
/// already written the reply.
///
/// Dispatch calls this for every command that takes a collection lock. The two
/// that do not -- `drop`, which takes the catalog exclusively instead, and
/// `killCursors`, which takes nothing -- call it themselves, which is why it is a
/// function and not four lines inline.
/// A required field that is not there. mongod's IDL parser answers this before
/// it judges anything the field would have contained.
fn missing_required_field(
    reply: *wire.Reply,
    command: []const u8,
    field: []const u8,
) !void {
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "BSON field '{s}.{s}' is missing but a required field",
        .{ command, field },
    );
    return reply.put_error(
        @intFromEnum(ErrorCode.idl_failed_to_parse),
        "IDLFailedToParse",
        text,
    );
}

fn own_collection_name(
    reply: *wire.Reply,
    msg: *wire.Message,
    field: []const u8,
    db_name: []const u8,
) !?[]const u8 {
    const v = msg.body.get(field) orelse .null;
    const s = str_arg(v) orelse {
        const text = try std.fmt.allocPrint(
            reply.arena_alloc(),
            "Collection name has invalid type {s}",
            .{v.type_name()},
        );
        try reply.put_error(@intFromEnum(ErrorCode.invalid_namespace), "InvalidNamespace", text);
        return null;
    };
    if (s.len == 0) {
        try invalid_namespace_for(reply, db_name);
        return null;
    }
    return s;
}

/// The empty collection name, reached through a named field. mongod's sentence
/// here is not the one it sends when the command's own value is empty -- see the
/// namespace resolution in `dispatch`.
fn empty_collection_name(reply: *wire.Reply) !void {
    return reply.put_error(
        @intFromEnum(ErrorCode.invalid_namespace),
        "InvalidNamespace",
        "Collection names cannot be empty",
    );
}

/// The empty collection name as a command's own value. mongod names the
/// database, which is all the namespace it managed to parse.
fn invalid_namespace_for(reply: *wire.Reply, db_name: []const u8) !void {
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "Invalid namespace specified: {s}",
        .{db_name},
    );
    return reply.put_error(@intFromEnum(ErrorCode.invalid_namespace), "InvalidNamespace", text);
}

fn wrong_type(
    reply: *wire.Reply,
    comptime field: []const u8,
    got: bson.Value,
    comptime want: []const u8,
) !void {
    return wrong_type_dynamic(reply, field, got, want);
}

fn wrong_type_dynamic(
    reply: *wire.Reply,
    field: []const u8,
    got: bson.Value,
    want: []const u8,
) !void {
    const text = try std.fmt.allocPrint(
        reply.arena_alloc(),
        "BSON field '{s}' is the wrong type '{s}', expected type '{s}'",
        .{ field, got.type_name(), want },
    );
    return reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", text);
}

/// The stages an update may be written out of. Every one rewrites a single
/// document into a single document, which is what makes them usable here:
/// `$match` could drop it, `$group` and `$unwind` could change how many there
/// are, and `$sort` means nothing to one. mongod refuses those four by name
/// rather than by shape, and so does this.
const update_pipeline_stages = [_][]const u8{
    "$addFields", "$set", "$project", "$unset", "$replaceRoot", "$replaceWith",
};

/// Apply a pipeline-style update to one document, returning the new one.
///
/// Returns null having written the error reply, like the other `*_arg`
/// helpers. `coll` may be null: the stages are fed a materialized document, so
/// nothing reads the slab, and the upsert path has no collection yet.
fn apply_update_pipeline(
    ctx: *Context,
    reply: *wire.Reply,
    stages: []const bson.Value,
    doc: *const bson.Document,
    coll: ?*const Collection,
) !?*const bson.Document {
    const arena = reply.arena_alloc();
    // The `_id` the document came in with. Every stage may drop it -- a
    // `$replaceRoot` almost always does -- and it comes back afterwards,
    // because a pipeline update rewrites a document rather than replacing one
    // document with another. Measured on all six stages.
    const original_id = doc.get("_id");
    var current = doc;
    for (stages) |stage| {
        const spec = doc_arg(stage) orelse {
            try failed_to_parse(reply, "each element of a pipeline update must be a document");
            return null;
        };
        if (spec.len != 1) {
            try reply.put_error(
                @intFromEnum(ErrorCode.location_stage_needs_one_field),
                "Location40323",
                "A pipeline stage specification object must contain exactly one field.",
            );
            return null;
        }
        const name = spec[0].key;
        if (!contains_name(&update_pipeline_stages, name)) {
            if (is_known_pipeline_stage(name)) {
                try reply.put_error(
                    @intFromEnum(ErrorCode.invalid_options),
                    "InvalidOptions",
                    try std.fmt.allocPrint(arena, "{s} is not allowed to be used within an update", .{name}),
                );
            } else {
                try reply.put_error(
                    @intFromEnum(ErrorCode.location_unrecognized_stage),
                    "Location40324",
                    try std.fmt.allocPrint(arena, "Unrecognized pipeline stage name: '{s}'", .{name}),
                );
            }
            return null;
        }
        const rewrite = try compile_rewrite(ctx, reply, arena, name, spec[0].value) orelse return null;
        var built: std.ArrayListUnmanaged(*const bson.Document) = .empty;
        defer built.deinit(ctx.gpa);
        const ec: EvalCtx = .{ .arena = arena, .coll = coll, .src = .{ .docs = (&current)[0..1] }, .i = 0, .diag = &ctx.expr_diag };
        apply_rewrite(ec, rewrite, current, &built, ctx.gpa) catch |err| {
            try report_eval(ctx, reply, err);
            return null;
        };
        // Every stage here is 1->1, so this holds by construction; it is an
        // assertion rather than a branch because a stage that broke it would
        // silently drop or duplicate the document being updated.
        assert(built.items.len == 1);
        current = built.items[0];
    }

    if (original_id) |id| {
        if (current.get("_id")) |now| {
            if (bson.compare(id, now) != .eq) {
                try reply.put_error(
                    @intFromEnum(ErrorCode.immutable_field),
                    "ImmutableField",
                    "After applying the update, the (immutable) field '_id' was found to have been altered",
                );
                return null;
            }
        } else {
            const with_id = try arena.alloc(bson.Pair, current.pairs.len + 1);
            with_id[0] = .{ .key = "_id", .value = id };
            @memcpy(with_id[1..], current.pairs);
            const owned = try arena.create(bson.Document);
            owned.* = .{ .arena = std.heap.ArenaAllocator.init(arena), .pairs = with_id };
            current = owned;
        }
    }
    return current;
}

fn contains_name(names: []const []const u8, name: []const u8) bool {
    for (names) |n| if (std.mem.eql(u8, n, name)) return true;
    return false;
}

/// Whether a name is a stage this server knows anywhere, which is the whole of
/// the difference between "not here" (72) and "not at all" (40324).
fn is_known_pipeline_stage(name: []const u8) bool {
    const known = [_][]const u8{
        "$match",  "$group",  "$sort",        "$limit",     "$skip",
        "$unwind", "$count",  "$out",         "$merge",     "$lookup",
        "$facet",  "$sample", "$sortByCount", "$documents",
    };
    return contains_name(&known, name);
}

/// Build the document for an upsert: equality fields from the filter, then
/// the update operators applied. Owned by the reply arena.
///
/// The `_id` is settled *here* rather than in the storage engine. `insert`
/// generates one into the bytes it writes and leaves the caller's tree without
/// it, so `updateOne(..., {upsert: true}).upsertedId` came back null and
/// `findOneAndUpdate` with `returnDocument: after` returned a document missing
/// its `_id`. Both are what the client is told about a document it has never
/// seen, and both were wrong. Found by `tests/spec/operators/`, which is the
/// first corpus here to upsert into an empty collection and then look.
fn build_upsert_doc(
    reply: *wire.Reply,
    ctx: *Context,
    q: []const bson.Pair,
    u_doc: []const bson.Pair,
    u_pipeline: ?[]const bson.Value,
    opts: update.Options,
    diag: *update.Diagnostic,
) !?*const bson.Document {
    const arena = reply.arena_alloc();
    var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
    defer pairs.deinit(arena);
    for (q) |p| {
        const is_operator = p.key.len > 0 and p.key[0] == '$';
        const is_embedded_operator = p.value == .doc and query.all_operator_keys(p.value.doc);
        if (!is_operator and !is_embedded_operator) {
            try pairs.append(arena, .{ .key = try arena.dupe(u8, p.key), .value = try bson.copy_value(arena, p.value) });
        }
    }
    const owned = try arena.create(bson.Document);
    owned.* = bson.Document{ .arena = std.heap.ArenaAllocator.init(arena), .pairs = try pairs.toOwnedSlice(arena) };
    // Apply update operators to build the final doc; _id handled by insert.
    // `inserting` is what `$setOnInsert` asks about, and this is the only
    // caller that answers yes.
    // A pipeline runs over the document the filter implies, exactly as it
    // would over a stored one; operators get the `inserting` bit, which is
    // what `$setOnInsert` asks about and this is the only caller that answers
    // yes.
    var built: *const bson.Document = owned;
    if (u_pipeline) |stages| {
        built = (try apply_update_pipeline(ctx, reply, stages, owned, null)) orelse return null;
    } else {
        var insert_opts = opts;
        insert_opts.inserting = true;
        update.apply(owned, &.{ .arena = undefined, .pairs = u_doc }, insert_opts) catch |err| {
            try update_refusal(reply, err, diag.*);
            return null;
        };
    }
    // After the update, because `$setOnInsert` may supply the `_id` itself and
    // a generated one would then be the wrong answer. At the front, because
    // that is where MongoDB stores it and where the `_id_` index descends on
    // it.
    if (built.get("_id") == null) {
        const with_id = try arena.alloc(bson.Pair, built.pairs.len + 1);
        with_id[0] = .{ .key = "_id", .value = .{ .object_id = ctx.oid_gen.new(ctx.io) } };
        @memcpy(with_id[1..], built.pairs);
        const owned_id = try arena.create(bson.Document);
        owned_id.* = .{ .arena = std.heap.ArenaAllocator.init(arena), .pairs = with_id };
        built = owned_id;
    }
    return built;
}

fn parse_sort_keys(reply: *wire.Reply, value: ?bson.Value) ![]const query.SortKey {
    const pairs = doc_arg(value) orelse return &.{};
    const out = try reply.arena_alloc().alloc(query.SortKey, pairs.len);
    for (pairs, 0..) |p, i| {
        const descending = switch (p.value) {
            .int32 => |n| n < 0,
            .int64 => |n| n < 0,
            .double => |n| n < 0,
            .string => |s| std.mem.eql(u8, s, "desc"),
            else => false,
        };
        out[i] = .{
            .path = try reply.arena_alloc().dupe(u8, p.key),
            .descending = descending,
        };
    }
    return out;
}

/// Judge a filter before anything is scanned, writing the error reply and
/// returning true when it is refused.
///
/// Every command that takes a filter calls this, which is the point: the
/// refusals it carries are the shared query path's, not one command's, and the
/// bug it closes read the same way through all six -- `{x: {$bogus: 1}}`
/// answered `ok: 1` with nothing in it.
///
/// mongod's codes here are uniformly BadValue; the sentences are not, and each
/// one below was read off 8.3.7 rather than composed.
fn refuse_filter(reply: *wire.Reply, filter: []const bson.Pair) !bool {
    var diag: query.FilterDiagnostic = .{};
    query.validate_filter(filter, &diag) catch |err| switch (err) {
        error.OutOfMemory => return err,
        error.BadFilter => {
            try filter_refusal(reply, diag);
            return true;
        },
    };
    return false;
}

/// `refuse_filter`, plus taking `$expr` out of the filter and compiling it.
///
/// **Every command that takes a filter calls this**, which is what makes `$expr`
/// work everywhere rather than in the handlers somebody remembered. The filter
/// is rewritten in place with its `$expr` clauses removed, and the compiled
/// expressions go on the context for `doc_matches` to apply.
///
/// Only the **top level** is supported. mongod accepts a `$expr` inside `$or`
/// and `$nor` too; this refuses it there, because those are disjunctions and a
/// clause pulled out of one changes what the filter means. That is a divergence
/// and it is a refusal rather than a wrong answer -- PLAN §6 carries it.
fn refuse_filter_ctx(ctx: *Context, reply: *wire.Reply, filter: *[]const bson.Pair) !bool {
    var exprs: std.ArrayListUnmanaged(Expr) = .empty;
    const arena = reply.arena_alloc();
    const kept = (try extract_exprs(reply, arena, filter.*, &exprs)) orelse return true;
    if (exprs.items.len > 0) {
        ctx.exprs = exprs.items;
        filter.* = kept;
    }
    // Anything left is judged as before -- and `query.validate_filter` still
    // refuses a `$expr` it meets anywhere else, which is now exactly the nested
    // case this function does not handle.
    return refuse_filter(reply, filter.*);
}

/// Take every `$expr` out of a filter's conjunctive spine, compiling as it goes,
/// and answer what is left. Null means the compile refused and the reply says so.
///
/// **The spine is the top level and any `$and` under it, at any depth.** Both
/// are conjunctions, so a clause lifted out of one still has to hold and the
/// filter means the same thing without it. `$or` and `$nor` are not on the
/// spine and are left alone -- a clause pulled out of a disjunction would turn
/// "either of these" into "both", which is why `$expr` inside one is still
/// refused by `query.validate_filter` rather than quietly hoisted.
///
/// A `$and` that gives up all its clauses disappears; one that gives up some
/// keeps the rest. An emptied `$and` left behind would be an empty conjunction,
/// which is true -- harmless here and confusing to read in a debugger.
fn extract_exprs(
    reply: *wire.Reply,
    arena: std.mem.Allocator,
    filter: []const bson.Pair,
    out: *std.ArrayListUnmanaged(Expr),
) !?[]const bson.Pair {
    var kept: std.ArrayListUnmanaged(bson.Pair) = .empty;
    for (filter) |p| {
        if (std.mem.eql(u8, p.key, "$expr")) {
            const compiled = (try compile_expr(reply, arena, p.value, "$expr", &.{})) orelse return null;
            try out.append(arena, compiled);
            continue;
        }
        if (std.mem.eql(u8, p.key, "$and") and p.value == .array) {
            var clauses: std.ArrayListUnmanaged(bson.Value) = .empty;
            for (p.value.array) |clause| {
                if (clause != .doc) {
                    try clauses.append(arena, clause);
                    continue;
                }
                const rest = (try extract_exprs(reply, arena, clause.doc, out)) orelse return null;
                if (rest.len > 0) try clauses.append(arena, .{ .doc = rest });
            }
            if (clauses.items.len > 0) {
                try kept.append(arena, .{ .key = p.key, .value = .{ .array = clauses.items } });
            }
            continue;
        }
        try kept.append(arena, p);
    }
    return kept.items;
}

/// A document matched: the filter's own clauses, then every `$expr` the command
/// carries. Both, always -- which is the whole reason this is a function and not
/// a `query.matches_bytes` call at six sites.
fn doc_matches(ctx: *Context, filter: []const bson.Pair, bytes: []const u8) !bool {
    if (!try query.matches_bytes(ctx.gpa, filter, bytes)) return false;
    if (ctx.exprs.len == 0) return true;
    var arena = std.heap.ArenaAllocator.init(ctx.gpa);
    defer arena.deinit();
    const one = [_][]const u8{bytes};
    const ec = EvalCtx{ .arena = arena.allocator(), .coll = null, .src = .{ .bytes = &one }, .i = 0, .diag = &ctx.expr_diag };
    for (ctx.exprs) |e| {
        if (!expr_truthy(try eval_expr(ec, e))) return false;
    }
    return true;
}

/// One statement's refusal, moved out of the reply and into a `writeErrors`
/// entry.
///
/// mongod answers a malformed statement with `ok: 1` and a per-statement
/// entry, not with a command error: the statements around it still run, and
/// under `ordered: false` so do the ones after it. This server answered a
/// command error, so a batch holding one bad statement lost the good ones
/// too -- a data difference, not only a shape one.
///
/// Rendered by running the *same* refusal path and then taking its `code` and
/// `errmsg` back off the reply, so the two shapes cannot drift apart: there is
/// one place that knows what a bad update says.
fn take_write_error(reply: *wire.Reply, mark: usize, statement: usize) !bson.Value {
    var code: i32 = @intFromEnum(ErrorCode.bad_value);
    var errmsg: []const u8 = "";
    for (reply.pairs.items[mark..]) |p| {
        if (std.mem.eql(u8, p.key, "code") and p.value == .int32) code = p.value.int32;
        if (std.mem.eql(u8, p.key, "errmsg") and p.value == .string) errmsg = p.value.string;
    }
    // The strings live in the reply's own arena, so they outlive this
    // truncation; only the pairs pointing at them go away.
    reply.pairs.shrinkRetainingCapacity(mark);
    const e = try reply.arena_alloc().alloc(bson.Pair, 3);
    e[0] = .{ .key = "index", .value = .{ .int32 = @intCast(statement) } };
    e[1] = .{ .key = "code", .value = .{ .int32 = code } };
    e[2] = .{ .key = "errmsg", .value = .{ .string = errmsg } };
    return .{ .doc = e };
}

/// The reply a refused filter gets. Most of these are BadValue; `$type` has
/// two that are not, measured -- an empty array of types is FailedToParse and
/// a bool operand is TypeMismatch.
fn filter_refusal(reply: *wire.Reply, diag: query.FilterDiagnostic) !void {
    const msg = try filter_message(reply.arena_alloc(), diag);
    return switch (diag.kind.code()) {
        9 => failed_to_parse(reply, msg),
        14 => reply.put_error(@intFromEnum(ErrorCode.type_mismatch), "TypeMismatch", msg),
        else => bad_value(reply, msg),
    };
}

/// The sentence a refused filter carries. Shared by every command's filter and
/// by `$pull`'s condition, which is one too.
fn filter_message(arena: std.mem.Allocator, diag: query.FilterDiagnostic) ![]const u8 {
    return switch (diag.kind) {
        .unknown => try std.fmt.allocPrint(
            arena,
            "unknown operator: {s}",
            .{diag.operator},
        ),
        .unknown_top_level => try std.fmt.allocPrint(
            arena,
            "unknown top level operator: {s}. If you have a field name that starts " ++
                "with a '$' symbol, consider using $getField or $setField.",
            .{diag.operator},
        ),
        // No mongod counterpart: it answers these, and this server
        // cannot. Saying so is amendment A6's rule -- the alternative
        // is the empty result that made this whole class invisible.
        .unsupported => try std.fmt.allocPrint(
            arena,
            "{s} is a MongoDB query operator this server does not implement. It is " ++
                "refused rather than answered, because an unimplemented operator that " ++
                "matched nothing would be indistinguishable from a query with no matches.",
            .{diag.operator},
        ),
        .operand_not_array => try std.fmt.allocPrint(
            arena,
            "{s} argument must be an array",
            .{diag.operator},
        ),
        .operand_empty_array => try std.fmt.allocPrint(
            arena,
            "{s} argument must be a non-empty array",
            .{diag.operator},
        ),
        .branch_not_document => try std.fmt.allocPrint(
            arena,
            "{s} argument's entries must be objects",
            .{diag.operator},
        ),
        .not_operand => "$not argument must be a regex or an object",
        .in_needs_array => try std.fmt.allocPrint(
            arena,
            "{s} needs an array",
            .{diag.operator},
        ),
        .all_needs_array => "$all needs an array",
        .size_needs_number => "Failed to parse $size. Expected a number",
        .regex_needs_string => "$regex has to be a string",
        .regex_operand => try std.fmt.allocPrint(
            arena,
            "Can't have RegEx as arg to non-equality predicate over field '{s}'.",
            .{diag.field},
        ),
        .unknown_type_alias => try std.fmt.allocPrint(
            arena,
            "Unknown type name alias: {s}",
            .{diag.detail},
        ),
        .invalid_type_code => try std.fmt.allocPrint(
            arena,
            "Invalid numerical type code: {d}",
            .{diag.number},
        ),
        // Its own sentence, and the advice in it is mongod's.
        .invalid_type_code_zero => "Invalid numerical type code: 0. Instead use {$exists:false}.",
        .type_operand => "type must be represented as a number or a string",
        .type_needs_one => try std.fmt.allocPrint(
            arena,
            "{s} must match at least one type",
            .{diag.field},
        ),
        .mod_not_array => "malformed mod, needs to be an array",
        .mod_too_few => "malformed mod, not enough elements",
        .mod_too_many => "malformed mod, too many elements",
        .mod_divisor_not_number => "malformed mod, divisor not a number",
        .mod_divisor_zero => "divisor cannot be 0",
    };
}

/// A write command's `ordered` flag, which defaults to **true** -- every
/// driver's `insertMany` and `bulkWrite` send an ordered batch unless told
/// otherwise.
///
/// An ordered batch stops at its first failing statement; an unordered one
/// runs the rest. This server ignored the field entirely and always ran the
/// rest, so an ordered `insertMany` that hit a duplicate key still wrote every
/// document after it -- a difference in the *data*, not in the reply.
fn ordered_arg(msg: *wire.Message) bool {
    return bool_arg(msg.body.get("ordered")) orelse true;
}

fn doc_arg(v: ?bson.Value) ?[]const bson.Pair {
    return switch (v orelse return null) {
        .doc => |pairs| pairs,
        else => null,
    };
}

fn str_arg(v: ?bson.Value) ?[]const u8 {
    return switch (v orelse return null) {
        .string => |s| s,
        else => null,
    };
}

fn bool_arg(v: ?bson.Value) ?bool {
    return switch (v orelse return null) {
        .bool => |b| b,
        .int32 => |i| i != 0,
        else => null,
    };
}

fn int_arg(v: ?bson.Value) ?u64 {
    const i = int_value(v) orelse return null;
    return if (i < 0) null else @intCast(i);
}

/// Numeric argument as a signed integer, with no clamping — callers that care
/// about the sign (find's limit, delete's limit, $skip) apply their own rule.
fn int_value(v: ?bson.Value) ?i64 {
    return switch (v orelse return null) {
        .int32 => |i| i,
        .int64 => |i| i,
        // lossyCast saturates instead of trapping on out-of-range doubles.
        .double => |d| std.math.lossyCast(i64, d),
        else => null,
    };
}

/// A `$skip`/`$limit` stage operand: a non-negative document count. Writes
/// the error reply and returns null when the operand is not a number.
/// `$skip` and `$limit`'s operand.
///
/// **This used to clamp a negative to zero**, so `{$limit: -1}` answered an
/// empty result where mongod refuses -- a nonsense request spelled as a
/// legitimate "nothing matched", which is the answer A6 exists to forbid. Every
/// code and sentence below is measured: the two stages have *different* codes
/// for the same mistake, and `{$limit: 0}` has a third code and a sentence that
/// mentions neither the stage nor the value, while `{$skip: 0}` is simply legal.
fn stage_count(reply: *wire.Reply, v: bson.Value, stage: []const u8) !?usize {
    const limit = std.mem.eql(u8, stage, "$limit");
    const code: i32 = if (limit) 5107201 else 5107200;
    const refuse = struct {
        fn f(r: *wire.Reply, c: i32, st: []const u8, why: []const u8, val: bson.Value) !void {
            var buf: std.ArrayListUnmanaged(u8) = .empty;
            try bson.render_pair(st, val, r.arena_alloc(), &buf);
            try r.put_error(
                c,
                try std.fmt.allocPrint(r.arena_alloc(), "Location{d}", .{c}),
                try std.fmt.allocPrint(r.arena_alloc(), "invalid argument to {s} stage: {s}: {s}", .{ st, why, buf.items }),
            );
        }
    }.f;
    switch (v) {
        .int32, .int64 => {},
        .double => |d| if (d != @trunc(d)) {
            try refuse(reply, code, stage, "Expected an integer", v);
            return null;
        },
        else => {
            try refuse(reply, code, stage, "Expected a number in", v);
            return null;
        },
    }
    const n = int_value(v) orelse {
        try refuse(reply, code, stage, "Expected a number in", v);
        return null;
    };
    if (n < 0) {
        try refuse(reply, code, stage, "Expected a non-negative number in", v);
        return null;
    }
    if (limit and n == 0) {
        // 15958, and a sentence that names neither the stage nor the value --
        // measured. `{$skip: 0}` is legal, so this is the one asymmetry.
        try reply.put_error(15958, "Location15958", "the limit must be positive");
        return null;
    }
    return @intCast(n);
}

/// Fetch a batch argument, writing the standard error reply and returning
/// null when it is missing or malformed.
fn batch_arg(
    msg: *wire.Message,
    reply: *wire.Reply,
    cmd: []const u8,
    name: []const u8,
) !?[]const bson.Document {
    return msg.batch(name) catch |err| {
        const arena = reply.arena_alloc();
        const text = switch (err) {
            error.MissingBatch => try std.fmt.allocPrint(arena, "{s} requires {s}", .{ cmd, name }),
            error.BatchNotArray => try std.fmt.allocPrint(arena, "{s} must be an array", .{name}),
            error.BatchElementNotDoc => try std.fmt.allocPrint(arena, "{s} must be documents", .{name}),
            error.OutOfMemory => return error.OutOfMemory,
        };
        try bad_value(reply, text);
        return null;
    };
}

fn invalid_arg(reply: *wire.Reply, msg: []const u8) !void {
    return reply.put_error(@intFromEnum(ErrorCode.invalid_options), "InvalidOptions", msg);
}

fn bad_value(reply: *wire.Reply, msg: []const u8) !void {
    return reply.put_error(@intFromEnum(ErrorCode.bad_value), "BadValue", msg);
}

/// What a hashed index answers for a document holding an array at its path.
/// Measured on mongod 8.3.7: refused when the *document* arrives rather than
/// when the index is created, because there is no single hash for an array.
const hashed_array_message = "hashed indexes do not currently support array values";

/// The createIndexes shape: a command error, because the index does not come
/// into existence at all. Measured, `codeName` included.
fn hashed_array_error(reply: *wire.Reply) !void {
    return reply.put_error(
        @intFromEnum(ErrorCode.hashed_array_value),
        "Location16766",
        hashed_array_message,
    );
}

/// The write shape: one entry in `writeErrors` beside `ok: 1`, so the rest of
/// a batch still lands. A writeError carries no `codeName`, measured.
fn hashed_array_write_error(reply: *wire.Reply, i: usize) !bson.Value {
    const e = try reply.arena_alloc().alloc(bson.Pair, 3);
    e[0] = .{ .key = "index", .value = .{ .int32 = @intCast(i) } };
    e[1] = .{ .key = "code", .value = .{ .int32 = @intFromEnum(ErrorCode.hashed_array_value) } };
    e[2] = .{ .key = "errmsg", .value = .{ .string = hashed_array_message } };
    return .{ .doc = e };
}

fn failed_to_parse(reply: *wire.Reply, msg: []const u8) !void {
    return reply.put_error(@intFromEnum(ErrorCode.failed_to_parse), "FailedToParse", msg);
}

/// The E11000 text, shared by the top-level error reply and the per-document
/// `writeErrors` entries of a batch insert. Uses the collection's
/// dup_index (set by a rejected unique-index write) when the conflict came
/// from a secondary index; otherwise it is the _id_ index. Per-collection
/// so concurrent writers on other collections cannot clobber it.
/// The index a duplicate key violated, as the two documents mongod sends
/// beside every 11000: `keyPattern` is the index's key spec with its directions
/// intact, `keyValue` is the offending document's values for those paths.
///
/// They are the only part of that answer a client can read without parsing
/// English -- *which* unique index rejected the write, and on what -- and they
/// were missing here until `tests/spec/retryable/` compared a reply whole. The
/// four driver-based corpora match through the driver's own error object and
/// never see them.
const DupKey = struct {
    pattern: []const bson.Pair,
    value: []const bson.Pair,
};

fn dup_key_fields(
    ctx: *Context,
    reply: *wire.Reply,
    db_name: []const u8,
    coll_name: []const u8,
    doc: *const bson.Document,
) !DupKey {
    const arena = reply.arena_alloc();
    const id_only = struct {
        fn at(a: std.mem.Allocator, id: bson.Value) !DupKey {
            const pattern = try a.alloc(bson.Pair, 1);
            pattern[0] = .{ .key = "_id", .value = .{ .int32 = 1 } };
            const value = try a.alloc(bson.Pair, 1);
            value[0] = .{ .key = "_id", .value = id };
            return .{ .pattern = pattern, .value = value };
        }
    }.at;

    const coll = ctx.engine.get_collection(db_name, coll_name) orelse
        return id_only(arena, doc.get("_id") orelse bson.Value.null);
    const name = coll.dup_index orelse
        return id_only(arena, doc.get("_id") orelse bson.Value.null);
    const ix = coll.find_index(name) orelse
        return id_only(arena, doc.get("_id") orelse bson.Value.null);

    const pattern = try arena.alloc(bson.Pair, ix.keys.len);
    const value = try arena.alloc(bson.Pair, ix.keys.len);
    for (ix.keys, 0..) |k, i| {
        pattern[i] = .{ .key = k.path, .value = k.pattern_value() };
        // A path the document does not have reads as `null`, which is also the
        // value the index stored for it -- measured, and the reason a second
        // document missing the same paths collides with the first.
        var values: std.ArrayListUnmanaged(bson.Value) = .empty;
        defer values.deinit(arena);
        try query.collect_values(arena, doc.pairs, k.path, &values, 0);
        value[i] = .{
            .key = k.path,
            .value = if (values.items.len > 0) values.items[0] else bson.Value.null,
        };
    }
    return .{ .pattern = pattern, .value = value };
}

/// Append `keyPattern` and `keyValue` to a writeError or a command error, which
/// carry them identically.
fn put_dup_key(pairs: []bson.Pair, at: usize, dup: DupKey) void {
    pairs[at] = .{ .key = "keyPattern", .value = .{ .doc = dup.pattern } };
    pairs[at + 1] = .{ .key = "keyValue", .value = .{ .doc = dup.value } };
}

fn duplicate_key_message(
    ctx: *Context,
    reply: *wire.Reply,
    db_name: []const u8,
    coll_name: []const u8,
    doc: *const bson.Document,
) ![]const u8 {
    var index_name: []const u8 = "_id_";
    var key_text: []const u8 = undefined;
    const coll = ctx.engine.get_collection(db_name, coll_name);
    if (coll) |c| {
        if (c.dup_index) |name| {
            index_name = name;
            key_text = try render_dup_key(ctx, reply, db_name, coll_name, name, doc);
            return e11000_message(reply, db_name, coll_name, index_name, key_text);
        }
    }
    key_text = try serialize_value_compact(reply, doc.get("_id") orelse bson.Value.null);
    return e11000_message(reply, db_name, coll_name, index_name, key_text);
}

/// Render the dup key of a secondary index from the offending document: the
/// document's values for the index key pattern.
fn render_dup_key(
    ctx: *Context,
    reply: *wire.Reply,
    db_name: []const u8,
    coll_name: []const u8,
    index_name: []const u8,
    doc: *const bson.Document,
) ![]const u8 {
    const arena = reply.arena_alloc();
    const coll = ctx.engine.get_collection(db_name, coll_name) orelse
        // Index not found (defensive): fall back to the document's _id.
        return serialize_value_compact(reply, doc.get("_id") orelse bson.Value.null);
    const ix = coll.find_index(index_name) orelse
        return serialize_value_compact(reply, doc.get("_id") orelse bson.Value.null);

    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(arena);
    try out.append(arena, '{');
    for (ix.keys, 0..) |k, i| {
        if (i > 0) try out.appendSlice(arena, ", ");
        try out.appendSlice(arena, k.path);
        try out.appendSlice(arena, ": ");
        var values: std.ArrayListUnmanaged(bson.Value) = .empty;
        defer values.deinit(arena);
        try query.collect_values(arena, doc.pairs, k.path, &values, 0);
        const v: bson.Value = if (values.items.len > 0) values.items[0] else .null;
        try out.appendSlice(arena, try serialize_value_compact(reply, v));
    }
    try out.append(arena, '}');
    return out.toOwnedSlice(arena);
}

fn duplicate_key_error(
    ctx: *Context,
    reply: *wire.Reply,
    db_name: []const u8,
    coll_name: []const u8,
    doc: *const bson.Document,
) !void {
    const msg_text = try duplicate_key_message(ctx, reply, db_name, coll_name, doc);
    try reply.put_error(@intFromEnum(ErrorCode.duplicate_key), "DuplicateKey", msg_text);
    // A command error carries the same two fields a writeError does -- measured
    // on `findAndModify`, which has no writeErrors array to put them in.
    const dup = try dup_key_fields(ctx, reply, db_name, coll_name, doc);
    try reply.put("keyPattern", .{ .doc = dup.pattern });
    try reply.put("keyValue", .{ .doc = dup.value });
}

/// Compact extended-JSON-ish rendering of a value for error messages.
fn serialize_value_compact(reply: *wire.Reply, v: bson.Value) ![]const u8 {
    const arena = reply.arena_alloc();
    return switch (v) {
        .int32 => |i| try std.fmt.allocPrint(arena, "{d}", .{i}),
        .int64 => |i| try std.fmt.allocPrint(arena, "{d}", .{i}),
        .double => |d| try std.fmt.allocPrint(arena, "{d}", .{d}),
        .string => |s| try std.fmt.allocPrint(arena, "'{s}'", .{s}),
        .bool => |b| try std.fmt.allocPrint(arena, "{}", .{b}),
        .object_id => |oid| blk: {
            const hex = std.fmt.bytesToHex(oid[0..], .lower);
            break :blk try std.fmt.allocPrint(arena, "ObjectId('{s}')", .{hex});
        },
        else => "{ ... }",
    };
}

/// Build a { id: <n>, ns: "...", <batch_key>: [...] } cursor document.
pub fn cursor_doc(
    reply: *wire.Reply,
    cursor_id: i64,
    ns: []const u8,
    batch_key: []const u8,
    docs: []const bson.Value,
) ![]const bson.Pair {
    const c = try reply.arena_alloc().alloc(bson.Pair, 3);
    c[0] = .{ .key = "id", .value = .{ .int64 = cursor_id } };
    c[1] = .{ .key = "ns", .value = .{ .string = ns } };
    c[2] = .{ .key = batch_key, .value = .{ .array = docs } };
    return c;
}

fn format_namespace(reply: *wire.Reply, db_name: []const u8, coll_name: []const u8) ![]const u8 {
    return std.fmt.allocPrint(reply.arena_alloc(), "{s}.{s}", .{ db_name, coll_name });
}

fn int_array(reply: *wire.Reply, values: []const i32) ![]const bson.Value {
    const out = try reply.arena_alloc().alloc(bson.Value, values.len);
    for (values, 0..) |v, i| out[i] = .{ .int32 = v };
    return out;
}

fn str_array(reply: *wire.Reply, values: []const []const u8) ![]const bson.Value {
    const out = try reply.arena_alloc().alloc(bson.Value, values.len);
    for (values, 0..) |v, i| out[i] = .{ .string = try reply.arena_alloc().dupe(u8, v) };
    return out;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

/// Temp-log-backed engine plus the Context a command test dispatches with.
const TestDb = struct {
    tmp: std.testing.TmpDir,
    path: []u8,
    engine: db.Engine,
    gen: bson.ObjectIdGen,

    fn init(io: std.Io) !TestDb {
        const tmp = std.testing.tmpDir(.{});
        const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/cmd.log", .{tmp.sub_path});
        return .{
            .tmp = tmp,
            .path = path,
            .engine = try db.Engine.open(testing.allocator, io, path),
            .gen = bson.ObjectIdGen.init(io),
        };
    }

    fn deinit(self: *TestDb) void {
        self.engine.deinit();
        self.tmp.cleanup();
        testing.allocator.free(self.path);
    }

    fn ctx(self: *TestDb, io: std.Io) Context {
        return test_ctx(io, &self.engine, &self.gen, 1);
    }
};

fn test_ctx(io: std.Io, engine: *db.Engine, gen: *bson.ObjectIdGen, connection_id: u32) Context {
    return .{
        .gpa = testing.allocator,
        .io = io,
        .oid_gen = gen,
        .connection_id = connection_id,
        .client_desc = "127.0.0.1:0",
        .engine = engine,
        .server_start = std.Io.Timestamp.now(io, .real),
        // **The shipped default.** This was null, which modelled a standalone --
        // and P0's gate exposed what that meant: eight tests were exercising
        // transactions and retryable writes, which only a replica set member
        // offers, against a context that said it was not one. They passed
        // because nothing enforced the claim in that direction. A test context
        // that does not match what the binary starts as is testing a
        // configuration nobody runs.
        .repl_set = "multifora",
    };
}

test "every operator that indexes a fixed argument declares its arity" {
    // The rule this test exists to keep, stated as a test because a comment did
    // not: **an operator whose evaluation reads `args` at a fixed position owes
    // an entry in `op_arity`.** Six comparisons did not have one, the evaluator
    // read `args[1]` for all of them, and `{$eq: "x"}` -- a string where an array
    // of two belongs -- indexed past the end. In ReleaseFast that is not a panic,
    // it is the process: an ordinary `aggregate` from any client killed the
    // server.
    const fixed = [_]OpKind{
        .literal,           .not,              .subtract,           .divide,
        .mod,               .cmp,              .eq,                 .ne,
        .lt,                .lte,              .gt,                 .gte,
        .cond,              .size,             .is_array,           .first_elem,
        .last_elem,         .reverse_array,    .object_to_array,    .array_to_object,
        .all_elements_true, .any_element_true, .array_elem_at,      .in_array,
        .set_difference,    .set_is_subset,
        // The arithmetic and trigonometry family: every one of these reads
        // `args[0]`, and `$pow`, `$log` and `$atan2` read `args[1]` too.
           .abs,                .ceil,
        .floor,             .sqrt,             .exp,                .ln,
        .log10,             .is_number,        .sin,                .cos,
        .tan,               .asin,             .acos,               .atan,
        .sinh,              .cosh,             .tanh,               .asinh,
        .acosh,             .atanh,            .degrees_to_radians, .radians_to_degrees,
        .pow,               .log,              .atan2,
    };
    for (fixed) |kind| {
        errdefer std.debug.print("kind: {s}\n", .{@tagName(kind)});
        try testing.expect(op_arity(kind) != null);
    }
    // `$slice`, `$range` and `$indexOfArray` read `args[1]` unconditionally and
    // `args[2]`/`args[3]` when present, so a *floor* discharges the same debt --
    // and it must be a floor of at least two, which is the part worth pinning:
    // a span with `min = 1` would put `$slice` back where `$eq` was.
    // `$round` and `$trunc` join them: both read `args[0]` always and `args[1]`
    // when there is one, so a floor of *one* is what they owe rather than two.
    const spanned = [_]OpKind{ .slice_array, .range, .index_of_array, .round, .trunc };
    for (spanned) |kind| {
        errdefer std.debug.print("kind: {s}\n", .{@tagName(kind)});
        const span = op_arity_span(kind) orelse return error.TestUnexpectedResult;
        try testing.expect(span.min >= 1);
        try testing.expect(op_arity(kind) == null);
    }
    // And the ones that iterate are legitimately variadic, so they must *not*
    // be pinned to a count -- `{$add: [1, 2, 3]}` is three operands and legal.
    const variadic = [_]OpKind{
        .add,        .multiply,      .all_of,    .any_of,
        .if_null,    .switch_,       .set_union, .set_intersection,
        .set_equals, .concat_arrays,
    };
    for (variadic) |kind| {
        errdefer std.debug.print("kind: {s}\n", .{@tagName(kind)});
        try testing.expect(op_arity(kind) == null);
    }
}

test "a bound variable lives for its body and no longer, and an unbound one never runs" {
    // The invariant the array family added: `$filter`, `$map` and `$reduce`
    // bind a variable *for their body*, and the binding is a compile-time
    // scope rather than a runtime lookup.
    //
    // Why that distinction is the whole test: a runtime lookup would answer a
    // pipeline naming an unbound `$$q` with an empty result over an empty
    // collection, because nothing would ever evaluate it. mongod refuses such
    // a pipeline before reading a document, and so does this -- which is the
    // difference between "no matches" and "you wrote that wrong", and A6 says
    // the second must never be spelled as the first.
    //
    // Mutation check: pass `scope` instead of `inner` when compiling a
    // binder's body and the first case below refuses `$$this`; keep the scope
    // but resolve names at evaluation time and the *empty*-collection case
    // stops refusing, which is the failure no corpus over a populated
    // collection can see.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "c", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "a", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 }, .{ .int32 = 3 } } } },
        } },
    });

    const Agg = struct {
        fn run(c: *Context, coll: []const u8, project: bson.Value) !wire.Reply {
            const pipeline = [_]bson.Value{.{ .doc = &.{.{ .key = "$project", .value = .{ .doc = &.{
                .{ .key = "r", .value = project },
            } } }} }};
            var msg = try parse_fake_msg("aggregate", .{ .string = coll }, &.{
                .{ .key = "pipeline", .value = .{ .array = &pipeline } },
                .{ .key = "cursor", .value = .{ .doc = &.{} } },
            });
            defer msg.deinit();
            var reply = wire.Reply.init(testing.allocator);
            errdefer reply.deinit();
            try dispatch(c, &msg, &reply);
            return reply;
        }
        fn first(reply: *const wire.Reply) bson.Value {
            const cur = bson.get_pair(reply.pairs.items, "cursor").?.doc;
            return bson.get_pair(bson.get_pair(cur, "firstBatch").?.array[0].doc, "r").?;
        }
        fn code(reply: *const wire.Reply) i32 {
            return bson.get_pair(reply.pairs.items, "code").?.int32;
        }
    };

    // The body sees the binding.
    {
        var reply = try Agg.run(&ctx, "c", .{ .doc = &.{.{ .key = "$map", .value = .{ .doc = &.{
            .{ .key = "input", .value = .{ .string = "$a" } },
            .{ .key = "in", .value = .{ .doc = &.{.{ .key = "$add", .value = .{ .array = &.{ .{ .string = "$$this" }, .{ .int32 = 10 } } } }} } },
        } } }} });
        defer reply.deinit();
        const out = Agg.first(&reply).array;
        try testing.expectEqual(@as(usize, 3), out.len);
        try testing.expectEqual(@as(i32, 11), out[0].int32);
        try testing.expectEqual(@as(i32, 13), out[2].int32);
    }

    // ...and nothing outside it does. `$$this` one stage later is not bound by
    // the `$map` that has finished, so the whole pipeline is refused.
    {
        var reply = try Agg.run(&ctx, "c", .{ .string = "$$this" });
        defer reply.deinit();
        try testing.expectEqual(@as(i32, 17276), Agg.code(&reply));
    }

    // `$reduce`'s `initialValue` is compiled *outside* the scope its body gets:
    // the accumulator does not exist until the fold starts, and mongod agrees.
    {
        var reply = try Agg.run(&ctx, "c", .{ .doc = &.{.{ .key = "$reduce", .value = .{ .doc = &.{
            .{ .key = "input", .value = .{ .string = "$a" } },
            .{ .key = "initialValue", .value = .{ .string = "$$this" } },
            .{ .key = "in", .value = .{ .int32 = 1 } },
        } } }} });
        defer reply.deinit();
        try testing.expectEqual(@as(i32, 17276), Agg.code(&reply));
    }

    // An inner binder shadows an outer one and gives it back afterwards. The
    // outer `$$o` is a document, the inner `$$this` an element of `a`, and the
    // sum below is only right if neither read the other's binding.
    {
        var reply = try Agg.run(&ctx, "c", .{ .doc = &.{.{ .key = "$map", .value = .{ .doc = &.{
            .{ .key = "input", .value = .{ .string = "$a" } },
            .{ .key = "as", .value = .{ .string = "o" } },
            .{ .key = "in", .value = .{ .doc = &.{.{ .key = "$reduce", .value = .{ .doc = &.{
                .{ .key = "input", .value = .{ .string = "$a" } },
                .{ .key = "initialValue", .value = .{ .string = "$$o" } },
                .{ .key = "in", .value = .{ .doc = &.{.{ .key = "$add", .value = .{ .array = &.{ .{ .string = "$$value" }, .{ .string = "$$this" } } } }} } },
            } } }} } },
        } } }} });
        defer reply.deinit();
        const out = Agg.first(&reply).array;
        // Each element of `a` seeds a fold over 1+2+3, so 1+6, 2+6, 3+6.
        try testing.expectEqual(@as(i32, 7), out[0].int32);
        try testing.expectEqual(@as(i32, 8), out[1].int32);
        try testing.expectEqual(@as(i32, 9), out[2].int32);
    }

    // The one that needs an *empty* collection: a pipeline naming a variable
    // nobody bound is refused even though no document would ever evaluate it.
    {
        var msg = try parse_fake_msg("create", .{ .string = "empty" }, &.{});
        defer msg.deinit();
        var made = wire.Reply.init(testing.allocator);
        defer made.deinit();
        try dispatch(&ctx, &msg, &made);
    }
    {
        var reply = try Agg.run(&ctx, "empty", .{ .doc = &.{.{ .key = "$filter", .value = .{ .doc = &.{
            .{ .key = "input", .value = .{ .string = "$a" } },
            .{ .key = "cond", .value = .{ .string = "$$q" } },
        } } }} });
        defer reply.deinit();
        try testing.expectEqual(@as(i32, 17276), Agg.code(&reply));
    }

    // ...and again over a collection that does not exist at all, which used to
    // be answered `[]` because the aggregate returned before the pipeline was
    // ever compiled. Same refusal, and it must stay the same: a namespace that
    // is not there is a reason to have no documents, never a reason to stop
    // judging what was asked.
    {
        var reply = try Agg.run(&ctx, "nosuch", .{ .doc = &.{.{ .key = "$filter", .value = .{ .doc = &.{
            .{ .key = "input", .value = .{ .string = "$a" } },
            .{ .key = "cond", .value = .{ .string = "$$q" } },
        } } }} });
        defer reply.deinit();
        try testing.expectEqual(@as(i32, 17276), Agg.code(&reply));
    }

    // And a well-formed pipeline over that same absent namespace is still an
    // empty cursor rather than an error -- the fix must not turn "no documents"
    // into "no such thing".
    {
        var reply = try Agg.run(&ctx, "nosuch", .{ .string = "$a" });
        defer reply.deinit();
        const cur = bson.get_pair(reply.pairs.items, "cursor").?.doc;
        try testing.expectEqual(@as(usize, 0), bson.get_pair(cur, "firstBatch").?.array.len);
        try testing.expectEqual(@as(f64, 1), bson.get_pair(reply.pairs.items, "ok").?.double);
    }
}

test "arithmetic returns the type its operands justify, and $group refuses in other words" {
    // Two invariants the corpus cannot hold, for two different reasons.
    //
    // **The return type.** The unified test format compares numbers *by value*
    // -- `run.js`'s `numeric()` widens an Int32, a Long and a Double to one JS
    // number before comparing -- so a corpus case cannot tell an int32 `3` from
    // a double `3`. This family's whole difficulty is exactly that distinction:
    // int + int is an int until it overflows to a long, a long overflows to a
    // double, `$divide` is *always* a double even when exact, and `$ceil` of a
    // double is a double. So the types are pinned here, against the BSON tag.
    //
    // **The two engines.** mongod runs a `$group`'s expressions in its
    // slot-based engine, which answers a *type* error with a different code and
    // different words while agreeing on every *domain* error. Both are asserted
    // below, because a server that answered one of them everywhere would be
    // wrong half the time -- and the corpus does hold this one, so this test is
    // the cheaper place to notice it breaking.
    //
    // Mutation check: make `num_binop` compute in f64 throughout and the int
    // cases fall to double; make `$divide` use `numeric_value` and the exact
    // division comes back int32; drop `.grouped` from `run_group`'s context and
    // the last two assertions get the `$project` codes.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "c", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "i", .value = .{ .int32 = 7 } },
            .{ .key = "l", .value = .{ .int64 = 7 } },
            .{ .key = "d", .value = .{ .double = 2.5 } },
            .{ .key = "s", .value = .{ .string = "x" } },
        } },
    });

    const Agg = struct {
        fn project(c: *Context, expr: bson.Value) !wire.Reply {
            const pipeline = [_]bson.Value{.{ .doc = &.{.{ .key = "$project", .value = .{ .doc = &.{
                .{ .key = "r", .value = expr },
            } } }} }};
            return run(c, &pipeline);
        }
        /// The same expression as a `$group` key, which is where the other
        /// engine's codes come from.
        fn grouped(c: *Context, expr: bson.Value) !wire.Reply {
            const pipeline = [_]bson.Value{.{ .doc = &.{.{ .key = "$group", .value = .{ .doc = &.{
                .{ .key = "_id", .value = expr },
            } } }} }};
            return run(c, &pipeline);
        }
        fn run(c: *Context, pipeline: []const bson.Value) !wire.Reply {
            var msg = try parse_fake_msg("aggregate", .{ .string = "c" }, &.{
                .{ .key = "pipeline", .value = .{ .array = pipeline } },
                .{ .key = "cursor", .value = .{ .doc = &.{} } },
            });
            defer msg.deinit();
            var reply = wire.Reply.init(testing.allocator);
            errdefer reply.deinit();
            try dispatch(c, &msg, &reply);
            return reply;
        }
        fn value(reply: *const wire.Reply, key: []const u8) bson.Value {
            const cur = bson.get_pair(reply.pairs.items, "cursor").?.doc;
            return bson.get_pair(bson.get_pair(cur, "firstBatch").?.array[0].doc, key).?;
        }
        fn code(reply: *const wire.Reply) i32 {
            return bson.get_pair(reply.pairs.items, "code").?.int32;
        }
    };

    // Every operand list below is written out as a literal. A helper returning
    // `&.{ a, b }` from its parameters was the first attempt and it returns a
    // pointer into its own frame -- the slice dangled, and the first case read
    // whatever was left there and reported a double.
    const Case = struct { name: []const u8, expr: bson.Value, want: std.meta.Tag(bson.Value) };
    const cases = [_]Case{
        // int and int stay int; past int32 the *same* operator answers a long,
        // and past int64 a double -- neither is an error.
        .{ .name = "int + int", .expr = .{ .doc = &.{.{ .key = "$add", .value = .{ .array = &.{ .{ .int32 = 7 }, .{ .int32 = 7 } } } }} }, .want = .int32 },
        .{ .name = "int32 overflow", .expr = .{ .doc = &.{.{ .key = "$add", .value = .{ .array = &.{ .{ .int32 = 2147483647 }, .{ .int32 = 1 } } } }} }, .want = .int64 },
        .{ .name = "int64 overflow", .expr = .{ .doc = &.{.{ .key = "$add", .value = .{ .array = &.{ .{ .int64 = 9223372036854775807 }, .{ .int32 = 1 } } } }} }, .want = .double },
        .{ .name = "int + long", .expr = .{ .doc = &.{.{ .key = "$add", .value = .{ .array = &.{ .{ .int32 = 7 }, .{ .int64 = 7 } } } }} }, .want = .int64 },
        .{ .name = "int + double", .expr = .{ .doc = &.{.{ .key = "$add", .value = .{ .array = &.{ .{ .int32 = 7 }, .{ .double = 2.5 } } } }} }, .want = .double },
        // `$divide` is the exception: always a double, even when it divides
        // exactly. The old evaluator answered int32 here.
        .{ .name = "divide exactly", .expr = .{ .doc = &.{.{ .key = "$divide", .value = .{ .array = &.{ .{ .int32 = 6 }, .{ .int32 = 3 } } } }} }, .want = .double },
        // `$mod` keeps the wider of the two integer types.
        .{ .name = "mod ints", .expr = .{ .doc = &.{.{ .key = "$mod", .value = .{ .array = &.{ .{ .int32 = 7 }, .{ .int32 = 3 } } } }} }, .want = .int32 },
        .{ .name = "mod long", .expr = .{ .doc = &.{.{ .key = "$mod", .value = .{ .array = &.{ .{ .int64 = 7 }, .{ .int32 = 3 } } } }} }, .want = .int64 },
        // The rounding family hands back what it was given, so a whole double
        // stays a double.
        .{ .name = "ceil of double", .expr = .{ .doc = &.{.{ .key = "$ceil", .value = .{ .double = 2.5 } }} }, .want = .double },
        .{ .name = "ceil of int", .expr = .{ .doc = &.{.{ .key = "$ceil", .value = .{ .int32 = 7 } }} }, .want = .int32 },
        .{ .name = "abs of long", .expr = .{ .doc = &.{.{ .key = "$abs", .value = .{ .int64 = -7 } }} }, .want = .int64 },
        .{ .name = "abs of int32 min", .expr = .{ .doc = &.{.{ .key = "$abs", .value = .{ .int32 = -2147483648 } }} }, .want = .int64 },
        // `$pow` follows multiplication's widening, and a negative exponent
        // leaves the integers behind entirely.
        .{ .name = "pow ints", .expr = .{ .doc = &.{.{ .key = "$pow", .value = .{ .array = &.{ .{ .int32 = 2 }, .{ .int32 = 10 } } } }} }, .want = .int32 },
        .{ .name = "pow past int32", .expr = .{ .doc = &.{.{ .key = "$pow", .value = .{ .array = &.{ .{ .int32 = 2 }, .{ .int32 = 62 } } } }} }, .want = .int64 },
        .{ .name = "pow negative exponent", .expr = .{ .doc = &.{.{ .key = "$pow", .value = .{ .array = &.{ .{ .int32 = 2 }, .{ .int32 = -1 } } } }} }, .want = .double },
        // Everything transcendental answers a double whatever it was handed.
        .{ .name = "sqrt of int", .expr = .{ .doc = &.{.{ .key = "$sqrt", .value = .{ .int32 = 16 } }} }, .want = .double },
        .{ .name = "sin of int", .expr = .{ .doc = &.{.{ .key = "$sin", .value = .{ .int32 = 0 } }} }, .want = .double },
    };
    for (cases) |c| {
        errdefer std.debug.print("case: {s}\n", .{c.name});
        var reply = try Agg.project(&ctx, c.expr);
        defer reply.deinit();
        try testing.expectEqual(c.want, std.meta.activeTag(Agg.value(&reply, "r")));
    }

    // Three values, not types: the rules a reader would most likely write down
    // wrongly from memory. `$round` is **half to even**, so 2.5 goes *down*;
    // `$mod` truncates toward zero, so -7 mod 3 is -1 and not 2; and `$trunc`
    // with a precision keeps the digits rather than rounding them.
    {
        const values = [_]struct { name: []const u8, expr: bson.Value, want: f64 }{
            .{ .name = "round 2.5 down", .expr = .{ .doc = &.{.{ .key = "$round", .value = .{ .double = 2.5 } }} }, .want = 2 },
            .{ .name = "round 3.5 up", .expr = .{ .doc = &.{.{ .key = "$round", .value = .{ .double = 3.5 } }} }, .want = 4 },
            .{ .name = "round -2.5 toward even", .expr = .{ .doc = &.{.{ .key = "$round", .value = .{ .double = -2.5 } }} }, .want = -2 },
            .{ .name = "trunc keeps digits", .expr = .{ .doc = &.{.{ .key = "$trunc", .value = .{ .array = &.{ .{ .double = 3.14159 }, .{ .int32 = 2 } } } }} }, .want = 3.14 },
        };
        for (values) |v| {
            errdefer std.debug.print("value case: {s}\n", .{v.name});
            var reply = try Agg.project(&ctx, v.expr);
            defer reply.deinit();
            try testing.expectEqual(v.want, Agg.value(&reply, "r").double);
        }
        // `$mod` keeps its int32 type, so it is read as one.
        var reply = try Agg.project(&ctx, .{ .doc = &.{.{ .key = "$mod", .value = .{ .array = &.{ .{ .int32 = -7 }, .{ .int32 = 3 } } } }} });
        defer reply.deinit();
        try testing.expectEqual(@as(i32, -1), Agg.value(&reply, "r").int32);
    }

    // A type error in a `$project` and the same one in a `$group`: two codes.
    {
        const bad_add = bson.Value{ .doc = &.{.{ .key = "$add", .value = .{ .array = &.{ .{ .string = "x" }, .{ .int32 = 1 } } } }} };
        var a = try Agg.project(&ctx, bad_add);
        defer a.deinit();
        try testing.expectEqual(@as(i32, 14), Agg.code(&a));
        var b = try Agg.grouped(&ctx, bad_add);
        defer b.deinit();
        try testing.expectEqual(@as(i32, 7157723), Agg.code(&b));
    }
    // ...and a *domain* error, which is the same number in both. This pair is
    // the whole reason the table is per-operator and not a blanket rule.
    {
        const bad_sqrt = bson.Value{ .doc = &.{.{ .key = "$sqrt", .value = .{ .int32 = -1 } }} };
        var a = try Agg.project(&ctx, bad_sqrt);
        defer a.deinit();
        try testing.expectEqual(@as(i32, 28714), Agg.code(&a));
        var b = try Agg.grouped(&ctx, bad_sqrt);
        defer b.deinit();
        try testing.expectEqual(@as(i32, 28714), Agg.code(&b));
    }
}

test "the civil calendar round-trips, and a date before 1970 keeps a positive time of day" {
    // The calendar arithmetic `$toString` and `$toDate` are built on, checked
    // where a corpus cannot reach it: over every day of two centuries, and at
    // the anchors that catch the two mistakes this code invites.
    //
    // **Floor division, not truncating division.** A negative millisecond count
    // divided the C way gives a negative remainder, so 1969-12-31T23:59:59Z
    // comes out as a *negative* time of day and the date lands a day late. Every
    // hand-rolled version of this has that bug; the assertion below is the one
    // that catches it.
    //
    // Mutation check: change either `@divFloor` in `Broken.of` to `@divTrunc` and
    // the pre-epoch cases fail; drop the `- 1` from the leap-year adjustment in
    // `days_from_civil` and the 2000-02-29 anchor fails while the round-trip
    // still passes, which is why both are here.

    // Every day from 1900 through 2099, there and back.
    {
        var day = days_from_civil(1900, 1, 1);
        const last = days_from_civil(2099, 12, 31);
        var expect_y: i64 = 1900;
        var expect_m: u8 = 1;
        var expect_d: u8 = 1;
        while (day <= last) : (day += 1) {
            const civil = civil_from_days(day);
            try testing.expectEqual(expect_y, civil.y);
            try testing.expectEqual(expect_m, civil.m);
            try testing.expectEqual(expect_d, civil.d);
            // The expected date is advanced independently, so a shared error in
            // both directions cannot hide.
            const leap = (@rem(expect_y, 4) == 0 and @rem(expect_y, 100) != 0) or @rem(expect_y, 400) == 0;
            const in_month: u8 = switch (expect_m) {
                1, 3, 5, 7, 8, 10, 12 => 31,
                4, 6, 9, 11 => 30,
                else => if (leap) 29 else 28,
            };
            expect_d += 1;
            if (expect_d > in_month) {
                expect_d = 1;
                expect_m += 1;
                if (expect_m > 12) {
                    expect_m = 1;
                    expect_y += 1;
                }
            }
        }
    }

    // The anchors. 2000 is a leap year and 1900 is not, which is the rule a
    // simple `% 4` gets wrong in exactly one of the two.
    try testing.expectEqual(@as(i64, 0), days_from_civil(1970, 1, 1));
    try testing.expectEqual(@as(i64, 11016), days_from_civil(2000, 2, 29));
    try testing.expectEqual(@as(i64, -25508), days_from_civil(1900, 3, 1));
    try testing.expectEqual(@as(u8, 29), civil_from_days(11016).d);

    var buf: [64]u8 = undefined;
    // The measured shape, milliseconds always present.
    try testing.expectEqualStrings("2020-01-02T03:04:05.678Z", format_iso8601(1577934245678, &buf));
    try testing.expectEqualStrings("1970-01-01T00:00:00.000Z", format_iso8601(0, &buf));
    // One second before the epoch: the date must be the last day of 1969 and the
    // time must be 23:59:59, not 1970-01-01 with a negative clock.
    try testing.expectEqualStrings("1969-12-31T23:59:59.000Z", format_iso8601(-1000, &buf));
    try testing.expectEqualStrings("1969-12-31T23:59:59.999Z", format_iso8601(-1, &buf));
    try testing.expectEqualStrings("1900-01-01T00:00:00.000Z", format_iso8601(-2208988800000, &buf));

    // The four string forms `$toDate` accepts, and the offset's direction: an
    // offset ahead of UTC is *subtracted* to get there.
    try testing.expectEqual(@as(?i64, 1577934245678), parse_iso8601("2020-01-02T03:04:05.678Z"));
    try testing.expectEqual(@as(?i64, 1577923200000), parse_iso8601("2020-01-02"));
    try testing.expectEqual(@as(?i64, 1577934245000), parse_iso8601("2020-01-02T03:04:05"));
    try testing.expectEqual(@as(?i64, 1577927045000), parse_iso8601("2020-01-02T03:04:05+02:00"));
    try testing.expectEqual(@as(?i64, 1577941445000), parse_iso8601("2020-01-02T03:04:05-02:00"));
    try testing.expectEqual(@as(?i64, null), parse_iso8601("x"));
    try testing.expectEqual(@as(?i64, null), parse_iso8601("2020-13-01"));
    try testing.expectEqual(@as(?i64, null), parse_iso8601("2020-01-02T03:04"));

    // And a round-trip through both, at a spread of instants including two
    // before the epoch.
    for ([_]i64{ 0, -1, -1000, 1577934245678, -2208988800000, 253402300799999 }) |ms| {
        const text = format_iso8601(ms, &buf);
        errdefer std.debug.print("ms {d} formatted as {s}\n", .{ ms, text });
        try testing.expectEqual(@as(?i64, ms), parse_iso8601(text));
    }
}

test "a conversion answers the target's own type, and onError tells absent from null" {
    // What the corpus cannot hold, again: the runner compares numbers by value,
    // so a `$convert` to long that answered an int32 would pass every case in
    // `conversions.json`. The tags are asserted here instead.
    //
    // The second half is the `$convert` distinction that a null check cannot
    // express: **absent and present-but-null are different**. `{onError: null}`
    // turns a failed conversion into null; no `onError` at all lets it refuse.
    //
    // Mutation check: make `$convert` read `onError` by testing the evaluated
    // value for null instead of by its presence flag, and the third case below
    // starts refusing where it should answer null.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "c", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "s", .value = .{ .string = "42" } },
            .{ .key = "bad", .value = .{ .string = "x" } },
        } },
    });

    const Agg = struct {
        fn project(c: *Context, expr: bson.Value) !wire.Reply {
            const pipeline = [_]bson.Value{.{ .doc = &.{.{ .key = "$project", .value = .{ .doc = &.{
                .{ .key = "r", .value = expr },
            } } }} }};
            var msg = try parse_fake_msg("aggregate", .{ .string = "c" }, &.{
                .{ .key = "pipeline", .value = .{ .array = &pipeline } },
                .{ .key = "cursor", .value = .{ .doc = &.{} } },
            });
            defer msg.deinit();
            var reply = wire.Reply.init(testing.allocator);
            errdefer reply.deinit();
            try dispatch(c, &msg, &reply);
            return reply;
        }
        fn value(reply: *const wire.Reply) ?bson.Value {
            const cur = bson.get_pair(reply.pairs.items, "cursor") orelse return null;
            const batch = bson.get_pair(cur.doc, "firstBatch").?.array;
            return bson.get_pair(batch[0].doc, "r");
        }
        fn code(reply: *const wire.Reply) ?i32 {
            const c = bson.get_pair(reply.pairs.items, "code") orelse return null;
            return c.int32;
        }
    };

    const cases = [_]struct { name: []const u8, expr: bson.Value, want: std.meta.Tag(bson.Value) }{
        .{ .name = "to int", .expr = .{ .doc = &.{.{ .key = "$toInt", .value = .{ .string = "$s" } }} }, .want = .int32 },
        .{ .name = "to long", .expr = .{ .doc = &.{.{ .key = "$toLong", .value = .{ .string = "$s" } }} }, .want = .int64 },
        .{ .name = "to double", .expr = .{ .doc = &.{.{ .key = "$toDouble", .value = .{ .string = "$s" } }} }, .want = .double },
        .{ .name = "to bool", .expr = .{ .doc = &.{.{ .key = "$toBool", .value = .{ .string = "$s" } }} }, .want = .bool },
        .{ .name = "to string", .expr = .{ .doc = &.{.{ .key = "$toString", .value = .{ .int32 = 7 } }} }, .want = .string },
        .{ .name = "to date", .expr = .{ .doc = &.{.{ .key = "$toDate", .value = .{ .int64 = 0 } }} }, .want = .datetime },
        .{ .name = "type is a string", .expr = .{ .doc = &.{.{ .key = "$type", .value = .{ .string = "$s" } }} }, .want = .string },
        // `to` given as a BSON type number rather than a name.
        .{ .name = "convert to 18", .expr = .{ .doc = &.{.{ .key = "$convert", .value = .{ .doc = &.{
            .{ .key = "input", .value = .{ .string = "$s" } },
            .{ .key = "to", .value = .{ .int32 = 18 } },
        } } }} }, .want = .int64 },
    };
    for (cases) |c| {
        errdefer std.debug.print("case: {s}\n", .{c.name});
        var reply = try Agg.project(&ctx, c.expr);
        defer reply.deinit();
        try testing.expectEqual(c.want, std.meta.activeTag(Agg.value(&reply).?));
    }

    // No `onError`: the conversion refuses.
    {
        var reply = try Agg.project(&ctx, .{ .doc = &.{.{ .key = "$convert", .value = .{ .doc = &.{
            .{ .key = "input", .value = .{ .string = "$bad" } },
            .{ .key = "to", .value = .{ .string = "int" } },
        } } }} });
        defer reply.deinit();
        try testing.expectEqual(@as(?i32, 241), Agg.code(&reply));
        // The sentence, not only the code. The nine shared words sit **in the
        // middle**, before the detail -- and putting them at the end instead was
        // wrong in all fifteen conversion refusals at once, which no corpus case
        // would have caught: the unified format asserts `errorCode` and lets the
        // message be whatever the server says.
        try testing.expectEqualStrings(
            "Failed to parse number 'x' in $convert with no onError value: Did not consume whole string.",
            bson.get_pair(reply.pairs.items, "errmsg").?.string,
        );
    }
    // `onError: null`: the same conversion answers null. A null *check* on the
    // evaluated fallback cannot tell this from the case above.
    {
        var reply = try Agg.project(&ctx, .{ .doc = &.{.{ .key = "$convert", .value = .{ .doc = &.{
            .{ .key = "input", .value = .{ .string = "$bad" } },
            .{ .key = "to", .value = .{ .string = "int" } },
            .{ .key = "onError", .value = .null },
        } } }} });
        defer reply.deinit();
        try testing.expectEqual(@as(?i32, null), Agg.code(&reply));
        try testing.expectEqual(bson.Value.null, Agg.value(&reply).?);
    }
}

test "the three date rules that are the opposite of the obvious one" {
    // These are asserted here as well as in the corpus because each one is a
    // *choice between two plausible behaviours*, and picking the other reads as
    // correct in code review:
    //
    //   `$dateAdd` **clamps** a month end -- 31 January plus one month is 29
    //   February, not 2 March.
    //   `$dateFromParts` **rolls over** -- month 14 is next February, month 0 is
    //   the December before, and day 0 is the day before the first.
    //   `$dateDiff` counts **boundary crossings** -- 2019-01-31 to 2020-03-15 is
    //   14 months and 1 year, where elapsed time would say 13 and 1.
    //
    // The ISO week numbering is here for the same reason: 2021-01-01 belongs to
    // week 53 of **2020**, and a `$week` that returned 1 for it would look right.
    //
    // Mutation check: drop the `@min` clamp in `date_shift` and the first case
    // rolls to 2 March; make `date_diff` divide elapsed milliseconds and the
    // month count falls to 13; snap `date_truncate`'s week reference backwards
    // and the binned week moves one week early.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "c", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
    });

    const Agg = struct {
        fn one(c: *Context, expr: bson.Value) !wire.Reply {
            const pipeline = [_]bson.Value{.{ .doc = &.{.{ .key = "$project", .value = .{ .doc = &.{
                .{ .key = "r", .value = expr },
            } } }} }};
            var msg = try parse_fake_msg("aggregate", .{ .string = "c" }, &.{
                .{ .key = "pipeline", .value = .{ .array = &pipeline } },
                .{ .key = "cursor", .value = .{ .doc = &.{} } },
            });
            defer msg.deinit();
            var reply = wire.Reply.init(testing.allocator);
            errdefer reply.deinit();
            try dispatch(c, &msg, &reply);
            return reply;
        }
        fn value(reply: *const wire.Reply) bson.Value {
            const cur = bson.get_pair(reply.pairs.items, "cursor").?.doc;
            return bson.get_pair(bson.get_pair(cur, "firstBatch").?.array[0].doc, "r").?;
        }
    };

    // `$dateAdd` clamps.
    {
        var reply = try Agg.one(&ctx, .{
            .doc = &.{.{
                .key = "$dateAdd",
                .value = .{
                    .doc = &.{
                        .{ .key = "startDate", .value = .{ .datetime = 1580428800000 } }, // 2020-01-31
                        .{ .key = "unit", .value = .{ .string = "month" } },
                        .{ .key = "amount", .value = .{ .int32 = 1 } },
                    },
                },
            }},
        });
        defer reply.deinit();
        var buf: [64]u8 = undefined;
        try testing.expectEqualStrings("2020-02-29T00:00:00.000Z", format_iso8601(Agg.value(&reply).datetime, &buf));
    }
    // ...and a leap day plus one year lands on the 28th.
    {
        var reply = try Agg.one(&ctx, .{
            .doc = &.{.{
                .key = "$dateAdd",
                .value = .{
                    .doc = &.{
                        .{ .key = "startDate", .value = .{ .datetime = 1582934400000 } }, // 2020-02-29
                        .{ .key = "unit", .value = .{ .string = "year" } },
                        .{ .key = "amount", .value = .{ .int32 = 1 } },
                    },
                },
            }},
        });
        defer reply.deinit();
        var buf: [64]u8 = undefined;
        try testing.expectEqualStrings("2021-02-28T00:00:00.000Z", format_iso8601(Agg.value(&reply).datetime, &buf));
    }
    // `$dateFromParts` rolls over, in both directions.
    {
        const rolls = [_]struct { month: i32, day: i32, want: []const u8 }{
            .{ .month = 14, .day = 1, .want = "2021-02-01T00:00:00.000Z" },
            .{ .month = 0, .day = 0, .want = "2019-11-30T00:00:00.000Z" },
            .{ .month = -1, .day = 1, .want = "2019-11-01T00:00:00.000Z" },
        };
        for (rolls) |r| {
            errdefer std.debug.print("month {d} day {d}\n", .{ r.month, r.day });
            var reply = try Agg.one(&ctx, .{ .doc = &.{.{ .key = "$dateFromParts", .value = .{ .doc = &.{
                .{ .key = "year", .value = .{ .int32 = 2020 } },
                .{ .key = "month", .value = .{ .int32 = r.month } },
                .{ .key = "day", .value = .{ .int32 = r.day } },
            } } }} });
            defer reply.deinit();
            var buf: [64]u8 = undefined;
            try testing.expectEqualStrings(r.want, format_iso8601(Agg.value(&reply).datetime, &buf));
        }
    }
    // `$dateDiff` counts boundaries.
    {
        const units = [_]struct { unit: []const u8, want: i64 }{
            .{ .unit = "year", .want = 1 },
            .{ .unit = "quarter", .want = 4 },
            .{ .unit = "month", .want = 14 },
            .{ .unit = "day", .want = 409 },
        };
        for (units) |u| {
            errdefer std.debug.print("unit {s}\n", .{u.unit});
            var reply = try Agg.one(&ctx, .{
                .doc = &.{.{
                    .key = "$dateDiff",
                    .value = .{
                        .doc = &.{
                            .{ .key = "startDate", .value = .{ .datetime = 1548892800000 } }, // 2019-01-31
                            .{ .key = "endDate", .value = .{ .datetime = 1584279956789 } }, // 2020-03-15T13:45:56.789
                            .{ .key = "unit", .value = .{ .string = u.unit } },
                        },
                    },
                }},
            });
            defer reply.deinit();
            // A long, not an int32 -- every `$dateDiff` answers one.
            try testing.expectEqual(u.want, Agg.value(&reply).int64);
        }
    }
    // The ISO week that belongs to the previous year, and the Sunday-based week
    // that is zero for the same day.
    {
        const jan1 = days_from_civil(2021, 1, 1);
        const w = iso_week_of(jan1);
        try testing.expectEqual(@as(i64, 2020), w.year);
        try testing.expectEqual(@as(u8, 53), w.week);
        try testing.expectEqual(@as(u8, 5), w.day); // a Friday
        try testing.expectEqual(@as(u8, 0), week_of_year(jan1));
        // And 2020-03-15 is a Sunday, so it is day 7 of ISO week 11 and day 1 of
        // the Sunday-based week.
        const mar15 = days_from_civil(2020, 3, 15);
        try testing.expectEqual(@as(u8, 11), iso_week_of(mar15).week);
        try testing.expectEqual(@as(u8, 7), iso_week_of(mar15).day);
        try testing.expectEqual(@as(u8, 0), day_of_week(mar15));
        try testing.expectEqual(@as(u8, 11), week_of_year(mar15));
    }
    // `$dateTrunc` counts bins from a reference week that snaps **forward** past
    // 2000-01-01, a Saturday. Only a binSize above 1 can show it.
    {
        var reply = try Agg.one(&ctx, .{ .doc = &.{.{ .key = "$dateTrunc", .value = .{ .doc = &.{
            .{ .key = "date", .value = .{ .datetime = 1584279956789 } },
            .{ .key = "unit", .value = .{ .string = "week" } },
            .{ .key = "binSize", .value = .{ .int32 = 2 } },
        } } }} });
        defer reply.deinit();
        var buf: [64]u8 = undefined;
        try testing.expectEqualStrings("2020-03-15T00:00:00.000Z", format_iso8601(Agg.value(&reply).datetime, &buf));
    }
    // A named zone is refused rather than read as UTC: reading it as UTC would be
    // hours wrong with nothing to show it.
    {
        var reply = try Agg.one(&ctx, .{ .doc = &.{.{ .key = "$hour", .value = .{ .doc = &.{
            .{ .key = "date", .value = .{ .datetime = 1584279956789 } },
            .{ .key = "timezone", .value = .{ .string = "America/New_York" } },
        } } }} });
        defer reply.deinit();
        try testing.expectEqual(@as(i32, 40485), bson.get_pair(reply.pairs.items, "code").?.int32);
    }
}

test "the advertisement means the same thing in both directions" {
    // P0's decision, as behaviour. The server calls itself a replica set by
    // default, and that claim is load-bearing in *two* directions:
    //
    //   with `--repl-set`:  the set-only surface works, and everything the claim
    //                       implies that a set of one can deliver is delivered --
    //                       `replSetGetStatus`, `replSetGetConfig`.
    //   with `--repl-set ""`: the set-only surface is refused, with the codes a
    //                       standalone mongod answers. Before this the flag
    //                       changed `hello` and nothing else, so a client could
    //                       use transactions against a server that had just told
    //                       it there was no set.
    //
    // And the one thing the claim implies that this server *cannot* deliver --
    // the oplog -- is refused rather than read as empty. That is the finding
    // behind the decision: `local.oplog.rs` answered **zero documents**, so a
    // tool measuring replication lag from the newest entry read no lag, and a
    // client tailing it waited forever for operations that never come.
    //
    // Mutation check: drop the `repl_set == null` guard in `begin_retry` and the
    // standalone accepts a transaction; drop the oplog branch in `dispatch` and
    // the read answers an empty batch again.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const lsid_pair = bson.Pair{ .key = "lsid", .value = .{ .doc = &.{
        .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &(.{7} ** 16) } } },
    } } };

    // --- as a replica set, which is what the binary starts as ---
    {
        const code = try run_for_code(&ctx, "replSetGetStatus", .{ .int32 = 1 }, &.{});
        try testing.expectEqual(@as(?i32, null), code);
    }
    {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg("replSetGetStatus", .{ .int32 = 1 }, &.{});
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqualStrings("multifora", bson.get_pair(reply.pairs.items, "set").?.string);
        // 1 is PRIMARY, and the one member of a one-member set is always it.
        try testing.expectEqual(@as(i32, 1), bson.get_pair(reply.pairs.items, "myState").?.int32);
        const members = bson.get_pair(reply.pairs.items, "members").?.array;
        try testing.expectEqual(@as(usize, 1), members.len);
        try testing.expectEqualStrings("PRIMARY", bson.get_pair(members[0].doc, "stateStr").?.string);
        // Nothing that would need an oplog: a fabricated `optime` reading zero
        // would be reported as no replication lag.
        try testing.expect(bson.get_pair(reply.pairs.items, "optimes") == null);
    }
    {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg("replSetGetConfig", .{ .int32 = 1 }, &.{});
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        const config = bson.get_pair(reply.pairs.items, "config").?.doc;
        try testing.expectEqualStrings("multifora", bson.get_pair(config, "_id").?.string);
        try testing.expectEqual(@as(usize, 1), bson.get_pair(config, "members").?.array.len);
    }
    // A transaction number is honoured.
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "insert", .{ .string = "c" }, &.{
        .{ .key = "documents", .value = .{ .array = &.{.{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} }} } },
        lsid_pair,
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
    }));
    // The oplog is refused in both directions, and the write refusal is
    // mongod's own: 73, with its sentence.
    try testing.expectEqual(@as(i32, 20), (try run_for_code_db(&ctx, "find", .{ .string = "oplog.rs" }, &.{
        .{ .key = "filter", .value = .{ .doc = &.{} } },
    }, "local")).?);
    try testing.expectEqual(@as(i32, 73), (try run_for_code_db(&ctx, "insert", .{ .string = "oplog.rs" }, &.{
        .{ .key = "documents", .value = .{ .array = &.{.{ .doc = &.{.{ .key = "ts", .value = .{ .int32 = 1 } }} }} } },
    }, "local")).?);
    // Another `local` collection is ordinary: the refusal is about the one
    // namespace the advertisement defines, not about the database.
    try testing.expectEqual(@as(?i32, null), try run_for_code_db(&ctx, "find", .{ .string = "other" }, &.{
        .{ .key = "filter", .value = .{ .doc = &.{} } },
    }, "local"));

    // --- as a standalone ---
    ctx.repl_set = null;
    try testing.expectEqual(@as(i32, 76), (try run_for_code(&ctx, "replSetGetStatus", .{ .int32 = 1 }, &.{})).?);
    try testing.expectEqual(@as(i32, 76), (try run_for_code(&ctx, "replSetGetConfig", .{ .int32 = 1 }, &.{})).?);
    // 20, the code a standalone mongod answers for the whole transaction surface.
    try testing.expectEqual(@as(i32, 20), (try run_for_code(&ctx, "insert", .{ .string = "c" }, &.{
        .{ .key = "documents", .value = .{ .array = &.{.{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} }} } },
        lsid_pair,
        .{ .key = "txnNumber", .value = .{ .int64 = 2 } },
    })).?);
    // 40573 for a change stream, measured from a standalone mongod.
    try testing.expectEqual(@as(i32, 40573), (try run_for_code(&ctx, "aggregate", .{ .string = "c" }, &.{
        .{ .key = "pipeline", .value = .{ .array = &.{.{ .doc = &.{.{ .key = "$changeStream", .value = .{ .doc = &.{} } }} }} } },
        .{ .key = "cursor", .value = .{ .doc = &.{} } },
    })).?);
    // ...and with no set advertised, `local.oplog.rs` is an ordinary namespace
    // that does not exist -- which is what a standalone mongod says too, so the
    // empty read is honest here and only here.
    try testing.expectEqual(@as(?i32, null), try run_for_code_db(&ctx, "find", .{ .string = "oplog.rs" }, &.{
        .{ .key = "filter", .value = .{ .doc = &.{} } },
    }, "local"));
}

test "the storage rules for dollar-prefixed names, which differ by path" {
    // The two rules are mongod's own asymmetry for the version this server
    // reports, and the corpus gates every case on it. Kept here because the
    // corpus asserts only *that* an error came back, not which document shape
    // produced it -- so the shapes are what a regression would move.
    const insert_cases = [_]struct { what: []const u8, doc: []const bson.Pair, bad: bool }{
        .{ .what = "top-level $a", .bad = true, .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "$a", .value = .{ .int32 = 1 } },
        } },
        .{ .what = "$ inside _id", .bad = true, .doc = &.{
            .{ .key = "_id", .value = .{ .doc = &.{.{ .key = "$a", .value = .{ .int32 = 1 } }} } },
        } },
        .{ .what = "dotted top level", .bad = false, .doc = &.{
            .{ .key = "a.b", .value = .{ .int32 = 1 } },
        } },
        .{ .what = "$ in an embedded doc", .bad = false, .doc = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$b", .value = .{ .int32 = 1 } }} } },
        } },
        .{ .what = "dotted inside _id", .bad = false, .doc = &.{
            .{ .key = "_id", .value = .{ .doc = &.{.{ .key = "a.b", .value = .{ .int32 = 1 } }} } },
        } },
        .{ .what = "a DBRef-shaped embedded doc", .bad = false, .doc = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$db", .value = .{ .string = "foo" } }} } },
        } },
    };
    for (insert_cases) |c| {
        errdefer std.debug.print("insert case: {s}\n", .{c.what});
        try testing.expectEqual(c.bad, insert_storage_violation(c.doc) != null);
    }

    // A replacement is stricter: `$` at any depth, DBRef excepted.
    const replace_cases = [_]struct { what: []const u8, doc: []const bson.Pair, bad: bool }{
        .{ .what = "$ in an embedded doc", .bad = true, .doc = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$b", .value = .{ .int32 = 1 } }} } },
        } },
        .{ .what = "$ inside an array element", .bad = true, .doc = &.{
            .{ .key = "a", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "$b", .value = .{ .int32 = 1 } }} },
            } } },
        } },
        .{ .what = "dotted anywhere", .bad = false, .doc = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "b.c", .value = .{ .int32 = 1 } }} } },
        } },
        .{ .what = "DBRef keys", .bad = false, .doc = &.{
            .{ .key = "a", .value = .{ .doc = &.{
                .{ .key = "$ref", .value = .{ .string = "c" } },
                .{ .key = "$id", .value = .{ .int32 = 1 } },
                .{ .key = "$db", .value = .{ .string = "d" } },
            } } },
        } },
    };
    for (replace_cases) |c| {
        errdefer std.debug.print("replace case: {s}\n", .{c.what});
        try testing.expectEqual(c.bad, replacement_storage_violation(c.doc) != null);
    }
}

test "an absent field is not a null, and it ranks below one" {
    // Measured against mongod 8.3.7, and the rule this file used to carry was
    // the opposite: `{$eq: ["$missing", null]}` is **false** there, missing
    // equals only missing, and `{$cmp: ["$missing", null]}` is -1. The old
    // coercion made the first true -- a wrong answer in `$project` as much as in
    // a `$expr` filter -- and no corpus caught it because they compare fields
    // that exist.
    const one: ?bson.Value = .{ .int32 = 1 };
    const nul: ?bson.Value = .null;
    const gone: ?bson.Value = null;

    try testing.expectEqual(std.math.Order.eq, compare_absent(gone, gone));
    try testing.expectEqual(std.math.Order.lt, compare_absent(gone, nul));
    try testing.expectEqual(std.math.Order.gt, compare_absent(nul, gone));
    try testing.expectEqual(std.math.Order.lt, compare_absent(gone, one));
    try testing.expectEqual(std.math.Order.gt, compare_absent(one, gone));
    // A present null is still a present null: the change is about absence only.
    try testing.expectEqual(std.math.Order.eq, compare_absent(nul, nul));
    try testing.expectEqual(std.math.Order.lt, compare_absent(nul, one));
}

test "ping and hello replies parse" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("ping", .null, &.{});
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 1.0), reply.pairs.items[0].value.double);

    var reply2 = wire.Reply.init(testing.allocator);
    defer reply2.deinit();
    var msg2 = try parse_fake_msg("hello", .null, &.{});
    defer msg2.deinit();
    try dispatch(&ctx, &msg2, &reply2);
    const ok = bson.get_pair(reply2.pairs.items, "ok").?;
    try testing.expectEqual(@as(f64, 1.0), ok.double);
    const primary = bson.get_pair(reply2.pairs.items, "isWritablePrimary").?;
    try testing.expect(primary.bool);
    try testing.expectEqual(@as(i32, 9), bson.get_pair(reply2.pairs.items, "maxWireVersion").?.int32);
}

test "serverStatus reports what the slab is doing" {
    // The churn gate reads these, and it needs them to be the collections' own
    // figures rather than a second opinion about them -- a counter that drifts
    // from what the catalog says would make the gate measure the drift.
    //
    // Mutation check: report the engine's running `live_bytes`/`dead_bytes`
    // instead of summing the collections. Not red here, and that is the point:
    // it is red in `checkpoint`, where the two are compared, which is why this
    // reads the same side of that comparison.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try seed_docs(&tdb, io, "c", 60);

    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("serverStatus", .{ .int32 = 1 }, &.{});
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);

    const mf = bson.get_pair(reply.pairs.items, "multifora").?.doc;
    const live = bson.get_pair(mf, "liveBytes").?.int64;
    const dead = bson.get_pair(mf, "deadBytes").?.int64;
    const slab = bson.get_pair(mf, "slabBytes").?.int64;
    try testing.expect(live > 0);
    try testing.expectEqual(slab, live + dead);
    // Nothing has died and nothing has been reclaimed yet.
    try testing.expectEqual(@as(i64, 0), dead);
    try testing.expectEqual(@as(i64, 0), bson.get_pair(mf, "reclaimedBytes").?.int64);
    try testing.expectEqual(@as(i64, 0), bson.get_pair(mf, "compactions").?.int64);
    try testing.expectEqual(@as(i64, 1), bson.get_pair(mf, "slabRuns").?.int64);
    try testing.expect(bson.get_pair(mf, "allocTailBytes").?.int64 > 0);
    // Present even at zero: a gate that cannot tell "nothing ready" from
    // "field missing" cannot be read at all.
    try testing.expect(bson.get_pair(mf, "freeReadyBytes") != null);
}

test "the wire version agrees with the version the server calls itself" {
    // These two are read by different parts of a driver -- the handshake picks
    // features off the wire version, `runOnRequirements` in the spec suites
    // reads the string -- and when they disagreed the driver believed the wire
    // version and withheld commands the version string promised.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    var hello = wire.Reply.init(testing.allocator);
    defer hello.deinit();
    var hello_msg = try parse_fake_msg("hello", .null, &.{});
    defer hello_msg.deinit();
    try dispatch(&ctx, &hello_msg, &hello);

    var info = wire.Reply.init(testing.allocator);
    defer info.deinit();
    var info_msg = try parse_fake_msg("buildInfo", .null, &.{});
    defer info_msg.deinit();
    try dispatch(&ctx, &info_msg, &info);

    // The mapping is the server's own: 4.2 is wire 8, 4.4 is wire 9.
    const wire_version = bson.get_pair(hello.pairs.items, "maxWireVersion").?.int32;
    const version = bson.get_pair(info.pairs.items, "version").?.string;
    const expected: i32 = if (std.mem.startsWith(u8, version, "4.4.")) 9 else if (std.mem.startsWith(u8, version, "4.2.")) 8 else -1;
    try testing.expectEqual(expected, wire_version);
}

test "handshake does not advertise the streaming hello protocol" {
    // `topologyVersion` in a hello/isMaster reply tells the driver it may
    // monitor with an exhaust hello and expect moreToCome replies we never
    // send; the driver then kills the connection every heartbeat.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    for ([_][]const u8{ "hello", "isMaster", "ismaster" }) |cmd| {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg(cmd, .null, &.{});
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
        try testing.expect(bson.get_pair(reply.pairs.items, "topologyVersion") == null);
    }
}

test "unknown command gives CommandNotFound" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("nonsenseCmd", .null, &.{});
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 0.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    try testing.expectEqual(@as(i32, 59), bson.get_pair(reply.pairs.items, "code").?.int32);
    try testing.expectEqualStrings("CommandNotFound", bson.get_pair(reply.pairs.items, "codeName").?.string);
}

test "getParameter responds for featureCompatibilityVersion" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var fcv_doc = try testing.allocator.alloc(bson.Pair, 1);
    defer testing.allocator.free(fcv_doc);
    fcv_doc[0] = .{ .key = "featureCompatibilityVersion", .value = .{ .int32 = 1 } };
    var msg = try parse_fake_msg("getParameter", .{ .doc = fcv_doc }, &.{});
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    const fcv = bson.get_pair(reply.pairs.items, "featureCompatibilityVersion").?;
    try testing.expectEqualStrings("4.4", fcv.doc[0].value.string);
}

test "insert counts only successful inserts" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    // documents: [{_id:1}, {_id:1} (dup), {_id:2}] → n: **1** and one
    // writeError. The batch is ordered (that is the default, and this message
    // sends no `ordered` field), so it stops at the duplicate and never
    // reaches `{_id: 2}`. Measured on mongod 8.3.7; this test asserted n: 2
    // for as long as `ordered` was ignored.
    const docs = [_]bson.Value{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} },
    };
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("insert", .{ .string = "users" }, &.{
        .{ .key = "documents", .value = .{ .array = &docs } },
    });
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(i64, 1), bson.get_pair(reply.pairs.items, "n").?.int32);
    const errors = bson.get_pair(reply.pairs.items, "writeErrors").?;
    try testing.expectEqual(@as(usize, 1), errors.array.len);
    const first = errors.array[0].doc[0];
    try testing.expectEqualStrings("index", first.key);
    try testing.expectEqual(@as(i64, 1), first.value.int32);
}

fn parse_fake_msg(name: []const u8, value: bson.Value, extra: []const bson.Pair) !wire.Message {
    return parse_fake_msg_db(name, value, extra, "test");
}

/// The same, on a named database. `commitTransaction` and `abortTransaction`
/// are refused for the *database* before anything else -- Unauthorized (13)
/// anywhere but `admin` -- so a test that means to reach the deployment
/// refusal behind it has to say where it is sending the command.
fn parse_fake_msg_db(
    name: []const u8,
    value: bson.Value,
    extra: []const bson.Pair,
    db_name: []const u8,
) !wire.Message {
    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(testing.allocator);
    const pairs = try testing.allocator.alloc(bson.Pair, 2 + extra.len);
    defer testing.allocator.free(pairs);
    pairs[0] = .{ .key = name, .value = value };
    pairs[1] = .{ .key = "$db", .value = .{ .string = db_name } };
    @memcpy(pairs[2..], extra);
    try bson.write_doc(pairs, testing.allocator, &out);
    var msg: std.ArrayListUnmanaged(u8) = .empty;
    defer msg.deinit(testing.allocator);
    try msg.appendSlice(testing.allocator, &[_]u8{ 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0xDD, 0x07, 0, 0, 0, 0, 0, 0 });
    try msg.append(testing.allocator, 0x00);
    try msg.appendSlice(testing.allocator, out.items);
    std.mem.writeInt(u32, msg.items[0..4], @intCast(msg.items.len), .little);
    std.mem.writeInt(i32, msg.items[12..16], wire.op_code_msg, .little);
    return wire.Message.parse(testing.allocator, msg.items);
}

/// Runs one command and hands back its reply's `code`, or null on ok:1.
fn run_for_code(ctx: *Context, name: []const u8, value: bson.Value, extra: []const bson.Pair) !?i32 {
    return run_for_code_db(ctx, name, value, extra, "test");
}

fn run_for_code_db(
    ctx: *Context,
    name: []const u8,
    value: bson.Value,
    extra: []const bson.Pair,
    db_name: []const u8,
) !?i32 {
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg_db(name, value, extra, db_name);
    defer msg.deinit();
    try dispatch(ctx, &msg, &reply);
    if (bson.get_pair(reply.pairs.items, "code")) |c| return c.int32;
    // A write command reports a refused *statement* in `writeErrors` beside
    // `ok: 1` -- mongod's shape, and this server's since batches learned to
    // survive one bad statement. The code a caller is asking about is the
    // same code either way.
    if (bson.get_pair(reply.pairs.items, "writeErrors")) |we| {
        if (we.array.len > 0) {
            if (bson.get_pair(we.array[0].doc, "code")) |c| return c.int32;
        }
    }
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    return null;
}

fn doc_count(ctx: *Context, coll: []const u8) !i32 {
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("count", .{ .string = coll }, &.{});
    defer msg.deinit();
    try dispatch(ctx, &msg, &reply);
    return bson.get_pair(reply.pairs.items, "n").?.int32;
}

test "a well-formed session id changes nothing and is not echoed" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const uuid = [_]u8{0x5A} ** 16;
    const lsid = bson.Value{ .doc = &.{
        .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
    } };

    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("insert", .{ .string = "sess" }, &.{
        .{ .key = "documents", .value = .{ .array = &.{.{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} }} } },
        .{ .key = "lsid", .value = lsid },
    });
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    // mongod answers a well-formed lsid with exactly `{ok: 1}` and no echo,
    // measured; a driver reads only `$clusterTime` and `operationTime` back.
    try testing.expect(bson.get_pair(reply.pairs.items, "lsid") == null);
    try testing.expectEqual(@as(i32, 1), try doc_count(&ctx, "sess"));
}

test "a malformed session id is refused without leaking a lock" {
    // The second half is the point. `reject_bad_session_fields` runs before any
    // lock is taken, and the way to show it is to keep using the engine after
    // each refusal: a leaked *shared* catalog lock is invisible to readers and
    // only stops the next write that needs it exclusively. That is exactly how
    // the nameless-command bug hid for a milestone.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const uuid = [_]u8{0x7C} ** 16;
    const good = bson.Value{ .binary = .{ .subtype = 4, .data = &uuid } };
    // Every code here was measured against mongod 8.3.7, not recalled.
    const cases = [_]struct { code: i32, lsid: bson.Value }{
        .{ .code = 14, .lsid = .{ .int32 = 5 } },
        .{ .code = 40414, .lsid = .{ .doc = &.{} } },
        .{ .code = 14, .lsid = .{ .doc = &.{.{ .key = "id", .value = .{ .string = "nope" } }} } },
        .{ .code = 14, .lsid = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 0, .data = &uuid } } },
        } } },
        .{ .code = 207, .lsid = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = uuid[0..15] } } },
        } } },
        .{ .code = 40415, .lsid = .{ .doc = &.{
            .{ .key = "id", .value = good },
            .{ .key = "bogus", .value = .{ .int32 = 1 } },
        } } },
        .{ .code = 72, .lsid = .{ .doc = &.{
            .{ .key = "id", .value = good },
            .{ .key = "txnUUID", .value = good },
        } } },
    };

    for (cases, 0..) |c, i| {
        const insert_doc = bson.Value{ .array = &.{.{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} }} };
        const code = try run_for_code(&ctx, "insert", .{ .string = "leaky" }, &.{
            .{ .key = "documents", .value = insert_doc },
            .{ .key = "lsid", .value = c.lsid },
        });
        try testing.expectEqual(c.code, code.?);
        // A write that needs the catalog exclusive to create a collection: the
        // one operation a leaked shared lock would block.
        var name_buf: [16]u8 = undefined;
        const fresh = try std.fmt.bufPrint(&name_buf, "after{d}", .{i});
        try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "insert", .{ .string = fresh }, &.{
            .{ .key = "documents", .value = insert_doc },
        }));
    }
}

test "a transaction's write is invisible until it commits, and gone if it aborts" {
    // The count is the assertion, and it was the assertion when this test read
    // "a transactional write is refused rather than applied": ignoring
    // `txnNumber` would answer ok, write the document, and leave the client to
    // discover at commitTransaction that its transaction was never one. The
    // write is buffered now, so the same count means the same thing -- nothing
    // is visible until the buffer is applied.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const uuid = [_]u8{0x3E} ** 16;
    const lsid = bson.Value{ .doc = &.{
        .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
    } };
    const docs = bson.Value{ .array = &.{.{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} }} };

    const in_txn = [_]bson.Pair{
        .{ .key = "documents", .value = docs },
        .{ .key = "lsid", .value = lsid },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    };
    // Opens the transaction and buffers the document: `ok`, and nothing to see.
    try testing.expect((try run_for_code(&ctx, "insert", .{ .string = "txn" }, &(in_txn ++ [_]bson.Pair{
        .{ .key = "startTransaction", .value = .{ .bool = true } },
    }))) == null);
    try testing.expectEqual(@as(i32, 0), try doc_count(&ctx, "txn"));
    // A second one joins it. Still nothing.
    try testing.expect((try run_for_code(&ctx, "insert", .{ .string = "txn" }, &in_txn)) == null);
    try testing.expectEqual(@as(i32, 0), try doc_count(&ctx, "txn"));

    // Abort: the two documents were never written.
    try testing.expect((try run_for_code_db(&ctx, "abortTransaction", .{ .int32 = 1 }, &.{
        .{ .key = "lsid", .value = lsid },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    }, "admin")) == null);
    try testing.expectEqual(@as(i32, 0), try doc_count(&ctx, "txn"));

    // A fresh number, and this one commits: both documents appear together.
    const committed = [_]bson.Pair{
        .{ .key = "documents", .value = docs },
        .{ .key = "lsid", .value = lsid },
        .{ .key = "txnNumber", .value = .{ .int64 = 2 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    };
    try testing.expect((try run_for_code(&ctx, "insert", .{ .string = "txn" }, &(committed ++ [_]bson.Pair{
        .{ .key = "startTransaction", .value = .{ .bool = true } },
    }))) == null);
    try testing.expect((try run_for_code(&ctx, "insert", .{ .string = "txn" }, &committed)) == null);
    try testing.expectEqual(@as(i32, 0), try doc_count(&ctx, "txn"));
    try testing.expect((try run_for_code_db(&ctx, "commitTransaction", .{ .int32 = 1 }, &.{
        .{ .key = "lsid", .value = lsid },
        .{ .key = "txnNumber", .value = .{ .int64 = 2 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    }, "admin")) == null);
    try testing.expectEqual(@as(i32, 2), try doc_count(&ctx, "txn"));

    // The order the checks fire in is mongod's, measured: a missing session id
    // is reported before the standalone refusal, and a bad type before both.
    try testing.expectEqual(@as(i32, 72), (try run_for_code(&ctx, "insert", .{ .string = "txn" }, &.{
        .{ .key = "documents", .value = docs },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
    })).?);
    // A long, and only a long -- the type check used to admit an int32, and
    // the concerns corpus caught it by sending one. Mutation: put `.int32`
    // back beside `.int64` and the first two rows here answer 20.
    for ([_]bson.Value{
        .{ .string = "nope" },
        .{ .int32 = 1 },
        .{ .double = 1.0 },
        .{ .double = 1.5 },
    }) |bad| {
        try testing.expectEqual(@as(i32, 14), (try run_for_code(&ctx, "insert", .{ .string = "txn" }, &.{
            .{ .key = "documents", .value = docs },
            .{ .key = "lsid", .value = lsid },
            .{ .key = "txnNumber", .value = bad },
        })).?);
    }
    try testing.expectEqual(@as(i32, 72), (try run_for_code(&ctx, "insert", .{ .string = "txn" }, &.{
        .{ .key = "documents", .value = docs },
        .{ .key = "lsid", .value = lsid },
        .{ .key = "startTransaction", .value = .{ .bool = true } },
    })).?);
    // Still the two the committed transaction left: every row above was
    // refused before it reached the engine, which is what they are about.
    try testing.expectEqual(@as(i32, 2), try doc_count(&ctx, "txn"));
}

test "afterClusterTime is compared, never waited for" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    // A write, so the clock is past zero and there is something to compare to.
    const docs = bson.Value{ .array = &.{.{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} }} };
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "insert", .{ .string = "ct" }, &.{
        .{ .key = "documents", .value = docs },
    }));
    const now = ctx.engine.clock.read(io);
    try testing.expect(now > 0);

    // Local arrays throughout: an anonymous literal holding a runtime value is
    // a temporary in this frame, and one handed to something outliving it is a
    // segfault rather than an error.
    var rc = [_]bson.Pair{.{ .key = "afterClusterTime", .value = .{ .timestamp = now } }};
    const at_now = bson.Value{ .doc = &rc };

    // A standalone, said explicitly: the test context now defaults to the
    // replica set the binary starts as, so the configuration under test has to
    // be named rather than inherited.
    ctx.repl_set = null;
    // No clock of its own: a standalone refuses this outright. Measured, and
    // the same deployment still accepts gossip -- the two halves are separate.
    try testing.expectEqual(@as(i32, 20), (try run_for_code(&ctx, "find", .{ .string = "ct" }, &.{
        .{ .key = "filter", .value = .{ .doc = &.{} } },
        .{ .key = "readConcern", .value = at_now },
    })).?);

    ctx.repl_set = "rs-test";
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "find", .{ .string = "ct" }, &.{
        .{ .key = "filter", .value = .{ .doc = &.{} } },
        .{ .key = "readConcern", .value = at_now },
    }));

    // One second ahead is refused, and refused *immediately*: mongod does not
    // wait on a primary, because the primary is the clock. Nothing in this
    // path blocks, which is what the 0 ms in the review measured.
    var future = [_]bson.Pair{.{
        .key = "afterClusterTime",
        .value = .{ .timestamp = clock.pack(clock.secs_of(now) + 1, 1) },
    }};
    try testing.expectEqual(@as(i32, 72), (try run_for_code(&ctx, "find", .{ .string = "ct" }, &.{
        .{ .key = "filter", .value = .{ .doc = &.{} } },
        .{ .key = "readConcern", .value = .{ .doc = &future } },
    })).?);

    // The level table: `linearizable` beside it is its own refusal.
    var linear = [_]bson.Pair{
        .{ .key = "level", .value = .{ .string = "linearizable" } },
        .{ .key = "afterClusterTime", .value = .{ .timestamp = now } },
    };
    try testing.expectEqual(@as(i32, 72), (try run_for_code(&ctx, "find", .{ .string = "ct" }, &.{
        .{ .key = "filter", .value = .{ .doc = &.{} } },
        .{ .key = "readConcern", .value = .{ .doc = &linear } },
    })).?);
}

test "a gossiped clock is taken, and refused only past the drift bound" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);
    ctx.repl_set = "rs-test";

    const before = ctx.engine.clock.read(io);
    // This machine's real wall clock, because that is what the bound is
    // measured against -- not the current cluster time, which the +600 s row
    // below is about to push far past it.
    const wall = wall_secs(&ctx);

    var sig = [_]bson.Pair{
        .{ .key = "hash", .value = .{ .binary = .{ .subtype = 0, .data = &(.{0} ** 20) } } },
        .{ .key = "keyId", .value = .{ .int64 = 0 } },
    };
    var ahead = [_]bson.Pair{
        .{ .key = "clusterTime", .value = .{ .timestamp = clock.pack(wall + 600, 1) } },
        .{ .key = "signature", .value = .{ .doc = &sig } },
    };
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "ping", .{ .int32 = 1 }, &.{
        .{ .key = "$clusterTime", .value = .{ .doc = &ahead } },
    }));
    // Taken, by a lot: measured, +600 s moves a real server's clock. The
    // consequence is that the refusal in the test above is a consistency check
    // and not an authorization one -- a client wanting a future timestamp
    // accepted need only gossip the clock there first.
    try testing.expect(ctx.engine.clock.read(io) >= clock.pack(wall + 600, 1));
    try testing.expect(ctx.engine.clock.read(io) > before);

    var far = [_]bson.Pair{
        .{ .key = "clusterTime", .value = .{ .timestamp = clock.pack(wall + clock.drift_max_secs + 60, 1) } },
        .{ .key = "signature", .value = .{ .doc = &sig } },
    };
    const kept = ctx.engine.clock.read(io);
    try testing.expectEqual(@as(i32, 205), (try run_for_code(&ctx, "ping", .{ .int32 = 1 }, &.{
        .{ .key = "$clusterTime", .value = .{ .doc = &far } },
    })).?);
    // A refusal moves nothing, or one bad message would push the clock to the
    // end of time and make every later afterClusterTime refusable.
    try testing.expectEqual(kept, ctx.engine.clock.read(io));
}

test "the replica-set advertisement says what it must and nothing it cannot keep" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    // Off by default, which is what keeps every other test in this file
    // describing a standalone -- named explicitly, because the context default
    // is now the advertisement itself.
    ctx.repl_set = null;
    {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg("hello", .{ .int32 = 1 }, &.{});
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expect(bson.get_pair(reply.pairs.items, "setName") == null);
    }

    ctx.repl_set = "rs-test";
    ctx.me = "127.0.0.1:27099";
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("hello", .{ .int32 = 1 }, &.{});
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    const p = reply.pairs.items;

    try testing.expectEqualStrings("rs-test", bson.get_pair(p, "setName").?.string);
    try testing.expectEqualStrings("127.0.0.1:27099", bson.get_pair(p, "me").?.string);
    try testing.expectEqualStrings("127.0.0.1:27099", bson.get_pair(p, "primary").?.string);
    // `hosts` must contain the address the client dialled, or a driver
    // rediscovers this server under a second name and monitors it twice.
    const hosts = bson.get_pair(p, "hosts").?.array;
    try testing.expectEqual(@as(usize, 1), hosts.len);
    try testing.expectEqualStrings("127.0.0.1:27099", hosts[0].string);
    try testing.expect(bson.get_pair(p, "isWritablePrimary").?.bool);
    try testing.expect(!bson.get_pair(p, "secondary").?.bool);
    try testing.expect(bson.get_pair(p, "electionId") != null);

    // The three absences, each one load-bearing and none of them an oversight.
    //
    // `topologyVersion` would tell a driver this server speaks the streaming
    // hello protocol, which it does not: the measured symptom is a
    // connect/disconnect loop once per heartbeat. See `add_server_info`.
    try testing.expect(bson.get_pair(p, "topologyVersion") == null);
    // The cluster clock is its own row. Absent, causal consistency stays off;
    // present and invented, it would be a lie a client orders reads by.
    try testing.expect(bson.get_pair(p, "$clusterTime") == null);
    try testing.expect(bson.get_pair(p, "operationTime") == null);
}

test "a retryable write the table cannot remember is refused, not applied" {
    // The one part of this feature no corpus can reach, and the part with the
    // most riding on it: both bounds have to refuse *before* the write, or the
    // client is told a write is deduplicated when the server has already
    // forgotten how to deduplicate it.
    //
    // The count is the assertion, as it is for the transactional write above.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const docs = bson.Value{ .array = &.{.{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} }} };
    // A local array, not `&.{...}` returned from a helper: an anonymous struct
    // literal holding a runtime value is a temporary in the *helper's* frame,
    // and handing one to something that outlives it segfaults rather than
    // failing. `data` points at `uuid`, so bumping a byte of it below is what
    // makes each of these a different session.
    var uuid: [16]u8 = @splat(0);
    var id_pair = [_]bson.Pair{
        .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
    };
    const session_pair = bson.Value{ .doc = &id_pair };

    ctx.engine.sessions.capacity = 1;
    uuid[0] = 1;
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "insert", .{ .string = "cap" }, &.{
        .{ .key = "documents", .value = docs },
        .{ .key = "lsid", .value = session_pair },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
    }));
    uuid[0] = 2;
    try testing.expectEqual(@as(i32, 261), (try run_for_code(&ctx, "insert", .{ .string = "cap" }, &.{
        .{ .key = "documents", .value = docs },
        .{ .key = "lsid", .value = session_pair },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
    })).?);
    // Mutation: evict instead of refusing in `session.Table.entry`, and this
    // becomes 2 -- the refused write applied, deduplicated by nothing.
    try testing.expectEqual(@as(i32, 1), try doc_count(&ctx, "cap"));

    // The other bound. Room for the statement is taken before the batch runs,
    // so a batch too large to remember writes none of its documents.
    ctx.engine.sessions.capacity = session.default_capacity;
    ctx.engine.sessions.budget_bytes = ctx.engine.sessions.used_bytes;
    uuid[0] = 3;
    try testing.expectEqual(@as(i32, 261), (try run_for_code(&ctx, "insert", .{ .string = "cap" }, &.{
        .{ .key = "documents", .value = docs },
        .{ .key = "lsid", .value = session_pair },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
    })).?);
    try testing.expectEqual(@as(i32, 1), try doc_count(&ctx, "cap"));

    // And a write carrying no transaction number is untouched by either bound:
    // it was never deduplicated, so there is nothing to refuse it for.
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "insert", .{ .string = "cap" }, &.{
        .{ .key = "documents", .value = docs },
    }));
    try testing.expectEqual(@as(i32, 2), try doc_count(&ctx, "cap"));
}

test "a transaction reads its own writes, and a read that moved is a conflict" {
    // The two halves of the read row. Reading inside a transaction answers the
    // committed documents *plus* the transaction's own unapplied ones, and what
    // it read goes into a read set the commit checks -- which is this server's
    // stand-in for a snapshot it has no version chain to build.
    //
    // The conflict is deliberately *stricter* than mongod, which holds a
    // snapshot and conflicts only write-against-write: a transaction that
    // merely read a document someone else changed commits there and is refused
    // here. Safe because the refusal carries `TransientTransactionError`, which
    // is what makes a driver run the whole transaction again.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "t", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "v", .value = .{ .int32 = 0 } } } },
    });

    const uuid = [_]u8{0x7A} ** 16;
    const lsid = bson.Value{ .doc = &.{
        .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
    } };
    const in_txn = [_]bson.Pair{
        .{ .key = "lsid", .value = lsid },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    };

    // Open, buffer a second document, and read: both come back, and the
    // committed one is now in the read set.
    try testing.expect((try run_for_code(&ctx, "insert", .{ .string = "t" }, &(in_txn ++ [_]bson.Pair{
        .{ .key = "startTransaction", .value = .{ .bool = true } },
        .{ .key = "documents", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} },
        } } },
    }))) == null);
    {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg("find", .{ .string = "t" }, &(in_txn ++ [_]bson.Pair{
            .{ .key = "filter", .value = .{ .doc = &.{} } },
            .{ .key = "sort", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} } },
        }));
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        const batch = bson.get_pair(bson.get_pair(reply.pairs.items, "cursor").?.doc, "firstBatch").?;
        try testing.expectEqual(@as(usize, 2), batch.array.len);
        try testing.expectEqual(@as(i64, 1), batch.array[0].doc[0].value.int32);
        try testing.expectEqual(@as(i64, 2), batch.array[1].doc[0].value.int32);
    }
    // Outside the transaction there is still one.
    try testing.expectEqual(@as(i32, 1), try doc_count(&ctx, "t"));

    // Someone else changes the document the transaction read, and the commit
    // refuses -- with the label that makes a driver retry.
    try testing.expect((try run_for_code(&ctx, "update", .{ .string = "t" }, &.{
        .{ .key = "updates", .value = .{ .array = &.{.{ .doc = &.{
            .{ .key = "q", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} } },
            .{ .key = "u", .value = .{ .doc = &.{.{ .key = "$set", .value = .{ .doc = &.{
                .{ .key = "v", .value = .{ .int32 = 77 } },
            } } }} } },
        } }} } },
    })) == null);
    {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg_db("commitTransaction", .{ .int32 = 1 }, &in_txn, "admin");
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(@as(i64, 112), bson.get_pair(reply.pairs.items, "code").?.int32);
        const labels = bson.get_pair(reply.pairs.items, "errorLabels").?;
        try testing.expectEqual(@as(usize, 1), labels.array.len);
        try testing.expectEqualStrings("TransientTransactionError", labels.array[0].string);
    }
    // The buffered document did not land, and the transaction is dead.
    try testing.expectEqual(@as(i32, 1), try doc_count(&ctx, "t"));
    try testing.expectEqual(@as(i32, 251), (try run_for_code_db(
        &ctx,
        "commitTransaction",
        .{ .int32 = 1 },
        &in_txn,
        "admin",
    )).?);

    // A transaction that wrote nothing has nothing whose correctness depended
    // on the read, so a document that moved underneath does not stop it --
    // mongod commits these too, for the different reason that it never
    // validates reads at all.
    const read_only = [_]bson.Pair{
        .{ .key = "lsid", .value = lsid },
        .{ .key = "txnNumber", .value = .{ .int64 = 2 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    };
    {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg("find", .{ .string = "t" }, &(read_only ++ [_]bson.Pair{
            .{ .key = "startTransaction", .value = .{ .bool = true } },
            .{ .key = "filter", .value = .{ .doc = &.{} } },
        }));
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
    }
    try testing.expect((try run_for_code(&ctx, "update", .{ .string = "t" }, &.{
        .{ .key = "updates", .value = .{ .array = &.{.{ .doc = &.{
            .{ .key = "q", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} } },
            .{ .key = "u", .value = .{ .doc = &.{.{ .key = "$set", .value = .{ .doc = &.{
                .{ .key = "v", .value = .{ .int32 = 99 } },
            } } }} } },
        } }} } },
    })) == null);
    try testing.expect((try run_for_code_db(
        &ctx,
        "commitTransaction",
        .{ .int32 = 1 },
        &read_only,
        "admin",
    )) == null);
}

test "an update and a delete inside a transaction go through its own view" {
    // The merge the append-only overlay became. A buffered replace supersedes
    // the committed document, a buffered remove hides it, and the filter is
    // applied *after* the buffer -- so a document this transaction changed
    // matches on what it changed it to. Every row was measured against a
    // single-node replica set; the whole probe of eight scenarios agrees.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "t", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "v", .value = .{ .int32 = 0 } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "v", .value = .{ .int32 = 0 } } } },
    });

    const uuid = [_]u8{0x9B} ** 16;
    const lsid = bson.Value{ .doc = &.{
        .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
    } };
    const in_txn = [_]bson.Pair{
        .{ .key = "lsid", .value = lsid },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    };
    const set_v9 = bson.Value{ .array = &.{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} } },
        .{ .key = "u", .value = .{ .doc = &.{.{ .key = "$set", .value = .{ .doc = &.{
            .{ .key = "v", .value = .{ .int32 = 9 } },
        } } }} } },
    } }} };

    // Update one document and delete the other, inside one transaction.
    try testing.expect((try run_for_code(&ctx, "update", .{ .string = "t" }, &(in_txn ++ [_]bson.Pair{
        .{ .key = "startTransaction", .value = .{ .bool = true } },
        .{ .key = "updates", .value = set_v9 },
    }))) == null);
    try testing.expect((try run_for_code(&ctx, "delete", .{ .string = "t" }, &(in_txn ++ [_]bson.Pair{
        .{ .key = "deletes", .value = .{ .array = &.{.{ .doc = &.{
            .{ .key = "q", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} } },
            .{ .key = "limit", .value = .{ .int32 = 1 } },
        } }} } },
    }))) == null);

    // Outside, nothing has happened at all.
    try testing.expectEqual(@as(i32, 2), try doc_count(&ctx, "t"));

    // Inside, the view is one document holding the new value: the replace
    // superseded it and the remove hid the other.
    {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg("find", .{ .string = "t" }, &(in_txn ++ [_]bson.Pair{
            .{ .key = "filter", .value = .{ .doc = &.{} } },
        }));
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        const batch = bson.get_pair(bson.get_pair(reply.pairs.items, "cursor").?.doc, "firstBatch").?;
        try testing.expectEqual(@as(usize, 1), batch.array.len);
        var seen = bson.Document{ .arena = undefined, .pairs = batch.array[0].doc };
        try testing.expectEqual(@as(i64, 1), seen.get("_id").?.int32);
        try testing.expectEqual(@as(i64, 9), seen.get("v").?.int32);
    }

    // And a filter reading the *new* value finds it, which is what "the filter
    // is applied after the buffer" means. Mutation check: filter before the
    // buffer instead and this finds nothing.
    {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg("find", .{ .string = "t" }, &(in_txn ++ [_]bson.Pair{
            .{ .key = "filter", .value = .{ .doc = &.{.{ .key = "v", .value = .{ .int32 = 9 } }} } },
        }));
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        const batch = bson.get_pair(bson.get_pair(reply.pairs.items, "cursor").?.doc, "firstBatch").?;
        try testing.expectEqual(@as(usize, 1), batch.array.len);
    }

    // Commit: both land together.
    try testing.expect((try run_for_code_db(
        &ctx,
        "commitTransaction",
        .{ .int32 = 1 },
        &in_txn,
        "admin",
    )) == null);
    try testing.expectEqual(@as(i32, 1), try doc_count(&ctx, "t"));

    // `findAndModify` buffers too, and the assertion that matters is the one
    // that caught it writing straight through: after the abort the document is
    // untouched. It was allowed into a transaction for one commit *without* a
    // buffered write path, and it applied immediately and survived the abort.
    const fam = [_]bson.Pair{
        .{ .key = "lsid", .value = lsid },
        .{ .key = "txnNumber", .value = .{ .int64 = 2 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    };
    try testing.expect((try run_for_code(&ctx, "findAndModify", .{ .string = "t" }, &(fam ++ [_]bson.Pair{
        .{ .key = "startTransaction", .value = .{ .bool = true } },
        .{ .key = "query", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} } },
        .{ .key = "update", .value = .{ .doc = &.{.{ .key = "$set", .value = .{ .doc = &.{
            .{ .key = "v", .value = .{ .int32 = 77 } },
        } } }} } },
    }))) == null);
    try testing.expect((try run_for_code_db(
        &ctx,
        "abortTransaction",
        .{ .int32 = 1 },
        &fam,
        "admin",
    )) == null);
    {
        // Still 9, the value the committed transaction left: the aborted
        // findAndModify wrote nothing.
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg("find", .{ .string = "t" }, &.{
            .{ .key = "filter", .value = .{ .doc = &.{} } },
        });
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        const batch = bson.get_pair(bson.get_pair(reply.pairs.items, "cursor").?.doc, "firstBatch").?;
        try testing.expectEqual(@as(usize, 1), batch.array.len);
        var seen = bson.Document{ .arena = undefined, .pairs = batch.array[0].doc };
        try testing.expectEqual(@as(i64, 9), seen.get("v").?.int32);
    }
}

test "committing and aborting judge what they were handed, in mongod's order" {
    // This test read "refused as a standalone refuses them" and asserted 20 for
    // every shape, which was true while there were no transactions. There are
    // now, so each shape has its own answer and they are re-measured against a
    // single-node replica set running mongod 8.3.7, over raw OP_MSG because the
    // driver replaces a malformed `lsid` with its own.
    //
    // The row worth keeping apart: **no transaction number is CommandFailed
    // (125), a number naming no transaction is NoSuchTransaction (251)**. The
    // first says the client never named one; the second says the one it named
    // is gone.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const uuid = [_]u8{0x5C} ** 16;
    const lsid = bson.Value{ .doc = &.{
        .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
    } };

    // The refusal is uniform: measured, nothing a client can put beside these
    // two commands changes the answer. `txnNumber` as a string is the row that
    // matters -- on `insert` that is TypeMismatch (14), and answering 14 here
    // would mean the txn-field checks are still running for these commands.
    const uniform = [_]struct { why: []const u8, code: i32, extra: []const bson.Pair }{
        .{ .why = "bare", .code = 125, .extra = &.{} },
        .{ .why = "a session id and nothing else", .code = 125, .extra = &.{
            .{ .key = "lsid", .value = lsid },
        } },
        .{ .why = "a transaction number naming nothing", .code = 251, .extra = &.{
            .{ .key = "lsid", .value = lsid },
            .{ .key = "txnNumber", .value = .{ .int64 = 5 } },
            .{ .key = "autocommit", .value = .{ .bool = false } },
        } },
        .{ .why = "autocommit with no number", .code = 72, .extra = &.{
            .{ .key = "lsid", .value = lsid },
            .{ .key = "autocommit", .value = .{ .bool = false } },
        } },
        .{ .why = "startTransaction with no autocommit", .code = 72, .extra = &.{
            .{ .key = "lsid", .value = lsid },
            .{ .key = "startTransaction", .value = .{ .bool = true } },
        } },
        .{ .why = "a transaction number of the wrong type", .code = 14, .extra = &.{
            .{ .key = "lsid", .value = lsid },
            .{ .key = "txnNumber", .value = .{ .string = "nope" } },
        } },
        .{ .why = "a write concern and no number", .code = 125, .extra = &.{
            .{ .key = "lsid", .value = lsid },
            .{ .key = "writeConcern", .value = .{ .doc = &.{.{ .key = "w", .value = .{ .string = "majority" } }} } },
        } },
    };
    for ([_][]const u8{ "commitTransaction", "abortTransaction" }) |cmd| {
        // On `admin`, because these are refused for the *database* first --
        // Unauthorized (13) anywhere else, whatever else they carry. A
        // standalone's not-a-replica-set refusal used to fire before that check
        // could matter, which is how the database rule stayed invisible until
        // the corpus was re-recorded against a replica set.
        try testing.expectEqual(@as(i32, 13), (try run_for_code(&ctx, cmd, .{ .int32 = 1 }, &.{})).?);
        for (uniform) |c| {
            const code = try run_for_code_db(&ctx, cmd, .{ .int32 = 1 }, c.extra, "admin");
            testing.expectEqual(c.code, code.?) catch |e| {
                std.debug.print("{s} with {s}: expected {d}, got {?d}\n", .{ cmd, c.why, c.code, code });
                return e;
            };
        }
        // The command value's own type is not looked at: it is the missing
        // transaction number that answers.
        try testing.expectEqual(@as(i32, 125), (try run_for_code_db(&ctx, cmd, .{ .string = "yes" }, &.{}, "admin")).?);

        // But the session id still is, and *first*: measured, a malformed one
        // on these two commands is answered as a malformed session id, not as
        // a missing replica set. Mutation: drop the early return in
        // `reject_txn_fields` and these become 20.
        try testing.expectEqual(@as(i32, 14), (try run_for_code(&ctx, cmd, .{ .int32 = 1 }, &.{
            .{ .key = "lsid", .value = .{ .int32 = 1 } },
        })).?);
        try testing.expectEqual(@as(i32, 207), (try run_for_code(&ctx, cmd, .{ .int32 = 1 }, &.{
            .{ .key = "lsid", .value = .{ .doc = &.{
                .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &[_]u8{0} ** 8 } } },
            } } },
        })).?);
        try testing.expectEqual(@as(i32, 40415), (try run_for_code(&ctx, cmd, .{ .int32 = 1 }, &.{
            .{ .key = "lsid", .value = .{ .doc = &.{
                .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
                .{ .key = "bogus", .value = .{ .int32 = 1 } },
            } } },
        })).?);
    }
}

test "endSessions judges the array it is handed" {
    // Still a no-op, and that is not what is being tested. The command arrives
    // in normal operation -- a driver sends it on close for every session it
    // handed out -- so a blind `ok` here tells a client the server understood
    // something it never looked at. Codes measured against mongod 8.3.7.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const uuid = [_]u8{0x6B} ** 16;
    const good = bson.Value{ .binary = .{ .subtype = 4, .data = &uuid } };
    const one = bson.Value{ .doc = &.{.{ .key = "id", .value = good }} };

    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "endSessions", .{ .array = &.{} }, &.{}));
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "endSessions", .{ .array = &.{one} }, &.{}));
    // `uid` rides along once authentication is on, exactly as it does in lsid.
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "endSessions", .{ .array = &.{.{ .doc = &.{
        .{ .key = "id", .value = good },
        .{ .key = "uid", .value = .{ .binary = .{ .subtype = 0, .data = &[_]u8{0} ** 32 } } },
    } }} }, &.{}));

    try testing.expectEqual(@as(i32, 14), (try run_for_code(&ctx, "endSessions", .{ .string = "nope" }, &.{})).?);
    try testing.expectEqual(@as(i32, 14), (try run_for_code(&ctx, "endSessions", .{ .array = &.{.{ .int32 = 5 }} }, &.{})).?);
    try testing.expectEqual(@as(i32, 14), (try run_for_code(&ctx, "endSessions", .{ .array = &.{.{ .doc = &.{
        .{ .key = "id", .value = .{ .string = "nope" } },
    } }} }, &.{})).?);
    try testing.expectEqual(@as(i32, 207), (try run_for_code(&ctx, "endSessions", .{ .array = &.{.{ .doc = &.{
        .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = uuid[0..15] } } },
    } }} }, &.{})).?);
    try testing.expectEqual(@as(i32, 40414), (try run_for_code(&ctx, "endSessions", .{ .array = &.{.{ .doc = &.{} }} }, &.{})).?);
    try testing.expectEqual(@as(i32, 40415), (try run_for_code(&ctx, "endSessions", .{ .array = &.{.{ .doc = &.{
        .{ .key = "id", .value = good },
        .{ .key = "bogus", .value = .{ .int32 = 1 } },
    } }} }, &.{})).?);
    // A bad entry after a good one is still a bad entry.
    try testing.expectEqual(@as(i32, 14), (try run_for_code(&ctx, "endSessions", .{ .array = &.{ one, .{ .int32 = 5 } } }, &.{})).?);
}

test "startSession hands out a session id, and refreshSessions judges one" {
    // Both answered CommandNotFound until now. PLAN §6 called that honest on
    // the grounds that no driver calls either -- true of us, and not of
    // mongod, which answers both from any database. Every code and shape below
    // is mongod 8.3.7's, measured.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    var first: [16]u8 = undefined;
    {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg("startSession", .{ .int32 = 1 }, &.{});
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
        try testing.expectEqual(@as(i32, 30), bson.get_pair(reply.pairs.items, "timeoutMinutes").?.int32);
        const id = bson.get_pair(reply.pairs.items, "id").?.doc;
        const bin = bson.get_pair(id, "id").?.binary;
        try testing.expectEqual(@as(u8, 4), bin.subtype);
        try testing.expectEqual(@as(usize, 16), bin.data.len);
        // A client is entitled to parse this as the UUID the field is typed
        // as. Mutation: drop either line in `cmd_start_session` and this
        // fails one time in sixteen, so it is asserted rather than eyeballed.
        try testing.expectEqual(@as(u8, 0x40), bin.data[6] & 0xf0);
        try testing.expectEqual(@as(u8, 0x80), bin.data[8] & 0xc0);
        @memcpy(&first, bin.data);
    }
    // Two sessions are two sessions. Nothing records them, so the only thing
    // that could make them equal is not drawing them at all.
    {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg("startSession", .{ .int32 = 1 }, &.{});
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        const id = bson.get_pair(bson.get_pair(reply.pairs.items, "id").?.doc, "id").?.binary;
        try testing.expect(!std.mem.eql(u8, &first, id.data));
    }

    // refreshSessions judges its list exactly as endSessions judges its own,
    // and the field paths differ only by the command's name.
    const uuid = [_]u8{0x77} ** 16;
    const good = bson.Value{ .binary = .{ .subtype = 4, .data = &uuid } };
    const one = bson.Value{ .doc = &.{.{ .key = "id", .value = good }} };
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "refreshSessions", .{ .array = &.{} }, &.{}));
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "refreshSessions", .{ .array = &.{one} }, &.{}));
    try testing.expectEqual(@as(i32, 14), (try run_for_code(&ctx, "refreshSessions", .{ .int32 = 1 }, &.{})).?);
    try testing.expectEqual(@as(i32, 14), (try run_for_code(&ctx, "refreshSessions", .{ .array = &.{.{ .int32 = 5 }} }, &.{})).?);
    try testing.expectEqual(@as(i32, 40414), (try run_for_code(&ctx, "refreshSessions", .{ .array = &.{.{ .doc = &.{} }} }, &.{})).?);
    try testing.expectEqual(@as(i32, 207), (try run_for_code(&ctx, "refreshSessions", .{ .array = &.{.{ .doc = &.{
        .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = uuid[0..15] } } },
    } }} }, &.{})).?);
}

test "a read concern is judged by shape, then by the command, then by the deployment" {
    // All five levels were accepted and discarded, so a client asking for
    // `snapshot` was told it got a snapshot. Every code here is mongod
    // 8.3.7's, and so is the *order*, which is the part reasoning would miss:
    // `count` refuses `snapshot` with InvalidOptions and `find` refuses it
    // with NotAReplicaSet, because a per-command support table answers before
    // the replica-set question is asked.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    // The support table, one row per distinct answer. `count` is the row that
    // matters: it is alone in taking `linearizable` and refusing `snapshot`.
    //
    // `linearizable` is accepted since the advertisement: on a set whose
    // primary cannot be deposed it is trivially satisfiable, and re-recording
    // the corpus against a replica set is what caught this server still
    // answering NotAReplicaSet to it. `snapshot` stays refused, and stays a
    // refusal to fix -- it needs MVCC, and serving a non-snapshot read under
    // that name is the lie M4's review would not ship.
    const Row = struct { cmd: []const u8, level: []const u8, code: ?i32 };
    const rows = [_]Row{
        .{ .cmd = "find", .level = "local", .code = null },
        .{ .cmd = "find", .level = "majority", .code = null },
        .{ .cmd = "find", .level = "available", .code = null },
        .{ .cmd = "find", .level = "linearizable", .code = null },
        // `find` and `distinct` answered NotAReplicaSet (123) here until there
        // was a snapshot to serve. There is one now, so the level is accepted
        // and the four `concerns` reds that carried this divergence turn green
        // -- the refusal was right for exactly as long as it was true.
        .{ .cmd = "find", .level = "snapshot", .code = null },
        .{ .cmd = "count", .level = "majority", .code = null },
        .{ .cmd = "count", .level = "linearizable", .code = null },
        .{ .cmd = "count", .level = "snapshot", .code = 72 },
        .{ .cmd = "distinct", .level = "snapshot", .code = null },
        .{ .cmd = "insert", .level = "local", .code = null },
        .{ .cmd = "insert", .level = "majority", .code = 72 },
        .{ .cmd = "insert", .level = "snapshot", .code = 72 },
        .{ .cmd = "ping", .level = "majority", .code = 72 },
        .{ .cmd = "listIndexes", .level = "majority", .code = 72 },
    };
    for (rows) |row| {
        const value: bson.Value = if (std.mem.eql(u8, row.cmd, "ping"))
            .{ .int32 = 1 }
        else
            .{ .string = "rc" };
        // Built into locals rather than returned from a helper: `&.{...}`
        // holding a runtime value inside a function is a stack temporary, and
        // handing one to the dispatcher is the SEGV this test found first.
        var level_pair = [_]bson.Pair{.{ .key = "level", .value = .{ .string = row.level } }};
        var extra: [2]bson.Pair = undefined;
        var n: usize = 1;
        extra[0] = .{ .key = "readConcern", .value = .{ .doc = &level_pair } };
        if (std.mem.eql(u8, row.cmd, "insert")) {
            extra[1] = .{ .key = "documents", .value = .{ .array = &.{.{ .doc = &.{} }} } };
            n = 2;
        } else if (std.mem.eql(u8, row.cmd, "distinct")) {
            extra[1] = .{ .key = "key", .value = .{ .string = "a" } };
            n = 2;
        } else if (std.mem.eql(u8, row.cmd, "find")) {
            // This server requires `filter`, where mongod defaults it to `{}`.
            // A divergence found on the way past and recorded in PLAN §6, not
            // fixed here.
            extra[1] = .{ .key = "filter", .value = .{ .doc = &.{} } };
            n = 2;
        }
        const got = try run_for_code(&ctx, row.cmd, value, extra[0..n]);
        testing.expectEqual(row.code, got) catch |e| {
            std.debug.print("{s} + {s}: expected {?d}, got {?d}\n", .{ row.cmd, row.level, row.code, got });
            return e;
        };
    }

    // Shape, judged before any of that -- an unsupported level on a command
    // that supports none still answers for the shape when the shape is wrong.
    const empty_filter = bson.Pair{ .key = "filter", .value = .{ .doc = &.{} } };
    try testing.expectEqual(@as(i32, 14), (try run_for_code(&ctx, "find", .{ .string = "rc" }, &.{
        empty_filter,
        .{ .key = "readConcern", .value = .{ .string = "local" } },
    })).?);
    try testing.expectEqual(@as(i32, 14), (try run_for_code(&ctx, "find", .{ .string = "rc" }, &.{
        empty_filter,
        .{ .key = "readConcern", .value = .{ .doc = &.{.{ .key = "level", .value = .{ .int32 = 1 } }} } },
    })).?);
    try testing.expectEqual(@as(i32, 2), (try run_for_code(&ctx, "find", .{ .string = "rc" }, &.{
        empty_filter,
        .{ .key = "readConcern", .value = .{ .doc = &.{.{ .key = "level", .value = .{ .string = "bogus" } }} } },
    })).?);
    try testing.expectEqual(@as(i32, 40415), (try run_for_code(&ctx, "find", .{ .string = "rc" }, &.{
        empty_filter,
        .{ .key = "readConcern", .value = .{ .doc = &.{.{ .key = "bogus", .value = .{ .int32 = 1 } }} } },
    })).?);
    // An empty one claims nothing, so it is accepted even where no level is.
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "ping", .{ .int32 = 1 }, &.{
        .{ .key = "readConcern", .value = .{ .doc = &.{} } },
    }));
    // The causal-consistency fields, each refused as itself -- on a standalone,
    // which is the deployment this half of the test is about and now has to be
    // named: the context defaults to the replica set the binary starts as.
    const advertised = ctx.repl_set;
    ctx.repl_set = null;
    try testing.expectEqual(@as(i32, 20), (try run_for_code(&ctx, "find", .{ .string = "rc" }, &.{
        empty_filter,
        .{ .key = "readConcern", .value = .{ .doc = &.{
            .{ .key = "afterClusterTime", .value = .{ .timestamp = 1 } },
        } } },
    })).?);
    ctx.repl_set = advertised;
    try testing.expectEqual(@as(i32, 72), (try run_for_code(&ctx, "find", .{ .string = "rc" }, &.{
        empty_filter,
        .{ .key = "readConcern", .value = .{ .doc = &.{
            .{ .key = "atClusterTime", .value = .{ .timestamp = 1 } },
        } } },
    })).?);
}

test "a write concern is judged by shape, then by the command, then by the deployment" {
    // `{w: 2}` no longer refuses the command: since the advertisement, an
    // unmeetable concern is reported *beside* the write as a writeConcernError,
    // which is what mongod does -- the rows below that used to be BadValue are
    // `null` now, and the block after the table is what checks they were not
    // simply forgotten. The ordering here is measured too: a `find` carrying `{w: 51}` answers
    // FailedToParse and a `find` carrying `{w: 2}` answers "does not support
    // writeConcern", so the grammar is judged before the command is asked
    // whether it takes one at all.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const docs = bson.Value{ .array = &.{.{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} }} };
    const Row = struct { why: []const u8, wc: bson.Value, code: ?i32 };
    const rows = [_]Row{
        .{ .why = "w 0", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .int32 = 0 } }} }, .code = null },
        .{ .why = "w 1", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .int32 = 1 } }} }, .code = null },
        .{ .why = "w 2", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .int32 = 2 } }} }, .code = null },
        .{ .why = "w 50", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .int32 = 50 } }} }, .code = null },
        .{ .why = "w 51", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .int32 = 51 } }} }, .code = 9 },
        .{ .why = "w -1", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .int32 = -1 } }} }, .code = 9 },
        // Truncated toward zero before it is judged, so 1.9 is one node.
        .{ .why = "w 1.9", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .double = 1.9 } }} }, .code = null },
        .{ .why = "w 2.0", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .double = 2.0 } }} }, .code = null },
        .{ .why = "w -0.5", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .double = -0.5 } }} }, .code = null },
        .{ .why = "w majority", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .string = "majority" } }} }, .code = null },
        .{ .why = "w nope", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .string = "nope" } }} }, .code = null },
        .{ .why = "w bool", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .bool = true } }} }, .code = 9 },
        .{ .why = "w tagged", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .doc = &.{
            .{ .key = "dc", .value = .{ .int32 = 2 } },
        } } }} }, .code = null },
        .{ .why = "w tagged empty", .wc = .{ .doc = &.{.{ .key = "w", .value = .{ .doc = &.{} } }} }, .code = 9 },
        .{ .why = "j true", .wc = .{ .doc = &.{.{ .key = "j", .value = .{ .bool = true } }} }, .code = null },
        .{ .why = "j int", .wc = .{ .doc = &.{.{ .key = "j", .value = .{ .int32 = 1 } }} }, .code = null },
        .{ .why = "j string", .wc = .{ .doc = &.{.{ .key = "j", .value = .{ .string = "yes" } }} }, .code = 14 },
        // Never type-checked: it is a duration this server does not wait out.
        .{ .why = "wtimeout string", .wc = .{ .doc = &.{.{ .key = "wtimeout", .value = .{ .string = "soon" } }} }, .code = null },
        .{ .why = "unknown field", .wc = .{ .doc = &.{.{ .key = "bogus", .value = .{ .int32 = 1 } }} }, .code = 40415 },
        .{ .why = "empty", .wc = .{ .doc = &.{} }, .code = null },
        .{ .why = "not a document", .wc = .{ .int32 = 1 }, .code = 14 },
    };
    for (rows) |row| {
        const got = try run_for_code(&ctx, "insert", .{ .string = "wc" }, &.{
            .{ .key = "documents", .value = docs },
            .{ .key = "writeConcern", .value = row.wc },
        });
        testing.expectEqual(row.code, got) catch |e| {
            std.debug.print("insert + {s}: expected {?d}, got {?d}\n", .{ row.why, row.code, got });
            return e;
        };
    }

    // A command that takes no write concern says so -- and says it only after
    // the grammar has passed. Mutation: move the `write_concern` check above
    // the numeric range and the second row answers 72.
    try testing.expectEqual(@as(i32, 72), (try run_for_code(&ctx, "find", .{ .string = "wc" }, &.{
        .{ .key = "filter", .value = .{ .doc = &.{} } },
        .{ .key = "writeConcern", .value = .{ .doc = &.{.{ .key = "w", .value = .{ .int32 = 2 } }} } },
    })).?);
    try testing.expectEqual(@as(i32, 9), (try run_for_code(&ctx, "find", .{ .string = "wc" }, &.{
        .{ .key = "filter", .value = .{ .doc = &.{} } },
        .{ .key = "writeConcern", .value = .{ .doc = &.{.{ .key = "w", .value = .{ .int32 = 51 } }} } },
    })).?);

    // The half a code reading cannot show, and it is the opposite of what it
    // used to be: `w: 2` now *writes*, and reports the concern beside it. A
    // collection of its own, because the table above contains rows that write
    // for uninteresting reasons.
    try testing.expectEqual(@as(i32, 0), try doc_count(&ctx, "kept"));
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "insert", .{ .string = "kept" }, &.{
        .{ .key = "documents", .value = docs },
        .{ .key = "writeConcern", .value = .{ .doc = &.{.{ .key = "w", .value = .{ .int32 = 2 } }} } },
    }));
    // The failure was not dropped on the floor -- checked *before* the count
    // below, because every dispatch clears this and `count` is a dispatch.
    try testing.expect(ctx.write_concern_error != null);
    try testing.expectEqual(
        @as(i32, @intFromEnum(ErrorCode.unsatisfiable_write_concern)),
        ctx.write_concern_error.?.code,
    );
    // Written, not refused. Mutation: put the old `bad_value` back in
    // `reject_bad_write_concern` and this is 0.
    try testing.expectEqual(@as(i32, 1), try doc_count(&ctx, "kept"));
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "insert", .{ .string = "kept" }, &.{
        .{ .key = "documents", .value = docs },
        .{ .key = "writeConcern", .value = .{ .doc = &.{.{ .key = "w", .value = .{ .string = "nope" } }} } },
    }));
    try testing.expectEqual(
        @as(i32, @intFromEnum(ErrorCode.unknown_repl_write_concern)),
        ctx.write_concern_error.?.code,
    );

    // The two transaction commands judge the concern's *shape* and then answer
    // for the transaction: measured against a replica set, `{bogus: 1}` is
    // IDLUnknownField and a well-formed one that names no level falls through
    // to "must be run within a transaction" (125). Both rows read 20 while
    // these commands refused whatever they carried.
    try testing.expectEqual(@as(i32, 40415), (try run_for_code_db(&ctx, "commitTransaction", .{ .int32 = 1 }, &.{
        .{ .key = "writeConcern", .value = .{ .doc = &.{.{ .key = "bogus", .value = .{ .int32 = 1 } }} } },
    }, "admin")).?);
    try testing.expectEqual(@as(i32, 125), (try run_for_code_db(&ctx, "commitTransaction", .{ .int32 = 1 }, &.{
        .{ .key = "writeConcern", .value = .{ .doc = &.{.{ .key = "w", .value = .{ .int32 = 2 } }} } },
    }, "admin")).?);
    try testing.expectEqual(@as(i32, 2), (try run_for_code_db(&ctx, "abortTransaction", .{ .int32 = 1 }, &.{
        .{ .key = "readConcern", .value = .{ .doc = &.{.{ .key = "level", .value = .{ .string = "bogus" } }} } },
    }, "admin")).?);
    // `majority` is one of the three `abortTransaction` accepts -- and
    // `commitTransaction` accepts only `local`, which is a difference between
    // the two that only measuring them side by side produces.
    try testing.expectEqual(@as(i32, 125), (try run_for_code_db(&ctx, "abortTransaction", .{ .int32 = 1 }, &.{
        .{ .key = "readConcern", .value = .{ .doc = &.{.{ .key = "level", .value = .{ .string = "majority" } }} } },
    }, "admin")).?);
    try testing.expectEqual(@as(i32, 72), (try run_for_code_db(&ctx, "commitTransaction", .{ .int32 = 1 }, &.{
        .{ .key = "readConcern", .value = .{ .doc = &.{.{ .key = "level", .value = .{ .string = "majority" } }} } },
    }, "admin")).?);
}

test "an unknown command is reported before its session id is judged" {
    // Measured: mongod answers CommandNotFound to `{nosuchcmd: 1, lsid: 5}`,
    // so the lookup comes first and this is where the check belongs.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try testing.expectEqual(@as(i32, 59), (try run_for_code(&ctx, "nosuchcmd", .{ .int32 = 1 }, &.{
        .{ .key = "lsid", .value = .{ .int32 = 5 } },
    })).?);
}

test "concurrent insert/find commands on a threaded Io" {
    // Exercises dispatch's lock classification end-to-end: writer fibers run
    // `insert` under the exclusive lock, reader fibers run `count`/`find`
    // under the shared lock. Every committed insert must be visible once all
    // writers finish, and no reader may observe more docs than can exist.
    var threaded: std.Io.Threaded = .init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var gen = bson.ObjectIdGen.init(io);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/conc.log", .{tmp.sub_path});
    defer testing.allocator.free(path);
    var engine = try db.Engine.open(testing.allocator, io, path);
    defer engine.deinit();

    const writers = 4;
    const readers = 4;
    const per_writer: i32 = 150;
    const total: i32 = writers * per_writer;
    var next_id = std.atomic.Value(i32).init(1);
    var remaining = std.atomic.Value(usize).init(@intCast(total));

    const Worker = struct {
        fn writer(
            iow: std.Io,
            eng: *db.Engine,
            id_counter: *std.atomic.Value(i32),
            pending: *std.atomic.Value(usize),
            fiber_id: u32,
            total_writes: i32,
        ) error{Canceled}!void {
            var wgen = bson.ObjectIdGen.init(iow);
            var ctx = test_ctx(iow, eng, &wgen, fiber_id);
            while (true) {
                const id = id_counter.fetchAdd(1, .monotonic);
                if (id > total_writes) return;
                const docs = [_]bson.Value{.{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = id } }} }};
                var msg = parse_fake_msg("insert", .{ .string = "users" }, &.{
                    .{ .key = "documents", .value = .{ .array = &docs } },
                }) catch return error.Canceled;
                defer msg.deinit();
                var reply = wire.Reply.init(testing.allocator);
                defer reply.deinit();
                dispatch(&ctx, &msg, &reply) catch return error.Canceled;
                _ = pending.fetchSub(1, .monotonic);
            }
        }

        fn reader(
            iow: std.Io,
            eng: *db.Engine,
            pending: *std.atomic.Value(usize),
            fiber_id: u32,
            total_writes: i32,
        ) error{Canceled}!void {
            var rgen = bson.ObjectIdGen.init(iow);
            var ctx = test_ctx(iow, eng, &rgen, fiber_id);
            while (pending.load(.acquire) > 0) {
                var msg = parse_fake_msg("count", .{ .string = "users" }, &.{}) catch return error.Canceled;
                defer msg.deinit();
                var reply = wire.Reply.init(testing.allocator);
                defer reply.deinit();
                dispatch(&ctx, &msg, &reply) catch return error.Canceled;
                const n = bson.get_pair(reply.pairs.items, "n") orelse return error.Canceled;
                if (n.int32 > total_writes) return error.Canceled;
            }
        }
    };

    var group: std.Io.Group = .init;
    defer group.cancel(io);
    for (0..readers) |i| group.async(io, Worker.reader, .{ io, &engine, &remaining, @intCast(i + 1), total });
    for (0..writers) |i| group.async(io, Worker.writer, .{ io, &engine, &next_id, &remaining, @intCast(i + 1), total });
    try group.await(io);

    var ctx = test_ctx(io, &engine, &gen, 0);
    var msg = try parse_fake_msg("count", .{ .string = "users" }, &.{});
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(total, bson.get_pair(reply.pairs.items, "n").?.int32);
}

// -- index command tests ----------------------------------------------------

/// Dispatch an insert of the given documents (each a bson.Value .doc).
fn dispatch_insert(
    tdb: *TestDb,
    io: std.Io,
    coll_name: []const u8,
    docs: []const bson.Value,
) !void {
    var ctx = tdb.ctx(io);
    var msg = try parse_fake_msg("insert", .{ .string = coll_name }, &.{
        .{ .key = "documents", .value = .{ .array = docs } },
    });
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    // `ok: 1` is not success for an insert batch: a rejected document comes
    // back as a writeError alongside it. Asserting only `ok` let a corpus
    // silently shrink -- when _id_ became a unique index, the mixed-type
    // corpus below lost its int64 1 document and every test over it still
    // passed, over nine documents instead of ten.
    if (bson.get_pair(reply.pairs.items, "writeErrors")) |we| {
        std.debug.print("dispatch_insert: unexpected writeErrors: {any}\n", .{we});
        return error.TestUnexpectedResult;
    }
    try testing.expectEqual(@as(i32, @intCast(docs.len)), bson.get_pair(reply.pairs.items, "n").?.int32);
}

/// Dispatch createIndexes for one spec.
fn dispatch_create_index(tdb: *TestDb, io: std.Io, coll_name: []const u8, spec: bson.Value) !void {
    var ctx = tdb.ctx(io);
    const specs = [_]bson.Value{spec};
    var msg = try parse_fake_msg("createIndexes", .{ .string = coll_name }, &.{
        .{ .key = "indexes", .value = .{ .array = &specs } },
    });
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
}

/// Dispatch find and append the serialized _id of every result to `out`.
fn dispatch_find_ids(
    tdb: *TestDb,
    io: std.Io,
    coll_name: []const u8,
    filter: []const bson.Pair,
    out: *std.ArrayListUnmanaged([]u8),
) !void {
    var ctx = tdb.ctx(io);
    var msg = try parse_fake_msg("find", .{ .string = coll_name }, &.{
        .{ .key = "filter", .value = .{ .doc = filter } },
    });
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    const cur = bson.get_pair(reply.pairs.items, "cursor") orelse return error.TestUnexpectedResult;
    const batch = switch (bson.get_pair(cur.doc, "firstBatch") orelse return error.TestUnexpectedResult) {
        .array => |a| a,
        else => return error.TestUnexpectedResult,
    };
    for (batch) |d| {
        const idv = bson.get_pair(d.doc, "_id") orelse continue;
        try out.append(testing.allocator, try bson.serialize_value(testing.allocator, idv));
    }
    std.mem.sort([]u8, out.items, {}, less_u8);
}

fn less_u8(_: void, a: []u8, b: []u8) bool {
    return std.mem.order(u8, a, b) == .lt;
}

test "createIndexes, listIndexes, dropIndexes, and idempotent re-create" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    // createIndexes builds the index immediately.
    {
        var ctx = tdb.ctx(io);
        const specs = [_]bson.Value{.{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "email", .value = .{ .int32 = 1 } }} } },
            .{ .key = "name", .value = .{ .string = "email_1" } },
        } }};
        var msg = try parse_fake_msg("createIndexes", .{ .string = "users" }, &.{
            .{ .key = "indexes", .value = .{ .array = &specs } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
        try testing.expectEqual(@as(i64, 1), bson.get_pair(reply.pairs.items, "numIndexesBefore").?.int32);
        try testing.expectEqual(@as(i64, 2), bson.get_pair(reply.pairs.items, "numIndexesAfter").?.int32);
    }

    // Idempotent re-create of the same spec.
    try dispatch_create_index(&tdb, io, "users", .{ .doc = &.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "email", .value = .{ .int32 = 1 } }} } },
        .{ .key = "name", .value = .{ .string = "email_1" } },
    } });

    // listIndexes: _id_ first, then the secondary.
    {
        var ctx = tdb.ctx(io);
        var msg = try parse_fake_msg("listIndexes", .{ .string = "users" }, &.{});
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
        const cur = bson.get_pair(reply.pairs.items, "cursor").?;
        const batch = bson.get_pair(cur.doc, "firstBatch").?.array;
        try testing.expectEqual(@as(usize, 2), batch.len);
        try testing.expectEqualStrings("_id_", bson.get_pair(batch[0].doc, "name").?.string);
        try testing.expectEqualStrings("email_1", bson.get_pair(batch[1].doc, "name").?.string);
        const key_pairs = bson.get_pair(batch[1].doc, "key").?.doc;
        try testing.expect(bson.get_pair(key_pairs, "email") != null);
    }

    // listIndexes on a missing collection: NamespaceNotFound.
    {
        var ctx = tdb.ctx(io);
        var msg = try parse_fake_msg("listIndexes", .{ .string = "nope" }, &.{});
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(@as(i32, 26), bson.get_pair(reply.pairs.items, "code").?.int32);
    }

    // dropIndexes("*") removes the secondary but keeps _id_.
    {
        var ctx = tdb.ctx(io);
        var msg = try parse_fake_msg("dropIndexes", .{ .string = "users" }, &.{
            .{ .key = "index", .value = .{ .string = "*" } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
        try testing.expectEqual(@as(i64, 2), bson.get_pair(reply.pairs.items, "nIndexesWas").?.int32);
    }
    try testing.expectEqual(@as(usize, 0), tdb.engine.get_collection("test", "users").?.indexes.items.len);

    // dropIndexes("_id_") errors.
    {
        var ctx = tdb.ctx(io);
        var msg = try parse_fake_msg("dropIndexes", .{ .string = "users" }, &.{
            .{ .key = "index", .value = .{ .string = "_id_" } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(@as(i32, 72), bson.get_pair(reply.pairs.items, "code").?.int32);
    }
}

test "TTL index round-trips through createIndexes/listIndexes; bad specs give 67" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    // A driver sends expireAfterSeconds as a double.
    try dispatch_create_index(&tdb, io, "sessions", .{ .doc = &.{
        .{
            .key = "key",
            .value = .{ .doc = &.{
                .{ .key = "expireAt", .value = .{ .int32 = 1 } },
            } },
        },

        .{ .key = "name", .value = .{ .string = "expireAt_1" } },
        .{ .key = "expireAfterSeconds", .value = .{ .double = 60.0 } },
    } });
    try testing.expectEqual(@as(?i64, 60), tdb.engine.get_collection("test", "sessions").?.indexes.items[0].ttl);

    // listIndexes reports it back.
    {
        var ctx = tdb.ctx(io);
        var msg = try parse_fake_msg("listIndexes", .{ .string = "sessions" }, &.{});
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        const cur = bson.get_pair(reply.pairs.items, "cursor").?;
        const batch = bson.get_pair(cur.doc, "firstBatch").?.array;
        try testing.expectEqual(@as(usize, 2), batch.len);
        try testing.expectEqual(@as(i32, 60), bson.get_pair(batch[1].doc, "expireAfterSeconds").?.int32);
        // The _id_ entry never carries one.
        try testing.expect(bson.get_pair(batch[0].doc, "expireAfterSeconds") == null);
    }

    // Same name and key, different expiry: IndexOptionsConflict, as in
    // MongoDB (changing it is a collMod, which this server does not have).
    const bad = [_]struct { spec: bson.Value, code: i32 }{
        .{ .code = 85, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "expireAt", .value = .{ .int32 = 1 } }} } },
            .{ .key = "name", .value = .{ .string = "expireAt_1" } },
            .{ .key = "expireAfterSeconds", .value = .{ .int32 = 90 } },
        } } },
        // TTL on a compound key.
        .{ .code = 67, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{
                .{ .key = "a", .value = .{ .int32 = 1 } },
                .{ .key = "b", .value = .{ .int32 = 1 } },
            } } },
            .{ .key = "expireAfterSeconds", .value = .{ .int32 = 60 } },
        } } },
        // Negative and non-numeric expiries.
        .{ .code = 67, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
            .{ .key = "expireAfterSeconds", .value = .{ .int32 = -1 } },
        } } },
        .{ .code = 67, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
            .{ .key = "expireAfterSeconds", .value = .{ .string = "60" } },
        } } },
        // Past MongoDB's 2147483647 bound.
        .{ .code = 67, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
            .{ .key = "expireAfterSeconds", .value = .{ .int64 = index.max_expire_after_seconds + 1 } },
        } } },
        // {_id: 1} is otherwise an idempotent no-op, but an expiry on it
        // would be silently dropped, so it is rejected instead.
        .{ .code = 197, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} } },
            .{ .key = "expireAfterSeconds", .value = .{ .int32 = 60 } },
        } } },
        // A partial filter holding an operator that narrows nothing another
        // predicate could be checked against.
        .{ .code = 67, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
            .{ .key = "partialFilterExpression", .value = .{ .doc = &.{
                .{ .key = "t", .value = .{ .doc = &.{.{ .key = "$ne", .value = .{ .int32 = 1 } }} } },
            } } },
        } } },
        // A filter that is not a document at all.
        .{ .code = 14, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
            .{ .key = "partialFilterExpression", .value = .{ .int32 = 1 } },
        } } },
        // Sparse and a partial filter overlap and may not be combined.
        .{ .code = 67, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
            .{ .key = "sparse", .value = .{ .bool = true } },
            .{ .key = "partialFilterExpression", .value = .{ .doc = &.{
                .{ .key = "t", .value = .{ .bool = true } },
            } } },
        } } },
        // The three hashed refusals. Each code is a bare location number
        // measured on mongod 8.3.7, and each is a different kind of no: two
        // hashed components order nothing, a unique hashed index cannot tell
        // a duplicate from a collision, and an unrecognised string names an
        // index type this server does not have.
        .{ .code = 31303, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{
                .{ .key = "a", .value = .{ .string = "hashed" } },
                .{ .key = "b", .value = .{ .string = "hashed" } },
            } } },
        } } },
        .{ .code = 16764, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .string = "hashed" } }} } },
            .{ .key = "unique", .value = .{ .bool = true } },
        } } },
        .{ .code = 67, .spec = .{ .doc = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .string = "bogus" } }} } },
        } } },
    };
    for (bad) |case| {
        var ctx = tdb.ctx(io);
        const specs = [_]bson.Value{case.spec};
        var msg = try parse_fake_msg("createIndexes", .{ .string = "sessions" }, &.{
            .{ .key = "indexes", .value = .{ .array = &specs } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(case.code, bson.get_pair(reply.pairs.items, "code").?.int32);
    }
    // Nothing partial was registered by the rejected specs.
    try testing.expectEqual(@as(usize, 1), tdb.engine.get_collection("test", "sessions").?.indexes.items.len);
}

test "unique index constraint returns 11000 through insert and update" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    try dispatch_create_index(&tdb, io, "users", .{ .doc = &.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "email", .value = .{ .int32 = 1 } }} } },
        .{ .key = "name", .value = .{ .string = "email_1" } },
        .{ .key = "unique", .value = .{ .bool = true } },
    } });

    const docs = [_]bson.Value{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "email", .value = .{ .string = "a@x.io" } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "email", .value = .{ .string = "a@x.io" } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 3 } }, .{ .key = "email", .value = .{ .string = "b@x.io" } } } },
    };
    var ctx = tdb.ctx(io);
    // Unordered, so all three documents are attempted: the second half of this
    // test needs `_id: 3` to exist, and an ordered batch stops at the
    // duplicate before reaching it.
    var msg = try parse_fake_msg("insert", .{ .string = "users" }, &.{
        .{ .key = "documents", .value = .{ .array = &docs } },
        .{ .key = "ordered", .value = .{ .bool = false } },
    });
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);
    // 2 inserted, 1 writeError with code 11000 naming the index.
    try testing.expectEqual(@as(i64, 2), bson.get_pair(reply.pairs.items, "n").?.int32);
    const errors = bson.get_pair(reply.pairs.items, "writeErrors").?.array;
    try testing.expectEqual(@as(usize, 1), errors.len);
    try testing.expectEqual(@as(i64, 11000), bson.get_pair(errors[0].doc, "code").?.int32);
    const errmsg = bson.get_pair(errors[0].doc, "errmsg").?.string;
    try testing.expect(std.mem.indexOf(u8, errmsg, "email_1") != null);
    try testing.expect(std.mem.indexOf(u8, errmsg, "E11000") != null);

    // An update that collides is reported as a writeError with code 11000.
    const updates = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 3 } }} } },
        .{ .key = "u", .value = .{ .doc = &.{.{ .key = "$set", .value = .{ .doc = &.{.{ .key = "email", .value = .{ .string = "a@x.io" } }} } }} } },
    } }};
    var msg2 = try parse_fake_msg("update", .{ .string = "users" }, &.{
        .{ .key = "updates", .value = .{ .array = &updates } },
    });
    defer msg2.deinit();
    var reply2 = wire.Reply.init(testing.allocator);
    defer reply2.deinit();
    try dispatch(&ctx, &msg2, &reply2);
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply2.pairs.items, "ok").?.double);
    try testing.expectEqual(@as(i64, 0), bson.get_pair(reply2.pairs.items, "nModified").?.int32);
    const up_errs = bson.get_pair(reply2.pairs.items, "writeErrors").?.array;
    try testing.expectEqual(@as(usize, 1), up_errs.len);
    try testing.expectEqual(@as(i64, 11000), bson.get_pair(up_errs[0].doc, "code").?.int32);
}

test "an array under a hashed index fails its own document and no other" {
    // Measured on mongod 8.3.7: `ok: 1` with one writeError, not a command
    // error -- so the rest of the batch still lands. Getting this wrong the
    // other way would turn one bad document into a whole failed insert.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    try dispatch_create_index(&tdb, io, "evt", .{ .doc = &.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .string = "hashed" } }} } },
    } });

    const docs = [_]bson.Value{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "a", .value = .{ .int32 = 7 } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "a", .value = .{ .array = &.{
            .{ .int32 = 1 },
            .{ .int32 = 2 },
        } } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 3 } }, .{ .key = "a", .value = .{ .int32 = 8 } } } },
    };
    var ctx = tdb.ctx(io);
    // Unordered on purpose: what this test is about is that one bad document
    // does not sink the ones around it, and an *ordered* batch stops at the
    // first failure by design -- so the claim is only observable here.
    var msg = try parse_fake_msg("insert", .{ .string = "evt" }, &.{
        .{ .key = "documents", .value = .{ .array = &docs } },
        .{ .key = "ordered", .value = .{ .bool = false } },
    });
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    try testing.expectEqual(@as(i64, 2), bson.get_pair(reply.pairs.items, "n").?.int32);
    const errors = bson.get_pair(reply.pairs.items, "writeErrors").?.array;
    try testing.expectEqual(@as(usize, 1), errors.len);
    try testing.expectEqual(@as(i64, 1), bson.get_pair(errors[0].doc, "index").?.int32);
    try testing.expectEqual(@as(i64, 16766), bson.get_pair(errors[0].doc, "code").?.int32);

    // The same value arriving through an update is the same answer, and the
    // document is left as it was. Mutation: return the error instead of
    // appending a writeError and `ok` goes to 0 here.
    const updates = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 3 } }} } },
        .{ .key = "u", .value = .{ .doc = &.{.{ .key = "$set", .value = .{ .doc = &.{
            .{ .key = "a", .value = .{ .array = &.{.{ .int32 = 1 }} } },
        } } }} } },
    } }};
    var msg2 = try parse_fake_msg("update", .{ .string = "evt" }, &.{
        .{ .key = "updates", .value = .{ .array = &updates } },
    });
    defer msg2.deinit();
    var reply2 = wire.Reply.init(testing.allocator);
    defer reply2.deinit();
    try dispatch(&ctx, &msg2, &reply2);
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply2.pairs.items, "ok").?.double);
    try testing.expectEqual(@as(i64, 0), bson.get_pair(reply2.pairs.items, "nModified").?.int32);
    const up_errs = bson.get_pair(reply2.pairs.items, "writeErrors").?.array;
    try testing.expectEqual(@as(i64, 16766), bson.get_pair(up_errs[0].doc, "code").?.int32);
}

/// Free a list of serialized ids (each element is gpa-owned).
fn free_id_list(gpa: std.mem.Allocator, list: *std.ArrayListUnmanaged([]u8)) void {
    for (list.items) |id| gpa.free(id);
    list.deinit(gpa);
}

/// Free the serialized ids and reset the list, keeping capacity.
fn clear_id_list(gpa: std.mem.Allocator, list: *std.ArrayListUnmanaged([]u8)) void {
    for (list.items) |id| gpa.free(id);
    list.clearRetainingCapacity();
}

/// Runs `distinct` and hands back its `values`. The caller owns `reply`,
/// because the values are allocated in the reply's arena.
fn distinct_values(
    tdb: *TestDb,
    io: std.Io,
    reply: *wire.Reply,
    coll: []const u8,
    extra: []const bson.Pair,
) ![]const bson.Value {
    var ctx = tdb.ctx(io);
    var msg = try parse_fake_msg("distinct", .{ .string = coll }, extra);
    defer msg.deinit();
    try dispatch(&ctx, &msg, reply);
    return switch (bson.get_pair(reply.pairs.items, "values") orelse return error.TestUnexpectedResult) {
        .array => |a| a,
        else => error.TestUnexpectedResult,
    };
}

test "distinct answers a sorted set, not the order it met the values" {
    // The load-bearing property, and the one that is not guessable: mongod
    // sorts the answer in canonical BSON order. Insertion order is the
    // obvious implementation and it is wrong -- so the documents here are
    // seeded in an order that tells the two apart, and `null` is included
    // because its type ranks below strings and would otherwise trail them.
    //
    // Mutation check: delete the `std.mem.sort` in cmd_distinct and this
    // reads ["b", "a", null].
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    try dispatch_insert(&tdb, io, "d", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "s", .value = .{ .string = "b" } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "s", .value = .{ .string = "a" } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 3 } }, .{ .key = "s", .value = .null } } },
        // No `s` at all: contributes nothing, where an explicit null contributes
        // null. Measured -- the two are not the same absence.
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 4 } }} },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 5 } }, .{ .key = "s", .value = .{ .string = "a" } } } },
    });

    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    const values = try distinct_values(&tdb, io, &reply, "d", &.{
        .{ .key = "key", .value = .{ .string = "s" } },
    });
    try testing.expectEqual(@as(usize, 3), values.len);
    try testing.expect(values[0] == .null);
    try testing.expectEqualStrings("a", values[1].string);
    try testing.expectEqualStrings("b", values[2].string);
}

test "distinct unwinds a terminal array exactly one level" {
    // `[[7, 8], 9]` answers `[7, 8]` and `9` -- the inner array is a value,
    // not something to descend into. Both halves are measured, and both
    // mutations are visible here: no unwinding at all makes `[1, 2, 2]` a
    // value, and recursive unwinding turns `[7, 8]` into 7 and 8.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    const inner = [_]bson.Value{ .{ .int32 = 7 }, .{ .int32 = 8 } };
    try dispatch_insert(&tdb, io, "d", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "arr", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 }, .{ .int32 = 2 } } } },
        } },
        // An empty array contributes nothing, the way a missing field does.
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 2 } },
            .{ .key = "arr", .value = .{ .array = &.{} } },
        } },
        // A non-array at the key is itself one value.
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 3 } },
            .{ .key = "arr", .value = .{ .string = "not an array" } },
        } },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 4 } },
            .{ .key = "arr", .value = .{ .array = &.{ .{ .array = &inner }, .{ .int32 = 9 } } } },
        } },
    });

    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    const values = try distinct_values(&tdb, io, &reply, "d", &.{
        .{ .key = "key", .value = .{ .string = "arr" } },
    });
    // Canonical order again: the numbers, then the string, then the array.
    try testing.expectEqual(@as(usize, 5), values.len);
    try testing.expectEqual(@as(i32, 1), values[0].int32);
    try testing.expectEqual(@as(i32, 2), values[1].int32);
    try testing.expectEqual(@as(i32, 9), values[2].int32);
    try testing.expectEqualStrings("not an array", values[3].string);
    try testing.expectEqual(@as(usize, 2), values[4].array.len);
    try testing.expectEqual(@as(i32, 7), values[4].array[0].int32);
}

test "distinct dedupes by value, so an int 1 and a double 1.0 are one" {
    // Deduping and sorting are the same comparator, which is why this falls
    // out for free -- and why `null` and `"1"` survive alongside it. The
    // surviving spelling is the first the scan met, because the sort is
    // stable; a switch to an unstable sort would make this arbitrary.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    try dispatch_insert(&tdb, io, "d", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "m", .value = .{ .int32 = 1 } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "m", .value = .{ .double = 1.0 } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 3 } }, .{ .key = "m", .value = .{ .string = "1" } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 4 } }, .{ .key = "m", .value = .null } } },
    });

    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    const values = try distinct_values(&tdb, io, &reply, "d", &.{
        .{ .key = "key", .value = .{ .string = "m" } },
    });
    try testing.expectEqual(@as(usize, 3), values.len);
    try testing.expect(values[0] == .null);
    try testing.expectEqual(@as(i32, 1), values[1].int32);
    try testing.expectEqualStrings("1", values[2].string);
}

test "distinct traverses a path through an array of subdocuments" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    try dispatch_insert(&tdb, io, "d", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "d", .value = .{ .int32 = 5 } }} } },
        } },
        // Multikey: both subdocuments contribute, which is the same traversal
        // the matcher and the index generator use.
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 2 } },
            .{ .key = "n", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "d", .value = .{ .int32 = 1 } }} },
                .{ .doc = &.{.{ .key = "d", .value = .{ .int32 = 2 } }} },
            } } },
        } },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 3 } },
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "d", .value = .{ .int32 = 5 } }} } },
        } },
    });

    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    const values = try distinct_values(&tdb, io, &reply, "d", &.{
        .{ .key = "key", .value = .{ .string = "n.d" } },
    });
    try testing.expectEqual(@as(usize, 3), values.len);
    try testing.expectEqual(@as(i32, 1), values[0].int32);
    try testing.expectEqual(@as(i32, 2), values[1].int32);
    try testing.expectEqual(@as(i32, 5), values[2].int32);
}

test "distinct answers the empty set where it has nothing, rather than erroring" {
    // Three separate ways of having nothing, all of them `ok: 1` with an empty
    // array rather than an error. The empty key in particular reads like a
    // malformed request and is not one.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    try dispatch_insert(&tdb, io, "d", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "x", .value = .{ .int32 = 11 } } } },
    });

    const cases = [_]struct { coll: []const u8, key: []const u8 }{
        .{ .coll = "no_such_collection", .key = "x" },
        .{ .coll = "d", .key = "nothing_has_this" },
        .{ .coll = "d", .key = "" },
    };
    for (cases) |c| {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        const values = try distinct_values(&tdb, io, &reply, c.coll, &.{
            .{ .key = "key", .value = .{ .string = c.key } },
        });
        try testing.expectEqual(@as(usize, 0), values.len);
        try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    }
}

test "distinct refuses a malformed request with mongod's own codes" {
    // Measured against mongod 8.3.7, not recalled: the missing `key` is an IDL
    // parse failure (40414) while a wrong-typed one is a TypeMismatch (14),
    // and a *null* query is an empty filter rather than a wrong type.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const key_x = bson.Pair{ .key = "key", .value = .{ .string = "x" } };
    try testing.expectEqual(@as(?i32, 40414), try run_for_code(&ctx, "distinct", .{ .string = "d" }, &.{}));
    try testing.expectEqual(@as(?i32, 14), try run_for_code(&ctx, "distinct", .{ .string = "d" }, &.{
        .{ .key = "key", .value = .{ .int32 = 7 } },
    }));
    try testing.expectEqual(@as(?i32, 14), try run_for_code(&ctx, "distinct", .{ .string = "d" }, &.{
        .{ .key = "key", .value = .{ .doc = &.{} } },
    }));
    try testing.expectEqual(@as(?i32, 14), try run_for_code(&ctx, "distinct", .{ .string = "d" }, &.{
        key_x, .{ .key = "query", .value = .{ .int32 = 7 } },
    }));
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "distinct", .{ .string = "d" }, &.{
        key_x, .{ .key = "query", .value = .null },
    }));
    // An unknown top-level field is tolerated. mongod's IDL refuses it with
    // 40415, but this server tolerates unknown fields on every command, and
    // `comment` and `rawData` -- which the CRUD corpus requires be ignored --
    // arrive through exactly this door.
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "distinct", .{ .string = "d" }, &.{
        key_x,
        .{ .key = "comment", .value = .{ .string = "c" } },
        .{ .key = "rawData", .value = .{ .bool = true } },
    }));

    // The message text is mongod's, reproduced rather than paraphrased,
    // because a driver that matches on it is matching on this.
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("distinct", .{ .string = "d" }, &.{});
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqualStrings(
        "BSON field 'distinctCommandRequest.key' is missing but a required field",
        bson.get_pair(reply.pairs.items, "errmsg").?.string,
    );
}

test "distinct applies its filter before collecting" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    try dispatch_insert(&tdb, io, "d", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "x", .value = .{ .int32 = 11 } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "x", .value = .{ .int32 = 22 } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 3 } }, .{ .key = "x", .value = .{ .int32 = 33 } } } },
    });

    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    const values = try distinct_values(&tdb, io, &reply, "d", &.{
        .{ .key = "key", .value = .{ .string = "x" } },
        .{ .key = "query", .value = .{ .doc = &.{
            .{ .key = "_id", .value = .{ .doc = &.{.{ .key = "$gt", .value = .{ .int32 = 1 } }} } },
        } } },
    });
    try testing.expectEqual(@as(usize, 2), values.len);
    try testing.expectEqual(@as(i32, 22), values[0].int32);
    try testing.expectEqual(@as(i32, 33), values[1].int32);
}

test "drop does not unlock the collection it just freed" {
    // Regression test for a use-after-free: dispatch held `drop`'s collection
    // lock across the handler, the handler freed the Collection the lock lives
    // in, and dispatch then ran `unlock_collection` on freed memory. One
    // insert and one drop was enough -- SIGSEGV inside `Io.RwLock.unlock`.
    //
    // Two things kept it hidden. `drop` had no unit test at all: before this
    // one, every `parse_fake_msg("drop", ...)` in the tree was inside a test
    // written to hunt it. And over the wire it did not fault -- 25
    // insert/drop cycles against a live server pass -- because the general
    // allocator leaves the freed page mapped, so the atomic write lands
    // somewhere harmless. testing.allocator is what makes it visible, which
    // is exactly why this test belongs here rather than in an e2e script.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "arr", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
    });
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "drop", .{ .string = "arr" }, &.{}));
    try testing.expect(ctx.engine.get_collection("test", "arr") == null);

    // The namespace is reusable afterwards, and dropping it again is
    // NamespaceNotFound rather than a second free.
    try dispatch_insert(&tdb, io, "arr", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} },
    });
    try testing.expectEqual(@as(i32, 1), try doc_count(&ctx, "arr"));
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "drop", .{ .string = "arr" }, &.{}));
    try testing.expectEqual(
        @as(?i32, @intFromEnum(ErrorCode.namespace_not_found)),
        try run_for_code(&ctx, "drop", .{ .string = "arr" }, &.{}),
    );
}

test "dropDatabase frees its collections without unlocking them" {
    // The same shape one level up, and the reason the epilogue is now keyed on
    // `kind == .write`: dropDatabase is the one write that never held a
    // collection lock, so it never reached the commit/checkpoint epilogue.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "one", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
    });
    try dispatch_insert(&tdb, io, "two", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} },
    });
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "dropDatabase", .{ .int32 = 1 }, &.{}));
    try testing.expect(ctx.engine.get_collection("test", "one") == null);
    try testing.expect(ctx.engine.get_collection("test", "two") == null);
}

test "a positional update is refused on the wire and stores nothing" {
    // The end of the chain the unit tests start: the refusal has to reach the
    // client as a code, and the stored document -- not just the working copy
    // -- has to be the one that was there before.
    //
    // Every case here previously answered ok: 1 with nModified: 1, having
    // replaced `y` with a document keyed by the path segment's text.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const cases = [_]struct { coll: []const u8, path: []const u8, code: i32 }{
        .{ .coll = "a1", .path = "y.$[i].b", .code = 2 }, // no array filter binds `i`
        .{ .coll = "a2", .path = "$[]", .code = 2 }, // positional in first position
        .{ .coll = "a3", .path = "y.$.b", .code = 2 }, // no predicate for `$` to use
        .{ .coll = "a4", .path = "y.nope.b", .code = 28 }, // PathNotViable, same branch
    };
    for (cases) |c| {
        try dispatch_insert(&tdb, io, c.coll, &.{
            .{ .doc = &.{
                .{ .key = "_id", .value = .{ .int32 = 1 } },
                .{ .key = "y", .value = .{ .array = &.{
                    .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 3 } }} },
                } } },
            } },
        });

        const updates = [_]bson.Value{.{ .doc = &.{
            .{ .key = "q", .value = .{ .doc = &.{} } },
            .{ .key = "u", .value = .{ .doc = &.{
                .{ .key = "$set", .value = .{ .doc = &.{
                    .{ .key = c.path, .value = .{ .int32 = 2 } },
                } } },
            } } },
        } }};
        try testing.expectEqual(@as(?i32, c.code), try run_for_code(&ctx, "update", .{ .string = c.coll }, &.{
            .{ .key = "updates", .value = .{ .array = &updates } },
        }));

        // Read it back through `distinct`: if the array survived it still has
        // an element with `b: 3`, and if it was overwritten by a document
        // there is nothing at `y.b` at all.
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        const values = try distinct_values(&tdb, io, &reply, c.coll, &.{
            .{ .key = "key", .value = .{ .string = "y.b" } },
        });
        try testing.expectEqual(@as(usize, 1), values.len);
        try testing.expectEqual(@as(i32, 3), values[0].int32);
    }
}

test "an all-positional update writes every element on the wire" {
    // The other end of the same chain: `$[]` reaches the stored document, and
    // reaches *all* of it. `distinct` on `y.b` is the check that says so in one
    // number -- two values means only one element moved.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "all", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "y", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 3 } }} },
                .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} },
            } } },
        } },
    });

    const updates = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{} } },
        .{ .key = "u", .value = .{ .doc = &.{
            .{ .key = "$set", .value = .{ .doc = &.{
                .{ .key = "y.$[].b", .value = .{ .int32 = 9 } },
            } } },
        } } },
    } }};
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "update", .{ .string = "all" }, &.{
        .{ .key = "updates", .value = .{ .array = &updates } },
    }));

    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    const values = try distinct_values(&tdb, io, &reply, "all", &.{
        .{ .key = "key", .value = .{ .string = "y.b" } },
    });
    try testing.expectEqual(@as(usize, 1), values.len);
    try testing.expectEqual(@as(i32, 9), values[0].int32);
}

test "arrayFilters reach the update, and are refused before the scan" {
    // The plumbing, end to end: an identifier in the path only means anything
    // if the filter beside it arrives with it.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "af", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "y", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 3 } }} },
                .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} },
            } } },
        } },
    });

    const filters = [_]bson.Value{.{ .doc = &.{.{ .key = "i.b", .value = .{ .int32 = 3 } }} }};
    const updates = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{} } },
        .{ .key = "u", .value = .{ .doc = &.{
            .{ .key = "$set", .value = .{ .doc = &.{
                .{ .key = "y.$[i].b", .value = .{ .int32 = 9 } },
            } } },
        } } },
        .{ .key = "arrayFilters", .value = .{ .array = &filters } },
    } }};
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "update", .{ .string = "af" }, &.{
        .{ .key = "updates", .value = .{ .array = &updates } },
    }));

    // Only the element the filter selected moved. Mutation check: drop the
    // `arrayFilters` read in `cmd_update` and this is a `NoArrayFilter` reply
    // instead, which is the honest failure -- but silently ignoring the field
    // would write both elements.
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    const values = try distinct_values(&tdb, io, &reply, "af", &.{
        .{ .key = "key", .value = .{ .string = "y.b" } },
    });
    try testing.expectEqual(@as(usize, 2), values.len);
    try testing.expectEqual(@as(i32, 1), values[0].int32);
    try testing.expectEqual(@as(i32, 9), values[1].int32);

    // A filter no path uses is refused even when the query matches nothing at
    // all, which is what makes the check belong beside the scan rather than
    // inside `apply`. Mutation check: delete the standalone `update.validate`
    // call and this answers ok -- `apply` runs once per matched document, and
    // there are none.
    const unused = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{.{ .key = "nomatch", .value = .{ .int32 = 1 } }} } },
        .{ .key = "u", .value = .{ .doc = &.{
            .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "y.b", .value = .{ .int32 = 2 } }} } },
        } } },
        .{ .key = "arrayFilters", .value = .{ .array = &filters } },
    } }};
    try testing.expectEqual(@as(?i32, 9), try run_for_code(&ctx, "update", .{ .string = "af" }, &.{
        .{ .key = "updates", .value = .{ .array = &unused } },
    }));

    // Shape is the command's business, and it answers TypeMismatch for it.
    const bad = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{} } },
        .{ .key = "u", .value = .{ .doc = &.{
            .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "y.$[i].b", .value = .{ .int32 = 9 } }} } },
        } } },
        .{ .key = "arrayFilters", .value = .{ .array = &.{.{ .int32 = 3 }} } },
    } }};
    try testing.expectEqual(@as(?i32, 14), try run_for_code(&ctx, "update", .{ .string = "af" }, &.{
        .{ .key = "updates", .value = .{ .array = &bad } },
    }));
    const not_an_array = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{} } },
        .{ .key = "u", .value = .{ .doc = &.{
            .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "y.$[i].b", .value = .{ .int32 = 9 } }} } },
        } } },
        .{ .key = "arrayFilters", .value = .{ .int32 = 1 } },
    } }};
    try testing.expectEqual(@as(?i32, 14), try run_for_code(&ctx, "update", .{ .string = "af" }, &.{
        .{ .key = "updates", .value = .{ .array = &not_an_array } },
    }));
}

test "aggregate $sort without a preceding $group sorts and frees correctly" {
    // Regression test for a remote, client-triggerable invalid free: the
    // $sort stage materialized its document list from the reply arena and
    // handed it to `trees`, which is freed with the gpa. Two things made it
    // survive for so long, and this test is shaped to close both:
    //
    //  - every existing aggregate test sorts *after* a $group, which leaves
    //    the stream already materialized so the guilty branch never runs.
    //    So this pipeline must have $sort with NO $group before it.
    //  - the symptom was allocator-dependent (macOS malloc aborted; other
    //    allocators may not notice). testing.allocator detects an invalid
    //    free itself, which is what gives this teeth in every mode.
    //
    // Mutation check: change the `all.append(ctx.gpa, ...)` back to
    // `all.append(arena, ...)` in cmd_aggregate and this goes red.
    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();

    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    // Insert out of order so a missing sort is visible, not coincidental.
    try dispatch_insert(&tdb, io, "agg", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "x", .value = .{ .int32 = 30 } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "x", .value = .{ .int32 = 10 } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 3 } }, .{ .key = "x", .value = .{ .int32 = 20 } } } },
    });

    const sort_stage = bson.Value{ .doc = &.{.{ .key = "$sort", .value = .{ .doc = &.{.{ .key = "x", .value = .{ .int32 = 1 } }} } }} };
    const stages = [_]bson.Value{sort_stage};

    var ctx = tdb.ctx(io);
    var msg = try parse_fake_msg("aggregate", .{ .string = "agg" }, &.{
        .{ .key = "pipeline", .value = .{ .array = &stages } },
        .{ .key = "cursor", .value = .{ .doc = &.{} } },
    });
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);

    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    const cur = bson.get_pair(reply.pairs.items, "cursor") orelse return error.TestUnexpectedResult;
    const batch = switch (bson.get_pair(cur.doc, "firstBatch") orelse return error.TestUnexpectedResult) {
        .array => |a| a,
        else => return error.TestUnexpectedResult,
    };
    try testing.expectEqual(@as(usize, 3), batch.len);
    // Ascending by x means _id order 2, 3, 1.
    const want = [_]i32{ 2, 3, 1 };
    for (batch, want) |d, id| {
        try testing.expectEqual(id, bson.get_pair(d.doc, "_id").?.int32);
    }
}

test "$out and $merge write through the epilogue" {
    // The write stages are the reason `Context.pending_write` exists. They
    // write to a collection the pipeline is not reading, and doing that inside
    // the handler would take a second collection lock while the first is held
    // -- which `Collection.lock`'s own comment forbids. So the handler computes
    // and the epilogue writes, with nothing held.
    //
    // Mutation check: apply the write inside the `$out` branch instead of
    // stashing it. Deadlocks rather than fails, which is the argument for the
    // epilogue in one line.
    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();

    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    try dispatch_insert(&tdb, io, "src", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "x", .value = .{ .int32 = 1 } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "x", .value = .{ .int32 = 2 } } } },
    });
    try dispatch_insert(&tdb, io, "dst", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 9 } }, .{ .key = "old", .value = .{ .bool = true } } } },
    });
    var ctx = tdb.ctx(io);

    const run = struct {
        fn go(c: *Context, stages: []const bson.Value) !wire.Reply {
            var reply = wire.Reply.init(testing.allocator);
            errdefer reply.deinit();
            var msg = try parse_fake_msg("aggregate", .{ .string = "src" }, &.{
                .{ .key = "pipeline", .value = .{ .array = stages } },
                .{ .key = "cursor", .value = .{ .doc = &.{} } },
            });
            defer msg.deinit();
            try dispatch(c, &msg, &reply);
            return reply;
        }
    }.go;

    // $out replaces the target outright: the pre-existing document is gone.
    {
        const stages = [_]bson.Value{.{ .doc = &.{.{ .key = "$out", .value = .{ .string = "dst" } }} }};
        var reply = try run(&ctx, &stages);
        defer reply.deinit();
        try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    }
    {
        const coll = ctx.engine.get_collection("test", "dst").?;
        try testing.expectEqual(@as(u64, 2), coll.doc_count);
    }

    // $merge keeps what it does not name and replaces what it does.
    try dispatch_insert(&tdb, io, "dst", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 9 } }, .{ .key = "old", .value = .{ .bool = true } } } },
    });
    {
        const stages = [_]bson.Value{.{ .doc = &.{.{ .key = "$merge", .value = .{ .doc = &.{
            .{ .key = "into", .value = .{ .string = "dst" } },
        } } }} }};
        var reply = try run(&ctx, &stages);
        defer reply.deinit();
        try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    }
    {
        const coll = ctx.engine.get_collection("test", "dst").?;
        try testing.expectEqual(@as(u64, 3), coll.doc_count);
    }

    // And the three shapes that are refused rather than half-honoured.
    const Case = struct { name: []const u8, stages: []const bson.Value, code: i32 };
    const out_then_match = [_]bson.Value{
        .{ .doc = &.{.{ .key = "$out", .value = .{ .string = "dst" } }} },
        .{ .doc = &.{.{ .key = "$match", .value = .{ .doc = &.{} } }} },
    };
    const merge_bare = [_]bson.Value{.{ .doc = &.{.{ .key = "$merge", .value = .{ .doc = &.{} } }} }};
    const merge_when = [_]bson.Value{.{ .doc = &.{.{ .key = "$merge", .value = .{ .doc = &.{
        .{ .key = "into", .value = .{ .string = "dst" } },
        .{ .key = "whenMatched", .value = .{ .string = "fail" } },
    } } }} }};
    const cases = [_]Case{
        .{ .name = "$out is not last", .stages = &out_then_match, .code = 40601 },
        .{ .name = "$merge without into", .stages = &merge_bare, .code = 40414 },
        .{ .name = "$merge with whenMatched", .stages = &merge_when, .code = 40415 },
    };
    for (cases) |c| {
        var reply = try run(&ctx, c.stages);
        defer reply.deinit();
        testing.expectEqual(@as(f64, 0.0), bson.get_pair(reply.pairs.items, "ok").?.double) catch |err| {
            std.debug.print("  {s}: answered ok:1\n", .{c.name});
            return err;
        };
        try testing.expectEqual(c.code, bson.get_pair(reply.pairs.items, "code").?.int32);
        // And nothing was written: a refused stage leaves the target alone.
        try testing.expectEqual(@as(u64, 3), ctx.engine.get_collection("test", "dst").?.doc_count);
    }
}

test "$project is a stage, not a note about how to print the answer" {
    // It used to set a variable applied once, at the emit. Three consequences,
    // all measured on a live server before this changed: only the *last*
    // `$project` in a pipeline had any effect; a `$match` after one still saw
    // the field it had removed; and `{y: {$literal: 5}}` read as falsy, which
    // flipped the whole projection into its exclusion branch and returned every
    // document minus `y`.
    //
    // Every answer below is byte-identical to mongod 8.3.7 on the same input.
    //
    // Mutation check: move the projection back to the emit -- pass `pp` to
    // `emit_first_batch` instead of transforming the stream -- and the first
    // two cases go red.
    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();

    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    try dispatch_insert(&tdb, io, "pj", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "g", .value = .{ .string = "a" } }, .{ .key = "x", .value = .{ .int32 = 10 } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "g", .value = .{ .string = "b" } }, .{ .key = "x", .value = .{ .int32 = 20 } } } },
    });
    var ctx = tdb.ctx(io);

    const keep_g = bson.Value{ .doc = &.{.{ .key = "$project", .value = .{ .doc = &.{
        .{ .key = "g", .value = .{ .int32 = 1 } },
    } } }} };

    // A $match after a $project cannot see what the projection removed.
    {
        const match_x = bson.Value{ .doc = &.{.{ .key = "$match", .value = .{ .doc = &.{
            .{ .key = "x", .value = .{ .int32 = 10 } },
        } } }} };
        const stages = [_]bson.Value{ keep_g, match_x };
        var msg = try parse_fake_msg("aggregate", .{ .string = "pj" }, &.{
            .{ .key = "pipeline", .value = .{ .array = &stages } },
            .{ .key = "cursor", .value = .{ .doc = &.{} } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        const cur = bson.get_pair(reply.pairs.items, "cursor").?;
        try testing.expectEqual(@as(usize, 0), bson.get_pair(cur.doc, "firstBatch").?.array.len);
    }

    // And a $group after one reads the projected document, not the stored one.
    {
        const group_g = bson.Value{ .doc = &.{.{ .key = "$group", .value = .{ .doc = &.{
            .{ .key = "_id", .value = .null },
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "$sum", .value = .{ .int32 = 1 } }} } },
            .{ .key = "x", .value = .{ .doc = &.{.{ .key = "$sum", .value = .{ .string = "$x" } }} } },
        } } }} };
        const stages = [_]bson.Value{ keep_g, group_g };
        var msg = try parse_fake_msg("aggregate", .{ .string = "pj" }, &.{
            .{ .key = "pipeline", .value = .{ .array = &stages } },
            .{ .key = "cursor", .value = .{ .doc = &.{} } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        const cur = bson.get_pair(reply.pairs.items, "cursor").?;
        const batch = bson.get_pair(cur.doc, "firstBatch").?.array;
        try testing.expectEqual(@as(usize, 1), batch.len);
        try testing.expectEqual(@as(i32, 2), bson.get_pair(batch[0].doc, "n").?.int32);
        // `x` was projected away, so summing it is summing nothing.
        try testing.expectEqual(@as(i32, 0), bson.get_pair(batch[0].doc, "x").?.int32);
    }

    // The three shapes mongod refuses, refused with its codes.
    const Case = struct { name: []const u8, spec: []const bson.Pair, code: i32 };
    const cases = [_]Case{
        .{ .name = "empty", .spec = &.{}, .code = 51272 },
        .{
            .name = "mixed inclusion and exclusion",
            .spec = &.{
                .{ .key = "g", .value = .{ .int32 = 1 } },
                .{ .key = "x", .value = .{ .int32 = 0 } },
            },
            .code = 31254,
        },
        // A computed field and a nested spec stood here until the expression
        // evaluator and the flattening landed; both work now. What is left is
        // the one shape mongod refuses too.
        .{
            .name = "an unknown expression",
            .spec = &.{.{ .key = "y", .value = .{ .doc = &.{.{ .key = "$bogusExpr", .value = .{ .int32 = 5 } }} } }},
            .code = 168,
        },
    };
    for (cases) |c| {
        const stages = [_]bson.Value{.{ .doc = &.{.{ .key = "$project", .value = .{ .doc = c.spec } }} }};
        var msg = try parse_fake_msg("aggregate", .{ .string = "pj" }, &.{
            .{ .key = "pipeline", .value = .{ .array = &stages } },
            .{ .key = "cursor", .value = .{ .doc = &.{} } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        testing.expectEqual(@as(f64, 0.0), bson.get_pair(reply.pairs.items, "ok").?.double) catch |err| {
            std.debug.print("  {s}: answered ok:1\n", .{c.name});
            return err;
        };
        testing.expectEqual(c.code, bson.get_pair(reply.pairs.items, "code").?.int32) catch |err| {
            std.debug.print("  {s}: wrong code\n", .{c.name});
            return err;
        };
    }
}

test "a pipeline may group what an earlier stage generated" {
    // A remote crash, reachable by any client with a two-stage pipeline and no
    // authentication in front of it: `$group` took `[]const u64` and was handed
    // `offs.items[start..end]` whatever the stream was made of. After a stage
    // that materializes -- another `$group`, and now `$project` -- `offs` is
    // empty while the bounds count trees, so the slice ran off an empty list
    // and panicked the server thread.
    //
    // "index out of bounds: index 2, len 0", measured against the binary at the
    // previous commit before this was written.
    //
    // Mutation check: hand `run_group` `.{ .offsets = offs.items[start..end] }`
    // unconditionally, and this aborts the run rather than failing it -- which
    // is exactly why it was worth a test rather than a code read.
    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();

    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    try dispatch_insert(&tdb, io, "gg", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "k", .value = .{ .string = "a" } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "k", .value = .{ .string = "a" } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 3 } }, .{ .key = "k", .value = .{ .string = "b" } } } },
    });

    // Group by key, then count the groups: the second $group reads what the
    // first one generated, which lives in no slab.
    const by_k = bson.Value{ .doc = &.{.{ .key = "$group", .value = .{ .doc = &.{
        .{ .key = "_id", .value = .{ .string = "$k" } },
        .{ .key = "n", .value = .{ .doc = &.{.{ .key = "$sum", .value = .{ .int32 = 1 } }} } },
    } } }} };
    const count_groups = bson.Value{
        .doc = &.{.{
            .key = "$group",
            .value = .{
                .doc = &.{
                    .{ .key = "_id", .value = .null },
                    .{ .key = "groups", .value = .{ .doc = &.{.{ .key = "$sum", .value = .{ .int32 = 1 } }} } },
                    // And a path that only resolves against the *generated* document,
                    // which is what makes this more than a bounds check.
                    .{ .key = "docs", .value = .{ .doc = &.{.{ .key = "$sum", .value = .{ .string = "$n" } }} } },
                },
            },
        }},
    };
    const stages = [_]bson.Value{ by_k, count_groups };

    var ctx = tdb.ctx(io);
    var msg = try parse_fake_msg("aggregate", .{ .string = "gg" }, &.{
        .{ .key = "pipeline", .value = .{ .array = &stages } },
        .{ .key = "cursor", .value = .{ .doc = &.{} } },
    });
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);

    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    const cur = bson.get_pair(reply.pairs.items, "cursor").?;
    const batch = bson.get_pair(cur.doc, "firstBatch").?.array;
    try testing.expectEqual(@as(usize, 1), batch.len);
    try testing.expectEqual(@as(i32, 2), bson.get_pair(batch[0].doc, "groups").?.int32);
    try testing.expectEqual(@as(i32, 3), bson.get_pair(batch[0].doc, "docs").?.int32);
}

test "$group refuses what it cannot compute instead of answering zero" {
    // The failure this closes was not a missing feature, it was a wrong number
    // reported as success. `{$avg: "$x"}` answered `0`, and so did `$max` and
    // `$push`; a compound `_id` collapsed every document into one group keyed
    // by the unevaluated expression; `{$literal: 1}` came back echoed. Six of
    // eight probed pipelines answered `ok: 1` with a wrong result. An
    // unrecognised stage is a bug report; an `$avg` that returns `0` is a
    // corrupted report nobody files.
    //
    // Every code and codeName below was read off mongod 8.3.7, not recalled,
    // and this test is where they are pinned.
    //
    // Mutation check: drop any one arm of the validation in `run_group` and
    // the matching row answers `ok: 1` again.
    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();

    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    try dispatch_insert(&tdb, io, "g", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "k", .value = .{ .string = "a" } }, .{ .key = "x", .value = .{ .int32 = 10 } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "k", .value = .{ .string = "a" } }, .{ .key = "x", .value = .{ .int32 = 20 } } } },
    });

    const Case = struct { name: []const u8, group: []const bson.Pair, code: i32 };
    const path_x = bson.Value{ .string = "$x" };
    const sum_one = bson.Value{ .doc = &.{.{ .key = "$sum", .value = .{ .int32 = 1 } }} };
    const cases = [_]Case{
        // `$avg` and `$push` stood here until the accumulators landed. The
        // ones that remain unimplemented answer the same way, which is the
        // point: the refusal is a property of what is missing, not of a list.
        .{
            .name = "$stdDevPop",
            .group = &.{
                .{ .key = "_id", .value = .{ .string = "$k" } },
                .{ .key = "v", .value = .{ .doc = &.{.{ .key = "$stdDevPop", .value = path_x }} } },
            },
            .code = 15952,
        },
        .{
            .name = "$mergeObjects",
            .group = &.{
                .{ .key = "_id", .value = .{ .string = "$k" } },
                .{ .key = "v", .value = .{ .doc = &.{.{ .key = "$mergeObjects", .value = path_x }} } },
            },
            .code = 15952,
        },
        .{
            .name = "an accumulator that is not a document",
            .group = &.{
                .{ .key = "_id", .value = .{ .string = "$k" } },
                .{ .key = "v", .value = path_x },
            },
            .code = 40234,
        },
        .{
            .name = "two operators in one accumulator",
            .group = &.{
                .{ .key = "_id", .value = .{ .string = "$k" } },
                .{ .key = "v", .value = .{ .doc = &.{
                    .{ .key = "$sum", .value = path_x },
                    .{ .key = "$max", .value = path_x },
                } } },
            },
            .code = 40238,
        },
        .{
            .name = "no _id",
            .group = &.{.{ .key = "v", .value = sum_one }},
            .code = 15955,
        },
        // A compound `_id`, `$literal` and a `$multiply` argument stood here
        // until the expression evaluator landed. What is refused is still what
        // is missing, and these are the two that remain missing.
        .{
            .name = "an unknown expression operator",
            .group = &.{
                .{ .key = "_id", .value = .{ .doc = &.{.{ .key = "$bogusExpr", .value = path_x }} } },
                .{ .key = "v", .value = sum_one },
            },
            .code = 168,
        },
        .{
            .name = "an operator given the wrong number of operands",
            .group = &.{
                .{ .key = "_id", .value = .{ .doc = &.{.{ .key = "$subtract", .value = .{ .array = &.{path_x} } }} } },
                .{ .key = "v", .value = sum_one },
            },
            .code = 16020,
        },
    };

    var ctx = tdb.ctx(io);
    for (cases) |c| {
        const stages = [_]bson.Value{.{ .doc = &.{.{ .key = "$group", .value = .{ .doc = c.group } }} }};
        var msg = try parse_fake_msg("aggregate", .{ .string = "g" }, &.{
            .{ .key = "pipeline", .value = .{ .array = &stages } },
            .{ .key = "cursor", .value = .{ .doc = &.{} } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        const ok = bson.get_pair(reply.pairs.items, "ok").?.double;
        testing.expectEqual(@as(f64, 0.0), ok) catch |err| {
            std.debug.print("  {s}: answered ok:1\n", .{c.name});
            return err;
        };
        const code = bson.get_pair(reply.pairs.items, "code").?.int32;
        testing.expectEqual(c.code, code) catch |err| {
            std.debug.print("  {s}: code {d}, wanted {d}\n", .{ c.name, code, c.code });
            return err;
        };
    }

    // And the one shape that *is* implemented still answers, so the refusals
    // above are a fence and not a wall.
    const good = [_]bson.Value{.{ .doc = &.{.{ .key = "$group", .value = .{ .doc = &.{
        .{ .key = "_id", .value = .{ .string = "$k" } },
        .{ .key = "v", .value = .{ .doc = &.{.{ .key = "$sum", .value = path_x }} } },
    } } }} }};
    var msg = try parse_fake_msg("aggregate", .{ .string = "g" }, &.{
        .{ .key = "pipeline", .value = .{ .array = &good } },
        .{ .key = "cursor", .value = .{ .doc = &.{} } },
    });
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    const cur = bson.get_pair(reply.pairs.items, "cursor").?;
    const batch = bson.get_pair(cur.doc, "firstBatch").?.array;
    try testing.expectEqual(@as(usize, 1), batch.len);
    try testing.expectEqual(@as(i32, 30), bson.get_pair(batch[0].doc, "v").?.int32);
}

test "count_only_pipeline accepts only shapes a count can answer" {
    // The fast path skips materializing documents, so mis-accepting a
    // pipeline would silently return a wrong aggregate rather than a slow
    // one. Pin exactly which shapes it claims.
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();

    const group_count = bson.Value{ .doc = &.{.{ .key = "$group", .value = .{ .doc = &.{
        .{ .key = "_id", .value = .null },
        .{ .key = "n", .value = .{ .doc = &.{.{ .key = "$sum", .value = .{ .int32 = 1 } }} } },
    } } }} };
    const match_k = bson.Value{ .doc = &.{.{ .key = "$match", .value = .{ .doc = &.{.{ .key = "k", .value = .{ .int32 = 2 } }} } }} };

    // Accepted: the two shapes countDocuments() produces.
    try testing.expect(try count_only_pipeline(&reply, &.{group_count}) != null);
    const with_match = try count_only_pipeline(&reply, &.{ match_k, group_count });
    try testing.expect(with_match != null);
    try testing.expectEqual(@as(usize, 1), with_match.?.filter.len);
    try testing.expectEqualStrings("k", with_match.?.filter[0].key);

    // Rejected: grouping by a field value needs the documents.
    try testing.expect(try count_only_pipeline(&reply, &.{.{ .doc = &.{.{ .key = "$group", .value = .{ .doc = &.{
        .{ .key = "_id", .value = .{ .string = "$k" } },
        .{ .key = "n", .value = .{ .doc = &.{.{ .key = "$sum", .value = .{ .int32 = 1 } }} } },
    } } }} }}) == null);

    // Rejected: summing a field, not a constant.
    try testing.expect(try count_only_pipeline(&reply, &.{.{ .doc = &.{.{ .key = "$group", .value = .{ .doc = &.{
        .{ .key = "_id", .value = .null },
        .{ .key = "t", .value = .{ .doc = &.{.{ .key = "$sum", .value = .{ .string = "$x" } }} } },
    } } }} }}) == null);

    // Rejected: an accumulator we do not model at all.
    try testing.expect(try count_only_pipeline(&reply, &.{.{ .doc = &.{.{ .key = "$group", .value = .{ .doc = &.{
        .{ .key = "_id", .value = .null },
        .{ .key = "m", .value = .{ .doc = &.{.{ .key = "$max", .value = .{ .string = "$x" } }} } },
    } } }} }}) == null);

    // Rejected: any extra stage, since it could reshape the result.
    try testing.expect(try count_only_pipeline(&reply, &.{ match_k, group_count, .{ .doc = &.{.{ .key = "$limit", .value = .{ .int32 = 1 } }} } }) == null);
    // Rejected: a leading stage that is not $match.
    try testing.expect(try count_only_pipeline(&reply, &.{ .{ .doc = &.{.{ .key = "$sort", .value = .{ .doc = &.{.{ .key = "k", .value = .{ .int32 = 1 } }} } }} }, group_count }) == null);
    // Rejected: empty pipeline.
    try testing.expect(try count_only_pipeline(&reply, &.{}) == null);
}

test "a sorted full scan over a multikey index returns each document once" {
    // scan_sorted streams a whole-index read instead of materializing it, which
    // is what keeps a countDocuments({}) from building a list of every offset in
    // the collection. But one document contributes several entries to a multikey
    // index, so walking that index end to end yields it once per array element.
    // The materializing path deduped; a stream cannot, so Plan.full_scan()
    // refuses multikey indexes and this shape keeps materializing.
    //
    // The shape is `find({}).sort({tags: 1})`: no filter, so the only reason to
    // use an index at all is that it supplies the order.
    //
    // Mutation check, and it is worth stating precisely because the obvious
    // version of it does nothing: two independent guards refuse this, so
    // removing either one alone leaves the test green. `index_provides_sort`
    // returns null for a multikey index, and `Plan.full_scan` refuses one
    // again. Remove *both* and each document comes back three times. So this
    // test pins the pair, not either guard -- which is the useful property,
    // since it is the behaviour that matters rather than which check delivers
    // it.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    try dispatch_insert(&tdb, io, "mk", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "tags", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 }, .{ .int32 = 3 } } } },
        } },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 2 } },
            .{ .key = "tags", .value = .{ .array = &.{ .{ .int32 = 4 }, .{ .int32 = 5 }, .{ .int32 = 6 } } } },
        } },
    });
    try dispatch_create_index(&tdb, io, "mk", .{ .doc = &.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "tags", .value = .{ .int32 = 1 } }} } },
        .{ .key = "name", .value = .{ .string = "tags_1" } },
    } });

    var ctx = tdb.ctx(io);
    var msg = try parse_fake_msg("find", .{ .string = "mk" }, &.{
        .{ .key = "filter", .value = .{ .doc = &.{} } },
        .{ .key = "sort", .value = .{ .doc = &.{.{ .key = "tags", .value = .{ .int32 = 1 } }} } },
    });
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    const cur = bson.get_pair(reply.pairs.items, "cursor") orelse return error.TestUnexpectedResult;
    const batch = switch (bson.get_pair(cur.doc, "firstBatch") orelse return error.TestUnexpectedResult) {
        .array => |arr| arr,
        else => return error.TestUnexpectedResult,
    };
    // Two documents, not six.
    try testing.expectEqual(@as(usize, 2), batch.len);
}

test "a command with no collection name errors and holds no lock" {
    // Regression for a leaked catalog lock. dispatch resolved the namespace
    // *after* taking the catalog lock, with `orelse return` -- and a plain
    // return runs neither the errdefer nor the explicit unlocks, so the lock
    // was held shared forever. `db.aggregate(...)` sends {aggregate: 1}, whose
    // value is not a string, so it reached exactly that path.
    //
    // Two assertions, because the first alone would have passed before the fix
    // for the wrong reason: the reply must be a real error (it used to be an
    // empty document, which a driver reports as the useless "n/a"), and a
    // subsequent write that has to take the catalog exclusive to create a
    // collection must still complete. The second is the lock check.
    //
    // Mutation check: restore the `orelse return` pair after the lock
    // acquisition and this test hangs on the insert rather than failing -- the
    // suite times out. That is a deadlock, so it cannot be asserted more
    // politely from a single fiber; the e2e suite covers the same sequence
    // where a hang surfaces as a client timeout instead.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    {
        var ctx = tdb.ctx(io);
        // {aggregate: 1} -- a database-level aggregate, no collection named.
        var msg = try parse_fake_msg("aggregate", .{ .int32 = 1 }, &.{
            .{ .key = "pipeline", .value = .{ .array = &.{} } },
            .{ .key = "cursor", .value = .{ .doc = &.{} } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        // A proper error, not an empty reply.
        try testing.expectEqual(@as(f64, 0.0), bson.get_pair(reply.pairs.items, "ok").?.double);
        // This asserted BadValue until the namespace rules were measured. A
        // database-level pipeline is InvalidNamespace, and with an empty
        // pipeline mongod's sentence blames the pipeline rather than the type of
        // the value -- which is the sentence this now sends.
        try testing.expectEqual(
            @as(i32, @intFromEnum(ErrorCode.invalid_namespace)),
            bson.get_pair(reply.pairs.items, "code").?.int32,
        );
        try testing.expectEqualStrings(
            "{aggregate: 1} is not valid for an empty pipeline.",
            bson.get_pair(reply.pairs.items, "errmsg").?.string,
        );
    }

    // The lock assertion: this insert creates a collection, which upgrades the
    // catalog lock to exclusive. With the lock leaked it never returns.
    try dispatch_insert(&tdb, io, "after", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
    });
}

test "a transaction reads the world it began in, after another commits" {
    // Slice 4: the isolation case, which is the one failure items 1-4 could not
    // reach without a snapshot. B opens, A inserts and *commits*, and B's read
    // must still answer nothing -- because the document did not exist when B
    // began, and the version index says so with `absent` rather than with a
    // missing entry.
    //
    // Mutation check: read `0` instead of `claim.session.txn_snapshot` in
    // `transaction_view` and B sees the document, which is the wrong answer this
    // slice exists to prevent.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const uuid_a = [_]u8{0xC1} ** 16;
    const uuid_b = [_]u8{0xD2} ** 16;
    const a = [_]bson.Pair{
        .{ .key = "lsid", .value = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid_a } } },
        } } },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    };
    const b = [_]bson.Pair{
        .{ .key = "lsid", .value = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid_b } } },
        } } },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    };

    // The namespace exists before either transaction, so neither has to create
    // it -- this case is about a document, not a collection.
    try dispatch_insert(&tdb, io, "c", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 99 } }} },
    });

    // B opens first, by reading. Its snapshot is taken here.
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "find", .{ .string = "c" }, &(b ++ [_]bson.Pair{
        .{ .key = "startTransaction", .value = .{ .bool = true } },
        .{ .key = "filter", .value = .{ .doc = &.{} } },
    })));

    // A inserts the document and commits it.
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "insert", .{ .string = "c" }, &(a ++ [_]bson.Pair{
        .{ .key = "startTransaction", .value = .{ .bool = true } },
        .{ .key = "documents", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
        } } },
    })));
    try testing.expectEqual(
        @as(?i32, null),
        try run_for_code_db(&ctx, "commitTransaction", .{ .int32 = 1 }, &a, "admin"),
    );

    // Outside any transaction it is there.
    {
        var msg = try parse_fake_msg("find", .{ .string = "c" }, &.{
            .{ .key = "filter", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        const cur = bson.get_pair(reply.pairs.items, "cursor").?.doc;
        try testing.expectEqual(@as(usize, 1), bson.get_pair(cur, "firstBatch").?.array.len);
    }

    // Inside B, which began before it existed, it is not.
    {
        var msg = try parse_fake_msg("find", .{ .string = "c" }, &(b ++ [_]bson.Pair{
            .{ .key = "filter", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} } },
        }));
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        const cur = bson.get_pair(reply.pairs.items, "cursor").?.doc;
        try testing.expectEqual(@as(usize, 0), bson.get_pair(cur, "firstBatch").?.array.len);
    }
}

test "two transactions writing one document conflict at the write" {
    // Measured on a single-node replica set: the *second* transaction's insert
    // is refused with WriteConflict and a TransientTransactionError label, and
    // its next command is NoSuchTransaction because the conflict ended it.
    // mongod raises this from its snapshot; this raises it from the knowledge
    // of who else has an uncommitted write on the document, which needs no
    // snapshot and lives in the session table.
    //
    // Mutation check: have `intent_held_by_other` answer false and the second
    // insert succeeds -- both transactions then buffer the same `_id` and the
    // loser finds out at its commit, which is the behaviour this replaces.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const doc = [_]bson.Value{.{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} }};
    // Static, not built in a helper: an lsid's bytes are pointed at by the
    // message, so a local array would be a dangling pointer the moment the
    // helper returned -- which it was, and the test crashed rather than failed.
    const uuid_a = [_]u8{0xA1} ** 16;
    const uuid_b = [_]u8{0xB2} ** 16;
    const a = [_]bson.Pair{
        .{ .key = "lsid", .value = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid_a } } },
        } } },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    };
    const b = [_]bson.Pair{
        .{ .key = "lsid", .value = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid_b } } },
        } } },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    };
    const open_insert = [_]bson.Pair{
        .{ .key = "startTransaction", .value = .{ .bool = true } },
        .{ .key = "documents", .value = .{ .array = &doc } },
    };

    // A buffers the document; B is refused for it.
    // Through `execute`, not `dispatch`: a write conflict travels as an error
    // and is rendered by the envelope, which is the same path a connection
    // takes. A test that called dispatch directly would see the raw error and
    // learn nothing about what a client is told.
    const Run = struct {
        fn code(c: *Context, name: []const u8, value: bson.Value, extra: []const bson.Pair) !?i32 {
            var msg = try parse_fake_msg(name, value, extra);
            defer msg.deinit();
            var reply = wire.Reply.init(testing.allocator);
            defer reply.deinit();
            _ = execute(c, &msg, &reply);
            if (bson.get_pair(reply.pairs.items, "code")) |v| return v.int32;
            return null;
        }
    };
    try testing.expectEqual(@as(?i32, null), try Run.code(&ctx, "insert", .{ .string = "c" }, &(a ++ open_insert)));
    try testing.expectEqual(
        @as(?i32, @intFromEnum(ErrorCode.write_conflict)),
        try Run.code(&ctx, "insert", .{ .string = "c" }, &(b ++ open_insert)),
    );
    // ...and B is over: its next command says so, which is what makes a driver
    // retry the transaction instead of writing into a corpse.
    try testing.expectEqual(
        @as(?i32, @intFromEnum(ErrorCode.no_such_transaction)),
        try Run.code(&ctx, "insert", .{ .string = "c" }, &(b ++ [_]bson.Pair{
            .{ .key = "documents", .value = .{ .array = &doc } },
        })),
    );
    // A is untouched and commits.
    try testing.expectEqual(
        @as(?i32, null),
        try run_for_code_db(&ctx, "commitTransaction", .{ .int32 = 1 }, &a, "admin"),
    );
    try testing.expectEqual(@as(u64, 1), tdb.engine.get_collection("test", "c").?.doc_count);
}

test "a multi-update inside a transaction survives the buffer growing under it" {
    // `transaction_view` handed out slices *into* the session's transaction
    // buffer, and `transaction_update` with `multi: true` walks that view while
    // buffering a replacement per document -- so the buffer reallocated under
    // its own iteration and the next document was parsed out of freed memory.
    //
    // It surfaced as `InvalidBson` -> "internal error" from a `bulkWrite`, and
    // it was not monotone in the number of documents: six failed, eight passed,
    // twelve failed, because what matters is when the list happens to grow.
    // That is why this uses enough documents to force several growths rather
    // than the two that would read more clearly.
    //
    // Mutation check: alias `e.doc` again instead of copying it and this fails
    // -- in ReleaseSafe on the parse, in ReleaseFast on whatever the allocator
    // left behind.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const uuid = [_]u8{0x5C} ** 16;
    const lsid = bson.Value{ .doc = &.{
        .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
    } };
    const in_txn = [_]bson.Pair{
        .{ .key = "lsid", .value = lsid },
        .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
        .{ .key = "autocommit", .value = .{ .bool = false } },
    };

    var i: i32 = 1;
    while (i <= 24) : (i += 1) {
        const doc = [_]bson.Value{.{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = i } },
            .{ .key = "pad", .value = .{ .string = "0123456789abcdef" } },
        } }};
        const extra = in_txn ++ [_]bson.Pair{
            .{ .key = "documents", .value = .{ .array = &doc } },
        };
        const started = in_txn ++ [_]bson.Pair{
            .{ .key = "startTransaction", .value = .{ .bool = true } },
            .{ .key = "documents", .value = .{ .array = &doc } },
        };
        try testing.expectEqual(
            @as(?i32, null),
            try run_for_code(&ctx, "insert", .{ .string = "c" }, if (i == 1) &started else &extra),
        );
    }

    // The update that walks all of them, buffering a replacement as it goes.
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "update", .{ .string = "c" }, &(in_txn ++ [_]bson.Pair{
        .{ .key = "updates", .value = .{ .array = &.{
            .{ .doc = &.{
                .{ .key = "q", .value = .{ .doc = &.{} } },
                .{ .key = "u", .value = .{ .doc = &.{
                    .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "z", .value = .{ .int32 = 1 } }} } },
                } } },
                .{ .key = "multi", .value = .{ .bool = true } },
            } },
        } } },
    })));
    try testing.expectEqual(@as(?i32, null), try run_for_code_db(&ctx, "commitTransaction", .{ .int32 = 1 }, &in_txn, "admin"));

    // Every document landed, and every one carries the field the update set --
    // which is the half that a use-after-realloc would have eaten silently.
    var n: usize = 0;
    const coll = tdb.engine.get_collection("test", "c").?;
    var it = coll.id_index.iter();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    while (it.next()) |e| {
        const doc = try bson.Document.parse(arena.allocator(), coll.doc_bytes(e.off));
        try testing.expect(bson.get_pair(doc.pairs, "z") != null);
        n += 1;
    }
    try testing.expectEqual(@as(usize, 24), n);
}

test "dbStats reports the counters, and a delete moves the right one" {
    // The shape is checked against mongod in `tests/spec/admin/`; what this
    // asserts is what the numbers *mean*, which no corpus can see: `dataSize`
    // is live document bytes, `storageSize` is slab taken and not given back,
    // and a delete moves the first without moving the second -- their
    // difference being the garbage a rebuild would reclaim.
    //
    // Mutation check: report `live_bytes` as `storage_size` in
    // `collection_stats` and this fails with "expected 60, found 28" -- the
    // slab appears to shrink when a document is deleted, which is the whole
    // claim. The other direction cannot be checked from here: a mutation that
    // stops a delete from freeing live bytes trips the engine's own accounting
    // assertion first, which is the better place for it to be caught.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    // Three documents whose sizes are known to differ, so avgObjSize is not an
    // integer -- the one figure `dbStats` reports as a double where `collStats`
    // truncates it.
    try dispatch_insert(&tdb, io, "c", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "a", .value = .{ .string = "0123456789" } },
        } },
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} },
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 3 } }} },
    });

    // Only the numbers are carried out of the reply, by value: everything else
    // in it points into an arena the reply frees.
    const Snap = struct {
        collections: i64,
        objects: i64,
        indexes: i64,
        scale: i64,
        data: bson.Value,
        storage: bson.Value,
        free: ?bson.Value,
        avg: bson.Value,

        fn get(t: *TestDb, i: std.Io, extra: []const bson.Pair) !@This() {
            var ctx = t.ctx(i);
            var msg = try parse_fake_msg("dbStats", .{ .int32 = 1 }, extra);
            defer msg.deinit();
            var reply = wire.Reply.init(testing.allocator);
            defer reply.deinit();
            try dispatch(&ctx, &msg, &reply);
            const p = reply.pairs.items;
            try testing.expectEqual(@as(f64, 1.0), bson.get_pair(p, "ok").?.double);
            return .{
                .collections = bson.get_pair(p, "collections").?.int64,
                .objects = bson.get_pair(p, "objects").?.int64,
                .indexes = bson.get_pair(p, "indexes").?.int64,
                .scale = bson.get_pair(p, "scaleFactor").?.int64,
                .data = bson.get_pair(p, "dataSize").?,
                .storage = bson.get_pair(p, "storageSize").?,
                .free = bson.get_pair(p, "freeStorageSize"),
                .avg = bson.get_pair(p, "avgObjSize").?,
            };
        }
    };

    const before = try Snap.get(&tdb, io, &.{});
    try testing.expectEqual(@as(i64, 1), before.collections);
    try testing.expectEqual(@as(i64, 3), before.objects);
    // One index -- `_id_` -- and it counts.
    try testing.expectEqual(@as(i64, 1), before.indexes);
    const data_before = before.data.int32;
    const storage_before = before.storage.int32;
    try testing.expect(data_before > 0);
    try testing.expect(storage_before >= data_before);
    // The rule rather than a hardcoded outcome, so this does not depend on
    // exact BSON sizes: `dbStats` does not truncate, so the quotient is an
    // integer only when it divides exactly. `collStats` truncates the same
    // quotient, which is the difference between the two commands.
    if (@rem(data_before, before.objects) == 0) {
        try testing.expect(before.avg == .int32);
    } else {
        try testing.expect(before.avg == .double);
    }

    // Delete the largest document. Live bytes fall; the slab does not shrink.
    {
        var ctx = tdb.ctx(io);
        var msg = try parse_fake_msg("delete", .{ .string = "c" }, &.{
            .{ .key = "deletes", .value = .{ .array = &.{
                .{ .doc = &.{
                    .{ .key = "q", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} } },
                    .{ .key = "limit", .value = .{ .int32 = 1 } },
                } },
            } } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(@as(i32, 1), bson.get_pair(reply.pairs.items, "n").?.int32);
    }

    const after = try Snap.get(&tdb, io, &.{
        .{ .key = "freeStorage", .value = .{ .int32 = 1 } },
    });
    try testing.expectEqual(@as(i64, 2), after.objects);
    const data_after = after.data.int32;
    try testing.expect(data_after < data_before);
    try testing.expectEqual(storage_before, after.storage.int32);
    // The difference is exactly what `freeStorage` reports, which is the
    // identity the reclamation accounting maintains.
    try testing.expectEqual(storage_before - data_after, after.free.?.int32);

    // The scale factor divides sizes and leaves counters alone, and an
    // inexact quotient comes back as a double -- measured on mongod.
    const scaled = try Snap.get(&tdb, io, &.{
        .{ .key = "scale", .value = .{ .int32 = 1024 } },
    });
    try testing.expectEqual(@as(i64, 1024), scaled.scale);
    try testing.expectEqual(@as(i64, 2), scaled.objects);
    try testing.expect(scaled.data == .double);

    // A database that was never created is zeros rather than an error.
    var ctx = tdb.ctx(io);
    var msg = try parse_fake_msg_db("dbStats", .{ .int32 = 1 }, &.{}, "no_such_db");
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    try testing.expectEqual(@as(i64, 0), bson.get_pair(reply.pairs.items, "collections").?.int64);
    try testing.expectEqual(@as(i32, 0), bson.get_pair(reply.pairs.items, "avgObjSize").?.int32);

    // The scale argument is judged, not accepted and ignored.
    try testing.expectEqual(
        @as(?i32, @intFromEnum(ErrorCode.bad_value)),
        try run_for_code(&ctx, "dbStats", .{ .int32 = 1 }, &.{
            .{ .key = "scale", .value = .{ .int32 = 0 } },
        }),
    );
    try testing.expectEqual(
        @as(?i32, @intFromEnum(ErrorCode.type_mismatch)),
        try run_for_code(&ctx, "dbStats", .{ .int32 = 1 }, &.{
            .{ .key = "scale", .value = .{ .string = "x" } },
        }),
    );
}

test "collStats truncates what dbStats does not, and names every index" {
    // The asymmetry is measured, not chosen: over the same collection,
    // `dbStats` reports `avgObjSize` as an unrounded double and `collStats`
    // truncates it, and the same holds for a scaled size. Asserting it here
    // means a later tidy-up that unifies the two number paths -- the obvious
    // refactor -- fails instead of quietly making one of them wrong.
    //
    // Mutation check: use `scaled_value` in `cmd_coll_stats` (i.e. undo the
    // truncation) and the scaled-size assertion fails on the type; leave `_id_`
    // out of `indexSizes` and the nindexes assertion fails.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    // Documents of unequal size, so the average has a remainder to keep or
    // throw away.
    try dispatch_insert(&tdb, io, "c", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "a", .value = .{ .string = "0123456789" } },
        } },
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 3 } },
            .{ .key = "a", .value = .{ .string = "0" } },
        } },
    });
    {
        var ctx = tdb.ctx(io);
        try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "createIndexes", .{ .string = "c" }, &.{
            .{ .key = "indexes", .value = .{ .array = &.{
                .{ .doc = &.{
                    .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
                    .{ .key = "name", .value = .{ .string = "a_1" } },
                } },
            } } },
        }));
    }

    var ctx = tdb.ctx(io);
    var msg = try parse_fake_msg("collStats", .{ .string = "c" }, &.{});
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);
    const p = reply.pairs.items;
    try testing.expectEqual(@as(f64, 1.0), bson.get_pair(p, "ok").?.double);
    try testing.expectEqualStrings("test.c", bson.get_pair(p, "ns").?.string);
    try testing.expectEqual(@as(i32, 3), bson.get_pair(p, "count").?.int32);
    const size = bson.get_pair(p, "size").?.int32;

    // Truncated: an integer even though the division has a remainder.
    const avg = bson.get_pair(p, "avgObjSize").?;
    try testing.expect(avg == .int32);
    try testing.expectEqual(@divTrunc(size, 3), avg.int32);

    // Two indexes, `_id_` and `a_1`, and `indexSizes` names both -- so a client
    // reading it can account for all of `totalIndexSize`.
    const nindexes = bson.get_pair(p, "nindexes").?.int32;
    try testing.expectEqual(@as(i32, 2), nindexes);
    const sizes = bson.get_pair(p, "indexSizes").?.doc;
    try testing.expectEqual(@as(usize, @intCast(nindexes)), sizes.len);
    try testing.expect(bson.get_pair(sizes, "_id_") != null);
    try testing.expect(bson.get_pair(sizes, "a_1") != null);
    var summed: i64 = 0;
    for (sizes) |entry| summed += entry.value.int32;
    try testing.expectEqual(summed, bson.get_pair(p, "totalIndexSize").?.int32);
    // `totalSize` is the documents plus the indexes.
    try testing.expectEqual(
        bson.get_pair(p, "storageSize").?.int32 + bson.get_pair(p, "totalIndexSize").?.int32,
        bson.get_pair(p, "totalSize").?.int32,
    );
    // Not a WiredTiger deployment, and the reply does not pretend otherwise.
    try testing.expect(bson.get_pair(p, "wiredTiger") == null);
    try testing.expect(bson.get_pair(p, "capped").?.bool == false);

    // The same quotient from `dbStats`, which does not truncate. One of the two
    // must be a double whenever the division has a remainder.
    {
        var db_msg = try parse_fake_msg("dbStats", .{ .int32 = 1 }, &.{});
        defer db_msg.deinit();
        var db_reply = wire.Reply.init(testing.allocator);
        defer db_reply.deinit();
        try dispatch(&ctx, &db_msg, &db_reply);
        const dbp = db_reply.pairs.items;
        const objects = bson.get_pair(dbp, "objects").?.int64;
        const data = bson.get_pair(dbp, "dataSize").?.int32;
        if (@rem(data, objects) != 0) {
            try testing.expect(bson.get_pair(dbp, "avgObjSize").? == .double);
        }
    }

    // A scaled size is truncated to an integer here, where `dbStats` answers a
    // double for the same bytes.
    {
        var s_msg = try parse_fake_msg("collStats", .{ .string = "c" }, &.{
            .{ .key = "scale", .value = .{ .int32 = 1024 } },
        });
        defer s_msg.deinit();
        var s_reply = wire.Reply.init(testing.allocator);
        defer s_reply.deinit();
        try dispatch(&ctx, &s_msg, &s_reply);
        const sp = s_reply.pairs.items;
        try testing.expectEqual(@as(i32, 1024), bson.get_pair(sp, "scaleFactor").?.int32);
        const scaled = bson.get_pair(sp, "size").?;
        try testing.expect(scaled == .int32);
        try testing.expectEqual(@divTrunc(size, 1024), scaled.int32);
    }

    // A collection that was never created answers ok with zeros, and is told
    // apart from an empty one by the *absence* of `capped`.
    {
        var m_msg = try parse_fake_msg("collStats", .{ .string = "nosuch" }, &.{});
        defer m_msg.deinit();
        var m_reply = wire.Reply.init(testing.allocator);
        defer m_reply.deinit();
        try dispatch(&ctx, &m_msg, &m_reply);
        const mp = m_reply.pairs.items;
        try testing.expectEqual(@as(f64, 1.0), bson.get_pair(mp, "ok").?.double);
        try testing.expectEqual(@as(i32, 0), bson.get_pair(mp, "count").?.int32);
        try testing.expectEqual(@as(i32, 0), bson.get_pair(mp, "nindexes").?.int32);
        try testing.expect(bson.get_pair(mp, "capped") == null);
        try testing.expect(bson.get_pair(mp, "avgObjSize") == null);
        try testing.expect(bson.get_pair(mp, "freeStorageSize") == null);
    }

    // And the scale argument is judged with collStats' own sentence, which is
    // not the one dbStats sends.
    var scale_reply = wire.Reply.init(testing.allocator);
    defer scale_reply.deinit();
    var scale_msg = try parse_fake_msg("collStats", .{ .string = "c" }, &.{
        .{ .key = "scale", .value = .{ .double = 0.5 } },
    });
    defer scale_msg.deinit();
    try dispatch(&ctx, &scale_msg, &scale_reply);
    try testing.expectEqualStrings(
        "BSON field 'scale' value must be >= 1, actual value '0'",
        bson.get_pair(scale_reply.pairs.items, "errmsg").?.string,
    );
}

test "$lookup joins by element, and $facet runs its pipelines over one window" {
    // The two stages together, because they are the two that read a *window*
    // rather than a stream, and the interesting parts are the ones a corpus
    // cannot see: which locks were held, and that an array `localField` joins
    // by element rather than whole.
    //
    // Mutation check: drop `expand_arrays` and the array-join assertion falls
    // from 3 to 0 -- a join that silently returns fewer documents, which is the
    // shape this repository refuses; make `$facet` reuse the outer stream and the
    // second facet sees what the first one left.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "orders", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "sku", .value = .{ .string = "a" } } } },
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 3 } },
            .{ .key = "sku", .value = .{ .array = &.{ .{ .string = "a" }, .{ .string = "b" } } } },
        } },
    });
    try dispatch_insert(&tdb, io, "items", &.{
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 10 } }, .{ .key = "code", .value = .{ .string = "a" } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 11 } }, .{ .key = "code", .value = .{ .string = "b" } } } },
        .{ .doc = &.{ .{ .key = "_id", .value = .{ .int32 = 12 } }, .{ .key = "code", .value = .null } } },
    });

    const Agg = struct {
        fn batch(c: *Context, coll_name: []const u8, pipeline: []const bson.Value) !wire.Reply {
            var msg = try parse_fake_msg("aggregate", .{ .string = coll_name }, &.{
                .{ .key = "pipeline", .value = .{ .array = pipeline } },
                .{ .key = "cursor", .value = .{ .doc = &.{} } },
            });
            defer msg.deinit();
            var reply = wire.Reply.init(testing.allocator);
            errdefer reply.deinit();
            try dispatch(c, &msg, &reply);
            return reply;
        }
        fn docs(reply: *const wire.Reply) []const bson.Value {
            const cur = bson.get_pair(reply.pairs.items, "cursor").?.doc;
            return bson.get_pair(cur, "firstBatch").?.array;
        }
    };

    // The join, including the two rules only a comparison produces: an array
    // `localField` joins by element, and a *missing* one joins to a foreign null.
    {
        const lookup = [_]bson.Value{.{ .doc = &.{.{ .key = "$lookup", .value = .{ .doc = &.{
            .{ .key = "from", .value = .{ .string = "items" } },
            .{ .key = "localField", .value = .{ .string = "sku" } },
            .{ .key = "foreignField", .value = .{ .string = "code" } },
            .{ .key = "as", .value = .{ .string = "j" } },
        } } }} }};
        var reply = try Agg.batch(&ctx, "orders", &lookup);
        defer reply.deinit();
        const out = Agg.docs(&reply);
        try testing.expectEqual(@as(usize, 3), out.len);
        for (out) |d| {
            const id = bson.get_pair(d.doc, "_id").?.int32;
            const joined = bson.get_pair(d.doc, "j").?.array;
            switch (id) {
                // "a" matches one item.
                1 => try testing.expectEqual(@as(usize, 1), joined.len),
                // No `sku` at all: null, which matches the foreign null.
                2 => try testing.expectEqual(@as(usize, 1), joined.len),
                // ["a", "b"] matches both, by element.
                3 => try testing.expectEqual(@as(usize, 2), joined.len),
                else => unreachable,
            }
        }
    }

    // A collection that is not there joins to nothing rather than failing.
    {
        const lookup = [_]bson.Value{.{ .doc = &.{.{ .key = "$lookup", .value = .{ .doc = &.{
            .{ .key = "from", .value = .{ .string = "nosuch" } },
            .{ .key = "localField", .value = .{ .string = "sku" } },
            .{ .key = "foreignField", .value = .{ .string = "code" } },
            .{ .key = "as", .value = .{ .string = "j" } },
        } } }} }};
        var reply = try Agg.batch(&ctx, "orders", &lookup);
        defer reply.deinit();
        for (Agg.docs(&reply)) |d| {
            try testing.expectEqual(@as(usize, 0), bson.get_pair(d.doc, "j").?.array.len);
        }
    }

    // Two facets over one window: each sees all three documents, and the second
    // is not affected by what the first did.
    {
        const facet = [_]bson.Value{.{ .doc = &.{.{ .key = "$facet", .value = .{ .doc = &.{
            .{ .key = "n", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "$count", .value = .{ .string = "c" } }} },
            } } },
            .{ .key = "first", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "$limit", .value = .{ .int32 = 1 } }} },
            } } },
        } } }} }};
        var reply = try Agg.batch(&ctx, "orders", &facet);
        defer reply.deinit();
        const out = Agg.docs(&reply);
        try testing.expectEqual(@as(usize, 1), out.len);
        const counted = bson.get_pair(out[0].doc, "n").?.array;
        try testing.expectEqual(@as(i32, 3), bson.get_pair(counted[0].doc, "c").?.int32);
        try testing.expectEqual(@as(usize, 1), bson.get_pair(out[0].doc, "first").?.array.len);
    }

    // And the two refusals that are about *being inside* a facet rather than
    // about being unknown.
    {
        const nested = [_]bson.Value{.{ .doc = &.{.{ .key = "$facet", .value = .{ .doc = &.{
            .{ .key = "a", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "$out", .value = .{ .string = "x" } }} },
            } } },
        } } }} }};
        var reply = try Agg.batch(&ctx, "orders", &nested);
        defer reply.deinit();
        try testing.expectEqual(
            @as(i32, @intFromEnum(ErrorCode.location_not_allowed_in_facet)),
            bson.get_pair(reply.pairs.items, "code").?.int32,
        );
    }
}

test "the $collStats stage answers what the command does, and differs where mongod differs" {
    // `mongosh`'s `db.c.stats()` sends the *stage*, not the command, so the two
    // have to agree about the same collection -- which is why they share
    // `coll_stats_pairs`. This asserts the agreement, and the two places mongod
    // deliberately disagrees with itself: a missing namespace is ok from the
    // command and NamespaceNotFound from the stage, unless the stage asked for
    // no section at all.
    //
    // Mutation check: give the stage its own emitter that reports `count` from
    // anything but `doc_count` and the agreement assertion fails; drop the
    // not-first arm and that case answers "Unrecognized pipeline stage name".
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    try dispatch_insert(&tdb, io, "c", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} },
    });

    var ctx = tdb.ctx(io);
    const Stage = struct {
        fn run(c: *Context, coll_name: []const u8, spec: bson.Value, extra: []const bson.Value) !wire.Reply {
            var pipeline: std.ArrayListUnmanaged(bson.Value) = .empty;
            defer pipeline.deinit(testing.allocator);
            const stage = try testing.allocator.alloc(bson.Pair, 1);
            defer testing.allocator.free(stage);
            stage[0] = .{ .key = "$collStats", .value = spec };
            try pipeline.append(testing.allocator, .{ .doc = stage });
            try pipeline.appendSlice(testing.allocator, extra);
            var msg = try parse_fake_msg("aggregate", .{ .string = coll_name }, &.{
                .{ .key = "pipeline", .value = .{ .array = pipeline.items } },
                .{ .key = "cursor", .value = .{ .doc = &.{} } },
            });
            defer msg.deinit();
            var reply = wire.Reply.init(testing.allocator);
            errdefer reply.deinit();
            try dispatch(c, &msg, &reply);
            return reply;
        }
        fn first(reply: *const wire.Reply) []const bson.Pair {
            const cur = bson.get_pair(reply.pairs.items, "cursor").?.doc;
            const batch = bson.get_pair(cur, "firstBatch").?.array;
            return batch[0].doc;
        }
    };

    // storageStats is the command's reply, field for field.
    {
        var stage_reply = try Stage.run(&ctx, "c", .{ .doc = &.{
            .{ .key = "storageStats", .value = .{ .doc = &.{} } },
        } }, &.{});
        defer stage_reply.deinit();
        const doc = Stage.first(&stage_reply);
        try testing.expectEqualStrings("test.c", bson.get_pair(doc, "ns").?.string);
        try testing.expect(bson.get_pair(doc, "host") != null);
        try testing.expect(bson.get_pair(doc, "localTime") != null);
        const storage = bson.get_pair(doc, "storageStats").?.doc;

        var cmd_reply = wire.Reply.init(testing.allocator);
        defer cmd_reply.deinit();
        var cmd_msg = try parse_fake_msg("collStats", .{ .string = "c" }, &.{});
        defer cmd_msg.deinit();
        try dispatch(&ctx, &cmd_msg, &cmd_reply);
        const cmd = cmd_reply.pairs.items;
        for ([_][]const u8{ "size", "count", "nindexes", "totalIndexSize", "totalSize", "storageSize" }) |field| {
            try testing.expectEqual(
                bson.get_pair(cmd, field).?.int32,
                bson.get_pair(storage, field).?.int32,
            );
        }
        // ...but the stage's document is not the command's reply: no `ok`, and
        // the namespace lives at the top rather than inside the section.
        try testing.expect(bson.get_pair(storage, "ns") == null);
        try testing.expect(bson.get_pair(storage, "ok") == null);

        // The `count` *section* is a second answer to the same question, and it
        // has to agree with both. It is asserted separately because it is
        // produced separately: a mutation that added one to it passed this test
        // until this assertion existed.
        var counted = try Stage.run(&ctx, "c", .{ .doc = &.{
            .{ .key = "count", .value = .{ .doc = &.{} } },
        } }, &.{});
        defer counted.deinit();
        try testing.expectEqual(
            bson.get_pair(cmd, "count").?.int32,
            bson.get_pair(Stage.first(&counted), "count").?.int32,
        );
        try testing.expectEqual(
            bson.get_pair(storage, "count").?.int32,
            bson.get_pair(Stage.first(&counted), "count").?.int32,
        );
    }

    // A stage after it runs on the document it produced, through the ordinary
    // walk -- so a `$match` that excludes it answers an empty batch rather than
    // scanning the collection it was reporting on.
    {
        const match = [_]bson.Value{.{ .doc = &.{
            .{ .key = "$match", .value = .{ .doc = &.{
                .{ .key = "count", .value = .{ .doc = &.{
                    .{ .key = "$gt", .value = .{ .int32 = 99 } },
                } } },
            } } },
        } }};
        var reply = try Stage.run(&ctx, "c", .{ .doc = &.{
            .{ .key = "count", .value = .{ .doc = &.{} } },
        } }, &match);
        defer reply.deinit();
        const cur = bson.get_pair(reply.pairs.items, "cursor").?.doc;
        try testing.expectEqual(@as(usize, 0), bson.get_pair(cur, "firstBatch").?.array.len);
    }

    // Not first: its own sentence, not the unrecognized-stage one.
    {
        var msg = try parse_fake_msg("aggregate", .{ .string = "c" }, &.{
            .{ .key = "pipeline", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "$match", .value = .{ .doc = &.{} } }} },
                .{ .doc = &.{.{ .key = "$collStats", .value = .{ .doc = &.{} } }} },
            } } },
            .{ .key = "cursor", .value = .{ .doc = &.{} } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(
            @as(i32, @intFromEnum(ErrorCode.location_stage_must_be_first)),
            bson.get_pair(reply.pairs.items, "code").?.int32,
        );
    }

    // A namespace that does not exist: ok when nothing was asked for,
    // NamespaceNotFound when something was -- where the *command* answers ok to
    // both.
    {
        var bare = try Stage.run(&ctx, "nosuch", .{ .doc = &.{} }, &.{});
        defer bare.deinit();
        try testing.expectEqualStrings("test.nosuch", bson.get_pair(Stage.first(&bare), "ns").?.string);

        var counted = try Stage.run(&ctx, "nosuch", .{ .doc = &.{
            .{ .key = "count", .value = .{ .doc = &.{} } },
        } }, &.{});
        defer counted.deinit();
        try testing.expectEqual(
            @as(i32, @intFromEnum(ErrorCode.namespace_not_found)),
            bson.get_pair(counted.pairs.items, "code").?.int32,
        );

        var cmd_reply = wire.Reply.init(testing.allocator);
        defer cmd_reply.deinit();
        var cmd_msg = try parse_fake_msg("collStats", .{ .string = "nosuch" }, &.{});
        defer cmd_msg.deinit();
        try dispatch(&ctx, &cmd_msg, &cmd_reply);
        try testing.expectEqual(@as(f64, 1.0), bson.get_pair(cmd_reply.pairs.items, "ok").?.double);
    }

    // An unknown section is refused rather than ignored, and a section this
    // server does not keep is refused rather than answered with zeros.
    {
        var unknown = try Stage.run(&ctx, "c", .{ .doc = &.{
            .{ .key = "nosuch", .value = .{ .doc = &.{} } },
        } }, &.{});
        defer unknown.deinit();
        try testing.expectEqual(
            @as(i32, @intFromEnum(ErrorCode.idl_unknown_field)),
            bson.get_pair(unknown.pairs.items, "code").?.int32,
        );

        var latency = try Stage.run(&ctx, "c", .{ .doc = &.{
            .{ .key = "latencyStats", .value = .{ .doc = &.{} } },
        } }, &.{});
        defer latency.deinit();
        try testing.expectEqual(
            @as(i32, @intFromEnum(ErrorCode.bad_value)),
            bson.get_pair(latency.pairs.items, "code").?.int32,
        );
    }
}

test "listDatabases honours the options it used to accept and ignore" {
    // `{filter: {name: "x"}}` answered with *every* database. That is not a
    // lenient parse -- it is a wrong answer to the question asked, and one the
    // client cannot detect, because a list is a plausible answer to any filter.
    //
    // Mutation check: skip the `continue` that drops a non-matching entry and
    // the filter assertions fail; keep `totalSize` under `nameOnly` and that
    // assertion does.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    try dispatch_insert(&tdb, io, "c", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
    });

    var ctx = tdb.ctx(io);
    const List = struct {
        fn run(c: *Context, extra: []const bson.Pair) !wire.Reply {
            var msg = try parse_fake_msg_db("listDatabases", .{ .int32 = 1 }, extra, "admin");
            defer msg.deinit();
            var reply = wire.Reply.init(testing.allocator);
            errdefer reply.deinit();
            try dispatch(c, &msg, &reply);
            return reply;
        }
    };

    // The documents went to the `test` database, which is the one entry here.
    {
        var reply = try List.run(&ctx, &.{});
        defer reply.deinit();
        const dbs = bson.get_pair(reply.pairs.items, "databases").?.array;
        try testing.expectEqual(@as(usize, 1), dbs.len);
        const entry = dbs[0].doc;
        try testing.expectEqualStrings("test", bson.get_pair(entry, "name").?.string);
        // Real numbers, where these were a hardcoded `0.0` and `true`.
        try testing.expect(bson.get_pair(entry, "sizeOnDisk").?.int64 > 0);
        try testing.expectEqual(false, bson.get_pair(entry, "empty").?.bool);
        try testing.expectEqual(
            bson.get_pair(entry, "sizeOnDisk").?.int64,
            bson.get_pair(reply.pairs.items, "totalSize").?.int64,
        );
    }

    // A filter that matches nothing answers nothing.
    {
        var reply = try List.run(&ctx, &.{
            .{ .key = "filter", .value = .{ .doc = &.{
                .{ .key = "name", .value = .{ .string = "no_such_database" } },
            } } },
        });
        defer reply.deinit();
        try testing.expectEqual(@as(usize, 0), bson.get_pair(reply.pairs.items, "databases").?.array.len);
    }
    // ...and one that matches, matches.
    {
        var reply = try List.run(&ctx, &.{
            .{ .key = "filter", .value = .{ .doc = &.{
                .{ .key = "name", .value = .{ .string = "test" } },
            } } },
        });
        defer reply.deinit();
        try testing.expectEqual(@as(usize, 1), bson.get_pair(reply.pairs.items, "databases").?.array.len);
    }

    // `nameOnly` trims the entries *and* drops the two totals.
    {
        var reply = try List.run(&ctx, &.{
            .{ .key = "nameOnly", .value = .{ .bool = true } },
        });
        defer reply.deinit();
        const dbs = bson.get_pair(reply.pairs.items, "databases").?.array;
        try testing.expectEqual(@as(usize, 1), dbs[0].doc.len);
        try testing.expect(bson.get_pair(dbs[0].doc, "name") != null);
        try testing.expect(bson.get_pair(reply.pairs.items, "totalSize") == null);
        try testing.expect(bson.get_pair(reply.pairs.items, "totalSizeMb") == null);
    }

    // The rule nothing but a comparison produces: under `nameOnly` the filter
    // is matched against an entry that has only a name, so a filter on `empty`
    // matches nothing at all.
    {
        var reply = try List.run(&ctx, &.{
            .{ .key = "nameOnly", .value = .{ .bool = true } },
            .{ .key = "filter", .value = .{ .doc = &.{
                .{ .key = "empty", .value = .{ .bool = false } },
            } } },
        });
        defer reply.deinit();
        try testing.expectEqual(@as(usize, 0), bson.get_pair(reply.pairs.items, "databases").?.array.len);
    }

    // A filter is judged the way a `find` filter is.
    {
        var reply = try List.run(&ctx, &.{
            .{ .key = "filter", .value = .{ .doc = &.{
                .{ .key = "name", .value = .{ .doc = &.{
                    .{ .key = "$nosuch", .value = .{ .int32 = 1 } },
                } } },
            } } },
        });
        defer reply.deinit();
        try testing.expectEqualStrings(
            "unknown operator: $nosuch",
            bson.get_pair(reply.pairs.items, "errmsg").?.string,
        );
    }

    // And it runs only on `admin`.
    try testing.expectEqual(
        @as(?i32, @intFromEnum(ErrorCode.unauthorized)),
        try run_for_code(&ctx, "listDatabases", .{ .int32 = 1 }, &.{}),
    );
}

test "a collection name that is not a name is refused, and creates nothing" {
    // The empty collection name was *served*: `{insert: "", documents: [...]}`
    // answered ok and created a collection whose name was the empty string,
    // which `listCollections` then reported and no driver call could address
    // again. mongod answers InvalidNamespace to all of it.
    //
    // Mutation check: take the `s.len == 0` arm out of `own_collection_name` and
    // the last assertion here fails on the collection existing -- which is the
    // half that matters, since a wrong error code leaves nothing behind.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    const Case = struct {
        name: []const u8,
        value: bson.Value,
        extra: []const bson.Pair,
        code: ErrorCode,
        text: []const u8,
    };
    const one_doc = [_]bson.Value{.{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} }};
    const cases = [_]Case{
        // The command's own value: the type it got, or the database it managed
        // to parse.
        .{
            .name = "count",
            .value = .{ .int32 = 1 },
            .extra = &.{},
            .code = .invalid_namespace,
            .text = "Collection name has invalid type int",
        },
        .{
            .name = "count",
            .value = .{ .doc = &.{} },
            .extra = &.{},
            .code = .invalid_namespace,
            .text = "Collection name has invalid type object",
        },
        .{
            .name = "count",
            .value = .{ .string = "" },
            .extra = &.{},
            .code = .invalid_namespace,
            .text = "Invalid namespace specified: test",
        },
        .{
            .name = "insert",
            .value = .{ .string = "" },
            .extra = &.{.{ .key = "documents", .value = .{ .array = &one_doc } }},
            .code = .invalid_namespace,
            .text = "Invalid namespace specified: test",
        },
        // `drop` and `killCursors` take no collection lock, so they judge their
        // own value -- same rule, reached by a different route.
        .{
            .name = "drop",
            .value = .{ .int32 = 1 },
            .extra = &.{},
            .code = .invalid_namespace,
            .text = "Collection name has invalid type int",
        },
        .{
            .name = "killCursors",
            .value = .{ .string = "" },
            .extra = &.{.{ .key = "cursors", .value = .{ .array = &.{} } }},
            .code = .invalid_namespace,
            .text = "Invalid namespace specified: test",
        },
        // A *named* field goes through the IDL first, so the same three
        // mistakes get three different answers.
        .{
            .name = "getMore",
            .value = .{ .int64 = 1 },
            .extra = &.{},
            .code = .idl_failed_to_parse,
            .text = "BSON field 'getMore.collection' is missing but a required field",
        },
        .{
            .name = "getMore",
            .value = .{ .int64 = 1 },
            .extra = &.{.{ .key = "collection", .value = .{ .int32 = 1 } }},
            .code = .type_mismatch,
            .text = "BSON field 'getMore.collection' is the wrong type 'int', expected type 'string'",
        },
        .{
            .name = "getMore",
            .value = .{ .int64 = 1 },
            .extra = &.{.{ .key = "collection", .value = .{ .string = "" } }},
            .code = .invalid_namespace,
            .text = "Collection names cannot be empty",
        },
    };

    for (cases) |c| {
        var ctx = tdb.ctx(io);
        var msg = try parse_fake_msg(c.name, c.value, c.extra);
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        try testing.expectEqual(@as(f64, 0.0), bson.get_pair(reply.pairs.items, "ok").?.double);
        try testing.expectEqual(
            @as(i32, @intFromEnum(c.code)),
            bson.get_pair(reply.pairs.items, "code").?.int32,
        );
        try testing.expectEqualStrings(c.text, bson.get_pair(reply.pairs.items, "errmsg").?.string);
    }

    // The half that outlived the reply: the refused insert must not have left a
    // namespace behind.
    try testing.expect(tdb.engine.get_collection("test", "") == null);
}

test "compare-equal _id encodings collide under the unique _id_ index" {
    // _id uniqueness moved from a docs-map probe keyed on serialize_value to
    // the _id_ B+tree, keyed on the canonical bson.encode_key (PLAN A3/A4).
    // That changes observable behavior, in MongoDB's direction: int32 1,
    // int64 1 and double 1.0 are one _id, not three.
    //
    // Mutation check: setting `unique = false` back on id_index makes these
    // collisions vanish (this test and "insert counts only successful inserts"
    // both go red).
    //
    // The other half of the change is covered elsewhere, which is worth
    // knowing so nobody re-checks it here: passing `id_key` instead of null as
    // check_unique's exclude on the insert path is caught by "insert counts
    // only successful inserts", not by this test. Two documents with the
    // *same* encoding share an id_key, so exclude-self hides the collision;
    // int32 1 and int64 1 have different id_keys, so this test survives that
    // mutation. The two tests are complementary, not redundant.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    try dispatch_insert(&tdb, io, "ids", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
    });

    // Each of these is the same _id as int32 1.
    for ([_]bson.Value{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int64 = 1 } }} },
        .{ .doc = &.{.{ .key = "_id", .value = .{ .double = 1.0 } }} },
    }) |dup| {
        var ctx = tdb.ctx(io);
        const one = [_]bson.Value{dup};
        var msg = try parse_fake_msg("insert", .{ .string = "ids" }, &.{
            .{ .key = "documents", .value = .{ .array = &one } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
        const we = bson.get_pair(reply.pairs.items, "writeErrors") orelse return error.TestUnexpectedResult;
        const first = we.array[0];
        try testing.expectEqual(@as(i32, 11000), bson.get_pair(first.doc, "code").?.int32);
        // The index named in the message is the one MongoDB names.
        const errmsg = bson.get_pair(first.doc, "errmsg").?.string;
        try testing.expect(std.mem.indexOf(u8, errmsg, "_id_") != null);
    }

    // A different rank is a different _id: "1" is not 1.
    try dispatch_insert(&tdb, io, "ids", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .string = "1" } }} },
    });

    // And the collision is not merely rejection: a lookup by any of the
    // equivalent encodings finds the one stored document.
    for ([_]bson.Value{ .{ .int32 = 1 }, .{ .int64 = 1 }, .{ .double = 1.0 } }) |probe| {
        var ids: std.ArrayListUnmanaged([]u8) = .empty;
        defer {
            for (ids.items) |id| testing.allocator.free(id);
            ids.deinit(testing.allocator);
        }
        try dispatch_find_ids(&tdb, io, "ids", &.{.{ .key = "_id", .value = probe }}, &ids);
        try testing.expectEqual(@as(usize, 1), ids.items.len);
    }
}

test "indexed queries are equivalent to scans over a mixed corpus" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();

    // Corpus deliberately mixes numeric _id encodings, arrays, nested docs,
    // missing fields, explicit nulls, and duplicate values.
    //
    // It used to carry int32 1 and int64 1 as two documents, to exercise the
    // old docs-map fast path (they compare equal but serialize differently).
    // _id_ is a unique index now, keyed on the canonical bson.encode_key, so
    // those two *are* the same _id and the second is rejected -- which is
    // MongoDB's behavior. The int64 encoding still appears below, on a
    // distinct value; the collision itself is asserted in "compare-equal _id
    // encodings collide under the unique _id_ index".
    const corpus = [_]bson.Value{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "a", .value = .{ .int32 = 10 } },
            .{ .key = "b", .value = .{ .string = "x" } },
            .{ .key = "tags", .value = .{ .array = &.{ .{ .string = "a" }, .{ .string = "b" } } } },
        } },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int64 = 2 } },
            .{ .key = "a", .value = .{ .int32 = 20 } },
            .{ .key = "b", .value = .{ .string = "y" } },
            .{ .key = "tags", .value = .{ .array = &.{} } },
        } },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 3 } },
            .{ .key = "a", .value = .{ .double = 30.0 } },
            .{ .key = "b", .value = .null },
            .{ .key = "tags", .value = .{ .array = &.{.{ .string = "a" }} } },
        } },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .string = "s4" } },
            .{ .key = "a", .value = .{ .int32 = 10 } },
            .{ .key = "b", .value = .{ .string = "z" } },
            .{ .key = "tags", .value = .{ .array = &.{ .{ .int32 = 10 }, .{ .int32 = 20 } } } },
        } },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 5 } },
            .{ .key = "a", .value = .null },
            .{ .key = "b", .value = .{ .string = "x" } },
        } },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 6 } },
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "n", .value = .{ .int32 = 1 } }} } },
            .{ .key = "b", .value = .{ .string = "w" } },
        } },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 7 } },
            .{ .key = "a", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } },
            .{ .key = "b", .value = .{ .string = "q" } },
        } },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 8 } },
            .{ .key = "c", .value = .{ .int32 = 99 } },
        } },
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 9 } },
            .{ .key = "a", .value = .{ .int32 = 40 } },
            .{ .key = "b", .value = .{ .array = &.{ .{ .int32 = 5 }, .{ .int32 = 6 } } } },
        } },
    };
    try dispatch_insert(&tdb, io, "eq", &corpus);

    const filters = [_]struct { pairs: []const bson.Pair }{
        .{ .pairs = &.{} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .int32 = 10 } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$eq", .value = .{ .int32 = 20 } }} } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$gt", .value = .{ .int32 = 15 } }} } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$gte", .value = .{ .int32 = 20 } }} } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$lt", .value = .{ .int32 = 30 } }} } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$lte", .value = .{ .int32 = 30 } }} } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$in", .value = .{ .array = &.{ .{ .int32 = 10 }, .{ .int32 = 30 } } } }} } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .doc = &.{ .{ .key = "$gt", .value = .{ .int32 = 5 } }, .{ .key = "$lt", .value = .{ .int32 = 25 } } } } }} },
        .{ .pairs = &.{.{ .key = "b", .value = .{ .string = "x" } }} },
        .{ .pairs = &.{.{ .key = "b", .value = .null }} },
        .{ .pairs = &.{ .{ .key = "a", .value = .{ .int32 = 10 } }, .{ .key = "b", .value = .{ .string = "x" } } } },
        .{ .pairs = &.{.{ .key = "tags", .value = .{ .string = "a" } }} },
        .{ .pairs = &.{.{ .key = "tags", .value = .{ .array = &.{ .{ .string = "a" }, .{ .string = "b" } } } }} },
        .{ .pairs = &.{.{ .key = "tags", .value = .{ .doc = &.{.{ .key = "$all", .value = .{ .array = &.{.{ .string = "a" }} } }} } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$regex", .value = .{ .string = "^1" } }} } }} },
        .{ .pairs = &.{.{ .key = "c", .value = .{ .doc = &.{.{ .key = "$exists", .value = .{ .bool = false } }} } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .null }} },
        .{ .pairs = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
        .{ .pairs = &.{.{ .key = "_id", .value = .{ .string = "s4" } }} },
        .{ .pairs = &.{.{ .key = "_id", .value = .{ .doc = &.{.{ .key = "$in", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .string = "s4" } } } }} } }} },
        .{ .pairs = &.{.{ .key = "$and", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$gte", .value = .{ .int32 = 10 } }} } }} },
            .{ .doc = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$lte", .value = .{ .int32 = 30 } }} } }} },
        } } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$gt", .value = .{ .int32 = 100 } }} } }} },
        .{ .pairs = &.{.{ .key = "$or", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 10 } }} },
            .{ .doc = &.{.{ .key = "b", .value = .{ .string = "y" } }} },
        } } }} },
        .{ .pairs = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$gt", .value = .null }} } }} },
        .{ .pairs = &.{ .{ .key = "a", .value = .{ .int32 = 10 } }, .{ .key = "tags", .value = .{ .int32 = 10 } } } },
    };

    // First with a compound (a, b) index, then after dropping it — and the
    // _id fast path is exercised by the _id filters in both runs.
    try dispatch_create_index(&tdb, io, "eq", .{ .doc = &.{
        .{ .key = "key", .value = .{ .doc = &.{
            .{ .key = "a", .value = .{ .int32 = 1 } },
            .{ .key = "b", .value = .{ .int32 = 1 } },
        } } },
        .{ .key = "name", .value = .{ .string = "a_1_b_1" } },
    } });

    // Run every filter through the index (the (a, b) plan plus the _id fast
    // path), then drop the index and require identical results from the
    // scan. The corpus's int32/int64 _id pair exercises the fast-path guard
    // (numbers fall back to a scan in both runs).
    var indexed_results: std.ArrayListUnmanaged(std.ArrayListUnmanaged([]u8)) = .empty;
    defer {
        for (indexed_results.items) |*l| free_id_list(testing.allocator, l);
        indexed_results.deinit(testing.allocator);
    }
    for (filters) |f| {
        var list: std.ArrayListUnmanaged([]u8) = .empty;
        errdefer free_id_list(testing.allocator, &list);
        try dispatch_find_ids(&tdb, io, "eq", f.pairs, &list);
        try indexed_results.append(testing.allocator, list);
    }
    {
        var ctx = tdb.ctx(io);
        var msg = try parse_fake_msg("dropIndexes", .{ .string = "eq" }, &.{
            .{ .key = "index", .value = .{ .string = "*" } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
    }
    var scanned: std.ArrayListUnmanaged([]u8) = .empty;
    defer free_id_list(testing.allocator, &scanned);
    for (filters, 0..) |f, fi| {
        clear_id_list(testing.allocator, &scanned);
        try dispatch_find_ids(&tdb, io, "eq", f.pairs, &scanned);
        const indexed = indexed_results.items[fi];
        try testing.expectEqual(scanned.items.len, indexed.items.len);
        for (scanned.items, indexed.items) |a, b| try testing.expectEqualSlices(u8, a, b);
    }

    // Same corpus with a sparse (a, b) index: the sparse/null bail keeps
    // {a: null} and null-range filters correct.
    try dispatch_create_index(&tdb, io, "eq", .{ .doc = &.{
        .{ .key = "key", .value = .{ .doc = &.{
            .{ .key = "a", .value = .{ .int32 = 1 } },
            .{ .key = "b", .value = .{ .int32 = 1 } },
        } } },
        .{ .key = "name", .value = .{ .string = "a_1_b_1_sparse" } },
        .{ .key = "sparse", .value = .{ .bool = true } },
    } });
    for (indexed_results.items) |*l| free_id_list(testing.allocator, l);
    indexed_results.clearRetainingCapacity();
    for (filters) |f| {
        var list: std.ArrayListUnmanaged([]u8) = .empty;
        errdefer free_id_list(testing.allocator, &list);
        try dispatch_find_ids(&tdb, io, "eq", f.pairs, &list);
        try indexed_results.append(testing.allocator, list);
    }
    {
        var ctx = tdb.ctx(io);
        var msg = try parse_fake_msg("dropIndexes", .{ .string = "eq" }, &.{
            .{ .key = "index", .value = .{ .string = "*" } },
        });
        defer msg.deinit();
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        try dispatch(&ctx, &msg, &reply);
    }
    for (filters, 0..) |f, fi| {
        clear_id_list(testing.allocator, &scanned);
        try dispatch_find_ids(&tdb, io, "eq", f.pairs, &scanned);
        const indexed = indexed_results.items[fi];
        try testing.expectEqual(scanned.items.len, indexed.items.len);
        for (scanned.items, indexed.items) |a, b| try testing.expectEqualSlices(u8, a, b);
    }
}

/// Insert `n` documents `{_id: 1..n, a: i % 5, pad}` in one batch.
///
/// Goes through `dispatch_insert` rather than dispatching itself, because that
/// helper checks `ok`, `writeErrors` *and* `n` -- and its comment records what
/// omitting those cost last time: a corpus silently lost a document and every
/// test over it still passed. A cursor test whose premise is "60 documents" must
/// not be able to become "0 documents" quietly.
const seed_pad = "0123456789012345678901234567890123456789";

fn seed_docs(tdb: *TestDb, io: std.Io, coll: []const u8, n: i32) !void {
    const arena = testing.allocator;
    const docs = try arena.alloc(bson.Value, @intCast(n));
    defer {
        for (docs) |d| arena.free(d.doc);
        arena.free(docs);
    }
    for (docs, 0..) |*d, i| {
        const pairs = try arena.alloc(bson.Pair, 3);
        pairs[0] = .{ .key = "_id", .value = .{ .int32 = @intCast(i + 1) } };
        pairs[1] = .{ .key = "a", .value = .{ .int32 = @intCast(@mod(i + 1, 5)) } };
        pairs[2] = .{ .key = "pad", .value = .{ .string = seed_pad } };
        d.* = .{ .doc = pairs };
    }
    try dispatch_insert(tdb, io, coll, docs);
}

/// Run `find` and return (cursor id, first-batch length).
fn dispatch_find(
    ctx: *Context,
    coll: []const u8,
    filter: []const bson.Pair,
    batch_size: i32,
) !struct { id: i64, n: usize } {
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("find", .{ .string = coll }, &.{
        .{ .key = "filter", .value = .{ .doc = filter } },
        .{ .key = "batchSize", .value = .{ .int32 = batch_size } },
    });
    defer msg.deinit();
    try dispatch(ctx, &msg, &reply);
    const cur = bson.get_pair(reply.pairs.items, "cursor") orelse return error.TestUnexpectedResult;
    const id = bson.get_pair(cur.doc, "id").?.int64;
    const batch = bson.get_pair(cur.doc, "firstBatch").?.array;
    return .{ .id = id, .n = batch.len };
}

/// Run `getMore` and return the error code, or 0 on success.
fn dispatch_get_more(ctx: *Context, coll: []const u8, id: i64) !i32 {
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("getMore", .{ .int64 = id }, &.{
        .{ .key = "collection", .value = .{ .string = coll } },
        .{ .key = "batchSize", .value = .{ .int32 = 5 } },
    });
    defer msg.deinit();
    try dispatch(ctx, &msg, &reply);
    if (bson.get_pair(reply.pairs.items, "code")) |c| return c.int32;
    return 0;
}

test "a rebuild kills an offsets cursor and spares a streaming one" {
    // This is also the test that proves the streaming source is *selected*: a
    // whole-index walk and an indexed-predicate scan are given different sources,
    // and a rebuild is exactly what tells them apart. If `find({})` quietly fell
    // back to materializing offsets, both would die here.
    //
    // A rebuild is triggered directly rather than through churn, because whether
    // churn crosses the compaction threshold is not something a test should have
    // to guess at. The garbage below is still needed: `compact` now skips a
    // collection with nothing to reclaim, so a clean one is not rewritten at
    // all and there would be no rebuild to observe.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try seed_docs(&tdb, io, "c", 60);

    // A whole-index walk: no predicate, no sort.
    const walk = try dispatch_find(&ctx, "c", &.{}, 5);
    try testing.expectEqual(@as(usize, 5), walk.n);
    try testing.expect(walk.id != 0);
    // A narrowed plan over the _id_ index, which materializes its candidates.
    const narrowed = try dispatch_find(&ctx, "c", &.{
        .{ .key = "_id", .value = .{ .doc = &.{.{ .key = "$gte", .value = .{ .int32 = 1 } }} } },
    }, 5);
    try testing.expect(narrowed.id != 0);

    // Both still work before the rebuild, so the difference below is the rebuild.
    try testing.expectEqual(@as(i32, 0), try dispatch_get_more(&ctx, "c", walk.id));
    try testing.expectEqual(@as(i32, 0), try dispatch_get_more(&ctx, "c", narrowed.id));

    // Rewrite every document, so the collection has as many dead bytes as live
    // ones and is worth rebuilding. A replace rather than a delete: the count
    // stays at 60, which is what the drain below checks.
    try ctx.engine.lock();
    var again: i32 = 1;
    while (again <= 60) : (again += 1) {
        const pairs = try testing.allocator.alloc(bson.Pair, 3);
        defer testing.allocator.free(pairs);
        pairs[0] = .{ .key = "_id", .value = .{ .int32 = again } };
        // A different value: an identical replace is deliberately not a write.
        pairs[1] = .{ .key = "a", .value = .{ .int32 = @mod(again, 5) + 100 } };
        pairs[2] = .{ .key = "pad", .value = .{ .string = seed_pad } };
        var doc: bson.Document = .{ .arena = std.heap.ArenaAllocator.init(testing.allocator), .pairs = pairs };
        defer doc.arena.deinit();
        _ = try ctx.engine.replace("test", "c", &doc, ctx.oid_gen);
    }
    try ctx.engine.commit();
    ctx.engine.unlock();

    try ctx.engine.compact();

    // The stream remembers key bytes, which a repack does not change.
    try testing.expectEqual(@as(i32, 0), try dispatch_get_more(&ctx, "c", walk.id));
    // The offsets name bytes that have moved, so continuing would be a wrong
    // answer; QueryPlanKilled says so instead.
    try testing.expectEqual(
        @intFromEnum(ErrorCode.query_plan_killed),
        try dispatch_get_more(&ctx, "c", narrowed.id),
    );
    // And a second getMore on the killed cursor no longer knows it at all.
    try testing.expectEqual(
        @intFromEnum(ErrorCode.cursor_not_found),
        try dispatch_get_more(&ctx, "c", narrowed.id),
    );

    // The surviving stream drains to exactly the 60 documents, once each.
    // Three batches of 5 are already out: the first batch, the getMore before the
    // rebuild, and the one just after it.
    var seen: u32 = 5 + 5 + 5;
    var id = walk.id;
    var rounds: u32 = 0;
    while (rounds < 100) : (rounds += 1) {
        var reply = wire.Reply.init(testing.allocator);
        defer reply.deinit();
        var msg = try parse_fake_msg("getMore", .{ .int64 = id }, &.{
            .{ .key = "collection", .value = .{ .string = "c" } },
            .{ .key = "batchSize", .value = .{ .int32 = 7 } },
        });
        defer msg.deinit();
        try dispatch(&ctx, &msg, &reply);
        const cur = bson.get_pair(reply.pairs.items, "cursor").?;
        seen += @intCast(bson.get_pair(cur.doc, "nextBatch").?.array.len);
        id = bson.get_pair(cur.doc, "id").?.int64;
        if (id == 0) break;
    }
    try testing.expectEqual(@as(i64, 0), id);
    try testing.expectEqual(@as(u32, 60), seen);
}

test "an upsert reports the _id it generated" {
    // The client has never seen this document, so the `_id` in the reply is
    // the only way it can name it again. `Engine.insert` generates one into
    // the bytes it writes and leaves the caller's tree without it, so both
    // `upserted` here and `findAndModify`'s returned document used to come
    // back without an `_id` at all -- `upsertedId: null` on the driver.
    //
    // Mutation check: delete the `_id` block in `build_upsert_doc` and both
    // halves go red.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    const updates = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{.{ .key = "k", .value = .{ .int32 = 1 } }} } },
        .{ .key = "u", .value = .{ .doc = &.{
            .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
        } } },
        .{ .key = "upsert", .value = .{ .bool = true } },
    } }};
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("update", .{ .string = "up" }, &.{
        .{ .key = "updates", .value = .{ .array = &updates } },
    });
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    const upserted = bson.get_pair(reply.pairs.items, "upserted").?.array;
    try testing.expectEqual(@as(usize, 1), upserted.len);
    try testing.expect(bson.get_pair(upserted[0].doc, "_id").? == .object_id);

    // And an `_id` the update supplied itself is the one that is used, rather
    // than being generated over.
    const with_id = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{.{ .key = "k", .value = .{ .int32 = 2 } }} } },
        .{ .key = "u", .value = .{ .doc = &.{
            .{ .key = "$setOnInsert", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 9 } }} } },
        } } },
        .{ .key = "upsert", .value = .{ .bool = true } },
    } }};
    var reply2 = wire.Reply.init(testing.allocator);
    defer reply2.deinit();
    var msg2 = try parse_fake_msg("update", .{ .string = "up" }, &.{
        .{ .key = "updates", .value = .{ .array = &with_id } },
    });
    defer msg2.deinit();
    try dispatch(&ctx, &msg2, &reply2);
    const upserted2 = bson.get_pair(reply2.pairs.items, "upserted").?.array;
    try testing.expectEqual(@as(i32, 9), bson.get_pair(upserted2[0].doc, "_id").?.int32);
}

test "a pipeline-style update keeps the _id its stages dropped" {
    // `$replaceRoot` almost always drops the `_id`, and a pipeline update
    // rewrites a document rather than replacing one document with another --
    // so the `_id` comes back. Mutation check: delete the restore block in
    // `apply_update_pipeline` and the document becomes unfindable by the id
    // it was stored under.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "pl", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "x", .value = .{ .int32 = 1 } },
            .{ .key = "t", .value = .{ .doc = &.{.{ .key = "u", .value = .{ .int32 = 7 } }} } },
        } },
    });

    const stages = [_]bson.Value{
        .{ .doc = &.{.{ .key = "$replaceRoot", .value = .{ .doc = &.{
            .{ .key = "newRoot", .value = .{ .string = "$t" } },
        } } }} },
        .{ .doc = &.{.{ .key = "$addFields", .value = .{ .doc = &.{
            .{ .key = "foo", .value = .{ .int32 = 1 } },
        } } }} },
    };
    const updates = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{} } },
        .{ .key = "u", .value = .{ .array = &stages } },
    } }};
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "update", .{ .string = "pl" }, &.{
        .{ .key = "updates", .value = .{ .array = &updates } },
    }));

    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    const ids = try distinct_values(&tdb, io, &reply, "pl", &.{
        .{ .key = "key", .value = .{ .string = "_id" } },
    });
    try testing.expectEqual(@as(usize, 1), ids.len);
    try testing.expectEqual(@as(i32, 1), ids[0].int32);
    // And the stages did run, in order: `u` came from `$t`, `foo` from the
    // stage after it. A second reply, because `put` appends and a reused one
    // would answer with the first call's `values`.
    var reply2 = wire.Reply.init(testing.allocator);
    defer reply2.deinit();
    const us = try distinct_values(&tdb, io, &reply2, "pl", &.{
        .{ .key = "key", .value = .{ .string = "u" } },
    });
    try testing.expectEqual(@as(i32, 7), us[0].int32);
}

test "a pipeline-style update refuses what it cannot be written out of" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "plr", &.{
        .{ .doc = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "x", .value = .{ .int32 = 1 } },
        } },
    });

    // A real stage refused here (72) reads differently from a name that is no
    // stage at all (40324), and mongod distinguishes them -- so this does.
    const cases = [_]struct { stage: bson.Pair, code: i32 }{
        .{ .stage = .{ .key = "$match", .value = .{ .doc = &.{} } }, .code = 72 },
        .{ .stage = .{ .key = "$group", .value = .{ .doc = &.{} } }, .code = 72 },
        .{ .stage = .{ .key = "$unwind", .value = .{ .string = "$x" } }, .code = 72 },
        .{ .stage = .{ .key = "$bogus", .value = .{ .doc = &.{} } }, .code = 40324 },
    };
    for (cases) |c| {
        const one = [_]bson.Pair{c.stage};
        const stages = [_]bson.Value{.{ .doc = &one }};
        const updates = [_]bson.Value{.{ .doc = &.{
            .{ .key = "q", .value = .{ .doc = &.{} } },
            .{ .key = "u", .value = .{ .array = &stages } },
        } }};
        try testing.expectEqual(@as(?i32, c.code), try run_for_code(&ctx, "update", .{ .string = "plr" }, &.{
            .{ .key = "updates", .value = .{ .array = &updates } },
        }));
    }

    // Two stages in one element, and a stage that changes the `_id`.
    const packed_stage = [_]bson.Value{.{ .doc = &.{
        .{ .key = "$addFields", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
        .{ .key = "$unset", .value = .{ .string = "x" } },
    } }};
    const packed_updates = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{} } },
        .{ .key = "u", .value = .{ .array = &packed_stage } },
    } }};
    try testing.expectEqual(@as(?i32, 40323), try run_for_code(&ctx, "update", .{ .string = "plr" }, &.{
        .{ .key = "updates", .value = .{ .array = &packed_updates } },
    }));

    const reid = [_]bson.Value{.{ .doc = &.{.{ .key = "$addFields", .value = .{ .doc = &.{
        .{ .key = "_id", .value = .{ .int32 = 9 } },
    } } }} }};
    const reid_updates = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{} } },
        .{ .key = "u", .value = .{ .array = &reid } },
    } }};
    try testing.expectEqual(@as(?i32, 66), try run_for_code(&ctx, "update", .{ .string = "plr" }, &.{
        .{ .key = "updates", .value = .{ .array = &reid_updates } },
    }));

    // `arrayFilters` has nothing to bind to in a pipeline, and is refused
    // rather than ignored.
    const ok_stage = [_]bson.Value{.{ .doc = &.{.{ .key = "$addFields", .value = .{ .doc = &.{
        .{ .key = "a", .value = .{ .int32 = 1 } },
    } } }} }};
    const af_updates = [_]bson.Value{.{ .doc = &.{
        .{ .key = "q", .value = .{ .doc = &.{} } },
        .{ .key = "u", .value = .{ .array = &ok_stage } },
        .{ .key = "arrayFilters", .value = .{ .array = &.{.{ .doc = &.{
            .{ .key = "i.b", .value = .{ .int32 = 1 } },
        } }} } },
    } }};
    try testing.expectEqual(@as(?i32, 9), try run_for_code(&ctx, "update", .{ .string = "plr" }, &.{
        .{ .key = "updates", .value = .{ .array = &af_updates } },
    }));

    // Nothing above wrote: the document is the one that was inserted.
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    const xs = try distinct_values(&tdb, io, &reply, "plr", &.{
        .{ .key = "key", .value = .{ .string = "x" } },
    });
    try testing.expectEqual(@as(usize, 1), xs.len);
    try testing.expectEqual(@as(i32, 1), xs[0].int32);
}

test "a collation is refused wherever it is carried, and 'simple' is not" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tdb = try TestDb.init(io);
    defer tdb.deinit();
    var ctx = tdb.ctx(io);

    try dispatch_insert(&tdb, io, "col", &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
    });

    const simple = bson.Value{ .doc = &.{.{ .key = "locale", .value = .{ .string = "simple" } }} };
    const en_us = bson.Value{ .doc = &.{.{ .key = "locale", .value = .{ .string = "en_US" } }} };
    // `simple` plus anything is not `simple`: every other field changes the
    // ordering, so it cannot ride along on the one locale that changes nothing.
    const strength = bson.Value{ .doc = &.{
        .{ .key = "locale", .value = .{ .string = "simple" } },
        .{ .key = "strength", .value = .{ .int32 = 2 } },
    } };
    const no_locale = bson.Value{ .doc = &.{} };

    // Top level, on a command that takes one.
    const bad_value_code: i32 = @intFromEnum(ErrorCode.bad_value);
    for ([_]struct { spec: bson.Value, code: ?i32 }{
        .{ .spec = simple, .code = null },
        .{ .spec = en_us, .code = bad_value_code },
        .{ .spec = strength, .code = bad_value_code },
        .{ .spec = no_locale, .code = bad_value_code },
        .{ .spec = .{ .int32 = 5 }, .code = @intFromEnum(ErrorCode.type_mismatch) },
    }) |c| {
        try testing.expectEqual(c.code, try run_for_code(&ctx, "find", .{ .string = "col" }, &.{
            .{ .key = "filter", .value = .{ .doc = &.{} } },
            .{ .key = "collation", .value = c.spec },
        }));
    }

    // **And per statement**, which is where `update`, `delete` and
    // `createIndexes` carry it. These went on being ignored after the top-level
    // check landed, which is the half-refusal this test exists to prevent.
    for ([_]struct { spec: bson.Value, code: ?i32 }{
        .{ .spec = simple, .code = null },
        .{ .spec = en_us, .code = bad_value_code },
    }) |c| {
        const updates = [_]bson.Value{.{ .doc = &.{
            .{ .key = "q", .value = .{ .doc = &.{} } },
            .{ .key = "u", .value = .{ .doc = &.{.{ .key = "$set", .value = .{ .doc = &.{
                .{ .key = "y", .value = .{ .int32 = 1 } },
            } } }} } },
            .{ .key = "collation", .value = c.spec },
        } }};
        try testing.expectEqual(c.code, try run_for_code(&ctx, "update", .{ .string = "col" }, &.{
            .{ .key = "updates", .value = .{ .array = &updates } },
        }));

        const deletes = [_]bson.Value{.{ .doc = &.{
            .{ .key = "q", .value = .{ .doc = &.{} } },
            .{ .key = "limit", .value = .{ .int32 = 0 } },
            .{ .key = "collation", .value = c.spec },
        } }};
        try testing.expectEqual(c.code, try run_for_code(&ctx, "delete", .{ .string = "col" }, &.{
            .{ .key = "deletes", .value = .{ .array = &deletes } },
        }));
    }

    // A second statement's collation is reached too -- a loop that checked only
    // the first element would pass every case above.
    const mixed = [_]bson.Value{
        .{ .doc = &.{
            .{ .key = "q", .value = .{ .doc = &.{} } },
            .{ .key = "u", .value = .{ .doc = &.{.{ .key = "$set", .value = .{ .doc = &.{
                .{ .key = "y", .value = .{ .int32 = 1 } },
            } } }} } },
        } },
        .{ .doc = &.{
            .{ .key = "q", .value = .{ .doc = &.{} } },
            .{ .key = "u", .value = .{ .doc = &.{.{ .key = "$set", .value = .{ .doc = &.{
                .{ .key = "z", .value = .{ .int32 = 1 } },
            } } }} } },
            .{ .key = "collation", .value = en_us },
        } },
    };
    try testing.expectEqual(@as(?i32, bad_value_code), try run_for_code(&ctx, "update", .{ .string = "col" }, &.{
        .{ .key = "updates", .value = .{ .array = &mixed } },
    }));

    const indexes = [_]bson.Value{.{ .doc = &.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
        .{ .key = "name", .value = .{ .string = "a_ci" } },
        .{ .key = "collation", .value = en_us },
    } }};
    try testing.expectEqual(@as(?i32, bad_value_code), try run_for_code(&ctx, "createIndexes", .{ .string = "col" }, &.{
        .{ .key = "indexes", .value = .{ .array = &indexes } },
    }));

    // A command with no collation at all is untouched by any of this.
    try testing.expectEqual(@as(?i32, null), try run_for_code(&ctx, "find", .{ .string = "col" }, &.{
        .{ .key = "filter", .value = .{ .doc = &.{} } },
    }));
}
