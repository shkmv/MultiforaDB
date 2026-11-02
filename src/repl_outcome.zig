//! Experimental P4 resolved outcomes. No Engine, election or peer integration.
//! See docs/P4_REPLICATION_DESIGN_REVIEW.md §4.2. Caller buffers must be disjoint;
//! validated views borrow immutable input until its owner reuses the bytes.
//! Full validation precedes output publication or a single outcome callback.
const std = @import("std");
const bson = @import("bson.zig");
const journal = @import("repl_journal.zig");
const session = @import("session.zig");
const repl_sessions = @import("repl_sessions.zig");
const authz = @import("authz.zig");
const scram = @import("scram.zig");
const cursor = @import("cursor.zig");
const assert = @import("assert.zig").assert;

pub const header_len = 64;
pub const operation_header_len = 80;
pub const history_header_len = 48;
pub const statement_header_len = 24;
pub const count_max = 100_000;
const magic = "MFOUT001";
const version = 1;

pub const Error = error{
    InvalidOutcome,
    UnsupportedOutcomeVersion,
    OutcomeTooLarge,
    BufferTooSmall,
    ValidationBudgetExceeded,
    AliasedBuffers,
    IncompleteRetryHistory,
};

pub const Action = enum(u8) {
    insert = 1,
    update = 2,
    replace = 3,
    delete = 4,
    create_collection = 5,
    drop_collection = 6,
    rename_collection = 7,
    create_index = 8,
    drop_index = 9,
    drop_database = 10,
    user_upsert = 11,
    user_drop = 12,
};

pub const Namespace = struct { db: []const u8, coll: []const u8 };
pub const Operation = struct {
    action: Action,
    ns: Namespace,
    /// Per-operation stamps, including separate writes in one retryable batch.
    cluster_time: u64 = 0,
    wall_ms: i64 = 0,
    collection_id: [16]u8 = @splat(0),
    /// Only rename: identity of the destination collection that was dropped.
    replaced_id: [16]u8 = @splat(0),
    to: Namespace = .{ .db = "", .coll = "" },
    key: []const u8 = "",
    post_image: []const u8 = "",
    /// updateDescription, collection options, index spec/name, or stored credential.
    detail: []const u8 = "",
};

pub const HistoryMode = enum(u8) { none = 0, retry = 1, transaction = 2 };
pub const History = struct {
    mode: HistoryMode,
    /// Internal session key, already scoped for authentication by the leader.
    session_id: session.Id,
    txn_number: i64,
    last_use_ms: i64,
    commit_reply: []const u8 = "",
};

pub const Batch = struct {
    kind: journal.Kind = .outcome,
    cluster_time: u64,
    wall_ms: i64,
    operations: []const Operation,
    history: ?History = null,
    statements: []const session.Session.Recorded = &.{},
    /// Retained epochs end only with explicit session-retirement metadata.
    explicit_retirement: bool = false,
};

pub fn encode(output: []u8, scratch: []u8, batch: Batch) Error![]const u8 {
    try disjoint(output, scratch);
    const len = try preflight(batch, output, scratch);
    if (len > output.len) return error.BufferTooSmall;
    var writer: Writer = .{ .bytes = output[0..len] };
    const header = writer.take(header_len);
    @memset(header, 0);
    @memcpy(header[0..8], magic);
    put(u16, header, 8, if (batch.explicit_retirement) repl_sessions.version else version);
    header[10] = @intCast(@backingInt(batch.kind));
    header[11] = @backingInt(if (batch.history) |h| h.mode else HistoryMode.none);
    put(u32, header, 12, @intCast(len));
    put(u32, header, 16, @intCast(batch.operations.len));
    put(u32, header, 20, @intCast(batch.statements.len));
    put(u64, header, 24, batch.cluster_time);
    put(i64, header, 32, batch.wall_ms);
    if (batch.history) |history| write_history(&writer, history);
    for (batch.operations) |operation| write_operation(&writer, operation);
    for (batch.statements) |statement| write_statement(&writer, statement);
    assert(writer.offset == len);
    return writer.bytes;
}

/// Does not fsync: journal.sync remains the explicit local durability boundary.
pub fn append(
    log: *journal.Journal,
    position: journal.Position,
    output: []u8,
    scratch: []u8,
    batch: Batch,
) !void {
    const bytes = try encode(output, scratch, batch);
    try log.append(position, batch.kind, bytes);
}

pub const View = struct {
    kind: journal.Kind,
    cluster_time: u64,
    wall_ms: i64,
    history: ?History,
    operation_count: u32,
    statement_count: u32,
    operation_bytes: []const u8,
    statement_bytes: []const u8,
    session_update: ?repl_sessions.Update = null,
    explicit_retirement: bool = false,

    pub fn operations(self: View) OperationIterator {
        return .{ .reader = .{ .bytes = self.operation_bytes }, .remaining = self.operation_count };
    }

    pub fn statements(self: View) StatementIterator {
        return .{ .reader = .{ .bytes = self.statement_bytes }, .remaining = self.statement_count };
    }
};

pub fn open(kind: journal.Kind, bytes: []const u8, scratch: []u8) Error!View {
    try disjoint(bytes, scratch);
    if (bytes.len > journal.payload_bytes_limit) return error.OutcomeTooLarge;
    var reader: Reader = .{ .bytes = bytes };
    const header = try reader.take(header_len);
    if (!std.mem.eql(u8, header[0..8], magic)) return error.InvalidOutcome;
    const encoded_version = get(u16, header, 8);
    if (encoded_version == repl_sessions.version and get(u32, header, 40) != 0) {
        const update = try repl_sessions.open(kind, bytes);
        return .{
            .kind = kind,
            .cluster_time = update.cluster_time,
            .wall_ms = update.wall_ms,
            .history = null,
            .operation_count = 0,
            .statement_count = 0,
            .operation_bytes = &.{},
            .statement_bytes = &.{},
            .session_update = update,
            .explicit_retirement = true,
        };
    }
    if (encoded_version != version and encoded_version != repl_sessions.version) {
        return error.UnsupportedOutcomeVersion;
    }
    if (header[10] != @backingInt(kind) or get(u32, header, 12) != bytes.len or
        !zero(header[40..64]))
    {
        return error.InvalidOutcome;
    }
    const mode = std.enums.fromInt(HistoryMode, header[11]) orelse return error.InvalidOutcome;
    const nops = get(u32, header, 16);
    const nstmts = get(u32, header, 20);
    const cluster_time = get(u64, header, 24);
    try validate_counts(kind, mode, nops, nstmts, cluster_time);
    const history = if (mode == .none) null else try read_history(&reader, mode);
    if (history) |h| try validate_history(h, scratch);
    const operations_at = reader.offset;
    var i: u32 = 0;
    while (i < nops) : (i += 1) {
        try validate_operation(try read_operation(&reader), scratch, cluster_time);
    }
    const statements_at = reader.offset;
    var previous: ?i32 = null;
    i = 0;
    while (i < nstmts) : (i += 1) {
        const statement = try read_statement(&reader);
        try validate_statement(statement, previous, scratch);
        previous = statement.stmt_id;
    }
    if (reader.offset != bytes.len) return error.InvalidOutcome;
    return .{
        .kind = kind,
        .cluster_time = cluster_time,
        .wall_ms = get(i64, header, 32),
        .history = history,
        .operation_count = nops,
        .statement_count = nstmts,
        .operation_bytes = bytes[operations_at..statements_at],
        .statement_bytes = bytes[statements_at..],
        .explicit_retirement = encoded_version == repl_sessions.version,
    };
}

pub fn visit(
    entry: journal.Entry,
    scratch: []u8,
    context: *anyopaque,
    apply: *const fn (*anyopaque, View) anyerror!void,
) !void {
    const view = try open(entry.kind, entry.payload, scratch);
    try apply(context, view);
}

pub const OperationIterator = struct {
    reader: Reader,
    remaining: u32,

    pub fn next(self: *OperationIterator) Error!?Operation {
        if (self.remaining == 0) return null;
        const operation = try read_operation(&self.reader);
        self.remaining -= 1;
        return operation;
    }
};

pub const StatementIterator = struct {
    reader: Reader,
    remaining: u32,

    pub fn next(self: *StatementIterator) Error!?session.Session.Recorded {
        if (self.remaining == 0) return null;
        const statement = try read_statement(&self.reader);
        self.remaining -= 1;
        return statement;
    }
};

fn validate_counts(kind: journal.Kind, mode: HistoryMode, nops: usize, ns: usize, time: u64) !void {
    if (!kind.carries_outcome()) return error.InvalidOutcome;
    if (time == 0 or nops > count_max or ns > count_max) return error.InvalidOutcome;
    if (kind == .transaction) {
        if (mode != .transaction or ns != 0) return error.InvalidOutcome;
    } else switch (mode) {
        .none => if (ns != 0 or nops == 0) return error.InvalidOutcome,
        .retry => if (ns == 0) return error.InvalidOutcome,
        .transaction => return error.InvalidOutcome,
    }
}

fn preflight(batch: Batch, output: []const u8, scratch: []u8) Error!usize {
    const mode = if (batch.history) |h| h.mode else HistoryMode.none;
    try validate_counts(
        batch.kind,
        mode,
        batch.operations.len,
        batch.statements.len,
        batch.cluster_time,
    );
    try validate_aliases(batch, output, scratch);
    var len: usize = header_len;
    if (batch.history) |history| {
        try validate_history(history, scratch);
        len += history_header_len + history.commit_reply.len;
    }
    for (batch.operations) |operation| {
        const fields = operation_fields(operation);
        try validate_operation(operation, scratch, batch.cluster_time);
        len += operation_header_len;
        for (fields) |field| len += field.len;
        if (len > journal.payload_bytes_limit) return error.OutcomeTooLarge;
    }
    var previous: ?i32 = null;
    for (batch.statements) |statement| {
        try validate_statement(statement, previous, scratch);
        previous = statement.stmt_id;
        len += statement_header_len + statement.outcome.doc.len;
        if (len > journal.payload_bytes_limit) return error.OutcomeTooLarge;
    }
    if (len > journal.payload_bytes_limit) return error.OutcomeTooLarge;
    return len;
}

fn validate_aliases(batch: Batch, output: []const u8, scratch: []const u8) Error!void {
    const operations = std.mem.sliceAsBytes(batch.operations);
    const statements = std.mem.sliceAsBytes(batch.statements);
    try disjoint(operations, output);
    try disjoint(operations, scratch);
    try disjoint(statements, output);
    try disjoint(statements, scratch);
    if (batch.history) |history| try input_disjoint(history.commit_reply, output, scratch);
    for (batch.operations) |operation| {
        for (operation_fields(operation)) |bytes| try input_disjoint(bytes, output, scratch);
    }
    for (batch.statements) |statement| try input_disjoint(statement.outcome.doc, output, scratch);
}

fn operation_fields(op: Operation) [7][]const u8 {
    return .{ op.ns.db, op.ns.coll, op.to.db, op.to.coll, op.key, op.post_image, op.detail };
}

fn write_history(writer: *Writer, history: History) void {
    const header = writer.take(history_header_len);
    @memset(header, 0);
    @memcpy(header[0..16], &history.session_id);
    put(i64, header, 16, history.txn_number);
    put(i64, header, 24, history.last_use_ms);
    put(u32, header, 32, @intCast(history.commit_reply.len));
    writer.copy(history.commit_reply);
}

fn read_history(reader: *Reader, mode: HistoryMode) Error!History {
    const header = try reader.take(history_header_len);
    if (!zero(header[36..48])) return error.InvalidOutcome;
    return .{
        .mode = mode,
        .session_id = header[0..16].*,
        .txn_number = get(i64, header, 16),
        .last_use_ms = get(i64, header, 24),
        .commit_reply = try reader.take(get(u32, header, 32)),
    };
}

fn write_operation(writer: *Writer, op: Operation) void {
    const header = writer.take(operation_header_len);
    @memset(header, 0);
    header[0] = @backingInt(op.action);
    @memcpy(header[8..24], &op.collection_id);
    @memcpy(header[24..40], &op.replaced_id);
    put(u64, header, 64, op.cluster_time);
    put(i64, header, 72, op.wall_ms);
    var total: usize = operation_header_len;
    const fields = operation_fields(op);
    for (fields[0..4], 0..) |field, i| put(u16, header, 40 + i * 2, @intCast(field.len));
    for (fields[4..7], 0..) |field, i| put(u32, header, 48 + i * 4, @intCast(field.len));
    for (fields) |field| {
        writer.copy(field);
        total += field.len;
    }
    put(u32, header, 4, @intCast(total));
}

fn read_operation(reader: *Reader) Error!Operation {
    const start = reader.offset;
    const header = try reader.take(operation_header_len);
    if (!zero(header[1..4]) or !zero(header[60..64])) return error.InvalidOutcome;
    const action = std.enums.fromInt(Action, header[0]) orelse return error.InvalidOutcome;
    var fields: [7][]const u8 = undefined;
    for (fields[0..4], 0..) |*field, i| field.* = try reader.take(get(u16, header, 40 + i * 2));
    for (fields[4..7], 0..) |*field, i| field.* = try reader.take(get(u32, header, 48 + i * 4));
    if (reader.offset - start != get(u32, header, 4)) return error.InvalidOutcome;
    return .{
        .action = action,
        .ns = .{ .db = fields[0], .coll = fields[1] },
        .to = .{ .db = fields[2], .coll = fields[3] },
        .collection_id = header[8..24].*,
        .replaced_id = header[24..40].*,
        .cluster_time = get(u64, header, 64),
        .wall_ms = get(i64, header, 72),
        .key = fields[4],
        .post_image = fields[5],
        .detail = fields[6],
    };
}

fn write_statement(writer: *Writer, statement: session.Session.Recorded) void {
    const header = writer.take(statement_header_len);
    @memset(header, 0);
    put(i32, header, 0, statement.stmt_id);
    put(u32, header, 4, statement.outcome.n);
    put(u32, header, 8, statement.outcome.n_modified);
    put(u32, header, 12, @intCast(statement.outcome.doc.len));
    writer.copy(statement.outcome.doc);
}

fn read_statement(reader: *Reader) Error!session.Session.Recorded {
    const header = try reader.take(statement_header_len);
    if (!zero(header[16..24])) return error.InvalidOutcome;
    return .{ .stmt_id = get(i32, header, 0), .outcome = .{
        .n = get(u32, header, 4),
        .n_modified = get(u32, header, 8),
        .doc = try reader.take(get(u32, header, 12)),
    } };
}

fn validate_operation(op: Operation, scratch: []u8, upper_time: u64) Error!void {
    if (op.cluster_time == 0 or op.cluster_time > upper_time) return error.InvalidOutcome;
    for (operation_fields(op)) |field| {
        if (field.len > journal.payload_bytes_limit) return error.OutcomeTooLarge;
    }
    try name(op.ns.db, cursor.ns_db_max);
    const database_scope = op.action == .drop_database;
    const user_scope = op.action == .user_upsert or op.action == .user_drop;
    if (database_scope) {
        if (op.ns.coll.len != 0) return error.InvalidOutcome;
    } else try name(op.ns.coll, if (user_scope) authz.user_max else cursor.ns_coll_max);
    if (zero(&op.collection_id) != (database_scope or user_scope)) return error.InvalidOutcome;
    if (op.action == .rename_collection) {
        try name(op.to.db, cursor.ns_db_max);
        try name(op.to.coll, cursor.ns_coll_max);
        if (std.mem.eql(u8, &op.collection_id, &op.replaced_id) or
            (std.mem.eql(u8, op.ns.db, op.to.db) and std.mem.eql(u8, op.ns.coll, op.to.coll)))
        {
            return error.InvalidOutcome;
        }
    } else if (op.to.db.len != 0 or op.to.coll.len != 0 or !zero(&op.replaced_id)) {
        return error.InvalidOutcome;
    }
    var fixed = std.heap.FixedBufferAllocator.init(scratch);
    const allocator = fixed.allocator();
    switch (op.action) {
        .insert, .update, .replace, .delete => try validate_document_change(op, allocator),
        .create_collection => {
            try absent(op.key, op.post_image);
            _ = try document(allocator, op.detail);
        },
        .create_index, .drop_index => {
            try absent(op.key, op.post_image);
            try validate_index(op, allocator);
        },
        .user_upsert => {
            try absent(op.key, op.post_image);
            try validate_user(allocator, op.detail);
        },
        else => {
            try absent(op.key, op.post_image);
            if (op.detail.len != 0) return error.InvalidOutcome;
        },
    }
}

fn validate_document_change(op: Operation, allocator: std.mem.Allocator) Error!void {
    const key = try document(allocator, op.key);
    if (key.len != 1) return error.InvalidOutcome;
    const id = try unique_field(key, "_id");
    if (op.action == .delete) {
        try absent(op.post_image, op.detail);
        return;
    }
    const post = try document(allocator, op.post_image);
    if (bson.compare(id, try unique_field(post, "_id")) != .eq) return error.InvalidOutcome;
    if (op.action == .update) {
        const description = try document(allocator, op.detail);
        if (description.len != 3 or try unique_field(description, "updatedFields") != .doc or
            try unique_field(description, "removedFields") != .array or
            try unique_field(description, "truncatedArrays") != .array)
        {
            return error.InvalidOutcome;
        }
        for ((try unique_field(description, "removedFields")).array) |value| {
            if (value != .string) return error.InvalidOutcome;
        }
    } else if (op.detail.len != 0) return error.InvalidOutcome;
}

fn validate_index(op: Operation, allocator: std.mem.Allocator) Error!void {
    const spec = try document(allocator, op.detail);
    const index_name = try unique_field(spec, "name");
    if (index_name != .string) return error.InvalidOutcome;
    try name(index_name.string, cursor.ns_coll_max);
    if (op.action == .create_index) {
        const keys = try unique_field(spec, "key");
        if (keys != .doc or keys.doc.len == 0) return error.InvalidOutcome;
    } else if (spec.len != 1) return error.InvalidOutcome;
}

fn validate_user(allocator: std.mem.Allocator, bytes: []const u8) Error!void {
    const credential = try document(allocator, bytes);
    if (credential.len != 5) return error.InvalidOutcome;
    const iterations = try unique_field(credential, "iterations");
    if (iterations != .int32 or iterations.int32 <= 0) return error.InvalidOutcome;
    const salt = try binary(credential, "salt");
    if (salt.len == 0 or salt.len > scram.max_salt) return error.InvalidOutcome;
    if ((try binary(credential, "storedKey")).len != scram.max_key or
        (try binary(credential, "serverKey")).len != scram.max_key)
    {
        return error.InvalidOutcome;
    }
    const roles = try binary(credential, "roles");
    if (roles.len == 0) return; // Legacy empty grants stay empty, never root.
    const role_doc = try document(allocator, roles);
    const values = try unique_field(role_doc, "roles");
    if (role_doc.len != 1 or values != .array) return error.InvalidOutcome;
    const grants = authz.Grants.parse(values, "") catch return error.InvalidOutcome;
    if (grants.count != values.array.len) return error.InvalidOutcome;
}

fn validate_history(history: History, scratch: []u8) Error!void {
    if (history.mode == .none or history.txn_number < 0) return error.InvalidOutcome;
    if (history.mode == .retry) {
        if (history.commit_reply.len != 0) return error.InvalidOutcome;
        return;
    }
    var fixed = std.heap.FixedBufferAllocator.init(scratch);
    const reply = try document(fixed.allocator(), history.commit_reply);
    const ok = try unique_field(reply, "ok");
    if (!ok.is_number() or ok.as_f128() != 1) return error.InvalidOutcome;
}

fn validate_statement(st: session.Session.Recorded, previous: ?i32, scratch: []u8) Error!void {
    if (previous) |id| {
        if (st.stmt_id <= id) return error.InvalidOutcome;
    }
    if (st.outcome.incomplete) return error.IncompleteRetryHistory;
    if (st.outcome.n_modified > st.outcome.n) return error.InvalidOutcome;
    if (st.outcome.doc.len != 0) {
        var fixed = std.heap.FixedBufferAllocator.init(scratch);
        _ = try document(fixed.allocator(), st.outcome.doc);
    }
}

fn document(allocator: std.mem.Allocator, bytes: []const u8) Error![]const bson.Pair {
    if (bytes.len > journal.payload_bytes_limit) return error.OutcomeTooLarge;
    if (bytes.len < 5 or get(u32, bytes, 0) != bytes.len) return error.InvalidOutcome;
    return bson.spine(allocator, bytes) catch |err| switch (err) {
        error.OutOfMemory => error.ValidationBudgetExceeded,
        else => error.InvalidOutcome,
    };
}

fn unique_field(pairs: []const bson.Pair, key: []const u8) Error!bson.Value {
    var result: ?bson.Value = null;
    for (pairs) |pair| {
        if (!std.mem.eql(u8, pair.key, key)) continue;
        if (result != null) return error.InvalidOutcome;
        result = pair.value;
    }
    return result orelse error.InvalidOutcome;
}

fn binary(pairs: []const bson.Pair, key: []const u8) Error![]const u8 {
    const value = try unique_field(pairs, key);
    if (value != .binary or value.binary.subtype != 0) return error.InvalidOutcome;
    return value.binary.data;
}

fn name(bytes: []const u8, max: usize) Error!void {
    if (bytes.len == 0 or bytes.len > max or std.mem.indexOfScalar(u8, bytes, 0) != null) {
        return error.InvalidOutcome;
    }
}

fn absent(a: []const u8, b: []const u8) Error!void {
    if (a.len != 0 or b.len != 0) return error.InvalidOutcome;
}

fn zero(bytes: []const u8) bool {
    for (bytes) |byte| {
        if (byte != 0) return false;
    }
    return true;
}

fn disjoint(a: []const u8, b: []const u8) Error!void {
    if (a.len == 0 or b.len == 0) return;
    const first = @intFromPtr(a.ptr);
    const second = @intFromPtr(b.ptr);
    if (first < second + b.len and second < first + a.len) return error.AliasedBuffers;
}

fn input_disjoint(input: []const u8, output: []const u8, scratch: []const u8) Error!void {
    if (input.len > journal.payload_bytes_limit) return error.OutcomeTooLarge;
    try disjoint(input, output);
    try disjoint(input, scratch);
}

const Reader = struct {
    bytes: []const u8,
    offset: usize = 0,

    fn take(self: *Reader, len: usize) Error![]const u8 {
        if (len > self.bytes.len - self.offset) return error.InvalidOutcome;
        const bytes = self.bytes[self.offset..][0..len];
        self.offset += len;
        return bytes;
    }
};

const Writer = struct {
    bytes: []u8,
    offset: usize = 0,

    fn take(self: *Writer, len: usize) []u8 {
        assert(len <= self.bytes.len - self.offset);
        const bytes = self.bytes[self.offset..][0..len];
        self.offset += len;
        return bytes;
    }

    fn copy(self: *Writer, bytes: []const u8) void {
        @memcpy(self.take(bytes.len), bytes);
    }
};

fn put(comptime T: type, bytes: []u8, offset: usize, value: T) void {
    std.mem.writeInt(T, bytes[offset..][0..@sizeOf(T)], value, .little);
}

fn get(comptime T: type, bytes: []const u8, offset: usize) T {
    return std.mem.readInt(T, bytes[offset..][0..@sizeOf(T)], .little);
}

const testing = std.testing;
const test_key = "\x0e\x00\x00\x00\x10_id\x00\x01\x00\x00\x00\x00";
const test_post = "\x15\x00\x00\x00\x10_id\x00\x01\x00\x00\x00" ++
    "\x10v\x00\x07\x00\x00\x00\x00";
const test_insert: Operation = .{
    .action = .insert,
    .ns = .{ .db = "d", .coll = "c" },
    .cluster_time = 1,
    .wall_ms = 8,
    .collection_id = @splat(2),
    .key = test_key,
    .post_image = test_post,
};
const test_history: History = .{
    .mode = .retry,
    .session_id = @splat(3),
    .txn_number = 7,
    .last_use_ms = 1234,
};

fn test_doc(pairs: []const bson.Pair) ![]u8 {
    var out: std.ArrayListUnmanaged(u8) = .empty;
    errdefer out.deinit(testing.allocator);
    try bson.write_doc(pairs, testing.allocator, &out);
    return out.toOwnedSlice(testing.allocator);
}

test "outcome matches an independently specified little endian fixture" {
    const golden = "MFOUT001\x01\x00\x01\x00\xb5\x00\x00\x00" ++
        "\x01\x00\x00\x00\x00\x00\x00\x00\x08\x07\x06\x05\x04\x03\x02\x01" ++
        "\xfe\xff\xff\xff\xff\xff\xff\xff" ++ @as([24]u8, @splat(0)) ++
        "\x01\x00\x00\x00\x75\x00\x00\x00" ++ @as([16]u8, @splat(2)) ++
        @as([16]u8, @splat(0)) ++ "\x01\x00\x01\x00\x00\x00\x00\x00" ++
        "\x0e\x00\x00\x00\x15\x00\x00\x00" ++ @as([8]u8, @splat(0)) ++
        "\x01\x00\x00\x00\x00\x00\x00\x00\x08\x00\x00\x00\x00\x00\x00\x00" ++
        "dc" ++ test_key ++ test_post;
    var output: [1024]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const encoded = try encode(&output, &scratch, .{
        .cluster_time = 0x0102030405060708,
        .wall_ms = -2,
        .operations = &.{test_insert},
    });
    try testing.expectEqualSlices(u8, golden, encoded);
    const view = try open(.outcome, golden, &scratch);
    try testing.expectEqual(@as(u64, 0x0102030405060708), view.cluster_time);
    try testing.expectEqual(@as(i64, -2), view.wall_ms);
    var operations = view.operations();
    try testing.expectEqualDeep(test_insert, (try operations.next()).?);
    try testing.expect(try operations.next() == null);
}

test "outcome preserves document catalog security events and exact retry results" {
    const description = try test_doc(&.{
        .{ .key = "updatedFields", .value = .{ .doc = &.{.{
            .key = "v",
            .value = .{ .int32 = 7 },
        }} } },
        .{ .key = "removedFields", .value = .{ .array = &.{} } },
        .{ .key = "truncatedArrays", .value = .{ .array = &.{} } },
    });
    defer testing.allocator.free(description);
    const index_spec = try test_doc(&.{
        .{ .key = "name", .value = .{ .string = "v_1" } },
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "v", .value = .{ .int32 = 1 } }} } },
    });
    defer testing.allocator.free(index_spec);
    const index_name = try test_doc(&.{.{ .key = "name", .value = .{ .string = "v_1" } }});
    defer testing.allocator.free(index_name);
    const roles = try test_doc(&.{.{ .key = "roles", .value = .{ .array = &.{.{ .doc = &.{
        .{ .key = "role", .value = .{ .string = "readWrite" } },
        .{ .key = "db", .value = .{ .string = "d" } },
    } }} } }});
    defer testing.allocator.free(roles);
    const credential = try test_doc(&.{
        .{ .key = "iterations", .value = .{ .int32 = 15000 } },
        .{ .key = "salt", .value = .{ .binary = .{ .subtype = 0, .data = "salt" } } },
        .{ .key = "storedKey", .value = .{ .binary = .{
            .subtype = 0,
            .data = &@as([32]u8, @splat(4)),
        } } },
        .{ .key = "serverKey", .value = .{ .binary = .{
            .subtype = 0,
            .data = &@as([32]u8, @splat(5)),
        } } },
        .{ .key = "roles", .value = .{ .binary = .{ .subtype = 0, .data = roles } } },
    });
    defer testing.allocator.free(credential);
    try test_all_actions(description, index_spec, index_name, credential);
}

fn test_all_actions(desc: []const u8, spec: []const u8, ix: []const u8, user: []const u8) !void {
    var operations: [12]Operation = @splat(test_insert);
    const actions = std.enums.values(Action);
    for (&operations, actions) |*op, action| {
        op.action = action;
        if (action == .update) op.detail = desc;
        if (action == .delete) op.post_image = "";
        if (@backingInt(action) < @backingInt(Action.create_collection)) continue;
        op.key = "";
        op.post_image = "";
        switch (action) {
            .create_collection => op.detail = "\x05\x00\x00\x00\x00",
            .create_index => op.detail = spec,
            .drop_index => op.detail = ix,
            .rename_collection => {
                op.to = .{ .db = "other", .coll = "destination" };
                op.replaced_id = @splat(6);
            },
            .drop_database => {
                op.ns.coll = "";
                op.collection_id = @splat(0);
            },
            .user_upsert, .user_drop => {
                op.ns = .{ .db = "admin", .coll = "user" };
                op.collection_id = @splat(0);
                if (action == .user_upsert) op.detail = user;
            },
            else => {},
        }
    }
    const statements = [_]session.Session.Recorded{
        .{ .stmt_id = 3, .outcome = .{ .n = 1, .doc = test_key } },
        .{ .stmt_id = 9, .outcome = .{ .n = 1, .n_modified = 1, .doc = test_post } },
    };
    var output: [8192]u8 = undefined;
    var scratch: [16384]u8 = undefined;
    const bytes = try encode(&output, &scratch, .{
        .cluster_time = 99,
        .wall_ms = 1234,
        .operations = &operations,
        .history = test_history,
        .statements = &statements,
    });
    const view = try open(.outcome, bytes, &scratch);
    try testing.expectEqualDeep(test_history, view.history.?);
    var ops = view.operations();
    for (operations) |expected| try testing.expectEqualDeep(expected, (try ops.next()).?);
    try testing.expect(try ops.next() == null);
    var results = view.statements();
    for (statements) |expected| try testing.expectEqualDeep(expected, (try results.next()).?);
    try testing.expect(try results.next() == null);
}

test "outcome read only transactions and zero effect retries still preserve completion" {
    const reply = try test_doc(&.{.{ .key = "ok", .value = .{ .int32 = 1 } }});
    defer testing.allocator.free(reply);
    var output: [1024]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    var history = test_history;
    history.mode = .transaction;
    history.commit_reply = reply;
    const bytes = try encode(&output, &scratch, .{
        .kind = .transaction,
        .cluster_time = 1,
        .wall_ms = 9,
        .operations = &.{},
        .history = history,
    });
    const view = try open(.transaction, bytes, &scratch);
    try testing.expectEqualDeep(history, view.history.?);
    try testing.expectEqual(@as(u32, 0), view.operation_count);
    const retry = try encode(&output, &scratch, .{
        .cluster_time = 2,
        .wall_ms = 10,
        .operations = &.{},
        .history = test_history,
        .statements = &.{.{ .stmt_id = 0, .outcome = .{} }},
    });
    const retry_view = try open(.outcome, retry, &scratch);
    var statements = retry_view.statements();
    try testing.expectEqual(@as(u32, 0), (try statements.next()).?.outcome.n);
}

const VisitCheck = struct {
    count: u32 = 0,

    fn apply(context: *anyopaque, _: View) !void {
        const self: *@This() = @ptrCast(@alignCast(context));
        self.count += 1;
    }
};

test "outcome validates the final retry record before any callback" {
    var output: [1024]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const bytes = try encode(&output, &scratch, .{
        .cluster_time = 1,
        .wall_ms = 9,
        .operations = &.{ test_insert, test_insert },
        .history = test_history,
        .statements = &.{.{ .stmt_id = 0, .outcome = .{ .n = 1, .doc = test_post } }},
    });
    var check: VisitCheck = .{};
    const entry: journal.Entry = .{
        .position = .{ .index = 1, .term = 1 },
        .kind = .outcome,
        .payload = bytes,
        .checksum = 0,
    };
    output[bytes.len - 1] = 0x42;
    try testing.expectError(error.InvalidOutcome, visit(entry, &scratch, &check, VisitCheck.apply));
    try testing.expectEqual(@as(u32, 0), check.count);
    output[bytes.len - 1] = 0;
    try visit(entry, &scratch, &check, VisitCheck.apply);
    try testing.expectEqual(@as(u32, 1), check.count);
}

test "outcome rejects every cut trailing bytes unknown versions kinds and reserved fields" {
    var output: [1024]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const bytes = try encode(&output, &scratch, .{
        .cluster_time = 1,
        .wall_ms = 9,
        .operations = &.{test_insert},
    });
    for (0..bytes.len) |cut| {
        try testing.expectError(error.InvalidOutcome, open(.outcome, bytes[0..cut], &scratch));
    }
    try testing.expectError(error.InvalidOutcome, open(.transaction, bytes, &scratch));
    const offsets = [_]usize{ 0, 10, 11, 12, 16, 20, 40, 63, 64, 65, 68, 124, 125 };
    for (offsets) |offset| {
        const saved = output[offset];
        output[offset] = 0xff;
        try testing.expectError(error.InvalidOutcome, open(.outcome, bytes, &scratch));
        output[offset] = saved;
    }
    output[8] = 2;
    try testing.expect((try open(.outcome, bytes, &scratch)).explicit_retirement);
    output[8] = 3;
    try testing.expectError(error.UnsupportedOutcomeVersion, open(.outcome, bytes, &scratch));
    output[8] = 1;
    put(u64, &output, 24, 0);
    try testing.expectError(error.InvalidOutcome, open(.outcome, bytes, &scratch));
    put(u64, &output, 24, 1);
    output[bytes.len] = 0;
    put(u32, &output, 12, @intCast(bytes.len + 1));
    const with_trailing_byte = output[0 .. bytes.len + 1];
    try testing.expectError(error.InvalidOutcome, open(.outcome, with_trailing_byte, &scratch));
}

test "outcome invalid final operation and insufficient buffers leave output untouched" {
    var output: [1024]u8 = @splat(0xa5);
    var scratch: [4096]u8 = undefined;
    var invalid = test_insert;
    var wrong_key = test_key.*;
    wrong_key[9] = 2;
    invalid.key = &wrong_key;
    const batch: Batch = .{ .cluster_time = 1, .wall_ms = 9, .operations = &.{test_insert} };
    var bad = batch;
    bad.operations = &.{ test_insert, invalid };
    try testing.expectError(error.InvalidOutcome, encode(&output, &scratch, bad));
    try testing.expectEqualSlices(u8, &@as([1024]u8, @splat(0xa5)), &output);
    try testing.expectError(error.BufferTooSmall, encode(output[0..180], &scratch, batch));
    try testing.expectEqualSlices(u8, &@as([1024]u8, @splat(0xa5)), &output);
    var tiny: [1]u8 = undefined;
    try testing.expectError(error.ValidationBudgetExceeded, encode(&output, &tiny, batch));
    try testing.expectEqualSlices(u8, &@as([1024]u8, @splat(0xa5)), &output);
}

test "outcome transaction kind requires its committed history and matching reply" {
    var output: [1024]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    var batch: Batch = .{
        .kind = .transaction,
        .cluster_time = 1,
        .wall_ms = 9,
        .operations = &.{test_insert},
    };
    try testing.expectError(error.InvalidOutcome, encode(&output, &scratch, batch));
    batch.history = test_history;
    try testing.expectError(error.InvalidOutcome, encode(&output, &scratch, batch));
    batch.history.?.mode = .transaction;
    const reply = try test_doc(&.{.{ .key = "ok", .value = .{ .int32 = 0 } }});
    defer testing.allocator.free(reply);
    batch.history.?.commit_reply = reply;
    try testing.expectError(error.InvalidOutcome, encode(&output, &scratch, batch));
}

test "outcome retry history must be complete sorted unique and counted truthfully" {
    var output: [1024]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    var statements = [_]session.Session.Recorded{
        .{ .stmt_id = 1, .outcome = .{ .n = 1 } },
        .{ .stmt_id = 2, .outcome = .{ .n = 1 } },
    };
    const batch: Batch = .{
        .cluster_time = 1,
        .wall_ms = 9,
        .operations = &.{test_insert},
        .history = test_history,
        .statements = &statements,
    };
    statements[1].stmt_id = 1;
    try testing.expectError(error.InvalidOutcome, encode(&output, &scratch, batch));
    statements[1].stmt_id = 0;
    try testing.expectError(error.InvalidOutcome, encode(&output, &scratch, batch));
    statements[1].stmt_id = 2;
    statements[1].outcome.incomplete = true;
    try testing.expectError(error.IncompleteRetryHistory, encode(&output, &scratch, batch));
    statements[1].outcome.incomplete = false;
    statements[1].outcome.n_modified = 2;
    try testing.expectError(error.InvalidOutcome, encode(&output, &scratch, batch));
    statements[1].outcome.n_modified = 1;
    const bytes = try encode(&output, &scratch, batch);
    _ = try open(.outcome, bytes, &scratch);
}

test "outcome alias preflight precedes scratch writes including later input and typed arrays" {
    var output: [1024]u8 = undefined;
    var scratch: [4096]u8 = @splat(0x5a);
    @memcpy(scratch[0..test_key.len], test_key);
    var later = test_insert;
    later.key = scratch[0..test_key.len];
    try testing.expectError(error.AliasedBuffers, encode(&output, &scratch, .{
        .cluster_time = 1,
        .wall_ms = 9,
        .operations = &.{ test_insert, later },
    }));
    try testing.expectEqualSlices(u8, test_key, scratch[0..test_key.len]);
    var operations = [_]Operation{test_insert};
    try testing.expectError(error.AliasedBuffers, encode(
        std.mem.sliceAsBytes(&operations),
        &scratch,
        .{ .cluster_time = 1, .wall_ms = 9, .operations = &operations },
    ));
    const bytes = try encode(&output, &scratch, .{
        .cluster_time = 1,
        .wall_ms = 9,
        .operations = &.{test_insert},
    });
    try testing.expectError(error.AliasedBuffers, open(.outcome, bytes, output[32..]));
}

test "outcome validation scratch is reused for every operation" {
    const operations: [100]Operation = @splat(test_insert);
    var output: [16384]u8 = undefined;
    var scratch: [2048]u8 = undefined;
    const bytes = try encode(&output, &scratch, .{
        .cluster_time = 1,
        .wall_ms = 9,
        .operations = &operations,
    });
    const view = try open(.outcome, bytes, &scratch);
    try testing.expectEqual(@as(u32, 100), view.operation_count);
}

test "outcome action fields identities and update descriptions cannot be interchanged" {
    var output: [1024]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const variants = [_]Operation{
        .{ .action = .insert, .ns = test_insert.ns, .key = test_key, .post_image = test_post },
        .{
            .action = .update,
            .ns = test_insert.ns,
            .collection_id = @splat(2),
            .key = test_key,
            .post_image = test_post,
        },
        .{
            .action = .delete,
            .ns = test_insert.ns,
            .collection_id = @splat(2),
            .key = test_key,
            .post_image = test_post,
        },
        .{
            .action = .rename_collection,
            .ns = test_insert.ns,
            .collection_id = @splat(2),
            .to = .{ .db = "d", .coll = "c" },
        },
        .{
            .action = .rename_collection,
            .ns = test_insert.ns,
            .collection_id = @splat(2),
            .to = .{ .db = "d", .coll = "other" },
            .replaced_id = @splat(2),
        },
        .{
            .action = .drop_database,
            .ns = .{ .db = "d", .coll = "" },
            .collection_id = @splat(2),
        },
        .{
            .action = .create_index,
            .ns = test_insert.ns,
            .collection_id = @splat(2),
            .detail = "\x05\x00\x00\x00\x00",
        },
    };
    for (variants) |operation| {
        var stamped = operation;
        stamped.cluster_time = 1;
        try testing.expectError(error.InvalidOutcome, encode(&output, &scratch, .{
            .cluster_time = 1,
            .wall_ms = 9,
            .operations = &.{stamped},
        }));
    }
}

fn test_credential(role: []const u8, duplicate: bool, salt: []const u8) ![]u8 {
    const value: bson.Value = .{ .doc = &.{
        .{ .key = "role", .value = .{ .string = role } },
        .{ .key = "db", .value = .{ .string = "d" } },
    } };
    const grants = [_]bson.Value{ value, value };
    const count: usize = if (duplicate) 2 else 1;
    const roles = try test_doc(&.{.{ .key = "roles", .value = .{ .array = grants[0..count] } }});
    defer testing.allocator.free(roles);
    return test_doc(&.{
        .{ .key = "iterations", .value = .{ .int32 = 15000 } },
        .{ .key = "salt", .value = .{ .binary = .{ .subtype = 0, .data = salt } } },
        .{ .key = "storedKey", .value = .{ .binary = .{
            .subtype = 0,
            .data = &@as([32]u8, @splat(4)),
        } } },
        .{ .key = "serverKey", .value = .{ .binary = .{
            .subtype = 0,
            .data = &@as([32]u8, @splat(5)),
        } } },
        .{ .key = "roles", .value = .{ .binary = .{ .subtype = 0, .data = roles } } },
    });
}

test "outcome credentials reject unsupported duplicate grants and oversized salts" {
    var output: [2048]u8 = undefined;
    var scratch: [8192]u8 = undefined;
    const variants = [_]struct { role: []const u8, duplicate: bool, salt: []const u8 }{
        .{ .role = "dbOwner", .duplicate = false, .salt = "salt" },
        .{ .role = "read", .duplicate = true, .salt = "salt" },
        .{ .role = "root", .duplicate = false, .salt = "salt" },
        .{ .role = "read", .duplicate = false, .salt = &@as([29]u8, @splat(1)) },
        .{ .role = "read", .duplicate = false, .salt = "" },
    };
    for (variants) |variant| {
        const credential = try test_credential(variant.role, variant.duplicate, variant.salt);
        defer testing.allocator.free(credential);
        try testing.expectError(error.InvalidOutcome, encode(&output, &scratch, .{
            .cluster_time = 1,
            .wall_ms = 9,
            .operations = &.{.{
                .action = .user_upsert,
                .ns = .{ .db = "admin", .coll = "user" },
                .cluster_time = 1,
                .detail = credential,
            }},
        }));
    }
}

test "outcome preserves individual operation stamps and refuses times ahead of the envelope" {
    var output: [1024]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    var operations = [_]Operation{ test_insert, test_insert };
    operations[0].cluster_time = 5;
    operations[0].wall_ms = -10;
    operations[1].cluster_time = 7;
    operations[1].wall_ms = 99;
    const batch: Batch = .{
        .cluster_time = 7,
        .wall_ms = 55,
        .operations = &operations,
    };
    const bytes = try encode(&output, &scratch, batch);
    const view = try open(.outcome, bytes, &scratch);
    var iterator = view.operations();
    for (operations) |expected| try testing.expectEqualDeep(expected, (try iterator.next()).?);
    operations[1].cluster_time = 8;
    try testing.expectError(error.InvalidOutcome, encode(&output, &scratch, batch));
    operations[1].cluster_time = 0;
    try testing.expectError(error.InvalidOutcome, encode(&output, &scratch, batch));
}
