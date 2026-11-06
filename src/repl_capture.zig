//! The leader's resolved outcome for one write command, collected by the Engine
//! instead of WAL records while the cluster write gate is held. See
//! docs/P4_CLUSTER_DESIGN_REVIEW.md §3. Owns every byte it records, so the
//! command's own buffers may be freed before the outcome is journaled.
const std = @import("std");
const journal = @import("repl_journal.zig");
const outcome = @import("repl_outcome.zig");
const session = @import("session.zig");
const assert = @import("assert.zig").assert;

/// Flush a non-transaction outcome before it can outgrow one journal frame. Half
/// the frame leaves room for the envelope, history and statement replies.
pub const flush_bytes = journal.payload_bytes_limit / 2;

/// What the cluster does with a full capture: journal it and its redo record.
pub const Sink = struct {
    context: *anyopaque,
    flush: *const fn (*anyopaque, *Capture) anyerror!void,
};

pub const Capture = struct {
    arena: std.heap.ArenaAllocator,
    operations: std.ArrayListUnmanaged(outcome.Operation) = .empty,
    statements: std.ArrayListUnmanaged(session.Session.Recorded) = .empty,
    history: ?outcome.History = null,
    kind: journal.Kind = .outcome,
    /// Encoded-size estimate: operation headers plus every variable field.
    bytes: usize = 0,
    sink: Sink,
    /// Members emitting durable leases/retirements retain epochs until one of
    /// those decisions. Reset keeps this writer policy across command flushes.
    explicit_retirement: bool = false,
    /// The retryable command whose operations are being captured. A flush
    /// journals its completed statements with their operations: a retryable
    /// statement is one document write, so a flush falls between statements,
    /// and a leader lost between two flushes must not leave a successor that
    /// re-executes the first part on a retry. Survives `reset`; `end_write`
    /// clears it.
    pending: ?Pending = null,

    pub const Pending = struct {
        id: session.Id,
        txn: i64,
        last_use_ms: i64,
        fresh: *std.ArrayListUnmanaged(session.Session.Recorded),
    };

    pub fn init(gpa: std.mem.Allocator, sink: Sink) Capture {
        return .{ .arena = std.heap.ArenaAllocator.init(gpa), .sink = sink };
    }

    pub fn deinit(self: *Capture) void {
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn empty(self: *const Capture) bool {
        return self.operations.items.len == 0 and self.history == null;
    }

    /// Forget everything recorded, keeping the arena's pages.
    pub fn reset(self: *Capture) void {
        _ = self.arena.reset(.retain_capacity);
        self.operations = .empty;
        self.statements = .empty;
        self.history = null;
        self.kind = .outcome;
        self.bytes = 0;
    }

    /// Record one resolved operation, copying its bytes. A plain outcome that
    /// would pass `flush_bytes` is journaled first; a transaction never splits.
    pub fn add(self: *Capture, operation: outcome.Operation) !void {
        const size = outcome.operation_header_len + operation.ns.db.len + operation.ns.coll.len +
            operation.to.db.len + operation.to.coll.len + operation.key.len +
            operation.post_image.len + operation.detail.len;
        if (self.kind == .outcome and self.operations.items.len > 0 and
            self.bytes + size > flush_bytes)
        {
            if (self.pending) |pending| if (pending.fresh.items.len > 0) {
                try self.record_retry(pending.id, pending.txn, pending.last_use_ms, pending.fresh.items);
                pending.fresh.clearRetainingCapacity();
            };
            try self.sink.flush(self.sink.context, self);
            assert(self.empty());
        }
        if (self.operations.items.len >= outcome.count_max) return error.OutcomeTooLarge;
        const a = self.arena.allocator();
        var copy = operation;
        copy.ns = .{ .db = try a.dupe(u8, operation.ns.db), .coll = try a.dupe(u8, operation.ns.coll) };
        copy.to = .{ .db = try a.dupe(u8, operation.to.db), .coll = try a.dupe(u8, operation.to.coll) };
        copy.key = try a.dupe(u8, operation.key);
        copy.post_image = try a.dupe(u8, operation.post_image);
        copy.detail = try a.dupe(u8, operation.detail);
        try self.operations.append(a, copy);
        self.bytes += size;
    }

    /// A retryable write's statements, which travel with the operations they
    /// describe and are restored together on every member.
    pub fn record_retry(
        self: *Capture,
        id: session.Id,
        txn: i64,
        last_use_ms: i64,
        statements: []const session.Session.Recorded,
    ) !void {
        assert(self.history == null);
        const a = self.arena.allocator();
        try self.statements.ensureUnusedCapacity(a, statements.len);
        for (statements) |statement| {
            var copy = statement;
            copy.outcome.doc = try a.dupe(u8, statement.outcome.doc);
            self.statements.appendAssumeCapacity(copy);
            self.bytes += outcome.statement_header_len + statement.outcome.doc.len;
        }
        self.history = .{ .mode = .retry, .session_id = id, .txn_number = txn, .last_use_ms = last_use_ms };
    }

    /// A committed transaction: every operation it applied, and the reply a
    /// repeated `commitTransaction` must answer on any member.
    pub fn record_commit(
        self: *Capture,
        id: session.Id,
        txn: i64,
        last_use_ms: i64,
        reply: []const u8,
    ) !void {
        assert(self.history == null);
        self.kind = .transaction;
        self.history = .{
            .mode = .transaction,
            .session_id = id,
            .txn_number = txn,
            .last_use_ms = last_use_ms,
            .commit_reply = try self.arena.allocator().dupe(u8, reply),
        };
        self.bytes += reply.len;
    }

    pub fn batch(self: *const Capture, cluster_time: u64, wall_ms: i64) outcome.Batch {
        return .{
            .kind = self.kind,
            .cluster_time = cluster_time,
            .wall_ms = wall_ms,
            .operations = self.operations.items,
            .history = self.history,
            .statements = self.statements.items,
            .explicit_retirement = self.explicit_retirement,
        };
    }
};

const testing = std.testing;

const FlushLog = struct {
    histories: u32 = 0,
    statements: [8]i32 = undefined,
    count: u32 = 0,

    fn flush(context: *anyopaque, capture: *Capture) anyerror!void {
        const self: *FlushLog = @ptrCast(@alignCast(context));
        if (capture.history) |history| {
            try testing.expectEqual(@as(i64, 7), history.txn_number);
            self.histories += 1;
        }
        for (capture.statements.items) |statement| {
            self.statements[self.count] = statement.stmt_id;
            self.count += 1;
        }
        capture.reset();
    }
};

test "capture flush journals the retryable statements completed before it" {
    var log: FlushLog = .{};
    var capture = Capture.init(testing.allocator, .{ .context = &log, .flush = FlushLog.flush });
    defer capture.deinit();
    var fresh: std.ArrayListUnmanaged(session.Session.Recorded) = .empty;
    defer fresh.deinit(testing.allocator);
    capture.pending = .{ .id = @splat(4), .txn = 7, .last_use_ms = 1, .fresh = &fresh };
    const image = try testing.allocator.alloc(u8, flush_bytes / 3);
    defer testing.allocator.free(image);
    @memset(image, 0);
    const operation: outcome.Operation = .{
        .action = .insert,
        .ns = .{ .db = "d", .coll = "c" },
        .post_image = image,
    };
    for (0..3) |stmt| {
        try capture.add(operation);
        try fresh.append(testing.allocator, .{ .stmt_id = @intCast(stmt), .outcome = .{ .n = 1 } });
    }
    // The third operation flushed the first two with statements 0 and 1.
    try testing.expectEqual(@as(u32, 1), log.histories);
    try testing.expectEqualSlices(i32, &.{ 0, 1 }, log.statements[0..log.count]);
    try testing.expectEqual(@as(usize, 1), fresh.items.len);
    try testing.expectEqual(@as(i32, 2), fresh.items[0].stmt_id);
    try testing.expect(capture.history == null);
}
