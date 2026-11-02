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
