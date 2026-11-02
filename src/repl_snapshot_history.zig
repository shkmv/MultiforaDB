//! Portable session rows for immutable snapshots. A row and each of its
//! statements occupy separate bounded frames, preserving exact or incomplete
//! replies without requiring a buffer as large as the whole history table.
const std = @import("std");
const archive = @import("repl_snapshot.zig");
const session = @import("session.zig");
const bson = @import("bson.zig");
const header_len = 48;

pub fn write(
    table: *session.Table,
    io: std.Io,
    writer: *archive.Writer,
    buffer: []u8,
) !void {
    try table.mutex.lock(io);
    defer table.mutex.unlock(io);
    for (table.rows()) |row| {
        if (row.busy or row.txn_state == .open) return error.ActiveSessionsUnsupported;
        const reply = row.commit_reply();
        if ((row.txn_state == .committed) != (reply.len != 0)) return error.InvalidCommitReply;
        if (row.count() > table.budget_bytes / session.statement_bytes) {
            return error.InvalidSnapshotHistory;
        }
        var doc_bytes = reply.len;
        for (0..row.count()) |index| doc_bytes += row.at(index).outcome.doc.len;
        const bytes = try take(buffer, reply.len);
        put(u32, bytes, 0, 0);
        put(u32, bytes, 4, std.math.cast(u32, row.count()) orelse
            return error.InvalidSnapshotHistory);
        @memcpy(bytes[8..24], &row.id);
        put(i64, bytes, 24, row.txn_number);
        put(i64, bytes, 32, row.last_use_ms);
        put(u32, bytes, 40, @intCast(reply.len));
        put(u32, bytes, 44, std.math.cast(u32, doc_bytes) orelse
            return error.InvalidSnapshotHistory);
        @memcpy(bytes[header_len..], reply);
        try writer.append(.session, bytes);
        for (0..row.count()) |index| try write_statement(writer, buffer, row, row.at(index));
    }
}

fn write_statement(
    writer: *archive.Writer,
    buffer: []u8,
    row: *const session.Session,
    statement: session.Session.Recorded,
) !void {
    const bytes = try take(buffer, statement.outcome.doc.len);
    put(u32, bytes, 0, 1);
    put(i32, bytes, 4, statement.stmt_id);
    @memcpy(bytes[8..24], &row.id);
    put(i64, bytes, 24, row.txn_number);
    put(u32, bytes, 32, statement.outcome.n);
    put(u32, bytes, 36, statement.outcome.n_modified);
    put(u32, bytes, 40, @intCast(statement.outcome.doc.len));
    bytes[44] = @intFromBool(statement.outcome.incomplete);
    @memcpy(bytes[header_len..], statement.outcome.doc);
    try writer.append(.session, bytes);
}

fn take(buffer: []u8, len: usize) ![]u8 {
    if (buffer.len < header_len or len > buffer.len - header_len) {
        return error.SnapshotBufferTooSmall;
    }
    const bytes = buffer[0 .. header_len + len];
    @memset(bytes[0..header_len], 0);
    return bytes;
}

pub const Decoder = struct {
    id: ?session.Id = null,
    txn: i64 = 0,
    last_use_ms: i64 = 0,
    remaining: u32 = 0,
    doc_bytes_remaining: u32 = 0,
    previous_stmt: ?i32 = null,

    pub fn apply(
        self: *Decoder,
        table: *session.Table,
        io: std.Io,
        bytes: []const u8,
    ) !void {
        if (bytes.len < header_len or bytes.len - header_len != get(u32, bytes, 40)) {
            return error.InvalidSnapshotHistory;
        }
        switch (get(u32, bytes, 0)) {
            0 => try self.row(table, io, bytes),
            1 => try self.statement(table, io, bytes),
            else => return error.InvalidSnapshotHistory,
        }
    }

    pub fn finish(self: *const Decoder) !void {
        if (self.remaining != 0 or self.doc_bytes_remaining != 0) {
            return error.InvalidSnapshotHistory;
        }
    }

    fn row(self: *Decoder, table: *session.Table, io: std.Io, bytes: []const u8) !void {
        try self.finish();
        const id: session.Id = bytes[8..24].*;
        if (table.map.contains(id)) return error.InvalidSnapshotHistory;
        const count = get(u32, bytes, 4);
        const doc_bytes = get(u32, bytes, 44);
        if (@as(u64, count) * session.statement_bytes + doc_bytes > table.budget_bytes) {
            return error.InvalidSnapshotHistory;
        }
        const reply = bytes[header_len..];
        if (doc_bytes < reply.len or (reply.len != 0 and get(i64, bytes, 24) < 0)) {
            return error.InvalidSnapshotHistory;
        }
        if (reply.len != 0) try validate_reply(table.gpa, reply, true);
        self.id = id;
        self.txn = get(i64, bytes, 24);
        self.last_use_ms = get(i64, bytes, 32);
        self.remaining = count;
        self.doc_bytes_remaining = doc_bytes - @as(u32, @intCast(reply.len));
        self.previous_stmt = null;
        try table.reserve_restore(io, id, self.txn, self.last_use_ms, count, doc_bytes);
        if (reply.len != 0) {
            try table.restore_committed(io, id, self.txn, self.last_use_ms, reply);
        }
        table.mark_canonical(io, id);
    }

    fn statement(self: *Decoder, table: *session.Table, io: std.Io, bytes: []const u8) !void {
        const id = self.id orelse return error.InvalidSnapshotHistory;
        if (self.remaining == 0 or !std.mem.eql(u8, bytes[8..24], &id) or
            get(i64, bytes, 24) != self.txn or bytes[44] > 1 or
            !std.mem.allEqual(u8, bytes[45..48], 0))
        {
            return error.InvalidSnapshotHistory;
        }
        const stmt_id = get(i32, bytes, 4);
        if (self.previous_stmt) |previous| {
            if (stmt_id <= previous) return error.InvalidSnapshotHistory;
        }
        const n = get(u32, bytes, 32);
        const modified = get(u32, bytes, 36);
        if (modified > n) return error.InvalidSnapshotHistory;
        const doc = bytes[header_len..];
        if (doc.len > self.doc_bytes_remaining) return error.InvalidSnapshotHistory;
        if (doc.len != 0) try validate_reply(table.gpa, doc, false);
        try table.restore(io, id, self.txn, self.last_use_ms, &.{.{
            .stmt_id = stmt_id,
            .outcome = .{
                .n = n,
                .n_modified = modified,
                .doc = doc,
                .incomplete = bytes[44] == 1,
            },
        }});
        self.previous_stmt = stmt_id;
        self.remaining -= 1;
        self.doc_bytes_remaining -= @intCast(doc.len);
    }
};

fn validate_reply(gpa: std.mem.Allocator, bytes: []const u8, committed: bool) !void {
    if (bytes.len < 5 or get(u32, bytes, 0) != bytes.len) return error.InvalidSnapshotHistory;
    var doc = try bson.Document.parse(gpa, bytes);
    defer doc.deinit();
    if (committed) {
        const ok = doc.get("ok") orelse return error.InvalidCommitReply;
        if (!ok.is_number() or ok.as_f128() != 1) return error.InvalidCommitReply;
    }
}

fn put(comptime T: type, bytes: []u8, offset: usize, value: T) void {
    std.mem.writeInt(T, bytes[offset..][0..@sizeOf(T)], value, .little);
}

fn get(comptime T: type, bytes: []const u8, offset: usize) T {
    return std.mem.readInt(T, bytes[offset..][0..@sizeOf(T)], .little);
}
