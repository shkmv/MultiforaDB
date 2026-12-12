//! Prepare a multi-document command under the exclusive catalog lock, then persist it whole.
const std = @import("std");
const bson = @import("bson.zig");
const db = @import("db.zig");
const storage = @import("storage.zig");
const outcome = @import("repl_outcome.zig");
const prepare = @import("repl_prepare.zig");
const repl = @import("repl_node.zig");
const session = @import("session.zig");

const Namespace = outcome.Namespace;
const Operation = outcome.Operation;
const empty_doc = &[_]u8{ 5, 0, 0, 0, 0 };

pub const Batch = struct {
    engine: *db.Engine,
    arena: std.mem.Allocator,
    node: ?*repl.Node,
    ops: std.ArrayListUnmanaged(Operation) = .empty,
    replaced: ?struct { ns: Namespace, old: *db.Collection } = null,
    created: std.ArrayListUnmanaged(Namespace) = .empty,
    databases: std.ArrayListUnmanaged([]const u8) = .empty,

    pub fn rollback(self: *Batch) void {
        if (self.replaced) |r| self.engine.restore_replacement(r.ns.db, r.ns.coll, r.old);
        for (self.created.items) |ns| self.engine.unstage_collection(ns.db, ns.coll);
        for (self.databases.items) |name| self.engine.unstage_empty_db(name);
    }

    fn collection(self: *Batch, ns: Namespace) !*db.Collection {
        if (self.engine.get_collection(ns.db, ns.coll)) |coll| return coll;
        try self.created.ensureUnusedCapacity(self.arena, 1);
        if (!self.engine.dbs.contains(ns.db)) try self.databases.append(self.arena, ns.db);
        const coll = try self.engine.stage_collection(ns.db, ns.coll);
        self.created.appendAssumeCapacity(ns);
        try self.add(.{ .action = .create_collection, .ns = ns, .detail = empty_doc }, coll);
        return coll;
    }

    fn add(self: *Batch, operation: Operation, coll: *db.Collection) !void {
        var op = operation;
        op.collection_id = coll.uuid orelse @splat(0);
        op.wall_ms = std.Io.Timestamp.now(self.engine.io, .real).toMilliseconds();
        const seconds: u32 = @intCast(@max(0, @divFloor(op.wall_ms, 1000)));
        op.cluster_time = self.engine.clock.tick(self.engine.io, seconds);
        try self.ops.append(self.arena, op);
    }

    pub fn transaction(self: *Batch, s: *session.Session) !void {
        var iter = s.txn_iter();
        while (iter.next()) |entry| {
            const ns: Namespace = .{ .db = entry.db, .coll = entry.coll };
            const coll = try self.collection(ns);
            switch (entry.op) {
                .create => {},
                .create_index => {
                    var staged = false;
                    for (self.created.items) |new| {
                        if (std.mem.eql(u8, new.db, ns.db) and
                            std.mem.eql(u8, new.coll, ns.coll)) staged = true;
                    }
                    if (!staged) return error.WriteConflict;
                    var spec = try bson.Document.parse(self.arena, entry.doc);
                    defer spec.deinit();
                    if (self.node != null) {
                        try @import("repl_recovery.zig").check_index_options(self.arena, entry.doc);
                    }
                    try self.engine.stage_index(coll, &spec);
                    try self.add(.{ .action = .create_index, .ns = ns, .detail = entry.doc }, coll);
                },
                .insert, .replace, .remove => {
                    const action: outcome.Action = switch (entry.op) {
                        .insert => .insert,
                        .replace => .replace,
                        .remove => .delete,
                        else => unreachable,
                    };
                    const key = if (action == .delete)
                        entry.doc
                    else
                        try id_document(self.arena, entry.doc);
                    try self.add(.{
                        .action = action,
                        .ns = ns,
                        .key = key,
                        .post_image = if (action == .delete) "" else entry.doc,
                    }, coll);
                },
            }
        }
    }

    pub fn output(self: *Batch, ns: Namespace, documents: []const []const u8) !void {
        if (self.engine.get_collection(ns.db, ns.coll)) |old| {
            try self.add(.{ .action = .drop_collection, .ns = ns }, old);
            const replaced = try self.engine.stage_replacement(ns.db, ns.coll);
            self.replaced = .{ .ns = ns, .old = replaced };
            const fresh = self.engine.get_collection(ns.db, ns.coll).?;
            try self.add(.{ .action = .create_collection, .ns = ns, .detail = empty_doc }, fresh);
            for (old.indexes.items) |ix| {
                var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
                try ix.spec_pairs(self.arena, &pairs);
                const spec: bson.Document = .{ .pairs = pairs.items, .arena = undefined };
                try self.engine.stage_index(fresh, &spec);
                var bytes: std.ArrayListUnmanaged(u8) = .empty;
                try bson.write_doc(pairs.items, self.arena, &bytes);
                try self.add(.{ .action = .create_index, .ns = ns, .detail = bytes.items }, fresh);
            }
        }
        const coll = try self.collection(ns);
        for (documents) |bytes| {
            try self.add(.{
                .action = .insert,
                .ns = ns,
                .key = try id_document(self.arena, bytes),
                .post_image = bytes,
            }, coll);
        }
    }

    pub fn publish(self: *Batch, history: ?outcome.History) !?u64 {
        var plan = try prepare.Plan.local(self.engine, self.ops.items);
        defer plan.deinit();
        const time = self.engine.clock.tick(self.engine.io, @intCast(@divFloor(
            std.Io.Timestamp.now(self.engine.io, .real).toMilliseconds(),
            1000,
        )));
        const anchor = if (self.node) |node|
            try node.persist_prepared(self.ops.items, history, time)
        else blk: {
            if (self.ops.items.len > 0) try self.persist_local();
            break :blk null;
        };
        if (self.replaced) |r| self.engine.publish_replacement(r.ns.db, r.ns.coll, r.old);
        plan.publish();
        if (self.node) |node| {
            node.publish_own(anchor.?, time);
            return anchor.?.position.index;
        }
        return null;
    }

    fn persist_local(self: *Batch) !void {
        const records = try self.arena.alloc(storage.Log.AtomicRecord, self.ops.items.len);
        for (records, self.ops.items) |*record, op| {
            record.* = .{
                .db = op.ns.db,
                .coll = op.ns.coll,
                .kind = switch (op.action) {
                    .drop_collection => storage.record_type_drop_collection,
                    .create_collection => storage.record_type_create_collection,
                    .create_index => storage.record_type_index_create,
                    .insert, .replace => storage.record_type_upsert,
                    .delete => storage.record_type_delete,
                    else => unreachable,
                },
                .doc = switch (op.action) {
                    .insert, .replace => op.post_image,
                    .delete => op.key,
                    .drop_collection => empty_doc,
                    else => op.detail,
                },
            };
        }
        try self.engine.persist_atomic(records);
    }
};

pub fn id_document(arena: std.mem.Allocator, bytes: []const u8) ![]const u8 {
    const id = (try bson.get_at(arena, bytes, "_id")) orelse return error.MissingId;
    var key: std.ArrayListUnmanaged(u8) = .empty;
    try bson.write_doc(&.{.{ .key = "_id", .value = id }}, arena, &key);
    return key.items;
}

fn try_replacement(engine: *db.Engine, bytes: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(engine.gpa);
    defer arena.deinit();
    var batch: Batch = .{ .engine = engine, .node = null, .arena = arena.allocator() };
    errdefer batch.rollback();
    try batch.output(.{ .db = "d", .coll = "c" }, &.{bytes});
    _ = try batch.publish(null);
}

test "replacement restores the old catalog after a failed allocation" {
    const gpa = std.testing.allocator;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const document = [_]u8{ 14, 0, 0, 0, 16, '_', 'i', 'd', 0, 4, 0, 0, 0, 0 };
    var n: usize = 0;
    while (true) : (n += 1) {
        var tmp = try storage.TmpLog.init(gpa);
        defer tmp.deinit(gpa);
        var failing = std.testing.FailingAllocator.init(gpa, .{});
        var engine = try db.Engine.open_single_fiber(failing.allocator(), io, tmp.path);
        defer engine.deinit();
        const old = try engine.get_or_create_collection("d", "c");
        failing.fail_index = failing.alloc_index + n;
        const result = try_replacement(&engine, &document);
        failing.fail_index = std.math.maxInt(usize);
        if (result) |_| {
            try std.testing.expectEqual(@as(u64, 1), engine.get_collection("d", "c").?.doc_count);
            if (!failing.has_induced_failure) break;
        } else |_| {
            try std.testing.expect(failing.has_induced_failure);
            try std.testing.expectEqual(old, engine.get_collection("d", "c").?);
            try std.testing.expectEqual(@as(u64, 0), old.doc_count);
        }
    }
}
