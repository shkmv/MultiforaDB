//! A portable committed image inside an immutable snapshot archive. Export needs an
//! exact owner-certified committed anchor; import only populates a fresh private
//! recovery Engine. No active files or journal prefixes are installed here.
const std = @import("std");
const db = @import("db.zig");
const bson = @import("bson.zig");
const journal = @import("repl_journal.zig");
const archive = @import("repl_snapshot.zig");
const history = @import("repl_snapshot_history.zig");
const outcome = @import("repl_outcome.zig");
const recovery = @import("repl_recovery.zig");
const cursor = @import("cursor.zig");
const assert = @import("assert.zig").assert;
const empty_doc = &[_]u8{ 5, 0, 0, 0, 0 };

/// `committed` must be the owner's protected quorum anchor, not merely applied
/// or locally durable. Export refuses an Engine with a speculative suffix.
/// Publication uses a private materialization of that durable prefix: ordinary
/// clients may otherwise have changed non-durable session intent at the same B.
pub fn write(
    engine: *db.Engine,
    committed: journal.Anchor,
    writer: *archive.Writer,
    config: []const u8,
) !archive.Descriptor {
    try engine.cluster_gate.lock(engine.io);
    defer engine.cluster_gate.unlock(engine.io);
    try engine.lock_snapshot_catalog();
    defer engine.unlock_catalog(true);
    const identity = engine.log.identity orelse return error.SnapshotIdentityMismatch;
    if (!engine.log.redo_enabled or
        !std.mem.eql(u8, &identity.cluster, &writer.descriptor.identity.cluster))
    {
        return error.SnapshotIdentityMismatch;
    }
    if (!std.meta.eql(committed, engine.applied) or
        !std.meta.eql(committed, writer.descriptor.base) or
        writer.descriptor.engine_seq != engine.seq or !export_ready(engine))
    {
        return error.SnapshotNotCommitted;
    }
    if (writer.descriptor.cluster_time != engine.clock.read(engine.io)) {
        return error.SnapshotClockMismatch;
    }
    var config_doc = try document(engine.gpa, config);
    defer config_doc.deinit();
    var exporter = try Exporter.init(engine, writer);
    defer exporter.deinit();
    try writer.append(.config, config);
    var databases = engine.dbs.iterator();
    while (databases.next()) |database| {
        try valid_database(database.key_ptr.*);
        try writer.append(.database, database.key_ptr.*);
        var collections = database.value_ptr.collections.iterator();
        while (collections.next()) |collection| {
            try exporter.collection(
                database.key_ptr.*,
                collection.key_ptr.*,
                collection.value_ptr.*,
            );
        }
    }
    try exporter.users();
    try history.write(&engine.sessions, engine.io, writer, exporter.output);
    return writer.finish();
}

fn export_ready(engine: *const db.Engine) bool {
    if (!engine.log.snapshot_builder) return engine.seq == engine.committed_seq;
    return engine.restoring and engine.committed_seq == 0 and
        engine.pager.loaded.generation == 0 and engine.log.end_pos == engine.log.header_bytes;
}

const Exporter = struct {
    engine: *db.Engine,
    writer: *archive.Writer,
    output: []u8,
    scratch: []u8,

    fn init(engine: *db.Engine, writer: *archive.Writer) !Exporter {
        const output = try engine.gpa.alloc(u8, journal.payload_bytes_limit);
        errdefer engine.gpa.free(output);
        const scratch = try engine.gpa.alloc(u8, journal.payload_bytes_limit);
        return .{ .engine = engine, .writer = writer, .output = output, .scratch = scratch };
    }

    fn deinit(self: *Exporter) void {
        self.engine.gpa.free(self.output);
        self.engine.gpa.free(self.scratch);
    }

    fn operation(self: *Exporter, operation_value: outcome.Operation) !void {
        var stamped = operation_value;
        stamped.cluster_time = self.writer.descriptor.cluster_time;
        const bytes = try outcome.encode(self.output, self.scratch, .{
            .cluster_time = self.writer.descriptor.cluster_time,
            .wall_ms = 0,
            .operations = &.{stamped},
        });
        try self.writer.append(.outcome, bytes);
    }

    fn collection(
        self: *Exporter,
        database: []const u8,
        name: []const u8,
        coll: *db.Collection,
    ) !void {
        const uuid = coll.uuid orelse return error.InvalidCollectionIdentity;
        try self.operation(.{
            .action = .create_collection,
            .ns = .{ .db = database, .coll = name },
            .collection_id = uuid,
            .detail = empty_doc,
        });
        var docs = coll.id_index.iter();
        var count: u64 = 0;
        while (docs.next()) |entry| {
            try self.document(database, name, uuid, try coll.doc_bytes(entry.off));
            count += 1;
        }
        if (count != coll.doc_count) return error.SnapshotSourceMismatch;
        try self.index(database, name, uuid, &coll.id_index);
        for (coll.indexes.items) |ix| try self.index(database, name, uuid, ix);
    }

    fn document(
        self: *Exporter,
        database: []const u8,
        coll: []const u8,
        uuid: [16]u8,
        bytes: []const u8,
    ) !void {
        var arena = std.heap.ArenaAllocator.init(self.engine.gpa);
        defer arena.deinit();
        const id = try bson.get_at(arena.allocator(), bytes, "_id") orelse
            return error.InvalidSnapshot;
        var key: std.ArrayListUnmanaged(u8) = .empty;
        try bson.write_doc(&.{.{ .key = "_id", .value = id }}, arena.allocator(), &key);
        try self.operation(.{
            .action = .insert,
            .ns = .{ .db = database, .coll = coll },
            .collection_id = uuid,
            .key = key.items,
            .post_image = bytes,
        });
    }

    fn index(
        self: *Exporter,
        database: []const u8,
        coll: []const u8,
        uuid: [16]u8,
        ix: *const @import("index.zig").Index,
    ) !void {
        var arena = std.heap.ArenaAllocator.init(self.engine.gpa);
        defer arena.deinit();
        const a = arena.allocator();
        var spec: std.ArrayListUnmanaged(u8) = .empty;
        try ix.write_spec(a, &spec);
        var bytes: std.ArrayListUnmanaged(u8) = .empty;
        try bson.write_doc(&.{
            .{ .key = "db", .value = .{ .string = database } },
            .{ .key = "coll", .value = .{ .string = coll } },
            .{ .key = "uuid", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
            .{ .key = "spec", .value = .{ .binary = .{ .subtype = 0, .data = spec.items } } },
            .{ .key = "multikey", .value = .{ .bool = ix.multikey } },
        }, a, &bytes);
        try self.writer.append(.index, bytes.items);
    }

    fn users(self: *Exporter) !void {
        const engine = self.engine;
        try engine.users.mutex.lock(engine.io);
        defer engine.users.mutex.unlock(engine.io);
        var users_it = engine.users.map.valueIterator();
        while (users_it.next()) |user| {
            var bytes: std.ArrayListUnmanaged(u8) = .empty;
            defer bytes.deinit(engine.gpa);
            try bson.write_doc(&.{
                .{ .key = "iterations", .value = .{ .int32 = @intCast(user.cred.iterations) } },
                .{ .key = "salt", .value = .{ .binary = .{
                    .subtype = 0,
                    .data = user.cred.salt_bytes(),
                } } },
                .{ .key = "storedKey", .value = .{ .binary = .{
                    .subtype = 0,
                    .data = user.cred.stored(),
                } } },
                .{ .key = "serverKey", .value = .{ .binary = .{
                    .subtype = 0,
                    .data = user.cred.server(),
                } } },
                .{ .key = "roles", .value = .{ .binary = .{ .subtype = 0, .data = user.roles } } },
            }, engine.gpa, &bytes);
            try self.operation(.{
                .action = .user_upsert,
                .ns = .{ .db = user.db, .coll = user.name },
                .detail = bytes.items,
            });
        }
    }
};

pub fn restore(engine: *db.Engine, reader: *archive.Reader, scratch: []u8) !void {
    if (!engine.restoring or engine.replaying_outcome or !engine.log.redo_enabled) {
        return error.RecoveryOnly;
    }
    if (engine.applied.position.index != 0 or engine.seq != 0 or engine.dbs.count() != 0 or
        engine.users.map.count() != 0 or engine.sessions.map.count() != 0 or reader.frames != 0)
    {
        return error.SnapshotTargetNotEmpty;
    }
    const identity = engine.log.identity orelse return error.SnapshotIdentityMismatch;
    if (!std.mem.eql(u8, &identity.cluster, &reader.descriptor.identity.cluster)) {
        return error.SnapshotIdentityMismatch;
    }
    engine.replaying_outcome = true;
    defer engine.replaying_outcome = false;
    var sessions: history.Decoder = .{};
    while (try reader.next()) |frame| {
        switch (frame.kind) {
            .config => {
                var config = try document(engine.gpa, frame.payload);
                config.deinit();
            },
            .database => try restore_database(engine, frame.payload),
            .outcome => try restore_outcome(
                engine,
                frame.payload,
                scratch,
                reader.descriptor.cluster_time,
            ),
            .index => try restore_index(engine, frame.payload),
            .session => try sessions.apply(&engine.sessions, engine.io, frame.payload),
        }
    }
    try sessions.finish();
    engine.applied = reader.descriptor.base;
    engine.seq = reader.descriptor.engine_seq;
    if (!engine.log.snapshot_builder) engine.committed_seq = engine.seq;
    engine.feed.continue_after(engine.io, engine.seq);
    engine.clock.advance(engine.io, reader.descriptor.cluster_time);
    assert(engine.applied.position.index > 0);
}

fn restore_outcome(engine: *db.Engine, bytes: []const u8, scratch: []u8, upper_time: u64) !void {
    const view = try outcome.open(.outcome, bytes, scratch);
    if (view.history != null or view.session_update != null or
        view.statement_count != 0 or view.cluster_time > upper_time)
    {
        return error.InvalidSnapshot;
    }
    var operations = view.operations();
    while (try operations.next()) |operation| {
        switch (operation.action) {
            .create_collection => {
                if (!std.mem.eql(u8, operation.detail, empty_doc)) return error.InvalidSnapshot;
                if (!engine.dbs.contains(operation.ns.db)) return error.InvalidSnapshot;
            },
            .insert => {},
            .user_upsert => {
                const existing = engine.users.credential(
                    engine.io,
                    operation.ns.db,
                    operation.ns.coll,
                );
                if (existing != null) {
                    return error.InvalidSnapshot;
                }
            },
            else => return error.InvalidSnapshot,
        }
        try recovery.apply_snapshot_operation(engine, operation);
    }
}

fn restore_index(engine: *db.Engine, bytes: []const u8) !void {
    var doc = try document(engine.gpa, bytes);
    defer doc.deinit();
    if (doc.pairs.len != 5) return error.InvalidSnapshot;
    const database = doc.get("db") orelse return error.InvalidSnapshot;
    const coll_name = doc.get("coll") orelse return error.InvalidSnapshot;
    const uuid = doc.get("uuid") orelse return error.InvalidSnapshot;
    const spec = doc.get("spec") orelse return error.InvalidSnapshot;
    const multikey = doc.get("multikey") orelse return error.InvalidSnapshot;
    if (database != .string or coll_name != .string or uuid != .binary or spec != .binary or
        multikey != .bool or uuid.binary.subtype != 4 or uuid.binary.data.len != 16 or
        spec.binary.subtype != 0)
    {
        return error.InvalidSnapshot;
    }
    const coll = engine.get_collection(database.string, coll_name.string) orelse
        return error.ReplicationCollectionMissing;
    const actual_uuid = coll.uuid orelse return error.InvalidCollectionIdentity;
    if (!std.mem.eql(u8, &actual_uuid, uuid.binary.data)) return error.CollectionIdentityMismatch;
    try recovery.check_index_options(engine.gpa, spec.binary.data);
    var definition = try document(engine.gpa, spec.binary.data);
    defer definition.deinit();
    const name = definition.get("name") orelse return error.InvalidSnapshot;
    if (name != .string) return error.InvalidSnapshot;
    const ix = if (std.mem.eql(u8, name.string, "_id_")) blk: {
        var parsed = try @import("index.zig").parse_spec(engine.gpa, engine.pager, &definition);
        defer parsed.deinit(engine.gpa);
        if (!@import("index.zig").Index.spec_equal(&coll.id_index, &parsed)) {
            return error.InvalidSnapshot;
        }
        break :blk &coll.id_index;
    } else blk: {
        if (coll.find_index(name.string) != null) return error.InvalidSnapshot;
        break :blk try engine.create_index(database.string, coll_name.string, &definition);
    };
    if (ix.multikey and !multikey.bool) return error.InvalidSnapshot;
    ix.multikey = multikey.bool;
}

fn restore_database(engine: *db.Engine, name: []const u8) !void {
    try valid_database(name);
    if (engine.dbs.contains(name)) return error.InvalidSnapshot;
    const key = try engine.gpa.dupe(u8, name);
    errdefer engine.gpa.free(key);
    try engine.dbs.put(engine.gpa, key, .{ .collections = .empty });
}

fn valid_database(name: []const u8) !void {
    if (name.len == 0 or name.len > cursor.ns_db_max or
        std.mem.indexOfScalar(u8, name, 0) != null)
    {
        return error.InvalidSnapshot;
    }
}

fn document(gpa: std.mem.Allocator, bytes: []const u8) !bson.Document {
    if (bytes.len < 5 or std.mem.readInt(u32, bytes[0..4], .little) != bytes.len) {
        return error.InvalidSnapshot;
    }
    return bson.Document.parse(gpa, bytes);
}
