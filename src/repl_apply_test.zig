const std = @import("std");
const db = @import("db.zig");
const bson = @import("bson.zig");
const ledger_mod = @import("repl_ledger.zig");
const journal = @import("repl_journal.zig");
const outcome = @import("repl_outcome.zig");
const apply = @import("repl_apply.zig");
const fixture = @import("repl_recovery_fixture.zig");
const materialization = @import("materialization.zig");
const testing = std.testing;
const gpa = testing.allocator;
const identity: materialization.Identity = .{
    .cluster = @splat(1),
    .member = @splat(2),
    .generation = @splat(3),
};

const Environment = struct {
    tmp: testing.TmpDir,
    directory: []u8,
    path: []u8,
    io: std.Io,
    ledger: ledger_mod.Ledger,

    fn init(io: std.Io) !Environment {
        return init_capacity(io, 4096);
    }

    fn init_capacity(io: std.Io, capacity: u32) !Environment {
        return init_limits(io, capacity, 4 * 1024 * 1024);
    }

    fn init_limits(io: std.Io, capacity: u32, bytes_max: u64) !Environment {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const directory = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}", .{tmp.sub_path});
        errdefer gpa.free(directory);
        const path = try std.fmt.allocPrint(gpa, "{s}/engine.log", .{directory});
        errdefer gpa.free(path);
        var ledger = try ledger_mod.Ledger.create(gpa, io, directory, .{
            .cluster = identity.cluster,
            .member = identity.member,
        }, .{ .payload_bytes_max = capacity, .file_bytes_max = bytes_max });
        errdefer ledger.close();
        try fixture.seed(&ledger, 1);
        return .{ .tmp = tmp, .directory = directory, .path = path, .io = io, .ledger = ledger };
    }

    fn deinit(self: *Environment) void {
        self.ledger.close();
        gpa.free(self.path);
        gpa.free(self.directory);
        self.tmp.cleanup();
    }

    fn open(self: *Environment, allocator: std.mem.Allocator) !db.Engine {
        return db.Engine.open_recovery(allocator, self.io, self.path, identity, &self.ledger);
    }
};

fn submit(gate: *apply.Gate, number: u64, batch: outcome.Batch) !journal.Anchor {
    var output: [65536]u8 = undefined;
    var scratch: [65536]u8 = undefined;
    const bytes = try outcome.encode(&output, &scratch, batch);
    return gate.append_apply(.{ .index = number, .term = 2 }, batch.kind, bytes);
}

fn image(engine: *db.Engine, coll: []const u8, expected: []const u8) !void {
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &key);
    const bytes = engine.get_doc("d", coll, key.items) orelse return error.DocumentMissing;
    try testing.expectEqualSlices(u8, expected, bytes);
}

fn history(engine: *db.Engine) !void {
    try image(engine, "a", fixture.post100);
    try image(engine, "b", fixture.post7);
    const retry = engine.sessions.map.get(fixture.retry_id).?.at(0);
    try testing.expectEqualSlices(u8, fixture.post8, retry.outcome.doc);
    try testing.expectEqual(1, retry.outcome.n_modified);
    const committed = engine.sessions.map.get(fixture.tx_id).?;
    try testing.expectEqualSlices(u8, fixture.reply, committed.commit_reply());
    try testing.expectEqual(4, engine.applied.position.index);
    try testing.expectEqual(4, engine.clock.now);
}

test "live apply: recorded session expiry publishes a new epoch and reopens without rebuild" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    {
        var engine = try env.open(gpa);
        defer engine.deinit();
        var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
        defer gate.deinit();
        _ = try submit(&gate, 2, .{
            .cluster_time = 10,
            .wall_ms = 1,
            .operations = fixture.batch(2).operations,
            .history = .{ .mode = .retry, .session_id = fixture.retry_id, .txn_number = 99, .last_use_ms = 1 },
            .statements = &.{.{ .stmt_id = 0, .outcome = .{ .n = 2, .doc = fixture.post7 } }},
        });
        const time_ms = @import("session.zig").default_idle_timeout_ms + 1;
        _ = try submit(&gate, 3, .{
            .cluster_time = 11,
            .wall_ms = time_ms,
            .operations = fixture.batch(4).operations,
            .history = .{ .mode = .retry, .session_id = fixture.retry_id, .txn_number = 0, .last_use_ms = time_ms },
            .statements = &.{.{ .stmt_id = 0, .outcome = .{ .n = 1, .doc = fixture.post100 } }},
        });
        try image(&engine, "a", fixture.post100);
        try testing.expectEqualDeep(identity, engine.log.identity.?);
        try engine.checkpoint();
    }
    var engine = try env.open(gpa);
    defer engine.deinit();
    try image(&engine, "a", fixture.post100);
    const row = engine.sessions.map.get(fixture.retry_id).?;
    try testing.expectEqual(@as(i64, 0), row.txn_number);
    try testing.expectEqualSlices(u8, fixture.post100, row.at(0).outcome.doc);
    try testing.expectEqualDeep(identity, engine.log.identity.?);
}

test "session metadata epochs retain prepared history across idle intervals and reopen" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    {
        var engine = try env.open(gpa);
        defer engine.deinit();
        var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
        defer gate.deinit();
        _ = try submit(&gate, 2, .{
            .cluster_time = 10,
            .wall_ms = 1,
            .explicit_retirement = true,
            .operations = fixture.batch(2).operations,
            .history = .{ .mode = .retry, .session_id = fixture.retry_id, .txn_number = 7, .last_use_ms = 1 },
            .statements = &.{.{ .stmt_id = 0, .outcome = .{ .n = 2, .doc = fixture.post7 } }},
        });
        const time_ms = @import("session.zig").default_idle_timeout_ms + 2;
        _ = try submit(&gate, 3, .{
            .cluster_time = 11,
            .wall_ms = time_ms,
            .explicit_retirement = true,
            .operations = fixture.batch(4).operations,
            .history = .{ .mode = .retry, .session_id = fixture.retry_id, .txn_number = 7, .last_use_ms = time_ms },
            .statements = &.{.{ .stmt_id = 1, .outcome = .{ .n = 1, .doc = fixture.post100 } }},
        });
        try testing.expectEqual(@as(usize, 2), engine.sessions.map.get(fixture.retry_id).?.count());
        try engine.checkpoint();
    }
    var engine = try env.open(gpa);
    defer engine.deinit();
    try image(&engine, "a", fixture.post100);
    const row = engine.sessions.map.get(fixture.retry_id).?;
    try testing.expectEqual(@as(usize, 2), row.count());
    try testing.expectEqualSlices(u8, fixture.post7, row.at(0).outcome.doc);
    try testing.expectEqualSlices(u8, fixture.post100, row.at(1).outcome.doc);
}

test "live apply: whole transaction, exact earlier reply and checkpoint recovery" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    {
        var engine = try env.open(gpa);
        defer engine.deinit();
        var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
        defer gate.deinit();
        for (2..5) |number| {
            var batch = fixture.batch(number);
            const previous = engine.sessions.map.get(fixture.retry_id);
            if (number == 4) {
                batch.history = .{
                    .mode = .retry,
                    .session_id = fixture.retry_id,
                    .txn_number = 8,
                    .last_use_ms = 4,
                };
                batch.statements = &.{.{
                    .stmt_id = 10,
                    .outcome = .{ .n = 1, .n_modified = 1, .doc = fixture.post100 },
                }};
            }
            const anchor = try submit(&gate, number, batch);
            try testing.expectEqual(anchor, engine.applied);
            try testing.expectEqual(anchor, try env.ledger.journal.anchor(number));
            try testing.expectEqual(anchor.position, env.ledger.journal.durable);
            if (number == 4) {
                try testing.expectEqual(previous, engine.sessions.map.get(fixture.retry_id));
                try testing.expectEqual(2, engine.sessions.map.get(fixture.retry_id).?.count());
            }
        }
        try gate.read_lock();
        try history(&engine);
        gate.read_unlock();
        try engine.checkpoint();
        try testing.expectEqual(80, try engine.log.file.length(env.io));
        try testing.expectEqual(0, env.ledger.journal.protected.position.index);
        try testing.expectError(error.ReplicationCompactionUnsupported, engine.compact());
        try gate.fence();
        try gate.fence();
        try testing.expectError(error.EngineFenced, gate.read_lock());
    }
    var engine = try env.open(gpa);
    defer engine.deinit();
    try history(&engine);
}

test "live apply: rejected catalog, duplicate key, history capacity and position change nothing" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var engine = try env.open(gpa);
    defer engine.deinit();
    var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
    defer gate.deinit();
    try testing.expectError(
        error.LiveCatalogOutcomeUnsupported,
        submit(&gate, 2, fixture.batch(1)),
    );
    var duplicate = fixture.batch(2);
    duplicate.operations = &.{ duplicate.operations[0], duplicate.operations[0] };
    try testing.expectError(error.ReplicationDocumentExists, submit(&gate, 2, duplicate));
    engine.sessions.capacity = 0;
    try testing.expectError(error.TooManySessions, submit(&gate, 2, fixture.batch(2)));
    engine.sessions.capacity = @import("session.zig").default_capacity;
    try testing.expectError(error.InvalidJournalPosition, submit(&gate, 3, fixture.batch(2)));
    try testing.expectEqual(1, engine.applied.position.index);
    try testing.expectEqual(1, env.ledger.journal.durable.index);
    try testing.expectEqual(1, engine.seq);
    try testing.expectEqual(0, engine.get_collection("d", "a").?.doc_count);
    try testing.expectEqual(0, engine.sessions.map.count());
    try testing.expect(!engine.replication_fenced);
    try testing.expectEqual(0, engine.pager.reserved_pages);
    try testing.expectEqual(0, engine.pager.reserved_retirements);
    _ = try submit(&gate, 2, fixture.batch(2));
}

const SyncMode = enum { none, deny_after_journal, fail_journal, fail_wal, pause_wal };
var sync_mode: SyncMode = .none;
var denied_allocator: ?*testing.FailingAllocator = null;
const Clamp = struct {
    pager: *@import("pager.zig").Pager,
    reserve_len: usize = 0,
    mapped_pages: u32 = 0,

    fn arm(self: *Clamp) void {
        self.reserve_len = self.pager.reserve.len;
        self.mapped_pages = self.pager.mapped_pages;
        const exact = self.pager.alloc_tail + self.pager.reserved_pages;
        self.pager.reserve = self.pager.reserve[0 .. @as(usize, exact) * 4096];
        self.pager.mapped_pages = exact;
    }

    fn restore(self: *Clamp) void {
        if (self.reserve_len == 0) return;
        self.pager.reserve = self.pager.reserve.ptr[0..self.reserve_len];
        self.pager.mapped_pages = self.mapped_pages;
    }
};
var publication_clamp: ?*Clamp = null;

fn sync_hook(userdata: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    try file.sync(io);
    var header: [16]u8 = undefined;
    if ((file.readPositionalAll(io, &header, 0) catch return error.InputOutput) != header.len) {
        return error.InputOutput;
    }
    const is_journal = std.mem.eql(u8, header[0..8], "MFREPL01");
    const is_wal = std.mem.readInt(u32, header[0..4], .little) == 0x4D4C4F47 and header[4] == 3;
    if (is_journal and sync_mode == .deny_after_journal) {
        const failing = denied_allocator.?;
        failing.fail_index = failing.alloc_index;
        failing.resize_fail_index = failing.resize_index;
        if (publication_clamp) |clamp| clamp.arm();
    }
    if ((is_journal and sync_mode == .fail_journal) or
        (is_wal and sync_mode == .fail_wal)) return error.InputOutput;
    if (is_wal and sync_mode == .pause_wal) {
        const barrier = publication_barrier.?;
        barrier.paused.store(true, .release);
        var attempts: usize = 0;
        while (!barrier.allow_publish.load(.acquire)) : (attempts += 1) {
            if (attempts == 5000) return error.InputOutput;
            std.Io.sleep(io, .fromMilliseconds(1), .awake) catch return error.Canceled;
        }
    }
}

fn install_io(engine: *db.Engine, ledger: *ledger_mod.Ledger, io: std.Io) void {
    engine.io = io;
    engine.log.io = io;
    engine.pager.io = io;
    ledger.journal.io = io;
}

test "live apply: no allocation after journal fsync including checkpoint-frozen COW publication" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try Environment.init(io);
    defer env.deinit();
    {
        var checkpointed = try env.open(gpa);
        defer checkpointed.deinit();
        try checkpointed.checkpoint();
    }
    var failing = testing.FailingAllocator.init(gpa, .{});
    const allocator = failing.allocator();
    var engine = try env.open(allocator);
    defer engine.deinit();
    var gate = try apply.Gate.init(allocator, &engine, &env.ledger);
    defer gate.deinit();
    var vtable = io.vtable.*;
    vtable.fileSync = sync_hook;
    install_io(&engine, &env.ledger, .{ .userdata = io.userdata, .vtable = &vtable });
    sync_mode = .deny_after_journal;
    denied_allocator = &failing;
    var clamp: Clamp = .{ .pager = engine.pager };
    publication_clamp = &clamp;
    defer {
        clamp.restore();
        publication_clamp = null;
        sync_mode = .none;
        denied_allocator = null;
        failing.fail_index = std.math.maxInt(usize);
        failing.resize_fail_index = std.math.maxInt(usize);
    }
    _ = try submit(&gate, 2, fixture.batch(2));
    try testing.expect(!failing.has_induced_failure);
    try testing.expectEqual(failing.fail_index, failing.alloc_index);
    try testing.expectEqual(failing.resize_fail_index, failing.resize_index);
    try image(&engine, "a", fixture.post7);
    try image(&engine, "b", fixture.post7);
    try testing.expectEqual(2, engine.applied.position.index);
    const tx = engine.sessions.map.get(fixture.tx_id).?;
    try testing.expectEqualSlices(u8, fixture.reply, tx.commit_reply());
    try testing.expect(engine.pager.free_pending.items.len >= 2);
    try testing.expectEqual(0, engine.pager.reserved_pages);
    try testing.expectEqual(0, engine.pager.reserved_retirements);
}

test "live apply: journal or WAL fsync failure fences reads and restart restores whole outcome" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    defer sync_mode = .none;
    for ([_]SyncMode{ .fail_journal, .fail_wal }) |mode| {
        var env = try Environment.init(io);
        defer env.deinit();
        var vtable = io.vtable.*;
        vtable.fileSync = sync_hook;
        {
            var engine = try env.open(gpa);
            defer engine.deinit();
            var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
            defer gate.deinit();
            install_io(&engine, &env.ledger, .{ .userdata = io.userdata, .vtable = &vtable });
            sync_mode = mode;
            try testing.expectError(error.InputOutput, submit(&gate, 2, fixture.batch(2)));
            try testing.expectEqual(1, engine.applied.position.index);
            try testing.expectEqual(0, engine.get_collection("d", "a").?.doc_count);
            try testing.expectEqual(0, engine.get_collection("d", "b").?.doc_count);
            try testing.expectEqual(0, engine.sessions.map.count());
            try testing.expectError(error.EngineFenced, gate.read_lock());
            try testing.expectError(error.EngineFenced, engine.checkpoint());
            try testing.expectError(error.EngineFenced, submit(&gate, 2, fixture.batch(2)));
        }
        sync_mode = .none;
        env.ledger.close();
        env.ledger = try ledger_mod.Ledger.open(gpa, io, env.directory, .{
            .cluster = identity.cluster,
            .member = identity.member,
        }, .{ .payload_bytes_max = 4096, .file_bytes_max = 4 * 1024 * 1024 });
        var recovered = try env.open(gpa);
        defer recovered.deinit();
        try image(&recovered, "a", fixture.post7);
        try image(&recovered, "b", fixture.post7);
        try testing.expectEqual(2, recovered.applied.position.index);
        const tx = recovered.sessions.map.get(fixture.tx_id).?;
        try testing.expectEqualSlices(u8, fixture.reply, tx.commit_reply());
        try testing.expect(!recovered.replication_fenced);
    }
}

test "live apply: exact duplicate is a no-op and no-change history still has durable redo" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var engine = try env.open(gpa);
    defer engine.deinit();
    var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
    defer gate.deinit();
    const original = try submit(&gate, 2, fixture.batch(2));
    const wal_len = try engine.log.file.length(env.io);
    const journal_len = try env.ledger.journal.file.length(env.io);
    try testing.expectEqual(original, try submit(&gate, 2, fixture.batch(2)));
    try testing.expectEqual(wal_len, try engine.log.file.length(env.io));
    try testing.expectEqual(journal_len, try env.ledger.journal.file.length(env.io));
    try testing.expectError(error.RedoJournalMismatch, submit(&gate, 2, fixture.batch(3)));
    _ = try submit(&gate, 3, .{
        .kind = .transaction,
        .cluster_time = 3,
        .wall_ms = 3,
        .operations = &.{},
        .history = .{
            .mode = .transaction,
            .session_id = @splat(99),
            .txn_number = 8,
            .last_use_ms = 3,
            .commit_reply = fixture.reply,
        },
    });
    _ = try submit(&gate, 4, .{
        .cluster_time = 4,
        .wall_ms = 4,
        .operations = &.{},
        .history = .{
            .mode = .retry,
            .session_id = @splat(100),
            .txn_number = 9,
            .last_use_ms = 4,
        },
        .statements = &.{.{ .stmt_id = 1, .outcome = .{} }},
    });
    try testing.expectEqual(4, engine.applied.position.index);
    try testing.expect(try engine.log.file.length(env.io) > wal_len);
    try engine.checkpoint();
}

fn encode(allocator: std.mem.Allocator, pairs: []const bson.Pair) ![]const u8 {
    var bytes: std.ArrayListUnmanaged(u8) = .empty;
    try bson.write_doc(pairs, allocator, &bytes);
    return bytes.items;
}

fn row_bytes(allocator: std.mem.Allocator, id: i32, value: ?i32) ![]const u8 {
    const pairs = [_]bson.Pair{
        .{ .key = "_id", .value = .{ .int32 = id } },
        .{ .key = "v", .value = .{ .int32 = value orelse 0 } },
    };
    return encode(allocator, pairs[0..if (value != null) @as(usize, 2) else 1]);
}

fn document_op(
    allocator: std.mem.Allocator,
    action: outcome.Action,
    id: i32,
    value: ?i32,
    time: u64,
) !outcome.Operation {
    return .{
        .action = action,
        .ns = .{ .db = "d", .coll = "a" },
        .collection_id = fixture.coll_a,
        .cluster_time = time,
        .key = try row_bytes(allocator, id, null),
        .post_image = if (value) |v| try row_bytes(allocator, id, v) else "",
    };
}

fn seed_unique(env: *Environment, allocator: std.mem.Allocator) !void {
    const spec = try encode(allocator, &.{
        .{ .key = "name", .value = .{ .string = "v_1" } },
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "v", .value = .{ .int32 = 1 } }} } },
        .{ .key = "unique", .value = .{ .bool = true } },
    });
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const bytes = try outcome.encode(&output, &scratch, .{
        .cluster_time = 2,
        .wall_ms = 2,
        .operations = &.{.{
            .action = .create_index,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .cluster_time = 2,
            .detail = spec,
        }},
    });
    try env.ledger.append(.{ .index = 2, .term = 2 }, .outcome, bytes);
    try env.ledger.sync();
}

test "live apply: unique checks follow intermediate order and deletes publish with updates" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const allocator = arena.allocator();
    try seed_unique(&env, allocator);
    var engine = try env.open(gpa);
    defer engine.deinit();
    var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
    defer gate.deinit();
    _ = try submit(&gate, 3, .{ .cluster_time = 3, .wall_ms = 3, .operations = &.{
        try document_op(allocator, .insert, 1, 7, 3),
        try document_op(allocator, .insert, 2, 8, 3),
    } });
    try engine.checkpoint();
    try testing.expectError(error.DuplicateKeyIndex, submit(&gate, 4, .{
        .cluster_time = 4,
        .wall_ms = 4,
        .operations = &.{
            try document_op(allocator, .replace, 1, 8, 4),
            try document_op(allocator, .delete, 2, null, 4),
        },
    }));
    try testing.expectEqual(3, env.ledger.journal.durable.index);
    var update = try document_op(allocator, .update, 1, 8, 4);
    update.detail = try encode(allocator, &.{
        .{
            .key = "updatedFields",
            .value = .{ .doc = &.{.{ .key = "v", .value = .{ .int32 = 8 } }} },
        },
        .{ .key = "removedFields", .value = .{ .array = &.{} } },
        .{ .key = "truncatedArrays", .value = .{ .array = &.{} } },
    });
    _ = try submit(&gate, 4, .{ .cluster_time = 4, .wall_ms = 4, .operations = &.{
        try document_op(allocator, .delete, 2, null, 4), update,
    } });
    try image(&engine, "a", fixture.post8);
    try testing.expectEqual(1, engine.get_collection("d", "a").?.doc_count);
    try testing.expectEqual(1, engine.get_collection("d", "a").?.find_index("v_1").?.entry_count);
    try engine.checkpoint();
}

test "live apply: index splits and COW child relinking are prepared for a whole batch" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init_capacity(threaded.io(), 65536);
    defer env.deinit();
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const allocator = arena.allocator();
    try seed_unique(&env, allocator);
    var engine = try env.open(gpa);
    defer engine.deinit();
    var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
    defer gate.deinit();
    const operations = try allocator.alloc(outcome.Operation, 300);
    for (3..5) |time| {
        for (operations, 0..) |*operation, i| {
            const id: i32 = @intCast(i + (time - 3) * operations.len);
            operation.* = try document_op(allocator, .insert, id, id, time);
        }
        _ = try submit(&gate, time, .{
            .cluster_time = time,
            .wall_ms = @intCast(time),
            .operations = operations,
        });
        const coll = engine.get_collection("d", "a").?;
        try testing.expectEqual((time - 2) * 300, coll.doc_count);
        try testing.expect(coll.id_index.depth > 0);
        try testing.expectEqual(coll.doc_count, coll.find_index("v_1").?.entry_count);
        try testing.expectEqual(0, engine.pager.reserved_pages);
        try testing.expectEqual(0, engine.pager.reserved_retirements);
        try engine.checkpoint();
    }
}

const Barrier = struct {
    paused: std.atomic.Value(bool) = .init(false),
    allow_publish: std.atomic.Value(bool) = .init(false),
    started: std.atomic.Value(bool) = .init(false),
    completed: std.atomic.Value(bool) = .init(false),

    fn writer(gate: *apply.Gate) error{Canceled}!void {
        _ = submit(gate, 2, fixture.batch(2)) catch return error.Canceled;
    }

    fn reader(gate: *apply.Gate, barrier: *Barrier) error{Canceled}!void {
        barrier.started.store(true, .release);
        defer barrier.completed.store(true, .release);
        gate.read_lock() catch return error.Canceled;
        defer gate.read_unlock();
        image(gate.engine, "a", fixture.post7) catch return error.Canceled;
        image(gate.engine, "b", fixture.post7) catch return error.Canceled;
        if (gate.engine.applied.position.index != 2) return error.Canceled;
        const row = gate.engine.sessions.map.get(fixture.tx_id) orelse return error.Canceled;
        if (!std.mem.eql(u8, fixture.reply, row.commit_reply())) return error.Canceled;
    }
};
var publication_barrier: ?*Barrier = null;

fn await_flag(io: std.Io, flag: *std.atomic.Value(bool)) !void {
    for (0..2000) |_| {
        if (flag.load(.acquire)) return;
        try std.Io.sleep(io, .fromMilliseconds(1), .awake);
    }
    return error.TestBarrierTimeout;
}

test "live apply: reader cannot cross durable redo before whole data and history publication" {
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var env = try Environment.init(io);
    defer env.deinit();
    var engine = try env.open(gpa);
    defer engine.deinit();
    var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
    defer gate.deinit();
    var vtable = io.vtable.*;
    vtable.fileSync = sync_hook;
    install_io(&engine, &env.ledger, .{ .userdata = io.userdata, .vtable = &vtable });
    var barrier: Barrier = .{};
    sync_mode = .pause_wal;
    publication_barrier = &barrier;
    defer {
        sync_mode = .none;
        publication_barrier = null;
    }
    var group: std.Io.Group = .init;
    defer group.cancel(io);
    defer barrier.allow_publish.store(true, .release);
    try group.concurrent(io, Barrier.writer, .{&gate});
    try await_flag(io, &barrier.paused);
    try group.concurrent(io, Barrier.reader, .{ &gate, &barrier });
    try await_flag(io, &barrier.started);
    try std.Io.sleep(io, .fromMilliseconds(25), .awake);
    try testing.expect(!barrier.completed.load(.acquire));
    barrier.allow_publish.store(true, .release);
    try group.await(io);
    try testing.expect(barrier.completed.load(.acquire));
}

test "live apply: allocation failures during preparation never persist partial state" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var failures: usize = 0;
    for (0..100) |fail_at| {
        var env = try Environment.init(io);
        defer env.deinit();
        var failing = testing.FailingAllocator.init(gpa, .{});
        const allocator = failing.allocator();
        var engine = try env.open(allocator);
        defer engine.deinit();
        var gate = try apply.Gate.init(allocator, &engine, &env.ledger);
        defer gate.deinit();
        const wal_before = try engine.log.file.length(io);
        const journal_before = try env.ledger.journal.file.length(io);
        failing.fail_index = failing.alloc_index + fail_at;
        if (submit(&gate, 2, fixture.batch(2))) |_| {
            try testing.expect(!failing.has_induced_failure);
            break;
        } else |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            failures += 1;
            try testing.expectEqual(wal_before, try engine.log.file.length(io));
            try testing.expectEqual(journal_before, try env.ledger.journal.file.length(io));
            try testing.expectEqual(1, engine.applied.position.index);
            try testing.expectEqual(0, engine.get_collection("d", "a").?.doc_count);
            try testing.expectEqual(0, engine.sessions.map.count());
            try testing.expectEqual(0, engine.pager.reserved_pages);
            try testing.expectEqual(0, engine.pager.reserved_retirements);
            try testing.expect(!engine.replication_fenced);
        }
    }
    try testing.expect(failures >= 10 and failures < 100);
}

test "live apply: a replaced journal branch fences the old Engine before another append" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var engine = try env.open(gpa);
    defer engine.deinit();
    var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
    defer gate.deinit();
    _ = try submit(&gate, 2, fixture.batch(2));
    try env.ledger.truncate_after(1);
    try env.ledger.save_term_vote(3, @splat(1));
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const replacement = try outcome.encode(&output, &scratch, fixture.batch(2));
    try env.ledger.append(.{ .index = 2, .term = 3 }, .transaction, replacement);
    try env.ledger.sync();
    const next = try outcome.encode(&output, &scratch, fixture.batch(3));
    try testing.expectError(error.AppliedAnchorMismatch, gate.append_apply(
        .{ .index = 3, .term = 3 },
        .outcome,
        next,
    ));
    try testing.expectEqual(2, engine.applied.position.index);
    try testing.expectEqual(2, env.ledger.journal.tail.position.index);
    try testing.expectError(error.EngineFenced, gate.read_lock());
}

test "live apply: repeated document effects collapse while multikey and exact history survive" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const allocator = arena.allocator();
    try seed_unique(&env, allocator);
    {
        var engine = try env.open(gpa);
        defer engine.deinit();
        var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
        defer gate.deinit();
        var first = try document_op(allocator, .insert, 1, 7, 3);
        first.post_image = try encode(allocator, &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "v", .value = .{ .array = &.{ .{ .int32 = 7 }, .{ .int32 = 8 } } } },
        });
        _ = try submit(&gate, 3, .{
            .cluster_time = 3,
            .wall_ms = 3,
            .operations = &.{
                first,
                try document_op(allocator, .replace, 1, 8, 3),
                try document_op(allocator, .delete, 1, null, 3),
                try document_op(allocator, .insert, 1, 100, 3),
            },
            .history = .{
                .mode = .retry,
                .session_id = fixture.retry_id,
                .txn_number = 8,
                .last_use_ms = 3,
            },
            .statements = &.{.{
                .stmt_id = 9,
                .outcome = .{ .n = 1, .n_modified = 1, .doc = fixture.post8 },
            }},
        });
        try image(&engine, "a", fixture.post100);
        try testing.expectEqual(1, engine.get_collection("d", "a").?.doc_count);
        try testing.expect(engine.get_collection("d", "a").?.find_index("v_1").?.multikey);
        try engine.checkpoint();
    }
    var recovered = try env.open(gpa);
    defer recovered.deinit();
    try image(&recovered, "a", fixture.post100);
    try testing.expect(recovered.get_collection("d", "a").?.find_index("v_1").?.multikey);
    const saved = recovered.sessions.map.get(fixture.retry_id).?.at(0).outcome;
    try testing.expectEqualSlices(u8, fixture.post8, saved.doc);
}

/// Journal `number` the way a member's journal receives it, ahead of the Engine.
fn receive(env: *Environment, number: u64, batch: outcome.Batch, out: []u8) !journal.Anchor {
    var scratch: [65536]u8 = undefined;
    const bytes = try outcome.encode(out, &scratch, batch);
    try env.ledger.append(.{ .index = number, .term = 2 }, batch.kind, bytes);
    try env.ledger.sync();
    return env.ledger.journal.anchor(number);
}

fn apply_received(gate: *apply.Gate, env: *Environment, number: u64) !void {
    const anchor = try env.ledger.journal.anchor(number);
    const entry = try env.ledger.journal.read(number);
    try gate.apply_durable(anchor, entry.kind, entry.payload);
}

fn retry_batch() outcome.Batch {
    var batch = fixture.batch(4);
    batch.history = .{ .mode = .retry, .session_id = fixture.retry_id, .txn_number = 8, .last_use_ms = 4 };
    batch.statements = &.{.{ .stmt_id = 10, .outcome = .{ .n = 1, .n_modified = 1, .doc = fixture.post100 } }};
    return batch;
}

fn receive_history(env: *Environment) !void {
    var out: [65536]u8 = undefined;
    for (2..4) |number| _ = try receive(env, number, fixture.batch(number), &out);
    _ = try receive(env, 4, retry_batch(), &out);
}

fn id_key() !std.ArrayListUnmanaged(u8) {
    var key: std.ArrayListUnmanaged(u8) = .empty;
    try bson.encode_key(.{ .int32 = 1 }, gpa, &key);
    return key;
}

test "durable apply: received entries apply in order with change events and versions" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try receive_history(&env);
    {
        var engine = try env.open(gpa);
        defer engine.deinit();
        // Opening applied the journal whole; reopen on a shorter Engine below.
        try history(&engine);
    }
    var env2 = try Environment.init(threaded.io());
    defer env2.deinit();
    var engine = try env2.open(gpa);
    defer engine.deinit();
    try receive_history(&env2);
    try testing.expectError(error.AppliedAnchorMismatch, apply.Gate.init(gpa, &engine, &env2.ledger));
    var gate = try apply.Gate.init_durable(gpa, &engine, &env2.ledger);
    defer gate.deinit();
    try testing.expectError(error.RedoGap, apply_received(&gate, &env2, 3));
    var key = try id_key();
    defer key.deinit(gpa);
    const before = engine.write_sequence();
    try apply_received(&gate, &env2, 2);
    // One event per operation, and a snapshot from before the entry sees neither insert.
    try testing.expectEqual(2, engine.feed.entries.items.len);
    try testing.expectEqual(before + 2, engine.write_sequence());
    try testing.expectEqual(.absent, engine.doc_versions.as_of(env2.io, "d", "a", key.items, before));
    const inserted = engine.write_sequence();
    const post7_off = engine.get_collection("d", "a").?.id_index.lookup_exact(key.items).?;
    try apply_received(&gate, &env2, 3);
    try apply_received(&gate, &env2, 4);
    try testing.expectEqual(4, engine.feed.entries.items.len);
    try testing.expectEqual(inserted + 2, engine.write_sequence());
    const older = engine.doc_versions.as_of(env2.io, "d", "a", key.items, inserted);
    try testing.expectEqual(post7_off, older.older);
    try history(&engine);
    try testing.expectError(error.RedoGap, apply_received(&gate, &env2, 4));
    engine.deinit();
    engine = try env2.open(gpa);
    try history(&engine);
}

test "durable apply: another client's session does not block, a held history row defers" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var engine = try env.open(gpa);
    defer engine.deinit();
    try receive_history(&env);
    var gate = try apply.Gate.init_durable(gpa, &engine, &env.ledger);
    defer gate.deinit();
    const reader: [16]u8 = @splat(9);
    try engine.sessions.restore(env.io, reader, 1, 1, &.{});
    engine.sessions.map.get(reader).?.busy = true;
    try apply_received(&gate, &env, 2);
    try engine.sessions.restore(env.io, fixture.retry_id, 1, 1, &.{});
    engine.sessions.map.get(fixture.retry_id).?.busy = true;
    const wal_before = try engine.log.file.length(env.io);
    try testing.expectError(error.SessionBusy, apply_received(&gate, &env, 3));
    try testing.expectEqual(2, engine.applied.position.index);
    try testing.expectEqual(wal_before, try engine.log.file.length(env.io));
    try testing.expectEqual(2, engine.feed.entries.items.len);
    try testing.expect(!engine.replication_fenced);
    engine.sessions.map.get(fixture.retry_id).?.busy = false;
    try apply_received(&gate, &env, 3);
    try apply_received(&gate, &env, 4);
    engine.sessions.map.get(reader).?.busy = false;
    try history(&engine);
}

test "durable apply: preparation failures change nothing and the entry applies on retry" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var failures: usize = 0;
    for (0..200) |fail_at| {
        var env = try Environment.init(io);
        defer env.deinit();
        var failing = testing.FailingAllocator.init(gpa, .{});
        const allocator = failing.allocator();
        var engine = try env.open(allocator);
        defer engine.deinit();
        var out: [65536]u8 = undefined;
        _ = try receive(&env, 2, fixture.batch(2), &out);
        var gate = try apply.Gate.init_durable(allocator, &engine, &env.ledger);
        defer gate.deinit();
        const wal_before = try engine.log.file.length(io);
        failing.fail_index = failing.alloc_index + fail_at;
        if (apply_received(&gate, &env, 2)) |_| {
            if (!failing.has_induced_failure) break;
            // Only a history publication may drop under exhaustion; the data,
            // the anchor and the retry history are whole regardless.
        } else |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            failures += 1;
            try testing.expectEqual(wal_before, try engine.log.file.length(io));
            try testing.expectEqual(1, engine.applied.position.index);
            try testing.expectEqual(0, engine.get_collection("d", "a").?.doc_count);
            try testing.expectEqual(0, engine.sessions.map.count());
            try testing.expectEqual(0, engine.feed.entries.items.len);
            try testing.expectEqual(0, engine.pager.reserved_pages);
            try testing.expect(!engine.replication_fenced);
            failing.fail_index = std.math.maxInt(usize);
            try apply_received(&gate, &env, 2);
        }
        try image(&engine, "a", fixture.post7);
        try image(&engine, "b", fixture.post7);
        try testing.expectEqual(2, engine.applied.position.index);
        try testing.expectEqualSlices(u8, fixture.reply, engine.sessions.map.get(fixture.tx_id).?.commit_reply());
    }
    try testing.expect(failures >= 10);
}

test "durable apply: a failed redo fsync fences and reopening applies the entry once" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    defer sync_mode = .none;
    var env = try Environment.init(io);
    defer env.deinit();
    var out: [65536]u8 = undefined;
    _ = try receive(&env, 2, fixture.batch(2), &out);
    var vtable = io.vtable.*;
    vtable.fileSync = sync_hook;
    {
        var engine = try env.open(gpa);
        defer engine.deinit();
        try testing.expectEqual(2, engine.applied.position.index);
    }
    var env2 = try Environment.init(io);
    defer env2.deinit();
    {
        var engine = try env2.open(gpa);
        defer engine.deinit();
        _ = try receive(&env2, 2, fixture.batch(2), &out);
        var gate = try apply.Gate.init_durable(gpa, &engine, &env2.ledger);
        defer gate.deinit();
        install_io(&engine, &env2.ledger, .{ .userdata = io.userdata, .vtable = &vtable });
        sync_mode = .fail_wal;
        try testing.expectError(error.InputOutput, apply_received(&gate, &env2, 2));
        try testing.expect(engine.replication_fenced);
        try testing.expectEqual(1, engine.applied.position.index);
        try testing.expectEqual(0, engine.get_collection("d", "a").?.doc_count);
        try testing.expectError(error.EngineFenced, apply_received(&gate, &env2, 2));
        sync_mode = .none;
    }
    var recovered = try env2.open(gpa);
    defer recovered.deinit();
    try image(&recovered, "a", fixture.post7);
    try testing.expectEqual(2, recovered.applied.position.index);
    try testing.expectEqual(1, recovered.get_collection("d", "a").?.doc_count);
}

fn packing_batch(
    allocator: std.mem.Allocator,
    first: i32,
    count: usize,
    time: u64,
) !outcome.Batch {
    const padding = try allocator.alloc(u8, 65536);
    @memset(padding, 'x');
    const operations = try allocator.alloc(outcome.Operation, count);
    for (operations, 0..) |*operation, i| {
        const id = first + @as(i32, @intCast(i));
        operation.* = .{
            .action = .insert,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .cluster_time = time,
            .key = try row_bytes(allocator, id, null),
            .post_image = try encode(allocator, &.{
                .{ .key = "_id", .value = .{ .int32 = id } },
                .{ .key = "v", .value = .{ .int32 = id } },
                .{ .key = "pad", .value = .{ .string = padding } },
            }),
        };
    }
    const statements = try allocator.alloc(@import("session.zig").Session.Recorded, 1);
    statements[0] = .{ .stmt_id = 0, .outcome = .{ .n = @intCast(count) } };
    return .{
        .cluster_time = time,
        .wall_ms = @intCast(time),
        .operations = operations,
        .history = .{
            .mode = .retry,
            .session_id = fixture.retry_id,
            .txn_number = @intCast(time),
            .last_use_ms = @intCast(time),
        },
        .statements = statements,
    };
}

fn packing_rows(engine: *db.Engine, count: usize, time: u64) !void {
    const coll = engine.get_collection("d", "a").?;
    const secondary = coll.find_index("v_1").?;
    try testing.expectEqual(count, coll.doc_count);
    try testing.expectEqual(count, coll.id_index.entry_count);
    try testing.expectEqual(count, secondary.entry_count);
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(gpa);
    for (0..count) |number| {
        key.clearRetainingCapacity();
        const id: i32 = @intCast(number);
        try bson.encode_key(.{ .int32 = id }, gpa, &key);
        const off = coll.id_index.lookup_exact(key.items) orelse return error.DocumentMissing;
        try testing.expectEqual(off, secondary.lookup_exact(key.items).?);
        var doc = try bson.Document.parse(gpa, try coll.doc_bytes(off));
        defer doc.deinit();
        try testing.expectEqual(id, doc.get("_id").?.int32);
        try testing.expectEqual(id, doc.get("v").?.int32);
        const padding = doc.get("pad").?.string;
        try testing.expectEqual(65536, padding.len);
        try testing.expect(std.mem.allEqual(u8, padding, 'x'));
    }
    const history_row = engine.sessions.map.get(fixture.retry_id).?;
    try testing.expectEqual(@as(i64, @intCast(time)), history_row.txn_number);
    try testing.expectEqual(@as(u32, 64), history_row.at(0).outcome.n);
    try testing.expectEqual(time, engine.applied.position.index);
    try testing.expectEqualDeep(identity, engine.log.identity.?);
    try testing.expectEqual(0, engine.pager.reserved_pages);
    try testing.expectEqual(0, engine.pager.reserved_retirements);
}

fn packing_bound(engine: *db.Engine) !void {
    const live = engine.live_bytes;
    const allocated = engine.pager.allocated_bytes();
    const apparent = try engine.pager.file.length(engine.io);
    std.debug.print("packing: live={d} alloc_tail={d} file={d}\n", .{
        live, allocated, apparent,
    });
    try testing.expect(allocated <= live * 13 / 10);
    try testing.expect(apparent <= live * 13 / 10);
}

test "prepared packing: whole batches stay dense across checkpoint and native reopen" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init_limits(threaded.io(), 8 * 1024 * 1024, 64 * 1024 * 1024);
    defer env.deinit();
    var seed_arena = std.heap.ArenaAllocator.init(gpa);
    defer seed_arena.deinit();
    try seed_unique(&env, seed_arena.allocator());
    const output = try gpa.alloc(u8, 8 * 1024 * 1024);
    defer gpa.free(output);
    const scratch = try gpa.alloc(u8, 8 * 1024 * 1024);
    defer gpa.free(scratch);
    {
        var engine = try env.open(gpa);
        defer engine.deinit();
        var gate = try apply.Gate.init_durable(gpa, &engine, &env.ledger);
        defer gate.deinit();
        for (3..11) |number| {
            var arena = std.heap.ArenaAllocator.init(gpa);
            defer arena.deinit();
            const first: i32 = @intCast((number - 3) * 64);
            const batch = try packing_batch(arena.allocator(), first, 64, number);
            const bytes = try outcome.encode(output, scratch, batch);
            try env.ledger.append(.{ .index = number, .term = 2 }, batch.kind, bytes);
            try env.ledger.sync();
            try gate.apply_durable(try env.ledger.journal.anchor(number), batch.kind, bytes);
            try engine.checkpoint();
        }
        try packing_rows(&engine, 512, 10);
        try packing_bound(&engine);
    }
    for (0..2) |_| {
        var engine = try env.open(gpa);
        defer engine.deinit();
        try packing_rows(&engine, 512, 10);
        try packing_bound(&engine);
        try engine.checkpoint();
    }
}

test "prepared packing: large frozen batch publishes without allocation after durability" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try Environment.init_limits(io, 8 * 1024 * 1024, 32 * 1024 * 1024);
    defer env.deinit();
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    try seed_unique(&env, arena.allocator());
    var failing = testing.FailingAllocator.init(gpa, .{});
    var engine = try env.open(failing.allocator());
    defer engine.deinit();
    try engine.checkpoint();
    var gate = try apply.Gate.init(failing.allocator(), &engine, &env.ledger);
    defer gate.deinit();
    const output = try gpa.alloc(u8, 8 * 1024 * 1024);
    defer gpa.free(output);
    const scratch = try gpa.alloc(u8, 8 * 1024 * 1024);
    defer gpa.free(scratch);
    const batch = try packing_batch(arena.allocator(), 0, 64, 3);
    const bytes = try outcome.encode(output, scratch, batch);
    var vtable = io.vtable.*;
    vtable.fileSync = sync_hook;
    install_io(&engine, &env.ledger, .{ .userdata = io.userdata, .vtable = &vtable });
    sync_mode = .deny_after_journal;
    denied_allocator = &failing;
    var clamp: Clamp = .{ .pager = engine.pager };
    publication_clamp = &clamp;
    defer {
        clamp.restore();
        publication_clamp = null;
        sync_mode = .none;
        denied_allocator = null;
        failing.fail_index = std.math.maxInt(usize);
        failing.resize_fail_index = std.math.maxInt(usize);
    }
    _ = try gate.append_apply(.{ .index = 3, .term = 2 }, batch.kind, bytes);
    try testing.expect(!failing.has_induced_failure);
    try testing.expectEqual(failing.fail_index, failing.alloc_index);
    try testing.expectEqual(failing.resize_fail_index, failing.resize_index);
    try packing_rows(&engine, 64, 3);
}

var packing_length_error: ?std.Io.File.SetLengthError = null;

fn packing_set_length(
    userdata: ?*anyopaque,
    file: std.Io.File,
    length: u64,
) std.Io.File.SetLengthError!void {
    if (packing_length_error) |err| return err;
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    return file.setLength(threaded.io(), length);
}

fn packing_unchanged(engine: *db.Engine, env: *Environment, wal_bytes: u64) !void {
    const coll = engine.get_collection("d", "a").?;
    try testing.expectEqual(0, coll.doc_count);
    try testing.expectEqual(0, coll.id_index.entry_count);
    try testing.expectEqual(0, coll.find_index("v_1").?.entry_count);
    try testing.expectEqual(0, engine.sessions.map.count());
    try testing.expectEqual(2, engine.applied.position.index);
    try testing.expectEqual(2, env.ledger.journal.durable.index);
    try testing.expectEqual(wal_bytes, try engine.log.file.length(engine.io));
    try testing.expectEqual(0, engine.dead_bytes);
    try testing.expectEqual(0, coll.slab_tail);
    try testing.expectEqual(0, coll.slab_end);
    try testing.expectEqual(0, engine.pager.reserved_pages);
    try testing.expectEqual(0, engine.pager.reserved_retirements);
    try testing.expect(!engine.replication_fenced);
}

test "prepared packing: repeated growth and cancellation failures preserve whole entry" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try Environment.init_limits(io, 12 * 1024 * 1024, 32 * 1024 * 1024);
    defer env.deinit();
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    try seed_unique(&env, arena.allocator());
    var engine = try env.open(gpa);
    defer engine.deinit();
    var gate = try apply.Gate.init(gpa, &engine, &env.ledger);
    defer gate.deinit();
    const output = try gpa.alloc(u8, 12 * 1024 * 1024);
    defer gpa.free(output);
    const scratch = try gpa.alloc(u8, 12 * 1024 * 1024);
    defer gpa.free(scratch);
    const batch = try packing_batch(arena.allocator(), 0, 140, 3);
    const bytes = try outcome.encode(output, scratch, batch);
    const wal_bytes = try engine.log.file.length(io);
    var vtable = io.vtable.*;
    vtable.fileSetLength = packing_set_length;
    install_io(&engine, &env.ledger, .{ .userdata = io.userdata, .vtable = &vtable });
    defer packing_length_error = null;
    for ([_]std.Io.File.SetLengthError{
        error.FileTooBig, error.FileTooBig, error.Canceled,
    }) |err| {
        packing_length_error = err;
        try testing.expectError(
            err,
            gate.append_apply(.{ .index = 3, .term = 2 }, batch.kind, bytes),
        );
        try packing_unchanged(&engine, &env, wal_bytes);
    }
    packing_length_error = null;
    _ = try gate.append_apply(.{ .index = 3, .term = 2 }, batch.kind, bytes);
    try testing.expectEqual(140, engine.get_collection("d", "a").?.doc_count);
    try testing.expectEqual(3, engine.applied.position.index);
    try testing.expectEqual(140, engine.sessions.map.get(fixture.retry_id).?.at(0).outcome.n);
    try engine.checkpoint();
}

test "prepared packing: failed run bookkeeping preserves the old cursor and permits retry" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var failures: usize = 0;
    for (0..16) |fail_at| {
        var env = try Environment.init(io);
        defer env.deinit();
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        try seed_unique(&env, arena.allocator());
        var failing = testing.FailingAllocator.init(gpa, .{});
        var engine = try env.open(failing.allocator());
        defer engine.deinit();
        {
            var gate = try apply.Gate.init(failing.allocator(), &engine, &env.ledger);
            defer gate.deinit();
            _ = try submit(&gate, 3, fixture.batch(2));
        }
        const coll = engine.get_collection("d", "a").?;
        // Force both window-map creation and run-list growth to allocate.
        try coll.slab_runs.shrinkToLen(failing.allocator());
        const old_tail = coll.slab_tail;
        const old_end = coll.slab_end;
        const old_used = coll.slab_used;
        const old_dead = engine.dead_bytes;
        const wal_bytes = try engine.log.file.length(io);
        failing.fail_index = failing.alloc_index + fail_at;
        if (engine.reserve_resolved_slab(coll, 4 * 1024 * 1024 + 64)) |_| {
            engine.pager.release_reservation(&coll.hold);
            if (!failing.has_induced_failure) break;
        } else |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            failures += 1;
            engine.pager.release_reservation(&coll.hold);
            failing.fail_index = std.math.maxInt(usize);
            try testing.expectEqual(old_tail, coll.slab_tail);
            try testing.expectEqual(old_end, coll.slab_end);
            try testing.expectEqual(old_used, coll.slab_used);
            try testing.expectEqual(old_dead, engine.dead_bytes);
            try testing.expectEqual(wal_bytes, try engine.log.file.length(io));
            try testing.expectEqual(3, env.ledger.journal.durable.index);
            try image(&engine, "a", fixture.post7);
            try image(&engine, "b", fixture.post7);
            try engine.reserve_resolved_slab(coll, 4 * 1024 * 1024 + 64);
            engine.pager.release_reservation(&coll.hold);
            try testing.expectEqual(old_dead + old_end - old_tail, engine.dead_bytes);
            try testing.expectEqual(0, engine.pager.reserved_pages);
            try testing.expectEqual(0, engine.pager.reserved_retirements);
        }
    }
    std.debug.print("packing bookkeeping failures={d}\n", .{failures});
    try testing.expect(failures >= 2 and failures < 16);
}
