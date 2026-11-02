const std = @import("std");
const db = @import("db.zig");
const bson = @import("bson.zig");
const materialization = @import("materialization.zig");
const ledger_mod = @import("repl_ledger.zig");
const fixture = @import("repl_recovery_fixture.zig");
const session = @import("session.zig");
const outcome = @import("repl_outcome.zig");
const redo = @import("repl_redo.zig");
const repl_sessions = @import("repl_sessions.zig");
const recovery = @import("repl_recovery.zig");
const testing = std.testing;
const gpa = testing.allocator;
const identity: materialization.Identity = .{
    .cluster = @splat(1),
    .member = @splat(2),
    .generation = @splat(3),
};

const Fixture = struct {
    tmp: testing.TmpDir,
    directory: []u8,
    path: []u8,
    io: std.Io,
    ledger: ledger_mod.Ledger,

    fn init(io: std.Io) !Fixture {
        return init_capacity(io, 4096);
    }

    fn init_capacity(io: std.Io, payload_bytes: u32) !Fixture {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const directory = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}", .{tmp.sub_path});
        errdefer gpa.free(directory);
        const path = try std.fmt.allocPrint(gpa, "{s}/engine.log", .{directory});
        errdefer gpa.free(path);
        const ledger = try ledger_mod.Ledger.create(gpa, io, directory, .{
            .cluster = identity.cluster,
            .member = identity.member,
        }, .{ .payload_bytes_max = payload_bytes, .file_bytes_max = 4 * 1024 * 1024 });
        return .{ .tmp = tmp, .directory = directory, .path = path, .io = io, .ledger = ledger };
    }

    fn deinit(self: *Fixture) void {
        self.ledger.close();
        self.tmp.cleanup();
        gpa.free(self.path);
        gpa.free(self.directory);
    }

    fn open(self: *Fixture) !db.Engine {
        var engine = try db.Engine.open_recovery(gpa, self.io, self.path, identity, &self.ledger);
        engine.single_fiber = true;
        return engine;
    }
};

fn expect_error(expected: anyerror, result: anyerror!db.Engine) !void {
    var engine = result catch |err| {
        try testing.expectEqual(expected, err);
        return;
    };
    defer engine.deinit();
    return error.TestExpectedError;
}

fn expect_image(engine: *db.Engine, coll: []const u8, bytes: []const u8) !void {
    var encoded: std.ArrayListUnmanaged(u8) = .empty;
    defer encoded.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &encoded);
    const actual = engine.get_doc("d", coll, encoded.items) orelse return error.DocumentMissing;
    try testing.expectEqualSlices(u8, bytes, actual);
}

fn expect_history(engine: *db.Engine) !void {
    try testing.expectEqual(4, engine.applied.position.index);
    try testing.expectEqual(4, engine.clock.read(engine.io));
    try expect_image(engine, "a", fixture.post100);
    try expect_image(engine, "b", fixture.post7);
    const retry = engine.sessions.map.get(fixture.retry_id) orelse return error.HistoryMissing;
    try testing.expectEqual(1, retry.count());
    try testing.expectEqual(9, retry.at(0).stmt_id);
    const result = retry.at(0).outcome;
    try testing.expectEqual(1, result.n);
    try testing.expectEqual(1, result.n_modified);
    try testing.expectEqualSlices(u8, fixture.post8, result.doc);
    const transaction = engine.sessions.map.get(fixture.tx_id) orelse return error.CommitMissing;
    try testing.expectEqual(@import("session.zig").TxnState.committed, transaction.txn_state);
    try testing.expectEqualSlices(u8, fixture.reply, transaction.commit_reply());
    try testing.expect(engine.recovery_context == null and !engine.replaying_outcome);
}

fn encode_document(allocator: std.mem.Allocator, pairs: []const bson.Pair) ![]const u8 {
    var bytes: std.ArrayListUnmanaged(u8) = .empty;
    try bson.write_doc(pairs, allocator, &bytes);
    return bytes.items;
}

fn append_batch(env: *Fixture, index: u64, input: outcome.Batch) !void {
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const bytes = try outcome.encode(&output, &scratch, input);
    try env.ledger.append(.{ .index = index, .term = 2 }, input.kind, bytes);
    try env.ledger.sync();
}

fn append_retry(env: *Fixture, index: u64, id: u8, txn: i64, time_ms: i64) !void {
    try append_batch(env, index, .{
        .cluster_time = index,
        .wall_ms = time_ms,
        .operations = &.{},
        .history = .{
            .mode = .retry,
            .session_id = @splat(id),
            .txn_number = txn,
            .last_use_ms = time_ms,
        },
        .statements = &.{.{ .stmt_id = 0, .outcome = .{ .n = 1, .doc = fixture.post8 } }},
    });
}

fn append_session_update(
    env: *Fixture,
    index: u64,
    mode: repl_sessions.Mode,
    time_ms: i64,
    ids: []const session.Id,
) !void {
    var buffer: [4096]u8 = undefined;
    const bytes = try repl_sessions.encode(&buffer, .{
        .mode = mode,
        .cluster_time = 0,
        .wall_ms = time_ms,
        .ids = ids,
    });
    try env.ledger.append(.{ .index = index, .term = 2 }, .outcome, bytes);
    try env.ledger.sync();
}

const JournalReads = struct {
    io: std.Io,
    calls: u32 = 0,

    fn read(
        userdata: ?*anyopaque,
        file: std.Io.File,
        data: []const []u8,
        offset: u64,
    ) std.Io.File.ReadPositionalError!usize {
        const self: *JournalReads = @ptrCast(@alignCast(userdata.?));
        self.calls += 1;
        return self.io.vtable.fileReadPositional(self.io.userdata, file, data, offset);
    }
};

test "redo recovery: sequential suffix bounds journal reads across a checkpoint" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try env.ledger.save_term_vote(2, @splat(1));
    for (1..5) |index| try fixture.append(&env.ledger, index, 2);
    {
        var engine = try env.open();
        defer engine.deinit();
        try engine.checkpoint();
    }
    for (5..133) |index| {
        try env.ledger.append(.{ .index = index, .term = 2 }, .noop, "barrier");
    }
    try env.ledger.sync();
    const io = env.ledger.journal.io;
    var reads: JournalReads = .{ .io = io };
    var vtable = io.vtable.*;
    vtable.fileReadPositional = JournalReads.read;
    env.ledger.journal.io = .{ .userdata = &reads, .vtable = &vtable };
    defer env.ledger.journal.io = io;
    var engine = try env.open();
    defer engine.deinit();
    try testing.expectEqual(@as(u64, 132), engine.applied.position.index);
    try expect_image(&engine, "a", fixture.post100);
    try expect_image(&engine, "b", fixture.post7);
    const retry = engine.sessions.map.get(fixture.retry_id).?;
    try testing.expectEqualSlices(u8, fixture.post8, retry.at(0).outcome.doc);
    try testing.expect(reads.calls <= 3 * 128 + 100);
}

fn append_retained_statement(
    env: *Fixture,
    index: u64,
    txn: i64,
    time_ms: i64,
    stmt_id: i32,
) !void {
    try append_batch(env, index, .{
        .cluster_time = index,
        .wall_ms = time_ms,
        .operations = &.{},
        .explicit_retirement = true,
        .history = .{
            .mode = .retry,
            .session_id = @splat(10),
            .txn_number = txn,
            .last_use_ms = time_ms,
        },
        .statements = &.{.{ .stmt_id = stmt_id, .outcome = .{ .n = 1, .doc = fixture.post8 } }},
    });
}

test "session metadata epochs preserve old replies even without an intervening touch" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try env.ledger.save_term_vote(2, @splat(1));
    try append_retained_statement(&env, 1, 7, 1, 0);
    try append_retained_statement(&env, 2, 7, session.default_idle_timeout_ms + 2, 1);
    for (0..3) |iteration| {
        var engine = try env.open();
        defer engine.deinit();
        const row = engine.sessions.map.get(@splat(10)).?;
        try testing.expectEqual(@as(usize, 2), row.count());
        try testing.expectEqual(@as(i32, 0), row.at(0).stmt_id);
        try testing.expectEqual(@as(i32, 1), row.at(1).stmt_id);
        if (iteration == 1) try engine.checkpoint();
    }
}

test "session metadata epochs refuse a lower floor without explicit retirement" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try env.ledger.save_term_vote(2, @splat(1));
    try append_retained_statement(&env, 1, 7, 1, 0);
    try append_retained_statement(&env, 2, 0, session.default_idle_timeout_ms + 2, 0);
    try expect_error(error.StaleReplicationHistory, env.open());
}

test "session metadata dispatch cannot be mistaken for an empty prepared document outcome" {
    var buffer: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    for ([_]repl_sessions.Mode{ .touch, .retire }) |mode| {
        const bytes = try repl_sessions.encode(&buffer, .{
            .mode = mode,
            .cluster_time = 7,
            .wall_ms = 8,
            .ids = &.{@splat(10)},
        });
        const view = try outcome.open(.outcome, bytes, &scratch);
        try testing.expectEqual(mode, view.session_update.?.mode);
        try testing.expectEqual(@as(u64, 7), view.cluster_time);
        try testing.expect(view.history == null);
        var operations = view.operations();
        var statements = view.statements();
        try testing.expect((try operations.next()) == null);
        try testing.expect((try statements.next()) == null);
        try testing.expect(!try @import("repl_prepare.zig").supports(view));
    }
}

test "session metadata: explicit retirement bounds recovery and survives checkpoints" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try env.ledger.save_term_vote(2, @splat(1));
    try append_retry(&env, 1, 10, 7, 1);
    try append_retry(&env, 2, 11, 8, 1);
    try append_session_update(&env, 3, .retire, 2, &.{@splat(10)});
    try append_retry(&env, 4, 12, 9, 2);
    for (0..3) |iteration| {
        var engine = try db.Engine.open_recovery_options(
            gpa,
            env.io,
            env.path,
            identity,
            &env.ledger,
            .{ .session_capacity = 2 },
        );
        defer engine.deinit();
        try testing.expect(!engine.sessions.map.contains(@splat(10)));
        try testing.expectEqual(@as(u32, 2), engine.sessions.live(env.io));
        for ([_]u8{ 11, 12 }) |id| {
            const row = engine.sessions.map.get(@splat(id)).?;
            try testing.expectEqualSlices(u8, fixture.post8, row.at(0).outcome.doc);
        }
        if (iteration == 1) try engine.checkpoint();
    }
}

test "session metadata: leases retain exact replies without inventing session intent" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try env.ledger.save_term_vote(2, @splat(1));
    const timeout = session.default_idle_timeout_ms;
    try append_retry(&env, 1, 10, 7, 1);
    try append_session_update(&env, 2, .touch, timeout, &.{ @splat(10), @splat(99) });
    try append_session_update(&env, 3, .touch, timeout - 1, &.{@splat(10)});
    {
        var engine = try env.open();
        defer engine.deinit();
        try testing.expect(!engine.sessions.map.contains(@splat(99)));
        try testing.expectEqual(timeout, engine.sessions.map.get(@splat(10)).?.last_use_ms);
    }
    try append_batch(&env, 4, .{
        .cluster_time = 4,
        .wall_ms = timeout + 1,
        .operations = &.{},
        .history = .{
            .mode = .retry,
            .session_id = @splat(10),
            .txn_number = 7,
            .last_use_ms = timeout + 1,
        },
        .statements = &.{.{ .stmt_id = 1, .outcome = .{ .n = 1, .doc = fixture.post100 } }},
    });
    var engine = try env.open();
    defer engine.deinit();
    const row = engine.sessions.map.get(@splat(10)).?;
    try testing.expectEqual(@as(u32, 1), engine.sessions.live(env.io));
    try testing.expectEqual(@as(usize, 2), row.count());
    try testing.expectEqual(@as(i64, 7), row.txn_number);
    try testing.expectEqualSlices(u8, fixture.post8, row.at(0).outcome.doc);
    try testing.expectEqualSlices(u8, fixture.post100, row.at(1).outcome.doc);
}

test "session metadata: retirement validates every owner before redo or deletion" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try env.ledger.save_term_vote(2, @splat(1));
    try append_retry(&env, 1, 10, 7, 1);
    try append_retry(&env, 2, 11, 8, 1);
    var engine = try env.open();
    defer engine.deinit();
    const held = try engine.sessions.checkout(env.io, @splat(11), 8, 1);
    var checked_out = true;
    defer if (checked_out) engine.sessions.checkin(env.io, held, 1);
    try append_session_update(&env, 3, .retire, 2, &.{ @splat(10), @splat(11) });
    var context = try recovery.Context.init(gpa, &env.ledger, identity, .{});
    defer context.deinit(gpa);
    const anchor = try env.ledger.journal.anchor(3);
    const entry = try env.ledger.journal.read(3);
    const before_seq = engine.seq;
    const before_wal = engine.log.end_pos;
    try testing.expectError(error.SessionBusy, context.redo_entry(
        &engine,
        anchor,
        entry.kind,
        entry.payload,
    ));
    try testing.expect(engine.sessions.map.contains(@splat(10)));
    try testing.expectEqual(before_seq, engine.seq);
    try testing.expectEqual(before_wal, engine.log.end_pos);
    try testing.expect(!engine.replication_fenced);
    engine.sessions.checkin(env.io, held, 1);
    checked_out = false;
    try context.redo_entry(&engine, anchor, entry.kind, entry.payload);
    try testing.expectEqual(@as(u32, 0), engine.sessions.live(env.io));
    try testing.expectEqualDeep(anchor, engine.applied);
}

fn session_sync_failure(userdata: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    try file.sync(threaded.io());
    return error.NoSpaceLeft;
}

test "session metadata: uncertain native fsync never publishes retirement" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try Fixture.init(io);
    defer env.deinit();
    try env.ledger.save_term_vote(2, @splat(1));
    try append_retry(&env, 1, 10, 7, 1);
    {
        var engine = try env.open();
        defer engine.deinit();
        try append_session_update(&env, 2, .retire, 2, &.{@splat(10)});
        var context = try recovery.Context.init(gpa, &env.ledger, identity, .{});
        defer context.deinit(gpa);
        const anchor = try env.ledger.journal.anchor(2);
        const entry = try env.ledger.journal.read(2);
        var vtable = io.vtable.*;
        vtable.fileSync = session_sync_failure;
        engine.io = .{ .userdata = io.userdata, .vtable = &vtable };
        engine.log.io = engine.io;
        defer {
            engine.io = io;
            engine.log.io = io;
        }
        try testing.expectError(error.NoSpaceLeft, context.redo_entry(
            &engine,
            anchor,
            entry.kind,
            entry.payload,
        ));
        try testing.expect(engine.replication_fenced);
        try testing.expect(engine.sessions.map.contains(@splat(10)));
        try testing.expectEqual(@as(u64, 1), engine.applied.position.index);
    }
    var recovered = try env.open();
    defer recovered.deinit();
    try testing.expectEqual(@as(u32, 0), recovered.sessions.live(io));
    try testing.expectEqual(@as(u64, 2), recovered.applied.position.index);
}

test "redo recovery: session expiry permits a lower transaction number after idle timeout" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try env.ledger.save_term_vote(2, @splat(1));
    try append_retry(&env, 1, 10, 99, 1);
    try append_retry(&env, 2, 10, 0, session.default_idle_timeout_ms + 1);
    for (0..3) |iteration| {
        var engine = try env.open();
        defer engine.deinit();
        const row = engine.sessions.map.get(@splat(10)).?;
        try testing.expectEqual(@as(i64, 0), row.txn_number);
        try testing.expectEqualSlices(u8, fixture.post8, row.at(0).outcome.doc);
        if (iteration == 1) try engine.checkpoint();
    }
}

test "redo recovery: session expiry: unexpired transaction floors survive backwards wall time" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try env.ledger.save_term_vote(2, @splat(1));
    const timeout = session.default_idle_timeout_ms;
    try append_retry(&env, 1, 10, 99, timeout + 1);
    try append_retry(&env, 2, 10, 0, timeout);
    try expect_error(error.StaleReplicationHistory, env.open());
}

fn credential(allocator: std.mem.Allocator, stored: []const u8) ![]const u8 {
    const salt: [16]u8 = @splat(44);
    const server: [32]u8 = @splat(66);
    return encode_document(allocator, &.{
        .{ .key = "iterations", .value = .{ .int32 = 1 } },
        .{ .key = "salt", .value = .{ .binary = .{ .subtype = 0, .data = &salt } } },
        .{ .key = "storedKey", .value = .{ .binary = .{ .subtype = 0, .data = stored } } },
        .{ .key = "serverKey", .value = .{ .binary = .{ .subtype = 0, .data = &server } } },
        .{ .key = "roles", .value = .{ .binary = .{ .subtype = 0, .data = &.{} } } },
    });
}

fn append_metadata(env: *Fixture, allocator: std.mem.Allocator) !void {
    const index_spec = try encode_document(allocator, &.{
        .{ .key = "name", .value = .{ .string = "v_1" } },
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "v", .value = .{ .int32 = 1 } }} } },
        .{ .key = "unique", .value = .{ .bool = true } },
    });
    const description = try encode_document(allocator, &.{
        .{
            .key = "updatedFields",
            .value = .{ .doc = &.{.{ .key = "v", .value = .{ .int32 = 8 } }} },
        },
        .{ .key = "removedFields", .value = .{ .array = &.{} } },
        .{ .key = "truncatedArrays", .value = .{ .array = &.{} } },
    });
    const stored: [32]u8 = @splat(55);
    const user = try credential(allocator, &stored);
    try append_batch(env, 3, .{ .cluster_time = 3, .wall_ms = 3, .operations = &.{
        .{
            .action = .update,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .cluster_time = 3,
            .key = fixture.key,
            .post_image = fixture.post8,
            .detail = description,
        },
        .{
            .action = .create_index,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .cluster_time = 3,
            .detail = index_spec,
        },
        .{
            .action = .user_upsert,
            .ns = .{ .db = "admin", .coll = "u" },
            .cluster_time = 3,
            .detail = user,
        },
    } });
}

fn append_drops(env: *Fixture, allocator: std.mem.Allocator) !void {
    const name = try encode_document(allocator, &.{
        .{ .key = "name", .value = .{ .string = "v_1" } },
    });
    const stored: [32]u8 = @splat(67);
    const user = try credential(allocator, &stored);
    try append_batch(env, 4, .{ .cluster_time = 4, .wall_ms = 4, .operations = &.{
        .{
            .action = .user_upsert,
            .ns = .{ .db = "admin", .coll = "u" },
            .cluster_time = 4,
            .detail = user,
        },
        .{
            .action = .drop_index,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .cluster_time = 4,
            .detail = name,
        },
        .{
            .action = .rename_collection,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .replaced_id = fixture.coll_b,
            .to = .{ .db = "d", .coll = "b" },
            .cluster_time = 4,
        },
        .{
            .action = .delete,
            .ns = .{ .db = "d", .coll = "b" },
            .collection_id = fixture.coll_a,
            .cluster_time = 4,
            .key = fixture.key,
        },
        .{
            .action = .drop_collection,
            .ns = .{ .db = "d", .coll = "b" },
            .collection_id = fixture.coll_a,
            .cluster_time = 4,
        },
        .{ .action = .drop_database, .ns = .{ .db = "d", .coll = "" }, .cluster_time = 4 },
        .{ .action = .user_drop, .ns = .{ .db = "admin", .coll = "u" }, .cluster_time = 4 },
    } });
}

test "redo recovery: all twelve actions restore UUIDs, indexes and stored credentials strictly" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    try fixture.seed(&env.ledger, 2);
    try append_metadata(&env, arena.allocator());
    {
        var engine = try env.open();
        defer engine.deinit();
        try expect_image(&engine, "a", fixture.post8);
        const coll = engine.get_collection("d", "a").?;
        try testing.expectEqualSlices(u8, &fixture.coll_a, &coll.uuid.?);
        try testing.expect(coll.find_index("v_1").?.unique);
        const user = engine.users.credential(env.io, "admin", "u").?;
        try testing.expect(std.mem.allEqual(u8, user.stored(), 55));
        try engine.checkpoint();
    }
    try append_drops(&env, arena.allocator());
    for (0..2) |_| {
        var engine = try env.open();
        defer engine.deinit();
        try testing.expectEqual(4, engine.applied.position.index);
        try testing.expect(!engine.dbs.contains("d"));
        try testing.expect(engine.users.credential(env.io, "admin", "u") == null);
    }
}

test "redo recovery: full transaction and exact earlier retry reply survive WAL and checkpoint" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try fixture.seed(&env.ledger, 4);
    for (0..3) |iteration| {
        var engine = try env.open();
        defer engine.deinit();
        try expect_history(&engine);
        try testing.expectEqual(4, engine.seq);
        if (iteration == 1) {
            try engine.sessions.restore(env.io, @splat(90), 1, 1, &.{
                .{ .stmt_id = 0, .outcome = .{ .incomplete = true } },
            });
            try testing.expect(engine.sessions.map.get(@as([16]u8, @splat(90))).?.at(0)
                .outcome.incomplete);
            try engine.checkpoint();
            try testing.expectEqual(80, try engine.log.file.length(env.io));
            try testing.expectEqual(4, engine.pager.loaded.seq);
        }
        if (iteration == 2) {
            try testing.expect(engine.sessions.map.get(@as([16]u8, @splat(90))).?.at(0)
                .outcome.incomplete);
        }
    }
}

test "redo recovery: strict history capacity failure never returns a partial Engine" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try fixture.seed(&env.ledger, 4);
    try expect_error(error.TooManySessions, db.Engine.open_recovery_options(
        gpa,
        env.io,
        env.path,
        identity,
        &env.ledger,
        .{ .session_capacity = 1 },
    ));
    var engine = try env.open();
    defer engine.deinit();
    try expect_history(&engine);
}

test "redo recovery: exact duplicate anchor is a validated no-op after checkpoint" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try fixture.seed(&env.ledger, 4);
    {
        var engine = try env.open();
        defer engine.deinit();
        try engine.checkpoint();
        const anchor = try env.ledger.journal.anchor(4);
        const entry = try env.ledger.journal.read(4);
        var output: [4096]u8 = undefined;
        var scratch: [4096]u8 = undefined;
        const bytes = try redo.encode(
            &output,
            identity.generation,
            anchor,
            entry.kind,
            entry.payload,
            &scratch,
        );
        try engine.log.append_redo(bytes, 5);
        try engine.log.sync();
    }
    var engine = try env.open();
    defer engine.deinit();
    try expect_history(&engine);
    try testing.expectEqual(5, engine.seq);
}

test "redo recovery: checkpoint ahead of truncated journal is refused" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try fixture.seed(&env.ledger, 4);
    {
        var engine = try env.open();
        defer engine.deinit();
        try engine.checkpoint();
    }
    try env.ledger.truncate_after(3);
    try expect_error(error.AppliedAheadOfJournal, env.open());
}

test "redo recovery: same index on a different branch does not adopt losing WAL" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try fixture.seed(&env.ledger, 3);
    {
        var engine = try env.open();
        defer engine.deinit();
    }
    try env.ledger.truncate_after(2);
    try env.ledger.save_term_vote(3, @splat(1));
    try fixture.append(&env.ledger, 3, 3);
    try expect_error(error.AppliedAnchorMismatch, env.open());
}

test "redo recovery: matching anchor cannot authorize different payload bytes" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    {
        var engine = try env.open();
        defer engine.deinit();
    }
    try fixture.seed(&env.ledger, 1);
    const anchor = try env.ledger.journal.anchor(1);
    var changed = fixture.batch(1).operations[0];
    changed.collection_id[0] ^= 1;
    var payload: [4096]u8 = undefined;
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const bytes = try outcome.encode(&payload, &scratch, .{
        .cluster_time = 1,
        .wall_ms = 1,
        .operations = &.{changed},
    });
    var log = try @import("storage.zig").Log.open_recovery(gpa, env.io, env.path, identity);
    defer log.close();
    const record = try redo.encode(&output, identity.generation, anchor, .outcome, bytes, &scratch);
    try log.append_redo(record, 1);
    try log.sync();
    try expect_error(error.RedoJournalMismatch, env.open());
}

test "redo recovery: read-only transaction and zero-change retry are complete redo units" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try fixture.seed(&env.ledger, 4);
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const inputs = [_]outcome.Batch{
        .{
            .cluster_time = 5,
            .wall_ms = 5,
            .operations = &.{},
            .history = .{
                .mode = .retry,
                .session_id = @splat(9),
                .txn_number = 9,
                .last_use_ms = 5,
            },
            .statements = &.{.{ .stmt_id = 0, .outcome = .{} }},
        },
        .{
            .kind = .transaction,
            .cluster_time = 6,
            .wall_ms = 6,
            .operations = &.{},
            .history = .{
                .mode = .transaction,
                .session_id = @splat(10),
                .txn_number = 10,
                .last_use_ms = 6,
                .commit_reply = fixture.reply,
            },
        },
    };
    for (inputs, 5..) |input, index| {
        const bytes = try outcome.encode(&output, &scratch, input);
        try env.ledger.append(.{ .index = index, .term = 2 }, input.kind, bytes);
    }
    try env.ledger.sync();
    {
        var engine = try env.open();
        defer engine.deinit();
        try testing.expectEqual(6, engine.applied.position.index);
        try engine.checkpoint();
    }
    var engine = try env.open();
    defer engine.deinit();
    const tx = engine.sessions.map.get(@as([16]u8, @splat(10))).?;
    try testing.expectEqualSlices(u8, fixture.reply, tx.commit_reply());
    const retry = engine.sessions.map.get(@as([16]u8, @splat(9))).?;
    try testing.expectEqual(0, retry.at(0).outcome.n);
    try expect_image(&engine, "a", fixture.post100);
}

test "redo recovery: live mutation and undurable journal tails are refused" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try fixture.seed(&env.ledger, 2);
    {
        var engine = try env.open();
        defer engine.deinit();
        var post = try bson.Document.parse(gpa, fixture.post100);
        defer post.deinit();
        var gen = bson.ObjectIdGen.init(env.io);
        try testing.expectError(error.UnjournaledMutation, engine.replace("d", "a", &post, &gen));
        try expect_image(&engine, "a", fixture.post7);
    }
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const bytes = try outcome.encode(&output, &scratch, fixture.batch(3));
    try env.ledger.append(.{ .index = 3, .term = 2 }, .outcome, bytes);
    try expect_error(error.UndurableJournalTail, env.open());
}

test "redo recovery: checkpoint-covered records still validate generation" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try fixture.seed(&env.ledger, 4);
    {
        var engine = try env.open();
        defer engine.deinit();
        try engine.checkpoint();
        const anchor = try env.ledger.journal.anchor(4);
        const entry = try env.ledger.journal.read(4);
        var output: [4096]u8 = undefined;
        var scratch: [4096]u8 = undefined;
        const bytes = try redo.encode(
            &output,
            @splat(99),
            anchor,
            entry.kind,
            entry.payload,
            &scratch,
        );
        try engine.log.append_redo(bytes, 4);
        try engine.log.sync();
    }
    try expect_error(error.RedoGenerationMismatch, env.open());
}

test "redo recovery: late unsupported option is refused before the whole redo unit is persisted" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try fixture.seed(&env.ledger, 1);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const spec = try encode_document(arena.allocator(), &.{
        .{ .key = "name", .value = .{ .string = "v_1" } },
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "v", .value = .{ .int32 = 1 } }} } },
        .{ .key = "weights", .value = .{ .doc = &.{} } },
    });
    try append_batch(&env, 2, .{ .cluster_time = 2, .wall_ms = 2, .operations = &.{
        fixture.batch(2).operations[0],
        .{
            .action = .create_index,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .cluster_time = 2,
            .detail = spec,
        },
    } });
    try expect_error(error.UnsupportedReplicationIndexOption, env.open());
    try env.ledger.truncate_after(1);
    var engine = try env.open();
    defer engine.deinit();
    try testing.expectEqual(1, engine.applied.position.index);
    try testing.expectEqual(0, engine.get_collection("d", "a").?.doc_count);
}

const RecordCount = struct {
    count: u32 = 0,
    bytes_max: usize = 0,

    fn raw(ctx: *anyopaque, record: @import("storage.zig").Record, bytes: []const u8) !void {
        const self: *RecordCount = @ptrCast(@alignCast(ctx));
        self.count += 1;
        self.bytes_max = @max(self.bytes_max, bytes.len);
        try testing.expectEqual(self.count, record.seq);
        try testing.expectEqual(@import("storage.zig").record_type_redo, record.type);
    }

    fn document(_: *anyopaque, _: @import("storage.zig").Record, doc: *bson.Document) !void {
        defer {
            doc.deinit();
            gpa.destroy(doc);
        }
        return error.UnexpectedDocumentRecord;
    }
};

fn large_post(allocator: std.mem.Allocator) ![]const u8 {
    const padding = try allocator.alloc(u8, 300000);
    for (padding, 0..) |*byte, index| byte.* = "abcd"[index % 4];
    return encode_document(allocator, &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "payload", .value = .{ .string = padding } },
    });
}

test "redo recovery: a large post-image and exact retry reply remain one oversized WAL record" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init_capacity(threaded.io(), 1024 * 1024);
    defer env.deinit();
    try fixture.seed(&env.ledger, 1);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const allocator = arena.allocator();
    const post = try large_post(allocator);
    const output = try allocator.alloc(u8, 1024 * 1024);
    const scratch = try allocator.alloc(u8, 1024 * 1024);
    const payload = try outcome.encode(output, scratch, .{
        .cluster_time = 2,
        .wall_ms = 2,
        .operations = &.{
            .{
                .action = .insert,
                .ns = .{ .db = "d", .coll = "a" },
                .collection_id = fixture.coll_a,
                .cluster_time = 2,
                .key = fixture.key,
                .post_image = post,
            },
        },
        .history = .{
            .mode = .retry,
            .session_id = fixture.retry_id,
            .txn_number = 8,
            .last_use_ms = 2,
        },
        .statements = &.{.{ .stmt_id = 9, .outcome = .{ .n = 1, .doc = post } }},
    });
    try env.ledger.append(.{ .index = 2, .term = 2 }, .outcome, payload);
    try env.ledger.sync();
    for (0..2) |_| {
        var engine = try env.open();
        defer engine.deinit();
        try expect_image(&engine, "a", post);
        const saved = engine.sessions.map.get(fixture.retry_id).?.at(0).outcome;
        try testing.expectEqualSlices(u8, post, saved.doc);
        var count: RecordCount = .{};
        try engine.log.replay_recovery(&count, RecordCount.document, RecordCount.raw, 0);
        try testing.expectEqual(2, count.count);
        try testing.expect(count.bytes_max > @import("storage.zig").block_target);
    }
}

test "redo recovery: conflicting repeated statement reply prevents opening" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try fixture.seed(&env.ledger, 4);
    try append_batch(&env, 5, .{
        .cluster_time = 5,
        .wall_ms = 5,
        .operations = &.{},
        .history = .{
            .mode = .retry,
            .session_id = fixture.retry_id,
            .txn_number = 8,
            .last_use_ms = 5,
        },
        .statements = &.{.{ .stmt_id = 9, .outcome = .{ .n = 1, .doc = fixture.post100 } }},
    });
    try expect_error(error.ConflictingStatementReply, env.open());
}

test "redo recovery: a longer torn WAL suffix is removed before shorter journal catch-up" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try fixture.seed(&env.ledger, 2);
    var torn_length: u64 = 0;
    {
        var engine = try env.open();
        defer engine.deinit();
        const garbage: [65536]u8 = @splat(0);
        try engine.log.file.writePositionalAll(env.io, &garbage, engine.log.end_pos);
        try engine.log.file.sync(env.io);
        torn_length = try engine.log.file.length(env.io);
    }
    try fixture.append(&env.ledger, 3, 2);
    try env.ledger.sync();
    for (0..2) |_| {
        var engine = try env.open();
        defer engine.deinit();
        try testing.expectEqual(3, engine.applied.position.index);
        try expect_image(&engine, "a", fixture.post8);
        try expect_image(&engine, "b", fixture.post7);
        try testing.expect(try engine.log.file.length(env.io) < torn_length);
        try testing.expectEqual(engine.log.end_pos, try engine.log.file.length(env.io));
    }
}

test "redo recovery: standalone long LZ4 matches replay without counter overflow" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = try @import("storage.zig").TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const bytes = try large_post(arena.allocator());
    {
        var engine = try db.Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        var document = try bson.Document.parse(gpa, bytes);
        defer document.deinit();
        var gen = bson.ObjectIdGen.init(io);
        try engine.insert("d", "a", &document, &gen);
        try engine.commit();
    }
    var engine = try db.Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    try expect_image(&engine, "a", bytes);
    try testing.expect(!engine.log.redo_enabled);
}
