const std = @import("std");
const db = @import("db.zig");
const bson = @import("bson.zig");
const archive = @import("repl_snapshot.zig");
const image = @import("repl_snapshot_engine.zig");
const journal = @import("repl_journal.zig");
const ledger_mod = @import("repl_ledger.zig");
const materialization = @import("materialization.zig");
const fixture = @import("repl_recovery_fixture.zig");
const outcome = @import("repl_outcome.zig");
const testing = std.testing;
const gpa = testing.allocator;
const empty_doc = &[_]u8{ 5, 0, 0, 0, 0 };
const identity: materialization.Identity = .{
    .cluster = @splat(1),
    .member = @splat(2),
    .generation = @splat(3),
};

const Environment = struct {
    tmp: testing.TmpDir,
    directory: []u8,
    path: []u8,
    snapshot_path: []u8,
    io: std.Io,
    ledger: ledger_mod.Ledger,
    id: materialization.Identity,

    fn init(io: std.Io, id: materialization.Identity) !Environment {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const directory = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}", .{tmp.sub_path});
        errdefer gpa.free(directory);
        const path = try std.fmt.allocPrint(gpa, "{s}/engine.log", .{directory});
        errdefer gpa.free(path);
        const snapshot_path = try std.fmt.allocPrint(gpa, "{s}/snapshot", .{directory});
        errdefer gpa.free(snapshot_path);
        const ledger = try ledger_mod.Ledger.create(gpa, io, directory, .{
            .cluster = id.cluster,
            .member = id.member,
        }, .{ .payload_bytes_max = 65536, .file_bytes_max = 4 * 1024 * 1024 });
        return .{
            .tmp = tmp,
            .directory = directory,
            .path = path,
            .snapshot_path = snapshot_path,
            .io = io,
            .ledger = ledger,
            .id = id,
        };
    }

    fn deinit(self: *Environment) void {
        self.ledger.close();
        self.tmp.cleanup();
        gpa.free(self.path);
        gpa.free(self.snapshot_path);
        gpa.free(self.directory);
    }

    fn set_base(self: *Environment, base: journal.Anchor) !void {
        self.ledger.journal.close();
        try self.tmp.dir.deleteFile(self.io, ledger_mod.journal_name);
        const path = try std.fmt.allocPrint(gpa, "{s}/{s}", .{
            self.directory, ledger_mod.journal_name,
        });
        defer gpa.free(path);
        self.ledger.journal = try journal.Journal.create_after(gpa, self.io, path, .{
            .cluster = self.id.cluster,
            .member = self.id.member,
        }, .{ .payload_bytes_max = 65536, .file_bytes_max = 4 * 1024 * 1024 }, base);
        // Test-only fresh install: the source already certified this anchor.
        // A normal term-only save must not regress the new journal's protection.
        var state = (try self.ledger.state.snapshot()).state;
        if (state.current_term < base.position.term) {
            state.current_term = base.position.term;
            state.voted_for = @splat(0);
        }
        state.committed = base;
        try self.ledger.state.save(state);
    }

    fn open(self: *Environment, reader: ?*archive.Reader) !db.Engine {
        return db.Engine.open_recovery_options(
            gpa,
            self.io,
            self.path,
            self.id,
            &self.ledger,
            .{ .snapshot_reader = reader },
        );
    }

    fn export_image(self: *Environment, engine: *db.Engine) !archive.Descriptor {
        const base = (try self.ledger.snapshot()).state.committed;
        var writer = try archive.Writer.create(self.io, self.snapshot_path, .{
            .identity = .{ .cluster = identity.cluster, .snapshot = @splat(7) },
            .base = base,
            .engine_seq = engine.seq,
            .cluster_time = engine.clock.read(self.io),
            .applied_time = engine.clock.read(self.io),
        }, 16 * 1024 * 1024);
        defer writer.close();
        return image.write(engine, base, &writer, empty_doc);
    }
};

fn encode(a: std.mem.Allocator, pairs: []const bson.Pair) ![]const u8 {
    var bytes: std.ArrayListUnmanaged(u8) = .empty;
    try bson.write_doc(pairs, a, &bytes);
    return bytes.items;
}

fn append_catalog(env: *Environment) !void {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const operations = try catalog_operations(arena.allocator());
    for (operations) |*operation| operation.cluster_time = 5;
    var output: [65536]u8 = undefined;
    var scratch: [65536]u8 = undefined;
    const bytes = try outcome.encode(&output, &scratch, .{
        .cluster_time = 5,
        .wall_ms = 5,
        .operations = operations,
    });
    try env.ledger.append(.{ .index = 5, .term = 2 }, .outcome, bytes);
    try env.ledger.sync();
}

fn catalog_operations(a: std.mem.Allocator) ![]outcome.Operation {
    const sticky = try encode(a, &.{
        .{ .key = "name", .value = .{ .string = "sticky" } },
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "items", .value = .{ .int32 = 1 } }} } },
    });
    const partial = try encode(a, &.{
        .{ .key = "name", .value = .{ .string = "partial" } },
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "v", .value = .{ .int32 = -1 } }} } },
        .{ .key = "unique", .value = .{ .bool = true } },
        .{ .key = "partialFilterExpression", .value = .{ .doc = &.{.{
            .key = "v",
            .value = .{ .doc = &.{.{ .key = "$gte", .value = .{ .int32 = 0 } }} },
        }} } },
    });
    const post = try encode(a, &.{
        .{ .key = "_id", .value = .{ .int32 = 2 } },
        .{ .key = "items", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } },
        .{ .key = "v", .value = .{ .int32 = 200 } },
    });
    const key = try encode(a, &.{.{ .key = "_id", .value = .{ .int32 = 2 } }});
    const credential = try credential_bytes(a);
    return a.dupe(outcome.Operation, &.{
        .{
            .action = .create_index,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .detail = sticky,
        },
        .{
            .action = .create_index,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .detail = partial,
        },
        .{
            .action = .user_upsert,
            .ns = .{ .db = "admin", .coll = "alice" },
            .detail = credential,
        },
        .{
            .action = .insert,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .key = key,
            .post_image = post,
        },
        .{
            .action = .delete,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .key = key,
        },
    });
}

fn credential_bytes(a: std.mem.Allocator) ![]const u8 {
    const credential = try @import("scram.zig").derive(
        .sha256,
        "alice",
        "secret",
        "0123456789abcdef0123456789ab",
        4096,
    );
    const roles = try encode(a, &.{.{ .key = "roles", .value = .{ .array = &.{.{ .doc = &.{
        .{ .key = "role", .value = .{ .string = "readWrite" } },
        .{ .key = "db", .value = .{ .string = "d" } },
    } }} } }});
    return encode(a, &.{
        .{ .key = "iterations", .value = .{ .int32 = @intCast(credential.iterations) } },
        .{ .key = "salt", .value = .{ .binary = .{
            .subtype = 0,
            .data = credential.salt_bytes(),
        } } },
        .{ .key = "storedKey", .value = .{ .binary = .{
            .subtype = 0,
            .data = credential.stored(),
        } } },
        .{ .key = "serverKey", .value = .{ .binary = .{
            .subtype = 0,
            .data = credential.server(),
        } } },
        .{ .key = "roles", .value = .{ .binary = .{ .subtype = 0, .data = roles } } },
    });
}

fn expect_catalog(source: *db.Engine, target: *db.Engine) !void {
    const source_coll = source.get_collection("d", "a").?;
    const target_coll = target.get_collection("d", "a").?;
    try testing.expect(source_coll.find_index("sticky").?.multikey);
    try testing.expect(target_coll.find_index("sticky").?.multikey);
    try testing.expectEqual(source_coll.indexes.items.len, target_coll.indexes.items.len);
    for (source_coll.indexes.items) |ix| {
        const actual = target_coll.find_index(ix.name) orelse return error.IndexMissing;
        try testing.expect(@import("index.zig").Index.spec_equal(ix, actual));
        try testing.expectEqual(ix.count(), actual.count());
    }
    const original = source.users.credential(source.io, "admin", "alice").?;
    const restored = target.users.credential(target.io, "admin", "alice").?;
    try testing.expectEqualSlices(u8, original.stored(), restored.stored());
    try testing.expectEqualSlices(u8, original.server(), restored.server());
    const source_user = source.users.map.get("admin\x00alice").?;
    const target_user = target.users.map.get("admin\x00alice").?;
    try testing.expectEqualSlices(u8, source_user.roles, target_user.roles);
}

test "snapshot Engine image preserves catalog credentials grants and sticky multikey state" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var source = try Environment.init(io, identity);
    defer source.deinit();
    try fixture.seed(&source.ledger, 4);
    try append_catalog(&source);
    try source.ledger.nominate_commit(5);
    var engine = try source.open(null);
    defer engine.deinit();
    const descriptor = try source.export_image(&engine);
    var target = try Environment.init(io, identity);
    defer target.deinit();
    try target.set_base(descriptor.base);
    const buffer = try gpa.alloc(u8, journal.payload_bytes_limit);
    defer gpa.free(buffer);
    var reader = try archive.Reader.open(
        io,
        source.snapshot_path,
        identity.cluster,
        buffer,
        16 * 1024 * 1024,
    );
    defer reader.close();
    {
        var restored = try target.open(&reader);
        defer restored.deinit();
        try expect_catalog(&engine, &restored);
        try restored.checkpoint();
    }
    var reopened = try target.open(null);
    defer reopened.deinit();
    try expect_catalog(&engine, &reopened);
}

fn expect_doc(engine: *db.Engine, coll: []const u8, expected: []const u8) !void {
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &key);
    const bytes = engine.get_doc("d", coll, key.items) orelse return error.DocumentMissing;
    try testing.expectEqualSlices(u8, expected, bytes);
}

fn expect_history(engine: *db.Engine) !void {
    const retry = engine.sessions.map.get(fixture.retry_id) orelse return error.HistoryMissing;
    try testing.expectEqual(@as(usize, 1), retry.count());
    try testing.expectEqual(@as(i32, 9), retry.at(0).stmt_id);
    try testing.expectEqualSlices(u8, fixture.post8, retry.at(0).outcome.doc);
    const transaction = engine.sessions.map.get(fixture.tx_id) orelse return error.HistoryMissing;
    try testing.expectEqualSlices(u8, fixture.reply, transaction.commit_reply());
    try testing.expectEqualSlices(u8, &fixture.coll_a, &engine.get_collection("d", "a").?.uuid.?);
}

test "snapshot Engine image restores another member and survives checkpoint without old journal" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var source = try Environment.init(io, identity);
    defer source.deinit();
    try fixture.seed(&source.ledger, 4);
    try source.ledger.nominate_commit(4);
    var engine = try source.open(null);
    defer engine.deinit();
    const descriptor = try source.export_image(&engine);
    var target = try Environment.init(io, .{
        .cluster = identity.cluster,
        .member = @splat(9),
        .generation = @splat(10),
    });
    defer target.deinit();
    try target.set_base(descriptor.base);
    const buffer = try gpa.alloc(u8, journal.payload_bytes_limit);
    defer gpa.free(buffer);
    var reader = try archive.Reader.open(
        io,
        source.snapshot_path,
        identity.cluster,
        buffer,
        4 * 1024 * 1024,
    );
    defer reader.close();
    {
        var restored = try target.open(&reader);
        defer restored.deinit();
        try testing.expectEqualDeep(descriptor.base, restored.applied);
        try testing.expectEqual(descriptor.engine_seq, restored.seq);
        try testing.expectEqual(descriptor.cluster_time, restored.clock.read(io));
        try expect_doc(&restored, "a", fixture.post100);
        try expect_doc(&restored, "b", fixture.post7);
        try expect_history(&restored);
        try restored.checkpoint();
    }
    var reopened = try target.open(null);
    defer reopened.deinit();
    try expect_doc(&reopened, "a", fixture.post100);
    try expect_history(&reopened);
    try testing.expectError(error.JournalPositionMissing, target.ledger.journal.read(1));
}

fn append_tail(env: *Environment) !void {
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const bytes = try outcome.encode(&output, &scratch, .{
        .cluster_time = 5,
        .wall_ms = 5,
        .operations = &.{.{
            .action = .replace,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .key = fixture.key,
            .post_image = fixture.post7,
            .cluster_time = 5,
        }},
    });
    try env.ledger.append(.{ .index = 5, .term = 2 }, .outcome, bytes);
    try env.ledger.sync();
    try env.ledger.nominate_commit(5);
}

test "snapshot Engine image is required before replaying the retained tail" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var source = try Environment.init(io, identity);
    defer source.deinit();
    try fixture.seed(&source.ledger, 4);
    try source.ledger.nominate_commit(4);
    var engine = try source.open(null);
    defer engine.deinit();
    const descriptor = try source.export_image(&engine);
    var target = try Environment.init(io, identity);
    defer target.deinit();
    try target.set_base(descriptor.base);
    try append_tail(&target);
    try testing.expectError(error.SnapshotRequired, target.open(null));
    const buffer = try gpa.alloc(u8, journal.payload_bytes_limit);
    defer gpa.free(buffer);
    var reader = try archive.Reader.open(
        io,
        source.snapshot_path,
        identity.cluster,
        buffer,
        4 * 1024 * 1024,
    );
    defer reader.close();
    var restored = try target.open(&reader);
    defer restored.deinit();
    try testing.expectEqual(@as(u64, 5), restored.applied.position.index);
    try testing.expectEqual(descriptor.engine_seq + 1, restored.seq);
    try expect_doc(&restored, "a", fixture.post7);
    try expect_history(&restored);
}

test "snapshot Engine export refuses a speculative suffix before producing a valid archive" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var source = try Environment.init(io, identity);
    defer source.deinit();
    try fixture.seed(&source.ledger, 4);
    try source.ledger.nominate_commit(3);
    var engine = try source.open(null);
    defer engine.deinit();
    try testing.expectError(error.SnapshotNotCommitted, source.export_image(&engine));
    var buffer: [65536]u8 = undefined;
    try testing.expectError(error.InvalidSnapshot, archive.Reader.open(
        io,
        source.snapshot_path,
        identity.cluster,
        &buffer,
        16 * 1024 * 1024,
    ));
    try testing.expectEqual(@as(u64, 4), source.ledger.journal.tail.position.index);
    try expect_doc(&engine, "a", fixture.post100);
}

test "session metadata is refused as a portable image state frame" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const repl_sessions = @import("repl_sessions.zig");
    for ([_]repl_sessions.Mode{ .touch, .retire }) |mode| {
        var env = try Environment.init(io, identity);
        defer env.deinit();
        const base: journal.Anchor = .{
            .position = .{ .index = 1, .term = 2 },
            .checksum = 123,
        };
        var writer = try archive.Writer.create(io, env.snapshot_path, .{
            .identity = .{ .cluster = identity.cluster, .snapshot = @splat(7) },
            .base = base,
            .engine_seq = 1,
            .cluster_time = 1,
            .applied_time = 1,
        }, 1024 * 1024);
        defer writer.close();
        try writer.append(.config, empty_doc);
        var metadata: [4096]u8 = undefined;
        const bytes = try repl_sessions.encode(&metadata, .{
            .mode = mode,
            .cluster_time = 1,
            .wall_ms = 1,
            .ids = &.{@splat(10)},
        });
        try writer.append(.outcome, bytes);
        _ = try writer.finish();
        try env.set_base(base);
        var buffer: [65536]u8 = undefined;
        var reader = try archive.Reader.open(
            io,
            env.snapshot_path,
            identity.cluster,
            &buffer,
            1024 * 1024,
        );
        defer reader.close();
        if (env.open(&reader)) |value| {
            var unexpected = value;
            unexpected.deinit();
            return error.TestExpectedError;
        } else |err| {
            try testing.expectEqual(error.InvalidSnapshot, err);
        }
        try testing.expectEqualDeep(base, env.ledger.journal.base);
    }
}

test "snapshot Engine restore rejects a different base before consuming the image" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var source = try Environment.init(io, identity);
    defer source.deinit();
    try fixture.seed(&source.ledger, 4);
    try source.ledger.nominate_commit(4);
    var engine = try source.open(null);
    defer engine.deinit();
    _ = try source.export_image(&engine);
    var target = try Environment.init(io, identity);
    defer target.deinit();
    try target.set_base(try source.ledger.journal.anchor(3));
    var buffer: [65536]u8 = undefined;
    var reader = try archive.Reader.open(
        io,
        source.snapshot_path,
        identity.cluster,
        &buffer,
        16 * 1024 * 1024,
    );
    defer reader.close();
    try testing.expectError(error.SnapshotAnchorMismatch, target.open(&reader));
    try testing.expectEqual(@as(u64, 0), reader.frames);
    try testing.expectEqual(@as(u64, 3), target.ledger.journal.base.position.index);
}

fn seed_long_history(engine: *db.Engine, id: [16]u8, count: u32) !void {
    const session = @import("session.zig");
    const statements = try gpa.alloc(session.Session.Recorded, count);
    defer gpa.free(statements);
    for (statements, 0..) |*statement, index| {
        statement.* = .{
            .stmt_id = @intCast(index),
            .outcome = .{ .n = 1, .incomplete = index % 2 == 0 },
        };
    }
    try engine.sessions.restore(engine.io, id, 19, 10, statements);
}

fn expect_long_history(engine: *db.Engine, id: [16]u8, count: u32) !void {
    const row = engine.sessions.map.get(id) orelse return error.HistoryMissing;
    try testing.expectEqual(count, row.count());
    for (0..count) |index| {
        const statement = row.at(index);
        try testing.expectEqual(@as(i32, @intCast(index)), statement.stmt_id);
        try testing.expectEqual(index % 2 == 0, statement.outcome.incomplete);
        try testing.expectEqual(@as(u32, 1), statement.outcome.n);
    }
}

test "snapshot Engine streams large history and preserves incomplete replies" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var source = try Environment.init(io, identity);
    defer source.deinit();
    try fixture.seed(&source.ledger, 4);
    try source.ledger.nominate_commit(4);
    var engine = try source.open(null);
    defer engine.deinit();
    const id: [16]u8 = @splat(70);
    const count = 100001;
    try seed_long_history(&engine, id, count);
    const descriptor = try source.export_image(&engine);
    var target = try Environment.init(io, identity);
    defer target.deinit();
    try target.set_base(descriptor.base);
    // History is larger than this buffer and is split at statement boundaries.
    var buffer: [65536]u8 = undefined;
    var reader = try archive.Reader.open(
        io,
        source.snapshot_path,
        identity.cluster,
        &buffer,
        16 * 1024 * 1024,
    );
    defer reader.close();
    {
        var restored = try target.open(&reader);
        defer restored.deinit();
        try expect_long_history(&restored, id, count);
        try restored.checkpoint();
    }
    var reopened = try target.open(null);
    defer reopened.deinit();
    try expect_long_history(&reopened, id, count);
}

const ReadFault = struct {
    io: std.Io,
    fail_at: u64,

    fn read(
        userdata: ?*anyopaque,
        file: std.Io.File,
        data: []const []u8,
        offset: u64,
    ) std.Io.File.ReadPositionalError!usize {
        const self: *ReadFault = @ptrCast(@alignCast(userdata.?));
        if (offset >= self.fail_at) return error.InputOutput;
        return self.io.vtable.fileReadPositional(self.io.userdata, file, data, offset);
    }
};

test "snapshot Engine failed private restore can retry without advancing journal authority" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var source = try Environment.init(io, identity);
    defer source.deinit();
    try fixture.seed(&source.ledger, 4);
    try source.ledger.nominate_commit(4);
    var engine = try source.open(null);
    defer engine.deinit();
    const descriptor = try source.export_image(&engine);
    var target = try Environment.init(io, identity);
    defer target.deinit();
    try target.set_base(descriptor.base);
    var buffer: [65536]u8 = undefined;
    {
        var reader = try archive.Reader.open(
            io,
            source.snapshot_path,
            identity.cluster,
            &buffer,
            16 * 1024 * 1024,
        );
        defer reader.close();
        defer reader.io = io;
        var fault: ReadFault = .{ .io = io, .fail_at = 500 };
        var vtable = io.vtable.*;
        vtable.fileReadPositional = ReadFault.read;
        reader.io = .{ .userdata = &fault, .vtable = &vtable };
        try testing.expectError(error.InputOutput, target.open(&reader));
        try testing.expect(reader.frames > 1);
    }
    try testing.expectEqualDeep(descriptor.base, target.ledger.journal.base);
    try testing.expectEqualDeep(descriptor.base, (try target.ledger.snapshot()).state.committed);
    var reader = try archive.Reader.open(
        io,
        source.snapshot_path,
        identity.cluster,
        &buffer,
        16 * 1024 * 1024,
    );
    defer reader.close();
    var restored = try target.open(&reader);
    defer restored.deinit();
    try expect_doc(&restored, "a", fixture.post100);
    try expect_history(&restored);
}

test "snapshot Engine checkpoint covers old redo records after journal prefix retirement" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var source = try Environment.init(io, identity);
    defer source.deinit();
    try fixture.seed(&source.ledger, 4);
    try source.ledger.nominate_commit(4);
    var engine = try source.open(null);
    const base = engine.applied;
    const file = try std.Io.Dir.cwd().openFile(io, source.path, .{});
    const bytes = try gpa.alloc(u8, @intCast((try file.stat(io)).size));
    defer gpa.free(bytes);
    try testing.expectEqual(bytes.len, try file.readPositionalAll(io, bytes, 0));
    file.close(io);
    try engine.checkpoint();
    engine.deinit();
    try source.set_base(base);
    // As after a crash between durable checkpoint publication and WAL
    // truncation: complete covered records still occupy the old WAL.
    const old = try std.Io.Dir.cwd().createFile(io, source.path, .{ .read = true });
    try old.writePositionalAll(io, bytes, 0);
    try old.sync(io);
    old.close(io);
    var reopened = try source.open(null);
    defer reopened.deinit();
    try testing.expectEqualDeep(base, reopened.applied);
    try expect_doc(&reopened, "a", fixture.post100);
    try expect_history(&reopened);
}
