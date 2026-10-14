const std = @import("std");
const db = @import("db.zig");
const bson = @import("bson.zig");
const storage = @import("storage.zig");
const materialization = @import("materialization.zig");
const testing = std.testing;
const gpa = testing.allocator;
const identity: materialization.Identity = .{
    .cluster = @splat(0x11),
    .member = @splat(0x22),
    .generation = @splat(0x33),
};

fn open_engine(io: std.Io, path: []const u8) !db.Engine {
    var engine = try db.Engine.open_materialized(gpa, io, path, identity);
    engine.single_fiber = true;
    return engine;
}

fn uuid_of(engine: *db.Engine, name: []const u8) ![16]u8 {
    const collection = engine.get_collection("d", name) orelse return error.CollectionMissing;
    return collection.uuid orelse error.IdentityMissing;
}

fn expect_uuid(engine: *db.Engine, name: []const u8, uuid: [16]u8) !void {
    const actual = try uuid_of(engine, name);
    try testing.expectEqualSlices(u8, &uuid, &actual);
}

/// Clean up an unexpectedly accepted Engine instead of formatting its entire
/// internal graph in expectError's failure message (which can itself crash).
fn expect_open_error(expected: anyerror, result: anyerror!db.Engine) !void {
    var engine = result catch |err| {
        try testing.expectEqual(expected, err);
        return;
    };
    defer engine.deinit();
    return error.TestExpectedError;
}

fn document(id: i32, value: i32, pairs: *[2]bson.Pair) bson.Document {
    pairs.* = .{
        .{ .key = "_id", .value = .{ .int32 = id } },
        .{ .key = "v", .value = .{ .int32 = value } },
    };
    return .{ .arena = undefined, .pairs = pairs };
}

test "materialization: standalone bytes and explicit format isolation" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = try storage.TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var log = try storage.Log.open(gpa, io, tmp.path);
        defer log.close();
        var bytes: [16]u8 = undefined;
        try testing.expectEqual(16, try log.file.readPositionalAll(io, &bytes, 0));
        try testing.expectEqualSlices(u8, &.{
            0x47, 0x4f, 0x4c, 0x4d, 1, 1, 0, 0, 0, 0, 4, 0, 0, 0, 0, 0,
        }, &bytes);
    }
    try testing.expectError(
        error.InvalidLog,
        storage.Log.open_materialized(gpa, io, tmp.path, identity),
    );
    var clustered = try storage.TmpLog.init(gpa);
    defer clustered.deinit(gpa);
    {
        var engine = try open_engine(io, clustered.path);
        defer engine.deinit();
    }
    try expect_open_error(
        error.MaterializationFormatMismatch,
        db.Engine.open(gpa, io, clustered.path),
    );
}

test "materialization: header binds every identity and checksum" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = try storage.TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var log = try storage.Log.open_materialized(gpa, io, tmp.path, identity);
        defer log.close();
    }
    for (0..3) |field| {
        var wrong = identity;
        switch (field) {
            0 => wrong.cluster[0] ^= 1,
            1 => wrong.member[0] ^= 1,
            2 => wrong.generation[0] ^= 1,
            else => unreachable,
        }
        try expect_open_error(
            error.MaterializationIdentityMismatch,
            db.Engine.open_materialized(gpa, io, tmp.path, wrong),
        );
    }
    var invalid = identity;
    invalid.generation = @splat(0);
    try expect_open_error(
        error.InvalidMaterializationIdentity,
        db.Engine.open_materialized(gpa, io, tmp.path, invalid),
    );
    const file = try std.Io.Dir.cwd().openFile(io, tmp.path, .{ .mode = .read_write });
    defer file.close(io);
    try file.writePositionalAll(io, &.{0xff}, 17);
    try file.sync(io);
    try expect_open_error(error.InvalidLog, open_engine(io, tmp.path));
}

test "materialization: WAL preserves empty and renamed namespaces, recreation is new" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = try storage.TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var first: [16]u8 = undefined;
    var recreated: [16]u8 = undefined;
    var empty: [16]u8 = undefined;
    {
        var engine = try open_engine(io, tmp.path);
        defer engine.deinit();
        _ = try engine.get_or_create_collection("d", "empty");
        empty = try uuid_of(&engine, "empty");
        var pairs: [2]bson.Pair = undefined;
        const doc = document(1, 1, &pairs);
        var gen = bson.ObjectIdGen.init(io);
        try engine.insert("d", "c", &doc, &gen);
        first = try uuid_of(&engine, "c");
        try engine.rename_collection("d", "c", "d", "moved", false);
        try expect_uuid(&engine, "moved", first);
        _ = try engine.get_or_create_collection("d", "c");
        recreated = try uuid_of(&engine, "c");
        try testing.expect(!std.mem.eql(u8, &first, &recreated));
        try engine.commit();
    }
    {
        var engine = try open_engine(io, tmp.path);
        defer engine.deinit();
        try expect_uuid(&engine, "empty", empty);
        try expect_uuid(&engine, "moved", first);
        try expect_uuid(&engine, "c", recreated);
        try testing.expectEqual(1, engine.get_collection("d", "moved").?.doc_count);
        try testing.expect(try engine.drop_collection("d", "c"));
        _ = try engine.get_or_create_collection("d", "c");
        const next = try uuid_of(&engine, "c");
        try testing.expect(!std.mem.eql(u8, &recreated, &next));
        recreated = next;
        try engine.commit();
    }
    var engine = try open_engine(io, tmp.path);
    defer engine.deinit();
    try expect_uuid(&engine, "c", recreated);
    try expect_uuid(&engine, "moved", first);
}

test "materialization: checkpoint truncation and physical rebuild preserve identity" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = try storage.TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var uuid: [16]u8 = undefined;
    {
        var engine = try open_engine(io, tmp.path);
        defer engine.deinit();
        var gen = bson.ObjectIdGen.init(io);
        var pairs: [2]bson.Pair = undefined;
        const doc = document(1, 0, &pairs);
        try engine.insert("d", "c", &doc, &gen);
        uuid = try uuid_of(&engine, "c");
        try engine.checkpoint();
        try testing.expectEqual(storage.materialized_header_len, try engine.log.file.length(io));
    }
    {
        var engine = try open_engine(io, tmp.path);
        defer engine.deinit();
        try expect_uuid(&engine, "c", uuid);
        const epoch = engine.get_collection("d", "c").?.layout_epoch;
        var gen = bson.ObjectIdGen.init(io);
        for (1..101) |value| {
            var pairs: [2]bson.Pair = undefined;
            const doc = document(1, @intCast(value), &pairs);
            _ = try engine.replace("d", "c", &doc, &gen);
        }
        try engine.compact();
        try testing.expect(engine.get_collection("d", "c").?.layout_epoch != epoch);
        try expect_uuid(&engine, "c", uuid);
    }
    var engine = try open_engine(io, tmp.path);
    defer engine.deinit();
    try expect_uuid(&engine, "c", uuid);
    try testing.expectEqual(1, engine.get_collection("d", "c").?.doc_count);
}

test "materialization: data cannot invent a missing namespace identity" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = try storage.TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try open_engine(io, tmp.path);
        defer engine.deinit();
    }
    {
        var log = try storage.Log.open_materialized(gpa, io, tmp.path, identity);
        defer log.close();
        const bytes = [_]u8{ 14, 0, 0, 0, 16, '_', 'i', 'd', 0, 1, 0, 0, 0, 0 };
        try log.append_upsert("d", "c", &bytes, 1, null);
        try log.sync();
    }
    try expect_open_error(error.InvalidCollectionIdentity, open_engine(io, tmp.path));
}

test "materialization: catalog cannot adopt a foreign Engine generation" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = try storage.TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try open_engine(io, tmp.path);
        defer engine.deinit();
        _ = try engine.get_or_create_collection("d", "c");
        try engine.checkpoint();
        const wm = engine.pager.loaded;
        const offset = @as(u64, wm.catalog_page) << @import("pager.zig").page_shift;
        const original = engine.pager.bytes(offset, @intCast(wm.catalog_len));
        const bytes = try gpa.dupe(u8, original);
        defer gpa.free(bytes);
        // Valid checksum, same cluster/member, but a different generation.
        bytes[8 + 32] ^= 1;
        std.mem.writeInt(
            u64,
            bytes[bytes.len - 8 ..][0..8],
            std.hash.XxHash3.hash(0, bytes[0 .. bytes.len - 8]),
            .little,
        );
        try engine.pager.file.writePositionalAll(io, bytes, offset);
        try engine.pager.file.sync(io);
    }
    try expect_open_error(error.MaterializationIdentityMismatch, open_engine(io, tmp.path));
}

test "materialization: duplicate UUID is refused after partial WAL restoration" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = try storage.TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try open_engine(io, tmp.path);
        defer engine.deinit();
        _ = try engine.get_or_create_collection("d", "c");
        const uuid = try uuid_of(&engine, "c");
        var bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer bytes.deinit(gpa);
        try bson.write_doc(&.{.{
            .key = "uuid",
            .value = .{ .binary = .{ .subtype = 4, .data = &uuid } },
        }}, gpa, &bytes);
        try engine.log.append_collection_identity("d", "other", bytes.items, engine.seq + 1);
        try engine.log.sync();
    }
    try expect_open_error(error.DuplicateCollectionIdentity, open_engine(io, tmp.path));
}

test "materialization: missing data and foreign pager cannot silently become an empty Engine" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = try storage.TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try open_engine(io, tmp.path);
        defer engine.deinit();
        _ = try engine.get_or_create_collection("d", "c");
        try engine.checkpoint();
    }
    const path = try std.fmt.allocPrint(gpa, "{s}.data", .{tmp.path});
    defer gpa.free(path);
    const file = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
    defer file.close(io);
    var header: [32]u8 = undefined;
    try testing.expectEqual(32, try file.readPositionalAll(io, &header, 0));
    header[8] ^= 1;
    std.mem.writeInt(u64, header[24..32], std.hash.XxHash3.hash(0, header[0..24]), .little);
    try file.writePositionalAll(io, &header, 0);
    try file.sync(io);
    try expect_open_error(error.DatabaseMismatch, open_engine(io, tmp.path));
    try file.setLength(io, 0);
    try file.sync(io);
    try expect_open_error(error.MissingMaterializationData, open_engine(io, tmp.path));
    try std.Io.Dir.cwd().deleteFile(io, path);
    try expect_open_error(error.MissingMaterializationData, open_engine(io, tmp.path));
}
