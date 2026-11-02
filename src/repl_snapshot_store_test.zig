const std = @import("std");
const store_mod = @import("repl_snapshot_store.zig");
const archive = @import("repl_snapshot.zig");
const journal = @import("repl_journal.zig");
const ledger_mod = @import("repl_ledger.zig");
const db = @import("db.zig");
const bson = @import("bson.zig");
const fixture = @import("repl_recovery_fixture.zig");
const materialization = @import("materialization.zig");
const testing = std.testing;
const gpa = testing.allocator;
const identity: journal.Identity = .{ .cluster = @splat(1), .member = @splat(2) };
const engine_identity: materialization.Identity = .{
    .cluster = identity.cluster,
    .member = identity.member,
    .generation = @splat(3),
};
const options: journal.Options = .{ .payload_bytes_max = 65536, .file_bytes_max = 4 * 1024 * 1024 };
const empty_doc = &[_]u8{ 5, 0, 0, 0, 0 };

const Environment = struct {
    tmp: testing.TmpDir,
    root: []u8,
    directory: []u8,
    io: std.Io,
    ledger: ledger_mod.Ledger,
    ledger_open: bool = true,
    store: store_mod.Store,

    fn init(io: std.Io) !Environment {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const root = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}", .{tmp.sub_path});
        errdefer gpa.free(root);
        const directory = try std.fmt.allocPrint(gpa, "{s}/active", .{root});
        errdefer gpa.free(directory);
        try tmp.dir.createDirPath(io, "active");
        var ledger = try ledger_mod.Ledger.create(gpa, io, directory, identity, options);
        errdefer ledger.close();
        try fixture.seed(&ledger, 4);
        try ledger.nominate_commit(3);
        const store = try store_mod.Store.init(gpa, io, directory, 4 * 1024 * 1024);
        return .{
            .tmp = tmp,
            .root = root,
            .directory = directory,
            .io = io,
            .ledger = ledger,
            .store = store,
        };
    }

    fn deinit(self: *Environment) void {
        if (self.ledger_open) self.ledger.close();
        self.store.deinit();
        self.tmp.cleanup();
        gpa.free(self.directory);
        gpa.free(self.root);
    }

    fn close_ledger(self: *Environment) void {
        self.ledger.close();
        self.ledger_open = false;
    }

    fn reopen(self: *Environment) !void {
        if (self.ledger_open) self.close_ledger();
        self.ledger = try self.store.open_ledger(identity, options);
        self.ledger_open = true;
    }

    fn stage(self: *Environment, index: u64, uuid: u8) !archive.Descriptor {
        return @import("repl_snapshot_test_fixture.zig").stage(
            gpa,
            self.io,
            self.root,
            &self.store,
            index,
            uuid,
        );
    }

    fn recover(self: *Environment, name: []const u8) !db.Engine {
        var buffer: [65536]u8 = undefined;
        var reader = try self.store.open_archive(
            self.ledger.journal.base,
            identity.cluster,
            &buffer,
        );
        defer reader.close();
        const path = try std.fmt.allocPrint(gpa, "{s}/{s}.log", .{ self.directory, name });
        defer gpa.free(path);
        return db.Engine.open_recovery_options(
            gpa,
            self.io,
            path,
            engine_identity,
            &self.ledger,
            .{ .snapshot_reader = &reader },
        );
    }
};

fn expect_doc(engine: *db.Engine, expected: []const u8) !void {
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &key);
    const bytes = engine.get_doc("d", "a", key.items) orelse return error.DocumentMissing;
    try testing.expectEqualSlices(u8, expected, bytes);
    const transaction = engine.sessions.map.get(fixture.tx_id) orelse return error.HistoryMissing;
    try testing.expectEqualSlices(u8, fixture.reply, transaction.commit_reply());
}

test "snapshot store publication preserves voter and durable suffix and supports rollback" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const saved = try env.ledger.snapshot();
    const last = try env.ledger.journal.anchor(4);
    const descriptor = try env.stage(2, 7);
    var prepared = try env.store.prepare(identity.cluster);
    defer prepared.close();
    try env.store.publish(&env.ledger, &prepared);
    try testing.expectEqualDeep(saved, try env.ledger.snapshot());
    try testing.expectEqualDeep(descriptor.base, env.ledger.journal.base);
    try testing.expectEqualDeep(last, try env.ledger.journal.anchor(4));
    try testing.expectError(error.JournalPositionMissing, env.ledger.journal.read(1));
    try env.reopen();
    try testing.expectEqualDeep(saved, try env.ledger.snapshot());
    {
        var engine = try env.recover("recovered");
        defer engine.deinit();
        try expect_doc(&engine, fixture.post100);
    }
    try testing.expectError(error.CommittedPrefixProtected, env.ledger.truncate_after(2));
    try env.ledger.truncate_after(3);
    var repaired = try env.recover("rollback");
    defer repaired.deinit();
    try expect_doc(&repaired, fixture.post8);
}

test "snapshot store rejects an uncommitted base without altering active history" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const saved = try env.ledger.snapshot();
    const last = try env.ledger.journal.anchor(4);
    _ = try env.stage(4, 7);
    var prepared = try env.store.prepare(identity.cluster);
    defer prepared.close();
    try testing.expectError(error.SnapshotNotCommitted, env.store.publish(&env.ledger, &prepared));
    try testing.expectEqualDeep(saved, try env.ledger.snapshot());
    try testing.expectEqualDeep(last, try env.ledger.journal.anchor(4));
    try testing.expectEqual(@as(u64, 0), env.ledger.journal.base.position.index);
    try env.reopen();
    try testing.expectEqual(@as(u64, 4), env.ledger.journal.tail.position.index);
}

const FailPhase = struct {
    phase: store_mod.Phase,

    fn observe(context: *anyopaque, phase: store_mod.Phase) !void {
        const self: *FailPhase = @ptrCast(@alignCast(context));
        if (phase == self.phase) return error.InjectedFailure;
    }
};

test "snapshot store interrupted archive preparation retries an immutable orphan" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    _ = try env.stage(2, 7);
    var fault: FailPhase = .{ .phase = .archive_installed };
    env.store.observer = .{ .context = &fault, .observe = FailPhase.observe };
    try testing.expectError(error.InjectedFailure, env.store.prepare(identity.cluster));
    try testing.expect(!env.ledger.fenced);
    env.store.observer = null;
    _ = try env.stage(2, 8);
    var prepared = try env.store.prepare(identity.cluster);
    defer prepared.close();
    // The already durable archive is immutable; only the staging UUID differed.
    try testing.expectEqualSlices(
        u8,
        &(@as([16]u8, @splat(7))),
        &prepared.descriptor.identity.snapshot,
    );
    try env.store.publish(&env.ledger, &prepared);
    try env.reopen();
    var engine = try env.recover("retry");
    defer engine.deinit();
    try expect_doc(&engine, fixture.post100);
}

test "snapshot store uncertain active rename fences until reopen" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const saved = try env.ledger.snapshot();
    const descriptor = try env.stage(2, 7);
    var prepared = try env.store.prepare(identity.cluster);
    defer prepared.close();
    var fault: FailPhase = .{ .phase = .journal_installed };
    env.store.observer = .{ .context = &fault, .observe = FailPhase.observe };
    try testing.expectError(error.InjectedFailure, env.store.publish(&env.ledger, &prepared));
    try testing.expectError(error.LedgerFenced, env.ledger.snapshot());
    try testing.expectError(error.LedgerFenced, env.ledger.save_term_vote(3, @splat(4)));
    try testing.expectError(error.LedgerFenced, env.store.prune_archives(&env.ledger));
    env.store.observer = null;
    try env.reopen();
    try testing.expectEqualDeep(saved, try env.ledger.snapshot());
    try testing.expectEqualDeep(descriptor.base, env.ledger.journal.base);
    var engine = try env.recover("uncertain");
    defer engine.deinit();
    try expect_doc(&engine, fixture.post100);
}

fn read_file(io: std.Io, path: []const u8) ![]u8 {
    const file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    const bytes = try gpa.alloc(u8, @intCast((try file.stat(io)).size));
    errdefer gpa.free(bytes);
    try testing.expectEqual(bytes.len, try file.readPositionalAll(io, bytes, 0));
    return bytes;
}

fn write_file(io: std.Io, path: []const u8, bytes: []const u8) !void {
    const file = try std.Io.Dir.cwd().createFile(io, path, .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, bytes, 0);
    try file.sync(io);
}

fn expect_reopen_error(env: *Environment, expected: anyerror, size: u64) !void {
    var reopened = env.store.open_ledger(identity, options) catch |err| {
        try testing.expectEqual(expected, err);
        const file = try env.store.directory.openFile(env.io, ledger_mod.journal_name, .{});
        defer file.close(env.io);
        try testing.expectEqual(size, (try file.stat(env.io)).size);
        return;
    };
    reopened.close();
    return error.TestExpectedError;
}

test "snapshot store validates missing corrupt and wrong-base images before torn-tail repair" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const descriptor = try env.stage(2, 7);
    {
        var prepared = try env.store.prepare(identity.cluster);
        defer prepared.close();
        try env.store.publish(&env.ledger, &prepared);
    }
    const original_size = env.ledger.journal.tail.offset;
    try env.ledger.journal.file.writePositionalAll(env.io, "bad", original_size);
    try env.ledger.journal.file.sync(env.io);
    env.close_ledger();
    var buffer: [store_mod.name_bytes_max]u8 = undefined;
    const name = try store_mod.archive_name(&buffer, descriptor.base);
    const path = try std.fmt.allocPrint(gpa, "{s}/{s}", .{ env.directory, name });
    defer gpa.free(path);
    const original = try read_file(env.io, path);
    defer gpa.free(original);
    try env.store.directory.rename(name, env.store.directory, "image.backup", env.io);
    try expect_reopen_error(&env, error.FileNotFound, original_size + 3);
    try env.store.directory.rename("image.backup", env.store.directory, name, env.io);
    original[0] ^= 1;
    try write_file(env.io, path, original);
    try expect_reopen_error(&env, error.InvalidSnapshot, original_size + 3);
    original[0] ^= 1;
    _ = try env.stage(3, 8);
    const wrong = try read_file(env.io, env.store.pending_path);
    defer gpa.free(wrong);
    try write_file(env.io, path, wrong);
    try expect_reopen_error(&env, error.SnapshotAnchorMismatch, original_size + 3);
    try write_file(env.io, path, original);
    try env.reopen();
    try testing.expectEqual(original_size, env.ledger.journal.tail.offset);
}

test "snapshot store failure before active rename leaves the voter and journal usable" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const saved = try env.ledger.snapshot();
    const last = try env.ledger.journal.anchor(4);
    _ = try env.stage(2, 7);
    var prepared = try env.store.prepare(identity.cluster);
    defer prepared.close();
    var fault: FailPhase = .{ .phase = .tail_synced };
    env.store.observer = .{ .context = &fault, .observe = FailPhase.observe };
    try testing.expectError(error.InjectedFailure, env.store.publish(&env.ledger, &prepared));
    try testing.expectEqualDeep(saved, try env.ledger.snapshot());
    try testing.expectEqualDeep(last, try env.ledger.journal.anchor(4));
    try testing.expectEqual(@as(u64, 0), env.ledger.journal.base.position.index);
    env.store.observer = null;
    try env.store.publish(&env.ledger, &prepared);
    try env.reopen();
    var engine = try env.recover("before-rename");
    defer engine.deinit();
    try expect_doc(&engine, fixture.post100);
}

test "snapshot store refuses publication against another directory even with identical history" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var other = try Environment.init(threaded.io());
    defer other.deinit();
    _ = try env.stage(2, 7);
    var prepared = try env.store.prepare(identity.cluster);
    defer prepared.close();
    try testing.expectError(
        error.SnapshotDirectoryMismatch,
        env.store.publish(&other.ledger, &prepared),
    );
    try testing.expectEqual(@as(u64, 0), other.ledger.journal.base.position.index);
    try testing.expectEqual(@as(u64, 0), env.ledger.journal.base.position.index);
}

test "snapshot store refuses a legacy image without a known applied operation time" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var writer = try archive.Writer.create(env.io, env.store.pending_path, .{
        .identity = .{ .cluster = identity.cluster, .snapshot = @splat(7) },
        .base = try env.ledger.journal.anchor(2),
        .engine_seq = 2,
        .cluster_time = 99,
    }, env.store.bytes_max);
    try writer.append(.config, empty_doc);
    _ = try writer.finish();
    writer.close();
    try testing.expectError(error.SnapshotAppliedTimeMissing, env.store.prepare(identity.cluster));
    try testing.expectEqual(@as(u64, 0), env.ledger.journal.base.position.index);
}

const SyncFault = struct {
    io: std.Io,
    directory_handle: std.Io.File.Handle,
    armed: bool = false,
    failed: bool = false,
    directory_syncs: u32 = 0,

    fn sync(_: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
        const self = active_sync_fault orelse return error.InputOutput;
        if (file.handle == self.directory_handle) {
            self.directory_syncs += 1;
            if (self.armed) {
                self.armed = false;
                self.failed = true;
                return error.InputOutput;
            }
        }
        return file.sync(self.io);
    }

    fn observe(context: *anyopaque, phase: store_mod.Phase) !void {
        const self: *SyncFault = @ptrCast(@alignCast(context));
        if (phase == .archive_durable and self.directory_syncs == 0) {
            return error.MissingArchiveDirectorySync;
        }
        if (phase == .journal_installed) self.armed = true;
    }
};

threadlocal var active_sync_fault: ?*SyncFault = null;

test "snapshot store an actual post-rename directory fsync error fences until reopen" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try Environment.init(io);
    defer env.deinit();
    const saved = try env.ledger.snapshot();
    _ = try env.stage(2, 7);
    var fault: SyncFault = .{ .io = io, .directory_handle = env.store.directory.handle };
    active_sync_fault = &fault;
    defer active_sync_fault = null;
    var vtable = io.vtable.*;
    vtable.fileSync = SyncFault.sync;
    env.store.io = .{ .userdata = io.userdata, .vtable = &vtable };
    defer env.store.io = io;
    env.store.observer = .{ .context = &fault, .observe = SyncFault.observe };
    var prepared = try env.store.prepare(identity.cluster);
    defer prepared.close();
    try testing.expectError(error.InputOutput, env.store.publish(&env.ledger, &prepared));
    try testing.expect(fault.failed);
    try testing.expectEqual(@as(u32, 2), fault.directory_syncs);
    try testing.expectError(error.LedgerFenced, env.ledger.snapshot());
    env.store.observer = null;
    env.store.io = io;
    try env.reopen();
    try testing.expectEqualDeep(saved, try env.ledger.snapshot());
    var engine = try env.recover("failed-sync");
    defer engine.deinit();
    try expect_doc(&engine, fixture.post100);
}

test "snapshot store repeated publication prunes old archives while open readers remain usable" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const saved = try env.ledger.snapshot();
    _ = try env.stage(1, 7);
    {
        var prepared = try env.store.prepare(identity.cluster);
        defer prepared.close();
        try env.store.publish(&env.ledger, &prepared);
    }
    const first = env.ledger.journal.base;
    var buffer: [65536]u8 = undefined;
    var old_reader = try env.store.open_archive(first, identity.cluster, &buffer);
    defer old_reader.close();
    for (2..4) |index| {
        _ = try env.stage(index, @intCast(index + 7));
        {
            var prepared = try env.store.prepare(identity.cluster);
            defer prepared.close();
            try testing.expectError(error.SnapshotAnchorMismatch, env.store.prune_published(
                &env.ledger,
                &prepared,
            ));
            try env.store.publish(&env.ledger, &prepared);
            if (index == 2) {
                try testing.expectEqual(@as(u64, 1), try env.store.prune_published(
                    &env.ledger,
                    &prepared,
                ));
            }
        }
        const remaining: u64 = if (index == 2) 0 else 1;
        try testing.expectEqual(remaining, try env.store.prune_archives(&env.ledger));
        try env.reopen();
        try testing.expectEqualDeep(saved, try env.ledger.snapshot());
    }
    // Path retirement does not invalidate a reader that already owns its file.
    const config = (try old_reader.next()).?;
    try testing.expectEqual(archive.Kind.config, config.kind);
    try testing.expectEqualSlices(u8, empty_doc, config.payload);
    try testing.expectEqual(archive.Kind.database, (try old_reader.next()).?.kind);
    try testing.expectError(
        error.FileNotFound,
        env.store.open_archive(first, identity.cluster, &buffer),
    );
    var engine = try env.recover("pruned");
    defer engine.deinit();
    try expect_doc(&engine, fixture.post100);
    try testing.expectEqual(@as(u64, 0), try env.store.prune_archives(&env.ledger));
}

test "snapshot store pruning keeps prepared candidates and ignores unrelated files" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    _ = try env.stage(2, 7);
    var prepared = try env.store.prepare(identity.cluster);
    defer prepared.close();
    // This is not an active root yet; its publication handle pins the name.
    try testing.expectEqual(@as(u64, 0), try env.store.prune_archives(&env.ledger));
    const foreign = try std.fmt.allocPrint(gpa, "{s}/snapshot-01-2-3.mfs", .{env.directory});
    defer gpa.free(foreign);
    try write_file(env.io, foreign, "not a canonical owned filename");
    try env.store.publish(&env.ledger, &prepared);
    try testing.expectEqual(@as(u64, 0), try env.store.prune_archives(&env.ledger));
    const bytes = try read_file(env.io, foreign);
    defer gpa.free(bytes);
    try testing.expectEqualStrings("not a canonical owned filename", bytes);
}

test "snapshot store release reclaims refused candidates but preserves active and other pins" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const first = (try env.stage(2, 7)).base;
    var selected = try env.store.prepare(identity.cluster);
    try env.store.publish(&env.ledger, &selected);
    try env.store.release_prepared(&env.ledger, &selected);
    var bytes: [65536]u8 = undefined;
    var active = try env.store.open_archive(first, identity.cluster, &bytes);
    active.close();
    const second = (try env.stage(3, 8)).base;
    var refused = try env.store.prepare(identity.cluster);
    _ = try env.stage(3, 9);
    var other = try env.store.prepare(identity.cluster);
    var other_owned = true;
    defer if (other_owned) other.close();
    try env.store.release_prepared(&env.ledger, &refused);
    try testing.expectEqual(@as(u32, 1), env.store.prepared_count);
    var kept = try env.store.open_archive(second, identity.cluster, &bytes);
    kept.close();
    other_owned = false; // release_prepared consumes the pin on every path.
    try env.store.release_prepared(&env.ledger, &other);
    try testing.expectEqual(@as(u32, 0), env.store.prepared_count);
    try testing.expectError(error.FileNotFound, env.store.open_archive(
        second,
        identity.cluster,
        &bytes,
    ));
    active = try env.store.open_archive(first, identity.cluster, &bytes);
    active.close();
    try testing.expectEqualDeep(first, env.ledger.journal.base);
}
