const std = @import("std");
const builder = @import("repl_snapshot_builder.zig");
const image = @import("repl_snapshot_engine.zig");
const store_mod = @import("repl_snapshot_store.zig");
const archive = @import("repl_snapshot.zig");
const ledger_mod = @import("repl_ledger.zig");
const journal = @import("repl_journal.zig");
const fixture = @import("repl_recovery_fixture.zig");
const outcome = @import("repl_outcome.zig");
const db = @import("db.zig");
const bson = @import("bson.zig");
const materialization = @import("materialization.zig");
const session = @import("session.zig");
const repl_sessions = @import("repl_sessions.zig");
const storage = @import("storage.zig");
const state_mod = @import("repl_state.zig");
const testing = std.testing;
const gpa = testing.allocator;
const identity: journal.Identity = .{ .cluster = @splat(1), .member = @splat(2) };
const engine_identity: materialization.Identity = .{
    .cluster = identity.cluster,
    .member = identity.member,
    .generation = @splat(3),
};
const options: journal.Options = .{ .payload_bytes_max = 65536, .file_bytes_max = 4 * 1024 * 1024 };
const config = &[_]u8{ 5, 0, 0, 0, 0 };

const Environment = struct {
    tmp: testing.TmpDir,
    root: []u8,
    directory: []u8,
    scratch: []u8,
    io: std.Io,
    ledger: ledger_mod.Ledger,
    store: store_mod.Store,

    fn init(io: std.Io) !Environment {
        return init_limits(io, options);
    }

    fn init_limits(io: std.Io, limits: journal.Options) !Environment {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const root = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}", .{tmp.sub_path});
        errdefer gpa.free(root);
        const directory = try std.fmt.allocPrint(gpa, "{s}/active", .{root});
        errdefer gpa.free(directory);
        const scratch = try std.fmt.allocPrint(gpa, "{s}/builder", .{root});
        errdefer gpa.free(scratch);
        try tmp.dir.createDirPath(io, "active");
        var ledger = try ledger_mod.Ledger.create(gpa, io, directory, identity, limits);
        errdefer ledger.close();
        try ledger.save_term_vote(2, @splat(1));
        try ledger.append(.{ .index = 1, .term = 2 }, .config, config);
        try ledger.sync();
        for (1..5) |index| try append_batch(&ledger, index);
        try ledger.nominate_commit(4);
        const store = try store_mod.Store.init(gpa, io, directory, 4 * 1024 * 1024);
        return .{
            .tmp = tmp,
            .root = root,
            .directory = directory,
            .scratch = scratch,
            .io = io,
            .ledger = ledger,
            .store = store,
        };
    }

    fn deinit(self: *Environment) void {
        self.ledger.close();
        self.store.deinit();
        self.tmp.cleanup();
        gpa.free(self.scratch);
        gpa.free(self.directory);
        gpa.free(self.root);
    }

    fn build(self: *Environment, source: *builder.Source, uuid: u8) !archive.Descriptor {
        return source.build(gpa, &.{
            .directory = self.scratch,
            .output_path = self.store.pending_path,
            .snapshot_id = @splat(uuid),
            .generation = @splat(9),
            .bytes_max = self.store.bytes_max,
        });
    }

    fn recover_image(self: *Environment, name: []const u8) !db.Engine {
        var buffer: [65536]u8 = undefined;
        var reader = try self.store.open_archive(
            self.ledger.journal.base,
            identity.cluster,
            &buffer,
        );
        defer reader.close();
        const path = try std.fmt.allocPrint(gpa, "{s}/{s}.log", .{ self.root, name });
        defer gpa.free(path);
        return db.Engine.open_recovery_options(gpa, self.io, path, engine_identity, &self.ledger, .{
            .snapshot_reader = &reader,
        });
    }
};

fn append_batch(ledger: *ledger_mod.Ledger, index: u64) !void {
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const batch = fixture.batch(index);
    const bytes = try outcome.encode(&output, &scratch, batch);
    try ledger.append(.{ .index = index + 1, .term = 2 }, batch.kind, bytes);
    try ledger.sync();
}

fn expect_document(engine: *db.Engine, bytes: []const u8) !void {
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &key);
    try testing.expectEqualSlices(u8, bytes, engine.get_doc("d", "a", key.items).?);
}

fn expect_scratch_absent(env: *Environment) !void {
    try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openDir(env.io, env.scratch, .{}));
}

fn append_session_update(env: *Environment, mode: repl_sessions.Mode, id: session.Id) !void {
    var buffer: [4096]u8 = undefined;
    const bytes = try repl_sessions.encode(&buffer, .{
        .mode = mode,
        .cluster_time = 4,
        .wall_ms = 99,
        .ids = &.{id},
    });
    try env.ledger.append(.{ .index = 6, .term = 2 }, .outcome, bytes);
    try env.ledger.sync();
}

fn inspect_pending_history(env: *Environment, table: *session.Table) !void {
    var buffer: [65536]u8 = undefined;
    var reader = try archive.Reader.open(
        env.io,
        env.store.pending_path,
        identity.cluster,
        &buffer,
        env.store.bytes_max,
    );
    defer reader.close();
    var decoder: @import("repl_snapshot_history.zig").Decoder = .{};
    while (try reader.next()) |frame| {
        if (frame.kind == .session) try decoder.apply(table, env.io, frame.payload);
    }
    try decoder.finish();
}

test "session metadata retirement snapshots only the committed prefix" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try append_session_update(&env, .retire, fixture.retry_id);
    var before = try builder.Source.capture(&env.ledger, &env.store);
    defer before.close();
    const first = try env.build(&before, 7);
    try testing.expectEqual(@as(u64, 4), first.base.position.index);
    {
        var rows = session.Table.init(gpa, session.default_capacity, session.default_budget_bytes);
        defer rows.deinit();
        try inspect_pending_history(&env, &rows);
        const retry = rows.map.get(fixture.retry_id).?;
        try testing.expectEqualSlices(u8, fixture.post8, retry.at(0).outcome.doc);
    }
    {
        var prepared = try env.store.prepare(identity.cluster);
        defer prepared.close();
        try env.store.publish(&env.ledger, &prepared);
    }
    try env.ledger.nominate_commit(6);
    var after = try builder.Source.capture(&env.ledger, &env.store);
    defer after.close();
    const second = try env.build(&after, 8);
    try testing.expectEqual(@as(u64, 6), second.base.position.index);
    try testing.expectEqual(@as(?u64, 4), second.applied_time);
    {
        var prepared = try env.store.prepare(identity.cluster);
        defer prepared.close();
        try env.store.publish(&env.ledger, &prepared);
    }
    var engine = try env.recover_image("retired-history");
    defer engine.deinit();
    try expect_document(&engine, fixture.post100);
    try testing.expect(!engine.sessions.map.contains(fixture.retry_id));
    const committed = engine.sessions.map.get(fixture.tx_id).?;
    try testing.expectEqualSlices(u8, fixture.reply, committed.commit_reply());
}

test "session metadata lease survives a portable base and retained tail" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var before = try builder.Source.capture(&env.ledger, &env.store);
    defer before.close();
    _ = try env.build(&before, 7);
    try advance_archive_clock(&env, 1000);
    {
        var prepared = try env.store.prepare(identity.cluster);
        defer prepared.close();
        try env.store.publish(&env.ledger, &prepared);
    }
    try append_session_update(&env, .touch, fixture.retry_id);
    try env.ledger.nominate_commit(6);
    var after = try builder.Source.capture(&env.ledger, &env.store);
    defer after.close();
    const descriptor = try env.build(&after, 8);
    try testing.expectEqual(@as(?u64, 4), descriptor.applied_time);
    try testing.expectEqual(@as(u64, 1000), descriptor.cluster_time);
    {
        var prepared = try env.store.prepare(identity.cluster);
        defer prepared.close();
        try env.store.publish(&env.ledger, &prepared);
    }
    var engine = try env.recover_image("touched-history");
    defer engine.deinit();
    const retry = engine.sessions.map.get(fixture.retry_id).?;
    try testing.expectEqual(@as(i64, 99), retry.last_use_ms);
    try testing.expectEqual(@as(i64, 8), retry.txn_number);
    try testing.expectEqualSlices(u8, fixture.post8, retry.at(0).outcome.doc);
    try testing.expect(retry.canonical_id);
    engine.sessions.durable_retirement = true;
    engine.sessions.idle_timeout_ms = 10;
    try testing.expectEqual(@as(u32, 0), engine.sessions.sweep(engine.io, 10000));
}

test "snapshot builder captures only committed bytes while foreground authority advances" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var source = try builder.Source.capture(&env.ledger, &env.store);
    defer source.close();
    const committed = (try env.ledger.snapshot()).state.committed;
    try env.ledger.append(.{ .index = 6, .term = 2 }, .noop, "later");
    try env.ledger.sync();
    try env.ledger.nominate_commit(6);
    try env.ledger.save_term_vote(3, @splat(5));
    const advanced = try env.ledger.snapshot();
    const live_path = try std.fmt.allocPrint(gpa, "{s}/live.log", .{env.root});
    defer gpa.free(live_path);
    var live = try db.Engine.open_recovery(gpa, env.io, live_path, engine_identity, &env.ledger);
    defer live.deinit();
    // Memory-only session intent and a gossiped clock must not enter the image.
    try live.sessions.restore(env.io, fixture.retry_id, 99, 100, &.{});
    live.clock.advance(env.io, 10000);
    const descriptor = try env.build(&source, 7);
    try testing.expectEqualDeep(committed, descriptor.base);
    try testing.expectEqual(@as(?u64, 3), descriptor.applied_time);
    try testing.expectEqual(@as(u64, 3), descriptor.cluster_time);
    try testing.expectEqualDeep(advanced, try env.ledger.snapshot());
    try expect_scratch_absent(&env);
    var prepared = try env.store.prepare(identity.cluster);
    defer prepared.close();
    try env.store.publish(&env.ledger, &prepared);
    try testing.expectEqualDeep(advanced, try env.ledger.snapshot());
    // The image at C excludes the speculative replacement; the retained tail
    // still contains it, so full recovery sees the later committed value.
    var engine = try env.recover_image("with-tail");
    defer engine.deinit();
    try expect_document(&engine, fixture.post100);
    const retry = engine.sessions.map.get(fixture.retry_id).?;
    try testing.expectEqualSlices(u8, fixture.post8, retry.at(0).outcome.doc);
    try testing.expectEqual(@as(i64, 8), retry.txn_number);
    try testing.expectError(error.SnapshotSourceConsumed, env.build(&source, 8));
}

test "snapshot builder owns its journal across suffix replacement and active publication" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var source = try builder.Source.capture(&env.ledger, &env.store);
    defer source.close();
    try env.ledger.truncate_after(4);
    try env.ledger.append(.{ .index = 5, .term = 2 }, .noop, "replacement");
    try env.ledger.sync();
    // Another completed builder switches the pathname before this source reads.
    var other = try builder.Source.capture(&env.ledger, &env.store);
    defer other.close();
    _ = try env.build(&other, 7);
    {
        var prepared = try env.store.prepare(identity.cluster);
        defer prepared.close();
        try env.store.publish(&env.ledger, &prepared);
    }
    const installed = try env.ledger.snapshot();
    const descriptor = try env.build(&source, 8);
    try testing.expectEqualDeep(installed.state.committed, descriptor.base);
    try testing.expectEqual(@as(?u64, 3), descriptor.applied_time);
    try testing.expectEqualDeep(installed, try env.ledger.snapshot());
    try expect_scratch_absent(&env);
}

test "snapshot builder resumes from a pinned base after its archive name is pruned" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var first = try builder.Source.capture(&env.ledger, &env.store);
    defer first.close();
    _ = try env.build(&first, 7);
    {
        var prepared = try env.store.prepare(identity.cluster);
        defer prepared.close();
        try env.store.publish(&env.ledger, &prepared);
    }
    try env.ledger.nominate_commit(5);
    var pinned = try builder.Source.capture(&env.ledger, &env.store);
    defer pinned.close();
    var other = try builder.Source.capture(&env.ledger, &env.store);
    defer other.close();
    _ = try env.build(&other, 8);
    {
        var prepared = try env.store.prepare(identity.cluster);
        defer prepared.close();
        try env.store.publish(&env.ledger, &prepared);
    }
    try testing.expectEqual(@as(u64, 1), try env.store.prune_archives(&env.ledger));
    const descriptor = try env.build(&pinned, 9);
    try testing.expectEqualDeep(env.ledger.journal.base, descriptor.base);
    try testing.expectEqual(@as(?u64, 4), descriptor.applied_time);
    try testing.expectEqual(@as(u64, 4), descriptor.cluster_time);
    try expect_scratch_absent(&env);
}

test "snapshot builder never reuses an existing scratch directory or output" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const saved = try env.ledger.snapshot();
    var source = try builder.Source.capture(&env.ledger, &env.store);
    defer source.close();
    try std.Io.Dir.cwd().createDir(env.io, env.scratch, .default_dir);
    try testing.expectError(error.PathAlreadyExists, env.build(&source, 7));
    try std.Io.Dir.cwd().deleteDir(env.io, env.scratch);
    var another = try builder.Source.capture(&env.ledger, &env.store);
    defer another.close();
    const existing = try std.Io.Dir.cwd().createFile(env.io, env.store.pending_path, .{});
    try existing.writePositionalAll(env.io, "owned-by-another-job", 0);
    existing.close(env.io);
    try testing.expectError(error.PathAlreadyExists, env.build(&another, 8));
    try expect_scratch_absent(&env);
    try testing.expectEqualDeep(saved, try env.ledger.snapshot());
}

test "snapshot builder refuses no advancement and fenced or mismatched authority" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const protected = env.ledger.journal.protected;
    env.ledger.journal.protected = .{};
    try testing.expectError(error.CommittedAnchorMismatch, builder.Source.capture(
        &env.ledger,
        &env.store,
    ));
    env.ledger.journal.protected = protected;
    var source = try builder.Source.capture(&env.ledger, &env.store);
    defer source.close();
    _ = try env.build(&source, 7);
    var prepared = try env.store.prepare(identity.cluster);
    defer prepared.close();
    try env.store.publish(&env.ledger, &prepared);
    try testing.expectError(error.SnapshotNotAdvanced, builder.Source.capture(
        &env.ledger,
        &env.store,
    ));
    env.ledger.fenced = true;
    try testing.expectError(error.LedgerFenced, builder.Source.capture(&env.ledger, &env.store));
}

fn advance_archive_clock(env: *Environment, time: u64) !void {
    var buffer: [65536]u8 = undefined;
    var reader = try archive.Reader.open(
        env.io,
        env.store.pending_path,
        identity.cluster,
        &buffer,
        env.store.bytes_max,
    );
    defer reader.close();
    const path = try std.fmt.allocPrint(gpa, "{s}/clock-image", .{env.root});
    defer gpa.free(path);
    var descriptor = reader.descriptor;
    descriptor.cluster_time = time;
    descriptor.frames = 0;
    descriptor.body_bytes = 0;
    descriptor.body_checksum = 0;
    var writer = try archive.Writer.create(env.io, path, descriptor, env.store.bytes_max);
    defer writer.close();
    while (try reader.next()) |frame| try writer.append(frame.kind, frame.payload);
    _ = try writer.finish();
    try std.Io.Dir.cwd().rename(path, std.Io.Dir.cwd(), env.store.pending_path, env.io);
}

test "snapshot builder keeps gossiped base clock separate from applied operation time" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var first = try builder.Source.capture(&env.ledger, &env.store);
    defer first.close();
    _ = try env.build(&first, 7);
    try advance_archive_clock(&env, 1000);
    {
        var prepared = try env.store.prepare(identity.cluster);
        defer prepared.close();
        try env.store.publish(&env.ledger, &prepared);
    }
    try env.ledger.nominate_commit(5);
    var second = try builder.Source.capture(&env.ledger, &env.store);
    defer second.close();
    const descriptor = try env.build(&second, 8);
    try testing.expectEqual(@as(u64, 1000), descriptor.cluster_time);
    try testing.expectEqual(@as(?u64, 4), descriptor.applied_time);
    try testing.expectEqualDeep((try env.ledger.snapshot()).state.committed, descriptor.base);
}

test "snapshot builder validates the pinned archive off-lock and refuses corruption" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var first = try builder.Source.capture(&env.ledger, &env.store);
    defer first.close();
    _ = try env.build(&first, 7);
    {
        var prepared = try env.store.prepare(identity.cluster);
        defer prepared.close();
        try env.store.publish(&env.ledger, &prepared);
    }
    try env.ledger.nominate_commit(5);
    const saved = try env.ledger.snapshot();
    var source = try builder.Source.capture(&env.ledger, &env.store);
    defer source.close();
    var name: [store_mod.name_bytes_max]u8 = undefined;
    const path = try store_mod.archive_name(&name, env.ledger.journal.base);
    const file = try env.store.directory.openFile(env.io, path, .{ .mode = .read_write });
    defer file.close(env.io);
    try file.writePositionalAll(env.io, "broken", 0);
    try testing.expectError(error.InvalidSnapshot, env.build(&source, 8));
    try testing.expectEqualDeep(saved, try env.ledger.snapshot());
    try testing.expect(!env.ledger.fenced);
    try expect_scratch_absent(&env);
    try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(
        env.io,
        env.store.pending_path,
        .{},
    ));
}

const BuildIo = struct {
    io: std.Io,
    journal_handle: ?std.Io.File.Handle = null,
    journal_creates: u32 = 0,
    journal_bytes_written: u64 = 0,
    native_handle: ?std.Io.File.Handle = null,
    native_bytes_written: u64 = 0,
    native_syncs: u32 = 0,
    native_directory_synced: bool = false,
    disposable_native: bool = false,
    threadlocal var active: ?*BuildIo = null;

    fn create(
        userdata: ?*anyopaque,
        dir: std.Io.Dir,
        name: []const u8,
        flags: std.Io.Dir.CreateFileOptions,
    ) std.Io.File.OpenError!std.Io.File {
        const self = active.?;
        if (std.mem.endsWith(u8, name, "/engine.log.data") and self.disposable_native and
            !self.native_directory_synced) return error.Unexpected;
        const file = try self.io.vtable.dirCreateFile(userdata, dir, name, flags);
        if (std.mem.endsWith(u8, name, ledger_mod.journal_name)) {
            self.journal_creates += 1;
            self.journal_handle = file.handle;
        }
        if (std.mem.endsWith(u8, name, "/engine.log")) self.native_handle = file.handle;
        return file;
    }

    fn write(
        userdata: ?*anyopaque,
        file: std.Io.File,
        header: []const u8,
        data: []const []const u8,
        splat: usize,
        offset: u64,
    ) std.Io.File.WritePositionalError!usize {
        const self = active.?;
        const count = try self.io.vtable.fileWritePositional(
            userdata,
            file,
            header,
            data,
            splat,
            offset,
        );
        if (self.journal_handle == file.handle) self.journal_bytes_written += count;
        if (self.native_handle == file.handle) {
            self.native_bytes_written += count;
            const bytes = if (header.len >= 5) header else if (data.len > 0) data[0] else &.{};
            if (offset == 0 and bytes.len >= 5) self.disposable_native = bytes[4] == 4;
        }
        return count;
    }

    fn sync(userdata: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
        const self = active.?;
        try self.io.vtable.fileSync(userdata, file);
        if (self.native_handle == file.handle) self.native_syncs += 1;
        if (self.native_handle != null and self.native_syncs > 0) {
            const stat = self.io.vtable.fileStat(userdata, file) catch return error.InputOutput;
            if (stat.kind == .directory) self.native_directory_synced = true;
        }
    }

    fn close(userdata: ?*anyopaque, files: []const std.Io.File) void {
        const self = active.?;
        for (files) |file| {
            if (self.journal_handle == file.handle) self.journal_handle = null;
            if (self.native_handle == file.handle) self.native_handle = null;
        }
        self.io.vtable.fileClose(userdata, files);
    }
};

test "snapshot builder journal IO measurement keeps the captured prefix without copying" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const padding: [32768]u8 = @splat(7);
    for (6..70) |index| {
        try env.ledger.append(.{ .index = index, .term = 2 }, .noop, &padding);
    }
    try env.ledger.sync();
    try env.ledger.nominate_commit(69);
    var source = try builder.Source.capture(&env.ledger, &env.store);
    defer source.close();
    var probe: BuildIo = .{ .io = env.io };
    var vtable = env.io.vtable.*;
    vtable.dirCreateFile = BuildIo.create;
    vtable.fileWritePositional = BuildIo.write;
    vtable.fileClose = BuildIo.close;
    vtable.fileSync = BuildIo.sync;
    BuildIo.active = &probe;
    defer BuildIo.active = null;
    source.io = .{ .userdata = env.io.userdata, .vtable = &vtable };
    // Source.close runs after the instrumentation leaves scope.
    defer source.io = env.io;
    const started = std.Io.Timestamp.now(env.io, .awake);
    const descriptor = try env.build(&source, 7);
    const elapsed = std.Io.Timestamp.now(env.io, .awake).nanoseconds - started.nanoseconds;
    std.debug.print("builder journal IO: captured={d}, creates={d}, written={d}, " ++
        "image_hash={d}, engine_seq={d}, elapsed_ns={d}, native_bytes={d}, native_syncs={d}\n", .{
        source.end_offset,          probe.journal_creates, probe.journal_bytes_written,
        descriptor.body_checksum,   descriptor.engine_seq, elapsed,
        probe.native_bytes_written, probe.native_syncs,
    });
    try testing.expectEqual(@as(u32, 0), probe.journal_creates);
    try testing.expectEqual(@as(u64, 0), probe.journal_bytes_written);
    try testing.expectEqual(@as(u64, storage.materialized_header_len), probe.native_bytes_written);
    try testing.expectEqual(@as(u32, 1), probe.native_syncs);
    try testing.expectEqualDeep(source.saved, try env.ledger.snapshot());
    try expect_scratch_absent(&env);
}

fn private_ledger(env: *Environment) !ledger_mod.Ledger {
    try std.Io.Dir.cwd().createDir(env.io, env.scratch, .default_dir);
    const directory_path = try gpa.dupe(u8, env.scratch);
    errdefer gpa.free(directory_path);
    const saved = try env.ledger.snapshot();
    var log = try journal.Journal.open_prefix(
        gpa,
        env.io,
        env.ledger.journal.file,
        identity,
        .{
            .payload_bytes_max = env.ledger.journal.payload_bytes_max,
            .file_bytes_max = env.ledger.journal.file_bytes_max,
        },
        .{
            .end_offset = try env.ledger.journal.protected_prefix_end(saved.state.committed),
            .committed = saved.state.committed,
            .term_limit = saved.state.current_term,
        },
    );
    errdefer log.close();
    const path = try std.fmt.allocPrint(gpa, "{s}/{s}", .{ env.scratch, ledger_mod.state_name });
    defer gpa.free(path);
    const state = try state_mod.Store.create_snapshot(gpa, env.io, path, identity, &saved);
    return .{ .journal = log, .state = state, .directory_path = directory_path };
}

fn open_disposable(env: *Environment, ledger: *ledger_mod.Ledger, path: []const u8) !db.Engine {
    return db.Engine.open_recovery_options(gpa, env.io, path, engine_identity, ledger, .{
        .snapshot_builder = true,
    });
}

fn expect_open_error(expected: anyerror, result: anyerror!db.Engine) !void {
    var engine = result catch |err| {
        try testing.expectEqual(expected, err);
        return;
    };
    defer engine.deinit();
    return error.TestExpectedError;
}

test "snapshot builder disposable Engine refuses ordinary use and all durable publication" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var ledger = try private_ledger(&env);
    defer ledger.close();
    const path = try std.fmt.allocPrint(gpa, "{s}/engine.log", .{env.scratch});
    defer gpa.free(path);
    var engine = try open_disposable(&env, &ledger, path);
    defer engine.deinit();
    try testing.expect(engine.restoring and engine.seq > 0);
    try testing.expectEqual(@as(u64, 0), engine.committed_seq);
    try testing.expectEqual(@as(u64, 0), engine.pager.loaded.generation);
    try expect_document(&engine, fixture.post8);
    try testing.expectError(error.SnapshotBuilderOnly, engine.lock_catalog(false));
    try testing.expectError(error.SnapshotBuilderOnly, engine.lock_catalog(true));
    try testing.expectError(error.SnapshotBuilderOnly, engine.commit());
    try testing.expectError(error.SnapshotBuilderOnly, engine.checkpoint());
    try testing.expectError(error.SnapshotBuilderOnly, engine.append_redo("forbidden"));
    try testing.expectError(error.SnapshotBuilderOnly, engine.reserve_redo(64));
    try testing.expectError(error.SnapshotBuilderOnly, engine.get_or_create_collection("new", "c"));
    try testing.expectError(error.SnapshotBuilderOnly, engine.drop_collection("d", "a"));
    try testing.expectError(error.SnapshotBuilderOnly, engine.log.append_redo("forbidden", 5));
    try testing.expectError(error.SnapshotBuilderOnly, engine.log.sync());
    try testing.expectError(error.SnapshotBuilderOnly, engine.log.truncate_to_header());
    try testing.expectEqual(
        @as(u64, storage.materialized_header_len),
        try engine.log.file.length(env.io),
    );
}

test "snapshot builder scratch marker refuses normal reopen and scratch reuse" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var ledger = try private_ledger(&env);
    defer ledger.close();
    const path = try std.fmt.allocPrint(gpa, "{s}/engine.log", .{env.scratch});
    defer gpa.free(path);
    {
        var engine = try open_disposable(&env, &ledger, path);
        engine.deinit();
    }
    try expect_open_error(error.MaterializationFormatMismatch, db.Engine.open(gpa, env.io, path));
    try expect_open_error(
        error.MaterializationFormatMismatch,
        db.Engine.open_materialized(gpa, env.io, path, engine_identity),
    );
    try expect_open_error(
        error.MaterializationFormatMismatch,
        db.Engine.open_recovery(gpa, env.io, path, engine_identity, &ledger),
    );
    try expect_open_error(error.PathAlreadyExists, open_disposable(&env, &ledger, path));
    const unused = try std.fmt.allocPrint(gpa, "{s}/not-created", .{env.root});
    defer gpa.free(unused);
    try expect_open_error(
        error.SnapshotSourceNotReadOnly,
        open_disposable(&env, &env.ledger, unused),
    );
    try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(env.io, unused, .{}));
}

test "snapshot builder disposable Engine serves no hello command" {
    const commands = @import("commands.zig");
    const wire = @import("wire.zig");
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var ledger = try private_ledger(&env);
    defer ledger.close();
    const path = try std.fmt.allocPrint(gpa, "{s}/engine.log", .{env.scratch});
    defer gpa.free(path);
    var engine = try open_disposable(&env, &ledger, path);
    defer engine.deinit();
    var gen = bson.ObjectIdGen.init(env.io);
    var ctx: commands.Context = .{
        .gpa = gpa,
        .io = env.io,
        .oid_gen = &gen,
        .engine = &engine,
        .connection_id = 1,
        .client_desc = "scratch-test",
        .server_start = std.Io.Timestamp.now(env.io, .awake),
    };
    var msg: wire.Message = .{
        .arena = .init(gpa),
        .request_id = 1,
        .flags = 0,
        .op_code = 2013,
        .body = undefined,
        .seqs = &.{},
    };
    defer msg.arena.deinit();
    var body: std.ArrayListUnmanaged(u8) = .empty;
    try bson.write_doc(&.{
        .{ .key = "hello", .value = .{ .int32 = 1 } },
        .{ .key = "$db", .value = .{ .string = "admin" } },
    }, msg.arena.allocator(), &body);
    msg.body = try bson.Document.parse(msg.arena.allocator(), body.items);
    var reply = wire.Reply.init(gpa);
    defer reply.deinit();
    try testing.expectError(error.SnapshotBuilderOnly, commands.dispatch(&ctx, &msg, &reply));
    try testing.expectEqual(@as(usize, 0), reply.pairs.items.len);
}

test "snapshot builder read-only ledger cannot change even its private voter state" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const saved = try env.ledger.snapshot();
    env.ledger.journal.prefix_end = env.ledger.journal.tail.offset;
    defer env.ledger.journal.prefix_end = null;
    try testing.expectError(error.ReadOnlyJournal, env.ledger.save_term_vote(3, @splat(8)));
    try testing.expectEqualDeep(saved, try env.ledger.state.snapshot());
    try testing.expectError(error.ReadOnlyJournal, env.ledger.nominate_commit(5));
    try testing.expectEqualDeep(saved, try env.ledger.snapshot());
}

test "snapshot builder page reuse requires a private restoring header-only Engine" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var ledger = try private_ledger(&env);
    defer ledger.close();
    const path = try std.fmt.allocPrint(gpa, "{s}/engine.log", .{env.scratch});
    defer gpa.free(path);
    var engine = try open_disposable(&env, &ledger, path);
    defer engine.deinit();
    engine.log.snapshot_builder = false;
    try testing.expectError(error.SnapshotBuilderOnly, engine.recycle_snapshot_pages(true));
    engine.log.snapshot_builder = true;
    engine.restoring = false;
    try testing.expectError(error.SnapshotBuilderOnly, engine.recycle_snapshot_pages(true));
    engine.restoring = true;
    engine.replaying_outcome = true;
    try testing.expectError(error.SnapshotBuilderOnly, engine.recycle_snapshot_pages(true));
    engine.replaying_outcome = false;
    engine.committed_seq = engine.seq;
    try testing.expectError(error.SnapshotBuilderOnly, engine.recycle_snapshot_pages(true));
    engine.committed_seq = 0;
    engine.log.end_pos += 1;
    try testing.expectError(error.SnapshotBuilderOnly, engine.recycle_snapshot_pages(true));
    engine.log.end_pos -= 1;
    try testing.expectEqual(@as(u64, 0), engine.pager.loaded.generation);
    try testing.expectEqual(@as(u64, 0), engine.committed_seq);
    try expect_document(&engine, fixture.post8);
}

fn append_reuse_index(env: *Environment) !void {
    var spec: std.ArrayListUnmanaged(u8) = .empty;
    defer spec.deinit(gpa);
    try bson.write_doc(&.{
        .{ .key = "name", .value = .{ .string = "v_index" } },
        .{ .key = "key", .value = .{ .doc = &.{
            .{ .key = "v", .value = .{ .int32 = 1 } },
        } } },
    }, gpa, &spec);
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const index = env.ledger.journal.tail.position.index + 1;
    const bytes = try outcome.encode(&output, &scratch, .{
        .cluster_time = index,
        .wall_ms = @intCast(index),
        .operations = &.{.{
            .action = .create_index,
            .ns = .{ .db = "d", .coll = "a" },
            .collection_id = fixture.coll_a,
            .cluster_time = index,
            .detail = spec.items,
        }},
    });
    try env.ledger.append(.{ .index = index, .term = 2 }, .outcome, bytes);
}

fn reuse_image(env: *Environment, engine: *db.Engine) !archive.Descriptor {
    var writer = try archive.Writer.create(env.io, env.store.pending_path, .{
        .identity = .{ .cluster = identity.cluster, .snapshot = @splat(99) },
        .base = engine.applied,
        .engine_seq = engine.seq,
        .cluster_time = engine.clock.read(env.io),
        .applied_time = engine.clock.read(env.io),
    }, env.store.bytes_max);
    defer writer.close();
    return image.write(engine, engine.applied, &writer, config);
}

fn append_reuse_fixture(env: *Environment, count: u32) ![]u8 {
    const pad = try gpa.alloc(u8, 1024 * 1024);
    defer gpa.free(pad);
    @memset(pad, 'x');
    const output = try gpa.alloc(u8, 2 * 1024 * 1024);
    defer gpa.free(output);
    const scratch = try gpa.alloc(u8, output.len);
    defer gpa.free(scratch);
    var post: std.ArrayListUnmanaged(u8) = .empty;
    errdefer post.deinit(gpa);
    for (0..count) |i| {
        post.clearRetainingCapacity();
        try bson.write_doc(&.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "v", .value = .{ .int32 = @intCast(i) } },
            .{ .key = "pad", .value = .{ .string = pad } },
        }, gpa, &post);
        const index = env.ledger.journal.tail.position.index + 1;
        const bytes = try outcome.encode(output, scratch, .{
            .cluster_time = index,
            .wall_ms = @intCast(index),
            .operations = &.{.{
                .action = .replace,
                .ns = .{ .db = "d", .coll = "a" },
                .collection_id = fixture.coll_a,
                .cluster_time = index,
                .key = fixture.key,
                .post_image = post.items,
            }},
        });
        try env.ledger.append(.{ .index = index, .term = 2 }, .outcome, bytes);
    }
    try env.ledger.sync();
    try env.ledger.nominate_commit(env.ledger.journal.tail.position.index);
    return post.toOwnedSlice(gpa);
}

test "snapshot builder page reuse bounds repeated replacement scratch allocation" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init_limits(threaded.io(), .{
        .payload_bytes_max = 2 * 1024 * 1024,
        .file_bytes_max = 128 * 1024 * 1024,
    });
    defer env.deinit();
    try append_reuse_index(&env);
    const expected = try append_reuse_fixture(&env, 96);
    defer gpa.free(expected);
    const saved = try env.ledger.snapshot();
    var ledger = try private_ledger(&env);
    defer ledger.close();
    const path = try std.fmt.allocPrint(gpa, "{s}/engine.log", .{env.scratch});
    defer gpa.free(path);
    var engine = try open_disposable(&env, &ledger, path);
    defer engine.deinit();
    const coll = engine.get_collection("d", "a").?;
    var encoded: std.ArrayListUnmanaged(u8) = .empty;
    defer encoded.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &encoded);
    const actual = try coll.doc_bytes(coll.id_index.lookup_exact(encoded.items).?);
    try testing.expectEqualSlices(u8, expected, actual);
    const descriptor = try reuse_image(&env, &engine);
    std.debug.print("private reuse: allocated={d}, file_bytes={d}, ready={d}, " ++
        "hash={d}, seq={d}\n", .{
        engine.pager.allocated_bytes(),
        try engine.pager.file.length(env.io),
        engine.pager.free_ready_pages(),
        descriptor.body_checksum,
        descriptor.engine_seq,
    });
    try testing.expectEqual(@as(u64, 2), engine.live_docs);
    try testing.expectEqual(@as(u64, 1), coll.indexes.items[0].count());
    const other = engine.get_collection("d", "b").?;
    const other_bytes = try other.doc_bytes(other.id_index.lookup_exact(encoded.items).?);
    try testing.expectEqualSlices(u8, fixture.post7, other_bytes);
    try testing.expect(engine.pager.allocated_bytes() <= 48 * 1024 * 1024);
    try testing.expectEqual(@as(u64, 0), engine.committed_seq);
    try testing.expectEqual(@as(u64, 0), engine.pager.loaded.generation);
    try testing.expectEqual(saved.state.committed, engine.applied);
    try testing.expectEqual(saved.state.committed.position.index, engine.seq);
    const marker_bytes = try engine.log.file.length(env.io);
    try testing.expectEqual(@as(u64, storage.materialized_header_len), marker_bytes);
    const retry = engine.sessions.map.get(fixture.retry_id).?;
    try testing.expectEqualSlices(u8, fixture.post8, retry.at(0).outcome.doc);
}
