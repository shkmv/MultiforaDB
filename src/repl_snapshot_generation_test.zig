const std = @import("std");
const generation = @import("repl_snapshot_generation.zig");
const meta = @import("repl_meta.zig");
const ledger_mod = @import("repl_ledger.zig");
const support = @import("repl_snapshot_generation_fixture.zig");
const fixture = @import("repl_recovery_fixture.zig");
const archive = @import("repl_snapshot.zig");
const member = @import("repl_node.zig");
const db = @import("db.zig");
const bson = @import("bson.zig");
const testing = std.testing;
const gpa = testing.allocator;
const receiver = support.receiver;
const candidate = support.candidate;
const options = support.options;
const limits = support.limits;
const append_batch = support.append_batch;
const authority: member.Node.SnapshotAuthority = .{
    .cluster = receiver.cluster,
    .term = 7,
    .leader = 1,
};

const Environment = struct {
    tmp: testing.TmpDir,
    io: std.Io,
    root: []u8,
    source: []u8,
    image: []u8,
    path: []u8,
    directory: []u8,
    old: ?ledger_mod.Ledger = null,

    fn init(io: std.Io) !Environment {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const root = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}", .{tmp.sub_path});
        errdefer gpa.free(root);
        const source = try std.fmt.allocPrint(gpa, "{s}/source", .{root});
        errdefer gpa.free(source);
        const image = try std.fmt.allocPrint(gpa, "{s}/image.mfs", .{root});
        errdefer gpa.free(image);
        const path = try std.fmt.allocPrint(gpa, "{s}/member.log", .{root});
        errdefer gpa.free(path);
        const directory = try std.fmt.allocPrint(gpa, "{s}.repl", .{path});
        errdefer gpa.free(directory);
        try std.Io.Dir.cwd().createDirPath(io, directory);
        try std.Io.Dir.cwd().createDirPath(io, source);
        var self: Environment = .{
            .tmp = tmp,
            .io = io,
            .root = root,
            .source = source,
            .image = image,
            .path = path,
            .directory = directory,
        };
        try self.create_source();
        return self;
    }

    fn deinit(self: *Environment) void {
        if (self.old) |*old| old.close();
        self.tmp.cleanup();
        for ([_][]u8{ self.root, self.source, self.image, self.path, self.directory }) |path| {
            gpa.free(path);
        }
    }

    fn create_source(self: *Environment) !void {
        try support.stage(gpa, self.io, self.root, self.image);
    }

    fn create_receiver(self: *Environment) !void {
        self.old = try support.create_receiver(gpa, self.io, self.directory);
    }

    fn receive(self: *Environment, identity: *const meta.Meta) !generation.Generation {
        const file = try std.Io.Dir.cwd().openFile(self.io, self.image, .{});
        defer file.close(self.io);
        var value = try generation.Generation.create(
            gpa,
            self.io,
            self.directory,
            identity,
            &limits,
            try file.length(self.io),
        );
        errdefer value.deinit();
        var offset: u64 = 0;
        var buffer: [4096]u8 = undefined;
        while (offset < value.total_bytes) {
            const len: usize = @intCast(@min(buffer.len, value.total_bytes - offset));
            const read = try file.readPositionalAll(self.io, buffer[0..len], offset);
            try testing.expectEqual(len, read);
            _ = try value.append_chunk(offset, buffer[0..len]);
            offset += len;
        }
        return value;
    }

    fn prepare(self: *Environment, value: *generation.Generation) !void {
        _ = try value.prepare(.{ .context = self, .validate = validate_config });
    }

    fn open_member(self: *Environment, engine: *db.Engine) !*member.Node {
        return member.Node.init(gpa, self.io, .{
            .db_path = self.path,
            .set_name = "rs",
            .key = @splat(4),
            .me = "127.0.0.1:1",
            .journal_bytes_max = options.file_bytes_max,
        }, engine);
    }

    fn validate_config(context: *anyopaque, bytes: []const u8) !void {
        _ = context;
        try support.validate_config(gpa, bytes);
    }
};

fn close_installed(value: *generation.Installed) void {
    value.ledger.close();
    value.storage.deinit();
}

fn expect_member(engine: *db.Engine) !void {
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &key);
    try testing.expectEqualSlices(u8, fixture.post100, engine.get_doc("d", "a", key.items).?);
    try testing.expectEqualSlices(u8, &fixture.coll_a, &engine.get_collection("d", "a").?.uuid.?);
    const retry = engine.sessions.map.get(fixture.retry_id).?;
    try testing.expectEqual(@as(i64, 8), retry.txn_number);
    try testing.expectEqualSlices(u8, fixture.post8, retry.at(0).outcome.doc);
    const transaction = engine.sessions.map.get(fixture.tx_id).?;
    try testing.expectEqualSlices(u8, fixture.reply, transaction.commit_reply());
}

test "snapshot generation advances a copied commit while preserving the exact receiver vote" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    const before = try env.old.?.snapshot();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try env.prepare(&value);
    // The reader that validated the image travels with it, so opening the
    // Engine does not read and hash a multi-GB image a second time.
    const descriptor = value.descriptor.?;
    var installed = try value.publish(&env.old.?, 7);
    defer close_installed(&installed);
    try testing.expect(installed.storage.reader != null);
    try testing.expectEqualDeep(descriptor.base, installed.storage.reader.?.descriptor.base);
    const saved = try installed.ledger.snapshot();
    try testing.expectEqual(before.generation + 1, saved.generation);
    try testing.expectEqual(before.state.current_term, saved.state.current_term);
    try testing.expectEqualSlices(u8, &before.state.voted_for, &saved.state.voted_for);
    try testing.expectEqual(@as(u64, 5), saved.state.committed.position.index);
    try testing.expectEqualDeep(before, try env.old.?.state.snapshot());
    try testing.expectError(error.LedgerFenced, env.old.?.snapshot());
    try testing.expectError(error.SnapshotGenerationProtected, value.discard());
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    try expect_member(&engine);
    try testing.expectEqualDeep(candidate, node.meta.?);
    try testing.expectEqual(@as(u64, 4), node.applied_time);
    try testing.expectEqualDeep(saved, try node.ledger.snapshot());
}

test "snapshot generation bootstraps a new member with its own identity and no borrowed voter" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try env.prepare(&value);
    var installed = try value.publish(null, 7);
    close_installed(&installed);
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    try expect_member(&engine);
    const saved = (try node.ledger.snapshot()).state;
    try testing.expectEqual(@as(u64, 7), saved.current_term);
    try testing.expectEqualSlices(u8, &(@as([16]u8, @splat(0))), &saved.voted_for);
    try testing.expectEqualSlices(u8, &receiver.member, &node.meta.?.member);
}

test "snapshot generation chunks are bounded ordered and exact-byte retryable before validation" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const file = try std.Io.Dir.cwd().openFile(env.io, env.image, .{});
    defer file.close(env.io);
    const total = try file.length(env.io);
    var value = try generation.Generation.create(
        gpa,
        env.io,
        env.directory,
        &candidate,
        &limits,
        total,
    );
    defer value.deinit();
    try testing.expectError(error.InvalidSnapshotOffset, value.append_chunk(1, "gap"));
    try testing.expectError(error.InvalidSnapshotChunk, value.append_chunk(0, ""));
    try testing.expectError(error.SnapshotIncomplete, value.prepare(.{
        .context = &env,
        .validate = Environment.validate_config,
    }));
    var bytes: [128]u8 = undefined;
    try testing.expectEqual(bytes.len, try file.readPositionalAll(env.io, &bytes, 0));
    try testing.expectEqual(@as(u64, bytes.len), try value.append_chunk(0, &bytes));
    try testing.expectEqual(@as(u64, bytes.len), try value.append_chunk(0, &bytes));
    try testing.expectError(error.InvalidSnapshotOffset, value.append_chunk(100, &bytes));
    const shared = value.storage.?.store.buffer[0..bytes.len];
    @memcpy(shared, &bytes);
    shared[0] ^= 1;
    try testing.expectError(error.SnapshotChunkMismatch, value.append_chunk(0, shared));
    try testing.expectEqual(generation.Phase.failed, value.phase);
    try value.discard();
    try testing.expectEqual(generation.Phase.discarded, value.phase);
}

test "snapshot generation refuses stale terms and reused materializations" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try env.prepare(&value);
    const before = try env.old.?.snapshot();
    try testing.expectError(error.StaleSnapshotTerm, value.publish(&env.old.?, 6));
    try testing.expectError(error.SnapshotTermNotObserved, value.publish(&env.old.?, 8));
    try testing.expectEqualDeep(before, try env.old.?.snapshot());
    try testing.expectEqual(generation.Phase.ready, value.phase);
    try value.discard();
    var reused = candidate;
    reused.generation = receiver.generation;
    reused.storage = @splat(11);
    var next = try env.receive(&reused);
    defer next.deinit();
    try env.prepare(&next);
    try testing.expectError(error.SnapshotGenerationReused, next.publish(&env.old.?, 7));
    try testing.expectEqualDeep(before, try env.old.?.snapshot());
}

const Failure = struct {
    at: generation.Boundary,

    fn observe(context: *anyopaque, boundary: generation.Boundary) !void {
        const self: *Failure = @ptrCast(@alignCast(context));
        if (self.at == boundary) return error.InjectedFailure;
    }
};

test "snapshot generation failure before the pointer leaves the old pair usable" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try env.prepare(&value);
    const before = try env.old.?.snapshot();
    var failure: Failure = .{ .at = .generation_durable };
    value.observer = .{ .context = &failure, .observe = Failure.observe };
    try testing.expectError(error.InjectedFailure, value.publish(&env.old.?, 7));
    try testing.expectEqualDeep(before, try env.old.?.snapshot());
    try testing.expectEqual(generation.Phase.failed, value.phase);
    try value.discard();
    var dir = try std.Io.Dir.cwd().openDir(env.io, env.directory, .{ .iterate = true });
    defer dir.close(env.io);
    try testing.expectEqualDeep(receiver, (try meta.load(env.io, dir)).?);
}

test "snapshot generation uncertain pointer fences old authority and reopens" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    const before = try env.old.?.snapshot();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try env.prepare(&value);
    var failure: Failure = .{ .at = .pointer_installed };
    value.observer = .{ .context = &failure, .observe = Failure.observe };
    try testing.expectError(error.InjectedFailure, value.publish(&env.old.?, 7));
    try testing.expectEqual(generation.Phase.uncertain, value.phase);
    try testing.expectError(error.LedgerFenced, env.old.?.snapshot());
    try testing.expectError(error.SnapshotGenerationProtected, value.discard());
    try testing.expectEqualDeep(before, try env.old.?.state.snapshot());
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    try expect_member(&engine);
    const after = (try node.ledger.snapshot()).state;
    try testing.expectEqual(before.state.current_term, after.current_term);
    try testing.expectEqualSlices(u8, &before.state.voted_for, &after.voted_for);
    try testing.expectEqual(@as(u64, 5), after.committed.position.index);
}

test "snapshot generation refuses an image behind or conflicting with a protected commit" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    try append_batch(&env.old.?, 3, fixture.batch(3));
    var alternate = fixture.batch(4);
    var operation = alternate.operations[0];
    operation.post_image = fixture.post8;
    alternate.operations = &.{operation};
    try append_batch(&env.old.?, 4, alternate);
    try env.old.?.nominate_commit(5);
    var value = try env.receive(&candidate);
    defer value.deinit();
    try env.prepare(&value);
    const before = try env.old.?.snapshot();
    try testing.expectError(error.CommittedAnchorChanged, value.publish(&env.old.?, 7));
    try testing.expectEqualDeep(before, try env.old.?.snapshot());
    try env.old.?.append(.{ .index = 6, .term = 7 }, .noop, member.noop_payload);
    try env.old.?.sync();
    try env.old.?.nominate_commit(6);
    const advanced = try env.old.?.snapshot();
    try testing.expectError(error.CommitRegression, value.publish(&env.old.?, 7));
    try testing.expectEqualDeep(advanced, try env.old.?.snapshot());
    try value.discard();
}

test "snapshot generation equal exact commit keeps its voter snapshot generation" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    try append_batch(&env.old.?, 3, fixture.batch(3));
    try append_batch(&env.old.?, 4, fixture.batch(4));
    try env.old.?.nominate_commit(5);
    const before = try env.old.?.snapshot();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try env.prepare(&value);
    var installed = try value.publish(&env.old.?, 7);
    defer close_installed(&installed);
    try testing.expectEqualDeep(before, try installed.ledger.snapshot());
}

fn rewrite_image(env: *Environment, mode: enum { legacy, duplicate_database }) !void {
    var buffer: [65536]u8 = undefined;
    var reader = try archive.Reader.open(
        env.io,
        env.image,
        receiver.cluster,
        &buffer,
        limits.archive_bytes_max,
    );
    defer reader.close();
    var descriptor = reader.descriptor;
    descriptor.body_bytes = 0;
    descriptor.body_checksum = 0;
    descriptor.frames = 0;
    if (mode == .legacy) descriptor.applied_time = null;
    const path = try std.fmt.allocPrint(gpa, "{s}/rewritten.mfs", .{env.root});
    defer gpa.free(path);
    var writer = try archive.Writer.create(env.io, path, descriptor, limits.archive_bytes_max);
    defer writer.close();
    while (try reader.next()) |frame| try writer.append(frame.kind, frame.payload);
    if (mode == .duplicate_database) try writer.append(.database, "d");
    _ = try writer.finish();
    try std.Io.Dir.cwd().rename(path, std.Io.Dir.cwd(), env.image, env.io);
}

test "snapshot generation validates Engine semantics and requires a known applied time" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    for (0..2) |index| {
        var env = try Environment.init(io);
        defer env.deinit();
        try env.create_receiver();
        const before = try env.old.?.snapshot();
        try rewrite_image(&env, if (index == 0) .duplicate_database else .legacy);
        var value = try env.receive(&candidate);
        defer value.deinit();
        const expected = if (index == 0)
            error.InvalidSnapshot
        else
            error.SnapshotAppliedTimeMissing;
        try testing.expectError(expected, env.prepare(&value));
        try testing.expectEqualDeep(before, try env.old.?.snapshot());
        try testing.expectEqual(generation.Phase.failed, value.phase);
        try testing.expectError(error.FileNotFound, value.storage.?.store.directory.openDir(
            io,
            "validation",
            .{},
        ));
        try testing.expectError(error.SnapshotGenerationNotReady, value.publish(&env.old.?, 7));
        try value.discard();
    }
}

const SyncFault = struct {
    io: std.Io,
    root_handle: std.Io.File.Handle,
    arm_at: generation.Boundary,
    armed: bool = false,
    failed: bool = false,

    fn sync(_: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
        const self = sync_fault orelse return error.InputOutput;
        if (self.armed and file.handle == self.root_handle) {
            self.armed = false;
            self.failed = true;
            return error.InputOutput;
        }
        return file.sync(self.io);
    }

    fn observe(context: *anyopaque, boundary: generation.Boundary) !void {
        const self: *SyncFault = @ptrCast(@alignCast(context));
        if (boundary == self.arm_at) self.armed = true;
    }
};
threadlocal var sync_fault: ?*SyncFault = null;

test "snapshot generation actual post-pointer directory fsync failure fences and recovers" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try Environment.init(io);
    defer env.deinit();
    try env.create_receiver();
    const saved = try env.old.?.snapshot();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try env.prepare(&value);
    var fault: SyncFault = .{
        .io = io,
        .root_handle = value.root.handle,
        .arm_at = .pointer_installed,
    };
    sync_fault = &fault;
    defer sync_fault = null;
    var vtable = io.vtable.*;
    vtable.fileSync = SyncFault.sync;
    value.io = .{ .userdata = io.userdata, .vtable = &vtable };
    value.observer = .{ .context = &fault, .observe = SyncFault.observe };
    try testing.expectError(error.InputOutput, value.publish(&env.old.?, 7));
    try testing.expect(fault.failed);
    try testing.expectEqual(generation.Phase.uncertain, value.phase);
    try testing.expectError(error.LedgerFenced, env.old.?.snapshot());
    try testing.expectEqualDeep(saved, try env.old.?.state.snapshot());
    try testing.expectError(error.SnapshotGenerationProtected, value.discard());
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    try expect_member(&engine);
    const after = (try node.ledger.snapshot()).state;
    try testing.expectEqual(saved.state.current_term, after.current_term);
    try testing.expectEqualSlices(u8, &saved.state.voted_for, &after.voted_for);
}

test "snapshot generation root directory entry is synced before a new-member pointer attempt" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try Environment.init(io);
    defer env.deinit();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try env.prepare(&value);
    var fault: SyncFault = .{
        .io = io,
        .root_handle = value.root.handle,
        .arm_at = .pointer_installed,
        .armed = true,
    };
    sync_fault = &fault;
    defer sync_fault = null;
    var vtable = io.vtable.*;
    vtable.fileSync = SyncFault.sync;
    value.io = .{ .userdata = io.userdata, .vtable = &vtable };
    try testing.expectError(error.InputOutput, value.publish(null, 7));
    try testing.expect(fault.failed);
    try testing.expectEqual(generation.Phase.failed, value.phase);
    try testing.expect(!value.may_be_selected);
    try testing.expectEqual(@as(?meta.Meta, null), try meta.load(io, value.root));
    try value.discard();
}

test "snapshot generation member rebuild and local compaction preserve the selected storage UUID" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try env.prepare(&value);
    var installed = try value.publish(&env.old.?, 7);
    close_installed(&installed);
    var engine: db.Engine = undefined;
    const first = try env.open_member(&engine);
    first.deinit();
    try std.Io.Dir.cwd().deleteFile(env.io, env.path);
    const node = try env.open_member(&engine);
    defer node.deinit();
    try expect_member(&engine);
    try testing.expectEqualDeep(candidate.storage, node.meta.?.storage);
    try testing.expect(!std.mem.eql(u8, &candidate.generation, &node.meta.?.generation));
    const engine_generation = node.meta.?.generation;
    try node.ledger.append(.{ .index = 6, .term = 7 }, .noop, member.noop_payload);
    try node.ledger.sync();
    try node.ledger.nominate_commit(6);
    {
        try engine.cluster_gate.lock(env.io);
        defer engine.cluster_gate.unlock(env.io);
        try engine.lock_catalog(true);
        defer engine.unlock_catalog(true);
        const anchor = try node.ledger.journal.anchor(6);
        try node.applier.redo_entry(&engine, anchor, .noop, member.noop_payload);
    }
    node.commit_index = 6;
    node.applied_index = 6;
    try node.compact_journal();
    try testing.expectEqual(@as(u64, 6), node.ledger.journal.base.position.index);
    var root = try std.Io.Dir.cwd().openDir(env.io, env.directory, .{ .iterate = true });
    defer root.close(env.io);
    const selected = (try meta.load(env.io, root)).?;
    try testing.expectEqualDeep(candidate.storage, selected.storage);
    try testing.expectEqualSlices(u8, &engine_generation, &selected.generation);
}

test "snapshot generation size limits precede storage and oversized chunks never write" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    for ([_]u64{ archive.header_len, limits.archive_bytes_max + 1 }) |total| {
        try testing.expectError(error.InvalidSnapshotSize, generation.Generation.create(
            gpa,
            env.io,
            env.directory,
            &candidate,
            &limits,
            total,
        ));
    }
    const path = try meta.storage_path(gpa, env.directory, candidate.storage);
    defer gpa.free(path);
    try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openDir(env.io, path, .{}));
    var value = try generation.Generation.create(
        gpa,
        env.io,
        env.directory,
        &candidate,
        &limits,
        generation.chunk_bytes_max + 1,
    );
    defer value.deinit();
    const before = value.received_bytes;
    const oversized = try gpa.alloc(u8, generation.chunk_bytes_max + 1);
    defer gpa.free(oversized);
    try testing.expectError(error.InvalidSnapshotChunk, value.append_chunk(0, oversized));
    try testing.expectEqual(before, value.received_bytes);
    try testing.expectEqual(generation.Phase.receiving, value.phase);
    try value.discard();
}

test "snapshot generation live adoption switches handles and serves the complete image" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    for ([_]bool{ false, true }) |existing| {
        var env = try Environment.init(threaded.io());
        defer env.deinit();
        if (existing) {
            try env.create_receiver();
            env.old.?.close();
            env.old = null;
        }
        var engine: db.Engine = undefined;
        const node = try env.open_member(&engine);
        defer node.deinit();
        const raw = if (node.config) |config| config.raw.ptr else null;
        if (existing) {
            node.points[17] = .{ .index = 3, .seq = engine.write_sequence(), .time = 2 };
            node.point_head = 17;
        }
        var value = try env.receive(&candidate);
        defer value.deinit();
        try node.prepare_received_snapshot(&value);
        try node.install_received_snapshot(&value, authority);
        try testing.expect(node.engine_open);
        try expect_member(&engine);
        try node.enter();
        node.leave();
        try testing.expectEqualDeep(candidate, node.meta.?);
        const saved = try node.ledger.snapshot();
        try testing.expectEqual(@as(u64, 7), saved.state.current_term);
        const vote: [16]u8 = @splat(if (existing) 5 else 0);
        try testing.expectEqualSlices(u8, &vote, &saved.state.voted_for);
        try testing.expect(node.gate.ledger == &node.ledger);
        try testing.expect(node.applier.ledger == &node.ledger);
        if (raw) |pointer| try testing.expect(pointer == node.config.?.raw.ptr);
        try testing.expectEqual(@as(u64, 5), node.commit_index);
        try testing.expectEqual(@as(u64, 5), node.applied_index);
        try testing.expectEqual(@as(u64, 4), node.commit_time);
        try testing.expectEqual(@as(u64, 4), node.applied_time);
        try testing.expectEqual(@as(usize, 0), node.point_head);
        for (node.points) |point| try testing.expectEqual(@as(u64, 0), point.index);
        try testing.expect(!node.rolling_back);
        try testing.expect(!node.is_writable());
    }
}

test "snapshot generation adoption refuses standalone files created after validation starts" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try node.prepare_received_snapshot(&value);
    try std.Io.Dir.cwd().writeFile(env.io, .{ .sub_path = env.path, .data = "standalone" });
    try testing.expectError(
        error.ExistingStandaloneDatabase,
        node.install_received_snapshot(&value, authority),
    );
    var bytes: [32]u8 = undefined;
    const actual = try std.Io.Dir.cwd().readFile(env.io, env.path, &bytes);
    try testing.expectEqualStrings("standalone", actual);
    try testing.expect(!node.engine_open);
    try testing.expect(node.meta == null);
    try value.discard();
}

test "snapshot generation adoption protects volatile commits before advancing its base" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    env.old.?.close();
    env.old = null;
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try node.prepare_received_snapshot(&value);
    try append_batch(&node.ledger, 3, fixture.batch(3));
    var alternate = fixture.batch(4);
    var operation = alternate.operations[0];
    operation.post_image = fixture.post8;
    alternate.operations = &.{operation};
    try append_batch(&node.ledger, 4, alternate);
    node.commit_index = 5;
    const old_commit = (try node.ledger.snapshot()).state.committed.position.index;
    try testing.expectEqual(@as(u64, 3), old_commit);
    try testing.expectError(
        error.CommittedAnchorChanged,
        node.install_received_snapshot(&value, authority),
    );
    const saved = try node.ledger.snapshot();
    try testing.expectEqualDeep(try node.ledger.journal.anchor(5), saved.state.committed);
    try testing.expectEqual(@as(u64, 0), node.ledger.journal.base.position.index);
    try node.ledger.append(.{ .index = 6, .term = 7 }, .noop, member.noop_payload);
    try node.ledger.sync();
    node.commit_index = 6;
    try testing.expectError(
        error.SnapshotCommitBehind,
        node.install_received_snapshot(&value, authority),
    );
    try testing.expectEqualDeep(saved, try node.ledger.snapshot());
    try value.discard();
}

test "snapshot generation adoption rechecks the leader term after private validation" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    env.old.?.close();
    env.old = null;
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try node.prepare_received_snapshot(&value);
    const reply = try node.handle_vote(.{
        .term = 8,
        .candidate = @splat(6),
        .last = try node.ledger.journal.anchor(3),
        .dry_run = false,
    });
    try testing.expect(reply.granted);
    const saved = try node.ledger.snapshot();
    try testing.expectError(
        error.StaleSnapshotTerm,
        node.install_received_snapshot(&value, authority),
    );
    try testing.expectEqualDeep(saved, try node.ledger.snapshot());
    try testing.expectEqual(@as(u64, 0), node.ledger.journal.base.position.index);
    try value.discard();
}

test "snapshot generation adoption refuses foreign and self leaders" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    env.old.?.close();
    env.old = null;
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try node.prepare_received_snapshot(&value);
    const saved = try node.ledger.snapshot();
    const wrong_cluster: member.Node.SnapshotAuthority = .{
        .cluster = @splat(12),
        .leader = authority.leader,
        .term = 8,
    };
    var own = authority;
    own.leader = 0;
    var unknown = authority;
    unknown.leader = 3;
    for ([_]member.Node.SnapshotAuthority{ wrong_cluster, own, unknown }) |request| {
        try testing.expectError(
            error.InvalidSnapshotAuthority,
            node.install_received_snapshot(&value, request),
        );
        try testing.expectEqualDeep(saved, try node.ledger.snapshot());
        try testing.expectEqual(generation.Phase.ready, value.phase);
    }
    node.leader_index = 2;
    try testing.expectError(
        error.SnapshotLeaderConflict,
        node.install_received_snapshot(&value, authority),
    );
    try testing.expectEqualDeep(saved, try node.ledger.snapshot());
    try value.discard();
}

test "snapshot generation private member validation refuses a different static config" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    env.old.?.close();
    env.old = null;
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    var value = try env.receive(&candidate);
    defer value.deinit();
    const raw = node.config.?.raw;
    const replacement = try gpa.dupe(u8, raw);
    const unchanged = node.config.?.raw;
    node.config.?.raw = replacement;
    defer node.config.?.raw = unchanged;
    defer gpa.free(replacement);
    // A different but valid BSON member host still names this receiver.
    const offset = std.mem.indexOf(u8, replacement, "127.0.0.1:3") orelse unreachable;
    replacement[offset + "127.0.0.1:".len] = '4';
    const saved = try node.ledger.snapshot();
    try testing.expectError(error.SnapshotConfigMismatch, node.prepare_received_snapshot(&value));
    try testing.expectEqualDeep(saved, try node.ledger.snapshot());
    try testing.expectEqual(generation.Phase.failed, value.phase);
    try value.discard();
}

const AdoptionBarrier = struct {
    io: std.Io,
    started: std.atomic.Value(bool) = .init(false),
    paused: std.atomic.Value(bool) = .init(false),
    allow: std.atomic.Value(bool) = .init(false),
    reader_started: std.atomic.Value(bool) = .init(false),
    reader_completed: std.atomic.Value(bool) = .init(false),

    fn install(
        self: *AdoptionBarrier,
        node: *member.Node,
        value: *generation.Generation,
    ) error{Canceled}!void {
        self.started.store(true, .release);
        node.install_received_snapshot(value, authority) catch return error.Canceled;
    }

    fn observe(context: *anyopaque, boundary: generation.Boundary) !void {
        const self: *AdoptionBarrier = @ptrCast(@alignCast(context));
        if (boundary != .pointer_installed) return;
        self.paused.store(true, .release);
        while (!self.allow.load(.acquire)) {
            try std.Io.sleep(self.io, .fromMilliseconds(1), .awake);
        }
    }

    fn reader(self: *AdoptionBarrier, node: *member.Node) error{Canceled}!void {
        self.reader_started.store(true, .release);
        node.enter() catch return error.Canceled;
        defer node.leave();
        expect_member(node.engine) catch return error.Canceled;
        self.reader_completed.store(true, .release);
    }
};

fn await_adoption_flag(io: std.Io, flag: *std.atomic.Value(bool)) !void {
    for (0..5000) |_| {
        if (flag.load(.acquire)) return;
        try std.Io.sleep(io, .fromMilliseconds(1), .awake);
    }
    return error.TestBarrierTimeout;
}

test "snapshot generation adoption drains old borrowers and fences readers until rebuild" {
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var env = try Environment.init(io);
    defer env.deinit();
    try env.create_receiver();
    env.old.?.close();
    env.old = null;
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try node.enter();
    var borrowing = true;
    defer if (borrowing) node.leave();
    // Private validation can finish while a foreground reader holds the Engine.
    try node.prepare_received_snapshot(&value);
    var barrier: AdoptionBarrier = .{ .io = io };
    value.observer = .{ .context = &barrier, .observe = AdoptionBarrier.observe };
    var group: std.Io.Group = .init;
    defer {
        if (borrowing) {
            node.leave();
            borrowing = false;
        }
        barrier.allow.store(true, .release);
        group.await(io) catch {};
        group.cancel(io);
    }
    defer barrier.allow.store(true, .release);
    try group.concurrent(io, AdoptionBarrier.install, .{ &barrier, node, &value });
    try await_adoption_flag(io, &barrier.started);
    try std.Io.sleep(io, .fromMilliseconds(25), .awake);
    try testing.expect(!barrier.paused.load(.acquire));
    node.leave();
    borrowing = false;
    try await_adoption_flag(io, &barrier.paused);
    try group.concurrent(io, AdoptionBarrier.reader, .{ &barrier, node });
    try await_adoption_flag(io, &barrier.reader_started);
    try std.Io.sleep(io, .fromMilliseconds(25), .awake);
    try testing.expect(!barrier.reader_completed.load(.acquire));
    barrier.allow.store(true, .release);
    try group.await(io);
    try testing.expect(barrier.reader_completed.load(.acquire));
}

const post101 = "\x15\x00\x00\x00\x10_id\x00\x01\x00\x00\x00" ++
    "\x10v\x00\x65\x00\x00\x00\x00";

fn append_followup(env: *Environment, node: *member.Node) !void {
    var source = try ledger_mod.Ledger.open(gpa, env.io, env.source, .{
        .cluster = receiver.cluster,
        .member = @splat(6),
    }, options);
    defer source.close();
    try source.save_term_vote(7, @splat(6));
    var batch = fixture.batch(4);
    batch.cluster_time = 5;
    batch.wall_ms = 5;
    var operation = batch.operations[0];
    operation.cluster_time = 5;
    operation.post_image = post101;
    batch.operations = &.{operation};
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const bytes = try @import("repl_outcome.zig").encode(&output, &scratch, batch);
    try source.append(.{ .index = 6, .term = 7 }, batch.kind, bytes);
    try source.sync();
    const anchor = try source.journal.anchor(6);
    const reply = try node.handle_append(.{
        .term = 7,
        .leader = 1,
        .cluster = receiver.cluster,
        .prev = try source.journal.anchor(5),
        .entries = &.{.{
            .index = 6,
            .term = 7,
            .kind = batch.kind,
            .checksum = anchor.checksum,
            .payload = bytes,
        }},
        .commit = 6,
    });
    try testing.expect(reply.success);
}

test "snapshot generation adopted member applies the following tail through its running worker" {
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var env = try Environment.init(io);
    defer env.deinit();
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    var value = try env.receive(&candidate);
    defer value.deinit();
    var group: std.Io.Group = .init;
    defer group.cancel(io);
    try node.start(&group, io);
    try node.prepare_received_snapshot(&value);
    try node.install_received_snapshot(&value, authority);
    try append_followup(&env, node);
    for (0..5000) |_| {
        node.mutex.lockUncancelable(io);
        const index = node.applied_index;
        node.mutex.unlock(io);
        if (index == 6) break;
        try std.Io.sleep(io, .fromMilliseconds(1), .awake);
    } else return error.TestApplyTimeout;
    group.cancel(io);
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &key);
    try testing.expectEqualSlices(u8, post101, engine.get_doc("d", "a", key.items).?);
    try testing.expectEqual(@as(u64, 6), engine.applied.position.index);
    try testing.expectEqual(@as(u64, 6), node.commit_index);
    try testing.expectEqual(@as(u64, 5), node.applied_time);
    try testing.expectEqual(@as(u64, 5), node.commit_time);
    const retry = engine.sessions.map.get(fixture.retry_id).?;
    try testing.expectEqualSlices(u8, fixture.post8, retry.at(0).outcome.doc);
}

test "snapshot generation synced pointer temp fences conservatively and reopens the old pair" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.create_receiver();
    const saved = try env.old.?.snapshot();
    var value = try env.receive(&candidate);
    defer value.deinit();
    try env.prepare(&value);
    var failure: Failure = .{ .at = .pointer_synced };
    value.observer = .{ .context = &failure, .observe = Failure.observe };
    try testing.expectError(error.InjectedFailure, value.publish(&env.old.?, 7));
    try testing.expectEqual(generation.Phase.uncertain, value.phase);
    try testing.expectError(error.LedgerFenced, env.old.?.snapshot());
    try testing.expectError(error.SnapshotGenerationProtected, value.discard());
    var engine: db.Engine = undefined;
    const node = try env.open_member(&engine);
    defer node.deinit();
    try testing.expectEqualDeep(receiver, node.meta.?);
    try testing.expectEqualDeep(saved, try node.ledger.snapshot());
    try testing.expectEqual(@as(u64, 3), engine.applied.position.index);
    try testing.expect(engine.sessions.map.get(fixture.retry_id) == null);
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &key);
    try testing.expectEqualSlices(u8, fixture.post7, engine.get_doc("d", "a", key.items).?);
}
