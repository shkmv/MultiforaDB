const std = @import("std");
const member = @import("repl_node.zig");
const meta = @import("repl_meta.zig");
const journal = @import("repl_journal.zig");
const ledger_mod = @import("repl_ledger.zig");
const store_mod = @import("repl_snapshot_store.zig");
const builder = @import("repl_snapshot_builder.zig");
const fixture = @import("repl_recovery_fixture.zig");
const outcome = @import("repl_outcome.zig");
const db = @import("db.zig");
const bson = @import("bson.zig");
const testing = std.testing;
const gpa = testing.allocator;
const identity: meta.Meta = .{ .cluster = @splat(1), .member = @splat(2), .generation = @splat(3) };
const log_identity: journal.Identity = .{ .cluster = identity.cluster, .member = identity.member };
const options: journal.Options = .{
    .payload_bytes_max = 65536,
    .file_bytes_max = 64 * 1024 * 1024,
};

const Environment = struct {
    tmp: testing.TmpDir,
    io: std.Io,
    root: []u8,
    path: []u8,
    directory: []u8,
    engine: *db.Engine,
    node: ?*member.Node = null,
    base: journal.Anchor = .{},

    fn init(io: std.Io) !Environment {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const root = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}", .{tmp.sub_path});
        errdefer gpa.free(root);
        const path = try std.fmt.allocPrint(gpa, "{s}/member.log", .{root});
        errdefer gpa.free(path);
        const directory = try std.fmt.allocPrint(gpa, "{s}.repl", .{path});
        errdefer gpa.free(directory);
        try std.Io.Dir.cwd().createDirPath(io, directory);
        var dir = try std.Io.Dir.cwd().openDir(io, directory, .{ .iterate = true });
        defer dir.close(io);
        try meta.install(io, dir, identity);
        return .{
            .tmp = tmp,
            .io = io,
            .root = root,
            .path = path,
            .directory = directory,
            .engine = try gpa.create(db.Engine),
        };
    }

    fn deinit(self: *Environment) void {
        self.stop();
        gpa.destroy(self.engine);
        gpa.free(self.directory);
        gpa.free(self.path);
        gpa.free(self.root);
        self.tmp.cleanup();
    }

    fn start(self: *Environment) !void {
        self.node = try member.Node.init(gpa, self.io, .{
            .db_path = self.path,
            .set_name = "rs",
            .key = @splat(4),
            .me = "127.0.0.1:1",
            .journal_bytes_max = options.file_bytes_max,
        }, self.engine);
    }

    fn stop(self: *Environment) void {
        if (self.node) |node| node.deinit();
        self.node = null;
    }

    fn seed_compacted(self: *Environment) !void {
        var ledger = try ledger_mod.Ledger.create(
            gpa,
            self.io,
            self.directory,
            log_identity,
            options,
        );
        defer ledger.close();
        try ledger.save_term_vote(2, @splat(1));
        const config = try config_bytes();
        defer gpa.free(config);
        try ledger.append(.{ .index = 1, .term = 2 }, .config, config);
        try ledger.sync();
        for (1..5) |index| try append_batch(&ledger, index);
        try ledger.nominate_commit(4);
        var store = try store_mod.Store.init(gpa, self.io, self.directory, 4 * 1024 * 1024);
        defer store.deinit();
        var source = try builder.Source.capture(&ledger, &store);
        defer source.close();
        const scratch = try std.fmt.allocPrint(gpa, "{s}/builder", .{self.root});
        defer gpa.free(scratch);
        const descriptor = try source.build(gpa, &.{
            .directory = scratch,
            .output_path = store.pending_path,
            .snapshot_id = @splat(7),
            .generation = @splat(9),
            .bytes_max = store.bytes_max,
        });
        var prepared = try store.prepare(identity.cluster);
        defer prepared.close();
        try store.publish(&ledger, &prepared);
        self.base = descriptor.base;
    }

    fn component(self: *Environment, name: []const u8) ![]u8 {
        return std.fmt.allocPrint(gpa, "{s}/{s}", .{ self.directory, name });
    }

    fn abandoned_archive(self: *Environment) ![]u8 {
        var store = try store_mod.Store.init(gpa, self.io, self.directory, 4 * 1024 * 1024);
        defer store.deinit();
        var ledger = try store.open_ledger(log_identity, options);
        defer ledger.close();
        try ledger.nominate_commit(5);
        var source = try builder.Source.capture(&ledger, &store);
        defer source.close();
        const scratch = try std.fmt.allocPrint(gpa, "{s}/abandoned-builder", .{self.root});
        defer gpa.free(scratch);
        const descriptor = try source.build(gpa, &.{
            .directory = scratch,
            .output_path = store.pending_path,
            .snapshot_id = @splat(8),
            .generation = @splat(10),
            .bytes_max = store.bytes_max,
        });
        var prepared = try store.prepare(identity.cluster);
        prepared.close(); // Simulate a crash after durable archive naming, before publication.
        var name: [store_mod.name_bytes_max]u8 = undefined;
        return self.component(try store_mod.archive_name(&name, descriptor.base));
    }

    fn archive_path(self: *Environment) ![]u8 {
        var name: [store_mod.name_bytes_max]u8 = undefined;
        return self.component(try store_mod.archive_name(&name, self.base));
    }

    fn read_component(self: *Environment, name: []const u8) ![]u8 {
        const path = try self.component(name);
        defer gpa.free(path);
        return read_file(self.io, path);
    }
};

fn config_bytes() ![]u8 {
    var bytes: std.ArrayListUnmanaged(u8) = .empty;
    errdefer bytes.deinit(gpa);
    try bson.write_doc(&.{
        .{ .key = "_id", .value = .{ .string = "rs" } },
        .{ .key = "members", .value = .{ .array = &.{
            .{ .doc = &.{
                .{ .key = "_id", .value = .{ .int32 = 0 } },
                .{ .key = "host", .value = .{ .string = "127.0.0.1:1" } },
            } },
            .{ .doc = &.{
                .{ .key = "_id", .value = .{ .int32 = 1 } },
                .{ .key = "host", .value = .{ .string = "127.0.0.1:2" } },
            } },
        } } },
    }, gpa, &bytes);
    return bytes.toOwnedSlice(gpa);
}

fn append_batch(ledger: *ledger_mod.Ledger, index: u64) !void {
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const batch = fixture.batch(index);
    const bytes = try outcome.encode(&output, &scratch, batch);
    try ledger.append(.{ .index = index + 1, .term = 2 }, batch.kind, bytes);
    try ledger.sync();
}

fn read_file(io: std.Io, path: []const u8) ![]u8 {
    const file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    const bytes = try gpa.alloc(u8, @intCast(try file.length(io)));
    errdefer gpa.free(bytes);
    if (try file.readPositionalAll(io, bytes, 0) != bytes.len) return error.ShortRead;
    return bytes;
}

fn expect_state(env: *Environment, expected: []const u8) !void {
    const node = env.node.?;
    try testing.expectEqualStrings("rs", node.config.?.name);
    try testing.expectEqualDeep(env.base, node.ledger.journal.base);
    try testing.expectEqualSlices(u8, &identity.cluster, &node.meta.?.cluster);
    try testing.expectEqualSlices(u8, &identity.member, &node.meta.?.member);
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &key);
    try testing.expectEqualSlices(u8, expected, env.engine.get_doc("d", "a", key.items).?);
    const coll = env.engine.get_collection("d", "a").?;
    try testing.expectEqualSlices(u8, &fixture.coll_a, &coll.uuid.?);
    const row = env.engine.sessions.map.get(fixture.retry_id).?;
    try testing.expectEqual(@as(i64, 8), row.txn_number);
    try testing.expectEqualSlices(u8, fixture.post8, row.at(0).outcome.doc);
    const transaction = env.engine.sessions.map.get(fixture.tx_id).?;
    try testing.expectEqualSlices(u8, fixture.reply, transaction.commit_reply());
    try testing.expect(node.applier.options.snapshot_reader == null);
    try testing.expect(node.snapshots.reader == null);
}

test "snapshot member opens retired config and restores image plus tail and exact times" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.seed_compacted();
    try env.start();
    try expect_state(&env, fixture.post100);
    try testing.expectEqual(@as(u64, 5), env.node.?.applied_index);
    try testing.expectEqual(@as(u64, 4), env.node.?.applied_time);
    try testing.expectEqual(@as(u64, 3), env.node.?.commit_time);
    const saved = try env.node.?.ledger.snapshot();
    env.engine.clock.advance(env.io, 1000);
    try env.engine.checkpoint();
    env.stop();
    try env.start();
    try expect_state(&env, fixture.post100);
    try testing.expectEqual(@as(u64, 1000), env.engine.clock.read(env.io));
    try testing.expectEqual(@as(u64, 4), env.node.?.applied_time);
    try testing.expectEqual(@as(u64, 3), env.node.?.commit_time);
    try testing.expectEqualDeep(saved, try env.node.?.ledger.snapshot());
}

test "snapshot member rebuilds a missing materialization without retired entries" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.seed_compacted();
    try env.start();
    const saved = try env.node.?.ledger.snapshot();
    env.stop();
    const data_path = try std.fmt.allocPrint(gpa, "{s}.data", .{env.path});
    defer gpa.free(data_path);
    try std.Io.Dir.cwd().deleteFile(env.io, env.path);
    try env.start();
    try expect_state(&env, fixture.post100);
    try testing.expectEqualDeep(saved, try env.node.?.ledger.snapshot());
    try testing.expect(!std.mem.eql(u8, &identity.generation, &env.node.?.meta.?.generation));
}

test "snapshot member rebuilds an applied losing suffix from the committed image" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.seed_compacted();
    try env.start();
    try env.engine.checkpoint();
    env.stop();
    var store = try store_mod.Store.init(gpa, env.io, env.directory, 4 * 1024 * 1024);
    defer store.deinit();
    var ledger = try store.open_ledger(log_identity, options);
    try ledger.truncate_after(4);
    try ledger.save_term_vote(3, @splat(5));
    try ledger.append(.{ .index = 5, .term = 3 }, .noop, "winning");
    try ledger.sync();
    const saved = try ledger.snapshot();
    ledger.close();
    try env.start();
    try expect_state(&env, fixture.post8);
    try testing.expectEqual(@as(u64, 3), env.node.?.applied_time);
    try testing.expectEqualDeep(saved, try env.node.?.ledger.snapshot());
}

test "snapshot member missing image never resets a voter or repairs the journal tail" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.seed_compacted();
    const original = try env.read_component(ledger_mod.journal_name);
    defer gpa.free(original);
    const torn = try std.mem.concat(gpa, u8, &.{ original, "bad" });
    defer gpa.free(torn);
    const state = try env.read_component(ledger_mod.state_name);
    defer gpa.free(state);
    const metadata = try env.read_component(meta.meta_name);
    defer gpa.free(metadata);
    const journal_path = try env.component(ledger_mod.journal_name);
    defer gpa.free(journal_path);
    const file = try std.Io.Dir.cwd().openFile(env.io, journal_path, .{ .mode = .read_write });
    try file.writePositionalAll(env.io, "bad", original.len);
    file.close(env.io);
    const image_path = try env.archive_path();
    defer gpa.free(image_path);
    const held = try std.fmt.allocPrint(gpa, "{s}.held", .{image_path});
    defer gpa.free(held);
    try std.Io.Dir.cwd().rename(image_path, std.Io.Dir.cwd(), held, env.io);
    try testing.expectError(error.FileNotFound, env.start());
    const after_journal = try env.read_component(ledger_mod.journal_name);
    defer gpa.free(after_journal);
    const after_state = try env.read_component(ledger_mod.state_name);
    defer gpa.free(after_state);
    const after_meta = try env.read_component(meta.meta_name);
    defer gpa.free(after_meta);
    try testing.expectEqualSlices(u8, torn, after_journal);
    try testing.expectEqualSlices(u8, state, after_state);
    try testing.expectEqualSlices(u8, metadata, after_meta);
    try std.Io.Dir.cwd().rename(held, std.Io.Dir.cwd(), image_path, env.io);
    try env.start();
    try expect_state(&env, fixture.post100);
    try testing.expectEqual(original.len, try env.node.?.ledger.journal.file.length(env.io));
}

test "snapshot member refuses either missing ledger component and preserves the survivor" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.seed_compacted();
    for ([_][]const u8{ ledger_mod.journal_name, ledger_mod.state_name }) |name| {
        const path = try env.component(name);
        defer gpa.free(path);
        const held = try std.fmt.allocPrint(gpa, "{s}.held", .{path});
        defer gpa.free(held);
        const other = if (std.mem.eql(u8, name, ledger_mod.journal_name))
            ledger_mod.state_name
        else
            ledger_mod.journal_name;
        const before = try env.read_component(other);
        defer gpa.free(before);
        try std.Io.Dir.cwd().rename(path, std.Io.Dir.cwd(), held, env.io);
        try testing.expectError(error.IncompleteReplicationLedger, env.start());
        const after = try env.read_component(other);
        defer gpa.free(after);
        try testing.expectEqualSlices(u8, before, after);
        try std.Io.Dir.cwd().rename(held, std.Io.Dir.cwd(), path, env.io);
    }
    try env.start();
    try expect_state(&env, fixture.post100);
}

test "snapshot member identity-only initialization is repaired but extra artifacts forbid reset" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    const evidence_path = try env.component("snapshot.pending");
    defer gpa.free(evidence_path);
    const file = try std.Io.Dir.cwd().createFile(env.io, evidence_path, .{});
    try file.writePositionalAll(env.io, "existing-history-evidence", 0);
    file.close(env.io);
    try testing.expectError(error.IncompleteReplicationLedger, env.start());
    try std.Io.Dir.cwd().deleteFile(env.io, evidence_path);
    try env.start();
    try testing.expectEqual(@as(u64, 0), (try env.node.?.ledger.snapshot()).state.current_term);
    try testing.expectEqual(@as(u64, 0), env.node.?.ledger.journal.tail.position.index);
    try testing.expect(env.node.?.config == null);
}

test "snapshot member live compaction excludes nondurable intent and survives restart" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.seed_compacted();
    try env.start();
    const node = env.node.?;
    try node.ledger.nominate_commit(5);
    node.commit_index = 5;
    const saved = try node.ledger.snapshot();
    try env.engine.sessions.restore(env.io, fixture.retry_id, 99, 100, &.{});
    env.engine.clock.advance(env.io, 1000);
    env.engine.checkpoint_pending.store(false, .release);
    try node.compact_journal();
    try testing.expect(env.engine.checkpoint_pending.load(.acquire));
    env.base = node.ledger.journal.base;
    try testing.expectEqual(@as(u64, 5), env.base.position.index);
    try testing.expectEqualDeep(saved, try node.ledger.snapshot());
    // Publishing changes history storage, not live client session intent.
    const live_row = env.engine.sessions.map.get(fixture.retry_id).?;
    try testing.expectEqual(@as(i64, 99), live_row.txn_number);
    try testing.expectEqual(@as(u64, 1000), env.engine.clock.read(env.io));
    env.stop();
    try env.start();
    try expect_state(&env, fixture.post100);
    try testing.expectEqual(@as(u64, 4), env.node.?.applied_time);
    try testing.expectEqualDeep(saved, try env.node.?.ledger.snapshot());
}

test "snapshot member compacted peer retries require an exact base and never read retired entries" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.seed_compacted();
    try env.start();
    const node = env.node.?;
    const saved = try node.ledger.snapshot();
    // The compacted receiver checks real peer authority before log matching.
    for ([_]usize{ 0, 2 }) |leader| {
        try testing.expectError(error.InvalidSnapshotAuthority, node.handle_append(.{
            .term = 2,
            .leader = leader,
            .cluster = identity.cluster,
            .prev = env.base,
            .entries = &.{},
            .commit = 4,
        }));
    }
    const refused = try node.handle_append(.{
        .term = 2,
        .leader = 1,
        .cluster = identity.cluster,
        .prev = .{},
        .entries = &.{},
        .commit = 0,
    });
    try testing.expect(!refused.success);
    try testing.expectEqualDeep(env.base, refused.base);
    try testing.expectEqual(@as(u64, 4), refused.match);
    const accepted = try node.handle_append(.{
        .term = 2,
        .leader = 1,
        .cluster = identity.cluster,
        .prev = env.base,
        .entries = &.{},
        .commit = 4,
    });
    try testing.expect(accepted.success);
    try testing.expectEqualDeep(saved, try node.ledger.snapshot());
    try testing.expect(!node.ledger.journal.poisoned);
    const storage = @import("repl_member_storage.zig");
    const last = try node.ledger.journal.anchor(5);
    try testing.expectEqual(@as(u64, 6), try storage.peer_floor(&node.ledger.journal, &last));
    var wrong = last;
    wrong.checksum ^= 1;
    try testing.expectError(error.CommittedAnchorMismatch, storage.peer_floor(
        &node.ledger.journal,
        &wrong,
    ));
}

test "snapshot member never retires entries ahead of its live applier" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.seed_compacted();
    try env.start();
    const node = env.node.?;
    try node.ledger.append(.{ .index = 6, .term = 2 }, .noop, member.noop_payload);
    try node.ledger.sync();
    try node.ledger.nominate_commit(6);
    node.commit_index = 6;
    const saved = try node.ledger.snapshot();
    try testing.expectError(error.SnapshotApplyBehind, node.compact_journal());
    try testing.expectEqualDeep(saved, try node.ledger.snapshot());
    try testing.expectEqualDeep(env.base, node.ledger.journal.base);
    try testing.expectEqual(@as(u64, 6), (try node.ledger.journal.read(6)).position.index);
    {
        try env.engine.cluster_gate.lock(env.io);
        defer env.engine.cluster_gate.unlock(env.io);
        try env.engine.lock_catalog(true);
        defer env.engine.unlock_catalog(true);
        try node.applier.redo_entry(
            env.engine,
            try node.ledger.journal.anchor(6),
            .noop,
            member.noop_payload,
        );
    }
    node.applied_index = 6;
    try node.compact_journal();
    env.base = node.ledger.journal.base;
    try testing.expectEqual(@as(u64, 6), env.base.position.index);
    try expect_state(&env, fixture.post100);
    try testing.expectError(error.SnapshotNotAdvanced, node.compact_journal());
}

test "snapshot member startup reclaims an unpublished archive without changing active authority" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    try env.seed_compacted();
    const orphan = try env.abandoned_archive();
    defer gpa.free(orphan);
    const file = try std.Io.Dir.cwd().openFile(env.io, orphan, .{});
    file.close(env.io);
    const voter = try env.read_component(ledger_mod.state_name);
    defer gpa.free(voter);
    const journal_before = try env.read_component(ledger_mod.journal_name);
    defer gpa.free(journal_before);
    try env.start();
    try expect_state(&env, fixture.post100);
    if (std.Io.Dir.cwd().openFile(env.io, orphan, .{})) |unexpected| {
        unexpected.close(env.io);
        return error.TestOrphanArchiveNotReclaimed;
    } else |err| try testing.expectEqual(error.FileNotFound, err);
    const after_voter = try env.read_component(ledger_mod.state_name);
    defer gpa.free(after_voter);
    const after_journal = try env.read_component(ledger_mod.journal_name);
    defer gpa.free(after_journal);
    try testing.expectEqualSlices(u8, voter, after_voter);
    try testing.expectEqualSlices(u8, journal_before, after_journal);
    env.stop();
    try env.start();
    try expect_state(&env, fixture.post100);
}
