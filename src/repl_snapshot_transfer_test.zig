const std = @import("std");
const transfer = @import("repl_snapshot_transfer.zig");
const generation = @import("repl_snapshot_generation.zig");
const support = @import("repl_snapshot_generation_fixture.zig");
const archive = @import("repl_snapshot.zig");
const meta = @import("repl_meta.zig");
const member = @import("repl_node.zig");
const db = @import("db.zig");
const testing = std.testing;
const gpa = testing.allocator;

const Environment = struct {
    tmp: testing.TmpDir,
    io: std.Io,
    root: []u8,
    path: []u8,
    directory: []u8,
    image: []u8,
    offer: transfer.Offer,

    fn init(io: std.Io) !Environment {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const root = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}", .{tmp.sub_path});
        errdefer gpa.free(root);
        const path = try std.fmt.allocPrint(gpa, "{s}/member.log", .{root});
        errdefer gpa.free(path);
        const directory = try std.fmt.allocPrint(gpa, "{s}.repl", .{path});
        errdefer gpa.free(directory);
        const image = try std.fmt.allocPrint(gpa, "{s}/image.mfs", .{root});
        errdefer gpa.free(image);
        try std.Io.Dir.cwd().createDirPath(io, directory);
        try support.stage(gpa, io, root, image);
        const file = try std.Io.Dir.cwd().openFile(io, image, .{});
        defer file.close(io);
        const descriptor = try archive.inspect_file(
            io,
            file,
            support.receiver.cluster,
            support.limits.archive_bytes_max,
        );
        return .{
            .tmp = tmp,
            .io = io,
            .root = root,
            .path = path,
            .directory = directory,
            .image = image,
            .offer = .{
                .id = @splat(11),
                .image = descriptor.identity.snapshot,
                .authority = .{ .cluster = support.receiver.cluster, .term = 7, .leader = 1 },
                .base = descriptor.base,
                .bytes = try file.length(io),
            },
        };
    }

    fn deinit(self: *Environment) void {
        self.tmp.cleanup();
        for ([_][]u8{ self.root, self.path, self.directory, self.image }) |path| gpa.free(path);
    }

    fn begin(self: *Environment, receiver: *transfer.Receiver, now: i64) !transfer.Status {
        return receiver.begin(
            gpa,
            self.io,
            self.directory,
            &support.candidate,
            &support.limits,
            self.offer,
            now,
        );
    }

    fn stream(self: *Environment, receiver: *transfer.Receiver, token: [16]u8, now: i64) !void {
        const file = try std.Io.Dir.cwd().openFile(self.io, self.image, .{});
        defer file.close(self.io);
        var bytes: [137]u8 = undefined;
        var offset: u64 = 0;
        while (offset < self.offer.bytes) {
            const length: usize = @intCast(@min(bytes.len, self.offer.bytes - offset));
            const read = try file.readPositionalAll(self.io, bytes[0..length], offset);
            try testing.expectEqual(length, read);
            const reply = try receiver.append(
                self.io,
                self.offer.authority,
                token,
                offset,
                bytes[0..length],
                now,
            );
            offset = reply.offset;
        }
    }

    fn open(self: *Environment, engine: *db.Engine) !*member.Node {
        return member.Node.init(gpa, self.io, .{
            .db_path = self.path,
            .set_name = "rs",
            .key = @splat(4),
            .me = "127.0.0.1:1",
            .journal_bytes_max = support.options.file_bytes_max,
        }, engine);
    }
};

test "snapshot transfer tokens retry progress exactly and reject crossed authority" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var receiver: transfer.Receiver = .{};
    defer receiver.deinit(env.io);
    const first = try env.begin(&receiver, 0);
    const duplicate = try env.begin(&receiver, 1);
    try testing.expectEqualDeep(first.token, duplicate.token);
    var unknown = first.token;
    unknown[0] ^= 1;
    try testing.expectError(
        error.SnapshotTokenUnknown,
        receiver.append(env.io, env.offer.authority, unknown, 0, "bytes", 2),
    );
    const progress = try receiver.append(env.io, env.offer.authority, first.token, 0, "bytes", 2);
    try testing.expectEqual(@as(u64, 5), progress.offset);
    const retry = try receiver.append(env.io, env.offer.authority, first.token, 0, "bytes", 3);
    try testing.expectEqual(progress.offset, retry.offset);
    try testing.expectError(
        error.InvalidSnapshotOffset,
        receiver.append(env.io, env.offer.authority, first.token, 6, "gap", 4),
    );
    var other = env.offer.authority;
    other.leader = 2;
    try testing.expectError(
        error.SnapshotTokenUnknown,
        receiver.poll(env.io, other, first.token, false, 4),
    );
    try testing.expectError(
        error.SnapshotIncomplete,
        receiver.poll(env.io, env.offer.authority, first.token, true, 4),
    );
    try testing.expectEqual(transfer.Phase.receiving, receiver.session.?.phase);
}

test "snapshot transfer idle renewal never extends its absolute lease" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var receiver: transfer.Receiver = .{ .idle_ms = 10, .life_ms = 40 };
    defer receiver.deinit(env.io);
    const first = try env.begin(&receiver, 0);
    for ([_]i64{ 9, 18, 27, 36 }) |now| {
        _ = try receiver.poll(env.io, env.offer.authority, first.token, false, now);
    }
    try testing.expectEqual(@as(i64, 40), receiver.session.?.deadline_ms.load(.acquire));
    try testing.expectError(
        error.SnapshotLeaseExpired,
        receiver.poll(env.io, env.offer.authority, first.token, false, 41),
    );
    try receiver.expire(env.io, 41);
    try testing.expect(receiver.session == null);
    const directory = try meta.storage_path(gpa, env.directory, support.candidate.storage);
    defer gpa.free(directory);
    try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openDir(env.io, directory, .{}));
}

test "snapshot transfer supersession cannot free a validating worker or revive an old term" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var receiver: transfer.Receiver = .{};
    defer receiver.deinit(env.io);
    const first = try env.begin(&receiver, 0);
    try env.stream(&receiver, first.token, 1);
    _ = try receiver.poll(env.io, env.offer.authority, first.token, true, 2);
    const work = (try receiver.take_work(env.io, 3)).?;
    var completed = false;
    defer if (!completed) receiver.complete(env.io, work, error.Canceled);
    const permit = work.authority().permit.?;
    try receiver.note_term(env.io, env.offer.authority.cluster, 8);
    try testing.expect(!permit.allows(4));
    env.offer.authority.term = 8;
    env.offer.id = @splat(12);
    try testing.expectError(error.SnapshotBusy, env.begin(&receiver, 4));
    try testing.expect(!permit.allows(4));
    try receiver.expire(env.io, 5);
    try testing.expect(receiver.session == work and work.worker_busy);
    receiver.complete(env.io, work, error.SnapshotLeaseExpired);
    completed = true;
    try receiver.expire(env.io, 6);
    try testing.expect(receiver.session == null);
    env.offer.authority.term = 7;
    try testing.expectError(error.StaleSnapshotTerm, env.begin(&receiver, 7));
    env.offer.authority.term = 8;
    const next = try env.begin(&receiver, 8);
    try testing.expect(!std.mem.eql(u8, &next.token, &first.token));
}

const Revoke = struct {
    receiver: *transfer.Receiver,
    io: std.Io,

    fn observe(context: *anyopaque, boundary: generation.Boundary) !void {
        const self: *Revoke = @ptrCast(@alignCast(context));
        if (boundary == .generation_durable) {
            try self.receiver.note_term(self.io, support.receiver.cluster, 8);
        }
    }
};

test "snapshot transfer revocation after voter staging still prevents pointer publication" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try Environment.init(io);
    defer env.deinit();
    var engine: db.Engine = undefined;
    const node = try env.open(&engine);
    defer node.deinit();
    var receiver: transfer.Receiver = .{};
    defer receiver.deinit(io);
    const now = transfer.now_ms(io);
    const first = try env.begin(&receiver, now);
    try env.stream(&receiver, first.token, now);
    _ = try receiver.poll(io, env.offer.authority, first.token, true, now);
    const work = (try receiver.take_work(io, now)).?;
    defer if (work.worker_busy) receiver.complete(io, work, error.Canceled);
    try node.prepare_received_snapshot(&work.value);
    try receiver.ready(io, work, transfer.now_ms(io));
    var revoke: Revoke = .{ .receiver = &receiver, .io = io };
    work.value.observer = .{ .context = &revoke, .observe = Revoke.observe };
    try testing.expectError(
        error.SnapshotLeaseExpired,
        node.install_received_snapshot(&work.value, work.authority()),
    );
    try testing.expect(!work.value.may_be_selected);
    try testing.expectEqual(generation.Phase.failed, work.value.phase);
    try testing.expect(node.meta == null and !node.engine_open);
    try testing.expectEqual(@as(?meta.Meta, null), try meta.load(io, node.dir));
    receiver.complete(io, work, error.SnapshotLeaseExpired);
}

test "snapshot transfer worker rejects an image different from its declared offer" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var engine: db.Engine = undefined;
    const node = try env.open(&engine);
    defer node.deinit();
    var receiver: transfer.Receiver = .{};
    defer receiver.deinit(env.io);
    env.offer.image = @splat(15);
    const first = try env.begin(&receiver, 0);
    try env.stream(&receiver, first.token, 1);
    _ = try receiver.poll(env.io, env.offer.authority, first.token, true, 2);
    const work = (try receiver.take_work(env.io, 3)).?;
    defer if (work.worker_busy) receiver.complete(env.io, work, error.Canceled);
    try node.prepare_received_snapshot(&work.value);
    try testing.expectError(error.SnapshotOfferMismatch, receiver.ready(env.io, work, 4));
    try testing.expect(node.meta == null);
    receiver.complete(env.io, work, error.SnapshotOfferMismatch);
}

test "snapshot transfer startup reclaims unpublished generations and preserves unrelated files" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var value = try generation.Generation.create(
        gpa,
        env.io,
        env.directory,
        &support.candidate,
        &support.limits,
        env.offer.bytes,
    );
    _ = try value.append_chunk(0, "partial image");
    value.deinit();
    var root = try std.Io.Dir.cwd().openDir(env.io, env.directory, .{ .iterate = true });
    defer root.close(env.io);
    try root.writeFile(env.io, .{ .sub_path = "notes", .data = "keep" });
    try root.writeFile(env.io, .{ .sub_path = meta.meta_temporary, .data = "partial pointer" });
    var engine: db.Engine = undefined;
    const node = try env.open(&engine);
    defer node.deinit();
    try testing.expect(node.meta == null);
    var name: [meta.storage_name_len]u8 = undefined;
    const orphan = try meta.storage_name(&name, support.candidate.storage.?);
    try testing.expectError(error.FileNotFound, root.openDir(env.io, orphan, .{}));
    try testing.expectError(error.FileNotFound, root.openFile(env.io, meta.meta_temporary, .{}));
    var bytes: [16]u8 = undefined;
    try testing.expectEqualStrings("keep", try root.readFile(env.io, "notes", &bytes));
}

test "snapshot transfer missing metadata never authorizes deleting a surviving voter" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var ledger = try support.create_receiver(gpa, env.io, env.directory);
    ledger.close();
    var root = try std.Io.Dir.cwd().openDir(env.io, env.directory, .{ .iterate = true });
    defer root.close(env.io);
    var before: [128]u8 = undefined;
    const saved = try root.readFile(env.io, "replication.state", &before);
    try root.deleteFile(env.io, meta.meta_name);
    var value = try generation.Generation.create(
        gpa,
        env.io,
        env.directory,
        &support.candidate,
        &support.limits,
        env.offer.bytes,
    );
    value.deinit();
    var engine: db.Engine = undefined;
    if (env.open(&engine)) |node| {
        node.deinit();
        return error.TestUnexpectedMemberOpen;
    } else |err| try testing.expectEqual(error.IncompleteReplicationLedger, err);
    var after: [128]u8 = undefined;
    const actual = try root.readFile(env.io, "replication.state", &after);
    try testing.expectEqualSlices(u8, saved, actual);
    var name: [meta.storage_name_len]u8 = undefined;
    const orphan = try meta.storage_name(&name, support.candidate.storage.?);
    var directory = try root.openDir(env.io, orphan, .{});
    directory.close(env.io);
}

test "snapshot transfer cleanup preserves the selected image and a live incoming UUID" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var engine: db.Engine = undefined;
    const node = try env.open(&engine);
    defer node.deinit();
    var receiver: transfer.Receiver = .{};
    defer receiver.deinit(env.io);
    const now = transfer.now_ms(env.io);
    const first = try env.begin(&receiver, now);
    try env.stream(&receiver, first.token, now);
    _ = try receiver.poll(env.io, env.offer.authority, first.token, true, now);
    const work = (try receiver.take_work(env.io, now)).?;
    defer if (work.worker_busy) receiver.complete(env.io, work, error.Canceled);
    try node.prepare_received_snapshot(&work.value);
    try receiver.ready(env.io, work, transfer.now_ms(env.io));
    try node.install_received_snapshot(&work.value, work.authority());
    receiver.complete(env.io, work, null);
    const saved = try node.ledger.snapshot();
    const incoming: [16]u8 = @splat(12);
    var name: [meta.storage_name_len]u8 = undefined;
    const child = try meta.storage_name(&name, incoming);
    try node.dir.createDir(env.io, child, .default_dir);
    _ = try node.cleanup_generations(incoming);
    var kept = try node.dir.openDir(env.io, child, .{});
    kept.close(env.io);
    _ = try node.cleanup_generations(null);
    try testing.expectError(error.FileNotFound, node.dir.openDir(env.io, child, .{}));
    try testing.expectEqualDeep(saved, try node.ledger.snapshot());
    var image = try node.snapshots.store.open_archive(
        env.offer.base,
        support.receiver.cluster,
        node.snapshots.store.buffer,
    );
    image.close();
}

test "snapshot transfer unreachable garbage never prevents a valid member from opening" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io());
    defer env.deinit();
    var ledger = try support.create_receiver(gpa, env.io, env.directory);
    const saved = try ledger.snapshot();
    ledger.close();
    var root = try std.Io.Dir.cwd().openDir(env.io, env.directory, .{ .iterate = true });
    defer root.close(env.io);
    var name: [meta.storage_name_len]u8 = undefined;
    const bad = try meta.storage_name(&name, @splat(13));
    try root.writeFile(env.io, .{ .sub_path = bad, .data = "not a directory" });
    var engine: db.Engine = undefined;
    const node = try env.open(&engine);
    defer node.deinit();
    try testing.expect(node.engine_open);
    try testing.expectEqualDeep(saved, try node.ledger.snapshot());
    var bytes: [32]u8 = undefined;
    try testing.expectEqualStrings("not a directory", try root.readFile(env.io, bad, &bytes));
}
