//! Test-only native-member recovery at received-generation SIGKILL boundaries.
const std = @import("std");
const generation = @import("repl_snapshot_generation.zig");
const support = @import("repl_snapshot_generation_fixture.zig");
const ledger_mod = @import("repl_ledger.zig");
const member = @import("repl_node.zig");
const fixture = @import("repl_recovery_fixture.zig");
const db = @import("db.zig");
const bson = @import("bson.zig");

pub fn main(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const mode = args.next() orelse return error.MissingMode;
    const root = args.next() orelse return error.MissingDirectory;
    const boundary = args.next() orelse return error.MissingBoundary;
    const kind = args.next() orelse return error.MissingKind;
    if (args.next() != null) return error.UnexpectedArgument;
    if (!std.mem.eql(u8, kind, "existing") and !std.mem.eql(u8, kind, "new")) {
        return error.InvalidKind;
    }
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const path = try std.fmt.allocPrint(init.gpa, "{s}/member.log", .{root});
    defer init.gpa.free(path);
    if (std.mem.eql(u8, mode, "publish") or std.mem.eql(u8, mode, "adopt")) {
        try publish(init.gpa, io, root, path, boundary, kind, std.mem.eql(u8, mode, "adopt"));
    } else if (std.mem.eql(u8, mode, "check")) {
        try check(init.gpa, io, path, boundary, kind);
    } else return error.InvalidMode;
}

fn publish(
    gpa: std.mem.Allocator,
    io: std.Io,
    root: []const u8,
    path: []const u8,
    boundary: []const u8,
    kind: []const u8,
    live: bool,
) !void {
    const directory = try std.fmt.allocPrint(gpa, "{s}.repl", .{path});
    defer gpa.free(directory);
    try std.Io.Dir.cwd().createDirPath(io, directory);
    const image = try std.fmt.allocPrint(gpa, "{s}/image.mfs", .{root});
    defer gpa.free(image);
    try support.stage(gpa, io, root, image);
    var old: ?ledger_mod.Ledger = if (std.mem.eql(u8, kind, "existing"))
        try support.create_receiver(gpa, io, directory)
    else
        null;
    defer if (old) |*ledger| ledger.close();
    var engine: db.Engine = undefined;
    const node = if (live) blk: {
        if (old) |*ledger| ledger.close();
        old = null;
        break :blk try open_member(gpa, io, path, &engine);
    } else null;
    defer if (node) |value| value.deinit();
    const file = try std.Io.Dir.cwd().openFile(io, image, .{});
    defer file.close(io);
    var value = try generation.Generation.create(
        gpa,
        io,
        directory,
        &support.candidate,
        &support.limits,
        try file.length(io),
    );
    defer value.deinit();
    var pause: Pause = .{ .io = io, .boundary = boundary, .gpa = gpa };
    value.observer = .{ .context = &pause, .observe = Pause.observe };
    try receive(&value, file, &pause);
    if (node) |owner| {
        try owner.prepare_received_snapshot(&value);
        try owner.install_received_snapshot(&value, .{
            .cluster = support.receiver.cluster,
            .term = 7,
            .leader = 1,
        });
        try owner.enter();
        owner.leave();
        try check_engine(gpa, &engine, true);
    } else {
        _ = try value.prepare(.{ .context = &pause, .validate = Pause.validate_config });
        var installed = try value.publish(if (old) |*ledger| ledger else null, 7);
        installed.ledger.close();
        installed.storage.deinit();
    }
    try std.Io.File.writeStreamingAll(.stdout(), io, "generation-published\n");
}

fn receive(value: *generation.Generation, file: std.Io.File, pause: *Pause) !void {
    var buffer: [137]u8 = undefined;
    while (value.received_bytes < value.total_bytes) {
        const offset = value.received_bytes;
        const len: usize = @intCast(@min(buffer.len, value.total_bytes - offset));
        if (try file.readPositionalAll(value.io, buffer[0..len], offset) != len) {
            return error.FixtureImageMissing;
        }
        _ = try value.append_chunk(offset, buffer[0..len]);
        try pause.reach("receiving");
    }
}

const Pause = struct {
    io: std.Io,
    boundary: []const u8,
    gpa: std.mem.Allocator,

    fn reach(self: *Pause, name: []const u8) !void {
        if (!std.mem.eql(u8, self.boundary, name)) return;
        try std.Io.File.writeStreamingAll(.stdout(), self.io, "generation-boundary\n");
        while (true) try std.Io.sleep(self.io, .fromMilliseconds(20), .awake);
    }

    fn observe(context: *anyopaque, boundary: generation.Boundary) !void {
        const self: *Pause = @ptrCast(@alignCast(context));
        try self.reach(@tagName(boundary));
    }

    fn validate_config(context: *anyopaque, bytes: []const u8) !void {
        const self: *Pause = @ptrCast(@alignCast(context));
        try support.validate_config(self.gpa, bytes);
    }
};

fn check(
    gpa: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    expected: []const u8,
    kind: []const u8,
) !void {
    var engine: db.Engine = undefined;
    const node = try open_member(gpa, io, path, &engine);
    defer node.deinit();
    const selected = if (node.meta) |value| value.storage != null else false;
    if (!std.mem.eql(u8, expected, "either")) {
        if (selected != std.mem.eql(u8, expected, "new")) return error.WrongSelectedGeneration;
    }
    if (!selected and std.mem.eql(u8, kind, "new")) {
        if (node.initialized() or node.engine_open or node.ledger_open or node.meta != null) {
            return error.OrphanAdopted;
        }
        for ([_][]const u8{ path, node.snapshots.store.pending_path }) |name| {
            if (std.Io.Dir.cwd().access(io, name, .{})) {
                return error.UnexpectedMaterialization;
            } else |err| if (err != error.FileNotFound) return err;
        }
    } else {
        try check_authority(node, selected, kind);
        try check_engine(gpa, &engine, selected);
    }
    try std.Io.File.writeStreamingAll(.stdout(), io, "generation-recovered\n");
}

fn open_member(
    gpa: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    engine: *db.Engine,
) !*member.Node {
    return member.Node.init(gpa, io, .{
        .db_path = path,
        .set_name = "rs",
        .key = @splat(4),
        .me = "127.0.0.1:1",
        .journal_bytes_max = support.options.file_bytes_max,
    }, engine);
}

fn check_authority(node: *member.Node, selected: bool, kind: []const u8) !void {
    const identity = node.meta orelse return error.MemberMissing;
    if (!std.mem.eql(u8, &identity.member, &support.receiver.member) or
        !std.mem.eql(u8, &identity.cluster, &support.receiver.cluster))
    {
        return error.MemberIdentityChanged;
    }
    if (selected and !std.meta.eql(identity.storage, support.candidate.storage)) {
        return error.StorageIdentityChanged;
    }
    const saved = try node.ledger.snapshot();
    const is_new = std.mem.eql(u8, kind, "new");
    const vote: [16]u8 = @splat(if (is_new) 0 else 5);
    if (saved.state.current_term != 7 or !std.mem.eql(u8, &saved.state.voted_for, &vote)) {
        return error.VoterChanged;
    }
    if (saved.generation != @as(u64, if (is_new) 1 else if (selected) 3 else 2)) {
        return error.VoterGenerationChanged;
    }
    if (saved.state.committed.position.index != @as(u64, if (selected) 5 else 3) or
        !std.meta.eql(saved.state.committed, node.ledger.journal.protected) or
        node.ledger.journal.base.position.index != @as(u64, if (selected) 5 else 0))
    {
        return error.CommitChanged;
    }
    if (selected and !std.meta.eql(saved.state.committed, node.ledger.journal.base)) {
        return error.BaseChanged;
    }
}

fn check_engine(gpa: std.mem.Allocator, engine: *db.Engine, selected: bool) !void {
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &key);
    const document = engine.get_doc("d", "a", key.items) orelse return error.DocumentMissing;
    if (engine.applied.position.index != @as(u64, if (selected) 5 else 3) or
        !std.mem.eql(u8, document, if (selected) fixture.post100 else fixture.post7))
    {
        return error.DocumentMismatch;
    }
    if (!std.mem.eql(u8, &engine.get_collection("d", "a").?.uuid.?, &fixture.coll_a)) {
        return error.CollectionIdentityChanged;
    }
    const tx = engine.sessions.map.get(fixture.tx_id) orelse return error.HistoryMissing;
    if (tx.txn_number != 7 or !std.mem.eql(u8, tx.commit_reply(), fixture.reply)) {
        return error.HistoryChanged;
    }
    const retry = engine.sessions.map.get(fixture.retry_id);
    if (selected) {
        const row = retry orelse return error.HistoryMissing;
        if (row.txn_number != 8 or !std.mem.eql(u8, row.at(0).outcome.doc, fixture.post8)) {
            return error.HistoryChanged;
        }
    } else if (retry != null) return error.FutureHistory;
}
