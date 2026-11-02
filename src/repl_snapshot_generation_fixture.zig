//! Shared committed history for received-generation unit and SIGKILL gates.
const std = @import("std");
const generation = @import("repl_snapshot_generation.zig");
const meta = @import("repl_meta.zig");
const journal = @import("repl_journal.zig");
const ledger_mod = @import("repl_ledger.zig");
const builder = @import("repl_snapshot_builder.zig");
const fixture = @import("repl_recovery_fixture.zig");
const outcome = @import("repl_outcome.zig");
const member = @import("repl_node.zig");
const bson = @import("bson.zig");

pub const receiver: meta.Meta = .{
    .cluster = @splat(1),
    .member = @splat(2),
    .generation = @splat(3),
};
pub const candidate: meta.Meta = .{
    .cluster = receiver.cluster,
    .member = receiver.member,
    .generation = @splat(8),
    .storage = @splat(9),
};
pub const options: journal.Options = .{
    .payload_bytes_max = 65536,
    .file_bytes_max = 128 * 1024 * 1024,
};
pub const limits: generation.Limits = .{
    .journal = .{ .file_bytes_max = options.file_bytes_max },
    .archive_bytes_max = 4 * 1024 * 1024,
};

pub fn stage(gpa: std.mem.Allocator, io: std.Io, root: []const u8, image: []const u8) !void {
    const source = try std.fmt.allocPrint(gpa, "{s}/source", .{root});
    defer gpa.free(source);
    try std.Io.Dir.cwd().createDirPath(io, source);
    const source_id: journal.Identity = .{ .cluster = receiver.cluster, .member = @splat(6) };
    var ledger = try ledger_mod.Ledger.create(gpa, io, source, source_id, options);
    defer ledger.close();
    try seed(gpa, &ledger, 4, 2);
    try ledger.nominate_commit(5);
    var storage = try @import("repl_snapshot_store.zig").Store.init(
        gpa,
        io,
        source,
        limits.archive_bytes_max,
    );
    defer storage.deinit();
    var input = try builder.Source.capture(&ledger, &storage);
    defer input.close();
    const scratch = try std.fmt.allocPrint(gpa, "{s}/builder", .{root});
    defer gpa.free(scratch);
    _ = try input.build(gpa, &.{
        .directory = scratch,
        .output_path = image,
        .snapshot_id = @splat(7),
        .generation = @splat(10),
        .bytes_max = limits.archive_bytes_max,
    });
}

pub fn create_receiver(
    gpa: std.mem.Allocator,
    io: std.Io,
    directory: []const u8,
) !ledger_mod.Ledger {
    var dir = try std.Io.Dir.cwd().openDir(io, directory, .{ .iterate = true });
    defer dir.close(io);
    try meta.install(io, dir, receiver);
    var ledger = try ledger_mod.Ledger.create(gpa, io, directory, .{
        .cluster = receiver.cluster,
        .member = receiver.member,
    }, options);
    errdefer ledger.close();
    try seed(gpa, &ledger, 2, 7);
    try ledger.nominate_commit(3);
    return ledger;
}

pub fn seed(gpa: std.mem.Allocator, ledger: *ledger_mod.Ledger, count: u64, term: u64) !void {
    try ledger.save_term_vote(term, @splat(5));
    const config = try config_bytes(gpa);
    defer gpa.free(config);
    try ledger.append(.{ .index = 1, .term = 2 }, .config, config);
    try ledger.sync();
    var index: u64 = 1;
    while (index <= count) : (index += 1) {
        try append_batch(ledger, index, fixture.batch(index));
    }
}

pub fn append_batch(ledger: *ledger_mod.Ledger, index: u64, batch: outcome.Batch) !void {
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const bytes = try outcome.encode(&output, &scratch, batch);
    try ledger.append(.{ .index = index + 1, .term = 2 }, batch.kind, bytes);
    try ledger.sync();
}

fn config_bytes(gpa: std.mem.Allocator) ![]u8 {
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
            .{ .doc = &.{
                .{ .key = "_id", .value = .{ .int32 = 2 } },
                .{ .key = "host", .value = .{ .string = "127.0.0.1:3" } },
            } },
        } } },
    }, gpa, &bytes);
    return bytes.toOwnedSlice(gpa);
}

pub fn validate_config(gpa: std.mem.Allocator, bytes: []const u8) !void {
    var why: []const u8 = "";
    var config = try member.parse_config(gpa, bytes, "rs", &why);
    defer config.deinit();
    if (config.find("127.0.0.1:1") == null) return error.SnapshotMemberMissing;
}
