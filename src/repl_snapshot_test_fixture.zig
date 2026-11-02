//! Test-only committed image shared by unit and process-crash publication gates.
const std = @import("std");
const store_mod = @import("repl_snapshot_store.zig");
const archive = @import("repl_snapshot.zig");
const image = @import("repl_snapshot_engine.zig");
const ledger_mod = @import("repl_ledger.zig");
const journal = @import("repl_journal.zig");
const db = @import("db.zig");
const fixture = @import("repl_recovery_fixture.zig");
pub const identity: journal.Identity = .{ .cluster = @splat(1), .member = @splat(2) };
pub const engine_identity = @import("materialization.zig").Identity{
    .cluster = identity.cluster,
    .member = identity.member,
    .generation = @splat(3),
};
pub const options: journal.Options = .{
    .payload_bytes_max = 65536,
    .file_bytes_max = 4 * 1024 * 1024,
};
const empty_doc = &[_]u8{ 5, 0, 0, 0, 0 };

pub fn stage(
    gpa: std.mem.Allocator,
    io: std.Io,
    root: []const u8,
    store: *store_mod.Store,
    index: u64,
    uuid: u8,
) !archive.Descriptor {
    const directory = try std.fmt.allocPrint(gpa, "{s}/source-{d}", .{ root, index });
    defer gpa.free(directory);
    try std.Io.Dir.cwd().createDirPath(io, directory);
    var ledger = ledger_mod.Ledger.open(gpa, io, directory, identity, options) catch |err|
        switch (err) {
            error.FileNotFound => try ledger_mod.Ledger.create(
                gpa,
                io,
                directory,
                identity,
                options,
            ),
            else => return err,
        };
    defer ledger.close();
    if (ledger.journal.tail.position.index == 0) {
        try fixture.seed(&ledger, index);
        try ledger.nominate_commit(index);
    }
    const path = try std.fmt.allocPrint(gpa, "{s}/engine.log", .{directory});
    defer gpa.free(path);
    var engine = try db.Engine.open_recovery(gpa, io, path, engine_identity, &ledger);
    defer engine.deinit();
    const base = (try ledger.snapshot()).state.committed;
    var writer = try archive.Writer.create(io, store.pending_path, .{
        .identity = .{ .cluster = identity.cluster, .snapshot = @splat(uuid) },
        .base = base,
        .engine_seq = engine.seq,
        .cluster_time = engine.clock.read(io),
        .applied_time = index,
    }, store.bytes_max);
    defer writer.close();
    return image.write(&engine, base, &writer, empty_doc);
}
