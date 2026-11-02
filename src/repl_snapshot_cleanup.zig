//! Reclaim unreachable owned generations after durable selection validation.
//! The caller excludes jobs/initialization and protects any live incoming UUID.
//! Outgoing immutable files must be held by owned handles, not just pathnames.
const std = @import("std");
const meta = @import("repl_meta.zig");
const ledger_mod = @import("repl_ledger.zig");
const member_storage = @import("repl_member_storage.zig");
const store = @import("repl_snapshot_store.zig");
const materialization = @import("materialization.zig");

const entries_max = 4096;

pub const Options = struct {
    incoming: ?[16]u8 = null,
    required: bool = true,
};

pub fn run(
    gpa: std.mem.Allocator,
    io: std.Io,
    root: std.Io.Dir,
    root_path: []const u8,
    db_path: []const u8,
    expected: ?meta.Meta,
    ledger: ?*ledger_mod.Ledger,
    options: Options,
) !u64 {
    // Loading syncs a possibly uncertain prior pointer before any deletion.
    const selected = try meta.load(io, root);
    if (!std.meta.eql(selected, expected)) return error.SnapshotSelectionChanged;
    try validate(gpa, io, root, root_path, db_path, selected, ledger);
    const active = if (selected) |value| value.storage else null;
    return reap(io, root, active, options.incoming) catch |err| {
        if (options.required) return err;
        std.log.warn("unreachable snapshot cleanup deferred: {s}", .{@errorName(err)});
        return 0;
    };
}

fn reap(io: std.Io, root: std.Io.Dir, active: ?[16]u8, incoming: ?[16]u8) !u64 {
    var removed: u64 = 0;
    for (0..entries_max) |_| {
        const orphan = try find_orphan(io, root, active, incoming) orelse break;
        try root.deleteTree(io, &orphan);
        removed += 1;
    } else return error.SnapshotCleanupLimit;
    if (active != null) removed += try clean_legacy(io, root);
    removed += try remove_file(io, root, meta.meta_temporary);
    if (removed > 0 or active != null) try meta.sync_dir(io, root);
    return removed;
}

fn validate(
    gpa: std.mem.Allocator,
    io: std.Io,
    root: std.Io.Dir,
    root_path: []const u8,
    db_path: []const u8,
    selected: ?meta.Meta,
    active: ?*ledger_mod.Ledger,
) !void {
    if (selected) |identity| {
        const ledger = active orelse return error.SnapshotAuthorityMissing;
        _ = member_storage.check_selects(gpa, root_path, identity, ledger) catch |err| switch (err) {
            error.SnapshotDirectoryMismatch,
            error.SnapshotIdentityMismatch,
            error.CommittedAnchorMismatch,
            => return error.SnapshotAuthorityMissing,
            else => return err,
        };
        return;
    }
    if (active != null) return error.SnapshotAuthorityMissing;
    // With no selector, only unpublished new-member candidates can be reaped.
    // A surviving legacy voter/journal or Engine is never an empty member.
    for ([_][]const u8{ ledger_mod.journal_name, ledger_mod.state_name }) |name| {
        if (try member_storage.exists(io, root, name)) return error.IncompleteReplicationLedger;
    }
    if (try member_storage.engine_file_present(gpa, io, db_path) != null) {
        return error.ExistingStandaloneDatabase;
    }
}

fn find_orphan(
    io: std.Io,
    root: std.Io.Dir,
    active: ?[16]u8,
    incoming: ?[16]u8,
) !?[meta.storage_name_len]u8 {
    var iterator = root.iterate();
    for (0..entries_max) |_| {
        const entry = (try iterator.next(io)) orelse return null;
        const uuid = storage_uuid(entry.name) orelse continue;
        if (std.meta.eql(active, @as(?[16]u8, uuid)) or
            std.meta.eql(incoming, @as(?[16]u8, uuid))) continue;
        if (entry.kind != .directory) return error.InvalidStorageGeneration;
        return entry.name[0..meta.storage_name_len].*;
    }
    return error.SnapshotCleanupLimit;
}

pub fn storage_uuid(name: []const u8) ?[16]u8 {
    if (name.len != meta.storage_name_len or !std.mem.startsWith(u8, name, "g-")) return null;
    var uuid: [16]u8 = undefined;
    for (&uuid, 0..) |*byte, i| {
        const hi = lower_hex(name[2 + i * 2]) orelse return null;
        const lo = lower_hex(name[3 + i * 2]) orelse return null;
        byte.* = hi * 16 + lo;
    }
    return if (materialization.uuid_valid(uuid)) uuid else null;
}

fn lower_hex(byte: u8) ?u8 {
    return switch (byte) {
        '0'...'9' => byte - '0',
        'a'...'f' => byte - 'a' + 10,
        else => null,
    };
}

fn clean_legacy(io: std.Io, root: std.Io.Dir) !u64 {
    var removed: u64 = 0;
    const names = [_][]const u8{
        ledger_mod.journal_name,
        ledger_mod.state_name,
        "replication.state.multifora-tmp",
        store.pending_name,
        store.tail_name,
    };
    for (names) |name| removed += try remove_file(io, root, name);
    var iterator = root.iterate();
    for (0..entries_max) |_| {
        const entry = (try iterator.next(io)) orelse break;
        if (entry.kind != .file or store.parse_archive_name(entry.name) == null) continue;
        removed += try remove_file(io, root, entry.name);
    } else return error.SnapshotCleanupLimit;
    // The serialized builder alone owns this reserved scratch directory.
    try root.deleteTree(io, "snapshot-build");
    return removed;
}

fn remove_file(io: std.Io, root: std.Io.Dir, name: []const u8) !u64 {
    root.deleteFile(io, name) catch |err| switch (err) {
        error.FileNotFound => return 0,
        else => return err,
    };
    return 1;
}
