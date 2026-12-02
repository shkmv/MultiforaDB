//! Snapshot-aware member startup. No component error authorizes resetting an
//! existing voter/history. A validated image is borrowed only during opening.
const std = @import("std");
const store_mod = @import("repl_snapshot_store.zig");
const archive = @import("repl_snapshot.zig");
const journal = @import("repl_journal.zig");
const ledger_mod = @import("repl_ledger.zig");
const meta_mod = @import("repl_meta.zig");
const state_mod = @import("repl_state.zig");
const outcome = @import("repl_outcome.zig");

pub const Times = struct { applied: u64 = 0, committed: u64 = 0 };

pub const Storage = struct {
    store: store_mod.Store,
    reader: ?archive.Reader = null,

    pub fn init(
        gpa: std.mem.Allocator,
        io: std.Io,
        directory: []const u8,
        bytes_max: u64,
    ) !Storage {
        return .{ .store = try store_mod.Store.init(gpa, io, directory, bytes_max) };
    }

    pub fn deinit(self: *Storage) void {
        self.release_reader();
        self.store.deinit();
    }

    pub fn release_reader(self: *Storage) void {
        if (self.reader) |*reader| reader.close();
        self.reader = null;
    }

    pub fn open_ledger(
        self: *Storage,
        identity: journal.Identity,
        options: journal.Options,
    ) !ledger_mod.Ledger {
        const has_journal = try exists(
            self.store.io,
            self.store.directory,
            ledger_mod.journal_name,
        );
        const has_state = try exists(self.store.io, self.store.directory, ledger_mod.state_name);
        if (!has_journal and !has_state) return error.ReplicationLedgerMissing;
        if (!has_journal or !has_state) return error.IncompleteReplicationLedger;
        self.release_reader();
        const opened = try self.store.open_with_archive(identity, options);
        self.reader = opened.reader;
        return opened.ledger;
    }

    /// Caller serializes the ledger and owns the reader until release_reader.
    pub fn open_base(self: *Storage, log: *journal.Journal) !?*archive.Reader {
        if (log.base.position.index == 0) {
            self.release_reader();
            return null;
        }
        if (self.reader) |*reader| {
            if (!std.meta.eql(reader.descriptor.base, log.base)) self.release_reader();
        }
        if (self.reader == null) {
            self.reader = try self.store.open_archive(
                log.base,
                log.identity.cluster,
                self.store.buffer,
            );
        }
        self.reader.?.rewind();
        return &self.reader.?;
    }

    /// Owned config bytes, independent of the journal/image read buffer.
    pub fn config(self: *Storage, log: *journal.Journal) !?[]u8 {
        if (try self.open_base(log)) |reader| {
            const frame = (try reader.next()) orelse return error.InvalidSnapshot;
            if (frame.kind != .config) return error.InvalidSnapshot;
            return try self.store.gpa.dupe(u8, frame.payload);
        }
        if (log.tail.position.index == 0) return null;
        const entry = try log.read(1);
        if (entry.kind != .config) return error.MissingReplicaSetConfig;
        return try self.store.gpa.dupe(u8, entry.payload);
    }
};

/// That `selected` is the member meta naming `ledger`: its storage directory,
/// its cluster and member, and a journal protected exactly to the commit its
/// state saved. Returns that state. Cleanup and publication both depend on it.
/// They used to check it separately, and if the checks drifted, one would reap
/// directories under a selection the other refuses.
pub fn check_selects(
    gpa: std.mem.Allocator,
    root_path: []const u8,
    selected: meta_mod.Meta,
    ledger: *ledger_mod.Ledger,
) !state_mod.Snapshot {
    const saved = try ledger.snapshot();
    const path = try meta_mod.storage_path(gpa, root_path, selected.storage);
    defer gpa.free(path);
    if (!std.mem.eql(u8, path, ledger.directory_path)) return error.SnapshotDirectoryMismatch;
    if (!std.mem.eql(u8, &selected.cluster, &ledger.journal.identity.cluster) or
        !std.mem.eql(u8, &selected.member, &ledger.journal.identity.member))
    {
        return error.SnapshotIdentityMismatch;
    }
    if (!std.meta.eql(ledger.journal.protected, saved.state.committed)) {
        return error.CommittedAnchorMismatch;
    }
    return saved;
}

/// What an Engine at `db_path` keeps beside it: `<db_path>.data` and the log at
/// `db_path` itself, in the order a reset deletes them. Every member check and
/// reset reads this one list, so a third file cannot be missed by one of them.
pub const engine_suffixes = [_][]const u8{ ".data", "" };

/// The suffix of the first Engine file at `db_path` that exists, or null.
pub fn engine_file_present(gpa: std.mem.Allocator, io: std.Io, db_path: []const u8) !?[]const u8 {
    for (engine_suffixes) |suffix| {
        const path = try std.mem.concat(gpa, u8, &.{ db_path, suffix });
        defer gpa.free(path);
        if (try exists(io, std.Io.Dir.cwd(), path)) return suffix;
    }
    return null;
}

pub fn exists(io: std.Io, directory: std.Io.Dir, name: []const u8) !bool {
    const file = directory.openFile(io, name, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    file.close(io);
    return true;
}

/// A compacted peer can raise a leader's retry floor only with an exact
/// retained anchor. An older base cannot prove a newer matching boundary.
pub fn peer_floor(log: *journal.Journal, base: *const journal.Anchor) !u64 {
    if (base.position.index == 0 or base.position.index < log.base.position.index) return 1;
    const actual = try log.anchor(base.position.index);
    if (!std.meta.eql(actual, base.*)) return error.CommittedAnchorMismatch;
    return base.position.index + 1;
}

/// The Engine clock is not an applied-write certificate: a client can gossip
/// it ahead. Reconstruct both times even when an Engine checkpoint skips replay.
pub fn read_times(
    log: *journal.Journal,
    reader: ?*const archive.Reader,
    committed_index: u64,
    scratch: []u8,
) !Times {
    if (committed_index < log.base.position.index or committed_index > log.durable.index) {
        return error.CommittedAnchorMismatch;
    }
    if (log.base.position.index > 0 and reader == null) return error.SnapshotRequired;
    if (reader) |value| {
        if (!std.meta.eql(value.descriptor.base, log.base)) return error.SnapshotAnchorMismatch;
    }
    const base_time = if (reader) |value|
        value.descriptor.applied_time orelse return error.SnapshotAppliedTimeMissing
    else
        0;
    var scan: TimeScan = .{
        .times = .{ .applied = base_time, .committed = base_time },
        .committed_index = committed_index,
        .scratch = scratch,
    };
    try log.replay(&scan, TimeScan.collect);
    return scan.times;
}

const TimeScan = struct {
    times: Times,
    committed_index: u64,
    scratch: []u8,

    fn collect(context: *anyopaque, entry: journal.Entry) !void {
        const self: *TimeScan = @ptrCast(@alignCast(context));
        if (!entry.kind.carries_outcome()) return;
        const view = try outcome.open(entry.kind, entry.payload, self.scratch);
        self.times.applied = @max(self.times.applied, view.cluster_time);
        if (entry.position.index <= self.committed_index) {
            self.times.committed = @max(self.times.committed, view.cluster_time);
        }
    }
};
