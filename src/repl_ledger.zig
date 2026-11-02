//! P4 storage coupling, not an election or Engine application layer.
//! Fixed component names in a single-owner directory. See design review §4.4.
//! A locally durable anchor is NOT proof of majority commitment; consensus owns that proof.
const std = @import("std");
const journal_mod = @import("repl_journal.zig");
const state_mod = @import("repl_state.zig");
const assert = @import("assert.zig").assert;

pub const journal_name = "replication.journal";
pub const state_name = "replication.state";

pub const Ledger = struct {
    journal: journal_mod.Journal,
    state: state_mod.Store,
    fenced: bool = false,
    /// Owned binding for snapshot publication; all component paths share it.
    directory_path: []u8,

    /// Refuses partial/existing initialization; never resets an existing voter/history.
    pub fn create(
        gpa: std.mem.Allocator,
        io: std.Io,
        directory: []const u8,
        identity: journal_mod.Identity,
        options: journal_mod.Options,
    ) !Ledger {
        return create_snapshot(gpa, io, directory, identity, options, &.{});
    }

    /// A new, unpublished storage generation or private image validator. The
    /// owner supplies the certified base and retains authority over publication.
    pub fn create_snapshot(
        gpa: std.mem.Allocator,
        io: std.Io,
        directory: []const u8,
        identity: journal_mod.Identity,
        options: journal_mod.Options,
        initial: *const state_mod.Snapshot,
    ) !Ledger {
        try initial.validate();
        const directory_path = try gpa.dupe(u8, directory);
        errdefer gpa.free(directory_path);
        var paths = try Paths.init(gpa, directory);
        defer paths.deinit(gpa);
        try ensure_absent(io, paths.journal);
        try ensure_absent(io, paths.state);
        try ensure_absent(io, paths.temporary);
        var log = try journal_mod.Journal.create_after(
            gpa,
            io,
            paths.journal,
            identity,
            options,
            initial.state.committed,
        );
        errdefer log.close();
        const store = try state_mod.Store.create_snapshot(gpa, io, paths.state, identity, initial);
        return .{ .journal = log, .state = store, .directory_path = directory_path };
    }

    pub fn open(
        gpa: std.mem.Allocator,
        io: std.Io,
        directory: []const u8,
        identity: journal_mod.Identity,
        options: journal_mod.Options,
    ) !Ledger {
        const directory_path = try gpa.dupe(u8, directory);
        errdefer gpa.free(directory_path);
        var paths = try Paths.init(gpa, directory);
        defer paths.deinit(gpa);
        var store = try state_mod.Store.open(gpa, io, paths.state, identity);
        errdefer store.close();
        const saved = try store.snapshot();
        const log = try journal_mod.Journal.open_protected(
            gpa,
            io,
            paths.journal,
            identity,
            options,
            saved.state.committed,
            saved.state.current_term,
        );
        assert(std.meta.eql(log.protected, saved.state.committed));
        return .{ .journal = log, .state = store, .directory_path = directory_path };
    }

    pub fn close(self: *Ledger) void {
        self.state.gpa.free(self.directory_path);
        self.journal.close();
        self.state.close();
        self.* = undefined;
    }

    pub fn snapshot(self: *const Ledger) !state_mod.Snapshot {
        try self.healthy();
        return self.state.snapshot();
    }

    /// Persist term/vote without changing the nominated commit anchor.
    pub fn save_term_vote(self: *Ledger, term: u64, voted_for: [16]u8) !void {
        var value = (try self.snapshot()).state;
        value.current_term = term;
        value.voted_for = voted_for;
        try self.save_state(value);
    }

    pub fn append(
        self: *Ledger,
        position: journal_mod.Position,
        kind: journal_mod.Kind,
        payload: []const u8,
    ) !void {
        const saved = try self.snapshot();
        if (position.term > saved.state.current_term) return error.JournalTermAheadOfState;
        self.journal.append(position, kind, payload) catch |err| {
            if (self.journal.poisoned) self.fenced = true;
            return err;
        };
    }

    pub fn sync(self: *Ledger) !void {
        try self.healthy();
        self.journal.sync() catch |err| {
            self.fenced = true;
            return err;
        };
    }

    /// Nominate a real locally durable entry. Caller still owes the quorum decision.
    pub fn nominate_commit(self: *Ledger, index: u64) !void {
        var value = (try self.snapshot()).state;
        if (index > self.journal.durable.index) return error.AnchorNotDurable;
        value.committed = self.journal.anchor(index) catch |err| {
            if (self.journal.poisoned) self.fenced = true;
            return err;
        };
        try self.save_state(value);
    }

    pub fn truncate_after(self: *Ledger, index: u64) !void {
        try self.healthy();
        self.journal.truncate_after(index) catch |err| {
            if (self.journal.poisoned) self.fenced = true;
            return err;
        };
        assert((try self.state.snapshot()).state.committed.position.index <= index);
    }

    fn save_state(self: *Ledger, value: state_mod.State) !void {
        if (self.journal.prefix_end != null) return error.ReadOnlyJournal;
        try self.healthy();
        self.state.save(value) catch |err| {
            if (self.state.poisoned) self.fenced = true;
            return err;
        };
        // Single owner: no journal mutation can interleave with snapshot installation.
        self.journal.protect(value.committed) catch |err| {
            self.fenced = true;
            return err;
        };
        assert(std.meta.eql(self.journal.protected, value.committed));
    }

    fn healthy(self: *const Ledger) !void {
        if (self.fenced or self.journal.poisoned or self.state.poisoned) return error.LedgerFenced;
    }
};

const Paths = struct {
    journal: []u8,
    state: []u8,
    temporary: []u8,

    fn init(gpa: std.mem.Allocator, directory: []const u8) !Paths {
        const log = try std.fmt.allocPrint(gpa, "{s}/{s}", .{ directory, journal_name });
        errdefer gpa.free(log);
        const state = try std.fmt.allocPrint(gpa, "{s}/{s}", .{ directory, state_name });
        errdefer gpa.free(state);
        const temporary = try std.fmt.allocPrint(gpa, "{s}.multifora-state-tmp", .{state});
        return .{ .journal = log, .state = state, .temporary = temporary };
    }

    fn deinit(self: *Paths, gpa: std.mem.Allocator) void {
        gpa.free(self.journal);
        gpa.free(self.state);
        gpa.free(self.temporary);
    }
};

fn ensure_absent(io: std.Io, path: []const u8) !void {
    const file = std.Io.Dir.cwd().openFile(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    file.close(io);
    return error.PathAlreadyExists;
}

const testing = std.testing;
const test_identity: journal_mod.Identity = .{ .cluster = @splat(1), .member = @splat(2) };
const test_options: journal_mod.Options = .{ .payload_bytes_max = 64, .file_bytes_max = 4096 };

const Fixture = struct {
    tmp: testing.TmpDir,
    directory: []u8,
    io: std.Io,

    fn init(io: std.Io) !Fixture {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const directory = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}", .{
            tmp.sub_path,
        });
        return .{ .tmp = tmp, .directory = directory, .io = io };
    }

    fn deinit(self: *Fixture) void {
        self.tmp.cleanup();
        testing.allocator.free(self.directory);
    }

    fn create(self: *Fixture) !Ledger {
        return Ledger.create(
            testing.allocator,
            self.io,
            self.directory,
            test_identity,
            test_options,
        );
    }

    fn open(self: *Fixture) !Ledger {
        return Ledger.open(testing.allocator, self.io, self.directory, test_identity, test_options);
    }

    fn seed(self: *Fixture) !Ledger {
        var ledger = try self.create();
        errdefer ledger.close();
        try ledger.save_term_vote(2, @splat(3));
        try ledger.append(.{ .index = 1, .term = 1 }, .outcome, "kept");
        try ledger.sync();
        try ledger.nominate_commit(1);
        try ledger.append(.{ .index = 2, .term = 2 }, .transaction, "losing");
        try ledger.sync();
        return ledger;
    }
};

test "ledger binds commits to real durable entries and restores protection" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var ledger = try fixture.create();
    try testing.expectError(error.JournalTermAheadOfState, ledger.append(
        .{ .index = 1, .term = 1 },
        .outcome,
        "unpersisted term",
    ));
    try ledger.save_term_vote(1, @splat(3));
    try ledger.append(.{ .index = 1, .term = 1 }, .outcome, "kept");
    try testing.expectError(error.AnchorNotDurable, ledger.nominate_commit(1));
    try testing.expectEqual(@as(u64, 0), (try ledger.snapshot()).state.committed.position.index);
    try ledger.sync();
    try ledger.nominate_commit(1);
    const anchor_value = (try ledger.snapshot()).state.committed;
    try testing.expectEqualDeep(try ledger.journal.anchor(1), anchor_value);
    try testing.expectError(error.AnchorNotDurable, ledger.nominate_commit(2));
    try testing.expectError(error.CommitRegression, ledger.nominate_commit(0));
    try testing.expect(!ledger.fenced);
    ledger.close();
    ledger = try fixture.open();
    defer ledger.close();
    try testing.expectEqualDeep(anchor_value, ledger.journal.protected);
    try testing.expectError(error.CommittedPrefixProtected, ledger.truncate_after(0));
}

test "ledger removes losing suffix replaces its term and preserves commit identity" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var ledger = try fixture.seed();
    const kept = (try ledger.snapshot()).state.committed;
    try ledger.truncate_after(1);
    try ledger.save_term_vote(3, @splat(4));
    try ledger.append(.{ .index = 2, .term = 3 }, .transaction, "replacement");
    try ledger.sync();
    ledger.close();
    ledger = try fixture.open();
    defer ledger.close();
    try testing.expectEqualDeep(kept, (try ledger.snapshot()).state.committed);
    try testing.expectEqualStrings("replacement", (try ledger.journal.read(2)).payload);
    try ledger.nominate_commit(2);
    try testing.expectError(error.CommittedPrefixProtected, ledger.truncate_after(1));
}

test "ledger rejects a checksummed wrong anchor before modifying a torn journal" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var ledger = try fixture.seed();
    var saved = (try ledger.snapshot()).state;
    saved.committed = try ledger.journal.anchor(2);
    saved.committed.checksum ^= 1;
    try ledger.state.save(saved); // Fault setup bypasses the coupled nomination API.
    const full_size = (try ledger.journal.file.stat(fixture.io)).size;
    try ledger.journal.file.setLength(fixture.io, full_size + 3);
    try ledger.journal.file.writePositionalAll(fixture.io, "bad", full_size);
    ledger.close();
    try testing.expectError(error.CommittedAnchorMismatch, fixture.open());
    var paths = try Paths.init(testing.allocator, fixture.directory);
    defer paths.deinit(testing.allocator);
    const file = try std.Io.Dir.cwd().openFile(fixture.io, paths.journal, .{});
    defer file.close(fixture.io);
    try testing.expectEqual(full_size + 3, (try file.stat(fixture.io)).size);
}

test "ledger rejects missing committed data before tail repair" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var ledger = try fixture.seed();
    try ledger.nominate_commit(2);
    const full_size = (try ledger.journal.file.stat(fixture.io)).size;
    try ledger.journal.file.setLength(fixture.io, full_size - 3);
    ledger.close();
    try testing.expectError(error.CommittedAnchorMissing, fixture.open());
    var paths = try Paths.init(testing.allocator, fixture.directory);
    defer paths.deinit(testing.allocator);
    const file = try std.Io.Dir.cwd().openFile(fixture.io, paths.journal, .{});
    defer file.close(fixture.io);
    try testing.expectEqual(full_size - 3, (try file.stat(fixture.io)).size);
}

fn fail_sync(_: ?*anyopaque, _: std.Io.File) std.Io.File.SyncError!void {
    return error.InputOutput;
}

test "ledger fences all operations after uncertain commit state installation" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var ledger = try fixture.seed();
    var vtable = fixture.io.vtable.*;
    vtable.fileSync = fail_sync;
    ledger.state.io = .{ .userdata = fixture.io.userdata, .vtable = &vtable };
    try testing.expectError(error.InputOutput, ledger.nominate_commit(2));
    try testing.expectError(error.LedgerFenced, ledger.save_term_vote(3, @splat(4)));
    try testing.expectError(error.LedgerFenced, ledger.truncate_after(1));
    try testing.expectError(error.LedgerFenced, ledger.append(
        .{ .index = 3, .term = 2 },
        .outcome,
        "forbidden",
    ));
    ledger.close();
    ledger = try fixture.open();
    defer ledger.close();
    try testing.expectEqual(@as(u64, 1), (try ledger.snapshot()).state.committed.position.index);
}

test "ledger fences a failed suffix sync and reopens the protected shortened prefix" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var ledger = try fixture.seed();
    var vtable = fixture.io.vtable.*;
    vtable.fileSync = fail_sync;
    ledger.journal.io = .{ .userdata = fixture.io.userdata, .vtable = &vtable };
    try testing.expectError(error.InputOutput, ledger.truncate_after(1));
    try testing.expectError(error.LedgerFenced, ledger.snapshot());
    ledger.close();
    ledger = try fixture.open();
    defer ledger.close();
    try testing.expectEqual(@as(u64, 1), ledger.journal.durable.index);
    try testing.expectError(error.CommittedPrefixProtected, ledger.truncate_after(0));
}

test "ledger opening never initializes a missing journal or missing voter" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    for ([_][]const u8{ journal_name, state_name }) |missing| {
        var fixture = try Fixture.init(threaded.io());
        defer fixture.deinit();
        var ledger = try fixture.seed();
        ledger.close();
        const path = try std.fmt.allocPrint(testing.allocator, "{s}/{s}", .{
            fixture.directory, missing,
        });
        defer testing.allocator.free(path);
        try std.Io.Dir.cwd().deleteFile(fixture.io, path);
        try testing.expectError(error.FileNotFound, fixture.open());
        try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(
            fixture.io,
            path,
            .{},
        ));
        try testing.expectError(error.PathAlreadyExists, fixture.create());
    }
}

test "ledger initialization refuses leftover reserved temporary state" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var paths = try Paths.init(testing.allocator, fixture.directory);
    defer paths.deinit(testing.allocator);
    const file = try std.Io.Dir.cwd().createFile(fixture.io, paths.temporary, .{});
    file.close(fixture.io);
    try testing.expectError(error.PathAlreadyExists, fixture.create());
    try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(
        fixture.io,
        paths.journal,
        .{},
    ));
}
