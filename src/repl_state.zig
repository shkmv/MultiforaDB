//! Isolated P4 durable election/commit state; no consensus or Engine integration.
//! Caller proves journal coverage and quorum before nominating a commit anchor.
//! Single owner/process. The temporary sibling is reserved for this store.
//! See docs/P4_REPLICATION_DESIGN_REVIEW.md §4.3 for installation/failure ordering.
const std = @import("std");
const journal = @import("repl_journal.zig");
const assert = @import("assert.zig").assert;

pub const snapshot_len = 128;
const magic = "MFSTATE1";
const version = 1;

pub const Anchor = journal.Anchor;

pub const State = struct {
    current_term: u64 = 0,
    voted_for: [16]u8 = @splat(0),
    committed: Anchor = .{},
};

pub const Snapshot = struct {
    generation: u64 = 0,
    state: State = .{},

    pub fn validate(self: *const Snapshot) !void {
        try validate_state(self.state);
        if ((self.generation == 0) != (self.state.current_term == 0)) {
            return error.InvalidReplicationState;
        }
    }
};

/// Compute a copy for a new storage generation, preserving exact term/vote.
/// The owner still proves quorum/leader authority before advancing commit.
pub fn with_committed(previous: *const Snapshot, committed: *const Anchor) !Snapshot {
    try previous.validate();
    var next = previous.*;
    next.state.committed = committed.*;
    try validate_transition(previous.state, next.state);
    if (std.meta.eql(previous.state, next.state)) return next;
    next.generation = std.math.add(u64, previous.generation, 1) catch
        return error.GenerationExhausted;
    return next;
}

pub const Store = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    directory: std.Io.Dir,
    name: []u8,
    temporary: []u8,
    identity: journal.Identity,
    installed: Snapshot = .{},
    poisoned: bool = false,

    /// Explicit creation. Never replaces an existing authoritative voter file.
    pub fn create(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: journal.Identity,
    ) !Store {
        return create_snapshot(gpa, io, path, identity, &.{});
    }

    /// Exclusively create a new generation's voter copy, never overwrite an
    /// existing current voter. The caller owns storage-generation publication.
    pub fn create_snapshot(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: journal.Identity,
        initial: *const Snapshot,
    ) !Store {
        try initial.validate();
        var self = try prepare(gpa, io, path, identity);
        errdefer self.close();
        try self.install(initial.*, true);
        return self;
    }

    /// Missing/corrupt files are errors, never an invitation to reset a voter.
    pub fn open(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: journal.Identity,
    ) !Store {
        var self = try prepare(gpa, io, path, identity);
        errdefer self.close();
        const file = try self.directory.openFile(io, self.name, .{ .mode = .read_write });
        defer file.close(io);
        if ((try file.stat(io)).size != snapshot_len) return error.CorruptReplicationState;
        var bytes: [snapshot_len]u8 = undefined;
        if (try file.readPositionalAll(io, &bytes, 0) != bytes.len) {
            return error.CorruptReplicationState;
        }
        const snapshot_value = try decode(&bytes, identity);
        // Also cover a previously uncertain rename/fsync result before making the state usable.
        try file.sync(io);
        try self.sync_directory();
        self.installed = snapshot_value;
        return self;
    }

    pub fn close(self: *Store) void {
        self.directory.close(self.io);
        self.gpa.free(self.name);
        self.gpa.free(self.temporary);
        self.* = undefined;
    }

    pub fn snapshot(self: *const Store) !Snapshot {
        if (self.poisoned) return error.ReplicationStatePoisoned;
        return self.installed;
    }

    /// Success is durable installation, not proof of a quorum or a valid candidate.
    pub fn save(self: *Store, state: State) !void {
        if (self.poisoned) return error.ReplicationStatePoisoned;
        try validate_transition(self.installed.state, state);
        if (std.meta.eql(self.installed.state, state)) return;
        if (self.installed.generation == std.math.maxInt(u64)) return error.GenerationExhausted;
        const next: Snapshot = .{ .generation = self.installed.generation + 1, .state = state };
        errdefer self.poisoned = true;
        try self.install(next, false);
        assert(self.installed.generation == next.generation);
        assert(std.meta.eql(self.installed.state, state));
    }

    fn prepare(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: journal.Identity,
    ) !Store {
        if (zero(&identity.cluster) or zero(&identity.member)) return error.InvalidStateIdentity;
        const basename = std.Io.Dir.path.basename(path);
        if (basename.len == 0 or std.mem.eql(u8, basename, ".") or
            std.mem.eql(u8, basename, ".."))
        {
            return error.InvalidStatePath;
        }
        const name = try gpa.dupe(u8, basename);
        errdefer gpa.free(name);
        const temporary = try std.fmt.allocPrint(gpa, "{s}.multifora-state-tmp", .{name});
        errdefer gpa.free(temporary);
        const parent = std.Io.Dir.path.dirname(path) orelse ".";
        const directory = try std.Io.Dir.cwd().openDir(io, parent, .{ .iterate = true });
        return .{
            .gpa = gpa,
            .io = io,
            .directory = directory,
            .name = name,
            .temporary = temporary,
            .identity = identity,
        };
    }

    fn install(self: *Store, snapshot_value: Snapshot, creating: bool) !void {
        const bytes = encode(snapshot_value, self.identity);
        const file = try self.directory.createFile(self.io, self.temporary, .{ .read = true });
        defer file.close(self.io);
        try file.writePositionalAll(self.io, &bytes, 0);
        try file.sync(self.io);
        if (creating) {
            try self.directory.renamePreserve(self.temporary, self.directory, self.name, self.io);
        } else try self.directory.rename(self.temporary, self.directory, self.name, self.io);
        try self.sync_directory();
        self.installed = snapshot_value;
    }

    fn sync_directory(self: *Store) !void {
        const file: std.Io.File = .{
            .handle = self.directory.handle,
            .flags = .{ .nonblocking = false },
        };
        try file.sync(self.io);
    }
};

fn validate_state(state: State) !void {
    const commit = state.committed.position;
    if (state.current_term == 0 and !zero(&state.voted_for)) return error.InvalidReplicationState;
    if (commit.index == 0) {
        if (commit.term != 0 or state.committed.checksum != 0) return error.InvalidReplicationState;
    } else if (commit.term == 0 or commit.term > state.current_term) {
        return error.InvalidReplicationState;
    }
}

fn validate_transition(previous: State, next: State) !void {
    try validate_state(next);
    if (next.current_term < previous.current_term) return error.TermRegression;
    if (next.current_term == previous.current_term and !zero(&previous.voted_for) and
        !std.mem.eql(u8, &previous.voted_for, &next.voted_for))
    {
        return error.AlreadyVoted;
    }
    const before = previous.committed.position;
    const after = next.committed.position;
    if (after.index < before.index) return error.CommitRegression;
    if (after.index == before.index and !std.meta.eql(previous.committed, next.committed)) {
        return error.CommittedAnchorChanged;
    }
    if (after.term < before.term) return error.CommitRegression;
}

fn encode(snapshot_value: Snapshot, identity: journal.Identity) [snapshot_len]u8 {
    var bytes: [snapshot_len]u8 = @splat(0);
    @memcpy(bytes[0..8], magic);
    put(u32, &bytes, 8, version);
    put(u32, &bytes, 12, snapshot_len);
    @memcpy(bytes[16..32], &identity.cluster);
    @memcpy(bytes[32..48], &identity.member);
    put(u64, &bytes, 48, snapshot_value.generation);
    put(u64, &bytes, 56, snapshot_value.state.current_term);
    @memcpy(bytes[64..80], &snapshot_value.state.voted_for);
    put(u64, &bytes, 80, snapshot_value.state.committed.position.index);
    put(u64, &bytes, 88, snapshot_value.state.committed.position.term);
    put(u64, &bytes, 96, snapshot_value.state.committed.checksum);
    put(u64, &bytes, 120, std.hash.XxHash3.hash(0, bytes[0..120]));
    return bytes;
}

fn decode(bytes: *const [snapshot_len]u8, identity: journal.Identity) !Snapshot {
    if (!std.mem.eql(u8, bytes[0..8], magic) or get(u32, bytes, 12) != snapshot_len or
        !zero(bytes[104..120]) or
        get(u64, bytes, 120) != std.hash.XxHash3.hash(0, bytes[0..120]))
    {
        return error.CorruptReplicationState;
    }
    if (get(u32, bytes, 8) != version) return error.UnsupportedStateVersion;
    if (!std.mem.eql(u8, bytes[16..32], &identity.cluster) or
        !std.mem.eql(u8, bytes[32..48], &identity.member))
    {
        return error.StateIdentityMismatch;
    }
    const snapshot_value: Snapshot = .{
        .generation = get(u64, bytes, 48),
        .state = .{
            .current_term = get(u64, bytes, 56),
            .voted_for = bytes[64..80].*,
            .committed = .{
                .position = .{ .index = get(u64, bytes, 80), .term = get(u64, bytes, 88) },
                .checksum = get(u64, bytes, 96),
            },
        },
    };
    validate_state(snapshot_value.state) catch return error.CorruptReplicationState;
    if ((snapshot_value.generation == 0) != (snapshot_value.state.current_term == 0)) {
        return error.CorruptReplicationState;
    }
    return snapshot_value;
}

fn zero(bytes: []const u8) bool {
    for (bytes) |byte| {
        if (byte != 0) return false;
    }
    return true;
}

fn put(comptime T: type, bytes: []u8, offset: usize, value: T) void {
    std.mem.writeInt(T, bytes[offset..][0..@sizeOf(T)], value, .little);
}

fn get(comptime T: type, bytes: []const u8, offset: usize) T {
    return std.mem.readInt(T, bytes[offset..][0..@sizeOf(T)], .little);
}

const testing = std.testing;
const test_identity: journal.Identity = .{ .cluster = @splat(1), .member = @splat(2) };
const test_vote: State = .{ .current_term = 1, .voted_for = @splat(3) };

const Fixture = struct {
    tmp: testing.TmpDir,
    path: []u8,
    io: std.Io,

    fn init(io: std.Io) !Fixture {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/state", .{
            tmp.sub_path,
        });
        return .{ .tmp = tmp, .path = path, .io = io };
    }

    fn deinit(self: *Fixture) void {
        self.tmp.cleanup();
        testing.allocator.free(self.path);
    }

    fn create(self: *Fixture) !Store {
        return Store.create(testing.allocator, self.io, self.path, test_identity);
    }

    fn open(self: *Fixture) !Store {
        return Store.open(testing.allocator, self.io, self.path, test_identity);
    }

    fn write(self: *Fixture, bytes: []const u8) !void {
        const file = try std.Io.Dir.cwd().createFile(self.io, self.path, .{ .read = true });
        defer file.close(self.io);
        try file.writePositionalAll(self.io, bytes, 0);
    }
};

test "replication state preserves one vote per term across reopen" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var first = try fixture.create();
    try first.save(test_vote);
    first.close();
    var store = try fixture.open();
    defer store.close();
    try testing.expectEqualDeep(test_vote, (try store.snapshot()).state);
    var other = test_vote;
    other.voted_for = @splat(4);
    try testing.expectError(error.AlreadyVoted, store.save(other));
    other.voted_for = @splat(0);
    try testing.expectError(error.AlreadyVoted, store.save(other));
    try testing.expectError(error.TermRegression, store.save(.{}));
    try store.save(test_vote);
    try testing.expectEqual(@as(u64, 1), (try store.snapshot()).generation);
    other.current_term = 2;
    try store.save(other);
    other.voted_for = @splat(4);
    try store.save(other);
    try testing.expectEqual(@as(u64, 3), (try store.snapshot()).generation);
}

test "replication state commit anchors cannot move backwards or change at the same index" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var store = try fixture.create();
    var state = test_vote;
    state.current_term = 2;
    state.committed = .{ .position = .{ .index = 10, .term = 1 }, .checksum = 123 };
    try store.save(state);
    store.close();
    store = try fixture.open();
    defer store.close();
    var wrong = state;
    wrong.committed.checksum = 124;
    try testing.expectError(error.CommittedAnchorChanged, store.save(wrong));
    wrong = state;
    wrong.committed.position.term = 2;
    try testing.expectError(error.CommittedAnchorChanged, store.save(wrong));
    wrong = state;
    wrong.committed.position.index = 9;
    try testing.expectError(error.CommitRegression, store.save(wrong));
    wrong = state;
    wrong.committed.position.term = 3;
    try testing.expectError(error.InvalidReplicationState, store.save(wrong));
    wrong = state;
    wrong.committed.position = .{ .index = 11, .term = 0 };
    try testing.expectError(error.InvalidReplicationState, store.save(wrong));
    try testing.expectEqualDeep(state, (try store.snapshot()).state);
    try testing.expect(!store.poisoned);
}

test "replication state explicit create never resets an existing voter" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    try testing.expectError(error.FileNotFound, fixture.open());
    var store = try fixture.create();
    try store.save(test_vote);
    store.close();
    try testing.expectError(error.PathAlreadyExists, fixture.create());
    store = try fixture.open();
    defer store.close();
    try testing.expectEqualDeep(test_vote, (try store.snapshot()).state);
}

test "replication state remains bounded and never allocates after initialization" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var failing = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 2 });
    var store = try Store.create(failing.allocator(), fixture.io, fixture.path, test_identity);
    defer store.close();
    var state = test_vote;
    for (1..101) |index| {
        state.committed = .{ .position = .{ .index = index, .term = 1 }, .checksum = index + 7 };
        try store.save(state);
        const file = try store.directory.openFile(store.io, store.name, .{});
        try testing.expectEqual(@as(u64, snapshot_len), (try file.stat(store.io)).size);
        file.close(store.io);
        try testing.expectError(error.FileNotFound, store.directory.openFile(
            store.io,
            store.temporary,
            .{},
        ));
    }
    try testing.expectEqual(@as(u64, 100), (try store.snapshot()).generation);
}

test "replication state short or corrupt authoritative files never use a valid temporary" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var store = try fixture.create();
    try store.save(test_vote);
    var pending: Snapshot = .{ .generation = 2, .state = test_vote };
    pending.state.current_term = 99;
    const bytes = encode(pending, test_identity);
    const temp = try store.directory.createFile(store.io, store.temporary, .{ .read = true });
    try temp.writePositionalAll(store.io, &bytes, 0);
    try temp.sync(store.io);
    temp.close(store.io);
    store.close();
    store = try fixture.open();
    try testing.expectEqualDeep(test_vote, (try store.snapshot()).state);
    store.close();
    var main = encode(.{ .generation = 1, .state = test_vote }, test_identity);
    for (0..snapshot_len) |cut| {
        try fixture.write(main[0..cut]);
        try testing.expectError(error.CorruptReplicationState, fixture.open());
    }
    for (0..snapshot_len) |offset| {
        main[offset] ^= 1;
        try fixture.write(&main);
        try testing.expectError(error.CorruptReplicationState, fixture.open());
        main[offset] ^= 1;
    }
}

test "replication state format identities and impossible checksummed snapshots fail closed" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var store = try fixture.create();
    try store.save(test_vote);
    store.close();
    try testing.expectError(error.StateIdentityMismatch, Store.open(
        testing.allocator,
        fixture.io,
        fixture.path,
        .{ .cluster = @splat(5), .member = test_identity.member },
    ));
    var bytes = encode(.{ .generation = 1, .state = test_vote }, test_identity);
    put(u32, &bytes, 8, 2);
    put(u64, &bytes, 120, std.hash.XxHash3.hash(0, bytes[0..120]));
    try fixture.write(&bytes);
    try testing.expectError(error.UnsupportedStateVersion, fixture.open());
    const impossible = [_]Snapshot{
        .{ .generation = 1 },
        .{ .state = test_vote },
        .{ .generation = 1, .state = .{ .voted_for = @splat(3) } },
        .{ .generation = 1, .state = .{
            .current_term = 1,
            .committed = .{ .position = .{ .index = 1, .term = 2 } },
        } },
    };
    for (impossible) |snapshot_value| {
        bytes = encode(snapshot_value, test_identity);
        try fixture.write(&bytes);
        try testing.expectError(error.CorruptReplicationState, fixture.open());
    }
}

fn fail_sync(_: ?*anyopaque, _: std.Io.File) std.Io.File.SyncError!void {
    return error.InputOutput;
}

fn fail_directory_sync(userdata: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    const stat = file.stat(io) catch return error.InputOutput;
    if (stat.kind == .directory) return error.InputOutput;
    return file.sync(io);
}

fn fail_rename(
    _: ?*anyopaque,
    _: std.Io.Dir,
    _: []const u8,
    _: std.Io.Dir,
    _: []const u8,
) std.Io.Dir.RenameError!void {
    return error.AccessDenied;
}

test "replication state file sync or rename failure cannot publish the next vote" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    for (0..2) |failure| {
        var fixture = try Fixture.init(threaded.io());
        defer fixture.deinit();
        var store = try fixture.create();
        try store.save(test_vote);
        var vtable = fixture.io.vtable.*;
        if (failure == 0) vtable.fileSync = fail_sync else vtable.dirRename = fail_rename;
        store.io = .{ .userdata = fixture.io.userdata, .vtable = &vtable };
        var next = test_vote;
        next.current_term = 2;
        next.voted_for = @splat(4);
        if (failure == 0) {
            try testing.expectError(error.InputOutput, store.save(next));
        } else try testing.expectError(error.AccessDenied, store.save(next));
        try testing.expectEqualDeep(test_vote, store.installed.state);
        try testing.expectError(error.ReplicationStatePoisoned, store.snapshot());
        try testing.expectError(error.ReplicationStatePoisoned, store.save(next));
        store.close();
        store = try fixture.open();
        try testing.expectEqualDeep(test_vote, (try store.snapshot()).state);
        store.close();
    }
}

test "replication state directory sync failure has uncertain disk state but no published success" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var store = try fixture.create();
    try store.save(test_vote);
    var vtable = fixture.io.vtable.*;
    vtable.fileSync = fail_directory_sync;
    store.io = .{ .userdata = fixture.io.userdata, .vtable = &vtable };
    var next = test_vote;
    next.current_term = 2;
    next.voted_for = @splat(4);
    try testing.expectError(error.InputOutput, store.save(next));
    try testing.expectEqualDeep(test_vote, store.installed.state);
    try testing.expectEqual(@as(u64, 1), store.installed.generation);
    try testing.expectError(error.ReplicationStatePoisoned, store.snapshot());
    store.close();
    store = try fixture.open();
    defer store.close();
    // This process observed rename succeed; reopen syncs that complete installed file.
    try testing.expectEqualDeep(next, (try store.snapshot()).state);
}

test "replication state allocation failure cannot create a voter file" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    for (0..2) |fail_at| {
        var failing = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = fail_at });
        try testing.expectError(error.OutOfMemory, Store.create(
            failing.allocator(),
            fixture.io,
            fixture.path,
            test_identity,
        ));
        try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(
            fixture.io,
            fixture.path,
            .{},
        ));
    }
}

test "replication state generation exhaustion and zero or regressing commit terms are refused" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var store = try fixture.create();
    var state = test_vote;
    state.current_term = 4;
    state.committed = .{ .position = .{ .index = 10, .term = 2 }, .checksum = 123 };
    try store.save(state);
    var next = state;
    next.committed = .{ .position = .{ .index = 11, .term = 1 }, .checksum = 124 };
    try testing.expectError(error.CommitRegression, store.save(next));
    next = state;
    next.committed = .{ .position = .{}, .checksum = 1 };
    try testing.expectError(error.InvalidReplicationState, store.save(next));
    store.close();
    const bytes = encode(.{ .generation = std.math.maxInt(u64), .state = state }, test_identity);
    try fixture.write(&bytes);
    store = try fixture.open();
    defer store.close();
    next = state;
    next.current_term = 5;
    try testing.expectError(error.GenerationExhausted, store.save(next));
    try testing.expect(!store.poisoned);
    try testing.expectEqualDeep(state, (try store.snapshot()).state);
}

test "replication state matches an independent snapshot byte layout" {
    const value: Snapshot = .{ .generation = 9, .state = .{
        .current_term = 7,
        .voted_for = @splat(3),
        .committed = .{
            .position = .{ .index = 12, .term = 4 },
            .checksum = 0x0102030405060708,
        },
    } };
    const prefix = "MFSTATE1\x01\x00\x00\x00\x80\x00\x00\x00" ++
        @as([16]u8, @splat(1)) ++ @as([16]u8, @splat(2)) ++
        "\x09\x00\x00\x00\x00\x00\x00\x00\x07\x00\x00\x00\x00\x00\x00\x00" ++
        @as([16]u8, @splat(3)) ++
        "\x0c\x00\x00\x00\x00\x00\x00\x00\x04\x00\x00\x00\x00\x00\x00\x00" ++
        "\x08\x07\x06\x05\x04\x03\x02\x01" ++ @as([16]u8, @splat(0));
    var expected: [snapshot_len]u8 = undefined;
    @memcpy(expected[0..120], prefix);
    std.mem.writeInt(u64, expected[120..128], std.hash.XxHash3.hash(0, prefix), .little);
    const actual = encode(value, test_identity);
    try testing.expectEqualSlices(u8, &expected, &actual);
    try testing.expectEqualDeep(value, try decode(&expected, test_identity));
}
