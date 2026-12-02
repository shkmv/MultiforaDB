//! Immutable, bounded-memory replication snapshot archive. Publication and
//! Engine restoration are separate: a complete archive is not an active base.
//! The archive belongs to a cluster and snapshot UUID, not a mutable member.
const std = @import("std");
const journal = @import("repl_journal.zig");
const materialization = @import("materialization.zig");
const assert = @import("assert.zig").assert;
const Hash = std.hash.XxHash3;

pub const header_len = 128;
pub const frame_header_len = 16;
const magic = "MFSNAP01";

pub const Kind = enum(u32) { config = 1, outcome = 2, session = 3, database = 4, index = 5 };

pub const Identity = struct {
    cluster: [16]u8,
    snapshot: [16]u8,
};

pub const Descriptor = struct {
    identity: Identity,
    base: journal.Anchor,
    engine_seq: u64,
    cluster_time: u64,
    /// Distinct from a clock advanced by gossip. Null only in legacy images;
    /// a running member may publish a base only with a known applied time.
    applied_time: ?u64 = null,
    body_bytes: u64 = 0,
    frames: u64 = 0,
    body_checksum: u64 = 0,

    /// The one rule for an image a member may use as its base: it names the
    /// anchor expected of it (`null` when none is expected yet) and carries an
    /// applied time. Five readers used to check this by hand, so a later change
    /// (migrating version-1 images, for example) had five places to update.
    pub fn require_base(self: *const Descriptor, base: ?journal.Anchor) !void {
        if (base) |expected| {
            if (!std.meta.eql(self.base, expected)) return error.SnapshotAnchorMismatch;
        }
        if (self.applied_time == null) return error.SnapshotAppliedTimeMissing;
    }
};

pub const Frame = struct { kind: Kind, payload: []const u8 };

/// An image is written in one stream of gigabytes. Synced in steps this size,
/// it never leaves enough dirty data behind for a journal fsync on the same
/// file system to wait on (measured: 15 s stalls at 2 GiB without it).
pub const sync_pace_bytes = 32 * 1024 * 1024;

pub const Writer = struct {
    io: std.Io,
    file: std.Io.File,
    descriptor: Descriptor,
    bytes_max: u64,
    synced_bytes: u64 = 0,
    hash: Hash = Hash.init(0),
    poisoned: bool = false,
    finished: bool = false,

    /// Creates only a new staging file. Parent creation and durable directory
    /// publication belong to the generation installer, not this codec.
    pub fn create(
        io: std.Io,
        path: []const u8,
        descriptor: Descriptor,
        bytes_max: u64,
    ) !Writer {
        try validate_descriptor(descriptor);
        if (descriptor.frames != 0 or descriptor.body_bytes != 0 or
            descriptor.body_checksum != 0 or bytes_max < header_len + frame_header_len + 1)
        {
            return error.InvalidSnapshot;
        }
        const file = try std.Io.Dir.cwd().createFile(
            io,
            path,
            .{ .read = true, .exclusive = true },
        );
        errdefer file.close(io);
        // An incomplete staging file has no valid header, including when empty.
        const pending: [header_len]u8 = @splat(0);
        try file.writePositionalAll(io, &pending, 0);
        return .{ .io = io, .file = file, .descriptor = descriptor, .bytes_max = bytes_max };
    }

    pub fn close(self: *Writer) void {
        self.file.close(self.io);
        self.* = undefined;
    }

    pub fn append(self: *Writer, kind: Kind, payload: []const u8) !void {
        try self.writable();
        if ((self.descriptor.frames == 0) != (kind == .config)) return error.InvalidSnapshot;
        if (payload.len == 0 or payload.len > journal.payload_bytes_limit) {
            return error.InvalidPayloadSize;
        }
        const offset = header_len + self.descriptor.body_bytes;
        const bytes: u64 = frame_header_len + payload.len;
        if (bytes > self.bytes_max - offset) return error.SnapshotFull;
        const header = frame_header(kind, payload);
        errdefer self.poisoned = true;
        try self.file.writePositionalAll(self.io, &header, offset);
        try self.file.writePositionalAll(self.io, payload, offset + frame_header_len);
        self.hash.update(&header);
        self.hash.update(payload);
        self.descriptor.body_bytes += bytes;
        self.descriptor.frames += 1;
        if (self.descriptor.body_bytes - self.synced_bytes >= sync_pace_bytes) {
            try self.file.sync(self.io);
            self.synced_bytes = self.descriptor.body_bytes;
        }
    }

    pub fn finish(self: *Writer) !Descriptor {
        try self.writable();
        if (self.descriptor.frames == 0) return error.InvalidSnapshot;
        self.descriptor.body_checksum = self.hash.final();
        const header = encode_header(self.descriptor);
        errdefer self.poisoned = true;
        try self.file.writePositionalAll(self.io, &header, 0);
        try self.file.sync(self.io);
        self.finished = true;
        return self.descriptor;
    }

    fn writable(self: *const Writer) !void {
        if (self.poisoned) return error.SnapshotPoisoned;
        if (self.finished) return error.SnapshotFinished;
    }
};

pub const Reader = struct {
    io: std.Io,
    file: std.Io.File,
    descriptor: Descriptor,
    buffer: []u8,
    offset: u64 = header_len,
    frames: u64 = 0,

    /// Validates the whole immutable archive before returning any frame. The
    /// caller provides one reusable frame buffer, independent of archive size.
    pub fn open(
        io: std.Io,
        path: []const u8,
        cluster: [16]u8,
        buffer: []u8,
        bytes_max: u64,
    ) !Reader {
        const file = try std.Io.Dir.cwd().openFile(io, path, .{});
        return open_file(io, file, cluster, buffer, bytes_max);
    }

    /// Consumes the owned immutable file handle, including on failure. A
    /// background builder can pin it under the ledger lock and validate the
    /// complete image after releasing that lock, even if its name is retired.
    pub fn open_file(
        io: std.Io,
        file: std.Io.File,
        cluster: [16]u8,
        buffer: []u8,
        bytes_max: u64,
    ) !Reader {
        errdefer file.close(io);
        if (buffer.len == 0) return error.InvalidPayloadSize;
        const descriptor = try inspect_file(io, file, cluster, bytes_max);
        var self: Reader = .{ .io = io, .file = file, .descriptor = descriptor, .buffer = buffer };
        try self.validate_body();
        self.offset = header_len;
        self.frames = 0;
        return self;
    }

    pub fn close(self: *Reader) void {
        self.file.close(self.io);
        self.* = undefined;
    }

    /// The validated file is immutable, so a second pass needs no new handle.
    pub fn rewind(self: *Reader) void {
        self.offset = header_len;
        self.frames = 0;
    }

    /// Borrowed until next() or close(). Files must remain immutable while open.
    pub fn next(self: *Reader) !?Frame {
        if (self.frames == self.descriptor.frames) {
            if (self.offset != header_len + self.descriptor.body_bytes) {
                return error.InvalidSnapshot;
            }
            return null;
        }
        var header: [frame_header_len]u8 = undefined;
        if (try self.file.readPositionalAll(self.io, &header, self.offset) != header.len) {
            return error.InvalidSnapshot;
        }
        const kind = std.enums.fromInt(Kind, get(u32, &header, 0)) orelse
            return error.InvalidSnapshot;
        if ((self.frames == 0) != (kind == .config)) return error.InvalidSnapshot;
        const len = get(u32, &header, 4);
        if (len == 0 or len > journal.payload_bytes_limit) return error.InvalidPayloadSize;
        if (len > self.buffer.len) return error.SnapshotBufferTooSmall;
        const remaining = header_len + self.descriptor.body_bytes - self.offset;
        if (remaining < frame_header_len or len > remaining - frame_header_len) {
            return error.InvalidSnapshot;
        }
        const payload = self.buffer[0..len];
        if (try self.file.readPositionalAll(self.io, payload, self.offset + header.len) != len) {
            return error.InvalidSnapshot;
        }
        if (get(u64, &header, 8) != Hash.hash(0, payload)) return error.InvalidSnapshot;
        self.offset += frame_header_len + len;
        self.frames += 1;
        return .{ .kind = kind, .payload = payload };
    }

    fn validate_body(self: *Reader) !void {
        var hash = Hash.init(0);
        while (try self.next()) |frame| {
            const header = frame_header(frame.kind, frame.payload);
            hash.update(&header);
            hash.update(frame.payload);
        }
        if (hash.final() != self.descriptor.body_checksum) return error.InvalidSnapshot;
        assert(self.frames == self.descriptor.frames);
    }
};

/// Transport metadata only: validates header, identity and exact file length.
/// This does not validate body frames and cannot authorize Engine restoration.
/// A receiver still opens a full Reader and privately restores before adoption.
pub fn inspect_file(
    io: std.Io,
    file: std.Io.File,
    cluster: [16]u8,
    bytes_max: u64,
) !Descriptor {
    const size = (try file.stat(io)).size;
    if (size > bytes_max) return error.SnapshotFull;
    var header: [header_len]u8 = undefined;
    if (try file.readPositionalAll(io, &header, 0) != header_len) return error.InvalidSnapshot;
    const descriptor = try decode_header(&header);
    if (!std.mem.eql(u8, &descriptor.identity.cluster, &cluster)) {
        return error.SnapshotIdentityMismatch;
    }
    if (size < header_len or descriptor.body_bytes != size - header_len) {
        return error.InvalidSnapshot;
    }
    return descriptor;
}

fn validate_descriptor(descriptor: Descriptor) !void {
    if (!materialization.uuid_valid(descriptor.identity.cluster) or
        !materialization.uuid_valid(descriptor.identity.snapshot) or
        descriptor.base.position.index == 0 or descriptor.base.position.term == 0)
    {
        return error.InvalidSnapshot;
    }
    if (descriptor.applied_time) |applied_time| {
        if (applied_time > descriptor.cluster_time) return error.InvalidSnapshot;
    }
}

fn encode_header(descriptor: Descriptor) [header_len]u8 {
    var bytes: [header_len]u8 = @splat(0);
    @memcpy(bytes[0..8], magic);
    put(u32, &bytes, 8, if (descriptor.applied_time != null) 2 else 1);
    put(u32, &bytes, 12, header_len);
    @memcpy(bytes[16..32], &descriptor.identity.cluster);
    @memcpy(bytes[32..48], &descriptor.identity.snapshot);
    put(u64, &bytes, 48, descriptor.base.position.index);
    put(u64, &bytes, 56, descriptor.base.position.term);
    put(u64, &bytes, 64, descriptor.base.checksum);
    put(u64, &bytes, 72, descriptor.engine_seq);
    put(u64, &bytes, 80, descriptor.cluster_time);
    put(u64, &bytes, 88, descriptor.body_bytes);
    put(u64, &bytes, 96, descriptor.frames);
    put(u64, &bytes, 104, descriptor.body_checksum);
    if (descriptor.applied_time) |applied_time| put(u64, &bytes, 112, applied_time);
    put(u64, &bytes, 120, Hash.hash(0, bytes[0..120]));
    return bytes;
}

fn decode_header(bytes: *const [header_len]u8) !Descriptor {
    if (!std.mem.eql(u8, bytes[0..8], magic) or get(u32, bytes, 12) != header_len or
        get(u64, bytes, 120) != Hash.hash(0, bytes[0..120]))
    {
        return error.InvalidSnapshot;
    }
    const version = get(u32, bytes, 8);
    if (version != 1 and version != 2) return error.UnsupportedSnapshotVersion;
    if (version == 1 and get(u64, bytes, 112) != 0) return error.InvalidSnapshot;
    const descriptor: Descriptor = .{
        .identity = .{ .cluster = bytes[16..32].*, .snapshot = bytes[32..48].* },
        .base = .{
            .position = .{ .index = get(u64, bytes, 48), .term = get(u64, bytes, 56) },
            .checksum = get(u64, bytes, 64),
        },
        .engine_seq = get(u64, bytes, 72),
        .cluster_time = get(u64, bytes, 80),
        .applied_time = if (version == 2) get(u64, bytes, 112) else null,
        .body_bytes = get(u64, bytes, 88),
        .frames = get(u64, bytes, 96),
        .body_checksum = get(u64, bytes, 104),
    };
    try validate_descriptor(descriptor);
    if (descriptor.frames == 0 or
        descriptor.frames > descriptor.body_bytes / (frame_header_len + 1))
    {
        return error.InvalidSnapshot;
    }
    return descriptor;
}

fn frame_header(kind: Kind, payload: []const u8) [frame_header_len]u8 {
    var bytes: [frame_header_len]u8 = undefined;
    put(u32, &bytes, 0, @backingInt(kind));
    put(u32, &bytes, 4, @intCast(payload.len));
    put(u64, &bytes, 8, Hash.hash(0, payload));
    return bytes;
}

fn put(comptime T: type, bytes: []u8, offset: usize, value: T) void {
    std.mem.writeInt(T, bytes[offset..][0..@sizeOf(T)], value, .little);
}

fn get(comptime T: type, bytes: []const u8, offset: usize) T {
    return std.mem.readInt(T, bytes[offset..][0..@sizeOf(T)], .little);
}

const testing = std.testing;
const test_descriptor: Descriptor = .{
    .identity = .{ .cluster = @splat(1), .snapshot = @splat(2) },
    .base = .{ .position = .{ .index = 91, .term = 3 }, .checksum = 1789 },
    .engine_seq = 102,
    .cluster_time = 12345,
};

const Fixture = struct {
    tmp: testing.TmpDir,
    path: []u8,
    io: std.Io,
    buffer: [128]u8 = undefined,

    fn init(io: std.Io) !Fixture {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/snapshot", .{
            tmp.sub_path,
        });
        return .{ .tmp = tmp, .path = path, .io = io };
    }

    fn deinit(self: *Fixture) void {
        self.tmp.cleanup();
        testing.allocator.free(self.path);
    }

    fn writer(self: *Fixture) !Writer {
        return Writer.create(self.io, self.path, test_descriptor, 4096);
    }

    fn reader(self: *Fixture) !Reader {
        return Reader.open(
            self.io,
            self.path,
            test_descriptor.identity.cluster,
            &self.buffer,
            4096,
        );
    }

    fn seed(self: *Fixture) !Descriptor {
        var writer_value = try self.writer();
        defer writer_value.close();
        try writer_value.append(.config, "configuration");
        try writer_value.append(.outcome, "one live document");
        try writer_value.append(.session, "retry result");
        return writer_value.finish();
    }

    fn image(self: *Fixture) ![]u8 {
        const file = try std.Io.Dir.cwd().openFile(self.io, self.path, .{});
        defer file.close(self.io);
        const bytes = try testing.allocator.alloc(u8, @intCast((try file.stat(self.io)).size));
        errdefer testing.allocator.free(bytes);
        try testing.expectEqual(bytes.len, try file.readPositionalAll(self.io, bytes, 0));
        return bytes;
    }

    fn write(self: *Fixture, bytes: []const u8) !void {
        const file = try std.Io.Dir.cwd().createFile(self.io, self.path, .{});
        defer file.close(self.io);
        try file.writePositionalAll(self.io, bytes, 0);
    }
};

test "snapshot archive round-trips exact identity coordinates and bounded borrowed frames" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const descriptor = try fixture.seed();
    var reader = try fixture.reader();
    defer reader.close();
    try testing.expectEqualDeep(descriptor, reader.descriptor);
    try testing.expectEqualDeep(test_descriptor.base, reader.descriptor.base);
    try testing.expectEqual(@as(u64, 3), descriptor.frames);
    const config = (try reader.next()).?;
    try testing.expectEqual(Kind.config, config.kind);
    try testing.expectEqualStrings("configuration", config.payload);
    const outcome_frame = (try reader.next()).?;
    try testing.expectEqual(Kind.outcome, outcome_frame.kind);
    try testing.expectEqualStrings("one live document", outcome_frame.payload);
    const history = (try reader.next()).?;
    try testing.expectEqual(Kind.session, history.kind);
    try testing.expectEqualStrings("retry result", history.payload);
    try testing.expectEqual(@as(?Frame, null), try reader.next());
}

test "snapshot unfinished staging files are refused and a finished writer cannot append" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var writer = try fixture.writer();
    defer writer.close();
    try testing.expectError(error.InvalidSnapshot, fixture.reader());
    try testing.expectError(error.InvalidSnapshot, writer.finish());
    try testing.expectError(error.InvalidSnapshot, writer.append(.outcome, "not config"));
    try writer.append(.config, "config");
    try testing.expectError(error.InvalidSnapshot, fixture.reader());
    try testing.expectError(error.InvalidSnapshot, writer.append(.config, "second config"));
    _ = try writer.finish();
    try testing.expectError(error.SnapshotFinished, writer.append(.outcome, "too late"));
    try testing.expectError(error.SnapshotFinished, writer.finish());
}

fn expect_bad_image(fixture: *Fixture, bytes: []const u8) !void {
    try fixture.write(bytes);
    if (fixture.reader()) |value| {
        var reader = value;
        reader.close();
        return error.TestExpectedError;
    } else |_| {}
    const unchanged = try fixture.image();
    defer testing.allocator.free(unchanged);
    try testing.expectEqualSlices(u8, bytes, unchanged);
}

test "snapshot validates every byte cut and corruption before exposing a frame" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    _ = try fixture.seed();
    const original = try fixture.image();
    defer testing.allocator.free(original);
    for (0..original.len) |cut| try expect_bad_image(&fixture, original[0..cut]);
    for (0..original.len) |offset| {
        original[offset] ^= 1;
        try expect_bad_image(&fixture, original);
        original[offset] ^= 1;
    }
    const extra = try testing.allocator.alloc(u8, original.len + 1);
    defer testing.allocator.free(extra);
    @memcpy(extra[0..original.len], original);
    extra[original.len] = 0;
    try expect_bad_image(&fixture, extra);
}

test "snapshot bounded buffers file limits and foreign identities are refused" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var writer = try Writer.create(fixture.io, fixture.path, test_descriptor, 256);
    try testing.expectError(error.SnapshotFull, writer.append(.config, &(@as([128]u8, @splat(1)))));
    try testing.expect(!writer.poisoned);
    try writer.append(.config, "config");
    _ = try writer.finish();
    writer.close();
    try testing.expectError(error.SnapshotIdentityMismatch, Reader.open(
        fixture.io,
        fixture.path,
        @splat(3),
        &fixture.buffer,
        4096,
    ));
    try testing.expectError(error.SnapshotFull, Reader.open(
        fixture.io,
        fixture.path,
        test_descriptor.identity.cluster,
        &fixture.buffer,
        header_len,
    ));
    var small: [1]u8 = undefined;
    try testing.expectError(error.SnapshotBufferTooSmall, Reader.open(
        fixture.io,
        fixture.path,
        test_descriptor.identity.cluster,
        &small,
        4096,
    ));
}

fn fail_snapshot_sync(_: ?*anyopaque, _: std.Io.File) std.Io.File.SyncError!void {
    return error.InputOutput;
}

test "snapshot failed final sync fences the writer instead of reporting a durable image" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var writer = try fixture.writer();
    defer writer.close();
    try writer.append(.config, "config");
    var vtable = fixture.io.vtable.*;
    vtable.fileSync = fail_snapshot_sync;
    writer.io = .{ .userdata = fixture.io.userdata, .vtable = &vtable };
    try testing.expectError(error.InputOutput, writer.finish());
    try testing.expect(writer.poisoned);
    try testing.expect(!writer.finished);
    try testing.expectError(error.SnapshotPoisoned, writer.finish());
    try testing.expectError(error.SnapshotPoisoned, writer.append(.outcome, "forbidden"));
}

test "snapshot archive applied time stays distinct from a gossiped clock including zero" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    for ([_]u64{ 0, 100 }) |applied_time| {
        var fixture = try Fixture.init(threaded.io());
        defer fixture.deinit();
        var descriptor = test_descriptor;
        descriptor.applied_time = applied_time;
        var writer = try Writer.create(fixture.io, fixture.path, descriptor, 4096);
        try writer.append(.config, "configuration");
        _ = try writer.finish();
        writer.close();
        var reader = try fixture.reader();
        defer reader.close();
        try testing.expectEqual(@as(?u64, applied_time), reader.descriptor.applied_time);
        try testing.expectEqual(descriptor.cluster_time, reader.descriptor.cluster_time);
    }
}

test "snapshot archive refuses an applied time ahead of its cluster clock" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var descriptor = test_descriptor;
    descriptor.applied_time = descriptor.cluster_time + 1;
    try testing.expectError(error.InvalidSnapshot, Writer.create(
        fixture.io,
        fixture.path,
        descriptor,
        4096,
    ));
    try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(
        fixture.io,
        fixture.path,
        .{},
    ));
}
