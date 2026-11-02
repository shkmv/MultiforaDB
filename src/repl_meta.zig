//! A cluster member's identity on disk, and the shared key its peers prove.
//! See docs/P4_CLUSTER_DESIGN_REVIEW.md §1-§2. Single owner, one process.
const std = @import("std");
const materialization = @import("materialization.zig");
const assert = @import("assert.zig").assert;

pub const meta_name = "member.meta";
pub const meta_temporary = "member.meta.multifora-tmp";
pub const meta_len = 80;
pub const generation_meta_len = 96;
pub const storage_name_len = 34;
const magic = "MFMEMB01";
const version = 1;

pub const Phase = enum { file_synced, renamed, durable };
pub const Observer = struct {
    context: *anyopaque,
    observe: *const fn (*anyopaque, Phase) anyerror!void,
};

/// The member's cluster, its own identity and the Engine generation that is
/// the current materialization of the journal. A rollback installs a new
/// generation; nothing else changes this file.
pub const Meta = struct {
    cluster: [16]u8,
    member: [16]u8,
    generation: [16]u8,
    /// Null selects legacy root files. Independent of the Engine generation.
    storage: ?[16]u8 = null,

    pub fn engine_identity(self: *const Meta) materialization.Identity {
        return .{ .cluster = self.cluster, .member = self.member, .generation = self.generation };
    }

    pub fn validate(self: *const Meta) !void {
        try self.engine_identity().validate();
        if (self.storage) |value| {
            if (!materialization.uuid_valid(value)) return error.InvalidStorageGeneration;
        }
    }
};

pub fn encode(meta: Meta) [meta_len]u8 {
    assert(meta.storage == null);
    var bytes: [meta_len]u8 = @splat(0);
    @memcpy(bytes[0..8], magic);
    std.mem.writeInt(u32, bytes[8..12], version, .little);
    @memcpy(bytes[16..64], &meta.engine_identity().encode());
    std.mem.writeInt(u64, bytes[72..80], std.hash.XxHash3.hash(0, bytes[0..72]), .little);
    return bytes;
}

pub fn encode_generation(meta: *const Meta) [generation_meta_len]u8 {
    var bytes: [generation_meta_len]u8 = @splat(0);
    @memcpy(bytes[0..8], magic);
    std.mem.writeInt(u32, bytes[8..12], 2, .little);
    std.mem.writeInt(u32, bytes[12..16], generation_meta_len, .little);
    @memcpy(bytes[16..64], &meta.engine_identity().encode());
    @memcpy(bytes[64..80], &meta.storage.?);
    std.mem.writeInt(u64, bytes[88..96], std.hash.XxHash3.hash(0, bytes[0..88]), .little);
    return bytes;
}

pub fn decode_generation(bytes: *const [generation_meta_len]u8) !Meta {
    if (!std.mem.eql(u8, bytes[0..8], magic) or
        std.mem.readInt(u32, bytes[8..12], .little) != 2 or
        std.mem.readInt(u32, bytes[12..16], .little) != generation_meta_len or
        !std.mem.allEqual(u8, bytes[80..88], 0) or
        std.mem.readInt(u64, bytes[88..96], .little) != std.hash.XxHash3.hash(0, bytes[0..88]))
    {
        return error.CorruptMemberMeta;
    }
    const value: Meta = .{
        .cluster = bytes[16..32].*,
        .member = bytes[32..48].*,
        .generation = bytes[48..64].*,
        .storage = bytes[64..80].*,
    };
    value.validate() catch return error.CorruptMemberMeta;
    return value;
}

pub fn decode(bytes: *const [meta_len]u8) !Meta {
    if (!std.mem.eql(u8, bytes[0..8], magic) or
        std.mem.readInt(u64, bytes[72..80], .little) != std.hash.XxHash3.hash(0, bytes[0..72]) or
        !std.mem.allEqual(u8, bytes[12..16], 0) or !std.mem.allEqual(u8, bytes[64..72], 0))
    {
        return error.CorruptMemberMeta;
    }
    if (std.mem.readInt(u32, bytes[8..12], .little) != version) return error.UnsupportedMemberMeta;
    const meta: Meta = .{
        .cluster = bytes[16..32].*,
        .member = bytes[32..48].*,
        .generation = bytes[48..64].*,
    };
    meta.validate() catch return error.CorruptMemberMeta;
    return meta;
}

/// Null when the member has never been initialized: no file at all. A file
/// that exists and does not decode is an error, never a fresh member.
pub fn load(io: std.Io, dir: std.Io.Dir) !?Meta {
    const file = dir.openFile(io, meta_name, .{}) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer file.close(io);
    const size = (try file.stat(io)).size;
    if (size != meta_len and size != generation_meta_len) return error.CorruptMemberMeta;
    var bytes: [generation_meta_len]u8 = undefined;
    if (try file.readPositionalAll(io, bytes[0..@intCast(size)], 0) != size) {
        return error.CorruptMemberMeta;
    }
    const value = if (size == meta_len)
        try decode(bytes[0..meta_len])
    else
        try decode_generation(&bytes);
    // Adopt a previously uncertain rename before this pointer can authorize
    // serving or retirement of any unselected storage generation.
    try file.sync(io);
    try sync_dir(io, dir);
    return value;
}

/// Temporary file, fsync, rename, directory fsync: a crash leaves the old
/// identity or the new one, never neither.
pub fn install(io: std.Io, dir: std.Io.Dir, meta: Meta) !void {
    return install_observed(io, dir, &meta, null);
}

pub fn install_observed(
    io: std.Io,
    dir: std.Io.Dir,
    meta: *const Meta,
    observer: ?Observer,
) !void {
    try meta.validate();
    var bytes: [generation_meta_len]u8 = undefined;
    const len: usize = if (meta.storage != null) generation_meta_len else meta_len;
    if (meta.storage != null) {
        bytes = encode_generation(meta);
    } else @memcpy(bytes[0..meta_len], &encode(meta.*));
    {
        const file = try dir.createFile(io, meta_temporary, .{ .read = true });
        defer file.close(io);
        try file.writePositionalAll(io, bytes[0..len], 0);
        try file.sync(io);
    }
    if (observer) |value| try value.observe(value.context, .file_synced);
    try dir.rename(meta_temporary, dir, meta_name, io);
    if (observer) |value| try value.observe(value.context, .renamed);
    try sync_dir(io, dir);
    if (observer) |value| try value.observe(value.context, .durable);
}

pub fn storage_name(buffer: *[storage_name_len]u8, uuid: [16]u8) ![]const u8 {
    if (!materialization.uuid_valid(uuid)) return error.InvalidStorageGeneration;
    @memcpy(buffer[0..2], "g-");
    @memcpy(buffer[2..], &std.fmt.bytesToHex(uuid, .lower));
    return buffer;
}

/// Owned path. UUID encoding cannot introduce separators or traversal.
pub fn storage_path(
    gpa: std.mem.Allocator,
    root: []const u8,
    storage: ?[16]u8,
) ![]u8 {
    const uuid = storage orelse return gpa.dupe(u8, root);
    var buffer: [storage_name_len]u8 = undefined;
    return std.fmt.allocPrint(gpa, "{s}/{s}", .{ root, try storage_name(&buffer, uuid) });
}

pub fn sync_dir(io: std.Io, dir: std.Io.Dir) !void {
    const file: std.Io.File = .{ .handle = dir.handle, .flags = .{ .nonblocking = false } };
    try file.sync(io);
}

pub fn random_uuid(io: std.Io) [16]u8 {
    var uuid: [16]u8 = undefined;
    while (true) {
        io.random(&uuid);
        // RFC 4122 version 4, so a driver printing one shows a UUID.
        uuid[6] = (uuid[6] & 0x0f) | 0x40;
        uuid[8] = (uuid[8] & 0x3f) | 0x80;
        if (materialization.uuid_valid(uuid)) return uuid;
    }
}

// ---------------------------------------------------------------------------
// The key file
// ---------------------------------------------------------------------------

pub const Key = [32]u8;
const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;

/// mongod's key file rules: base64 characters, whitespace ignored, 6 to 1024
/// of them. The key is the SHA-256 of what remains, so its length never leaks
/// into a proof.
pub fn load_key(io: std.Io, path: []const u8) !Key {
    // The key is every member's credential: readable by another local account,
    // it lets that account authenticate as a peer and append to the journal.
    // mongod refuses the same file for the same reason.
    if (std.posix.mode_t != u0) {
        const stat = std.Io.Dir.cwd().statFile(io, path, .{}) catch |err| switch (err) {
            error.FileNotFound => return error.KeyFileMissing,
            else => return err,
        };
        if (stat.permissions.toMode() & 0o077 != 0) return error.KeyFilePermissionsTooOpen;
    }
    var buf: [2048]u8 = undefined;
    const text = std.Io.Dir.cwd().readFile(io, path, &buf) catch |err| switch (err) {
        error.FileNotFound => return error.KeyFileMissing,
        else => return err,
    };
    var kept: [1024]u8 = undefined;
    var n: usize = 0;
    for (text) |c| {
        if (std.ascii.isWhitespace(c)) continue;
        const allowed = std.ascii.isAlphanumeric(c) or c == '+' or c == '/' or c == '=';
        if (!allowed) return error.KeyFileInvalid;
        if (n == kept.len) return error.KeyFileInvalid;
        kept[n] = c;
        n += 1;
    }
    if (n < 6) return error.KeyFileInvalid;
    var key: Key = undefined;
    std.crypto.hash.sha2.Sha256.hash(kept[0..n], &key, .{});
    return key;
}

pub const nonce_len = 24;

/// One side's proof: it holds the key, bound to both nonces, the set name and
/// which side is speaking, so a proof cannot be reflected back or replayed.
pub fn proof(
    key: *const Key,
    role: enum { client, server },
    set_name: []const u8,
    client_nonce: *const [nonce_len]u8,
    server_nonce: *const [nonce_len]u8,
) [Hmac.mac_length]u8 {
    var mac: [Hmac.mac_length]u8 = undefined;
    var h = Hmac.init(key);
    h.update(if (role == .client) "multifora-peer-client" else "multifora-peer-server");
    h.update(set_name);
    h.update(client_nonce);
    h.update(server_nonce);
    h.final(&mac);
    return mac;
}

pub fn proof_matches(expected: []const u8, actual: []const u8) bool {
    if (expected.len != actual.len) return false;
    var diff: u8 = 0;
    for (expected, actual) |a, b| diff |= a ^ b;
    return diff == 0;
}

const testing = std.testing;

test "member meta round-trips and refuses damage" {
    const meta: Meta = .{ .cluster = @splat(1), .member = @splat(2), .generation = @splat(3) };
    var bytes = encode(meta);
    try testing.expectEqual(meta, try decode(&bytes));
    bytes[20] ^= 1;
    try testing.expectError(error.CorruptMemberMeta, decode(&bytes));
}

test "member generation metadata preserves the independent pointer and checks every byte" {
    const value: Meta = .{
        .cluster = @splat(1),
        .member = @splat(2),
        .generation = @splat(3),
        .storage = @splat(4),
    };
    const bytes = encode_generation(&value);
    try testing.expectEqualDeep(value, try decode_generation(&bytes));
    for (0..bytes.len) |index| {
        var damaged = bytes;
        damaged[index] ^= 1;
        try testing.expectError(error.CorruptMemberMeta, decode_generation(&damaged));
    }
    var invalid = bytes;
    @memset(invalid[64..80], 0);
    std.mem.writeInt(u64, invalid[88..96], std.hash.XxHash3.hash(0, invalid[0..88]), .little);
    try testing.expectError(error.CorruptMemberMeta, decode_generation(&invalid));
    var name: [storage_name_len]u8 = undefined;
    try testing.expectEqualStrings("g-04040404040404040404040404040404", try storage_name(
        &name,
        value.storage.?,
    ));
}

test "member metadata loads both formats and refuses every generation-file cut" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    var value: Meta = .{ .cluster = @splat(1), .member = @splat(2), .generation = @splat(3) };
    try install(io, tmp.dir, value);
    try testing.expectEqualDeep(value, (try load(io, tmp.dir)).?);
    value.storage = @splat(4);
    try install(io, tmp.dir, value);
    try testing.expectEqualDeep(value, (try load(io, tmp.dir)).?);
    value.generation = @splat(5);
    try install(io, tmp.dir, value);
    try testing.expectEqualDeep(value, (try load(io, tmp.dir)).?);
    const bytes = encode_generation(&value);
    for (0..bytes.len) |len| {
        const file = try tmp.dir.createFile(io, meta_name, .{});
        try file.writePositionalAll(io, bytes[0..len], 0);
        file.close(io);
        try testing.expectError(error.CorruptMemberMeta, load(io, tmp.dir));
    }
}

test "peer proofs bind role, set and both nonces" {
    const key: Key = @splat(7);
    const a: [nonce_len]u8 = @splat(1);
    const b: [nonce_len]u8 = @splat(2);
    const c = proof(&key, .client, "rs", &a, &b);
    try testing.expect(!proof_matches(&c, &proof(&key, .server, "rs", &a, &b)));
    try testing.expect(!proof_matches(&c, &proof(&key, .client, "rt", &a, &b)));
    try testing.expect(!proof_matches(&c, &proof(&key, .client, "rs", &b, &a)));
    try testing.expect(proof_matches(&c, &proof(&key, .client, "rs", &a, &b)));
    const other: Key = @splat(8);
    try testing.expect(!proof_matches(&c, &proof(&other, .client, "rs", &a, &b)));
    assert(c.len == 32);
}

test "a key file another account can read is refused" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "key", .data = "abcdefghijkl\n" });
    const path = try std.fmt.allocPrint(
        testing.allocator,
        ".zig-cache/tmp/{s}/key",
        .{tmp.sub_path},
    );
    defer testing.allocator.free(path);
    var file = try tmp.dir.openFile(io, "key", .{ .mode = .read_write });
    defer file.close(io);
    try file.setPermissions(io, .fromMode(0o644));
    try testing.expectError(error.KeyFilePermissionsTooOpen, load_key(io, path));
    try file.setPermissions(io, .fromMode(0o600));
    _ = try load_key(io, path);
}
