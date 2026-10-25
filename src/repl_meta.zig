//! A cluster member's identity on disk, and the shared key its peers prove.
//! See docs/P4_CLUSTER_DESIGN_REVIEW.md §1-§2. Single owner, one process.
const std = @import("std");
const materialization = @import("materialization.zig");
const assert = @import("assert.zig").assert;

pub const meta_name = "member.meta";
const meta_temporary = "member.meta.multifora-tmp";
pub const meta_len = 80;
const magic = "MFMEMB01";
const version = 1;

/// The member's cluster, its own identity and the Engine generation that is
/// the current materialization of the journal. A rollback installs a new
/// generation; nothing else changes this file.
pub const Meta = materialization.Identity;

pub fn encode(meta: Meta) [meta_len]u8 {
    var bytes: [meta_len]u8 = @splat(0);
    @memcpy(bytes[0..8], magic);
    std.mem.writeInt(u32, bytes[8..12], version, .little);
    @memcpy(bytes[16..64], &meta.encode());
    std.mem.writeInt(u64, bytes[72..80], std.hash.XxHash3.hash(0, bytes[0..72]), .little);
    return bytes;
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
    var bytes: [meta_len]u8 = undefined;
    if ((try file.stat(io)).size != meta_len) return error.CorruptMemberMeta;
    if (try file.readPositionalAll(io, &bytes, 0) != meta_len) return error.CorruptMemberMeta;
    return try decode(&bytes);
}

/// Temporary file, fsync, rename, directory fsync: a crash leaves the old
/// identity or the new one, never neither.
pub fn install(io: std.Io, dir: std.Io.Dir, meta: Meta) !void {
    try meta.validate();
    const bytes = encode(meta);
    {
        const file = try dir.createFile(io, meta_temporary, .{ .read = true });
        defer file.close(io);
        try file.writePositionalAll(io, &bytes, 0);
        try file.sync(io);
    }
    try dir.rename(meta_temporary, dir, meta_name, io);
    try sync_dir(io, dir);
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
