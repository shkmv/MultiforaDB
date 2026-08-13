//! SCRAM credentials: what is stored for a user, and how it is derived.
//!
//! Nothing here is hand-rolled cryptography -- PBKDF2, HMAC and the hashes all
//! come from `std.crypto`. What this file owns is the *shape* MongoDB puts around
//! them, and that shape has one surprise per mechanism
//! (`docs/M7_AUTH_DESIGN_REVIEW.md` §2).
//!
//! The password itself is never stored, and neither is anything that verifies it
//! directly: `storedKey` is a hash of the client key and `serverKey` is derived
//! separately, so a stolen database yields neither the password nor a proof that
//! replays under a different nonce. That is the whole reason to implement SCRAM
//! rather than compare a hash.
const std = @import("std");
const assert_mod = @import("assert.zig");
const assert_msg = assert_mod.assert_msg;

pub const Mechanism = enum {
    sha1,
    sha256,

    pub fn name(self: Mechanism) []const u8 {
        return switch (self) {
            .sha1 => "SCRAM-SHA-1",
            .sha256 => "SCRAM-SHA-256",
        };
    }

    /// mongod's defaults, and they differ per mechanism. Stored per credential
    /// rather than assumed, because one made by an older server carries its own.
    pub fn default_iterations(self: Mechanism) u32 {
        return switch (self) {
            .sha1 => 10_000,
            .sha256 => 15_000,
        };
    }

    pub fn key_len(self: Mechanism) usize {
        return switch (self) {
            .sha1 => 20,
            .sha256 => 32,
        };
    }

    /// mongod's salt lengths: 16 bytes for SHA-1 and 28 for SHA-256. Measured
    /// from a credential it made, and they are not the hash lengths.
    pub fn salt_len(self: Mechanism) usize {
        return switch (self) {
            .sha1 => 16,
            .sha256 => 28,
        };
    }
};

/// The longest key either mechanism produces, so a credential is a fixed struct
/// rather than an allocation.
pub const max_key = 32;
pub const max_salt = 28;

pub const Credential = struct {
    mechanism: Mechanism,
    iterations: u32,
    salt: [max_salt]u8 = undefined,
    salt_len: u8 = 0,
    stored_key: [max_key]u8 = undefined,
    server_key: [max_key]u8 = undefined,
    key_len: u8 = 0,

    pub fn salt_bytes(self: *const Credential) []const u8 {
        return self.salt[0..self.salt_len];
    }
    pub fn stored(self: *const Credential) []const u8 {
        return self.stored_key[0..self.key_len];
    }
    pub fn server(self: *const Credential) []const u8 {
        return self.server_key[0..self.key_len];
    }
};

/// **The per-mechanism surprise.** SCRAM-SHA-256 salts the password as given;
/// SCRAM-SHA-1 salts `hex(MD5("<user>:mongo:<password>"))` instead, which is
/// MongoDB's pre-SCRAM password hash carried forward so that upgrading a
/// deployment did not require every password again. Deriving SHA-1 from the raw
/// password produces keys that are perfectly self-consistent and that no mongod
/// will ever accept -- which is why the test below checks against a credential a
/// real mongod wrote rather than against this code's own output.
fn secret(
    mechanism: Mechanism,
    user: []const u8,
    password: []const u8,
    out: *[32]u8,
) []const u8 {
    switch (mechanism) {
        .sha256 => return password,
        .sha1 => {
            var md5 = std.crypto.hash.Md5.init(.{});
            md5.update(user);
            md5.update(":mongo:");
            md5.update(password);
            var digest: [16]u8 = undefined;
            md5.final(&digest);
            const hex = std.fmt.bytesToHex(digest, .lower);
            @memcpy(out[0..hex.len], &hex);
            return out[0..hex.len];
        },
    }
}

pub const DeriveError = error{ WeakParameters, OutputTooLong };

/// Derive what is stored for `user` with `password`, given a salt and an
/// iteration count. Salt and iterations are parameters rather than generated
/// here so that verifying an existing credential and creating a new one go
/// through one function -- two derivations would be two chances to disagree.
pub fn derive(
    mechanism: Mechanism,
    user: []const u8,
    password: []const u8,
    salt: []const u8,
    iterations: u32,
) DeriveError!Credential {
    assert_msg(salt.len <= max_salt, "a SCRAM salt longer than any mechanism uses");
    var secret_buf: [32]u8 = undefined;
    const pass = secret(mechanism, user, password, &secret_buf);

    var cred: Credential = .{
        .mechanism = mechanism,
        .iterations = iterations,
        .salt_len = @intCast(salt.len),
        .key_len = @intCast(mechanism.key_len()),
    };
    @memcpy(cred.salt[0..salt.len], salt);

    switch (mechanism) {
        .sha1 => {
            const H = std.crypto.hash.Sha1;
            const Hmac = std.crypto.auth.hmac.HmacSha1;
            var salted: [20]u8 = undefined;
            std.crypto.pwhash.pbkdf2(&salted, pass, salt, iterations, Hmac) catch |err| switch (err) {
                error.WeakParameters => return error.WeakParameters,
                error.OutputTooLong => return error.OutputTooLong,
            };
            var client_key: [20]u8 = undefined;
            Hmac.create(&client_key, "Client Key", &salted);
            var stored: [20]u8 = undefined;
            H.hash(&client_key, &stored, .{});
            @memcpy(cred.stored_key[0..20], &stored);
            var server_key: [20]u8 = undefined;
            Hmac.create(&server_key, "Server Key", &salted);
            @memcpy(cred.server_key[0..20], &server_key);
        },
        .sha256 => {
            const H = std.crypto.hash.sha2.Sha256;
            const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
            var salted: [32]u8 = undefined;
            std.crypto.pwhash.pbkdf2(&salted, pass, salt, iterations, Hmac) catch |err| switch (err) {
                error.WeakParameters => return error.WeakParameters,
                error.OutputTooLong => return error.OutputTooLong,
            };
            var client_key: [32]u8 = undefined;
            Hmac.create(&client_key, "Client Key", &salted);
            var stored: [32]u8 = undefined;
            H.hash(&client_key, &stored, .{});
            @memcpy(cred.stored_key[0..32], &stored);
            var server_key: [32]u8 = undefined;
            Hmac.create(&server_key, "Server Key", &salted);
            @memcpy(cred.server_key[0..32], &server_key);
        },
    }
    return cred;
}

test "the derivation matches a credential a real mongod wrote" {
    // The vector is not invented: mongod 8.3.7 was asked to
    // `createUser({user: "u", pwd: "p", roles: ["root"]})` on `admin`, and these
    // are the salt, iteration count and keys it stored for both mechanisms. A
    // test against this code's own output would prove only that it is consistent
    // with itself -- and the SHA-1 pre-hash is exactly the kind of mistake that
    // is self-consistent and rejected by every server.
    const b64 = std.base64.standard.Decoder;

    {
        var salt: [16]u8 = undefined;
        try b64.decode(&salt, "xB4o7gBUVGOogC9pTbQIaA==");
        const cred = try derive(.sha1, "u", "p", &salt, 10_000);
        var want_stored: [20]u8 = undefined;
        try b64.decode(&want_stored, "20ZBf2ghJxQ+zKE4CkAvFXaD0Bo=");
        var want_server: [20]u8 = undefined;
        try b64.decode(&want_server, "Mv4L++mNGcQLQN9yEdVLX5QOIS4=");
        try std.testing.expectEqualSlices(u8, &want_stored, cred.stored());
        try std.testing.expectEqualSlices(u8, &want_server, cred.server());
    }
    {
        var salt: [28]u8 = undefined;
        try b64.decode(&salt, "d//B9mWJzbCwHMfJPj87fZqh/shUz5crD6tgKg==");
        const cred = try derive(.sha256, "u", "p", &salt, 15_000);
        var want_stored: [32]u8 = undefined;
        try b64.decode(&want_stored, "lAxHkerodShxUJWZ73MEEiMkb/7hQdMXwoNzhgXsc0I=");
        var want_server: [32]u8 = undefined;
        try b64.decode(&want_server, "NR5OnRmOiMZji17jaBIK6BqAtOPrI9wdKvh6EA4zkYw=");
        try std.testing.expectEqualSlices(u8, &want_stored, cred.stored());
        try std.testing.expectEqualSlices(u8, &want_server, cred.server());
    }
}

test "a wrong password derives different keys, and the mechanisms differ" {
    var salt: [28]u8 = undefined;
    try std.base64.standard.Decoder.decode(&salt, "d//B9mWJzbCwHMfJPj87fZqh/shUz5crD6tgKg==");
    const right = try derive(.sha256, "u", "p", &salt, 15_000);
    const wrong = try derive(.sha256, "u", "q", &salt, 15_000);
    try std.testing.expect(!std.mem.eql(u8, right.stored(), wrong.stored()));
    // A different *user* is a different credential under SHA-1, because the user
    // name is inside the pre-hash -- and is not under SHA-256, where only the
    // password is salted. That asymmetry is measured, not chosen.
    var s1: [16]u8 = undefined;
    try std.base64.standard.Decoder.decode(&s1, "xB4o7gBUVGOogC9pTbQIaA==");
    const a = try derive(.sha1, "u", "p", &s1, 10_000);
    const b = try derive(.sha1, "v", "p", &s1, 10_000);
    try std.testing.expect(!std.mem.eql(u8, a.stored(), b.stored()));
    const c = try derive(.sha256, "u", "p", &salt, 15_000);
    const d = try derive(.sha256, "v", "p", &salt, 15_000);
    try std.testing.expectEqualSlices(u8, c.stored(), d.stored());
}
