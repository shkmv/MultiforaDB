//! Users, and the SCRAM conversation that proves one.
//!
//! The credentials themselves are `scram.zig`; this is the table they live in and
//! the state machine that checks a proof against them
//! (`docs/M7_AUTH_DESIGN_REVIEW.md` §3, §4).
//!
//! **Only SCRAM-SHA-256 is offered**, and that is a refusal rather than a gap:
//! `saslSupportedMechs` answers the mechanisms a user has credentials *for*, so
//! advertising one and storing two would be a claim this server cannot honour.
//! Every current driver negotiates SHA-256 when it is offered; SHA-1 exists in
//! `scram.zig` because the derivation had to be proved against mongod's stored
//! credential for both, and it is not advertised.
const std = @import("std");
const bson = @import("bson.zig");
const scram = @import("scram.zig");
const assert_mod = @import("assert.zig");
const assert_msg = assert_mod.assert_msg;

/// How many users the table holds. A bound rather than a promise, like every
/// other table here: a server that cannot add the next user says so.
pub const max_users: usize = 1024;

pub const User = struct {
    /// `<db>.<name>`, which is how mongod keys a user and why two databases may
    /// each have a `readonly`.
    db: []u8,
    name: []u8,
    cred: scram.Credential,
    /// Normalized grants as BSON {roles: [{role, db}]}, enforced by authz.zig.
    /// Pre-P2 records with zero bytes have no grants.
    roles: []u8,

    fn deinit(self: *User, gpa: std.mem.Allocator) void {
        gpa.free(self.db);
        gpa.free(self.name);
        gpa.free(self.roles);
    }
};

pub const Table = struct {
    gpa: std.mem.Allocator,
    /// A leaf mutex: nothing else is taken while it is held.
    mutex: std.Io.Mutex = .init,
    /// `<db>\x00<name>` -> user. Owned keys.
    map: std.StringHashMapUnmanaged(User) = .empty,

    pub fn init(gpa: std.mem.Allocator) Table {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *Table) void {
        var it = self.map.iterator();
        while (it.next()) |e| {
            self.gpa.free(e.key_ptr.*);
            e.value_ptr.deinit(self.gpa);
        }
        self.map.deinit(self.gpa);
    }

    fn key_of(gpa: std.mem.Allocator, db: []const u8, name: []const u8) ![]u8 {
        const buf = try gpa.alloc(u8, db.len + name.len + 1);
        @memcpy(buf[0..db.len], db);
        buf[db.len] = 0;
        @memcpy(buf[db.len + 1 ..], name);
        return buf;
    }

    pub const AddError = error{ TooManyUsers, UserExists, OutOfMemory };

    pub const Prepared = struct {
        key: []u8,
        user: User,
        gpa: std.mem.Allocator,

        pub fn deinit(self: *Prepared) void {
            self.gpa.free(self.key);
            self.user.deinit(self.gpa);
        }
    };

    fn prepare_locked(
        self: *Table,
        db: []const u8,
        name: []const u8,
        cred: scram.Credential,
        roles: []const u8,
    ) AddError!Prepared {
        if (self.map.count() >= max_users) return error.TooManyUsers;
        const key = try key_of(self.gpa, db, name);
        errdefer self.gpa.free(key);
        if (self.map.contains(key)) return error.UserExists;
        const owned_db = try self.gpa.dupe(u8, db);
        errdefer self.gpa.free(owned_db);
        const owned_name = try self.gpa.dupe(u8, name);
        errdefer self.gpa.free(owned_name);
        const owned_roles = try self.gpa.dupe(u8, roles);
        errdefer self.gpa.free(owned_roles);
        try self.map.ensureUnusedCapacity(self.gpa, 1);
        return .{
            .key = key,
            .gpa = self.gpa,
            .user = .{ .db = owned_db, .name = owned_name, .cred = cred, .roles = owned_roles },
        };
    }

    /// Prepare under Engine.checkpoint_lock. The caller publishes after WAL;
    /// publication has no allocation or cancellation point.
    pub fn prepare_add(
        self: *Table,
        io: std.Io,
        db: []const u8,
        name: []const u8,
        cred: scram.Credential,
        roles: []const u8,
    ) AddError!Prepared {
        self.mutex.lock(io) catch return error.OutOfMemory;
        defer self.mutex.unlock(io);
        return self.prepare_locked(db, name, cred, roles);
    }

    pub fn publish_add(self: *Table, io: std.Io, prepared: Prepared) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        assert_msg(!self.map.contains(prepared.key), "prepared user key already published");
        self.map.putAssumeCapacityNoClobber(prepared.key, prepared.user);
    }

    pub fn add(
        self: *Table,
        io: std.Io,
        db: []const u8,
        name: []const u8,
        cred: scram.Credential,
        roles: []const u8,
    ) AddError!void {
        self.mutex.lock(io) catch return error.OutOfMemory;
        defer self.mutex.unlock(io);
        const prepared = try self.prepare_locked(db, name, cred, roles);
        self.map.putAssumeCapacityNoClobber(prepared.key, prepared.user);
    }

    /// Caller holds the leaf mutex. Normal authentication names need no heap
    /// key; the bounded scan keeps legacy oversized records addressable.
    fn lookup(self: *Table, db: []const u8, name: []const u8) ?*User {
        var key: [193]u8 = undefined;
        if (db.len <= 64 and name.len <= 128) {
            @memcpy(key[0..db.len], db);
            key[db.len] = 0;
            @memcpy(key[db.len + 1 ..][0..name.len], name);
            const user = self.map.getPtr(key[0 .. db.len + name.len + 1]) orelse return null;
            if (!std.mem.eql(u8, user.db, db) or !std.mem.eql(u8, user.name, name)) return null;
            return user;
        }
        var users = self.map.valueIterator();
        while (users.next()) |user| {
            if (std.mem.eql(u8, user.db, db) and std.mem.eql(u8, user.name, name)) return user;
        }
        return null;
    }

    pub fn remove(self: *Table, io: std.Io, db: []const u8, name: []const u8) bool {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.lookup(db, name) == null) return false;
        var entries = self.map.iterator();
        while (entries.next()) |entry| {
            const user = entry.value_ptr;
            if (!std.mem.eql(u8, user.db, db) or !std.mem.eql(u8, user.name, name)) continue;
            const key = entry.key_ptr.*;
            var owned = user.*;
            assert_msg(self.map.remove(key), "a user vanished under its table mutex");
            owned.deinit(self.gpa);
            self.gpa.free(key);
            return true;
        }
        unreachable;
    }

    /// Consumes the prepared roles on success. Called under checkpoint_lock;
    /// no allocation can fail after the corresponding durable record is appended.
    pub fn replace_owned(
        self: *Table,
        io: std.Io,
        db: []const u8,
        name: []const u8,
        cred: scram.Credential,
        roles: []u8,
    ) bool {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        var rows = self.map.valueIterator();
        while (rows.next()) |user| {
            if (!std.mem.eql(u8, user.db, db) or !std.mem.eql(u8, user.name, name)) continue;
            self.gpa.free(user.roles);
            user.roles = roles;
            user.cred = cred;
            return true;
        }
        return false;
    }

    /// A copy, because the caller uses it outside the lock and a user may be
    /// dropped meanwhile. A credential is a fixed struct, so this is a value.
    pub fn credential(self: *Table, io: std.Io, db: []const u8, name: []const u8) ?scram.Credential {
        self.mutex.lock(io) catch return null;
        defer self.mutex.unlock(io);
        const user = self.lookup(db, name) orelse return null;
        return user.cred;
    }

    /// Request-scoped copy. No table pointer may outlive this leaf mutex.
    pub fn row(
        self: *Table,
        io: std.Io,
        arena: std.mem.Allocator,
        db: []const u8,
        name: []const u8,
    ) !?Row {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        const user = self.lookup(db, name) orelse return null;
        return .{
            .db = try arena.dupe(u8, user.db),
            .name = try arena.dupe(u8, user.name),
            .cred = user.cred,
            .roles = try arena.dupe(u8, user.roles),
        };
    }

    pub fn count(self: *Table, io: std.Io) usize {
        self.mutex.lock(io) catch return 0;
        defer self.mutex.unlock(io);
        return self.map.count();
    }

    /// Whether any user exists at all. `--auth` with an empty table would lock
    /// out every client including the one that would create the first user, so
    /// the caller uses this to allow `createUser` on an empty table -- mongod's
    /// localhost exception, narrowed to "there is nobody yet".
    pub fn is_empty(self: *Table, io: std.Io) bool {
        self.mutex.lock(io) catch return false;
        defer self.mutex.unlock(io);
        return self.map.count() == 0;
    }

    /// One row of `list`, named so a caller can declare the same type rather
    /// than an anonymous struct the compiler treats as a different one.
    pub const Row = struct {
        db: []const u8,
        name: []const u8,
        cred: scram.Credential,
        roles: []const u8,
    };

    /// Every `<db>.<name>` the table holds, for `usersInfo`. Caller frees.
    pub fn list(
        self: *Table,
        io: std.Io,
        arena: std.mem.Allocator,
        db_filter: ?[]const u8,
        out: *std.ArrayListUnmanaged(Row),
    ) !void {
        self.mutex.lock(io) catch return;
        defer self.mutex.unlock(io);
        var it = self.map.valueIterator();
        while (it.next()) |u| {
            if (db_filter) |d| {
                if (!std.mem.eql(u8, d, u.db)) continue;
            }
            try out.append(arena, .{
                .db = try arena.dupe(u8, u.db),
                .name = try arena.dupe(u8, u.name),
                .cred = u.cred,
                .roles = try arena.dupe(u8, u.roles),
            });
        }
    }
};

// ---------------------------------------------------------------------------
// The conversation
// ---------------------------------------------------------------------------

/// One connection's in-flight SCRAM exchange. Two round trips: `saslStart`
/// answers the server-first message, `saslContinue` checks the proof.
///
/// It lives on the connection rather than in a registry because that is what it
/// is scoped to -- a conversation cannot outlive the socket that opened it, and a
/// registry would be state to reap for no gain.
pub const Conversation = struct {
    /// mongod numbers conversations from 1 per connection; a client echoes it
    /// back and this checks it, because a `saslContinue` naming a conversation
    /// that never started is a client error rather than a failed proof.
    id: i32 = 0,
    db: [64]u8 = undefined,
    db_len: u8 = 0,
    user: [128]u8 = undefined,
    user_len: u8 = 0,
    /// `n=...,r=...` as the client sent it, needed verbatim for the auth message.
    client_first: [512]u8 = undefined,
    client_first_len: u16 = 0,
    server_first: [256]u8 = undefined,
    server_first_len: u16 = 0,
    cred: scram.Credential = undefined,
    have_cred: bool = false,

    pub fn user_name(self: *const Conversation) []const u8 {
        return self.user[0..self.user_len];
    }
    pub fn db_name(self: *const Conversation) []const u8 {
        return self.db[0..self.db_len];
    }
};

/// The user name a client-first payload names, without starting a conversation.
/// It exists so the table can be consulted *before* `start`, which is what lets a
/// missing user be answered with a decoy credential rather than with a different
/// error -- §7's rule that a nonexistent user must cost what a wrong password
/// costs.
pub fn peek_user(payload: []const u8) ?[]const u8 {
    if (payload.len < 3) return null;
    const bare = payload[3..];
    var it = std.mem.splitScalar(u8, bare, ',');
    while (it.next()) |field| {
        if (field.len >= 2 and field[0] == 'n' and field[1] == '=') return field[2..];
    }
    return null;
}

/// SCRAM escapes comma/equal in n=, but table keys and principals are plain
/// usernames. Preserve the original client-first bytes for the proof itself.
pub fn decode_user(encoded: []const u8, out: []u8) StartError![]const u8 {
    var at: usize = 0;
    var length: usize = 0;
    while (at < encoded.len) {
        if (length == out.len) return error.TooLong;
        if (encoded[at] == '=') {
            if (at + 3 > encoded.len) return error.BadPayload;
            const escape = encoded[at .. at + 3];
            if (std.mem.eql(u8, escape, "=2C")) {
                out[length] = ',';
            } else if (std.mem.eql(u8, escape, "=3D")) {
                out[length] = '=';
            } else return error.BadPayload;
            at += 3;
        } else {
            out[length] = encoded[at];
            at += 1;
        }
        length += 1;
    }
    return out[0..length];
}

pub const StartError = error{ BadPayload, TooLong };

/// Parse a client-first payload (`n,,n=<user>,r=<nonce>`) and build the
/// server-first reply into `out`. Returns the reply's length.
///
/// The GS2 header is skipped rather than parsed: this server supports no channel
/// binding, so `n,,` is the only prefix a conforming client sends and anything
/// else is a payload it cannot honour.
pub fn start(
    conv: *Conversation,
    payload: []const u8,
    server_nonce: []const u8,
    cred: scram.Credential,
    out: []u8,
) StartError!usize {
    const bare = blk: {
        if (std.mem.startsWith(u8, payload, "n,,")) break :blk payload[3..];
        if (std.mem.startsWith(u8, payload, "y,,")) break :blk payload[3..];
        // `p=` is channel binding, which needs TLS this server does not have.
        return error.BadPayload;
    };
    if (bare.len > conv.client_first.len) return error.TooLong;

    var user: ?[]const u8 = null;
    var client_nonce: ?[]const u8 = null;
    var it = std.mem.splitScalar(u8, bare, ',');
    while (it.next()) |field| {
        if (field.len < 2 or field[1] != '=') continue;
        switch (field[0]) {
            'n' => user = field[2..],
            'r' => client_nonce = field[2..],
            else => {},
        }
    }
    const u = user orelse return error.BadPayload;
    const cnonce = client_nonce orelse return error.BadPayload;
    const decoded = try decode_user(u, &conv.user);

    @memcpy(conv.client_first[0..bare.len], bare);
    conv.client_first_len = @intCast(bare.len);
    conv.user_len = @intCast(decoded.len);
    conv.cred = cred;
    conv.have_cred = true;

    // `r=<client nonce><server nonce>,s=<salt>,i=<iterations>`
    var salt_b64: [64]u8 = undefined;
    const salt_enc = std.base64.standard.Encoder.encode(&salt_b64, cred.salt_bytes());
    const reply = std.fmt.bufPrint(out, "r={s}{s},s={s},i={d}", .{
        cnonce, server_nonce, salt_enc, cred.iterations,
    }) catch return error.TooLong;
    if (reply.len > conv.server_first.len) return error.TooLong;
    @memcpy(conv.server_first[0..reply.len], reply);
    conv.server_first_len = @intCast(reply.len);
    return reply.len;
}

pub const ContinueError = error{ BadPayload, NotAuthenticated };

/// Check a client-final payload and build the server-final reply. The proof is
/// verified in constant time, and a wrong one is `NotAuthenticated` with nothing
/// else said -- the caller turns that into mongod's single sentence.
pub fn finish(
    conv: *const Conversation,
    payload: []const u8,
    out: []u8,
) ContinueError!usize {
    if (!conv.have_cred) return error.NotAuthenticated;
    // Everything before `,p=` is the client-final-without-proof, which the auth
    // message needs verbatim.
    const p_at = std.mem.lastIndexOf(u8, payload, ",p=") orelse return error.BadPayload;
    const without_proof = payload[0..p_at];
    const proof_b64 = payload[p_at + 3 ..];

    var proof: [scram.max_key]u8 = undefined;
    const proof_len = std.base64.standard.Decoder.calcSizeForSlice(proof_b64) catch return error.BadPayload;
    if (proof_len != conv.cred.key_len) return error.BadPayload;
    std.base64.standard.Decoder.decode(proof[0..proof_len], proof_b64) catch return error.BadPayload;

    const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
    const H = std.crypto.hash.sha2.Sha256;
    if (conv.cred.mechanism != .sha256) return error.NotAuthenticated;

    // auth message = client-first-bare , server-first , client-final-without-proof
    var mac = Hmac.init(conv.cred.stored());
    mac.update(conv.client_first[0..conv.client_first_len]);
    mac.update(",");
    mac.update(conv.server_first[0..conv.server_first_len]);
    mac.update(",");
    mac.update(without_proof);
    var client_signature: [32]u8 = undefined;
    mac.final(&client_signature);

    // clientKey = proof XOR signature, and storedKey must be its hash.
    var client_key: [32]u8 = undefined;
    for (client_signature, 0..) |b, i| client_key[i] = proof[i] ^ b;
    var stored: [32]u8 = undefined;
    H.hash(&client_key, &stored, .{});
    // Constant time: a comparison that returns early tells an attacker how much
    // of the proof was right.
    if (!std.crypto.timing_safe.eql([32]u8, stored, conv.cred.stored_key[0..32].*)) {
        return error.NotAuthenticated;
    }

    var server_signature: [32]u8 = undefined;
    var smac = Hmac.init(conv.cred.server());
    smac.update(conv.client_first[0..conv.client_first_len]);
    smac.update(",");
    smac.update(conv.server_first[0..conv.server_first_len]);
    smac.update(",");
    smac.update(without_proof);
    smac.final(&server_signature);

    var sig_b64: [64]u8 = undefined;
    const enc = std.base64.standard.Encoder.encode(&sig_b64, &server_signature);
    const reply = std.fmt.bufPrint(out, "v={s}", .{enc}) catch return error.BadPayload;
    return reply.len;
}

test "a proof built the way a client builds it authenticates, and a wrong one does not" {
    // The whole exchange, both halves, with the client side written out -- which
    // is the only way to test the server side without a driver, and the reason
    // the review says this row needs a raw-wire harness.
    const salt = "0123456789abcdef0123456789ab";
    const cred = try scram.derive(.sha256, "u", "secret", salt, 4096);

    var conv: Conversation = .{};
    var server_out: [256]u8 = undefined;
    const first_len = try start(&conv, "n,,n=u,r=clientNONCE", "serverNONCE", cred, &server_out);
    const server_first = server_out[0..first_len];
    try std.testing.expect(std.mem.startsWith(u8, server_first, "r=clientNONCEserverNONCE,s="));

    // The client's half: salted password -> client key -> proof.
    const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
    const H = std.crypto.hash.sha2.Sha256;
    var salted: [32]u8 = undefined;
    try std.crypto.pwhash.pbkdf2(&salted, "secret", salt, 4096, Hmac);
    var client_key: [32]u8 = undefined;
    Hmac.create(&client_key, "Client Key", &salted);
    var stored: [32]u8 = undefined;
    H.hash(&client_key, &stored, .{});

    var final_buf: [256]u8 = undefined;
    const without_proof = try std.fmt.bufPrint(&final_buf, "c=biws,r=clientNONCEserverNONCE", .{});
    var mac = Hmac.init(&stored);
    mac.update("n=u,r=clientNONCE");
    mac.update(",");
    mac.update(server_first);
    mac.update(",");
    mac.update(without_proof);
    var signature: [32]u8 = undefined;
    mac.final(&signature);
    var proof: [32]u8 = undefined;
    for (client_key, 0..) |b, i| proof[i] = b ^ signature[i];
    var proof_b64: [64]u8 = undefined;
    const proof_enc = std.base64.standard.Encoder.encode(&proof_b64, &proof);

    var payload_buf: [512]u8 = undefined;
    const payload = try std.fmt.bufPrint(&payload_buf, "{s},p={s}", .{ without_proof, proof_enc });
    var final_out: [128]u8 = undefined;
    const v_len = try finish(&conv, payload, &final_out);
    try std.testing.expect(std.mem.startsWith(u8, final_out[0..v_len], "v="));

    // A proof for a different password is refused, and refused the same way a
    // malformed one is not: this is the failure mongod answers with one sentence.
    var bad = payload_buf;
    // A byte *inside* the proof, not the last one: base64 padding lives at the
    // end, so flipping that is a malformed payload rather than a wrong proof --
    // and the two are different answers.
    const inside = payload.len - 8;
    bad[inside] = if (bad[inside] == 'A') 'B' else 'A';
    try std.testing.expectError(error.NotAuthenticated, finish(&conv, bad[0..payload.len], &final_out));
}
