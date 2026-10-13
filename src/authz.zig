//! Bounded built-in grants for P2. Lock classes never imply a privilege.
//! The command/role reference is tests/spec/authorization/commands.json.
const std = @import("std");
const bson = @import("bson.zig");
const assert = @import("assert.zig").assert;

pub const max_grants = 32;
pub const db_max = 64;
pub const user_max = 128;

pub const Role = enum { read, readWrite, dbAdmin, userAdmin, root };
pub const Action = enum {
    find,
    insert,
    update,
    remove,
    stats,
    list,
    create,
    drop,
    index,
    drop_database,
    rename,
    create_user,
    drop_user,
    view_user,
    grant_role,
    change_password,
    change_stream,
};

/// Copied identity, independent of a connection's next SCRAM conversation.
pub const Principal = struct {
    db_buf: [db_max]u8 = undefined,
    db_len: u8 = 0,
    user_buf: [user_max]u8 = undefined,
    user_len: u8 = 0,
    stored_key: [32]u8 = @splat(0),

    pub fn init(database: []const u8, user: []const u8, key: []const u8) !Principal {
        if (database.len == 0 or database.len > db_max or user.len == 0 or
            user.len > user_max or key.len != 32) return error.InvalidPrincipal;
        var result: Principal = .{
            .db_len = @intCast(database.len),
            .user_len = @intCast(user.len),
        };
        @memcpy(result.db_buf[0..database.len], database);
        @memcpy(result.user_buf[0..user.len], user);
        @memcpy(&result.stored_key, key);
        return result;
    }

    pub fn db(self: *const Principal) []const u8 {
        return self.db_buf[0..self.db_len];
    }

    pub fn name(self: *const Principal) []const u8 {
        return self.user_buf[0..self.user_len];
    }

    pub fn uid(self: *const Principal) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(self.name());
        hash.update("@");
        hash.update(self.db());
        return hash.finalResult();
    }
};

pub const Grant = struct {
    role: Role,
    db_buf: [db_max]u8 = undefined,
    db_len: u8,

    pub fn db(self: *const Grant) []const u8 {
        return self.db_buf[0..self.db_len];
    }
};

/// A complete privilege predicate for the five supported built-ins. They are
/// database-scoped; system-namespace distinctions are captured by the role mask
/// and root_allowed. This avoids a growing allocation on transaction reads.
pub const Required = struct {
    db_buf: [db_max]u8 = undefined,
    db_len: u8,
    roles: u8 = 0,
    root_allowed: bool,

    pub fn init(action: Action, database_name: []const u8, coll: []const u8) !Required {
        if (database_name.len > db_max) return error.NameTooLong;
        var result: Required = .{
            .db_len = @intCast(database_name.len),
            .root_allowed = root_namespace(action, database_name, coll),
        };
        @memcpy(result.db_buf[0..database_name.len], database_name);
        for ([_]Role{ .read, .readWrite, .dbAdmin, .userAdmin }) |role| {
            if (scoped_role_allows(role, action, coll)) result.roles |= role_bit(role);
        }
        return result;
    }

    pub fn db(self: *const Required) []const u8 {
        return self.db_buf[0..self.db_len];
    }

    pub fn equal(self: *const Required, other: *const Required) bool {
        return self.roles == other.roles and self.root_allowed == other.root_allowed and
            eql(self.db(), other.db());
    }
};

pub const Grants = struct {
    entries: [max_grants]Grant = undefined,
    count: u8 = 0,

    pub fn parse(value: bson.Value, default_db: []const u8) !Grants {
        const items = switch (value) {
            .array => |items| items,
            else => return error.InvalidGrant,
        };
        if (items.len > max_grants) return error.TooManyGrants;
        var result: Grants = .{};
        for (items) |item| {
            const grant = try parse_grant(item, default_db);
            var duplicate = false;
            for (result.entries[0..result.count]) |*existing| {
                if (existing.role == grant.role and eql(existing.db(), grant.db())) {
                    duplicate = true;
                }
            }
            if (duplicate) continue;
            result.entries[result.count] = grant;
            result.count += 1;
        }
        assert(result.count <= max_grants);
        return result;
    }

    /// Legacy zero-length role bytes are an empty grant set. Malformed stored
    /// grants fail closed instead of being interpreted as an administrative role.
    pub fn decode(allocator: std.mem.Allocator, bytes: []const u8) !Grants {
        if (bytes.len == 0) return .{};
        var document = try bson.Document.parse(allocator, bytes);
        defer document.deinit();
        const value = document.get("roles") orelse return error.InvalidGrant;
        return parse(value, "");
    }

    pub fn values(self: *const Grants, arena: std.mem.Allocator) ![]const bson.Value {
        const result = try arena.alloc(bson.Value, self.count);
        for (self.entries[0..self.count], result) |*grant, *value| {
            value.* = .{ .doc = try bson.copy_pairs(arena, &.{
                .{ .key = "role", .value = .{ .string = @tagName(grant.role) } },
                .{ .key = "db", .value = .{ .string = grant.db() } },
            }) };
        }
        return result;
    }

    pub fn encode(self: *const Grants, arena: std.mem.Allocator) ![]const u8 {
        var out: std.ArrayListUnmanaged(u8) = .empty;
        try bson.write_doc(&.{.{ .key = "roles", .value = .{
            .array = try self.values(arena),
        } }}, arena, &out);
        return out.items;
    }

    pub fn root(self: *const Grants) bool {
        for (self.entries[0..self.count]) |grant| {
            if (grant.role == .root and eql(grant.db(), "admin")) return true;
        }
        return false;
    }

    pub fn database(self: *const Grants, name: []const u8) bool {
        if (self.root()) return true;
        for (self.entries[0..self.count]) |grant| {
            if (eql(grant.db(), name)) return true;
        }
        return false;
    }

    pub fn allows(
        self: *const Grants,
        action: Action,
        database_name: []const u8,
        coll: []const u8,
    ) bool {
        if (self.root()) return root_namespace(action, database_name, coll);
        for (self.entries[0..self.count]) |grant| {
            if (!eql(grant.db(), database_name)) continue;
            if (scoped_role_allows(grant.role, action, coll)) return true;
        }
        return false;
    }

    pub fn allows_required(self: *const Grants, required: *const Required) bool {
        if (self.root()) return required.root_allowed;
        for (self.entries[0..self.count]) |grant| {
            if (eql(grant.db(), required.db()) and required.roles & role_bit(grant.role) != 0) {
                return true;
            }
        }
        return false;
    }
};

fn role_bit(role: Role) u8 {
    return @as(u8, 1) << @intCast(@backingInt(role));
}

fn scoped_role_allows(role: Role, action: Action, coll: []const u8) bool {
    if (!std.mem.startsWith(u8, coll, "system.")) return role_allows(role, action);
    if (eql(coll, "system.js") and (role == .read or role == .readWrite)) {
        return role_allows(role, action);
    }
    return eql(coll, "system.profile") and role == .dbAdmin and
        (action == .find or action == .stats or action == .list);
}

fn parse_grant(value: bson.Value, default_db: []const u8) !Grant {
    var role_name: []const u8 = undefined;
    var database_name = default_db;
    switch (value) {
        .string => |name| role_name = name,
        .doc => |pairs| {
            if (pairs.len != 2) return error.InvalidGrant;
            role_name = string(bson.get_pair(pairs, "role")) orelse return error.InvalidGrant;
            database_name = string(bson.get_pair(pairs, "db")) orelse return error.InvalidGrant;
        },
        else => return error.InvalidGrant,
    }
    const role = std.meta.stringToEnum(Role, role_name) orelse return error.UnsupportedRole;
    if (database_name.len == 0 or database_name.len > db_max or
        std.mem.indexOfScalar(u8, database_name, 0) != null) return error.InvalidGrant;
    if (role == .root and !eql(database_name, "admin")) return error.UnsupportedRole;
    var result: Grant = .{ .role = role, .db_len = @intCast(database_name.len) };
    @memcpy(result.db_buf[0..database_name.len], database_name);
    return result;
}

fn role_allows(role: Role, action: Action) bool {
    return switch (action) {
        .find, .change_stream => role == .read or role == .readWrite,
        .insert, .update, .remove => role == .readWrite,
        .stats, .list => role == .read or role == .readWrite or role == .dbAdmin,
        .create, .drop, .index, .rename => role == .readWrite or role == .dbAdmin,
        .drop_database => role == .dbAdmin,
        .create_user, .drop_user, .view_user, .grant_role, .change_password => role == .userAdmin,
    };
}

fn root_namespace(action: Action, database_name: []const u8, coll: []const u8) bool {
    if (!std.mem.startsWith(u8, coll, "system.")) return true;
    if (eql(database_name, "admin") and (eql(coll, "system.users") or eql(coll, "system.roles"))) {
        return action == .find or action == .stats or action == .list or action == .index or
            action == .change_stream;
    }
    return eql(coll, "system.js") or eql(coll, "system.profile") or
        (eql(coll, "system.users") and !eql(database_name, "admin"));
}

fn string(value: ?bson.Value) ?[]const u8 {
    return switch (value orelse return null) {
        .string => |text| text,
        else => null,
    };
}

fn eql(a: []const u8, b: []const u8) bool {
    return std.mem.eql(u8, a, b);
}

test "grants are bounded normalized and scoped without implicit privilege" {
    const testing = std.testing;
    const grants = try Grants.parse(.{ .array = &.{
        .{ .string = "read" }, .{ .string = "read" },
        .{ .doc = &.{
            .{ .key = "role", .value = .{ .string = "readWrite" } },
            .{ .key = "db", .value = .{ .string = "other" } },
        } },
    } }, "app");
    try testing.expectEqual(@as(u8, 2), grants.count);
    try testing.expect(grants.allows(.find, "app", "c"));
    try testing.expect(!grants.allows(.insert, "app", "c"));
    try testing.expect(grants.allows(.insert, "other", "c"));
    try testing.expect(!grants.allows(.find, "third", "c"));
    try testing.expect(!grants.allows(.find, "app", "system.users"));
    try testing.expect(grants.allows(.find, "app", "system.js"));
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const restored = try Grants.decode(testing.allocator, try grants.encode(arena.allocator()));
    try testing.expect(restored.allows(.insert, "other", "c"));
    try testing.expect(!restored.allows(.insert, "app", "c"));
    const legacy = try Grants.decode(testing.allocator, &.{});
    try testing.expect(!legacy.allows(.find, "app", "c"));
    try testing.expectError(error.UnsupportedRole, Grants.parse(.{ .array = &.{
        .{ .string = "readAnyDatabase" },
    } }, "admin"));
    try testing.expectError(error.UnsupportedRole, Grants.parse(.{ .array = &.{
        .{ .string = "root" },
    } }, "app"));
}
