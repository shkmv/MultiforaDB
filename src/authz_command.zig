//! Command privileges, independent of dispatch's engine lock classification.
//! Unknown commands fail closed, including for root, until classified here.
const std = @import("std");
const bson = @import("bson.zig");
const wire = @import("wire.zig");
const authz = @import("authz.zig");

pub fn allowed(grants: *const authz.Grants, msg: *const wire.Message, name: []const u8) bool {
    const database = msg.db_name() orelse "";
    const coll = string(msg.body.get(name)) orelse "";
    if (one_of(name, &.{
        "hello",
        "isMaster",
        "ismaster",
        "ping",
        "saslStart",
        "saslContinue",
        "buildInfo",
        "connectionStatus",
        "whatsmyuri",
        "logout",
        "endSessions",
        "startSession",
        "refreshSessions",
        "commitTransaction",
        "abortTransaction",
    })) return true;
    if (eql(name, "listDatabases")) {
        const option = msg.body.get("authorizedDatabases") orelse return true;
        return option != .bool or option.bool or grants.root();
    }
    if (eql(name, "currentOp")) {
        return grants.root() or truthy(msg.body.get("$ownOps") orelse .null);
    }
    if (one_of(name, &.{
        "hostInfo",         "getCmdLineOpts",     "serverStatus",    "getParameter",    "killOp",
        "replSetGetStatus", "replSetGetConfig",   "replSetInitiate", "replSetStepDown", "replSetFreeze",
        "replSetReconfig",  "configureFailPoint", "killAllSessions",
    })) return grants.root();
    if (eql(name, "aggregate")) return aggregate_allowed(grants, msg, database, coll);
    if (eql(name, "renameCollection")) return rename_allowed(grants, msg);
    if (eql(name, "getMore")) {
        const target = string(msg.body.get("collection")) orelse "";
        return grants.allows(.find, database, target) or grants.allows(.stats, database, target);
    }
    if (eql(name, "findAndModify")) {
        return grants.allows(.find, database, coll) and grants.allows(
            if (truthy(msg.body.get("remove") orelse .null)) .remove else .update,
            database,
            coll,
        );
    }
    const action = action_for(name) orelse return false;
    if (!grants.allows(action, database, coll_for(name, coll))) return false;
    if (truthy(msg.body.get("bypassDocumentValidation") orelse .null) and !grants.root()) {
        return false;
    }
    if (one_of(name, &.{ "createUser", "updateUser", "grantRolesToUser", "revokeRolesFromUser" })) {
        if (msg.body.get("roles")) |value| {
            const assigned = authz.Grants.parse(value, database) catch return grants.root();
            for (assigned.entries[0..assigned.count]) |grant| {
                if (!grants.allows(.grant_role, grant.db(), "")) return false;
            }
        }
    }
    return true;
}

pub fn action_for(name: []const u8) ?authz.Action {
    const Entry = struct { command: []const u8, action: authz.Action };
    const entries = [_]Entry{
        .{ .command = "find", .action = .find },
        .{ .command = "count", .action = .find },
        .{ .command = "distinct", .action = .find },
        .{ .command = "killCursors", .action = .find },
        .{ .command = "insert", .action = .insert },
        .{ .command = "update", .action = .update },
        .{ .command = "delete", .action = .remove },
        .{ .command = "collStats", .action = .stats },
        .{ .command = "dbStats", .action = .stats },
        .{ .command = "listCollections", .action = .list },
        .{ .command = "listIndexes", .action = .list },
        .{ .command = "create", .action = .create },
        .{ .command = "drop", .action = .drop },
        .{ .command = "dropDatabase", .action = .drop_database },
        .{ .command = "createIndexes", .action = .index },
        .{ .command = "dropIndexes", .action = .index },
        .{ .command = "createUser", .action = .create_user },
        .{ .command = "dropUser", .action = .drop_user },
        .{ .command = "usersInfo", .action = .view_user },
        .{ .command = "updateUser", .action = .change_password },
        .{ .command = "grantRolesToUser", .action = .grant_role },
        .{ .command = "revokeRolesFromUser", .action = .grant_role },
    };
    for (entries) |entry| if (eql(name, entry.command)) return entry.action;
    return null;
}

fn coll_for(name: []const u8, coll: []const u8) []const u8 {
    if (one_of(name, &.{
        "createUser",          "dropUser", "usersInfo", "updateUser", "grantRolesToUser",
        "revokeRolesFromUser",
    })) return "";
    return coll;
}

const Namespace = struct { db: []const u8, coll: []const u8 };

fn namespace(value: ?bson.Value, default_db: []const u8) Namespace {
    return switch (value orelse .null) {
        .string => |coll| .{ .db = default_db, .coll = coll },
        .doc => |doc| .{
            .db = string(bson.get_pair(doc, "db")) orelse default_db,
            .coll = string(bson.get_pair(doc, "coll")) orelse "",
        },
        else => .{ .db = default_db, .coll = "" },
    };
}

fn full_namespace(value: ?bson.Value) ?Namespace {
    const text = string(value) orelse return null;
    const split = std.mem.indexOfScalar(u8, text, '.') orelse return null;
    return .{ .db = text[0..split], .coll = text[split + 1 ..] };
}

/// The authentication table is not an ordinary collection in this engine.
/// Serving its reserved MongoDB namespace as an empty collection would lie
/// about existing users. User administration is available through commands.
pub fn catalog_refused(msg: *const wire.Message, name: []const u8) bool {
    const database = msg.db_name() orelse "";
    const field = if (eql(name, "getMore")) "collection" else name;
    const coll = string(msg.body.get(field)) orelse "";
    if (one_of(name, &.{
        "find",
        "count",
        "distinct",
        "getMore",
        "insert",
        "update",
        "delete",
        "findAndModify",
        "create",
        "drop",
        "createIndexes",
        "dropIndexes",
        "listIndexes",
        "collStats",
        "aggregate",
    }) and auth_catalog(.{ .db = database, .coll = coll })) return true;
    if (eql(name, "renameCollection")) {
        if (full_namespace(msg.body.get(name))) |ns| if (auth_catalog(ns)) return true;
        if (full_namespace(msg.body.get("to"))) |ns| if (auth_catalog(ns)) return true;
    }
    if (!eql(name, "aggregate")) return false;
    var queue: PipelineQueue = .{};
    if (!queue.add(array(msg.body.get("pipeline")), .{ .db = database, .coll = coll })) return true;
    while (queue.at < queue.count) {
        const pipeline = queue.entries[queue.at];
        queue.at += 1;
        for (pipeline.stages) |stage| {
            if (stage != .doc) continue;
            for (stage.doc) |pair| {
                if (catalog_stage_refused(&queue, pipeline.ns, pair)) return true;
            }
        }
    }
    return false;
}

fn auth_catalog(ns: Namespace) bool {
    return eql(ns.db, "admin") and one_of(ns.coll, &.{ "system.users", "system.roles" });
}

fn catalog_stage_refused(queue: *PipelineQueue, source: Namespace, pair: bson.Pair) bool {
    if (eql(pair.key, "$facet")) {
        if (pair.value == .doc) for (pair.value.doc) |facet| {
            if (!queue.add(array(facet.value), source)) return true;
        };
    } else if (one_of(pair.key, &.{ "$lookup", "$graphLookup", "$unionWith" })) {
        const doc = if (pair.value == .doc) pair.value.doc else &.{};
        const ns = if (eql(pair.key, "$unionWith"))
            namespace(pair.value, source.db)
        else
            namespace(bson.get_pair(doc, "from"), source.db);
        if (auth_catalog(ns)) return true;
        if (!queue.add(array(bson.get_pair(doc, "pipeline")), ns)) return true;
    } else if (one_of(pair.key, &.{ "$out", "$merge" })) {
        const ns = namespace(if (eql(pair.key, "$merge") and pair.value == .doc)
            bson.get_pair(pair.value.doc, "into")
        else
            pair.value, source.db);
        if (auth_catalog(ns)) return true;
    }
    return false;
}

fn rename_allowed(grants: *const authz.Grants, msg: *const wire.Message) bool {
    const source = full_namespace(msg.body.get("renameCollection")) orelse return grants.root();
    const target = full_namespace(msg.body.get("to")) orelse return grants.root();
    if (eql(source.db, target.db)) {
        return grants.allows(.rename, source.db, source.coll) and
            grants.allows(.rename, target.db, target.coll) and
            (!truthy(msg.body.get("dropTarget") orelse .null) or
                grants.allows(.drop, target.db, target.coll));
    }
    return grants.allows(.find, source.db, source.coll) and
        grants.allows(.drop, source.db, source.coll) and
        grants.allows(.insert, target.db, target.coll) and
        grants.allows(.index, target.db, target.coll);
}

const Pipeline = struct { stages: []const bson.Value, ns: Namespace };
pub const Requirement = struct { action: authz.Action, db: []const u8, coll: []const u8 };
const PipelineQueue = struct {
    entries: [128]Pipeline = undefined,
    count: usize = 0,
    at: usize = 0,

    fn add(self: *PipelineQueue, stages: []const bson.Value, ns: Namespace) bool {
        if (self.count == self.entries.len) return false;
        self.entries[self.count] = .{ .stages = stages, .ns = ns };
        self.count += 1;
        return true;
    }
};

fn aggregate_allowed(
    grants: *const authz.Grants,
    msg: *const wire.Message,
    database: []const u8,
    coll: []const u8,
) bool {
    var queue: PipelineQueue = .{};
    return populate_queue(grants, msg, database, coll, &queue);
}

fn populate_queue(
    grants: *const authz.Grants,
    msg: *const wire.Message,
    database: []const u8,
    coll: []const u8,
    queue: *PipelineQueue,
) bool {
    const stages = array(msg.body.get("pipeline"));
    const statistics = stages.len > 0 and switch (stages[0]) {
        .doc => |doc| bson.get_pair(doc, "$collStats") != null,
        else => false,
    };
    if (!grants.allows(if (statistics) .stats else .find, database, coll)) return false;
    if (!queue.add(stages, .{ .db = database, .coll = coll })) return false;
    while (queue.at < queue.count) {
        const pipeline = queue.entries[queue.at];
        queue.at += 1;
        for (pipeline.stages) |stage| {
            const doc = switch (stage) {
                .doc => |pairs| pairs,
                else => continue,
            };
            for (doc) |pair| {
                if (!stage_allowed(grants, queue, pipeline.ns, pair)) return false;
            }
        }
    }
    return true;
}

/// Store the same read requirements that authorized the pipeline, so materialized
/// foreign results are not served after a grant on their source is revoked.
pub fn cursor_requirements(
    arena: std.mem.Allocator,
    grants: *const authz.Grants,
    msg: *const wire.Message,
) ![]const Requirement {
    const database = msg.db_name() orelse "";
    const coll = string(msg.body.get("aggregate")) orelse "";
    var queue: PipelineQueue = .{};
    if (!populate_queue(grants, msg, database, coll, &queue)) return error.Unauthorized;
    var result: std.ArrayListUnmanaged(Requirement) = .empty;
    for (queue.entries[0..queue.count], 0..) |pipeline, i| {
        const statistics = pipeline.stages.len > 0 and switch (pipeline.stages[0]) {
            .doc => |pairs| bson.get_pair(pairs, "$collStats") != null,
            else => false,
        };
        try result.append(arena, .{
            .action = if (i == 0 and statistics) .stats else .find,
            .db = try arena.dupe(u8, pipeline.ns.db),
            .coll = try arena.dupe(u8, pipeline.ns.coll),
        });
        if (i != 0 and statistics) try result.append(arena, .{
            .action = .stats,
            .db = result.items[result.items.len - 1].db,
            .coll = result.items[result.items.len - 1].coll,
        });
    }
    return result.items;
}

fn stage_allowed(
    grants: *const authz.Grants,
    queue: *PipelineQueue,
    source: Namespace,
    pair: bson.Pair,
) bool {
    if (eql(pair.key, "$facet")) {
        if (pair.value == .doc) for (pair.value.doc) |facet| {
            if (!queue.add(array(facet.value), source)) return false;
        };
    } else if (one_of(pair.key, &.{ "$lookup", "$graphLookup", "$unionWith" })) {
        const argument = if (pair.value == .doc) pair.value.doc else &.{};
        const target = if (eql(pair.key, "$unionWith"))
            namespace(pair.value, source.db)
        else
            namespace(bson.get_pair(argument, "from"), source.db);
        if (!grants.allows(.find, target.db, target.coll)) return false;
        if (!queue.add(array(bson.get_pair(argument, "pipeline")), target)) return false;
    } else if (one_of(pair.key, &.{ "$out", "$merge" })) {
        const target = namespace(if (eql(pair.key, "$merge") and pair.value == .doc)
            bson.get_pair(pair.value.doc, "into")
        else
            pair.value, source.db);
        if (!grants.allows(.insert, target.db, target.coll)) return false;
        const action: authz.Action = if (eql(pair.key, "$out")) .remove else .update;
        if (!grants.allows(action, target.db, target.coll)) {
            return false;
        }
    } else if (eql(pair.key, "$changeStream")) {
        if (!grants.allows(.change_stream, source.db, source.coll)) return false;
    } else if (eql(pair.key, "$collStats")) {
        if (!grants.allows(.stats, source.db, source.coll)) return false;
    }
    return true;
}

fn string(value: ?bson.Value) ?[]const u8 {
    return switch (value orelse return null) {
        .string => |text| text,
        else => null,
    };
}

fn array(value: ?bson.Value) []const bson.Value {
    return switch (value orelse return &.{}) {
        .array => |items| items,
        else => &.{},
    };
}

fn truthy(value: bson.Value) bool {
    return switch (value) {
        .bool => |flag| flag,
        .int32 => |number| number != 0,
        .int64 => |number| number != 0,
        .double => |number| number != 0,
        else => false,
    };
}

fn one_of(name: []const u8, names: []const []const u8) bool {
    for (names) |candidate| if (eql(name, candidate)) return true;
    return false;
}

fn eql(a: []const u8, b: []const u8) bool {
    return std.mem.eql(u8, a, b);
}
