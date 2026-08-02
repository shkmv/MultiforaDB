//! MongoDB command dispatch. Each command fills `reply` with its result;
//! unknown commands and failures produce error replies with real codes.

const std = @import("std");
const builtin = @import("builtin");
const bson = @import("bson.zig");
const wire = @import("wire.zig");
const db = @import("db.zig");
const query = @import("query.zig");
const update = @import("update.zig");

pub const Context = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    oid_gen: *bson.ObjectIdGen,
    connection_id: u32,
    client_desc: []const u8,
    engine: *db.Engine,
    server_start: std.Io.Timestamp,
};

pub const ErrorCode = enum(i32) {
    command_not_found = 59,
    bad_value = 2,
    invalid_argument = 72,
    namespace_not_found = 26,
    duplicate_key = 11000,
    namespace_exists = 48,
    failed_to_parse = 9,
    internal_error = 1,
    invalid_pipeline_operator = 40324,
};

/// Which lock (if any) a command needs on the engine. Contract: only
/// `.write` commands may call engine mutation functions (insert, replace,
/// remove, drop*, get_or_create_collection, compact); `.read` commands may
/// only read (`get_collection`, `database_names`, `collection_names`);
/// `.none` commands must not touch the engine at all.
const CommandKind = enum { none, read, write };

fn command_kind(name: []const u8) CommandKind {
    // Read-only: scan the engine without mutating it.
    if (std.mem.eql(u8, name, "find") or
        std.mem.eql(u8, name, "count") or
        std.mem.eql(u8, name, "aggregate") or
        std.mem.eql(u8, name, "listDatabases") or
        std.mem.eql(u8, name, "listCollections")) return .read;
    // Writes: exclusive, totally ordered.
    if (std.mem.eql(u8, name, "create") or
        std.mem.eql(u8, name, "drop") or
        std.mem.eql(u8, name, "dropDatabase") or
        std.mem.eql(u8, name, "insert") or
        std.mem.eql(u8, name, "update") or
        std.mem.eql(u8, name, "delete") or
        std.mem.eql(u8, name, "findAndModify")) return .write;
    // Everything else (handshake, admin info, no-ops) needs no lock.
    return .none;
}

pub fn dispatch(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    switch (command_kind(msg.command_name())) {
        .none => return dispatch_impl(ctx, msg, reply),
        .read => {
            try ctx.engine.lock_read();
            // Defers are block-scoped: this one is registered in the prong
            // block, so it runs when the prong exits — after dispatch_impl
            // returns. The shared lock is thus held for the whole command.
            defer ctx.engine.unlock_read();
            return dispatch_impl(ctx, msg, reply);
        },
        .write => {
            try ctx.engine.lock();
            defer ctx.engine.unlock();
            return dispatch_impl(ctx, msg, reply);
        },
    }
}

/// Runs the command with the engine lock held (or lock-free for `.none`).
fn dispatch_impl(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const name = msg.command_name();
    if (std.mem.eql(u8, name, "hello")) return cmd_hello(ctx, reply);
    if (std.mem.eql(u8, name, "isMaster") or std.mem.eql(u8, name, "ismaster")) return cmd_is_master(ctx, reply);
    if (std.mem.eql(u8, name, "ping")) return cmd_ping(reply);
    if (std.mem.eql(u8, name, "buildInfo")) return cmd_build_info(reply);
    if (std.mem.eql(u8, name, "getParameter")) return cmd_get_parameter(ctx, msg, reply);
    if (std.mem.eql(u8, name, "whatsmyuri")) return cmd_whatsmyuri(ctx, reply);
    if (std.mem.eql(u8, name, "hostInfo")) return cmd_host_info(ctx, reply);
    if (std.mem.eql(u8, name, "getCmdLineOpts")) return cmd_get_cmd_line_opts(reply);
    if (std.mem.eql(u8, name, "serverStatus")) return cmd_server_status(ctx, reply);
    if (std.mem.eql(u8, name, "endSessions")) return cmd_end_sessions(reply);
    if (std.mem.eql(u8, name, "connectionStatus")) return cmd_connection_status(reply);
    if (std.mem.eql(u8, name, "listDatabases")) return cmd_list_databases(ctx, reply);
    if (std.mem.eql(u8, name, "listCollections")) return cmd_list_collections(ctx, msg, reply);
    if (std.mem.eql(u8, name, "create")) return cmd_create(ctx, msg, reply);
    if (std.mem.eql(u8, name, "drop")) return cmd_drop(ctx, msg, reply);
    if (std.mem.eql(u8, name, "dropDatabase")) return cmd_drop_database(ctx, msg, reply);
    if (std.mem.eql(u8, name, "insert")) return cmd_insert(ctx, msg, reply);
    if (std.mem.eql(u8, name, "find")) return cmd_find(ctx, msg, reply);
    if (std.mem.eql(u8, name, "update")) return cmd_update(ctx, msg, reply);
    if (std.mem.eql(u8, name, "delete")) return cmd_delete(ctx, msg, reply);
    if (std.mem.eql(u8, name, "findAndModify")) return cmd_find_and_modify(ctx, msg, reply);
    if (std.mem.eql(u8, name, "count")) return cmd_count(ctx, msg, reply);
    if (std.mem.eql(u8, name, "aggregate")) return cmd_aggregate(ctx, msg, reply);
    if (std.mem.eql(u8, name, "getMore")) return cmd_get_more(reply);
    if (std.mem.eql(u8, name, "killCursors")) return cmd_kill_cursors(reply);

    var buf: [256]u8 = undefined;
    const errmsg = try std.fmt.bufPrint(&buf, "no such command: '{s}'", .{name});
    return reply.put_error(@intFromEnum(ErrorCode.command_not_found), "CommandNotFound", errmsg);
}

pub fn reply_error(reply: *wire.Reply, code: i32, code_name: []const u8, message: []const u8) !void {
    try reply.put_error(code, code_name, message);
}

// ---------------------------------------------------------------------------
// Handshake / administration
// ---------------------------------------------------------------------------

fn add_server_info(ctx: *Context, reply: *wire.Reply) !void {
    try reply.put("isWritablePrimary", .{ .bool = true });
    try reply.put("maxBsonObjectSize", .{ .int32 = wire.max_bson_object_size });
    try reply.put("maxMessageSizeBytes", .{ .int32 = 48000000 });
    try reply.put("maxWriteBatchSize", .{ .int32 = 100000 });
    const now = std.Io.Timestamp.now(ctx.io, .real);
    try reply.put("localTime", .{ .datetime = now.toMilliseconds() });
    try reply.put("logicalSessionTimeoutMinutes", .{ .int32 = 30 });
    try reply.put("connectionId", .{ .int32 = @intCast(ctx.connection_id) });
    try reply.put("minWireVersion", .{ .int32 = 0 });
    try reply.put("maxWireVersion", .{ .int32 = 8 });
    try reply.put("readOnly", .{ .bool = false });

    const oid = ctx.oid_gen.new(ctx.io);
    const tv = try reply.arena_alloc().alloc(bson.Pair, 2);
    tv[0] = .{ .key = try reply.arena_alloc().dupe(u8, "processId"), .value = .{ .object_id = oid } };
    tv[1] = .{ .key = try reply.arena_alloc().dupe(u8, "counter"), .value = .{ .int64 = 0 } };
    try reply.put("topologyVersion", .{ .doc = tv });
}

fn cmd_hello(ctx: *Context, reply: *wire.Reply) !void {
    try add_server_info(ctx, reply);
    try reply.put_ok();
}

fn cmd_is_master(ctx: *Context, reply: *wire.Reply) !void {
    try add_server_info(ctx, reply);
    try reply.put("ismaster", .{ .bool = true });
    try reply.put("helloOk", .{ .bool = true });
    try reply.put_ok();
}

fn cmd_ping(reply: *wire.Reply) !void {
    try reply.put_ok();
}

fn cmd_build_info(reply: *wire.Reply) !void {
    try reply.put("version", .{ .string = "4.4.0" });
    try reply.put("gitVersion", .{ .string = "mongo-light" });
    try reply.put("versionArray", .{ .array = try int_array(reply, &.{ 4, 4, 0, 0 }) });
    try reply.put("openssl", .{ .doc = &.{} });
    try reply.put("loaderFlags", .{ .string = "" });
    try reply.put("compilerInfo", .{ .string = "zig 0.16.0" });
    try reply.put("allocator", .{ .string = "system" });
    try reply.put("javascriptEngine", .{ .string = "none" });
    try reply.put("bits", .{ .int32 = 64 });
    try reply.put("debug", .{ .bool = false });
    try reply.put("maxBsonObjectSize", .{ .int32 = wire.max_bson_object_size });
    try reply.put("storageEngines", .{ .array = try str_array(reply, &.{"wiredTiger"}) });
    try reply.put_ok();
}

fn cmd_get_parameter(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    _ = ctx;
    // mongosh probes featureCompatibilityVersion; respond per requested key.
    const params_value = msg.body.get("getParameter") orelse return reply.put_error(
        @intFromEnum(ErrorCode.invalid_argument),
        "InvalidArgument",
        "getParameter requires a document",
    );
    const params = switch (params_value) {
        .doc => |d| d,
        else => return reply.put_error(
            @intFromEnum(ErrorCode.invalid_argument),
            "InvalidArgument",
            "getParameter requires a document",
        ),
    };
    var found: bool = false;
    for (params) |p| {
        if (std.mem.eql(u8, p.key, "featureCompatibilityVersion")) {
            const fcv = try reply.arena_alloc().alloc(bson.Pair, 1);
            fcv[0] = .{ .key = try reply.arena_alloc().dupe(u8, "version"), .value = .{ .string = "4.4" } };
            try reply.put("featureCompatibilityVersion", .{ .doc = fcv });
            found = true;
        }
    }
    if (!found) {
        return reply.put_error(
            @intFromEnum(ErrorCode.invalid_argument),
            "InvalidArgument",
            "no option found to get",
        );
    }
    try reply.put_ok();
}

fn cmd_whatsmyuri(ctx: *Context, reply: *wire.Reply) !void {
    try reply.put("you", .{ .string = ctx.client_desc });
    try reply.put_ok();
}

fn cmd_host_info(ctx: *Context, reply: *wire.Reply) !void {
    const now = std.Io.Timestamp.now(ctx.io, .real);
    const cpu_count: usize = std.Thread.getCpuCount() catch 1;

    const system = try reply.arena_alloc().alloc(bson.Pair, 6);
    system[0] = .{ .key = try reply.arena_alloc().dupe(u8, "currentTime"), .value = .{ .datetime = now.toMilliseconds() } };
    system[1] = .{ .key = try reply.arena_alloc().dupe(u8, "hostname"), .value = .{ .string = "localhost" } };
    system[2] = .{ .key = try reply.arena_alloc().dupe(u8, "cpuAddrSize"), .value = .{ .int32 = 64 } };
    system[3] = .{ .key = try reply.arena_alloc().dupe(u8, "memSizeMB"), .value = .{ .int32 = 0 } };
    system[4] = .{ .key = try reply.arena_alloc().dupe(u8, "numCores"), .value = .{ .int32 = @intCast(cpu_count) } };
    system[5] = .{ .key = try reply.arena_alloc().dupe(u8, "cpuArch"), .value = .{ .string = @tagName(builtin.cpu.arch) } };
    try reply.put("system", .{ .doc = system });

    const os = try reply.arena_alloc().alloc(bson.Pair, 3);
    os[0] = .{ .key = try reply.arena_alloc().dupe(u8, "type"), .value = .{ .string = @tagName(builtin.os.tag) } };
    os[1] = .{ .key = try reply.arena_alloc().dupe(u8, "name"), .value = .{ .string = @tagName(builtin.os.tag) } };
    os[2] = .{ .key = try reply.arena_alloc().dupe(u8, "version"), .value = .{ .string = "unknown" } };
    try reply.put("os", .{ .doc = os });

    try reply.put("extra", .{ .doc = &.{} });
    try reply.put_ok();
}

fn cmd_get_cmd_line_opts(reply: *wire.Reply) !void {
    const argv = try reply.arena_alloc().alloc(bson.Pair, 2);
    argv[0] = .{ .key = try reply.arena_alloc().dupe(u8, "dbpath"), .value = .{ .string = "mongo-light.log" } };
    argv[1] = .{ .key = try reply.arena_alloc().dupe(u8, "port"), .value = .{ .int32 = 27017 } };
    try reply.put("argv", .{ .array = &.{} });
    try reply.put("parsed", .{ .doc = argv });
    try reply.put_ok();
}

fn cmd_server_status(ctx: *Context, reply: *wire.Reply) !void {
    const now = std.Io.Timestamp.now(ctx.io, .real);
    const uptime: i64 = std.Io.Timestamp.durationTo(ctx.server_start, now).toSeconds();

    try reply.put("host", .{ .string = "localhost" });
    try reply.put("version", .{ .string = "4.4.0" });
    try reply.put("process", .{ .string = "mongod" });
    try reply.put("uptime", .{ .double = @floatFromInt(uptime) });
    try reply.put("localTime", .{ .datetime = now.toMilliseconds() });
    const connections = try reply.arena_alloc().alloc(bson.Pair, 1);
    connections[0] = .{ .key = try reply.arena_alloc().dupe(u8, "current"), .value = .{ .int32 = @intCast(ctx.connection_id) } };
    try reply.put("connections", .{ .doc = connections });
    try reply.put_ok();
}

fn cmd_end_sessions(reply: *wire.Reply) !void {
    try reply.put_ok();
}

fn cmd_connection_status(reply: *wire.Reply) !void {
    const auth_info = try reply.arena_alloc().alloc(bson.Pair, 2);
    auth_info[0] = .{ .key = try reply.arena_alloc().dupe(u8, "authenticatedUsers"), .value = .{ .array = &.{} } };
    auth_info[1] = .{ .key = try reply.arena_alloc().dupe(u8, "authenticatedUserRoles"), .value = .{ .array = &.{} } };
    try reply.put("authInfo", .{ .doc = auth_info });
    try reply.put_ok();
}

fn cmd_list_databases(ctx: *Context, reply: *wire.Reply) !void {
    var names: std.ArrayListUnmanaged([]const u8) = .empty;
    defer names.deinit(ctx.gpa);
    try ctx.engine.database_names(&names);

    const values = try reply.arena_alloc().alloc(bson.Value, names.items.len);
    for (names.items, 0..) |n, i| {
        const entry = try reply.arena_alloc().alloc(bson.Pair, 3);
        entry[0] = .{ .key = try reply.arena_alloc().dupe(u8, "name"), .value = .{ .string = try reply.arena_alloc().dupe(u8, n) } };
        entry[1] = .{ .key = try reply.arena_alloc().dupe(u8, "sizeOnDisk"), .value = .{ .double = 0 } };
        entry[2] = .{ .key = try reply.arena_alloc().dupe(u8, "empty"), .value = .{ .bool = true } };
        values[i] = .{ .doc = entry };
    }
    try reply.put("databases", .{ .array = values });
    try reply.put("totalSize", .{ .int32 = 0 });
    try reply.put("totalSizeMb", .{ .int32 = 0 });
    try reply.put_ok();
}

fn cmd_list_collections(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return reply.put_error(
        @intFromEnum(ErrorCode.invalid_argument),
        "InvalidArgument",
        "listCollections requires $db",
    );
    var names: std.ArrayListUnmanaged([]const u8) = .empty;
    defer names.deinit(ctx.gpa);
    try ctx.engine.collection_names(db_name, &names);

    const values = try reply.arena_alloc().alloc(bson.Value, names.items.len);
    for (names.items, 0..) |n, i| {
        const entry = try reply.arena_alloc().alloc(bson.Pair, 3);
        entry[0] = .{ .key = try reply.arena_alloc().dupe(u8, "name"), .value = .{ .string = try reply.arena_alloc().dupe(u8, n) } };
        entry[1] = .{ .key = try reply.arena_alloc().dupe(u8, "type"), .value = .{ .string = "collection" } };
        entry[2] = .{ .key = try reply.arena_alloc().dupe(u8, "options"), .value = .{ .doc = &.{} } };
        values[i] = .{ .doc = entry };
    }
    try reply.put("cursor", .{ .doc = try cursor_doc(reply, 0, try format_namespace(reply, db_name, ""), values) });
    try reply.put_ok();
}

fn cmd_create(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return reply.put_error(
        @intFromEnum(ErrorCode.invalid_argument),
        "InvalidArgument",
        "create requires $db",
    );
    const coll_name = msg.body.get("create") orelse return reply.put_error(
        @intFromEnum(ErrorCode.bad_value),
        "BadValue",
        "create requires a collection name",
    );
    switch (coll_name) {
        .string => |s| {
            _ = try ctx.engine.get_or_create_collection(db_name, s);
            try reply.put_ok();
        },
        else => return reply.put_error(@intFromEnum(ErrorCode.bad_value), "BadValue", "collection name must be a string"),
    }
}

fn cmd_drop(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return reply.put_error(
        @intFromEnum(ErrorCode.invalid_argument),
        "InvalidArgument",
        "drop requires $db",
    );
    const coll_name = msg.body.get("drop") orelse return reply.put_error(
        @intFromEnum(ErrorCode.bad_value),
        "BadValue",
        "drop requires a collection name",
    );
    switch (coll_name) {
        .string => |s| {
            const dropped = try ctx.engine.drop_collection(db_name, s);
            if (!dropped) {
                return reply.put_error(@intFromEnum(ErrorCode.namespace_not_found), "NamespaceNotFound", "ns not found");
            }
            try reply.put_ok();
        },
        else => return reply.put_error(@intFromEnum(ErrorCode.bad_value), "BadValue", "collection name must be a string"),
    }
}

fn cmd_drop_database(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return reply.put_error(
        @intFromEnum(ErrorCode.invalid_argument),
        "InvalidArgument",
        "dropDatabase requires $db",
    );
    _ = try ctx.engine.drop_database(db_name);
    try reply.put("dropped", .{ .string = try reply.arena_alloc().dupe(u8, db_name) });
    try reply.put_ok();
}

// ---------------------------------------------------------------------------
// CRUD
// ---------------------------------------------------------------------------

fn cmd_insert(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "insert requires $db");
    const coll_name = str_arg(msg.body.get("insert")) orelse return bad_value(reply, "insert requires a collection name");

    var docs: []const bson.Document = &.{};
    for (msg.seqs) |seq| {
        if (std.mem.eql(u8, seq.name, "documents")) docs = seq.docs;
    }
    if (docs.len == 0) {
        const d = msg.body.get("documents") orelse return bad_value(reply, "insert requires documents");
        switch (d) {
            .array => |arr| {
                const parsed = try reply.arena_alloc().alloc(bson.Document, arr.len);
                for (arr, 0..) |item, i| {
                    parsed[i] = switch (item) {
                        .doc => |pairs| bson.Document{ .arena = undefined, .pairs = pairs },
                        else => return bad_value(reply, "documents must be documents"),
                    };
                }
                docs = parsed;
            },
            else => return bad_value(reply, "documents must be an array"),
        }
    }

    var inserted: i64 = 0;
    var write_errors: std.ArrayListUnmanaged(bson.Value) = .empty;
    defer write_errors.deinit(reply.arena_alloc());

    for (docs, 0..) |*doc, i| {
        if (ctx.engine.insert(db_name, coll_name, doc, ctx.oid_gen)) |_| {
            inserted += 1;
        } else |err| {
            switch (err) {
                error.DuplicateKey => {
                    const e = try reply.arena_alloc().alloc(bson.Pair, 3);
                    e[0] = .{ .key = try reply.arena_alloc().dupe(u8, "index"), .value = .{ .int32 = @intCast(i) } };
                    e[1] = .{ .key = try reply.arena_alloc().dupe(u8, "code"), .value = .{ .int32 = @intFromEnum(ErrorCode.duplicate_key) } };
                    const id = doc.get("_id") orelse bson.Value.null;
                    const key = try serialize_value_compact(reply, id);
                    const msg_text = try std.fmt.allocPrint(reply.arena_alloc(), "E11000 duplicate key error collection: {s}.{s} index: _id_ dup key: {s}", .{ db_name, coll_name, key });
                    e[2] = .{ .key = try reply.arena_alloc().dupe(u8, "errmsg"), .value = .{ .string = msg_text } };
                    try write_errors.append(reply.arena_alloc(), .{ .doc = e });
                },
                else => return err,
            }
        }
    }

    try reply.put("n", .{ .int32 = @intCast(inserted) });
    if (write_errors.items.len > 0) {
        // Copy into the reply arena: write_errors is freed when this command
        // returns, before the reply is serialized.
        const arr = try reply.arena_alloc().alloc(bson.Value, write_errors.items.len);
        @memcpy(arr, write_errors.items);
        try reply.put("writeErrors", .{ .array = arr });
    }
    try reply.put_ok();
}

fn cmd_find(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "find requires $db");
    const coll_name = str_arg(msg.body.get("find")) orelse return bad_value(reply, "find requires a collection name");

    const filter = doc_arg(msg.body.get("filter")) orelse return bad_value(reply, "filter must be a document");
    const filter_doc = bson.Document{ .arena = undefined, .pairs = filter };

    const sort_keys = try parse_sort_keys(reply, msg.body.get("sort"));
    const proj_pairs = doc_arg(msg.body.get("projection"));
    const skip: u64 = int_arg(msg.body.get("skip")) orelse 0;
    const limit_raw: i64 = switch (msg.body.get("limit") orelse bson.Value{ .int32 = 0 }) {
        .int32 => |i| i,
        .int64 => |i| i,
        else => 0,
    };
    const limit: usize = if (limit_raw < 0) @intCast(-limit_raw) else @intCast(limit_raw);

    var matched: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    defer matched.deinit(ctx.gpa);

    if (ctx.engine.get_collection(db_name, coll_name)) |coll| {
        var it = coll.docs.iterator();
        while (it.next()) |entry| {
            if (try query.matches(ctx.gpa, &filter_doc, entry.value_ptr.*)) {
                try matched.append(ctx.gpa, entry.value_ptr.*);
            }
        }
    }

    if (sort_keys.len > 0) {
        try query.sort_docs(ctx.gpa, reply.arena_alloc(), matched.items, sort_keys);
    }
    if (skip < matched.items.len) {
        const start = matched.items[skip..];
        const end = if (limit > 0 and limit < start.len) start[0..limit] else start;
        try emit_docs(reply, db_name, coll_name, proj_pairs, end);
    } else {
        try emit_docs(reply, db_name, coll_name, proj_pairs, &.{});
    }
    try reply.put_ok();
}

fn emit_docs(reply: *wire.Reply, db_name: []const u8, coll_name: []const u8, proj_pairs: ?[]const bson.Pair, docs: []const *const bson.Document) !void {
    const values = try reply.arena_alloc().alloc(bson.Value, docs.len);
    for (docs, 0..) |d, i| {
        values[i] = try project_doc(reply, d, proj_pairs);
    }
    try reply.put("cursor", .{ .doc = try cursor_doc(reply, 0, try format_namespace(reply, db_name, coll_name), values) });
}

/// Project a stored doc (or deep-copy it) into the reply arena.
fn project_doc(reply: *wire.Reply, doc: *const bson.Document, proj_pairs: ?[]const bson.Pair) !bson.Value {
    if (proj_pairs) |pp| {
        var out: std.ArrayListUnmanaged(bson.Pair) = .empty;
        errdefer out.deinit(reply.arena_alloc());
        try query.project(reply.arena_alloc(), doc, &.{ .arena = undefined, .pairs = pp }, &out);
        return .{ .doc = out.items };
    }
    return .{ .doc = try bson.copy_pairs(reply.arena_alloc(), doc.pairs) };
}

fn cmd_update(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "update requires $db");
    const coll_name = str_arg(msg.body.get("update")) orelse return bad_value(reply, "update requires a collection name");

    var specs: []const bson.Document = &.{};
    for (msg.seqs) |seq| {
        if (std.mem.eql(u8, seq.name, "updates")) specs = seq.docs;
    }
    if (specs.len == 0) {
        const d = msg.body.get("updates") orelse return bad_value(reply, "update requires updates");
        const arr = switch (d) {
            .array => |a| a,
            else => return bad_value(reply, "updates must be an array"),
        };
        const parsed = try reply.arena_alloc().alloc(bson.Document, arr.len);
        for (arr, 0..) |item, i| {
            parsed[i] = switch (item) {
                .doc => |pairs| bson.Document{ .arena = undefined, .pairs = pairs },
                else => return bad_value(reply, "updates must be documents"),
            };
        }
        specs = parsed;
    }

    var n_matched: i64 = 0;
    var n_modified: i64 = 0;
    var upserted: std.ArrayListUnmanaged(bson.Pair) = .empty;
    defer upserted.deinit(reply.arena_alloc());

    for (specs, 0..) |*spec, si| {
        const q = doc_arg(spec.get("q")) orelse return bad_value(reply, "update spec requires q");
        const u_doc = doc_arg(spec.get("u")) orelse return bad_value(reply, "update spec requires u");
        const multi = bool_arg(spec.get("multi")) orelse false;
        const upsert = bool_arg(spec.get("upsert")) orelse false;

        var matched: std.ArrayListUnmanaged(*bson.Document) = .empty;
        defer matched.deinit(ctx.gpa);
        if (ctx.engine.get_collection(db_name, coll_name)) |coll| {
            var it = coll.docs.iterator();
            while (it.next()) |entry| {
                if (try query.matches(ctx.gpa, &.{ .arena = undefined, .pairs = q }, entry.value_ptr.*)) {
                    try matched.append(ctx.gpa, entry.value_ptr.*);
                    if (!multi) break;
                }
            }
        }

        if (matched.items.len == 0) {
            if (upsert) {
                const new_doc = try build_upsert_doc(ctx, reply, q, u_doc);
                ctx.engine.insert(db_name, coll_name, new_doc, ctx.oid_gen) catch |err| switch (err) {
                    error.DuplicateKey => return duplicate_key_error(reply, db_name, coll_name, new_doc),
                    else => return err,
                };
                const id = new_doc.get("_id") orelse bson.Value.null;
                const u = try reply.arena_alloc().alloc(bson.Pair, 2);
                u[0] = .{ .key = try reply.arena_alloc().dupe(u8, "index"), .value = .{ .int32 = @intCast(si) } };
                u[1] = .{ .key = try reply.arena_alloc().dupe(u8, "_id"), .value = try bson.copy_value(reply.arena_alloc(), id) };
                try upserted.append(reply.arena_alloc(), .{ .key = "u", .value = .{ .doc = u } });
                n_matched += 1;
            }
            continue;
        }

        n_matched += @intCast(matched.items.len);
        for (matched.items) |doc| {
            // Work on a copy: the log write must precede any visible change,
            // and a rejected update must not corrupt the stored document.
            const copy = try clone_doc(ctx, reply, doc);
            update.apply(copy, &.{ .arena = undefined, .pairs = u_doc }) catch |err| switch (err) {
                error.ImmutableId, error.InvalidUpdate => return bad_value(reply, "bad update"),
                else => return err,
            };
            try ctx.engine.replace(db_name, coll_name, copy, ctx.oid_gen);
            n_modified += 1;
        }
    }

    try reply.put("n", .{ .int32 = @intCast(n_matched) });
    try reply.put("nModified", .{ .int32 = @intCast(n_modified) });
    if (upserted.items.len > 0) {
        const arr = try reply.arena_alloc().alloc(bson.Value, upserted.items.len);
        for (upserted.items, 0..) |u, i| arr[i] = u.value;
        try reply.put("upserted", .{ .array = arr });
    }
    try reply.put_ok();
}

fn cmd_delete(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "delete requires $db");
    const coll_name = str_arg(msg.body.get("delete")) orelse return bad_value(reply, "delete requires a collection name");

    var specs: []const bson.Document = &.{};
    for (msg.seqs) |seq| {
        if (std.mem.eql(u8, seq.name, "deletes")) specs = seq.docs;
    }
    if (specs.len == 0) {
        const d = msg.body.get("deletes") orelse return bad_value(reply, "delete requires deletes");
        const arr = switch (d) {
            .array => |a| a,
            else => return bad_value(reply, "deletes must be an array"),
        };
        const parsed = try reply.arena_alloc().alloc(bson.Document, arr.len);
        for (arr, 0..) |item, i| {
            parsed[i] = switch (item) {
                .doc => |pairs| bson.Document{ .arena = undefined, .pairs = pairs },
                else => return bad_value(reply, "deletes must be documents"),
            };
        }
        specs = parsed;
    }

    var n_deleted: i64 = 0;
    for (specs) |*spec| {
        const q = doc_arg(spec.get("q")) orelse return bad_value(reply, "delete spec requires q");
        const limit: i64 = switch (spec.get("limit") orelse bson.Value{ .int32 = 1 }) {
            .int32 => |i| i,
            .int64 => |i| i,
            else => 1,
        };
        if (ctx.engine.get_collection(db_name, coll_name)) |coll| {
            var to_remove: std.ArrayListUnmanaged([]const u8) = .empty;
            defer {
                for (to_remove.items) |k| ctx.gpa.free(k);
                to_remove.deinit(ctx.gpa);
            }
            var it = coll.docs.iterator();
            while (it.next()) |entry| {
                if (try query.matches(ctx.gpa, &.{ .arena = undefined, .pairs = q }, entry.value_ptr.*)) {
                    try to_remove.append(ctx.gpa, try ctx.gpa.dupe(u8, entry.key_ptr.*));
                    if (limit == 1) break;
                }
            }
            for (to_remove.items) |key| {
                if (try ctx.engine.remove(db_name, coll_name, key)) n_deleted += 1;
            }
        }
    }

    try reply.put("n", .{ .int32 = @intCast(n_deleted) });
    try reply.put_ok();
}

fn cmd_find_and_modify(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "findAndModify requires $db");
    const coll_name = str_arg(msg.body.get("findAndModify")) orelse return bad_value(reply, "findAndModify requires a collection name");

    const q = doc_arg(msg.body.get("query")) orelse &.{};
    const sort_keys = try parse_sort_keys(reply, msg.body.get("sort"));
    const remove = bool_arg(msg.body.get("remove")) orelse false;
    const do_update = msg.body.get("update") != null;
    const upsert = bool_arg(msg.body.get("upsert")) orelse false;
    const ret_new = bool_arg(msg.body.get("new")) orelse false;
    const proj_pairs = doc_arg(msg.body.get("fields"));

    if (remove and do_update) return bad_value(reply, "remove and update are mutually exclusive");
    if (!remove and !do_update) return bad_value(reply, "must specify update or remove");

    var matched: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    defer matched.deinit(ctx.gpa);
    if (ctx.engine.get_collection(db_name, coll_name)) |coll| {
        var it = coll.docs.iterator();
        while (it.next()) |entry| {
            if (try query.matches(ctx.gpa, &.{ .arena = undefined, .pairs = q }, entry.value_ptr.*)) {
                try matched.append(ctx.gpa, entry.value_ptr.*);
            }
        }
    }
    if (sort_keys.len > 0) {
        try query.sort_docs(ctx.gpa, reply.arena_alloc(), matched.items, sort_keys);
    }

    var leo: std.ArrayListUnmanaged(bson.Pair) = .empty;
    defer leo.deinit(reply.arena_alloc());

    if (matched.items.len == 0 and do_update and upsert) {
        const u_doc = doc_arg(msg.body.get("update")) orelse return bad_value(reply, "update must be a document");
        const new_doc = try build_upsert_doc(ctx, reply, q, u_doc);
        ctx.engine.insert(db_name, coll_name, new_doc, ctx.oid_gen) catch |err| switch (err) {
            error.DuplicateKey => return duplicate_key_error(reply, db_name, coll_name, new_doc),
            else => return err,
        };
        try leo.append(reply.arena_alloc(), .{ .key = "n", .value = .{ .int32 = 1 } });
        try leo.append(reply.arena_alloc(), .{ .key = "updatedExisting", .value = .{ .bool = false } });
        try leo.append(reply.arena_alloc(), .{ .key = "upserted", .value = try bson.copy_value(reply.arena_alloc(), new_doc.get("_id") orelse bson.Value.null) });
        if (ret_new) {
            try reply.put("value", try project_doc(reply, new_doc, proj_pairs));
        } else {
            try reply.put("value", .null);
        }
        try reply.put("lastErrorObject", .{ .doc = try leo.toOwnedSlice(reply.arena_alloc()) });
        try reply.put_ok();
        return;
    }

    const target = if (matched.items.len > 0) matched.items[0] else null;
    if (target != null and remove) {
        const id_key = try bson.serialize_value(ctx.gpa, target.?.get("_id") orelse unreachable);
        defer ctx.gpa.free(id_key);
        try leo.append(reply.arena_alloc(), .{ .key = "n", .value = .{ .int32 = 1 } });
        try leo.append(reply.arena_alloc(), .{ .key = "updatedExisting", .value = .{ .bool = false } });
        try reply.put("value", try project_doc(reply, target.?, proj_pairs));
        _ = try ctx.engine.remove(db_name, coll_name, id_key);
        try reply.put("lastErrorObject", .{ .doc = try leo.toOwnedSlice(reply.arena_alloc()) });
        try reply.put_ok();
        return;
    }

    if (target != null and do_update) {
        const u_doc = doc_arg(msg.body.get("update")) orelse return bad_value(reply, "update must be a document");
        const before = try bson.copy_pairs(reply.arena_alloc(), target.?.pairs);
        const copy = try clone_doc(ctx, reply, target.?);
        update.apply(copy, &.{ .arena = undefined, .pairs = u_doc }) catch |err| switch (err) {
            error.ImmutableId, error.InvalidUpdate => return bad_value(reply, "bad update"),
            else => return err,
        };
        try ctx.engine.replace(db_name, coll_name, copy, ctx.oid_gen);
        try leo.append(reply.arena_alloc(), .{ .key = "n", .value = .{ .int32 = 1 } });
        try leo.append(reply.arena_alloc(), .{ .key = "updatedExisting", .value = .{ .bool = true } });
        if (ret_new) {
            try reply.put("value", try project_doc(reply, copy, proj_pairs));
        } else {
            try reply.put("value", .{ .doc = before });
        }
        try reply.put("lastErrorObject", .{ .doc = try leo.toOwnedSlice(reply.arena_alloc()) });
        try reply.put_ok();
        return;
    }

    // No match and no upsert
    try leo.append(reply.arena_alloc(), .{ .key = "n", .value = .{ .int32 = 0 } });
    try leo.append(reply.arena_alloc(), .{ .key = "updatedExisting", .value = .{ .bool = false } });
    try reply.put("value", .null);
    try reply.put("lastErrorObject", .{ .doc = try leo.toOwnedSlice(reply.arena_alloc()) });
    try reply.put_ok();
}

fn cmd_count(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "count requires $db");
    const coll_name = str_arg(msg.body.get("count")) orelse return bad_value(reply, "count requires a collection name");
    const q = doc_arg(msg.body.get("query")) orelse &.{};

    var n: i64 = 0;
    if (ctx.engine.get_collection(db_name, coll_name)) |coll| {
        var it = coll.docs.iterator();
        while (it.next()) |entry| {
            if (try query.matches(ctx.gpa, &.{ .arena = undefined, .pairs = q }, entry.value_ptr.*)) n += 1;
        }
    }
    try reply.put("n", .{ .int32 = @intCast(n) });
    try reply.put_ok();
}

fn cmd_aggregate(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !void {
    const db_name = msg.db_name() orelse return invalid_arg(reply, "aggregate requires $db");
    const coll_name = str_arg(msg.body.get("aggregate")) orelse return bad_value(reply, "aggregate requires a collection name");

    const pipeline_value = msg.body.get("pipeline") orelse return bad_value(reply, "aggregate requires pipeline");
    const stages = switch (pipeline_value) {
        .array => |a| a,
        else => return bad_value(reply, "pipeline must be an array"),
    };

    // The pipeline operates on a stream of documents; each stage transforms
    // the current window [start, end) of `stream`, and $group replaces the
    // stream entirely (so $sort/$limit after it apply to the groups).
    var stream: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    defer stream.deinit(ctx.gpa);
    if (ctx.engine.get_collection(db_name, coll_name)) |coll| {
        var it = coll.docs.iterator();
        while (it.next()) |entry| try stream.append(ctx.gpa, entry.value_ptr.*);
    }

    var start: usize = 0;
    var end: usize = stream.items.len;
    var count_stage: ?[]const u8 = null;
    var proj_pairs: ?[]const bson.Pair = null;

    for (stages) |stage_v| {
        const stage = switch (stage_v) {
            .doc => |pairs| pairs,
            else => return bad_value(reply, "pipeline stages must be documents"),
        };
        if (stage.len == 0) continue;
        const stage_name = stage[0].key;
        if (std.mem.eql(u8, stage_name, "$match")) {
            const filter = doc_arg(stage[0].value) orelse return bad_value(reply, "$match requires a document");
            var kept: std.ArrayListUnmanaged(*const bson.Document) = .empty;
            defer kept.deinit(ctx.gpa);
            for (stream.items[start..end]) |d| {
                if (try query.matches(ctx.gpa, &.{ .arena = undefined, .pairs = filter }, d)) {
                    try kept.append(ctx.gpa, d);
                }
            }
            stream.deinit(ctx.gpa);
            stream = kept;
            kept = .empty;
            start = 0;
            end = stream.items.len;
        } else if (std.mem.eql(u8, stage_name, "$sort")) {
            const keys = try parse_sort_keys(reply, stage[0].value);
            if (keys.len > 0) {
                try query.sort_docs(ctx.gpa, reply.arena_alloc(), stream.items[start..end], keys);
            }
        } else if (std.mem.eql(u8, stage_name, "$skip")) {
            const n: usize = switch (stage[0].value) {
                .int32 => |i| @intCast(@max(0, i)),
                .int64 => |i| @intCast(@max(0, i)),
                else => return bad_value(reply, "$skip requires a number"),
            };
            start = @min(start + n, end);
        } else if (std.mem.eql(u8, stage_name, "$limit")) {
            const n: usize = switch (stage[0].value) {
                .int32 => |i| @intCast(@max(0, i)),
                .int64 => |i| @intCast(@max(0, i)),
                else => return bad_value(reply, "$limit requires a number"),
            };
            end = @min(end, start + n);
        } else if (std.mem.eql(u8, stage_name, "$project")) {
            proj_pairs = doc_arg(stage[0].value);
        } else if (std.mem.eql(u8, stage_name, "$group")) {
            const gp = doc_arg(stage[0].value) orelse return bad_value(reply, "$group requires a document");
            const grouped_opt = try run_group(ctx, reply, gp, stream.items[start..end]);
            const grouped = grouped_opt orelse return;
            // Group results replace the stream: later stages see groups.
            stream.deinit(ctx.gpa);
            stream = grouped;
            start = 0;
            end = stream.items.len;
        } else if (std.mem.eql(u8, stage_name, "$count")) {
            count_stage = switch (stage[0].value) {
                .string => |s| s,
                else => return bad_value(reply, "$count requires a string"),
            };
        } else {
            const msg_text = try std.fmt.allocPrint(reply.arena_alloc(), "Unrecognized pipeline stage name: '{s}'", .{stage_name});
            return reply.put_error(@intFromEnum(ErrorCode.invalid_pipeline_operator), "InvalidPipelineOperator", msg_text);
        }
    }

    const slice = stream.items[start..end];

    if (count_stage) |name| {
        const c = try reply.arena_alloc().alloc(bson.Pair, 1);
        c[0] = .{ .key = try reply.arena_alloc().dupe(u8, name), .value = .{ .int32 = @intCast(slice.len) } };
        const values = try reply.arena_alloc().alloc(bson.Value, 1);
        values[0] = .{ .doc = c };
        try reply.put("cursor", .{ .doc = try cursor_doc(reply, 0, try format_namespace(reply, db_name, coll_name), values) });
    } else {
        try emit_docs(reply, db_name, coll_name, proj_pairs, slice);
    }
    try reply.put_ok();
}

/// Minimal $group: supports `_id` of null/literal/"$field" and `$sum`
/// accumulators (constant or "$field").
fn run_group(ctx: *Context, reply: *wire.Reply, group_pairs: []const bson.Pair, docs: []const *const bson.Document) !?std.ArrayListUnmanaged(*const bson.Document) {
    const arena = reply.arena_alloc();
    const id_expr = bson.get_pair(group_pairs, "_id") orelse {
        try bad_value(reply, "$group requires _id");
        return null;
    };

    var accs: std.ArrayListUnmanaged([]const bson.Pair) = .empty;
    defer accs.deinit(arena);
    for (group_pairs) |p| {
        if (std.mem.eql(u8, p.key, "_id")) continue;
        try accs.append(arena, &.{.{ .key = p.key, .value = p.value }});
    }

    const Group = struct {
        id_value: bson.Value,
        sums: []f64,
    };
    var groups: std.StringHashMapUnmanaged(Group) = .empty;
    defer groups.deinit(ctx.gpa);
    // StringHashMapUnmanaged does not copy keys; keep them alive until done.
    var keys_owned: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (keys_owned.items) |k| ctx.gpa.free(k);
        keys_owned.deinit(ctx.gpa);
    }

    for (docs) |doc| {
        const id_value: bson.Value = switch (id_expr) {
            .null => .null,
            else => switch (id_expr) {
                .string => |s| if (s.len > 0 and s[0] == '$') query_path_value(doc, s[1..]) orelse .null else id_expr,
                else => id_expr,
            },
        };
        var id_key_buf: std.ArrayListUnmanaged(u8) = .empty;
        defer id_key_buf.deinit(ctx.gpa);
        try bson.write_value(id_value, ctx.gpa, &id_key_buf);
        const key = try ctx.gpa.dupe(u8, id_key_buf.items);
        try keys_owned.append(ctx.gpa, key);

        const gop = try groups.getOrPut(ctx.gpa, key);
        if (!gop.found_existing) {
            const sums = try ctx.gpa.alloc(f64, accs.items.len);
            @memset(sums, 0);
            gop.value_ptr.* = .{ .id_value = id_value, .sums = sums };
        }
        for (accs.items, 0..) |acc, i| {
            var expr = acc[0].value;
            // Unwrap {$sum: <expr>} accumulator documents.
            if (expr == .doc) {
                if (bson.get_pair(expr.doc, "$sum")) |inner| {
                    expr = inner;
                } else continue;
            }
            const term: f64 = switch (expr) {
                .int32 => |n| @floatFromInt(n),
                .int64 => |n| @floatFromInt(n),
                .double => |n| n,
                .string => |s| if (s.len > 0 and s[0] == '$')
                    switch (query_path_value(doc, s[1..]) orelse .null) {
                        .int32 => |n| @floatFromInt(n),
                        .int64 => |n| @floatFromInt(n),
                        .double => |n| n,
                        else => 0,
                    }
                else
                    0,
                else => 0,
            };
            gop.value_ptr.sums[i] += term;
        }
    }

    var out: std.ArrayListUnmanaged(*const bson.Document) = .empty;
    errdefer out.deinit(ctx.gpa);
    var it = groups.iterator();
    // free sum arrays
    defer {
        var git = groups.iterator();
        while (git.next()) |e| ctx.gpa.free(e.value_ptr.sums);
    }
    while (it.next()) |entry| {
        const npairs = 1 + accs.items.len;
        const pairs = try arena.alloc(bson.Pair, npairs);
        pairs[0] = .{ .key = try arena.dupe(u8, "_id"), .value = try bson.copy_value(arena, entry.value_ptr.id_value) };
        for (accs.items, 0..) |acc, i| {
            const sum: f64 = entry.value_ptr.sums[i];
            const sum_value: bson.Value = if (sum == @floor(sum) and sum <= 2_147_483_647 and sum >= -2_147_483_648)
                .{ .int32 = @intFromFloat(sum) }
            else
                .{ .double = sum };
            pairs[1 + i] = .{ .key = try arena.dupe(u8, acc[0].key), .value = sum_value };
        }
        const doc = try arena.create(bson.Document);
        doc.* = bson.Document{ .arena = undefined, .pairs = pairs };
        try out.append(ctx.gpa, doc);
    }
    return out;
}

/// Resolve a simple "$field" path expression inside a document.
fn query_path_value(doc: *const bson.Document, path: []const u8) ?bson.Value {
    var cur: bson.Value = undefined;
    var it = std.mem.splitScalar(u8, path, '.');
    const first = it.next() orelse return null;
    cur = bson.get_pair(doc.pairs, first) orelse return null;
    while (it.next()) |seg| {
        cur = switch (cur) {
            .doc => |pairs| bson.get_pair(pairs, seg) orelse return null,
            else => return null,
        };
    }
    return cur;
}

fn cmd_get_more(reply: *wire.Reply) !void {
    try reply.put("cursor", .{ .doc = &.{
        .{ .key = "id", .value = .{ .int64 = 0 } },
        .{ .key = "ns", .value = .{ .string = "test.$cmd" } },
        .{ .key = "nextBatch", .value = .{ .array = &.{} } },
    } });
    try reply.put_ok();
}

fn cmd_kill_cursors(reply: *wire.Reply) !void {
    try reply.put("cursorsKilled", .{ .array = &.{} });
    try reply.put("cursorsNotFound", .{ .array = &.{} });
    try reply.put("cursorsAlive", .{ .array = &.{} });
    try reply.put_ok();
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Deep-copy a stored document into the reply arena so updates can be
/// applied off the live doc.
fn clone_doc(ctx: *Context, reply: *wire.Reply, doc: *const bson.Document) !*bson.Document {
    var buf: std.ArrayListUnmanaged(u8) = .empty;
    defer buf.deinit(ctx.gpa);
    try doc.to_bytes(ctx.gpa, &buf);
    const owned = try reply.arena_alloc().create(bson.Document);
    owned.* = try bson.Document.parse(reply.arena_alloc(), buf.items);
    return owned;
}

/// Build the document for an upsert: equality fields from the filter, then
/// the update operators applied. Owned by the reply arena.
fn build_upsert_doc(ctx: *Context, reply: *wire.Reply, q: []const bson.Pair, u_doc: []const bson.Pair) !*bson.Document {
    _ = ctx;
    const arena = reply.arena_alloc();
    var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
    defer pairs.deinit(arena);
    for (q) |p| {
        const is_operator = p.key.len > 0 and p.key[0] == '$';
        const is_embedded_operator = p.value == .doc and doc_all_operators(p.value.doc);
        if (!is_operator and !is_embedded_operator) {
            try pairs.append(arena, .{ .key = try arena.dupe(u8, p.key), .value = try bson.copy_value(arena, p.value) });
        }
    }
    const owned = try arena.create(bson.Document);
    owned.* = bson.Document{ .arena = std.heap.ArenaAllocator.init(arena), .pairs = try pairs.toOwnedSlice(arena) };
    // Apply update operators to build the final doc; _id handled by insert.
    update.apply(owned, &.{ .arena = undefined, .pairs = u_doc }) catch |err| switch (err) {
        error.ImmutableId, error.InvalidUpdate => return error.InvalidUpdate,
        else => return err,
    };
    _ = ctx;
    return owned;
}

fn doc_all_operators(pairs: []const bson.Pair) bool {
    if (pairs.len == 0) return false;
    for (pairs) |p| {
        if (p.key.len == 0 or p.key[0] != '$') return false;
    }
    return true;
}

fn parse_sort_keys(reply: *wire.Reply, value: ?bson.Value) ![]const query.SortKey {
    const pairs = doc_arg(value) orelse return &.{};
    const out = try reply.arena_alloc().alloc(query.SortKey, pairs.len);
    for (pairs, 0..) |p, i| {
        const descending = switch (p.value) {
            .int32 => |n| n < 0,
            .int64 => |n| n < 0,
            .double => |n| n < 0,
            .string => |s| std.mem.eql(u8, s, "desc"),
            else => false,
        };
        out[i] = .{
            .path = try reply.arena_alloc().dupe(u8, p.key),
            .descending = descending,
        };
    }
    return out;
}

fn doc_arg(v: ?bson.Value) ?[]const bson.Pair {
    return switch (v orelse return null) {
        .doc => |pairs| pairs,
        else => null,
    };
}

fn str_arg(v: ?bson.Value) ?[]const u8 {
    return switch (v orelse return null) {
        .string => |s| s,
        else => null,
    };
}

fn bool_arg(v: ?bson.Value) ?bool {
    return switch (v orelse return null) {
        .bool => |b| b,
        .int32 => |i| i != 0,
        else => null,
    };
}

fn int_arg(v: ?bson.Value) ?u64 {
    return switch (v orelse return null) {
        .int32 => |i| if (i < 0) null else @intCast(i),
        .int64 => |i| if (i < 0) null else @intCast(i),
        .double => |d| if (d < 0) null else @intFromFloat(d),
        else => null,
    };
}

fn invalid_arg(reply: *wire.Reply, msg: []const u8) !void {
    return reply.put_error(@intFromEnum(ErrorCode.invalid_argument), "InvalidArgument", msg);
}

fn bad_value(reply: *wire.Reply, msg: []const u8) !void {
    return reply.put_error(@intFromEnum(ErrorCode.bad_value), "BadValue", msg);
}

fn duplicate_key_error(reply: *wire.Reply, db_name: []const u8, coll_name: []const u8, doc: *const bson.Document) !void {
    const id = doc.get("_id") orelse bson.Value.null;
    const key = try serialize_value_compact(reply, id);
    const msg_text = try std.fmt.allocPrint(reply.arena_alloc(), "E11000 duplicate key error collection: {s}.{s} index: _id_ dup key: {s}", .{ db_name, coll_name, key });
    return reply.put_error(@intFromEnum(ErrorCode.duplicate_key), "DuplicateKey", msg_text);
}

/// Compact extended-JSON-ish rendering of a value for error messages.
fn serialize_value_compact(reply: *wire.Reply, v: bson.Value) ![]const u8 {
    const arena = reply.arena_alloc();
    return switch (v) {
        .int32 => |i| try std.fmt.allocPrint(arena, "{d}", .{i}),
        .int64 => |i| try std.fmt.allocPrint(arena, "{d}", .{i}),
        .double => |d| try std.fmt.allocPrint(arena, "{d}", .{d}),
        .string => |s| try std.fmt.allocPrint(arena, "'{s}'", .{s}),
        .bool => |b| try std.fmt.allocPrint(arena, "{}", .{b}),
        .object_id => |oid| blk: {
            const hex = std.fmt.bytesToHex(oid[0..], .lower);
            break :blk try std.fmt.allocPrint(arena, "ObjectId('{s}')", .{hex});
        },
        else => "{ ... }",
    };
}

/// Build a { id: 0, ns: "...", firstBatch: [...] } cursor document.
pub fn cursor_doc(reply: *wire.Reply, cursor_id: i64, ns: []const u8, docs: []const bson.Value) ![]const bson.Pair {
    const c = try reply.arena_alloc().alloc(bson.Pair, 3);
    c[0] = .{ .key = try reply.arena_alloc().dupe(u8, "id"), .value = .{ .int64 = cursor_id } };
    c[1] = .{ .key = try reply.arena_alloc().dupe(u8, "ns"), .value = .{ .string = try reply.arena_alloc().dupe(u8, ns) } };
    c[2] = .{ .key = try reply.arena_alloc().dupe(u8, "firstBatch"), .value = .{ .array = docs } };
    return c;
}

fn format_namespace(reply: *wire.Reply, db_name: []const u8, coll_name: []const u8) ![]const u8 {
    return std.fmt.allocPrint(reply.arena_alloc(), "{s}.{s}", .{ db_name, coll_name });
}

fn int_array(reply: *wire.Reply, values: []const i32) ![]const bson.Value {
    const out = try reply.arena_alloc().alloc(bson.Value, values.len);
    for (values, 0..) |v, i| out[i] = .{ .int32 = v };
    return out;
}

fn str_array(reply: *wire.Reply, values: []const []const u8) ![]const bson.Value {
    const out = try reply.arena_alloc().alloc(bson.Value, values.len);
    for (values, 0..) |v, i| out[i] = .{ .string = try reply.arena_alloc().dupe(u8, v) };
    return out;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

test "ping and hello replies parse" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var gen = bson.ObjectIdGen.init(io);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/cmd.log", .{tmp.sub_path});
    defer testing.allocator.free(path);
    var engine = try db.Engine.open(testing.allocator, io, path);
    defer engine.deinit();
    var ctx = Context{
        .gpa = testing.allocator,
        .io = io,
        .oid_gen = &gen,
        .connection_id = 1,
        .client_desc = "127.0.0.1:0",
        .engine = &engine,
        .server_start = std.Io.Timestamp.now(io, .real),
    };

    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("ping", .null, &.{});
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 1.0), reply.pairs.items[0].value.double);

    var reply2 = wire.Reply.init(testing.allocator);
    defer reply2.deinit();
    var msg2 = try parse_fake_msg("hello", .null, &.{});
    defer msg2.deinit();
    try dispatch(&ctx, &msg2, &reply2);
    const ok = bson.get_pair(reply2.pairs.items, "ok").?;
    try testing.expectEqual(@as(f64, 1.0), ok.double);
    const primary = bson.get_pair(reply2.pairs.items, "isWritablePrimary").?;
    try testing.expect(primary.bool);
    try testing.expectEqual(@as(i32, 8), bson.get_pair(reply2.pairs.items, "maxWireVersion").?.int32);
}

test "unknown command gives CommandNotFound" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var gen = bson.ObjectIdGen.init(io);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/cmd.log", .{tmp.sub_path});
    defer testing.allocator.free(path);
    var engine = try db.Engine.open(testing.allocator, io, path);
    defer engine.deinit();
    var ctx = Context{
        .gpa = testing.allocator,
        .io = io,
        .oid_gen = &gen,
        .connection_id = 1,
        .client_desc = "127.0.0.1:0",
        .engine = &engine,
        .server_start = std.Io.Timestamp.now(io, .real),
    };
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("nonsenseCmd", .null, &.{});
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(f64, 0.0), bson.get_pair(reply.pairs.items, "ok").?.double);
    try testing.expectEqual(@as(i32, 59), bson.get_pair(reply.pairs.items, "code").?.int32);
    try testing.expectEqualStrings("CommandNotFound", bson.get_pair(reply.pairs.items, "codeName").?.string);
}

test "getParameter responds for featureCompatibilityVersion" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var gen = bson.ObjectIdGen.init(io);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/cmd.log", .{tmp.sub_path});
    defer testing.allocator.free(path);
    var engine = try db.Engine.open(testing.allocator, io, path);
    defer engine.deinit();
    var ctx = Context{
        .gpa = testing.allocator,
        .io = io,
        .oid_gen = &gen,
        .connection_id = 1,
        .client_desc = "127.0.0.1:0",
        .engine = &engine,
        .server_start = std.Io.Timestamp.now(io, .real),
    };
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var fcv_doc = try testing.allocator.alloc(bson.Pair, 1);
    defer testing.allocator.free(fcv_doc);
    fcv_doc[0] = .{ .key = "featureCompatibilityVersion", .value = .{ .int32 = 1 } };
    var msg = try parse_fake_msg("getParameter", .{ .doc = fcv_doc }, &.{});
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    const fcv = bson.get_pair(reply.pairs.items, "featureCompatibilityVersion").?;
    try testing.expectEqualStrings("4.4", fcv.doc[0].value.string);
}

test "insert counts only successful inserts" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var gen = bson.ObjectIdGen.init(io);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/cmd.log", .{tmp.sub_path});
    defer testing.allocator.free(path);
    var engine = try db.Engine.open(testing.allocator, io, path);
    defer engine.deinit();
    var ctx = Context{
        .gpa = testing.allocator,
        .io = io,
        .oid_gen = &gen,
        .connection_id = 1,
        .client_desc = "127.0.0.1:0",
        .engine = &engine,
        .server_start = std.Io.Timestamp.now(io, .real),
    };

    // documents: [{_id:1}, {_id:1} (dup), {_id:2}] → n: 2 + one writeError.
    const docs = [_]bson.Value{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }} },
        .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} },
    };
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    var msg = try parse_fake_msg("insert", .{ .string = "users" }, &.{
        .{ .key = "documents", .value = .{ .array = &docs } },
    });
    defer msg.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(@as(i64, 2), bson.get_pair(reply.pairs.items, "n").?.int32);
    const errors = bson.get_pair(reply.pairs.items, "writeErrors").?;
    try testing.expectEqual(@as(usize, 1), errors.array.len);
    const first = errors.array[0].doc[0];
    try testing.expectEqualStrings("index", first.key);
    try testing.expectEqual(@as(i64, 1), first.value.int32);
}

fn parse_fake_msg(name: []const u8, value: bson.Value, extra: []const bson.Pair) !wire.Message {
    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(testing.allocator);
    const pairs = try testing.allocator.alloc(bson.Pair, 2 + extra.len);
    defer testing.allocator.free(pairs);
    pairs[0] = .{ .key = name, .value = value };
    pairs[1] = .{ .key = "$db", .value = .{ .string = "test" } };
    @memcpy(pairs[2..], extra);
    try bson.write_doc(pairs, testing.allocator, &out);
    var msg: std.ArrayListUnmanaged(u8) = .empty;
    defer msg.deinit(testing.allocator);
    try msg.appendSlice(testing.allocator, &[_]u8{ 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0xDD, 0x07, 0, 0, 0, 0, 0, 0 });
    try msg.append(testing.allocator, 0x00);
    try msg.appendSlice(testing.allocator, out.items);
    std.mem.writeInt(u32, msg.items[0..4], @intCast(msg.items.len), .little);
    std.mem.writeInt(i32, msg.items[12..16], wire.op_code_msg, .little);
    return wire.Message.parse(testing.allocator, msg.items);
}

test "concurrent insert/find commands on a threaded Io" {
    // Exercises dispatch's lock classification end-to-end: writer fibers run
    // `insert` under the exclusive lock, reader fibers run `count`/`find`
    // under the shared lock. Every committed insert must be visible once all
    // writers finish, and no reader may observe more docs than can exist.
    var threaded: std.Io.Threaded = .init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var gen = bson.ObjectIdGen.init(io);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/conc.log", .{tmp.sub_path});
    defer testing.allocator.free(path);
    var engine = try db.Engine.open(testing.allocator, io, path);
    defer engine.deinit();
    const boot_ts = std.Io.Timestamp.now(io, .real);

    const writers = 4;
    const readers = 4;
    const per_writer: i32 = 150;
    const total: i32 = writers * per_writer;
    var next_id = std.atomic.Value(i32).init(1);
    var remaining = std.atomic.Value(usize).init(@intCast(total));

    const Worker = struct {
        fn writer(iow: std.Io, eng: *db.Engine, id_counter: *std.atomic.Value(i32), pending: *std.atomic.Value(usize), fiber_id: u32, total_writes: i32, start_ts: std.Io.Timestamp) error{Canceled}!void {
            var wgen = bson.ObjectIdGen.init(iow);
            var ctx = Context{
                .gpa = testing.allocator,
                .io = iow,
                .oid_gen = &wgen,
                .connection_id = fiber_id,
                .client_desc = "test",
                .engine = eng,
                .server_start = start_ts,
            };
            while (true) {
                const id = id_counter.fetchAdd(1, .monotonic);
                if (id > total_writes) return;
                const docs = [_]bson.Value{.{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = id } }} }};
                var msg = parse_fake_msg("insert", .{ .string = "users" }, &.{
                    .{ .key = "documents", .value = .{ .array = &docs } },
                }) catch return error.Canceled;
                defer msg.deinit();
                var reply = wire.Reply.init(testing.allocator);
                defer reply.deinit();
                dispatch(&ctx, &msg, &reply) catch return error.Canceled;
                _ = pending.fetchSub(1, .monotonic);
            }
        }

        fn reader(iow: std.Io, eng: *db.Engine, pending: *std.atomic.Value(usize), fiber_id: u32, total_writes: i32, start_ts: std.Io.Timestamp) error{Canceled}!void {
            var rgen = bson.ObjectIdGen.init(iow);
            var ctx = Context{
                .gpa = testing.allocator,
                .io = iow,
                .oid_gen = &rgen,
                .connection_id = fiber_id,
                .client_desc = "test",
                .engine = eng,
                .server_start = start_ts,
            };
            while (pending.load(.acquire) > 0) {
                var msg = parse_fake_msg("count", .{ .string = "users" }, &.{}) catch return error.Canceled;
                defer msg.deinit();
                var reply = wire.Reply.init(testing.allocator);
                defer reply.deinit();
                dispatch(&ctx, &msg, &reply) catch return error.Canceled;
                const n = bson.get_pair(reply.pairs.items, "n") orelse return error.Canceled;
                if (n.int32 > total_writes) return error.Canceled;
            }
        }
    };

    var group: std.Io.Group = .init;
    defer group.cancel(io);
    for (0..readers) |i| group.async(io, Worker.reader, .{ io, &engine, &remaining, @intCast(i + 1), total, boot_ts });
    for (0..writers) |i| group.async(io, Worker.writer, .{ io, &engine, &next_id, &remaining, @intCast(i + 1), total, boot_ts });
    try group.await(io);

    var ctx = Context{
        .gpa = testing.allocator,
        .io = io,
        .oid_gen = &gen,
        .connection_id = 0,
        .client_desc = "test",
        .engine = &engine,
        .server_start = boot_ts,
    };
    var msg = try parse_fake_msg("count", .{ .string = "users" }, &.{});
    defer msg.deinit();
    var reply = wire.Reply.init(testing.allocator);
    defer reply.deinit();
    try dispatch(&ctx, &msg, &reply);
    try testing.expectEqual(total, bson.get_pair(reply.pairs.items, "n").?.int32);
}
