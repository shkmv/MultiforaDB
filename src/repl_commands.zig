//! The replica-set surface of a cluster member: the commands a driver and an
//! operator send (`replSetInitiate`, `replSetGetStatus`, `replSetStepDown`, ...),
//! the `hello` fields that describe the topology, and the internal commands one
//! member sends another. The last group is refused to anything that has not
//! proved the cluster key on this connection (docs/P4_CLUSTER_DESIGN_REVIEW.md §4).
const std = @import("std");
const bson = @import("bson.zig");
const wire = @import("wire.zig");
const commands = @import("commands.zig");
const node_mod = @import("repl_node.zig");
const journal = @import("repl_journal.zig");
const meta = @import("repl_meta.zig");
const clock = @import("clock.zig");
const transfer = @import("repl_snapshot_transfer.zig");
const generation = @import("repl_snapshot_generation.zig");

const Context = commands.Context;
const Node = node_mod.Node;

pub const PeerAuth = struct {
    state: enum { none, challenged, authenticated } = .none,
    client_nonce: [meta.nonce_len]u8 = undefined,
    server_nonce: [meta.nonce_len]u8 = undefined,
};

/// Commands a cluster member answers without its Engine: before it is
/// initialized, while it rolls back, and for its peers whatever its state.
pub fn engine_free(name: []const u8) bool {
    const names = [_][]const u8{
        "hello",
        "isMaster",
        "ismaster",
        "ping",
        "buildInfo",
        "whatsmyuri",
        "getCmdLineOpts",
        "hostInfo",
        "replSetInitiate",
        "replSetGetStatus",
        "replSetGetConfig",
        "replSetStepDown",
        "replSetFreeze",
        "replSetReconfig",
        "mfPeerAuth",
        "mfReplVote",
        "mfReplAppend",
        "mfReplHeartbeat",
        "getParameter",
        "configureFailPoint",
        "mfReplSnapshotBegin",
        "mfReplSnapshotChunk",
        "mfReplSnapshotFinish",
        "mfReplSnapshotStatus",
    };
    for (names) |n| if (std.mem.eql(u8, n, name)) return true;
    return false;
}

fn peer_command(name: []const u8) bool {
    return std.mem.startsWith(u8, name, "mfRepl") or std.mem.eql(u8, name, "mfPeerAuth");
}

/// mongod's state-change codes. A driver marks the server unknown and
/// rediscovers the primary on any of them.
pub const not_writable_primary = 10107;
pub const not_primary_no_secondary_ok = 13435;
pub const not_primary_or_secondary = 13436;
pub const interrupted_due_to_repl_state_change = 11602;

pub fn put_not_writable(reply: *wire.Reply, retryable: bool) !void {
    try reply.put_error(not_writable_primary, "NotWritablePrimary", "not primary");
    if (retryable) try put_label(reply, "RetryableWriteError");
}

pub fn put_label(reply: *wire.Reply, label: []const u8) !void {
    const labels = try reply.arena_alloc().alloc(bson.Value, 1);
    labels[0] = .{ .string = label };
    try reply.put("errorLabels", .{ .array = labels });
}

/// The engine-free path of a cluster member's dispatch. Answers whether it
/// handled the command.
pub fn dispatch_engine_free(ctx: *Context, msg: *wire.Message, reply: *wire.Reply) !bool {
    const node = ctx.node.?;
    const name = msg.command_name();
    if (!engine_free(name)) return false;
    if (peer_command(name)) {
        try dispatch_peer(ctx, node, msg, reply, name);
        return true;
    }
    if (std.mem.eql(u8, name, "replSetInitiate")) {
        try cmd_initiate(ctx, node, msg, reply);
    } else if (std.mem.eql(u8, name, "replSetGetStatus")) {
        try cmd_status(ctx, node, reply);
    } else if (std.mem.eql(u8, name, "replSetGetConfig")) {
        try cmd_get_config(ctx, node, reply);
    } else if (std.mem.eql(u8, name, "replSetStepDown")) {
        try cmd_step_down(ctx, node, msg, reply);
    } else if (std.mem.eql(u8, name, "replSetFreeze")) {
        try cmd_freeze(ctx, node, msg, reply);
    } else if (std.mem.eql(u8, name, "replSetReconfig")) {
        try reply.put_error(
            115,
            "CommandNotSupported",
            "replSetReconfig is not supported: membership is fixed by replSetInitiate " ++
                "(docs/P4_CLUSTER_DESIGN_REVIEW.md §1)",
        );
    } else return false;
    return true;
}

/// Administration needs a user when `--auth` is on, except the first
/// `replSetInitiate` from this machine: the localhost exception, for the one
/// command a fresh set needs before it can be used.
fn admin_refused(ctx: *Context, reply: *wire.Reply, node: *Node) !bool {
    if (!ctx.auth_required or ctx.authenticated) return false;
    if (!node.initialized() and ctx.client_is_loopback) return false;
    try reply.put_error(13, "Unauthorized", "command requires authentication");
    return true;
}

fn cmd_initiate(ctx: *Context, node: *Node, msg: *wire.Message, reply: *wire.Reply) !void {
    if (try admin_refused(ctx, reply, node)) return;
    if (node.initialized()) {
        return reply.put_error(23, "AlreadyInitialized", "already initialized");
    }
    const arena = reply.arena_alloc();
    var bytes: std.ArrayListUnmanaged(u8) = .empty;
    switch (msg.body.get("replSetInitiate").?) {
        .doc => |d| try bson.write_doc(d, arena, &bytes),
        else => {
            // mongod's default: a set of this member alone.
            const member = [_]bson.Pair{
                .{ .key = "_id", .value = .{ .int32 = 0 } },
                .{ .key = "host", .value = .{ .string = node.options.me } },
            };
            const members = [_]bson.Value{.{ .doc = &member }};
            try bson.write_doc(&.{
                .{ .key = "_id", .value = .{ .string = node.options.set_name } },
                .{ .key = "version", .value = .{ .int32 = 1 } },
                .{ .key = "members", .value = .{ .array = &members } },
            }, arena, &bytes);
        },
    }
    var why: []const u8 = "";
    node.initiate(bytes.items, &why) catch |err| {
        if (err == error.InvalidReplicaSetConfig) {
            return reply.put_error(93, "InvalidReplicaSetConfig", if (why.len > 0) why else "invalid config");
        }
        const text = try std.fmt.allocPrint(arena, "replSetInitiate failed: {s}", .{@errorName(err)});
        return reply.put_error(8, "UnknownError", text);
    };
    try reply.put_ok();
}

fn timestamp_doc(arena: std.mem.Allocator, time: clock.Time, term: u64) !bson.Value {
    const pairs = try arena.alloc(bson.Pair, 2);
    pairs[0] = .{ .key = "ts", .value = .{ .timestamp = time } };
    pairs[1] = .{ .key = "t", .value = .{ .int64 = @intCast(term) } };
    return .{ .doc = pairs };
}

fn date_of(time: clock.Time) i64 {
    return @as(i64, clock.secs_of(time)) * 1000;
}

fn cmd_status(ctx: *Context, node: *Node, reply: *wire.Reply) !void {
    _ = ctx;
    const arena = reply.arena_alloc();
    const view = try node.view(arena);
    if (!view.initialized) {
        return reply.put_error(94, "NotYetInitialized", "no replset config has been received");
    }
    try reply.put("set", .{ .string = node.options.set_name });
    try reply.put("date", .{ .datetime = node_mod.now_ms(node.io) });
    try reply.put("myState", .{ .int32 = @backingInt(view.state) });
    try reply.put("term", .{ .int64 = @intCast(view.term) });
    try reply.put("heartbeatIntervalMillis", .{ .int64 = view.heartbeat_interval_ms });
    const majority: i32 = @intCast(view.members.len / 2 + 1);
    try reply.put("majorityVoteCount", .{ .int32 = majority });
    try reply.put("writeMajorityCount", .{ .int32 = majority });
    try reply.put("votingMembersCount", .{ .int32 = @intCast(view.members.len) });
    try reply.put("writableVotingMembersCount", .{ .int32 = @intCast(view.members.len) });
    const optimes = try arena.alloc(bson.Pair, 3);
    optimes[0] = .{ .key = "lastCommittedOpTime", .value = try timestamp_doc(arena, view.commit_time, view.term) };
    optimes[1] = .{ .key = "appliedOpTime", .value = try timestamp_doc(arena, view.applied_time, view.term) };
    optimes[2] = .{ .key = "durableOpTime", .value = try timestamp_doc(arena, view.applied_time, view.term) };
    try reply.put("optimes", .{ .doc = optimes });
    const members = try arena.alloc(bson.Value, view.members.len);
    for (view.members, members) |member, *out| {
        var fields: std.ArrayListUnmanaged(bson.Pair) = .empty;
        try fields.append(arena, .{ .key = "_id", .value = .{ .int32 = member.id } });
        try fields.append(arena, .{ .key = "name", .value = .{ .string = member.host } });
        try fields.append(arena, .{ .key = "health", .value = .{ .double = if (member.health) 1 else 0 } });
        try fields.append(arena, .{ .key = "state", .value = .{ .int32 = @backingInt(member.state) } });
        try fields.append(arena, .{ .key = "stateStr", .value = .{ .string = member.state.name() } });
        try fields.append(arena, .{ .key = "optime", .value = try timestamp_doc(arena, member.applied_time, view.term) });
        try fields.append(arena, .{ .key = "optimeDate", .value = .{ .datetime = date_of(member.applied_time) } });
        if (member.is_self) {
            try fields.append(arena, .{ .key = "self", .value = .{ .bool = true } });
        } else if (member.last_ack_ms != 0) {
            try fields.append(arena, .{ .key = "lastHeartbeat", .value = .{ .datetime = member.last_ack_ms } });
        }
        out.* = .{ .doc = fields.items };
    }
    try reply.put("members", .{ .array = members });
    try reply.put_ok();
}

fn cmd_get_config(ctx: *Context, node: *Node, reply: *wire.Reply) !void {
    _ = ctx;
    const arena = reply.arena_alloc();
    const view = try node.view(arena);
    if (!view.initialized) {
        return reply.put_error(94, "NotYetInitialized", "no replset config has been received");
    }
    const doc = try bson.Document.parse(arena, view.config_raw);
    var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
    try pairs.appendSlice(arena, doc.pairs);
    if (bson.get_pair(doc.pairs, "protocolVersion") == null) {
        try pairs.append(arena, .{ .key = "protocolVersion", .value = .{ .int64 = 1 } });
    }
    try pairs.append(arena, .{ .key = "term", .value = .{ .int64 = @intCast(view.term) } });
    try reply.put("config", .{ .doc = pairs.items });
    try reply.put_ok();
}

fn number_arg(value: ?bson.Value, default: i64) ?i64 {
    const v = value orelse return default;
    return switch (v) {
        .int32 => |n| n,
        .int64 => |n| n,
        .double => |d| if (d >= 0 and d < 1e12) @intFromFloat(d) else null,
        .bool => |b| if (b) 1 else 0,
        else => null,
    };
}

fn cmd_step_down(ctx: *Context, node: *Node, msg: *wire.Message, reply: *wire.Reply) !void {
    if (try admin_refused(ctx, reply, node)) return;
    const secs = number_arg(msg.body.get("replSetStepDown"), 60) orelse
        return reply.put_error(2, "BadValue", "replSetStepDown takes a number of seconds");
    const catch_up = number_arg(msg.body.get("secondaryCatchUpPeriodSecs"), @min(10, secs)) orelse
        return reply.put_error(2, "BadValue", "secondaryCatchUpPeriodSecs must be a number");
    if (catch_up > secs) {
        return reply.put_error(2, "BadValue", "stepdown period must be longer than secondaryCatchUpPeriodSecs");
    }
    const force = switch (msg.body.get("force") orelse bson.Value{ .bool = false }) {
        .bool => |b| b,
        else => false,
    };
    const secs_ms = std.math.mul(i64, secs, 1000) catch return seconds_out_of_range(reply);
    const catch_up_ms = std.math.mul(i64, catch_up, 1000) catch return seconds_out_of_range(reply);
    node.step_down(secs_ms, catch_up_ms, force) catch |err| switch (err) {
        error.NotWritablePrimary => return reply.put_error(
            not_writable_primary,
            "NotWritablePrimary",
            "not primary so can't step down",
        ),
        error.ExceededTimeLimit => return reply.put_error(
            262,
            "ExceededTimeLimit",
            "No electable secondaries caught up as of the end of the catch-up period",
        ),
    };
    try reply.put_ok();
}

/// A client's seconds that overflow as milliseconds. An unchecked multiply here
/// panicked in a safe build and was undefined behaviour in a fast one.
fn seconds_out_of_range(reply: *wire.Reply) !void {
    return reply.put_error(2, "BadValue", "the number of seconds is out of range");
}

fn cmd_freeze(ctx: *Context, node: *Node, msg: *wire.Message, reply: *wire.Reply) !void {
    if (try admin_refused(ctx, reply, node)) return;
    const secs = number_arg(msg.body.get("replSetFreeze"), 0) orelse
        return reply.put_error(2, "BadValue", "replSetFreeze takes a number of seconds");
    const secs_ms = std.math.mul(i64, secs, 1000) catch return seconds_out_of_range(reply);
    node.freeze(secs_ms) catch {
        return reply.put_error(95, "NotSecondary", "cannot freeze node when primary or running for election");
    };
    try reply.put_ok();
}

// ---------------------------------------------------------------------------
// hello
// ---------------------------------------------------------------------------

/// mongod's pv1 election id: `0x7fffffff` then the term, big-endian.
pub fn election_id(term: u64) [12]u8 {
    var id: [12]u8 = undefined;
    std.mem.writeInt(u32, id[0..4], 0x7fffffff, .big);
    std.mem.writeInt(u64, id[4..12], term, .big);
    return id;
}

pub fn put_hello_fields(ctx: *Context, reply: *wire.Reply) !void {
    const node = ctx.node.?;
    const arena = reply.arena_alloc();
    const view = try node.view(arena);
    const primary = view.state == .primary;
    try reply.put("isWritablePrimary", .{ .bool = primary });
    if (!view.initialized) {
        try reply.put("secondary", .{ .bool = false });
        try reply.put("info", .{ .string = "Does not have a valid replica set config" });
        try reply.put("isreplicaset", .{ .bool = true });
        return;
    }
    try reply.put("setName", .{ .string = node.options.set_name });
    try reply.put("setVersion", .{ .int32 = view.set_version });
    try reply.put("secondary", .{ .bool = view.state == .secondary });
    const hosts = try arena.alloc(bson.Value, view.members.len);
    for (view.members, hosts) |member, *out| out.* = .{ .string = member.host };
    try reply.put("hosts", .{ .array = hosts });
    if (view.primary) |p| try reply.put("primary", .{ .string = p });
    try reply.put("me", .{ .string = view.me });
    if (primary) try reply.put("electionId", .{ .object_id = election_id(view.term) });
    const last = try arena.alloc(bson.Pair, 4);
    last[0] = .{ .key = "opTime", .value = try timestamp_doc(arena, view.applied_time, view.term) };
    last[1] = .{ .key = "lastWriteDate", .value = .{ .datetime = date_of(view.applied_time) } };
    last[2] = .{ .key = "majorityOpTime", .value = try timestamp_doc(arena, view.commit_time, view.term) };
    last[3] = .{ .key = "majorityWriteDate", .value = .{ .datetime = date_of(view.commit_time) } };
    try reply.put("lastWrite", .{ .doc = last });
}

// No `topologyVersion`, for the reason `commands.add_server_info` records: its
// presence switches a driver to the streaming hello this server does not
// speak. Drivers poll instead, and rediscover a primary at once on any of the
// state-change codes above.

// ---------------------------------------------------------------------------
// Peer commands
// ---------------------------------------------------------------------------

fn dispatch_peer(ctx: *Context, node: *Node, msg: *wire.Message, reply: *wire.Reply, name: []const u8) !void {
    const set = switch (msg.body.get("setName") orelse bson.Value.null) {
        .string => |s| s,
        else => "",
    };
    if (std.mem.eql(u8, name, "mfPeerAuth")) return peer_auth(ctx, node, msg, reply);
    if (ctx.peer.state != .authenticated) {
        return reply.put_error(13, "Unauthorized", "internal replication commands require the cluster key");
    }
    if (!std.mem.eql(u8, set, node.options.set_name)) {
        return reply.put_error(93, "InvalidReplicaSetConfig", "replica set name mismatch");
    }
    if (std.mem.eql(u8, name, "mfReplVote")) return peer_vote(node, msg, reply);
    if (std.mem.eql(u8, name, "mfReplAppend")) return peer_append(node, msg, reply);
    if (std.mem.eql(u8, name, "mfReplHeartbeat")) return peer_heartbeat(node, msg, reply);
    if (std.mem.startsWith(u8, name, "mfReplSnapshot")) {
        return peer_snapshot(node, msg, reply, name);
    }
    return reply.put_error(59, "CommandNotFound", "no such internal command");
}

fn peer_auth(ctx: *Context, node: *Node, msg: *wire.Message, reply: *wire.Reply) !void {
    const step = number_arg(msg.body.get("mfPeerAuth"), 0) orelse 0;
    if (step == 1) {
        const set = switch (msg.body.get("setName") orelse bson.Value.null) {
            .string => |s| s,
            else => "",
        };
        if (!std.mem.eql(u8, set, node.options.set_name)) {
            ctx.peer.state = .none;
            return reply.put_error(18, "AuthenticationFailed", "replica set name mismatch");
        }
        const nonce = binary(msg.body, "nonce", meta.nonce_len) orelse {
            ctx.peer.state = .none;
            return reply.put_error(18, "AuthenticationFailed", "missing client nonce");
        };
        @memcpy(&ctx.peer.client_nonce, nonce);
        ctx.io.random(&ctx.peer.server_nonce);
        ctx.peer.state = .challenged;
        const proof = meta.proof(&node.options.key, .server, node.options.set_name, &ctx.peer.client_nonce, &ctx.peer.server_nonce);
        const arena = reply.arena_alloc();
        try reply.put("nonce", .{ .binary = .{ .subtype = 0, .data = try arena.dupe(u8, &ctx.peer.server_nonce) } });
        try reply.put("proof", .{ .binary = .{ .subtype = 0, .data = try arena.dupe(u8, &proof) } });
        return reply.put_ok();
    }
    if (step == 2 and ctx.peer.state == .challenged) {
        const given = binary(msg.body, "proof", 32) orelse "";
        const expected = meta.proof(&node.options.key, .client, node.options.set_name, &ctx.peer.client_nonce, &ctx.peer.server_nonce);
        if (meta.proof_matches(&expected, given)) {
            ctx.peer.state = .authenticated;
            return reply.put_ok();
        }
    }
    ctx.peer.state = .none;
    std.log.warn("refused a cluster peer from {s}: the key did not match", .{ctx.client_desc});
    return reply.put_error(18, "AuthenticationFailed", "cluster key authentication failed");
}

fn binary(doc: bson.Document, name: []const u8, len: usize) ?[]const u8 {
    return switch (doc.get(name) orelse return null) {
        .binary => |b| if (b.data.len == len) b.data else null,
        else => null,
    };
}

fn int_arg(doc: bson.Document, name: []const u8) ?u64 {
    const v = node_mod.int_field(doc, name) orelse return null;
    if (v < 0) return null;
    return @intCast(v);
}

fn peer_vote(node: *Node, msg: *wire.Message, reply: *wire.Reply) !void {
    const candidate = binary(msg.body, "candidate", 16) orelse return bad_peer(reply);
    const vote = node.handle_vote(.{
        .term = int_arg(msg.body, "term") orelse return bad_peer(reply),
        .candidate = candidate[0..16].*,
        .last = node_mod.read_anchor(msg.body.get("last") orelse return bad_peer(reply)) orelse return bad_peer(reply),
        .dry_run = switch (msg.body.get("dryRun") orelse bson.Value{ .bool = false }) {
            .bool => |b| b,
            else => return bad_peer(reply),
        },
    }) catch |err| {
        std.log.err("vote handling failed: {s}", .{@errorName(err)});
        return reply.put_error(8, "UnknownError", @errorName(err));
    };
    try reply.put("term", .{ .int64 = @intCast(vote.term) });
    try reply.put("granted", .{ .bool = vote.granted });
    if (vote.reason.len > 0) try reply.put("reason", .{ .string = vote.reason });
    try reply.put_ok();
}

fn peer_append(node: *Node, msg: *wire.Message, reply: *wire.Reply) !void {
    const arena = reply.arena_alloc();
    const values = switch (msg.body.get("entries") orelse return bad_peer(reply)) {
        .array => |a| a,
        else => return bad_peer(reply),
    };
    const entries = try arena.alloc(Node.EntryIn, values.len);
    for (values, entries) |value, *entry| {
        const pairs = switch (value) {
            .doc => |d| d,
            else => return bad_peer(reply),
        };
        const kind_raw = node_mod.int_pair(pairs, "k") orelse return bad_peer(reply);
        entry.* = .{
            .index = @intCast(@max(0, node_mod.int_pair(pairs, "i") orelse return bad_peer(reply))),
            .term = @intCast(@max(0, node_mod.int_pair(pairs, "t") orelse return bad_peer(reply))),
            .kind = std.enums.fromInt(journal.Kind, @as(u32, @intCast(@max(0, kind_raw)))) orelse return bad_peer(reply),
            .checksum = @bitCast(node_mod.int_pair(pairs, "c") orelse return bad_peer(reply)),
            .payload = switch (bson.get_pair(pairs, "p") orelse return bad_peer(reply)) {
                .binary => |b| b.data,
                else => return bad_peer(reply),
            },
        };
    }
    var reported: []Node.Reported = &.{};
    if (msg.body.get("members")) |value| {
        const list = switch (value) {
            .array => |a| a,
            else => return bad_peer(reply),
        };
        reported = try arena.alloc(Node.Reported, @min(list.len, node_mod.members_max));
        for (reported, list[0..reported.len]) |*out, item| {
            const triple = switch (item) {
                .array => |a| a,
                else => return bad_peer(reply),
            };
            if (triple.len != 3 or triple[0] != .int32 or triple[1] != .int64 or triple[2] != .int64) {
                return bad_peer(reply);
            }
            out.* = .{
                .state = std.enums.fromInt(node_mod.MemberState, triple[0].int32),
                .applied = @intCast(@max(0, triple[1].int64)),
                .applied_time = @bitCast(triple[2].int64),
            };
        }
    }
    const cluster = binary(msg.body, "cluster", 16) orelse return bad_peer(reply);
    const leader = int_arg(msg.body, "leader") orelse return bad_peer(reply);
    const result = node.handle_append(.{
        .term = int_arg(msg.body, "term") orelse return bad_peer(reply),
        .leader = @intCast(@min(leader, node_mod.members_max)),
        .cluster = cluster[0..16].*,
        .prev = node_mod.read_anchor(msg.body.get("prev") orelse return bad_peer(reply)) orelse return bad_peer(reply),
        .entries = entries,
        .commit = int_arg(msg.body, "commit") orelse return bad_peer(reply),
        .members = reported,
    }) catch |err| {
        if (err != error.NotYetInitialized) std.log.warn("append handling failed: {s}", .{@errorName(err)});
        return reply.put_error(8, "UnknownError", @errorName(err));
    };
    try reply.put("term", .{ .int64 = @intCast(result.term) });
    try reply.put("success", .{ .bool = result.success });
    try reply.put("match", .{ .int64 = @intCast(result.match) });
    try reply.put("applied", .{ .int64 = @intCast(result.applied) });
    try reply.put("appliedTime", .{ .int64 = @bitCast(result.applied_time) });
    const base = try arena.alloc(bson.Pair, 3);
    node_mod.put_anchor(base[0..3], result.base);
    try reply.put("base", .{ .doc = base });
    try reply.put_ok();
}

fn peer_heartbeat(node: *Node, msg: *wire.Message, reply: *wire.Reply) !void {
    const cluster = binary(msg.body, "cluster", 16) orelse return bad_peer(reply);
    const result = node.handle_heartbeat(.{
        .cluster = cluster[0..16].*,
        .term = int_arg(msg.body, "term") orelse return bad_peer(reply),
        .leader = std.math.cast(usize, int_arg(msg.body, "leader") orelse
            return bad_peer(reply)) orelse return bad_peer(reply),
    });
    try reply.put("term", .{ .int64 = @intCast(result.term) });
    try reply.put("accepted", .{ .bool = result.accepted });
    try reply.put_ok();
}

fn bad_peer(reply: *wire.Reply) !void {
    return reply.put_error(9, "FailedToParse", "malformed internal replication command");
}

fn snapshot_authority(doc: bson.Document) ?Node.SnapshotAuthority {
    const cluster = binary(doc, "cluster", 16) orelse return null;
    const leader = int_arg(doc, "leader") orelse return null;
    return .{
        .cluster = cluster[0..16].*,
        .leader = std.math.cast(usize, leader) orelse return null,
        .term = int_arg(doc, "term") orelse return null,
    };
}

fn peer_snapshot(node: *Node, msg: *wire.Message, reply: *wire.Reply, name: []const u8) !void {
    const authority = snapshot_authority(msg.body) orelse return bad_peer(reply);
    const status = snapshot_request(node, msg, name, authority) catch |err| {
        try reply.put_error(8, "UnknownError", @errorName(err));
        return reply.put("term", .{ .int64 = @intCast(node.snapshot_term(authority.cluster)) });
    };
    try reply.put("term", .{ .int64 = @intCast(node.snapshot_term(authority.cluster)) });
    try reply.put("token", .{ .binary = .{
        .subtype = 4,
        .data = try reply.arena_alloc().dupe(u8, &status.token),
    } });
    try reply.put("phase", .{ .string = @tagName(status.phase) });
    try reply.put("offset", .{ .int64 = @intCast(status.offset) });
    try reply.put("total", .{ .int64 = @intCast(status.total) });
    const base = try reply.arena_alloc().alloc(bson.Pair, 3);
    node_mod.put_anchor(base[0..3], status.base);
    try reply.put("base", .{ .doc = base });
    if (status.failure) |failure| try reply.put("failure", .{ .string = @errorName(failure) });
    try reply.put_ok();
}

fn snapshot_request(
    node: *Node,
    msg: *wire.Message,
    name: []const u8,
    authority: Node.SnapshotAuthority,
) !transfer.Status {
    if (std.mem.eql(u8, name, "mfReplSnapshotBegin")) {
        const id = binary(msg.body, "id", 16) orelse return error.PeerProtocol;
        const image = binary(msg.body, "image", 16) orelse return error.PeerProtocol;
        return node.snapshot_begin(.{
            .id = id[0..16].*,
            .image = image[0..16].*,
            .authority = authority,
            .bytes = int_arg(msg.body, "total") orelse return error.PeerProtocol,
            .base = node_mod.read_anchor(msg.body.get("base") orelse
                return error.PeerProtocol) orelse return error.PeerProtocol,
        });
    }
    const token = binary(msg.body, "token", 16) orelse return error.PeerProtocol;
    if (std.mem.eql(u8, name, "mfReplSnapshotChunk")) {
        const bytes = switch (msg.body.get("payload") orelse return error.PeerProtocol) {
            .binary => |value| value.data,
            else => return error.PeerProtocol,
        };
        if (bytes.len == 0 or bytes.len > generation.chunk_bytes_max) {
            return error.InvalidSnapshotChunk;
        }
        const offset = int_arg(msg.body, "offset") orelse return error.PeerProtocol;
        return node.snapshot_chunk(authority, token[0..16].*, offset, bytes);
    }
    const finish = std.mem.eql(u8, name, "mfReplSnapshotFinish");
    if (!finish and !std.mem.eql(u8, name, "mfReplSnapshotStatus")) return error.PeerProtocol;
    return node.snapshot_poll(authority, token[0..16].*, finish);
}
