//! A replica set member: Raft over the retained journal, the leader's outcome
//! capture, the follower's applier, elections and branch repair. The design is
//! docs/P4_CLUSTER_DESIGN_REVIEW.md; the storage layers beneath it are the
//! journal (`repl_journal`), the term/vote/commit store (`repl_state`), their
//! coupling (`repl_ledger`) and the Engine's journal-bound recovery
//! (`repl_recovery`).
//!
//! **Locks, in the only order they are taken:** `engine_lock` (shared by every
//! command, exclusive to rebuild the Engine) -> `Engine.cluster_gate` (every
//! mutation) -> the Engine's catalog and collection locks -> `ledger_lock`
//! (every journal/state operation) -> `mutex` (volatile Raft state, a leaf; no
//! I/O is ever done while holding it).
const std = @import("std");
const bson = @import("bson.zig");
const db = @import("db.zig");
const journal = @import("repl_journal.zig");
const ledger_mod = @import("repl_ledger.zig");
const outcome = @import("repl_outcome.zig");
const recovery = @import("repl_recovery.zig");
const apply_mod = @import("repl_apply.zig");
const prepare = @import("repl_prepare.zig");
const capture_mod = @import("repl_capture.zig");
const meta_mod = @import("repl_meta.zig");
const peer_mod = @import("repl_peer.zig");
const materialization = @import("materialization.zig");
const clock = @import("clock.zig");
const failpoint = @import("failpoint.zig");
const assert = @import("assert.zig").assert;

pub const members_max = 7;
pub const default_journal_bytes_max: u64 = 64 * 1024 * 1024 * 1024;
/// Replication batches stop growing past this many payload bytes; a single
/// larger frame is still sent alone.
const batch_bytes_max = 8 * 1024 * 1024;
const batch_entries_max = 4096;

pub const Options = struct {
    db_path: []const u8,
    set_name: []const u8,
    key: meta_mod.Key,
    /// This member's address as a client reaches it; config hosts are matched
    /// against it.
    me: []const u8,
    journal_bytes_max: u64 = default_journal_bytes_max,
    /// Applied to every Engine this member opens, including a rebuilt one.
    engine_settings: EngineSettings = .{},
};

pub const EngineSettings = struct {
    compact_threshold: u64 = 16 * 1024 * 1024,
    cursor_capacity: u32 = @import("cursor.zig").default_capacity,
    cursor_timeout_ms: i64 = @import("cursor.zig").default_idle_timeout_ms,
    feed_events: usize = @import("feed.zig").default_capacity,
    feed_bytes: usize = @import("feed.zig").default_max_bytes,
};

pub const MemberConfig = struct {
    id: i32,
    host: []const u8,
    /// 0 never campaigns. Any positive priority is eligible; ordering among
    /// positive priorities is not implemented and is said so in the review.
    priority: f64 = 1,
};

pub const Config = struct {
    arena: std.heap.ArenaAllocator,
    name: []const u8,
    version: i32,
    members: []MemberConfig,
    election_timeout_ms: i64,
    heartbeat_interval_ms: i64,
    /// The canonical BSON this member journaled, for `replSetGetConfig`.
    raw: []const u8,

    pub fn deinit(self: *Config) void {
        self.arena.deinit();
    }

    pub fn majority(self: *const Config) usize {
        return self.members.len / 2 + 1;
    }

    pub fn find(self: *const Config, host: []const u8) ?usize {
        for (self.members, 0..) |member, i| {
            if (same_host(member.host, host)) return i;
        }
        return null;
    }
};

pub const ConfigError = error{InvalidReplicaSetConfig};

/// Parse and validate `replSetInitiate`'s document, refusing what this
/// implementation does not do rather than ignoring it.
pub fn parse_config(gpa: std.mem.Allocator, bytes: []const u8, set_name: []const u8, why: *[]const u8) !Config {
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const a = arena.allocator();
    const doc = try bson.Document.parse(a, bytes);
    var config: Config = .{
        .arena = undefined,
        .name = "",
        .version = 1,
        .members = &.{},
        .election_timeout_ms = 10_000,
        .heartbeat_interval_ms = 2_000,
        .raw = try a.dupe(u8, bytes),
    };
    for (doc.pairs) |pair| {
        if (std.mem.eql(u8, pair.key, "_id")) {
            if (pair.value != .string) return refuse(why, "_id must be a string naming the set");
            config.name = pair.value.string;
        } else if (std.mem.eql(u8, pair.key, "version")) {
            config.version = std.math.cast(i32, as_int(pair.value) orelse
                return refuse(why, "version must be a number")) orelse return refuse(why, "version out of range");
        } else if (std.mem.eql(u8, pair.key, "members")) {
            if (pair.value != .array) return refuse(why, "members must be an array");
            config.members = try parse_members(a, pair.value.array, why);
        } else if (std.mem.eql(u8, pair.key, "settings")) {
            if (pair.value != .doc) return refuse(why, "settings must be an object");
            try parse_settings(&config, pair.value.doc, why);
        } else if (std.mem.eql(u8, pair.key, "protocolVersion")) {
            if ((as_int(pair.value) orelse 0) != 1) return refuse(why, "only protocolVersion 1 is supported");
        } else if (std.mem.eql(u8, pair.key, "term") or std.mem.eql(u8, pair.key, "replicaSetId")) {
            // Reported by replSetGetConfig and echoed back by tools; not set here.
        } else {
            return refuse(why, "a replica set config field is not supported (only _id, version, " ++
                "members, settings, protocolVersion)");
        }
    }
    if (!std.mem.eql(u8, config.name, set_name)) {
        return refuse(why, "the config's _id does not match this member's --repl-set name");
    }
    if (config.members.len == 0) return refuse(why, "a replica set needs at least one member");
    config.arena = arena;
    return config;
}

fn parse_members(a: std.mem.Allocator, values: []const bson.Value, why: *[]const u8) ![]MemberConfig {
    if (values.len > members_max) return refuse(why, "at most 7 members are supported");
    const members = try a.alloc(MemberConfig, values.len);
    for (values, members, 0..) |value, *member, i| {
        if (value != .doc) return refuse(why, "each member must be an object");
        member.* = .{ .id = -1, .host = "" };
        for (value.doc) |pair| {
            if (std.mem.eql(u8, pair.key, "_id")) {
                member.id = std.math.cast(i32, as_int(pair.value) orelse
                    return refuse(why, "member _id must be a number")) orelse return refuse(why, "member _id out of range");
            } else if (std.mem.eql(u8, pair.key, "host")) {
                if (pair.value != .string or std.mem.indexOfScalar(u8, pair.value.string, ':') == null) {
                    return refuse(why, "member host must be a 'host:port' string");
                }
                member.host = pair.value.string;
            } else if (std.mem.eql(u8, pair.key, "priority")) {
                if (!pair.value.is_number()) return refuse(why, "priority must be a number");
                member.priority = @floatCast(pair.value.as_f128());
            } else if (std.mem.eql(u8, pair.key, "votes")) {
                if ((as_int(pair.value) orelse 0) != 1) return refuse(why, "every member must have votes: 1");
            } else if (std.mem.eql(u8, pair.key, "arbiterOnly") or std.mem.eql(u8, pair.key, "hidden")) {
                if (pair.value != .bool or pair.value.bool) return refuse(why, "arbiters and hidden members are not supported");
            } else if (std.mem.eql(u8, pair.key, "tags")) {
                // Tags only select read targets; accepted and reported back.
            } else {
                return refuse(why, "a member field is not supported (only _id, host, priority, votes, tags)");
            }
        }
        if (member.id < 0 or member.host.len == 0) return refuse(why, "each member needs _id and host");
        for (members[0..i]) |other| {
            if (other.id == member.id) return refuse(why, "member _id values must be unique");
            if (same_host(other.host, member.host)) return refuse(why, "member hosts must be unique");
        }
    }
    return members;
}

fn parse_settings(config: *Config, pairs: []const bson.Pair, why: *[]const u8) !void {
    for (pairs) |pair| {
        const n = as_int(pair.value) orelse return refuse(why, "settings values must be numbers");
        if (std.mem.eql(u8, pair.key, "electionTimeoutMillis")) {
            if (n < 100 or n > 600_000) return refuse(why, "electionTimeoutMillis must be 100..600000");
            config.election_timeout_ms = n;
        } else if (std.mem.eql(u8, pair.key, "heartbeatIntervalMillis")) {
            if (n < 10 or n > 60_000) return refuse(why, "heartbeatIntervalMillis must be 10..60000");
            config.heartbeat_interval_ms = n;
        } else if (std.mem.eql(u8, pair.key, "chainingAllowed") or
            std.mem.eql(u8, pair.key, "catchUpTimeoutMillis"))
        {
            // Chaining has no meaning without pull replication; catch-up is
            // replaced by Raft's log comparison. Accepted, not acted on.
        } else return refuse(why, "a settings field is not supported");
    }
    if (config.heartbeat_interval_ms * 2 > config.election_timeout_ms) {
        return refuse(why, "heartbeatIntervalMillis must be at most half of electionTimeoutMillis");
    }
}

fn refuse(why: *[]const u8, text: []const u8) error{InvalidReplicaSetConfig} {
    why.* = text;
    return error.InvalidReplicaSetConfig;
}

fn as_int(value: bson.Value) ?i64 {
    return switch (value) {
        .int32 => |v| v,
        .int64 => |v| v,
        .double => |v| if (@floor(v) == v and @abs(v) < 1e15) @intFromFloat(v) else null,
        else => null,
    };
}

/// Two config spellings of the same member: equal, or the same port on the
/// two names a loopback member is known by.
pub fn same_host(a: []const u8, b: []const u8) bool {
    if (std.mem.eql(u8, a, b)) return true;
    const ca = std.mem.lastIndexOfScalar(u8, a, ':') orelse return false;
    const cb = std.mem.lastIndexOfScalar(u8, b, ':') orelse return false;
    if (!std.mem.eql(u8, a[ca..], b[cb..])) return false;
    return is_loopback_name(a[0..ca]) and is_loopback_name(b[0..cb]);
}

fn is_loopback_name(name: []const u8) bool {
    return std.mem.eql(u8, name, "localhost") or std.mem.startsWith(u8, name, "127.") or
        std.mem.eql(u8, name, "::1") or std.mem.eql(u8, name, "[::1]");
}

pub const Role = enum { uninitialized, follower, candidate, leader };

/// mongod's member state numbers, which is what `replSetGetStatus` and a
/// driver's monitoring read.
pub const MemberState = enum(i32) {
    startup = 0,
    primary = 1,
    secondary = 2,
    recovering = 3,
    rollback = 9,

    pub fn name(self: MemberState) []const u8 {
        return switch (self) {
            .startup => "STARTUP",
            .primary => "PRIMARY",
            .secondary => "SECONDARY",
            .recovering => "RECOVERING",
            .rollback => "ROLLBACK",
        };
    }
};

const Peer = struct {
    client: peer_mod.Client,
    next: u64 = 1,
    match: u64 = 0,
    /// Last successful response to anything; drives the leader's quorum check
    /// and `health`.
    last_ack_ms: i64 = 0,
    /// The commit index this peer has been told.
    sent_commit: u64 = 0,
    heartbeat_due_ms: i64 = 0,
    /// The election round this peer has been asked to vote in.
    asked_round: u64 = 0,
    /// What the peer reported in its last reply, for status and `w: N`.
    applied: u64 = 0,
    applied_time: clock.Time = 0,
    /// Set by `wake` so a sleeping worker re-examines its peer at once.
    poke: bool = false,
    /// After a failed call, nothing is sent before this: an unreachable peer
    /// must cost a connect attempt per interval, not a busy loop.
    retry_after_ms: i64 = 0,
    /// A follower's picture of this member, as the leader last reported it:
    /// followers do not heartbeat each other, the leader speaks for the set.
    reported_state: ?MemberState = null,
    reported_ms: i64 = 0,
};

const point_count = 1024;
const Point = struct { index: u64 = 0, seq: u64 = 0, time: clock.Time = 0 };

pub const Error = error{
    NotWritablePrimary,
    NotYetInitialized,
    InterruptedDueToReplStateChange,
    MemberRollingBack,
};

pub const Node = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    options: Options,
    dir: std.Io.Dir,
    repl_dir_path: []const u8,

    // ---- durable identity and history, under ledger_lock ----
    ledger_lock: std.Io.Mutex = .init,
    ledger: ledger_mod.Ledger = undefined,
    ledger_open: bool = false,
    meta: ?meta_mod.Meta = null,

    // ---- the Engine, under engine_lock ----
    engine_lock: std.Io.RwLock = .init,
    engine: *db.Engine,
    engine_open: bool = false,
    applier: recovery.Context = undefined,
    /// The prepared path for entries of document actions only; `applier`
    /// redoes the rest (docs/P4_CLUSTER_DESIGN_REVIEW.md §8).
    gate: apply_mod.Gate = undefined,
    capture: capture_mod.Capture,
    /// Leader-side encode buffers, used under the cluster gate.
    out_buf: []u8,
    scratch: []u8,
    /// The follower applier's copy of one journal payload.
    apply_buf: []u8,
    /// Why the applier last deferred an entry, and when it last said so.
    deferred_cause: anyerror = error.Unexpected,
    deferred_log_ms: i64 = 0,

    // ---- volatile Raft state, under mutex ----
    mutex: std.Io.Mutex = .init,
    changed: std.Io.Condition = .init,
    config: ?Config = null,
    self_index: usize = 0,
    role: Role = .uninitialized,
    term: u64 = 0,
    voted_for: [16]u8 = @splat(0),
    leader_index: ?usize = null,
    commit_index: u64 = 0,
    commit_time: clock.Time = 0,
    /// Last journal index and term, and the durable index, mirrored from the
    /// journal so status and vote checks need not take ledger_lock.
    tail: journal.Anchor = .{},
    durable_index: u64 = 0,
    applied_index: u64 = 0,
    applied_time: clock.Time = 0,
    /// The leader's first entry of its term; it is writable once that commits.
    term_start: u64 = 0,
    writable: bool = false,
    rollback_pending: bool = false,
    rolling_back: bool = false,
    election_deadline_ms: i64 = 0,
    freeze_until_ms: i64 = 0,
    leader_contact_ms: i64 = 0,
    election_round: u64 = 0,
    election_dry_run: bool = false,
    election_started_ms: i64 = 0,
    votes: u32 = 0,
    /// Monotonic count of state changes a driver must notice.
    topology_counter: u64 = 0,
    peers: [members_max]Peer = undefined,
    stopping: bool = false,
    /// Set when this member's journal or Engine can no longer be trusted to
    /// be what it acknowledged; every caller gets an error until restart.
    fenced: bool = false,
    process_id: [12]u8 = undefined,
    nominated_index: u64 = 0,
    nominated_ms: i64 = 0,
    /// `--enable-test-commands`: `stopReplProducer` holds this member's
    /// journal still while it keeps answering its leader's heartbeats.
    failpoints: ?*failpoint.Registry = null,
    /// The Engine's write sequence and cluster time after each recently
    /// applied entry, so a `majority` read can be served from the snapshot at
    /// the commit point while later, uncommitted entries are already applied.
    points: [point_count]Point = @splat(.{}),
    point_head: usize = 0,

    pub fn init(gpa: std.mem.Allocator, io: std.Io, options: Options, engine: *db.Engine) !*Node {
        const self = try gpa.create(Node);
        errdefer gpa.destroy(self);
        const repl_dir_path = try std.fmt.allocPrint(gpa, "{s}.repl", .{options.db_path});
        errdefer gpa.free(repl_dir_path);
        std.Io.Dir.cwd().createDirPath(io, repl_dir_path) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => return err,
        };
        var dir = try std.Io.Dir.cwd().openDir(io, repl_dir_path, .{ .iterate = true });
        errdefer dir.close(io);
        const out_buf = try gpa.alloc(u8, journal.payload_bytes_limit);
        errdefer gpa.free(out_buf);
        const scratch = try gpa.alloc(u8, journal.payload_bytes_limit);
        errdefer gpa.free(scratch);
        const apply_buf = try gpa.alloc(u8, journal.payload_bytes_limit);
        errdefer gpa.free(apply_buf);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .options = options,
            .dir = dir,
            .repl_dir_path = repl_dir_path,
            .engine = engine,
            .capture = capture_mod.Capture.init(gpa, .{ .context = self, .flush = flush_capture }),
            .out_buf = out_buf,
            .scratch = scratch,
            .apply_buf = apply_buf,
        };
        io.random(&self.process_id);
        for (&self.peers) |*p| p.* = .{ .client = peer_mod.Client.init(gpa, io, "", &self.options.key, options.set_name) };
        try self.load();
        return self;
    }

    /// Open whatever this member already is: nothing, or a ledger, a config
    /// and an Engine materialization of its journal.
    fn load(self: *Node) !void {
        const found = try meta_mod.load(self.io, self.dir) orelse {
            // A member's Engine files are disposable -- rebuilt from the
            // journal at will -- so they must never be a database this member
            // did not create. Refuse rather than adopt (and later delete) one.
            try self.refuse_foreign_files();
            return;
        };
        self.meta = found;
        try self.open_ledger(found);
        const config_bytes = try self.read_config_entry();
        if (config_bytes) |bytes| {
            var why: []const u8 = "";
            const config = parse_config(self.gpa, bytes, self.options.set_name, &why) catch |err| {
                std.log.err("the journaled replica set config is not usable: {s}", .{why});
                return err;
            };
            try self.adopt_config(config);
        }
        try self.open_engine_or_rebuild();
    }

    fn refuse_foreign_files(self: *Node) !void {
        const data_path = try std.fmt.allocPrint(self.gpa, "{s}.data", .{self.options.db_path});
        defer self.gpa.free(data_path);
        for ([_][]const u8{ self.options.db_path, data_path }) |path| {
            if (std.Io.Dir.cwd().access(self.io, path, .{})) {
                std.log.err("'{s}' exists and is not a replica set member's: a member's database " ++
                    "is created by replSetInitiate (or by joining a set) in an empty --db path, and " ++
                    "an existing standalone database is never converted in place", .{path});
                return error.ExistingStandaloneDatabase;
            } else |_| {}
        }
    }

    fn open_ledger(self: *Node, found: meta_mod.Meta) !void {
        const identity: journal.Identity = .{ .cluster = found.cluster, .member = found.member };
        const options: journal.Options = .{ .file_bytes_max = self.options.journal_bytes_max };
        self.ledger = ledger_mod.Ledger.open(self.gpa, self.io, self.repl_dir_path, identity, options) catch |err| switch (err) {
            error.FileNotFound => blk: {
                // The identity was installed and the ledger never finished
                // being created: nothing can have been acknowledged from it.
                std.log.warn("member identity without a complete ledger; creating it", .{});
                self.dir.deleteFile(self.io, ledger_mod.journal_name) catch {};
                self.dir.deleteFile(self.io, ledger_mod.state_name) catch {};
                break :blk try ledger_mod.Ledger.create(self.gpa, self.io, self.repl_dir_path, identity, options);
            },
            else => return err,
        };
        self.ledger_open = true;
        const saved = try self.ledger.snapshot();
        self.term = saved.state.current_term;
        self.voted_for = saved.state.voted_for;
        self.commit_index = saved.state.committed.position.index;
        self.nominated_index = self.commit_index;
        self.refresh_tail();
        self.role = .follower;
    }

    /// The config is always journal index 1.
    fn read_config_entry(self: *Node) !?[]const u8 {
        if (self.ledger.journal.tail.position.index == 0) return null;
        const entry = try self.ledger.journal.read(1);
        if (entry.kind != .config) return error.MissingReplicaSetConfig;
        return try self.gpa.dupe(u8, entry.payload);
    }

    fn adopt_config(self: *Node, config: Config) !void {
        const index = config.find(self.options.me) orelse {
            std.log.err("this member ({s}) is not in the replica set config", .{self.options.me});
            return error.NotInReplicaSetConfig;
        };
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.config) |*old| old.deinit();
        self.config = config;
        self.self_index = index;
        for (self.config.?.members, 0..) |member, i| {
            self.peers[i].client.disconnect();
            self.peers[i] = .{ .client = peer_mod.Client.init(
                self.gpa,
                self.io,
                member.host,
                &self.options.key,
                self.options.set_name,
            ) };
        }
        self.reset_election_deadline(now_ms(self.io));
        self.bump_topology();
    }

    /// Open the materialization; anything wrong with it is repaired by
    /// rebuilding from the journal, which is the authority.
    fn open_engine_or_rebuild(self: *Node) !void {
        self.open_engine() catch |err| {
            std.log.warn("the Engine materialization did not open ({s}); rebuilding it from the journal", .{@errorName(err)});
            try self.rebuild_engine();
        };
    }

    fn open_engine(self: *Node) !void {
        assert(!self.engine_open);
        const identity = self.meta.?;
        self.ledger_lock.lockUncancelable(self.io);
        defer self.ledger_lock.unlock(self.io);
        self.applier = try recovery.Context.init(self.gpa, &self.ledger, identity, .{});
        errdefer self.applier.deinit(self.gpa);
        self.engine.* = try db.Engine.open_cluster(self.gpa, self.io, self.options.db_path, identity, &self.applier);
        const settings = self.options.engine_settings;
        self.engine.compact_threshold = settings.compact_threshold;
        self.engine.reconfigure_cursors(settings.cursor_capacity, settings.cursor_timeout_ms) catch |err| {
            self.engine.deinit();
            return err;
        };
        self.engine.reconfigure_feed(settings.feed_events, settings.feed_bytes);
        self.engine.feed.set_clustered(@truncate(std.hash.XxHash3.hash(0, &identity.cluster)));
        self.gate = apply_mod.Gate.init_durable(self.gpa, self.engine, &self.ledger) catch |err| {
            self.engine.deinit();
            return err;
        };
        self.engine_open = true;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.applied_index = self.engine.applied.position.index;
        self.applied_time = self.engine.clock.read(self.io);
        self.refresh_commit_time_locked();
    }

    fn close_engine(self: *Node) void {
        if (!self.engine_open) return;
        self.gate.deinit();
        self.engine.deinit();
        self.applier.deinit(self.gpa);
        self.engine_open = false;
    }

    /// Discard the materialization and build a new generation from the
    /// journal. The new identity is installed before the old files go, so a
    /// crash in between reopens as "generation mismatch" and rebuilds again.
    fn rebuild_engine(self: *Node) !void {
        self.close_engine();
        var identity = self.meta.?;
        identity.generation = meta_mod.random_uuid(self.io);
        try meta_mod.install(self.io, self.dir, identity);
        self.meta = identity;
        const data_path = try std.fmt.allocPrint(self.gpa, "{s}.data", .{self.options.db_path});
        defer self.gpa.free(data_path);
        std.Io.Dir.cwd().deleteFile(self.io, data_path) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
        std.Io.Dir.cwd().deleteFile(self.io, self.options.db_path) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
        try self.open_engine();
    }

    pub fn deinit(self: *Node) void {
        self.close_engine();
        if (self.ledger_open) self.ledger.close();
        if (self.config) |*c| c.deinit();
        for (&self.peers) |*p| p.client.deinit();
        self.capture.deinit();
        self.gpa.free(self.out_buf);
        self.gpa.free(self.scratch);
        self.gpa.free(self.apply_buf);
        self.gpa.free(self.repl_dir_path);
        self.dir.close(self.io);
        self.gpa.destroy(self);
    }

    // -----------------------------------------------------------------------
    // Initialization
    // -----------------------------------------------------------------------

    /// `replSetInitiate` on this member: a new cluster, this member its first
    /// leader in term 1, the config journaled at index 1.
    pub fn initiate(self: *Node, config_bytes: []const u8, why: *[]const u8) !void {
        if (self.meta != null) return error.AlreadyInitialized;
        var config = try parse_config(self.gpa, config_bytes, self.options.set_name, why);
        errdefer config.deinit();
        if (config.find(self.options.me) == null) {
            why.* = "the config does not name this member; its host must match --bind and --port (or --repl-host)";
            return error.InvalidReplicaSetConfig;
        }
        if (config.members[config.find(self.options.me).?].priority == 0) {
            why.* = "the member running replSetInitiate must be electable (priority > 0)";
            return error.InvalidReplicaSetConfig;
        }
        const identity: meta_mod.Meta = .{
            .cluster = meta_mod.random_uuid(self.io),
            .member = meta_mod.random_uuid(self.io),
            .generation = meta_mod.random_uuid(self.io),
        };
        try self.create_member(identity);
        {
            self.ledger_lock.lockUncancelable(self.io);
            defer self.ledger_lock.unlock(self.io);
            try self.ledger.save_term_vote(1, identity.member);
            try self.ledger.append(.{ .index = 1, .term = 1 }, .config, config.raw);
            try self.ledger.sync();
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            self.term = 1;
            self.voted_for = identity.member;
            self.refresh_tail();
        }
        try self.adopt_config(config);
        try self.open_engine_or_rebuild();
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.become_leader_locked(1);
    }

    /// Identity first, then the ledger: a ledger never exists without the
    /// identity that names it, and a crash between the two is repaired by
    /// `open_ledger`.
    fn create_member(self: *Node, identity: meta_mod.Meta) !void {
        try meta_mod.install(self.io, self.dir, identity);
        self.meta = identity;
        const journal_identity: journal.Identity = .{ .cluster = identity.cluster, .member = identity.member };
        self.ledger = try ledger_mod.Ledger.create(
            self.gpa,
            self.io,
            self.repl_dir_path,
            journal_identity,
            .{ .file_bytes_max = self.options.journal_bytes_max },
        );
        self.ledger_open = true;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.role = .follower;
    }

    // -----------------------------------------------------------------------
    // Serving
    // -----------------------------------------------------------------------

    /// Every command that reads or writes the Engine holds this shared.
    pub fn enter(self: *Node) !void {
        try self.engine_lock.lockShared(self.io);
        if (!self.engine_open or self.fenced) {
            self.engine_lock.unlockShared(self.io);
            return if (self.meta == null) error.NotYetInitialized else error.MemberRollingBack;
        }
    }

    pub fn leave(self: *Node) void {
        self.engine_lock.unlockShared(self.io);
    }

    pub fn is_writable(self: *Node) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.role == .leader and self.writable and !self.rollback_pending and !self.fenced;
    }

    /// Take the cluster gate and arm the capture for one mutating command.
    /// Refused unless this member is the writable leader.
    pub fn begin_write(self: *Node) !void {
        try self.engine.cluster_gate.lock(self.io);
        errdefer self.engine.cluster_gate.unlock(self.io);
        if (!self.is_writable()) return error.NotWritablePrimary;
        // Refused before anything is published: an outcome that could not be
        // journaled would have to be rolled back out of memory.
        if (self.journal_room() < 4 * journal.payload_bytes_limit) return error.ReplicationJournalFull;
        // The events this write publishes belong to the entry it will append.
        self.engine.feed.set_stamp(self.io, self.next_index());
        assert(self.capture.empty());
        self.engine.capture = &self.capture;
    }

    /// Journal what the command did, disarm, and release the gate. Returns the
    /// index the command's write concern waits for, or null if it wrote nothing.
    pub fn end_write(self: *Node) !?u64 {
        defer self.engine.cluster_gate.unlock(self.io);
        defer self.engine.capture = null;
        if (self.capture.empty()) return null;
        try self.journal_capture(&self.capture);
        return self.applied_index_now();
    }

    fn next_index(self: *Node) u64 {
        self.ledger_lock.lockUncancelable(self.io);
        defer self.ledger_lock.unlock(self.io);
        return self.ledger.journal.tail.position.index + 1;
    }

    fn journal_room(self: *Node) u64 {
        self.ledger_lock.lockUncancelable(self.io);
        defer self.ledger_lock.unlock(self.io);
        return self.ledger.journal.file_bytes_max -| self.ledger.journal.tail.offset;
    }

    fn applied_index_now(self: *Node) u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.applied_index;
    }

    fn flush_capture(context: *anyopaque, cap: *capture_mod.Capture) anyerror!void {
        const self: *Node = @ptrCast(@alignCast(context));
        try self.journal_capture(cap);
    }

    /// The leader's commit of one captured outcome: journal append and fsync,
    /// then the WAL redo record and its fsync. Holding the gate.
    fn journal_capture(self: *Node, cap: *capture_mod.Capture) !void {
        defer cap.reset();
        const wall = now_ms(self.io);
        const time = self.engine.clock.tick(self.io, @intCast(@divFloor(wall, 1000)));
        const bytes = outcome.encode(self.out_buf, self.scratch, cap.batch(time, wall)) catch |err| {
            // Published and unjournalable: the memory no longer matches any
            // journal prefix. Rebuild from the journal before serving again.
            std.log.err("a write's outcome could not be encoded ({s}); rolling this member back", .{@errorName(err)});
            self.request_rollback();
            return err;
        };
        const anchor = try self.append_own(cap.kind, bytes, time);
        // A command flushed mid-way publishes its next events into the next entry.
        self.engine.feed.set_stamp(self.io, anchor.position.index + 1);
    }

    /// Append an entry of this leader's term, then its redo record. A member
    /// that lost leadership before the append keeps nothing it captured.
    /// `time` is the outcome's cluster time, or 0 for an entry that changes
    /// no data (a no-op), which leaves the applied time where it was.
    fn append_own(self: *Node, kind: journal.Kind, bytes: []const u8, time: clock.Time) !journal.Anchor {
        const anchor = blk: {
            self.ledger_lock.lockUncancelable(self.io);
            defer self.ledger_lock.unlock(self.io);
            const term = term: {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                if (self.role != .leader) break :term null;
                break :term self.term;
            } orelse {
                self.request_rollback();
                return error.InterruptedDueToReplStateChange;
            };
            const index = self.ledger.journal.tail.position.index + 1;
            self.ledger.append(.{ .index = index, .term = term }, kind, bytes) catch |err| {
                if (err != error.JournalFull) self.fatal("journal append", err);
                // Published and out of room: memory goes back to the journal.
                self.request_rollback();
                return error.InterruptedDueToReplStateChange;
            };
            self.ledger.sync() catch |err| self.fatal("journal fsync", err);
            const anchor = self.ledger.journal.anchor(index) catch |err| self.fatal("journal anchor", err);
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            self.refresh_tail();
            break :blk anchor;
        };
        self.applier.record_applied(self.engine, anchor, kind, bytes) catch |err| self.fatal("redo record", err);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.note_applied_locked(anchor.position.index, time);
        self.advance_commit_locked();
        self.wake_peers_locked();
        self.changed.broadcast(self.io);
        return anchor;
    }

    /// A journal or WAL failure after memory was published: the process can
    /// no longer prove what it acknowledged. Exit, and let recovery rebuild
    /// exactly the durable journal prefix.
    fn fatal(self: *Node, what: []const u8, err: anyerror) noreturn {
        _ = self;
        std.log.err("cluster member fenced: {s} failed ({s}); exiting so recovery can restore the durable journal", .{ what, @errorName(err) });
        std.process.exit(70);
    }

    pub const WriteConcern = struct {
        majority: bool = false,
        /// Members that must hold the write, this one included.
        w: u32 = 1,
        timeout_ms: i64 = 0,
    };

    pub const Waited = enum { satisfied, timed_out, stepped_down, unsatisfiable };

    /// Wait, holding nothing else, until `index` is held by what the write
    /// concern asks for.
    pub fn wait_for(self: *Node, index: u64, concern: WriteConcern) Waited {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const config = self.config orelse return .satisfied;
        if (!concern.majority and concern.w > config.members.len) return .unsatisfiable;
        const term = self.term;
        const deadline = if (concern.timeout_ms > 0) now_ms(self.io) + concern.timeout_ms else std.math.maxInt(i64);
        while (true) {
            if (self.term != term or self.role != .leader) return .stepped_down;
            if (concern.majority) {
                if (self.commit_index >= index) return .satisfied;
            } else if (self.holders_locked(index) >= concern.w) return .satisfied;
            const now = now_ms(self.io);
            if (now >= deadline) return .timed_out;
            const wait = @min(deadline - now, 1000);
            self.changed.waitTimeout(self.io, &self.mutex, timeout(wait)) catch {};
        }
    }

    fn holders_locked(self: *Node, index: u64) usize {
        var count: usize = 0;
        if (self.durable_index >= index) count += 1;
        const config = self.config orelse return count;
        for (0..config.members.len) |i| {
            if (i == self.self_index) continue;
            if (self.peers[i].match >= index) count += 1;
        }
        return count;
    }

    /// Holding mutex: `index` is applied. Its outcome's cluster time (0 for a
    /// no-op) becomes the applied time -- never the Engine clock, which a
    /// client's gossip can move past any write this member holds.
    fn note_applied_locked(self: *Node, index: u64, time: clock.Time) void {
        self.applied_index = index;
        if (time > self.applied_time) self.applied_time = time;
        self.point_head = (self.point_head + 1) % point_count;
        self.points[self.point_head] = .{
            .index = index,
            .seq = self.engine.last_write_seq,
            .time = self.applied_time,
        };
        self.refresh_commit_time_locked();
    }

    fn refresh_commit_time_locked(self: *Node) void {
        if (self.engine_open) self.engine.feed.set_visible(@min(self.commit_index, self.applied_index));
        if (self.commit_index >= self.applied_index) {
            self.commit_time = self.applied_time;
            if (self.engine_open) self.engine.majority_floor.store(0, .release);
            return;
        }
        if (self.point_for(self.commit_index)) |p| {
            self.commit_time = @max(self.commit_time, p.time);
            if (self.engine_open) self.engine.majority_floor.store(@max(1, p.seq), .release);
        } else if (self.engine_open) {
            // The commit point is older than every retained point: keep what
            // the oldest one still names.
            var oldest: u64 = std.math.maxInt(u64);
            for (self.points) |q| if (q.index != 0) {
                oldest = @min(oldest, q.seq);
            };
            if (oldest != std.math.maxInt(u64)) self.engine.majority_floor.store(@max(1, oldest), .release);
        }
    }

    fn point_for(self: *Node, index: u64) ?Point {
        for (self.points) |p| if (p.index == index and index != 0) return p;
        return null;
    }

    pub const ReadPoint = union(enum) {
        /// Everything applied is committed: an ordinary read is a majority read.
        local,
        /// Read as of this Engine write sequence.
        snapshot: u64,
        /// The commit point is older than the retained points.
        behind,
    };

    /// Where a `majority` read reads.
    pub fn majority_point(self: *Node) ReadPoint {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.commit_index >= self.applied_index) return .local;
        const p = self.point_for(self.commit_index) orelse return .behind;
        return .{ .snapshot = p.seq };
    }

    pub fn applied_time_now(self: *Node) clock.Time {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.applied_time;
    }

    /// The committed point, for `majority` reads and `lastWrite`.
    pub fn committed(self: *Node) struct { index: u64, time: clock.Time } {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return .{ .index = self.commit_index, .time = self.commit_time };
    }

    /// Wait until this member has applied a write at or after `time`, for
    /// `afterClusterTime`. False on timeout.
    pub fn wait_applied_time(self: *Node, time: clock.Time, deadline_ms: i64) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        while (self.applied_time < time) {
            const now = now_ms(self.io);
            if (now >= deadline_ms) return false;
            self.changed.waitTimeout(self.io, &self.mutex, timeout(@min(deadline_ms - now, 1000))) catch {};
        }
        return true;
    }

    /// Wait until everything applied on this leader is committed, for a
    /// `majority` read that must not see a write the set might lose.
    pub fn wait_committed_applied(self: *Node, deadline_ms: i64) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const target = self.applied_index;
        while (self.commit_index < target) {
            if (self.role != .leader) return self.commit_index >= target;
            const now = now_ms(self.io);
            if (now >= deadline_ms) return false;
            self.changed.waitTimeout(self.io, &self.mutex, timeout(@min(deadline_ms - now, 1000))) catch {};
        }
        return true;
    }

    /// Append a no-op and wait for it to commit: proof that this member is
    /// still the leader a majority follows, for a `linearizable` read.
    pub fn confirm_leadership(self: *Node, deadline_ms: i64) !bool {
        var index: u64 = 0;
        {
            try self.engine.cluster_gate.lock(self.io);
            defer self.engine.cluster_gate.unlock(self.io);
            if (!self.is_writable()) return false;
            const anchor = try self.append_own(.noop, noop_payload, 0);
            index = anchor.position.index;
        }
        const waited = self.wait_for(index, .{
            .majority = true,
            .timeout_ms = @max(1, deadline_ms - now_ms(self.io)),
        });
        return waited == .satisfied;
    }

    // -----------------------------------------------------------------------
    // Topology, for hello and replSetGetStatus
    // -----------------------------------------------------------------------

    pub const MemberView = struct {
        id: i32,
        host: []const u8,
        state: MemberState,
        health: bool,
        is_self: bool,
        applied: u64,
        applied_time: clock.Time,
        last_ack_ms: i64,
    };

    pub const View = struct {
        initialized: bool,
        state: MemberState,
        term: u64,
        primary: ?[]const u8,
        me: []const u8,
        writable: bool,
        set_version: i32,
        commit_index: u64,
        commit_time: clock.Time,
        applied_index: u64,
        applied_time: clock.Time,
        topology_counter: u64,
        election_timeout_ms: i64,
        heartbeat_interval_ms: i64,
        members: []MemberView,
        config_raw: []const u8,
    };

    pub fn view(self: *Node, arena: std.mem.Allocator) !View {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const now = now_ms(self.io);
        const config = self.config orelse return .{
            .initialized = false,
            .state = .startup,
            .term = 0,
            .primary = null,
            .me = self.options.me,
            .writable = false,
            .set_version = 0,
            .commit_index = 0,
            .commit_time = 0,
            .applied_index = 0,
            .applied_time = 0,
            .topology_counter = self.topology_counter,
            .election_timeout_ms = 0,
            .heartbeat_interval_ms = 0,
            .members = &.{},
            .config_raw = "",
        };
        const members = try arena.alloc(MemberView, config.members.len);
        for (config.members, members, 0..) |member, *out, i| {
            const own = i == self.self_index;
            const p = &self.peers[i];
            const leader_view = self.role == .leader;
            const reported_fresh = p.reported_state != null and now - p.reported_ms < config.election_timeout_ms;
            const healthy = own or if (leader_view)
                p.last_ack_ms != 0 and now - p.last_ack_ms < config.election_timeout_ms
            else if (self.leader_index == i)
                now - self.leader_contact_ms < config.election_timeout_ms
            else
                reported_fresh;
            out.* = .{
                .id = member.id,
                .host = try arena.dupe(u8, member.host),
                .state = if (own)
                    self.state_locked()
                else if (!healthy)
                    .startup
                else if (self.leader_index == i)
                    .primary
                else if (!leader_view and p.reported_state != null)
                    p.reported_state.?
                else
                    .secondary,
                .health = healthy,
                .is_self = own,
                .applied = if (own) self.applied_index else p.applied,
                .applied_time = if (own) self.applied_time else p.applied_time,
                .last_ack_ms = p.last_ack_ms,
            };
        }
        return .{
            .initialized = true,
            .state = self.state_locked(),
            .term = self.term,
            .primary = if (self.leader_index) |i| try arena.dupe(u8, config.members[i].host) else null,
            .me = try arena.dupe(u8, config.members[self.self_index].host),
            .writable = self.role == .leader and self.writable and !self.rollback_pending,
            .set_version = config.version,
            .commit_index = self.commit_index,
            .commit_time = self.commit_time,
            .applied_index = self.applied_index,
            .applied_time = self.applied_time,
            .topology_counter = self.topology_counter,
            .election_timeout_ms = config.election_timeout_ms,
            .heartbeat_interval_ms = config.heartbeat_interval_ms,
            .members = members,
            .config_raw = try arena.dupe(u8, config.raw),
        };
    }

    fn state_locked(self: *Node) MemberState {
        if (self.rollback_pending or self.rolling_back) return .rollback;
        return switch (self.role) {
            .uninitialized => .startup,
            .leader => if (self.writable) .primary else .secondary,
            .follower, .candidate => if (self.engine_open) .secondary else .recovering,
        };
    }

    pub fn member_count(self: *Node) i64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return if (self.config) |c| @intCast(c.members.len) else 1;
    }

    pub fn initialized(self: *Node) bool {
        return self.meta != null;
    }

    // -----------------------------------------------------------------------
    // Leadership changes
    // -----------------------------------------------------------------------

    fn bump_topology(self: *Node) void {
        self.topology_counter += 1;
        self.changed.broadcast(self.io);
    }

    fn reset_election_deadline(self: *Node, now: i64) void {
        const config = self.config orelse return;
        var r: [4]u8 = undefined;
        self.io.random(&r);
        const spread: i64 = @intCast(std.mem.readInt(u32, &r, .little) % @as(u32, @intCast(@max(1, @divTrunc(config.election_timeout_ms, 2)))));
        self.election_deadline_ms = now + config.election_timeout_ms + spread;
    }

    /// Holding mutex. The leader's term is persisted already (by the vote it
    /// gave itself); this only changes volatile state.
    fn become_leader_locked(self: *Node, term: u64) void {
        assert(self.term == term);
        const config = self.config.?;
        self.role = .leader;
        self.leader_index = self.self_index;
        self.writable = false;
        self.term_start = 0;
        const now = now_ms(self.io);
        for (0..config.members.len) |i| {
            const p = &self.peers[i];
            p.next = self.tail.position.index + 1;
            p.match = 0;
            p.sent_commit = 0;
            p.heartbeat_due_ms = 0;
            p.last_ack_ms = now;
            p.poke = true;
        }
        std.log.info("elected primary of '{s}' in term {d}", .{ config.name, term });
        self.bump_topology();
    }

    /// Holding mutex: leave leadership or candidacy for a newer term or a
    /// lost quorum. Persisting a newer term is the caller's, under ledger_lock.
    fn step_down_locked(self: *Node, reason: []const u8) void {
        const was_leader = self.role == .leader;
        self.role = .follower;
        self.writable = false;
        self.term_start = 0;
        if (was_leader) {
            self.leader_index = null;
            std.log.info("stepping down: {s}", .{reason});
        }
        self.reset_election_deadline(now_ms(self.io));
        self.bump_topology();
    }

    /// Persist a newer term seen from a peer and step down. Holding ledger_lock.
    fn observe_term(self: *Node, term: u64) !void {
        if (term <= self.term) return;
        try self.ledger.save_term_vote(term, @splat(0));
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.term = term;
        self.voted_for = @splat(0);
        self.step_down_locked("a newer term was observed");
    }

    pub fn request_rollback(self: *Node) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.rollback_pending = true;
        self.writable = false;
        self.bump_topology();
    }

    /// `replSetStepDown`: hand leadership to a caught-up member and refuse to
    /// campaign for `freeze_ms`.
    pub fn step_down(self: *Node, freeze_ms: i64, catch_up_ms: i64, force: bool) !void {
        const deadline = now_ms(self.io) + catch_up_ms;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.role != .leader) return error.NotWritablePrimary;
        const config = self.config.?;
        while (!force) {
            var caught_up = false;
            for (0..config.members.len) |i| {
                if (i == self.self_index or config.members[i].priority == 0) continue;
                if (self.peers[i].match >= self.tail.position.index) caught_up = true;
            }
            if (caught_up) break;
            const now = now_ms(self.io);
            if (now >= deadline) return error.ExceededTimeLimit;
            self.changed.waitTimeout(self.io, &self.mutex, timeout(@min(deadline - now, 100))) catch {};
            if (self.role != .leader) return error.NotWritablePrimary;
        }
        // No write may be mid-flight across the change: its effects would be
        // published and unjournaled, which only a rollback could undo.
        self.mutex.unlock(self.io);
        self.engine.cluster_gate.lockUncancelable(self.io);
        self.mutex.lockUncancelable(self.io);
        defer self.engine.cluster_gate.unlock(self.io);
        if (self.role != .leader) return error.NotWritablePrimary;
        self.freeze_until_ms = now_ms(self.io) + freeze_ms;
        self.step_down_locked("replSetStepDown");
    }

    pub fn freeze(self: *Node, freeze_ms: i64) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.role == .leader) return error.NotSecondary;
        self.freeze_until_ms = if (freeze_ms == 0) 0 else now_ms(self.io) + freeze_ms;
    }

    // -----------------------------------------------------------------------
    // Incoming peer RPCs
    // -----------------------------------------------------------------------

    pub const VoteRequest = struct {
        term: u64,
        candidate: [16]u8,
        last: journal.Anchor,
        dry_run: bool,
    };

    pub const VoteReply = struct { term: u64, granted: bool, reason: []const u8 = "" };

    pub fn handle_vote(self: *Node, request: VoteRequest) !VoteReply {
        if (!self.ledger_open) return .{ .term = 0, .granted = false, .reason = "not initialized" };
        self.ledger_lock.lockUncancelable(self.io);
        defer self.ledger_lock.unlock(self.io);
        const now = now_ms(self.io);
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (request.term < self.term) return .{ .term = self.term, .granted = false, .reason = "stale term" };
            // A member that has heard from a live leader refuses to help
            // depose it: the pre-vote half that keeps a partitioned member
            // from disrupting the set when it rejoins.
            const config = self.config orelse return .{ .term = self.term, .granted = false, .reason = "no config" };
            const leader_alive = self.role == .leader or
                (self.leader_index != null and now - self.leader_contact_ms < config.election_timeout_ms);
            if (request.dry_run and leader_alive) {
                return .{ .term = self.term, .granted = false, .reason = "a leader is alive" };
            }
            if (!up_to_date(request.last, self.tail)) {
                return .{ .term = self.term, .granted = false, .reason = "candidate log is behind" };
            }
            if (request.dry_run) return .{ .term = self.term, .granted = true };
        }
        try self.observe_term(request.term);
        self.mutex.lockUncancelable(self.io);
        const can_vote = std.mem.allEqual(u8, &self.voted_for, 0) or
            std.mem.eql(u8, &self.voted_for, &request.candidate);
        self.mutex.unlock(self.io);
        if (!can_vote) return .{ .term = self.term, .granted = false, .reason = "already voted" };
        try self.ledger.save_term_vote(request.term, request.candidate);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.voted_for = request.candidate;
        self.reset_election_deadline(now);
        return .{ .term = self.term, .granted = true };
    }

    pub const EntryIn = struct {
        index: u64,
        term: u64,
        kind: journal.Kind,
        checksum: u64,
        payload: []const u8,
    };

    pub const AppendRequest = struct {
        term: u64,
        leader: usize,
        cluster: [16]u8,
        prev: journal.Anchor,
        entries: []const EntryIn,
        commit: u64,
        /// The leader's view of every member: state, applied index and time.
        members: []const Reported = &.{},
    };

    pub const Reported = struct { state: ?MemberState, applied: u64, applied_time: clock.Time };

    pub const AppendReply = struct {
        term: u64,
        success: bool,
        /// On success the last index now matching the leader; on refusal the
        /// highest index the leader may retry from.
        match: u64,
        applied: u64,
        applied_time: clock.Time,
    };

    pub fn handle_append(self: *Node, request: AppendRequest) !AppendReply {
        if (self.meta == null) {
            // Not a member yet: ask the leader to start from the beginning,
            // where the config is, and join on that append.
            if (request.prev.position.index != 0 or request.entries.len == 0) {
                return .{ .term = 0, .success = false, .match = 0, .applied = 0, .applied_time = 0 };
            }
            try self.join(request);
        }
        self.ledger_lock.lockUncancelable(self.io);
        defer self.ledger_lock.unlock(self.io);
        const now = now_ms(self.io);
        if (request.term < self.term) return self.refusal(self.tail.position.index);
        try self.observe_term(request.term);
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (self.role == .leader) {
                // Two leaders cannot share a term; this one is a bug or a lie.
                std.log.err("append from another leader in my own term {d}", .{request.term});
                return self.refusal_locked(0);
            }
            if (self.role == .candidate) self.step_down_locked("a leader of this term exists");
            if (self.leader_index != request.leader) {
                self.leader_index = request.leader;
                self.bump_topology();
            }
            self.leader_contact_ms = now;
            self.reset_election_deadline(now);
            for (request.members, 0..) |reported, i| {
                if (i >= members_max or i == self.self_index) continue;
                self.peers[i].reported_state = reported.state;
                self.peers[i].reported_ms = if (reported.state != null) now else 0;
                self.peers[i].applied = reported.applied;
                self.peers[i].applied_time = reported.applied_time;
            }
        }
        const journal_tail = self.ledger.journal.tail.position.index;
        if (request.prev.position.index > journal_tail) return self.refusal(journal_tail);
        if (request.prev.position.index > 0) {
            const mine = try self.ledger.journal.anchor(request.prev.position.index);
            if (!std.meta.eql(mine, request.prev)) {
                return self.refusal(request.prev.position.index - 1);
            }
        }
        var appended = false;
        var last = request.prev.position.index;
        var entries = request.entries;
        if (self.failpoints) |fp| {
            if (entries.len > 0 and fp.active(self.io, .stopReplProducer)) entries = &.{};
        }
        for (entries) |entry| {
            if (entry.index != last + 1) return error.PeerProtocol;
            if (entry.index <= self.ledger.journal.tail.position.index) {
                const mine = try self.ledger.journal.anchor(entry.index);
                if (mine.position.term == entry.term and mine.checksum == entry.checksum) {
                    last = entry.index;
                    continue;
                }
                try self.truncate_suffix(entry.index - 1);
            }
            try self.ledger.append(.{ .index = entry.index, .term = entry.term }, entry.kind, entry.payload);
            const mine = self.ledger.journal.tail;
            if (mine.checksum != entry.checksum) {
                // The bytes chained to a different history than the leader's:
                // never acknowledge them.
                try self.truncate_suffix(entry.index - 1);
                return error.ReplicationChecksumMismatch;
            }
            appended = true;
            last = entry.index;
        }
        if (appended) try self.ledger.sync();
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.refresh_tail();
        const new_commit = @min(request.commit, last);
        if (new_commit > self.commit_index) {
            self.commit_index = new_commit;
            self.refresh_commit_time_locked();
            self.changed.broadcast(self.io);
        }
        return .{
            .term = self.term,
            .success = true,
            .match = last,
            .applied = self.applied_index,
            .applied_time = self.applied_time,
        };
    }

    fn refusal(self: *Node, retry_from: u64) AppendReply {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.refusal_locked(retry_from);
    }

    fn refusal_locked(self: *Node, retry_from: u64) AppendReply {
        return .{
            .term = self.term,
            .success = false,
            .match = retry_from,
            .applied = self.applied_index,
            .applied_time = self.applied_time,
        };
    }

    /// Remove a losing suffix. Anything already applied to the Engine forces
    /// a rebuild of it from what remains. Holding ledger_lock.
    fn truncate_suffix(self: *Node, keep: u64) !void {
        try self.ledger.truncate_after(keep);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.refresh_tail();
        if (self.applied_index > keep) {
            std.log.warn("a losing branch after index {d} was applied; this member rolls back", .{keep});
            self.rollback_pending = true;
            self.writable = false;
            self.bump_topology();
        }
        if (self.commit_index > keep) self.commit_index = keep;
    }

    /// An uninitialized member accepting its first append: the leader's
    /// cluster identity, a member identity of its own, and an empty ledger the
    /// append then fills from index 1.
    fn join(self: *Node, request: AppendRequest) !void {
        if (request.prev.position.index != 0 or request.entries.len == 0 or
            request.entries[0].kind != .config)
        {
            return error.NotYetInitialized;
        }
        var why: []const u8 = "";
        var config = try parse_config(self.gpa, request.entries[0].payload, self.options.set_name, &why);
        errdefer config.deinit();
        if (config.find(self.options.me) == null) return error.NotInReplicaSetConfig;
        try self.create_member(.{
            .cluster = request.cluster,
            .member = meta_mod.random_uuid(self.io),
            .generation = meta_mod.random_uuid(self.io),
        });
        try self.adopt_config(config);
        self.engine_lock.lockUncancelable(self.io);
        defer self.engine_lock.unlock(self.io);
        try self.open_engine();
        std.log.info("joined replica set '{s}'", .{self.options.set_name});
    }

    /// Holding mutex: mirror the journal's tail and durable position.
    fn refresh_tail(self: *Node) void {
        const t = self.ledger.journal.tail;
        self.tail = .{ .position = t.position, .checksum = t.checksum };
        self.durable_index = self.ledger.journal.durable.index;
    }

    pub fn cluster_id(self: *Node) [16]u8 {
        return self.meta.?.cluster;
    }

    // -----------------------------------------------------------------------
    // The leader's commit rule
    // -----------------------------------------------------------------------

    /// Holding mutex. The highest index a majority holds durably, counted only
    /// from this term's first entry (Raft's current-term rule).
    fn advance_commit_locked(self: *Node) void {
        if (self.role != .leader or self.term_start == 0) return;
        const config = self.config orelse return;
        var matches: [members_max]u64 = undefined;
        for (0..config.members.len) |i| {
            matches[i] = if (i == self.self_index) self.durable_index else self.peers[i].match;
        }
        const candidate = quorum_index(matches[0..config.members.len], config.majority());
        if (candidate < self.term_start or candidate <= self.commit_index) return;
        self.commit_index = candidate;
        self.refresh_commit_time_locked();
        if (!self.writable and self.commit_index >= self.term_start) {
            self.writable = true;
            std.log.info("primary is writable from index {d}", .{self.term_start});
            self.bump_topology();
        }
        self.wake_peers_locked();
        self.changed.broadcast(self.io);
    }

    fn wake_peers_locked(self: *Node) void {
        for (&self.peers) |*p| p.poke = true;
        self.changed.broadcast(self.io);
    }

    // -----------------------------------------------------------------------
    // Background work: the timer, the applier and one worker per peer
    // -----------------------------------------------------------------------

    /// Spawn the member's background work into the server's group, on the
    /// server's `io` (the one the group is joined and canceled with).
    pub fn start(self: *Node, group: *std.Io.Group, io: std.Io) void {
        group.async(io, timer_main, .{self});
        group.async(io, applier_main, .{self});
        for (0..members_max) |i| group.async(io, peer_main, .{ self, i });
    }

    fn timer_main(self: *Node) error{Canceled}!void {
        while (true) {
            try std.Io.sleep(self.io, .fromMilliseconds(20), .awake);
            const now = now_ms(self.io);
            for (&self.peers) |*p| p.client.expire(now);
            self.tick(now) catch |err| {
                std.log.warn("election step failed: {s}", .{@errorName(err)});
            };
        }
    }

    fn tick(self: *Node, now: i64) !void {
        var start_real = false;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            const config = self.config orelse return;
            if (self.fenced or self.rollback_pending or self.rolling_back or !self.engine_open) return;
            switch (self.role) {
                .uninitialized => return,
                .leader => {
                    // A leader that a majority has not answered within the
                    // election timeout cannot commit anything; stop taking
                    // writes it could only lose.
                    var reachable: usize = 1;
                    for (0..config.members.len) |i| {
                        if (i == self.self_index) continue;
                        if (now - self.peers[i].last_ack_ms < config.election_timeout_ms) reachable += 1;
                    }
                    if (reachable < config.majority()) self.step_down_locked("lost contact with a majority");
                    return;
                },
                .candidate => {
                    if (self.votes >= config.majority()) {
                        if (self.election_dry_run) {
                            start_real = true;
                        } else {
                            self.become_leader_locked(self.term);
                            return;
                        }
                    } else if (now - self.election_started_ms > config.election_timeout_ms) {
                        self.role = .follower;
                        self.reset_election_deadline(now);
                        return;
                    } else return;
                },
                .follower => {
                    if (config.members[self.self_index].priority == 0) return;
                    // The only voter has nobody to wait for: it elects itself at
                    // once, which is how a one-member set comes back after a
                    // restart without an election timeout of unavailability.
                    const alone = config.members.len == 1;
                    if (!alone and now < self.election_deadline_ms) return;
                    if (now < self.freeze_until_ms) return;
                    // Dry run first: no term is spent unless a majority would vote.
                    self.role = .candidate;
                    self.election_dry_run = true;
                    self.election_round += 1;
                    self.election_started_ms = now;
                    self.votes = 1;
                    self.leader_index = null;
                    self.wake_peers_locked();
                    if (config.members.len == 1) start_real = true else return;
                },
            }
        }
        if (start_real) try self.start_election(now);
    }

    /// Spend a term: vote for ourselves durably, then ask the peers.
    fn start_election(self: *Node, now: i64) !void {
        self.ledger_lock.lockUncancelable(self.io);
        defer self.ledger_lock.unlock(self.io);
        const term = self.term + 1;
        try self.ledger.save_term_vote(term, self.meta.?.member);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.term = term;
        self.voted_for = self.meta.?.member;
        self.role = .candidate;
        self.election_dry_run = false;
        self.election_round += 1;
        self.election_started_ms = now;
        self.votes = 1;
        std.log.info("standing for election in term {d}", .{term});
        if (self.config.?.members.len == 1) {
            self.become_leader_locked(term);
            return;
        }
        self.wake_peers_locked();
    }

    fn applier_main(self: *Node) error{Canceled}!void {
        while (true) {
            const work = blk: {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                while (true) {
                    if (self.rollback_pending and !self.rolling_back) break :blk Work.rollback;
                    if (self.engine_open and !self.fenced and !self.rolling_back) {
                        if (self.role == .leader and self.term_start == 0) break :blk Work.drain;
                        if (self.role != .leader and self.commit_index > self.applied_index) {
                            break :blk Work.apply;
                        }
                    }
                    self.changed.waitTimeout(self.io, &self.mutex, timeout(200)) catch |err| switch (err) {
                        error.Canceled => return error.Canceled,
                        else => {},
                    };
                }
            };
            switch (work) {
                .rollback => self.roll_back(),
                .apply => self.apply_committed() catch |err| {
                    if (err == error.ApplyDeferred) {
                        try self.defer_apply();
                        continue;
                    }
                    std.log.err("applying the journal failed ({s}); rebuilding this member", .{@errorName(err)});
                    self.request_rollback();
                },
                .drain => self.open_term() catch |err| {
                    if (err == error.ApplyDeferred) {
                        try self.defer_apply();
                        continue;
                    }
                    std.log.err("opening the leader's term failed ({s})", .{@errorName(err)});
                    self.mutex.lockUncancelable(self.io);
                    defer self.mutex.unlock(self.io);
                    if (self.role == .leader) self.step_down_locked("could not open its term");
                },
            }
            self.nominate_commit();
        }
    }

    const Work = enum { rollback, apply, drain };

    /// The prepared path could not apply the next entry yet and changed
    /// nothing: wait, then try again. A member short of disk or memory falls
    /// behind instead of rebuilding into the same shortage.
    fn defer_apply(self: *Node) error{Canceled}!void {
        const now = now_ms(self.io);
        if (now - self.deferred_log_ms >= 10_000) {
            self.deferred_log_ms = now;
            std.log.warn("applying journal entry {d} deferred ({s}); retrying", .{
                self.engine.applied.position.index + 1,
                @errorName(self.deferred_cause),
            });
        }
        try std.Io.sleep(self.io, .fromMilliseconds(250), .awake);
    }

    /// Apply every committed entry this member has not, one outcome at a time,
    /// each under the gate and the catalog held exclusively.
    fn apply_committed(self: *Node) !void {
        try self.engine_lock.lockShared(self.io);
        defer self.engine_lock.unlockShared(self.io);
        while (true) {
            const target = blk: {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                if (self.rollback_pending or self.role == .leader or !self.engine_open) return;
                break :blk self.commit_index;
            };
            if (self.applied_index_now() >= target) return;
            try self.apply_next();
        }
    }

    /// Apply journal entry `applied + 1`: prepared when it holds only document
    /// actions, else redone under the catalog held exclusively.
    fn apply_next(self: *Node) !void {
        try self.engine.cluster_gate.lock(self.io);
        defer self.engine.cluster_gate.unlock(self.io);
        const index = self.engine.applied.position.index + 1;
        const entry = blk: {
            self.ledger_lock.lockUncancelable(self.io);
            defer self.ledger_lock.unlock(self.io);
            const anchor = try self.ledger.journal.anchor(index);
            const read = try self.ledger.journal.read(index);
            @memcpy(self.apply_buf[0..read.payload.len], read.payload);
            break :blk .{ .anchor = anchor, .kind = read.kind, .len = read.payload.len };
        };
        self.engine.feed.set_stamp(self.io, index);
        const payload = self.apply_buf[0..entry.len];
        if (try self.preparable(entry.kind, payload)) {
            try self.apply_prepared(entry.anchor, entry.kind, payload);
        } else {
            try self.engine.lock_catalog(true);
            defer self.engine.unlock_catalog(true);
            try self.applier.redo_entry(self.engine, entry.anchor, entry.kind, payload);
        }
        const time: clock.Time = if (entry.kind.carries_outcome() and payload.len >= outcome.header_len)
            std.mem.readInt(u64, payload[24..32], .little)
        else
            0;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.note_applied_locked(index, time);
        self.changed.broadcast(self.io);
    }

    /// Holding the gate, which owns `scratch`.
    fn preparable(self: *Node, kind: journal.Kind, payload: []const u8) !bool {
        if (!kind.carries_outcome()) return false;
        return prepare.supports(try outcome.open(kind, payload, self.scratch));
    }

    fn apply_prepared(self: *Node, anchor: journal.Anchor, kind: journal.Kind, payload: []const u8) !void {
        self.try_prepared(anchor, kind, payload) catch |err| {
            if (self.engine.replication_fenced) self.fatal("redo record", err);
            if (!deferrable(err)) return err;
            // A transaction left open from this member's own term as primary
            // can never commit now; mongod aborts it at the step-down.
            if (err == error.SessionBusy) _ = self.engine.sessions.abort_transactions(self.io, null);
            self.deferred_cause = err;
            return error.ApplyDeferred;
        };
    }

    fn try_prepared(self: *Node, anchor: journal.Anchor, kind: journal.Kind, payload: []const u8) !void {
        if (self.failpoints) |fp| {
            if (fp.fire(self.io, .mfPreparedApplyNoSpace)) return error.NoSpaceLeft;
        }
        try self.gate.apply_durable(anchor, kind, payload);
    }

    /// What the prepared path refuses before it persists anything and a later
    /// attempt can outlive. Anything else means this member's memory and its
    /// journal disagree, which only a rebuild repairs.
    fn deferrable(err: anyerror) bool {
        return switch (err) {
            error.OutOfMemory, error.NoSpaceLeft, error.SessionBusy, error.TooManySessions => true,
            else => false,
        };
    }

    /// A new leader applies everything it holds -- entries it received but
    /// had not applied as a follower -- then opens its term with a no-op. It
    /// becomes writable when that no-op commits (`advance_commit_locked`).
    fn open_term(self: *Node) !void {
        try self.engine_lock.lockShared(self.io);
        defer self.engine_lock.unlockShared(self.io);
        while (true) {
            const done = blk: {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                if (self.role != .leader) return;
                break :blk self.applied_index >= self.tail.position.index;
            };
            if (done) break;
            try self.apply_next();
        }
        try self.engine.cluster_gate.lock(self.io);
        defer self.engine.cluster_gate.unlock(self.io);
        // Only a lost leadership can fail it, and then there is no term to open.
        const anchor = self.append_own(.noop, noop_payload, 0) catch return;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.role != .leader) return;
        self.term_start = anchor.position.index;
        self.advance_commit_locked();
    }

    /// Branch repair: fence the Engine, rebuild it from the retained journal,
    /// and come back as a secondary.
    fn roll_back(self: *Node) void {
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            self.rolling_back = true;
            if (self.role == .leader) self.step_down_locked("rolling back");
        }
        std.log.warn("rolling back: rebuilding the Engine from the journal", .{});
        self.engine_lock.lockUncancelable(self.io);
        defer self.engine_lock.unlock(self.io);
        self.rebuild_engine() catch |err| self.fatal("rollback rebuild", err);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.rollback_pending = false;
        self.rolling_back = false;
        self.applied_index = self.engine.applied.position.index;
        self.applied_time = self.engine.clock.read(self.io);
        if (self.commit_index > self.tail.position.index) self.commit_index = self.tail.position.index;
        self.refresh_commit_time_locked();
        std.log.info("rollback complete at index {d}", .{self.applied_index});
        self.bump_topology();
    }

    /// Protect the committed prefix on disk, at most once a second: a
    /// nominated anchor fences any later truncation below it.
    fn nominate_commit(self: *Node) void {
        const index = blk: {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            const now = now_ms(self.io);
            if (self.commit_index <= self.nominated_index or now - self.nominated_ms < 1000) return;
            if (self.commit_index > self.durable_index) return;
            self.nominated_ms = now;
            break :blk self.commit_index;
        };
        self.ledger_lock.lockUncancelable(self.io);
        defer self.ledger_lock.unlock(self.io);
        if (index > self.ledger.journal.tail.position.index) return;
        self.ledger.nominate_commit(index) catch |err| self.fatal("commit nomination", err);
        self.nominated_index = index;
    }

    fn peer_main(self: *Node, slot: usize) error{Canceled}!void {
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        while (true) {
            _ = arena.reset(.retain_capacity);
            const action = self.next_action(slot) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
            };
            const sent = switch (action) {
                .vote => |request| self.ask_vote(slot, request, arena.allocator()),
                .append => self.send_append(slot, arena.allocator()),
            };
            sent catch |err| {
                std.log.debug("peer {d} call failed: {s}", .{ slot, @errorName(err) });
                self.back_off(slot);
            };
        }
    }

    const Action = union(enum) { vote: VoteRequest, append };

    fn next_action(self: *Node, slot: usize) error{Canceled}!Action {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        while (true) {
            const now = now_ms(self.io);
            var wait_ms: i64 = 200;
            if (self.config) |config| {
                if (slot < config.members.len and slot != self.self_index and !self.rolling_back) {
                    const p = &self.peers[slot];
                    switch (self.role) {
                        .candidate => if (p.asked_round != self.election_round) {
                            p.asked_round = self.election_round;
                            return .{ .vote = .{
                                .term = if (self.election_dry_run) self.term + 1 else self.term,
                                .candidate = self.meta.?.member,
                                .last = self.tail,
                                .dry_run = self.election_dry_run,
                            } };
                        },
                        .leader => {
                            if (now < p.retry_after_ms) {
                                wait_ms = p.retry_after_ms - now;
                            } else if (p.next <= self.tail.position.index or
                                p.sent_commit < self.commit_index or now >= p.heartbeat_due_ms)
                            {
                                return .append;
                            } else wait_ms = @max(1, p.heartbeat_due_ms - now);
                        },
                        else => {},
                    }
                    if (p.poke) {
                        p.poke = false;
                        continue;
                    }
                }
            }
            self.changed.waitTimeout(self.io, &self.mutex, timeout(@min(wait_ms, 200))) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                else => {},
            };
        }
    }

    fn back_off(self: *Node, slot: usize) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const interval = if (self.config) |c| c.heartbeat_interval_ms else 500;
        self.peers[slot].retry_after_ms = now_ms(self.io) + @min(interval, 500);
    }

    fn rpc_timeout_ms(self: *Node) i64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const config = self.config orelse return 1000;
        return @max(500, @divTrunc(config.election_timeout_ms, 2));
    }

    fn ask_vote(self: *Node, slot: usize, request: VoteRequest, arena: std.mem.Allocator) !void {
        var last: [3]bson.Pair = undefined;
        put_anchor(&last, request.last);
        const reply = try self.peers[slot].client.call(arena, &.{
            .{ .key = "mfReplVote", .value = .{ .int32 = 1 } },
            .{ .key = "setName", .value = .{ .string = self.options.set_name } },
            .{ .key = "term", .value = .{ .int64 = @intCast(request.term) } },
            .{ .key = "candidate", .value = .{ .binary = .{ .subtype = 4, .data = &request.candidate } } },
            .{ .key = "last", .value = .{ .doc = &last } },
            .{ .key = "dryRun", .value = .{ .bool = request.dry_run } },
            .{ .key = "$db", .value = .{ .string = "admin" } },
        }, self.rpc_timeout_ms());
        try peer_mod.expect_ok(reply);
        const term: u64 = @intCast(int_field(reply, "term") orelse return error.PeerProtocol);
        const granted = switch (reply.get("granted") orelse return error.PeerProtocol) {
            .bool => |b| b,
            else => return error.PeerProtocol,
        };
        if (term > self.term_now()) {
            self.ledger_lock.lockUncancelable(self.io);
            defer self.ledger_lock.unlock(self.io);
            self.observe_term(term) catch |err| self.fatal("term persistence", err);
            return;
        }
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.peers[slot].last_ack_ms = now_ms(self.io);
        const round_term = if (self.election_dry_run) self.term + 1 else self.term;
        if (self.role == .candidate and granted and request.term == round_term and
            request.dry_run == self.election_dry_run)
        {
            self.votes += 1;
        }
    }

    fn term_now(self: *Node) u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.term;
    }

    /// One AppendEntries: everything from the peer's next index up to the
    /// batch bound, or nothing as a heartbeat.
    fn send_append(self: *Node, slot: usize, arena: std.mem.Allocator) !void {
        const plan = blk: {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (self.role != .leader) return;
            const p = &self.peers[slot];
            p.heartbeat_due_ms = now_ms(self.io) + self.config.?.heartbeat_interval_ms;
            break :blk .{
                .term = self.term,
                .next = p.next,
                .commit = self.commit_index,
                .leader = self.self_index,
            };
        };
        const built = self.build_entries(arena, plan.next) catch |err| {
            std.log.warn("could not read the journal for a peer: {s}", .{@errorName(err)});
            return err;
        };
        var prev: [3]bson.Pair = undefined;
        put_anchor(&prev, built.prev);
        const members = try self.member_summary(arena);
        const reply = try self.peers[slot].client.call(arena, &.{
            .{ .key = "mfReplAppend", .value = .{ .int32 = 1 } },
            .{ .key = "setName", .value = .{ .string = self.options.set_name } },
            .{ .key = "term", .value = .{ .int64 = @intCast(plan.term) } },
            .{ .key = "leader", .value = .{ .int32 = @intCast(plan.leader) } },
            .{ .key = "cluster", .value = .{ .binary = .{ .subtype = 4, .data = &self.meta.?.cluster } } },
            .{ .key = "prev", .value = .{ .doc = &prev } },
            .{ .key = "entries", .value = .{ .array = built.entries } },
            .{ .key = "commit", .value = .{ .int64 = @intCast(plan.commit) } },
            .{ .key = "members", .value = .{ .array = members } },
            .{ .key = "$db", .value = .{ .string = "admin" } },
        }, self.rpc_timeout_ms());
        try peer_mod.expect_ok(reply);
        const term: u64 = @intCast(int_field(reply, "term") orelse return error.PeerProtocol);
        if (term > plan.term) {
            self.ledger_lock.lockUncancelable(self.io);
            defer self.ledger_lock.unlock(self.io);
            self.observe_term(term) catch |err| self.fatal("term persistence", err);
            return;
        }
        const success = switch (reply.get("success") orelse return error.PeerProtocol) {
            .bool => |b| b,
            else => return error.PeerProtocol,
        };
        const match: u64 = @intCast(@max(0, int_field(reply, "match") orelse return error.PeerProtocol));
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.role != .leader or self.term != plan.term) return;
        const p = &self.peers[slot];
        p.last_ack_ms = now_ms(self.io);
        p.applied = @intCast(@max(0, int_field(reply, "applied") orelse 0));
        p.applied_time = @bitCast(int_field(reply, "appliedTime") orelse 0);
        if (success) {
            p.match = @max(p.match, match);
            p.next = p.match + 1;
            p.sent_commit = plan.commit;
            self.advance_commit_locked();
        } else {
            p.next = @max(1, @min(p.next - 1, match + 1));
            p.poke = true;
        }
        self.changed.broadcast(self.io);
    }

    /// `[state, applied, appliedTime]` per member, state -1 when the leader
    /// cannot reach it.
    fn member_summary(self: *Node, arena: std.mem.Allocator) ![]const bson.Value {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const config = self.config orelse return &.{};
        const now = now_ms(self.io);
        const out = try arena.alloc(bson.Value, config.members.len);
        for (out, 0..) |*value, i| {
            const own = i == self.self_index;
            const p = &self.peers[i];
            const alive = own or (p.last_ack_ms != 0 and now - p.last_ack_ms < config.election_timeout_ms);
            const state: i32 = if (!alive) -1 else if (own) @backingInt(self.state_locked()) else @backingInt(MemberState.secondary);
            const triple = try arena.alloc(bson.Value, 3);
            triple[0] = .{ .int32 = state };
            triple[1] = .{ .int64 = @intCast(if (own) self.applied_index else p.applied) };
            triple[2] = .{ .int64 = @bitCast(if (own) self.applied_time else p.applied_time) };
            value.* = .{ .array = triple };
        }
        return out;
    }

    const Built = struct { prev: journal.Anchor, entries: []const bson.Value };

    fn build_entries(self: *Node, arena: std.mem.Allocator, next: u64) !Built {
        self.ledger_lock.lockUncancelable(self.io);
        defer self.ledger_lock.unlock(self.io);
        const prev = try self.ledger.journal.anchor(next - 1);
        var entries: std.ArrayListUnmanaged(bson.Value) = .empty;
        var bytes: usize = 0;
        var index = next;
        const durable = self.ledger.journal.durable.index;
        while (index <= durable and entries.items.len < batch_entries_max) : (index += 1) {
            const entry = try self.ledger.journal.read(index);
            if (entries.items.len > 0 and bytes + entry.payload.len > batch_bytes_max) break;
            const fields = try arena.alloc(bson.Pair, 5);
            fields[0] = .{ .key = "i", .value = .{ .int64 = @intCast(entry.position.index) } };
            fields[1] = .{ .key = "t", .value = .{ .int64 = @intCast(entry.position.term) } };
            fields[2] = .{ .key = "k", .value = .{ .int32 = @intCast(@backingInt(entry.kind)) } };
            fields[3] = .{ .key = "c", .value = .{ .int64 = @bitCast(entry.checksum) } };
            fields[4] = .{ .key = "p", .value = .{ .binary = .{ .subtype = 0, .data = try arena.dupe(u8, entry.payload) } } };
            try entries.append(arena, .{ .doc = fields });
            bytes += entry.payload.len;
        }
        return .{ .prev = prev, .entries = entries.items };
    }
};

/// The leader's term-opening entry. A journal payload is never empty.
pub const noop_payload: []const u8 = &[_]u8{ 5, 0, 0, 0, 0 };

/// The highest index `majority` of these members hold: sorted descending, the
/// majority-th one. Sorts `matches` in place.
pub fn quorum_index(matches: []u64, majority: usize) u64 {
    assert(majority >= 1 and majority <= matches.len);
    std.mem.sort(u64, matches, {}, std.sort.desc(u64));
    return matches[majority - 1];
}

/// Raft's "at least as up to date": a later last term wins, then a longer log.
fn up_to_date(candidate: journal.Anchor, mine: journal.Anchor) bool {
    if (candidate.position.term != mine.position.term) return candidate.position.term > mine.position.term;
    return candidate.position.index >= mine.position.index;
}

pub fn put_anchor(out: *[3]bson.Pair, anchor: journal.Anchor) void {
    out[0] = .{ .key = "i", .value = .{ .int64 = @intCast(anchor.position.index) } };
    out[1] = .{ .key = "t", .value = .{ .int64 = @intCast(anchor.position.term) } };
    out[2] = .{ .key = "c", .value = .{ .int64 = @bitCast(anchor.checksum) } };
}

pub fn read_anchor(value: bson.Value) ?journal.Anchor {
    const pairs = switch (value) {
        .doc => |d| d,
        else => return null,
    };
    const index = int_pair(pairs, "i") orelse return null;
    const term = int_pair(pairs, "t") orelse return null;
    const checksum = int_pair(pairs, "c") orelse return null;
    if (index < 0 or term < 0) return null;
    return .{
        .position = .{ .index = @intCast(index), .term = @intCast(term) },
        .checksum = @bitCast(checksum),
    };
}

pub fn int_field(doc: bson.Document, name: []const u8) ?i64 {
    return int_pair(doc.pairs, name);
}

pub fn int_pair(pairs: []const bson.Pair, name: []const u8) ?i64 {
    return switch (bson.get_pair(pairs, name) orelse return null) {
        .int32 => |v| v,
        .int64 => |v| v,
        else => null,
    };
}

fn timeout(ms: i64) std.Io.Timeout {
    return .{ .duration = .{ .raw = .fromMilliseconds(@max(1, ms)), .clock = .awake } };
}

pub fn now_ms(io: std.Io) i64 {
    return std.Io.Timestamp.now(io, .real).toMilliseconds();
}

const testing = std.testing;

fn test_config(gpa: std.mem.Allocator, pairs: []const bson.Pair) ![]u8 {
    var out: std.ArrayListUnmanaged(u8) = .empty;
    errdefer out.deinit(gpa);
    try bson.write_doc(pairs, gpa, &out);
    return out.toOwnedSlice(gpa);
}

/// A member document whose pairs live in `storage`, which the caller keeps.
fn test_member(storage: *[2]bson.Pair, id: i32, host: []const u8) bson.Value {
    storage.* = .{
        .{ .key = "_id", .value = .{ .int32 = id } },
        .{ .key = "host", .value = .{ .string = host } },
    };
    return .{ .doc = storage };
}

test "replica set config: a valid three-member config parses with its settings" {
    var m: [3][2]bson.Pair = undefined;
    const members = [_]bson.Value{
        test_member(&m[0], 0, "127.0.0.1:1"),
        test_member(&m[1], 1, "127.0.0.1:2"),
        test_member(&m[2], 2, "localhost:3"),
    };
    const bytes = try test_config(testing.allocator, &.{
        .{ .key = "_id", .value = .{ .string = "rs" } },
        .{ .key = "version", .value = .{ .int32 = 3 } },
        .{ .key = "members", .value = .{ .array = &members } },
        .{ .key = "settings", .value = .{ .doc = &.{
            .{ .key = "electionTimeoutMillis", .value = .{ .int32 = 1000 } },
            .{ .key = "heartbeatIntervalMillis", .value = .{ .int32 = 100 } },
        } } },
    });
    defer testing.allocator.free(bytes);
    var why: []const u8 = "";
    var config = try parse_config(testing.allocator, bytes, "rs", &why);
    defer config.deinit();
    try testing.expectEqual(@as(usize, 3), config.members.len);
    try testing.expectEqual(@as(usize, 2), config.majority());
    try testing.expectEqual(@as(i32, 3), config.version);
    try testing.expectEqual(@as(i64, 1000), config.election_timeout_ms);
    try testing.expectEqual(@as(?usize, 2), config.find("127.0.0.1:3"));
    try testing.expectEqual(@as(?usize, null), config.find("127.0.0.1:4"));
}

test "replica set config: what is not implemented is refused, never ignored" {
    var m: [5][2]bson.Pair = undefined;
    const two = [_]bson.Value{ test_member(&m[0], 0, "127.0.0.1:1"), test_member(&m[1], 0, "127.0.0.1:2") };
    const dup_host = [_]bson.Value{ test_member(&m[2], 0, "127.0.0.1:1"), test_member(&m[3], 1, "localhost:1") };
    const arbiter = [_]bson.Value{.{ .doc = &.{
        .{ .key = "_id", .value = .{ .int32 = 0 } },
        .{ .key = "host", .value = .{ .string = "h:1" } },
        .{ .key = "arbiterOnly", .value = .{ .bool = true } },
    } }};
    const one = [_]bson.Value{test_member(&m[4], 0, "h:1")};
    const cases = [_][]const bson.Pair{
        &.{ .{ .key = "_id", .value = .{ .string = "other" } }, .{ .key = "members", .value = .{ .array = &one } } },
        &.{ .{ .key = "_id", .value = .{ .string = "rs" } }, .{ .key = "members", .value = .{ .array = &two } } },
        &.{ .{ .key = "_id", .value = .{ .string = "rs" } }, .{ .key = "members", .value = .{ .array = &dup_host } } },
        &.{ .{ .key = "_id", .value = .{ .string = "rs" } }, .{ .key = "members", .value = .{ .array = &arbiter } } },
        &.{ .{ .key = "_id", .value = .{ .string = "rs" } }, .{ .key = "members", .value = .{ .array = &.{} } } },
        &.{
            .{ .key = "_id", .value = .{ .string = "rs" } },
            .{ .key = "members", .value = .{ .array = &one } },
            .{ .key = "writeConcernMajorityJournalDefault", .value = .{ .bool = true } },
        },
        &.{
            .{ .key = "_id", .value = .{ .string = "rs" } },
            .{ .key = "members", .value = .{ .array = &one } },
            .{ .key = "settings", .value = .{ .doc = &.{.{ .key = "heartbeatIntervalMillis", .value = .{ .int32 = 9000 } }} } },
        },
    };
    for (cases) |pairs| {
        const bytes = try test_config(testing.allocator, pairs);
        defer testing.allocator.free(bytes);
        var why: []const u8 = "";
        if (parse_config(testing.allocator, bytes, "rs", &why)) |config| {
            var c = config;
            c.deinit();
            return error.TestExpectedRefusal;
        } else |err| {
            try testing.expectEqual(error.InvalidReplicaSetConfig, err);
            try testing.expect(why.len > 0);
        }
    }
}

test "same_host: one member, two loopback spellings, never two ports" {
    try testing.expect(same_host("localhost:27017", "127.0.0.1:27017"));
    try testing.expect(same_host("db1:27017", "db1:27017"));
    try testing.expect(!same_host("localhost:27017", "127.0.0.1:27018"));
    try testing.expect(!same_host("db1:27017", "db2:27017"));
}

test "a vote goes only to a log at least as up to date" {
    const a = journal.Anchor{ .position = .{ .index = 10, .term = 2 } };
    try testing.expect(up_to_date(.{ .position = .{ .index = 3, .term = 3 } }, a));
    try testing.expect(up_to_date(.{ .position = .{ .index = 10, .term = 2 } }, a));
    try testing.expect(!up_to_date(.{ .position = .{ .index = 9, .term = 2 } }, a));
    try testing.expect(!up_to_date(.{ .position = .{ .index = 50, .term = 1 } }, a));
}

test "the commit index is what a majority holds" {
    var three = [_]u64{ 7, 3, 5 };
    try testing.expectEqual(@as(u64, 5), quorum_index(&three, 2));
    var five = [_]u64{ 1, 9, 9, 2, 4 };
    try testing.expectEqual(@as(u64, 4), quorum_index(&five, 3));
    var alone = [_]u64{11};
    try testing.expectEqual(@as(u64, 11), quorum_index(&alone, 1));
}
