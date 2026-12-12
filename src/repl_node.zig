//! A replica set member: Raft over the retained journal, the leader's outcome
//! capture, the follower's applier, elections and branch repair. The design is
//! docs/P4_CLUSTER_DESIGN_REVIEW.md; the storage layers beneath it are the
//! journal (`repl_journal`), the term/vote/commit store (`repl_state`), their
//! coupling (`repl_ledger`) and the Engine's journal-bound recovery
//! (`repl_recovery`).
//!
//! **Lock order** (locks are always taken in this order): `engine_lock` (shared
//! by every command, exclusive to rebuild the Engine) -> `Engine.cluster_gate`
//! (every mutation) -> the Engine's catalog and collection locks ->
//! `snapshot_lock` -> `ledger_lock` (every journal/state operation) -> `mutex`
//! (volatile Raft state, a leaf; no I/O is done while holding it).
const std = @import("std");
const bson = @import("bson.zig");
const db = @import("db.zig");
const journal = @import("repl_journal.zig");
const ledger_mod = @import("repl_ledger.zig");
const member_storage = @import("repl_member_storage.zig");
const snapshot_store = @import("repl_snapshot_store.zig");
const snapshot_builder = @import("repl_snapshot_builder.zig");
const snapshot_generation = @import("repl_snapshot_generation.zig");
const snapshot_cleanup = @import("repl_snapshot_cleanup.zig");
const snapshot_transfer = @import("repl_snapshot_transfer.zig");
const snapshot_sender = @import("repl_snapshot_sender.zig");
const snapshot_policy = @import("repl_snapshot_policy.zig");
const outcome = @import("repl_outcome.zig");
const recovery = @import("repl_recovery.zig");
const recovery_fixture = @import("repl_recovery_fixture.zig");
const apply_mod = @import("repl_apply.zig");
const prepare = @import("repl_prepare.zig");
const capture_mod = @import("repl_capture.zig");
const repl_sessions = @import("repl_sessions.zig");
const repl_redo = @import("repl_redo.zig");
const session = @import("session.zig");
const meta_mod = @import("repl_meta.zig");
const peer_mod = @import("repl_peer.zig");
const peer_codec = @import("repl_peer_codec.zig");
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
    snapshot_policy: snapshot_policy.Policy = .{},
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
    /// positive priorities is not implemented; the review records this.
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

/// Parse and validate `replSetInitiate`'s document. Refuses what this
/// implementation does not do instead of ignoring it.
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
    /// Contact stays independent of journal/transfer RPCs and their disk waits.
    heartbeat_client: peer_mod.Client,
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
    snapshots: member_storage.Storage,
    /// Serializes Store buffers and installation. The single job lock is
    /// acquired without Engine locks and released after every source is closed.
    snapshot_lock: std.Io.Mutex = .init,
    snapshot_job_lock: std.Io.Mutex = .init,
    incoming: snapshot_transfer.Receiver = .{},
    /// Guarded by snapshot_lock. A source keeps the tail above each leased B.
    source_leases: [members_max]?snapshot_sender.Lease = @splat(null),
    /// A due job has priority over replacement source leases, never live ones.
    /// Guarded by snapshot_lock; ordinary append/refusal contact still runs.
    snapshot_wanted: bool = false,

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
    /// Immutable after config adoption; contact never reads mutable disk identity.
    configured_cluster: [16]u8 = @splat(0),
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
        try options.snapshot_policy.validate();
        if (options.journal_bytes_max > std.math.maxInt(i64)) return error.InvalidJournalBound;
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
        const found = try meta_mod.load(io, dir);
        const active_path = try meta_mod.storage_path(
            gpa,
            repl_dir_path,
            if (found) |value| value.storage else null,
        );
        defer gpa.free(active_path);
        var snapshots = try member_storage.Storage.init(
            gpa,
            io,
            active_path,
            options.snapshot_policy.archive_bytes_max,
        );
        errdefer snapshots.deinit();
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
            .snapshots = snapshots,
            .incoming = .{
                .idle_ms = options.snapshot_policy.transfer_idle_ms,
                .life_ms = options.snapshot_policy.transfer_life_ms,
            },
        };
        self.capture.explicit_retirement = true;
        io.random(&self.process_id);
        for (&self.peers) |*p| p.* = .{
            .client = peer_mod.Client.init(gpa, io, "", &self.options.key, options.set_name),
            .heartbeat_client = peer_mod.Client.init(
                gpa,
                io,
                "",
                &self.options.key,
                options.set_name,
            ),
        };
        self.snapshots.store.observer = .{ .context = self, .observe = observe_snapshot };
        errdefer self.close_loaded();
        try self.load(found);
        self.prune_startup_archives();
        _ = try self.cleanup_generations(self.incoming.storage(self.io));
        return self;
    }

    fn prune_startup_archives(self: *Node) void {
        if (!self.ledger_open) return;
        // A crash can leave a durably named candidate before journal rename.
        // Reap only after full member opening proved the selected state usable.
        // `open_ledger` validated the active base on the way in (or created an
        // empty ledger, which has none), so it is not read a second time.
        _ = self.snapshots.store.prune_opened(&self.ledger) catch |err| {
            std.log.warn("unreachable snapshot archive cleanup deferred: {s}", .{@errorName(err)});
            return;
        };
    }

    /// Startup, or a serialized job with no other mutable candidate owner.
    pub fn cleanup_generations(self: *Node, incoming: ?[16]u8) !u64 {
        return snapshot_cleanup.run(
            self.gpa,
            self.io,
            self.dir,
            self.repl_dir_path,
            self.options.db_path,
            self.meta,
            if (self.ledger_open) &self.ledger else null,
            .{ .incoming = incoming, .required = self.meta == null },
        );
    }

    /// Open whatever this member already is: nothing, or a ledger, a config
    /// and an Engine materialization of its journal.
    fn load(self: *Node, loaded: ?meta_mod.Meta) !void {
        const found = loaded orelse {
            // A member's Engine files are disposable: they are rebuilt from
            // the journal at will. So they must never be a database this member
            // did not create. Refuse such a database instead of adopting (and
            // later deleting) it.
            try self.refuse_foreign_files();
            return;
        };
        self.meta = found;
        try self.open_ledger(found);
        const config_bytes = try self.read_config_entry();
        if (config_bytes) |bytes| {
            defer self.gpa.free(bytes);
            var why: []const u8 = "";
            var config = parse_config(self.gpa, bytes, self.options.set_name, &why) catch |err| {
                std.log.err("the journaled replica set config is not usable: {s}", .{why});
                return err;
            };
            self.adopt_config(config) catch |err| {
                config.deinit();
                return err;
            };
        }
        try self.open_engine_or_rebuild();
    }

    fn refuse_foreign_files(self: *Node) !void {
        const db_path = self.options.db_path;
        const suffix = (try member_storage.engine_file_present(self.gpa, self.io, db_path)) orelse
            return;
        std.log.warn(
            "'{s}{s}' exists and is not a replica set member's: a member's database " ++
                "is created by replSetInitiate (or by joining a set) in an empty --db " ++
                "path, and an existing standalone database is never converted in place",
            .{ db_path, suffix },
        );
        return error.ExistingStandaloneDatabase;
    }

    fn open_ledger(self: *Node, found: meta_mod.Meta) !void {
        const identity: journal.Identity = .{ .cluster = found.cluster, .member = found.member };
        const options: journal.Options = .{ .file_bytes_max = self.options.journal_bytes_max };
        self.ledger = self.snapshots.open_ledger(identity, options) catch |err| switch (err) {
            error.ReplicationLedgerMissing => if (found.storage != null)
                return error.IncompleteReplicationLedger
            else
                try self.create_interrupted_ledger(identity, options),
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

    /// An identity-only interrupted initialization has no voter/history to
    /// reset. Any other surviving artifact makes missing components an error.
    fn create_interrupted_ledger(
        self: *Node,
        identity: journal.Identity,
        options: journal.Options,
    ) !ledger_mod.Ledger {
        var iterator = self.dir.iterate();
        while (try iterator.next(self.io)) |entry| {
            if (!std.mem.eql(u8, entry.name, meta_mod.meta_name)) {
                return error.IncompleteReplicationLedger;
            }
        }
        if (try member_storage.engine_file_present(self.gpa, self.io, self.options.db_path) != null) {
            return error.IncompleteReplicationLedger;
        }
        return ledger_mod.Ledger.create(self.gpa, self.io, self.repl_dir_path, identity, options);
    }

    /// Before retirement this is entry 1; afterwards the image owns it.
    fn read_config_entry(self: *Node) !?[]u8 {
        return self.snapshots.config(&self.ledger.journal);
    }

    fn adopt_config(self: *Node, config: Config) !void {
        const index = config.find(self.options.me) orelse {
            std.log.err("this member ({s}) is not in the replica set config", .{self.options.me});
            return error.NotInReplicaSetConfig;
        };
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        // Membership is static. Bind initialized empty clients once; replacing
        // a whole Client here would overwrite atomics the timer is reading.
        assert(self.config == null);
        self.config = config;
        self.configured_cluster = self.meta.?.cluster;
        self.self_index = index;
        for (self.config.?.members, 0..) |member, i| {
            assert(self.peers[i].client.host.len == 0);
            self.peers[i].client.host = member.host;
            self.peers[i].heartbeat_client.host = member.host;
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
        const identity = self.meta.?.engine_identity();
        self.snapshot_lock.lockUncancelable(self.io);
        defer self.snapshot_lock.unlock(self.io);
        self.ledger_lock.lockUncancelable(self.io);
        defer self.ledger_lock.unlock(self.io);
        const reader = try self.snapshots.open_base(&self.ledger.journal);
        defer self.snapshots.release_reader();
        const times = try member_storage.read_times(
            &self.ledger.journal,
            reader,
            self.commit_index,
            self.scratch,
        );
        self.applier = try recovery.Context.init(self.gpa, &self.ledger, identity, .{
            .snapshot_reader = reader,
        });
        errdefer self.applier.deinit(self.gpa);
        self.engine.* = try db.Engine.open_cluster(self.gpa, self.io, self.options.db_path, identity, &self.applier);
        self.engine.sessions.durable_retirement = true;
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
        self.applied_time = times.applied;
        self.commit_time = times.committed;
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
        {
            try self.ledger_lock.lock(self.io);
            defer self.ledger_lock.unlock(self.io);
            try meta_mod.install(self.io, self.dir, identity);
            self.meta = identity;
        }
        try self.reset_engine_files();
    }

    /// Exclusive Engine ownership. The selected identity is durable already.
    fn reset_engine_files(self: *Node) !void {
        assert(!self.engine_open);
        for (member_storage.engine_suffixes) |suffix| {
            const path = try std.mem.concat(self.gpa, u8, &.{ self.options.db_path, suffix });
            defer self.gpa.free(path);
            std.Io.Dir.cwd().deleteFile(self.io, path) catch |err| switch (err) {
                error.FileNotFound => {},
                else => return err,
            };
        }
        try self.open_engine();
    }

    pub fn deinit(self: *Node) void {
        self.close_loaded();
        self.snapshots.deinit();
        self.gpa.free(self.out_buf);
        self.gpa.free(self.scratch);
        self.gpa.free(self.apply_buf);
        self.gpa.free(self.repl_dir_path);
        self.dir.close(self.io);
        self.gpa.destroy(self);
    }

    /// Also used by failed startup, before init's allocation defers run.
    fn close_loaded(self: *Node) void {
        self.incoming.deinit(self.io);
        self.snapshots.release_reader();
        self.close_engine();
        if (self.ledger_open) self.ledger.close();
        self.ledger_open = false;
        if (self.config) |*c| c.deinit();
        self.config = null;
        for (&self.peers) |*p| {
            p.client.deinit();
            p.heartbeat_client.deinit();
        }
        self.capture.deinit();
    }

    // -----------------------------------------------------------------------
    // Initialization
    // -----------------------------------------------------------------------

    /// `replSetInitiate` on this member: a new cluster, this member its first
    /// leader in term 1, the config journaled at index 1.
    pub fn initiate(self: *Node, config_bytes: []const u8, why: *[]const u8) !void {
        try self.snapshot_job_lock.lock(self.io);
        defer self.snapshot_job_lock.unlock(self.io);
        try self.engine_lock.lock(self.io);
        defer self.engine_lock.unlock(self.io);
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
        assert(identity.storage == null);
        try self.ledger_lock.lock(self.io);
        defer self.ledger_lock.unlock(self.io);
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

    /// Engine-free replies must not wait for a multi-GB rebuild just to attach
    /// optional clock metadata. A busy Engine has no borrowed clock.
    pub fn try_enter(self: *Node) bool {
        if (!self.engine_lock.tryLockShared(self.io)) return false;
        if (!self.engine_open or self.fenced) {
            self.engine_lock.unlockShared(self.io);
            return false;
        }
        return true;
    }

    pub fn is_writable(self: *Node) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.role == .leader and self.writable and !self.rollback_pending and !self.fenced;
    }

    pub const ClaimedSession = struct { row: *session.Session, index: u64 };

    /// Retirement precedes checkout; waiting for an existing owner never holds
    /// the gate that owner needs to finish. A durable touch renews only canonical
    /// history, never the in-memory intent/floor checkout may just have advanced.
    pub fn checkout_session(self: *Node, id: session.Id, txn: i64, wall_ms: i64) !ClaimedSession {
        _ = try self.retire_sessions(wall_ms, id);
        const row = try self.engine.sessions.checkout(self.io, id, txn, wall_ms);
        errdefer self.engine.sessions.checkin(self.io, row, wall_ms);
        try self.engine.cluster_gate.lock(self.io);
        defer self.engine.cluster_gate.unlock(self.io);
        if (!self.is_writable()) return error.NotWritablePrimary;
        try self.engine.sessions.mutex.lock(self.io);
        defer self.engine.sessions.mutex.unlock(self.io);
        const index = try self.journal_sessions_locked(.touch, &.{id}, wall_ms);
        return .{ .row = row, .index = index };
    }

    /// The monitor already borrows the Engine. Only the writable leader decides
    /// expiry; every member consumes that decision through journal application.
    pub fn reap_sessions(self: *Node, wall_ms: i64) !u32 {
        return self.retire_sessions(wall_ms, null);
    }

    fn retire_sessions(self: *Node, wall_ms: i64, admission: ?session.Id) !u32 {
        try self.engine.cluster_gate.lock(self.io);
        defer self.engine.cluster_gate.unlock(self.io);
        if (!self.is_writable()) return error.NotWritablePrimary;
        try self.engine.sessions.mutex.lock(self.io);
        defer self.engine.sessions.mutex.unlock(self.io);
        if (admission) |id| {
            if (!self.engine.sessions.needs_retirement(id, wall_ms)) return 0;
        }
        var buffer: [session.default_capacity]session.Id = undefined;
        const ids = self.engine.sessions.retirement_candidates(&buffer, wall_ms);
        if (ids.len == 0) return 0;
        const maximum = try repl_sessions.ids_per_frame(self.ledger.journal.payload_bytes_max);
        const batch = ids[0..@min(ids.len, maximum)];
        _ = try self.journal_sessions_locked(.retire, batch, wall_ms);
        return @intCast(batch.len);
    }

    /// Holding the gate and leaf mutex: journal+redo durability precede row
    /// publication. There is no removed-but-unjournaled queue for a checkpoint
    /// to lose. Reserve native encoding buffers before advancing the journal.
    fn journal_sessions_locked(
        self: *Node,
        mode: repl_sessions.Mode,
        ids: []const session.Id,
        wall_ms: i64,
    ) !u64 {
        const time = blk: {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            break :blk self.applied_time;
        };
        const update: repl_sessions.Update = .{
            .mode = mode,
            .ids = ids,
            .cluster_time = time,
            .wall_ms = wall_ms,
        };
        const bytes = try repl_sessions.encode(self.out_buf, update);
        if (bytes.len > self.ledger.journal.payload_bytes_max) return error.InvalidPayloadSize;
        if (self.journal_room() < bytes.len + journal.entry_header_len + journal.entry_footer_len) {
            return error.ReplicationJournalFull;
        }
        try self.engine.reserve_redo(bytes.len + repl_redo.header_len);
        // Preparation can be canceled; a durable retirement cannot be abandoned
        // between the two files or mistaken for an I/O failure during shutdown.
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        const anchor = try self.append_own_journal(.outcome, bytes);
        self.applier.redo_session_update_locked(
            self.engine,
            anchor,
            .outcome,
            bytes,
            update,
        ) catch |err| self.fatal("session redo record", err);
        self.publish_own(anchor, time);
        return anchor.position.index;
    }

    /// Take the cluster gate and arm the capture for one mutating command.
    /// Refused unless this member is the writable leader.
    pub fn begin_write(self: *Node) !void {
        try self.engine.cluster_gate.lock(self.io);
        errdefer self.engine.cluster_gate.unlock(self.io);
        if (!self.is_writable()) return error.NotWritablePrimary;
        // Refused before anything is published: an outcome that could not be
        // journaled would have to be rolled back out of memory.
        if (self.journal_room() < snapshot_policy.write_reserve_bytes) {
            return error.ReplicationJournalFull;
        }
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
        defer self.capture.pending = null;
        if (self.capture.empty()) return null;
        try self.journal_capture(&self.capture);
        return self.applied_index_now();
    }

    /// Journal the entire prepared command before publication under the caller's write gate.
    pub fn persist_prepared(
        self: *Node,
        operations: []const outcome.Operation,
        history: ?outcome.History,
        time: clock.Time,
    ) !journal.Anchor {
        assert(self.capture.empty());
        const kind: journal.Kind = if (history != null) .transaction else .outcome;
        if (operations.len > outcome.count_max) return error.AtomicWriteTooLarge;
        const bytes = try outcome.encode(self.out_buf, self.scratch, .{
            .kind = kind,
            .operations = operations,
            .history = history,
            .cluster_time = time,
            .wall_ms = now_ms(self.io),
            .explicit_retirement = self.capture.explicit_retirement,
        });
        if (bytes.len > self.ledger.journal.payload_bytes_max) return error.AtomicWriteTooLarge;
        try self.engine.reserve_redo(bytes.len + @import("repl_redo.zig").header_len);
        const anchor = try self.append_own_journal(kind, bytes);
        self.applier.record_applied(self.engine, anchor, kind, bytes) catch |err|
            self.fatal("redo record", err);
        return anchor;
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
        // Test-only: hold a command between two of its entries, gate held.
        try self.pause_storage(.mfReplPauseFlush, "flush");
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
        if (cap.history) |history| self.engine.sessions.mark_canonical(self.io, history.session_id);
        // A command flushed mid-way publishes its next events into the next entry.
        self.engine.feed.set_stamp(self.io, anchor.position.index + 1);
    }

    /// Append an entry of this leader's term, then its redo record. A member
    /// that lost leadership before the append keeps nothing it captured.
    /// `time` is the outcome's cluster time, or 0 for an entry that changes
    /// no data (a no-op), which leaves the applied time where it was.
    fn append_own(
        self: *Node,
        kind: journal.Kind,
        bytes: []const u8,
        time: clock.Time,
    ) !journal.Anchor {
        const anchor = try self.append_own_journal(kind, bytes);
        self.applier.record_applied(self.engine, anchor, kind, bytes) catch |err|
            self.fatal("redo record", err);
        self.publish_own(anchor, time);
        return anchor;
    }

    fn append_own_journal(self: *Node, kind: journal.Kind, bytes: []const u8) !journal.Anchor {
        return blk: {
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
            try self.pause_storage(.mfReplPauseJournal, "journal");
            const sync_from = db.awake_ms(self.io);
            self.ledger.sync() catch |err| self.fatal("journal fsync", err);
            log_slow_sync(self.io, "leader", sync_from);
            const anchor = self.ledger.journal.anchor(index) catch |err|
                self.fatal("journal anchor", err);
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            self.refresh_tail();
            break :blk anchor;
        };
    }

    pub fn publish_own(self: *Node, anchor: journal.Anchor, time: clock.Time) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.note_applied_locked(anchor.position.index, time);
        self.advance_commit_locked();
        self.wake_peers_locked();
        self.changed.broadcast(self.io);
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
    /// no-op) becomes the applied time. The Engine clock is never used: a
    /// client's gossip can move it past any write this member holds.
    fn note_applied_locked(self: *Node, index: u64, time: clock.Time) void {
        self.applied_index = index;
        if (time > self.applied_time) self.applied_time = time;
        self.point_head = (self.point_head + 1) % point_count;
        self.points[self.point_head] = .{
            .index = index,
            .seq = self.engine.write_sequence(),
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

    pub const HeartbeatRequest = struct { cluster: [16]u8, term: u64, leader: usize };
    pub const HeartbeatReply = struct { term: u64, accepted: bool = false };

    /// Contact only: authority must already have been accepted durably. Never
    /// borrow the journal lock, establish a new term, or acknowledge an index.
    pub fn handle_heartbeat(self: *Node, request: HeartbeatRequest) HeartbeatReply {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const refused: HeartbeatReply = .{ .term = self.term };
        const config = self.config orelse return refused;
        if (self.fenced or self.stopping or self.role != .follower or
            request.term != self.term or request.leader >= config.members.len or
            request.leader == self.self_index or self.leader_index != request.leader)
        {
            return refused;
        }
        if (!std.mem.eql(u8, &self.configured_cluster, &request.cluster)) return refused;
        self.leader_contact_ms = now_ms(self.io);
        self.reset_election_deadline(self.leader_contact_ms);
        return .{ .term = self.term, .accepted = true };
    }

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
            // depose it. This is the pre-vote check that keeps a partitioned
            // member from disrupting the set when it rejoins.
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
        /// A refusal below this exact committed base requires a matching
        /// boundary retry, never a read/truncation of retired entries.
        base: journal.Anchor = .{},
    };

    pub fn handle_append(self: *Node, request: AppendRequest) !AppendReply {
        if (self.meta == null) {
            const seen = self.incoming.seen_term(self.io, request.cluster);
            if (request.term < seen) return uninitialized_refusal(seen);
            try self.incoming.note_term(self.io, request.cluster, request.term);
            // Not a member yet: ask the leader to start from the beginning,
            // where the config is, and join on that append.
            if (request.prev.position.index != 0 or request.entries.len == 0) {
                return uninitialized_refusal(seen);
            }
            try self.join(request);
        }
        self.ledger_lock.lockUncancelable(self.io);
        defer self.ledger_lock.unlock(self.io);
        if (!std.mem.eql(u8, &request.cluster, &self.meta.?.cluster)) {
            return error.SnapshotIdentityMismatch;
        }
        const now = now_ms(self.io);
        if (request.term < self.term) return self.refusal(self.tail.position.index);
        try self.observe_term(request.term);
        if (!try self.note_append_leader(request, now)) return self.refusal(0);
        if (try self.previous_mismatch(request.prev)) |retry_from| return self.refusal(retry_from);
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
        if (appended) {
            try self.pause_storage(.mfReplPauseJournal, "journal");
            const sync_from = db.awake_ms(self.io);
            try self.ledger.sync();
            log_slow_sync(self.io, "follower", sync_from);
        }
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

    fn pause_storage(self: *Node, name: failpoint.Name, label: []const u8) !void {
        const points = self.failpoints orelse return;
        if (!points.active(self.io, name)) return;
        std.log.info("replication {s} paused before sync", .{label});
        while (points.active(self.io, name)) {
            try std.Io.sleep(self.io, .fromMilliseconds(20), .awake);
        }
    }

    fn uninitialized_refusal(term: u64) AppendReply {
        return .{ .term = term, .success = false, .match = 0, .applied = 0, .applied_time = 0 };
    }

    fn note_append_leader(self: *Node, request: AppendRequest, now: i64) !bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.config) |config| {
            if (request.leader >= config.members.len or request.leader == self.self_index) {
                return error.InvalidSnapshotAuthority;
            }
        }
        if (self.role == .leader) return false;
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
        return true;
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
            .base = self.ledger.journal.base,
        };
    }

    /// Holding ledger_lock. A compacted boundary is an anchor, not an entry.
    fn previous_mismatch(self: *Node, previous: journal.Anchor) !?u64 {
        const log = &self.ledger.journal;
        if (previous.position.index < log.base.position.index) return log.base.position.index;
        if (previous.position.index > log.tail.position.index) return log.tail.position.index;
        const actual = try log.anchor(previous.position.index);
        if (std.meta.eql(actual, previous)) return null;
        if (previous.position.index <= log.base.position.index) return log.base.position.index;
        return previous.position.index - 1;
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
        try self.snapshot_job_lock.lock(self.io);
        defer self.snapshot_job_lock.unlock(self.io);
        try self.engine_lock.lock(self.io);
        defer self.engine_lock.unlock(self.io);
        if (self.meta != null) return;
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
    pub fn start(self: *Node, group: *std.Io.Group, io: std.Io) !void {
        // Every worker loops until canceled, so none may be `async`: past the Io's
        // async limit (cpu count - 1 by default) `async` runs the function inline
        // and `start` never returns -- a hang on a 4-core CI runner.
        try group.concurrent(io, timer_main, .{self});
        try group.concurrent(io, applier_main, .{self});
        for (0..members_max) |i| try group.concurrent(io, peer_main, .{ self, i });
        try group.concurrent(io, snapshot_main, .{self});
        try group.concurrent(io, receive_snapshot_main, .{self});
        try group.concurrent(io, checkpoint_main, .{self});
        try group.concurrent(io, nomination_main, .{self});
        for (0..members_max) |i| try group.concurrent(io, heartbeat_main, .{ self, i });
    }

    fn checkpoint_main(self: *Node) error{Canceled}!void {
        var schedule: snapshot_policy.Schedule = .{};
        while (true) {
            try std.Io.sleep(self.io, .fromMilliseconds(100), .awake);
            if (!schedule.poll(snapshot_transfer.now_ms(self.io))) continue;
            self.checkpoint_materialization() catch |err| {
                if (err == error.Canceled) return error.Canceled;
                schedule.failed(snapshot_transfer.now_ms(self.io));
                std.log.warn("member checkpoint deferred: {s}", .{@errorName(err)});
                continue;
            };
            schedule.succeeded(snapshot_transfer.now_ms(self.io));
        }
    }

    fn checkpoint_materialization(self: *Node) !void {
        if (!self.try_enter()) return;
        defer self.leave();
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (self.stopping or self.rollback_pending or self.rolling_back) return;
        }
        {
            try self.engine.log_lock.lock(self.io);
            defer self.engine.log_lock.unlock(self.io);
            // Redo-only/catalog entries need no document publication that
            // would arm this flag. Check actual bytes for every member role.
            self.engine.note_checkpoint();
        }
        if (!self.engine.take_checkpoint()) return;
        errdefer self.engine.checkpoint_pending.store(true, .release);
        // The existing gate excludes partial capture/apply; checkpoint itself
        // publishes/fsyncs the watermark before truncating the native WAL.
        try self.engine.checkpoint();
    }

    pub const SnapshotAuthority = snapshot_transfer.Authority;

    pub fn snapshot_begin(self: *Node, offer: snapshot_transfer.Offer) !snapshot_transfer.Status {
        try offer.validate(self.options.snapshot_policy.archive_bytes_max);
        try self.snapshot_contact(offer.authority);
        if (try self.snapshot_has_prefix(offer.authority.cluster, offer.base)) return .{
            .token = meta_mod.random_uuid(self.io),
            .phase = .installed,
            .offset = offer.bytes,
            .total = offer.bytes,
            .base = offer.base,
        };
        const identity = blk: {
            try self.ledger_lock.lock(self.io);
            defer self.ledger_lock.unlock(self.io);
            if (self.meta) |active| {
                if (!std.mem.eql(u8, &active.cluster, &offer.authority.cluster)) {
                    return error.SnapshotIdentityMismatch;
                }
            }
            break :blk meta_mod.Meta{
                .cluster = offer.authority.cluster,
                .member = if (self.meta) |old| old.member else meta_mod.random_uuid(self.io),
                .generation = meta_mod.random_uuid(self.io),
                .storage = meta_mod.random_uuid(self.io),
            };
        };
        return self.incoming.begin(self.gpa, self.io, self.repl_dir_path, &identity, &.{
            .journal = .{ .file_bytes_max = self.options.journal_bytes_max },
            .archive_bytes_max = self.options.snapshot_policy.archive_bytes_max,
        }, offer, snapshot_transfer.now_ms(self.io));
    }

    pub fn snapshot_chunk(
        self: *Node,
        authority: SnapshotAuthority,
        token: [16]u8,
        offset: u64,
        bytes: []const u8,
    ) !snapshot_transfer.Status {
        try self.snapshot_contact(authority);
        return self.incoming.append(
            self.io,
            authority,
            token,
            offset,
            bytes,
            snapshot_transfer.now_ms(self.io),
        );
    }

    pub fn snapshot_poll(
        self: *Node,
        authority: SnapshotAuthority,
        token: [16]u8,
        finish: bool,
    ) !snapshot_transfer.Status {
        try self.snapshot_contact(authority);
        return self.incoming.poll(
            self.io,
            authority,
            token,
            finish,
            snapshot_transfer.now_ms(self.io),
        );
    }

    pub fn snapshot_term(self: *Node, cluster: [16]u8) u64 {
        return @max(self.term_now(), self.incoming.seen_term(self.io, cluster));
    }

    fn snapshot_has_prefix(self: *Node, cluster: [16]u8, base: journal.Anchor) !bool {
        if (!self.engine_lock.tryLockShared(self.io)) return false;
        defer self.engine_lock.unlockShared(self.io);
        if (!self.ledger_open or !self.engine_open) return false;
        try self.ledger_lock.lock(self.io);
        defer self.ledger_lock.unlock(self.io);
        if (!std.mem.eql(u8, &self.meta.?.cluster, &cluster)) {
            return error.SnapshotIdentityMismatch;
        }
        self.mutex.lockUncancelable(self.io);
        const covered = self.applied_index >= base.position.index and
            self.commit_index >= base.position.index and !self.rolling_back and !self.fenced;
        self.mutex.unlock(self.io);
        if (!covered or base.position.index < self.ledger.journal.base.position.index or
            base.position.index > self.ledger.journal.durable.index) return false;
        return std.meta.eql(try self.ledger.journal.anchor(base.position.index), base);
    }

    fn snapshot_contact(self: *Node, authority: SnapshotAuthority) !void {
        if (authority.permit != null or authority.leader >= members_max or authority.term == 0 or
            !materialization.uuid_valid(authority.cluster)) return error.InvalidSnapshotAuthority;
        {
            try self.ledger_lock.lock(self.io);
            defer self.ledger_lock.unlock(self.io);
            if (self.meta) |active| {
                if (!std.mem.eql(u8, &active.cluster, &authority.cluster)) {
                    return error.SnapshotIdentityMismatch;
                }
            }
            {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                try self.snapshot_contact_guard(authority);
            }
            if (self.ledger_open) self.observe_term(authority.term) catch |err|
                self.fatal("snapshot contact term", err);
        }
        // Session disposal can perform file I/O. Never wait for its mutex
        // while holding the live ledger and delaying ordinary replication.
        try self.incoming.note_term(self.io, authority.cluster, authority.term);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        try self.snapshot_contact_guard(authority);
        if (self.config == null) return;
        if (self.role == .candidate) self.step_down_locked("snapshot from the current leader");
        self.leader_index = authority.leader;
        self.leader_contact_ms = now_ms(self.io);
        self.reset_election_deadline(self.leader_contact_ms);
    }

    /// Volatile mutex held; rechecked after a potentially blocking session lock.
    fn snapshot_contact_guard(self: *Node, authority: SnapshotAuthority) !void {
        if (self.fenced or self.stopping) return error.MemberRollingBack;
        if (authority.term < self.term) return error.StaleSnapshotTerm;
        const config = self.config orelse return;
        if (authority.leader >= config.members.len or authority.leader == self.self_index) {
            return error.InvalidSnapshotAuthority;
        }
        if (authority.term == self.term and (self.role == .leader or
            (self.leader_index != null and self.leader_index.? != authority.leader)))
        {
            return error.SnapshotLeaderConflict;
        }
    }

    fn receive_snapshot_main(self: *Node) error{Canceled}!void {
        while (true) {
            try std.Io.sleep(self.io, .fromMilliseconds(20), .awake);
            self.incoming.expire(self.io, snapshot_transfer.now_ms(self.io)) catch |err| {
                if (err == error.Canceled) return error.Canceled;
                std.log.warn("snapshot session cleanup failed: {s}", .{@errorName(err)});
                continue;
            };
            const work = try self.incoming.take_work(self.io, snapshot_transfer.now_ms(self.io));
            const value = work orelse continue;
            const failure: ?anyerror = blk: {
                self.receive_snapshot(value) catch |err| break :blk err;
                break :blk null;
            };
            self.incoming.complete(self.io, value, failure);
            if (failure) |err| {
                if (err == error.Canceled) return error.Canceled;
                std.log.warn("received snapshot failed: {s}", .{@errorName(err)});
            }
        }
    }

    fn receive_snapshot(self: *Node, work: *snapshot_transfer.Session) !void {
        try self.prepare_received_snapshot(&work.value);
        try self.pause_received_snapshot(work);
        try self.incoming.ready(self.io, work, snapshot_transfer.now_ms(self.io));
        try self.install_received_snapshot(&work.value, work.authority());
        std.log.info("received replication snapshot installed at index {d} from term {d}", .{
            work.offer.base.position.index, work.offer.authority.term,
        });
        self.cleanup_received_snapshot() catch |err| {
            if (err == error.Canceled) return err;
            std.log.warn("old snapshot generation cleanup failed: {s}", .{@errorName(err)});
        };
    }

    fn cleanup_received_snapshot(self: *Node) !void {
        // Read before any Node lock: the receiver's mutex is its own.
        const incoming = self.incoming.storage(self.io);
        try self.snapshot_job_lock.lock(self.io);
        defer self.snapshot_job_lock.unlock(self.io);
        try self.engine_lock.lockShared(self.io);
        defer self.engine_lock.unlockShared(self.io);
        try self.snapshot_lock.lock(self.io);
        defer self.snapshot_lock.unlock(self.io);
        try self.ledger_lock.lock(self.io);
        defer self.ledger_lock.unlock(self.io);
        _ = try self.cleanup_generations(incoming);
    }

    fn pause_received_snapshot(self: *Node, work: *snapshot_transfer.Session) !void {
        const points = self.failpoints orelse return;
        if (!points.active(self.io, .mfSnapshotPauseReceive)) return;
        std.log.info("received snapshot waiting before adoption in term {d}", .{
            work.offer.authority.term,
        });
        while (points.active(self.io, .mfSnapshotPauseReceive)) {
            if (!work.authority().permit.?.allows(snapshot_transfer.now_ms(self.io))) {
                return error.SnapshotLeaseExpired;
            }
            try std.Io.sleep(self.io, .fromMilliseconds(20), .awake);
        }
    }

    fn pause_snapshot_rebuild(self: *Node) !void {
        const points = self.failpoints orelse return;
        if (!points.active(self.io, .mfSnapshotPauseReceiveRebuild)) return;
        std.log.info("received snapshot waiting before Engine rebuild", .{});
        while (points.active(self.io, .mfSnapshotPauseReceiveRebuild)) {
            try std.Io.sleep(self.io, .fromMilliseconds(20), .awake);
        }
    }

    /// Private validation only; the receiver worker calls this outside its
    /// RPC handler, then polls/rechecks leader authority before adoption.
    pub fn prepare_received_snapshot(self: *Node, value: *snapshot_generation.Generation) !void {
        try self.snapshot_job_lock.lock(self.io);
        defer self.snapshot_job_lock.unlock(self.io);
        if (!std.mem.eql(u8, self.repl_dir_path, value.root_path)) {
            return error.SnapshotDirectoryMismatch;
        }
        _ = try value.prepare(.{ .context = self, .validate = validate_received_config });
    }

    /// The caller authenticates the leader. No command can borrow the old
    /// Engine across publication; success means the selected Engine is serving.
    pub fn install_received_snapshot(
        self: *Node,
        value: *snapshot_generation.Generation,
        authority: SnapshotAuthority,
    ) !void {
        try self.snapshot_job_lock.lock(self.io);
        defer self.snapshot_job_lock.unlock(self.io);
        if (value.phase != .ready) return error.SnapshotGenerationNotReady;
        var permit = authority.permit;
        const previous_check = value.publication_check;
        defer value.publication_check = previous_check;
        if (permit) |*allowed| {
            if (previous_check != null) return error.SnapshotValidatorConflict;
            value.publication_check = .{
                .context = allowed,
                .check = snapshot_transfer.Permit.check,
            };
        }
        var config = try self.received_config(value.config.?);
        var owns_config = true;
        defer if (owns_config) config.deinit();
        try self.engine_lock.lock(self.io);
        defer self.engine_lock.unlock(self.io);
        try self.promote_received_snapshot(value, authority, &config);
        if (self.config == null) {
            self.adopt_config(config) catch |err| self.fatal("snapshot config adoption", err);
            owns_config = false;
        }
        self.pause_snapshot_rebuild() catch |err| self.fatal("snapshot rebuild pause", err);
        self.reset_engine_files() catch |err| self.fatal("snapshot Engine rebuild", err);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.rolling_back = false;
        self.reset_election_deadline(now_ms(self.io));
        self.bump_topology();
    }

    fn validate_received_config(context: *anyopaque, bytes: []const u8) !void {
        const self: *Node = @ptrCast(@alignCast(context));
        var config = try self.received_config(bytes);
        config.deinit();
    }

    fn received_config(self: *Node, bytes: []const u8) !Config {
        var why: []const u8 = "";
        var config = try parse_config(self.gpa, bytes, self.options.set_name, &why);
        errdefer config.deinit();
        if (config.find(self.options.me) == null) return error.NotInReplicaSetConfig;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.config) |active| {
            if (!std.mem.eql(u8, active.raw, config.raw)) return error.SnapshotConfigMismatch;
        }
        return config;
    }

    /// Holding exclusive Engine ownership. Inner locks end before Engine
    /// opening, which acquires them itself. No fallible old-Engine reuse follows.
    fn promote_received_snapshot(
        self: *Node,
        value: *snapshot_generation.Generation,
        authority: SnapshotAuthority,
        config: *const Config,
    ) !void {
        try self.snapshot_lock.lock(self.io);
        defer self.snapshot_lock.unlock(self.io);
        try self.ledger_lock.lock(self.io);
        defer self.ledger_lock.unlock(self.io);
        const known_commit = try self.received_authority(value, authority, config);
        if (self.ledger_open) {
            self.observe_term(authority.term) catch |err|
                self.fatal("snapshot term persistence", err);
            self.ledger.nominate_commit(known_commit) catch |err|
                self.fatal("snapshot commit nomination", err);
        } else try self.refuse_foreign_files();
        const old = if (self.ledger_open) &self.ledger else null;
        const installed = value.publish(old, authority.term) catch |err| {
            if (value.may_be_selected) self.fatal("snapshot pointer installation", err);
            return err;
        };
        self.close_engine();
        if (self.ledger_open) self.ledger.close();
        self.snapshots.deinit();
        self.ledger = installed.ledger;
        self.ledger_open = true;
        self.meta = installed.meta;
        self.snapshots = installed.storage;
        self.snapshots.store.bytes_max = self.options.snapshot_policy.archive_bytes_max;
        self.snapshots.store.observer = .{ .context = self, .observe = observe_snapshot };
        const saved = self.ledger.snapshot() catch unreachable;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.term = saved.state.current_term;
        self.voted_for = saved.state.voted_for;
        self.commit_index = saved.state.committed.position.index;
        self.nominated_index = self.commit_index;
        self.applied_index = 0;
        self.applied_time = 0;
        self.commit_time = 0;
        self.points = @splat(.{});
        self.point_head = 0;
        self.role = .follower;
        self.writable = false;
        self.term_start = 0;
        self.rollback_pending = false;
        self.rolling_back = true;
        self.leader_index = authority.leader;
        self.leader_contact_ms = now_ms(self.io);
        self.refresh_tail();
    }

    /// Holding ledger_lock, recheck everything the private validator could
    /// have raced. Protect the volatile commit as well as its lagging disk copy.
    fn received_authority(
        self: *Node,
        value: *const snapshot_generation.Generation,
        authority: SnapshotAuthority,
        config: *const Config,
    ) !u64 {
        if (!std.mem.eql(u8, value.root_path, self.repl_dir_path)) {
            return error.SnapshotDirectoryMismatch;
        }
        if (authority.permit) |permit| {
            if (!permit.allows(snapshot_transfer.now_ms(self.io))) {
                return error.SnapshotLeaseExpired;
            }
        }
        if (!std.mem.eql(u8, &value.meta.cluster, &authority.cluster) or
            authority.leader >= config.members.len or
            authority.leader == config.find(self.options.me).? or
            authority.term < value.descriptor.?.base.position.term)
        {
            return error.InvalidSnapshotAuthority;
        }
        if (value.limits.journal.file_bytes_max != self.options.journal_bytes_max or
            value.limits.journal.payload_bytes_max != journal.payload_bytes_limit)
        {
            return error.InvalidJournalOptions;
        }
        if (value.limits.archive_bytes_max > self.options.snapshot_policy.archive_bytes_max) {
            return error.InvalidSnapshotLimit;
        }
        if (self.meta) |active| {
            if (!std.mem.eql(u8, &active.cluster, &value.meta.cluster) or
                !std.mem.eql(u8, &active.member, &value.meta.member))
            {
                return error.SnapshotIdentityMismatch;
            }
        }
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        // Use the same rule that chunks and polls were admitted under. A
        // separate copy could drift and accept a whole transfer that
        // installation then refuses on every retry.
        try self.snapshot_contact_guard(authority);
        if (self.config) |active| {
            if (!std.mem.eql(u8, active.raw, config.raw)) return error.SnapshotConfigMismatch;
        }
        if (value.descriptor.?.base.position.index < self.commit_index) {
            return error.SnapshotCommitBehind;
        }
        return self.commit_index;
    }

    /// One job at a time, using no live Engine locks during private building
    /// or full archive validation. The test trigger uses the automatic path's
    /// same publication protocol, with eligibility thresholds bypassed.
    pub fn compact_journal(self: *Node) !void {
        try self.compact_journal_checked(false);
    }

    fn compact_journal_checked(self: *Node, automatic: bool) !void {
        try self.snapshot_job_lock.lock(self.io);
        defer self.snapshot_job_lock.unlock(self.io);
        if (automatic and !try self.automatic_snapshot_due()) return error.SnapshotNotAdvanced;
        const scratch_path = try std.fmt.allocPrint(
            self.gpa,
            "{s}/snapshot-build",
            .{self.repl_dir_path},
        );
        defer self.gpa.free(scratch_path);
        var source = blk: {
            try self.enter();
            defer self.leave();
            try self.snapshot_lock.lock(self.io);
            defer self.snapshot_lock.unlock(self.io);
            try self.ledger_lock.lock(self.io);
            defer self.ledger_lock.unlock(self.io);
            try self.snapshot_retirement_allowed(std.math.maxInt(u64));
            break :blk try snapshot_builder.Source.capture(&self.ledger, &self.snapshots.store);
        };
        defer source.close();
        try self.clear_snapshot_staging(scratch_path);
        _ = try source.build(self.gpa, &.{
            .directory = scratch_path,
            .output_path = self.snapshots.store.pending_path,
            .snapshot_id = meta_mod.random_uuid(self.io),
            .generation = meta_mod.random_uuid(self.io),
            .bytes_max = self.snapshots.store.bytes_max,
        });
        var prepared = blk: {
            try self.snapshot_lock.lock(self.io);
            defer self.snapshot_lock.unlock(self.io);
            break :blk try self.snapshots.store.prepare(source.identity.cluster);
        };
        defer {
            self.snapshot_lock.lockUncancelable(self.io);
            defer self.snapshot_lock.unlock(self.io);
            self.ledger_lock.lockUncancelable(self.io);
            defer self.ledger_lock.unlock(self.io);
            self.snapshots.store.release_prepared(&self.ledger, &prepared) catch |err| {
                std.log.warn("snapshot candidate cleanup failed: {s}", .{@errorName(err)});
            };
        }
        try self.publish_snapshot(&prepared);
    }

    fn clear_snapshot_staging(self: *Node, scratch_path: []const u8) !void {
        try self.snapshot_lock.lock(self.io);
        defer self.snapshot_lock.unlock(self.io);
        try self.snapshots.store.discard_staging();
        // This reserved directory is owned only by the serialized job. A
        // process killed mid-build may leave it, never live authority, behind.
        try std.Io.Dir.cwd().deleteTree(self.io, scratch_path);
    }

    fn publish_snapshot(self: *Node, prepared: *const snapshot_store.Prepared) !void {
        try self.enter();
        defer self.leave();
        try self.engine.cluster_gate.lock(self.io);
        defer self.engine.cluster_gate.unlock(self.io);
        const held_from = db.awake_ms(self.io);
        var publish_ms: i64 = 0;
        defer db.log_gate_hold(self.io, "snapshot publication", held_from, publish_ms);
        try self.snapshot_lock.lock(self.io);
        defer self.snapshot_lock.unlock(self.io);
        try self.ledger_lock.lock(self.io);
        defer self.ledger_lock.unlock(self.io);
        if (self.engine.applied.position.index < prepared.descriptor.base.position.index) {
            return error.SnapshotApplyBehind;
        }
        try self.snapshot_retirement_allowed(prepared.descriptor.base.position.index);
        const publish_from = db.awake_ms(self.io);
        self.snapshots.store.publish(&self.ledger, prepared) catch |err| {
            if (self.ledger.fenced) self.fatal("snapshot publication", err);
            return err;
        };
        publish_ms = db.awake_ms(self.io) - publish_from;
        // A checkpoint below the retired prefix cannot replay from that old
        // root on restart. Catch it up even when native WAL bytes are below
        // threshold; a crash before maintenance can still rebuild from B.
        self.engine.checkpoint_pending.store(true, .release);
        _ = try self.snapshots.store.prune_published(&self.ledger, prepared);
        std.log.info("replication snapshot installed at index {d}", .{
            prepared.descriptor.base.position.index,
        });
    }

    fn snapshot_main(self: *Node) error{Canceled}!void {
        var schedule: snapshot_policy.Schedule = .{};
        while (true) {
            try std.Io.sleep(self.io, .fromMilliseconds(100), .awake);
            const forced = if (self.failpoints) |points|
                points.fire(self.io, .mfSnapshotNow)
            else
                false;
            const now = snapshot_transfer.now_ms(self.io);
            if (!forced and !schedule.poll(now)) continue;
            self.run_snapshot_job(!forced) catch |err| {
                if (err != error.SnapshotTransferPinned) self.set_snapshot_wanted(false);
                if (err == error.Canceled) return error.Canceled;
                if (err == error.SnapshotNotAdvanced) {
                    schedule.succeeded(now);
                    continue;
                }
                schedule.failed(snapshot_transfer.now_ms(self.io));
                std.log.warn("snapshot job deferred: {s}", .{@errorName(err)});
                continue;
            };
            schedule.succeeded(snapshot_transfer.now_ms(self.io));
        }
    }

    fn run_snapshot_job(self: *Node, automatic: bool) !void {
        if (automatic) {
            if (!try self.automatic_snapshot_due()) {
                self.set_snapshot_wanted(false);
                return error.SnapshotNotAdvanced;
            }
            self.set_snapshot_wanted(true);
        }
        try self.compact_journal_checked(automatic);
        self.set_snapshot_wanted(false);
    }

    fn set_snapshot_wanted(self: *Node, wanted: bool) void {
        self.snapshot_lock.lockUncancelable(self.io);
        defer self.snapshot_lock.unlock(self.io);
        self.snapshot_wanted = wanted;
    }

    fn automatic_snapshot_due(self: *Node) !bool {
        if (self.options.snapshot_policy.threshold_bytes == 0 or !self.try_enter()) return false;
        defer self.leave();
        try self.snapshot_lock.lock(self.io);
        defer self.snapshot_lock.unlock(self.io);
        try self.ledger_lock.lock(self.io);
        defer self.ledger_lock.unlock(self.io);
        const log = &self.ledger.journal;
        _ = try self.ledger.snapshot();
        const commit_point = log.protected;
        if (commit_point.position.index <= log.base.position.index) return false;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (self.stopping or self.rollback_pending or self.rolling_back or
                self.applied_index < commit_point.position.index) return false;
        }
        const header_bytes: u64 = if (log.base.position.index == 0)
            journal.file_header_len
        else
            journal.based_header_len;
        var image_bytes: u64 = 0;
        if (log.base.position.index != 0) {
            var buffer: [snapshot_store.name_bytes_max]u8 = undefined;
            const name = try snapshot_store.archive_name(&buffer, log.base);
            const file = try self.snapshots.store.directory.openFile(self.io, name, .{});
            defer file.close(self.io);
            image_bytes = try file.length(self.io);
        }
        return self.options.snapshot_policy.due(.{
            .reclaimable_bytes = (try log.protected_prefix_end(commit_point)) - header_bytes,
            .image_bytes = image_bytes,
            .journal_bytes = log.tail.offset,
            .journal_bytes_max = log.file_bytes_max,
        });
    }

    /// These pauses exist only behind --enable-test-commands. They let the
    /// owned-process gate kill a real member at publication durability edges.
    fn observe_snapshot(context: *anyopaque, phase: snapshot_store.Phase) !void {
        const self: *Node = @ptrCast(@alignCast(context));
        const points = self.failpoints orelse return;
        const name: failpoint.Name = switch (phase) {
            .archive_durable => .mfSnapshotPauseArchive,
            .journal_installed => .mfSnapshotPauseJournalRename,
            .journal_durable => .mfSnapshotPauseJournalDurable,
            else => return,
        };
        if (!points.active(self.io, name)) return;
        std.log.info("replication snapshot paused at {s}", .{@tagName(phase)});
        while (points.active(self.io, name)) {
            try std.Io.sleep(self.io, .fromMilliseconds(20), .awake);
        }
    }

    fn timer_main(self: *Node) error{Canceled}!void {
        while (true) {
            try std.Io.sleep(self.io, .fromMilliseconds(20), .awake);
            const now = now_ms(self.io);
            for (&self.peers) |*p| {
                p.client.expire(now);
                p.heartbeat_client.expire(now);
            }
            self.tick(now) catch |err| {
                std.log.warn("election step failed: {s}", .{@errorName(err)});
            };
        }
    }

    /// Disk-backed nomination must not delay socket expiry or quorum checks.
    fn nomination_main(self: *Node) error{Canceled}!void {
        while (true) {
            try std.Io.sleep(self.io, .fromMilliseconds(100), .awake);
            self.nominate_commit();
        }
    }

    fn heartbeat_main(self: *Node, slot: usize) error{Canceled}!void {
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        var next_ms: i64 = 0;
        while (true) {
            try std.Io.sleep(self.io, .fromMilliseconds(20), .awake);
            if (now_ms(self.io) < next_ms) continue;
            const plan = self.heartbeat_plan(slot) orelse continue;
            next_ms = now_ms(self.io) + plan.interval_ms;
            _ = arena.reset(.retain_capacity);
            self.send_heartbeat(slot, plan.authority, arena.allocator()) catch |err| {
                if (err == error.Canceled) return error.Canceled;
                std.log.debug("peer {d} heartbeat failed: {s}", .{ slot, @errorName(err) });
            };
        }
    }

    const HeartbeatPlan = struct { authority: HeartbeatRequest, interval_ms: i64 };

    fn heartbeat_plan(self: *Node, slot: usize) ?HeartbeatPlan {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const config = self.config orelse return null;
        if (self.role != .leader or self.fenced or self.stopping or
            slot >= config.members.len or slot == self.self_index) return null;
        return .{
            .authority = .{
                .cluster = self.configured_cluster,
                .term = self.term,
                .leader = self.self_index,
            },
            .interval_ms = config.heartbeat_interval_ms,
        };
    }

    fn send_heartbeat(
        self: *Node,
        slot: usize,
        authority: HeartbeatRequest,
        arena: std.mem.Allocator,
    ) !void {
        const reply = try self.peers[slot].heartbeat_client.call(arena, &.{
            .{ .key = "mfReplHeartbeat", .value = .{ .int32 = 1 } },
            .{ .key = "setName", .value = .{ .string = self.options.set_name } },
            .{ .key = "term", .value = .{ .int64 = @intCast(authority.term) } },
            .{ .key = "leader", .value = .{ .int32 = @intCast(authority.leader) } },
            .{ .key = "cluster", .value = .{ .binary = .{
                .subtype = 4,
                .data = &authority.cluster,
            } } },
            .{ .key = "$db", .value = .{ .string = "admin" } },
        }, self.rpc_timeout_ms());
        try peer_mod.expect_ok(reply);
        const term: u64 = @intCast(int_field(reply, "term") orelse return error.PeerProtocol);
        const accepted = switch (reply.get("accepted") orelse return error.PeerProtocol) {
            .bool => |value| value,
            else => return error.PeerProtocol,
        };
        if (term > authority.term) {
            self.ledger_lock.lockUncancelable(self.io);
            defer self.ledger_lock.unlock(self.io);
            self.observe_term(term) catch |err| self.fatal("heartbeat term", err);
            return;
        }
        self.note_heartbeat_response(slot, authority.term, term, accepted);
    }

    fn note_heartbeat_response(
        self: *Node,
        slot: usize,
        request_term: u64,
        response_term: u64,
        accepted: bool,
    ) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (!accepted or response_term != request_term or self.term != request_term or
            self.role != .leader or self.fenced or self.stopping) return;
        self.peers[slot].last_ack_ms = now_ms(self.io);
        self.changed.broadcast(self.io);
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
            try self.apply_other(entry.anchor, entry.kind, payload);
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

    fn apply_prepared(
        self: *Node,
        anchor: journal.Anchor,
        kind: journal.Kind,
        payload: []const u8,
    ) !void {
        self.try_prepared(anchor, kind, payload) catch |err| {
            return self.apply_failure(err);
        };
    }

    fn apply_other(
        self: *Node,
        anchor: journal.Anchor,
        kind: journal.Kind,
        payload: []const u8,
    ) !void {
        const metadata = kind.carries_outcome() and
            (try outcome.open(kind, payload, self.scratch)).session_update != null;
        if (metadata) {
            self.applier.redo_entry(self.engine, anchor, kind, payload) catch |err| {
                return self.apply_failure(err);
            };
            return;
        }
        try self.engine.lock_catalog(true);
        defer self.engine.unlock_catalog(true);
        try self.applier.redo_entry(self.engine, anchor, kind, payload);
    }

    fn apply_failure(self: *Node, err: anyerror) anyerror {
        if (self.engine.replication_fenced) self.fatal("redo record", err);
        if (!deferrable(err)) return err;
        // A transaction left open from this member's own term as primary can
        // never commit now; ordinary checked-out owners finish first.
        if (err == error.SessionBusy) _ = self.engine.sessions.abort_transactions(self.io, null);
        self.deferred_cause = err;
        return error.ApplyDeferred;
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

    /// A new leader applies everything it holds (entries it received but
    /// had not applied as a follower), then opens its term with a no-op. It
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
        self.nominate_captured(index) catch |err| self.fatal("commit nomination", err);
    }

    fn nominate_captured(self: *Node, index: u64) !void {
        self.ledger_lock.lockUncancelable(self.io);
        defer self.ledger_lock.unlock(self.io);
        // Finish this small durable voter update during shutdown. Cancellation
        // after its rename is uncertain I/O and would otherwise fence/exit.
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        if (index > self.ledger.journal.tail.position.index) return;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            // The captured point may have changed while acquiring the ledger.
            if (index <= self.nominated_index) return;
            if (index > self.commit_index) return;
        }
        try self.pause_storage(.mfReplPauseNomination, "commit nomination");
        try self.ledger.nominate_commit(index);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.nominated_index = index;
    }

    fn peer_main(self: *Node, slot: usize) error{Canceled}!void {
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        var outgoing: ?snapshot_sender.Sender = null;
        defer self.close_snapshot_sender(slot, &outgoing);
        while (true) {
            _ = arena.reset(.retain_capacity);
            self.maintain_snapshot_sender(slot, &outgoing);
            const action = self.next_action(slot) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
            };
            const sent = switch (action) {
                .vote => |request| self.ask_vote(slot, request, arena.allocator()),
                .append => self.send_peer_append(slot, &outgoing, arena.allocator()),
                .maintain => {},
            };
            sent catch |err| {
                if (err == error.SnapshotTransferRejected or err == error.SnapshotPrefixMissing or
                    err == error.SnapshotTransferExpired)
                {
                    self.close_snapshot_sender(slot, &outgoing);
                }
                std.log.debug("peer {d} call failed: {s}", .{ slot, @errorName(err) });
                self.back_off(slot);
            };
        }
    }

    const Action = union(enum) { vote: VoteRequest, append, maintain };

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
            return .maintain;
        }
    }

    fn send_peer_append(
        self: *Node,
        slot: usize,
        outgoing: *?snapshot_sender.Sender,
        arena: std.mem.Allocator,
    ) !void {
        if (outgoing.* == null and try self.peer_needs_snapshot(slot)) {
            outgoing.* = self.open_snapshot_sender(slot) catch |err| {
                // Keep peer/leader contact while a due retirement prevents a
                // disconnected peer from immediately replacing an expired pin.
                if (err == error.SnapshotRetirementPending) return self.send_append(slot, arena);
                return err;
            };
        }
        if (outgoing.*) |*value| {
            if (value.phase != .catchup) {
                try self.pause_snapshot_sender(slot, value);
                const response = try value.step(
                    &self.peers[slot].client,
                    self.options.set_name,
                    arena,
                    self.rpc_timeout_ms(),
                );
                if (response.term > value.offer.authority.term) {
                    try self.ledger_lock.lock(self.io);
                    defer self.ledger_lock.unlock(self.io);
                    self.observe_term(response.term) catch |err| self.fatal("snapshot term", err);
                    return;
                }
                value.renew(snapshot_transfer.now_ms(self.io));
                self.refresh_source_lease(slot, value);
                self.note_snapshot_response(slot, value, response);
                return;
            }
        }
        try self.send_append(slot, arena);
        if (outgoing.*) |*value| {
            value.renew(snapshot_transfer.now_ms(self.io));
            self.refresh_source_lease(slot, value);
        }
    }

    fn peer_needs_snapshot(self: *Node, slot: usize) !bool {
        try self.ledger_lock.lock(self.io);
        defer self.ledger_lock.unlock(self.io);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.role == .leader and self.ledger.journal.base.position.index > 0 and
            self.peers[slot].next <= self.ledger.journal.base.position.index;
    }

    fn pause_snapshot_sender(self: *Node, slot: usize, value: *snapshot_sender.Sender) !void {
        const points = self.failpoints orelse return;
        if (value.phase != .sending or value.offset == 0 or
            !points.active(self.io, .mfSnapshotPauseSend)) return;
        std.log.info("snapshot transfer paused for peer {d} after {d} bytes", .{
            slot, value.offset,
        });
        while (points.active(self.io, .mfSnapshotPauseSend)) {
            if (snapshot_transfer.now_ms(self.io) > value.deadline_ms) {
                return error.SnapshotTransferExpired;
            }
            self.mutex.lockUncancelable(self.io);
            const current = self.role == .leader and self.term == value.offer.authority.term;
            self.mutex.unlock(self.io);
            if (!current) return error.NotWritablePrimary;
            try std.Io.sleep(self.io, .fromMilliseconds(20), .awake);
        }
    }

    fn open_snapshot_sender(self: *Node, slot: usize) !snapshot_sender.Sender {
        const captured = try self.capture_snapshot_sender(slot);
        errdefer self.clear_source_lease(slot, captured.id);
        return snapshot_sender.Sender.create(self.gpa, self.io, captured);
    }

    fn capture_snapshot_sender(self: *Node, slot: usize) !snapshot_sender.Captured {
        try self.enter();
        defer self.leave();
        try self.snapshot_lock.lock(self.io);
        defer self.snapshot_lock.unlock(self.io);
        try self.ledger_lock.lock(self.io);
        defer self.ledger_lock.unlock(self.io);
        const authority = blk: {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (self.role != .leader) return error.NotWritablePrimary;
            break :blk SnapshotAuthority{
                .cluster = self.meta.?.cluster,
                .term = self.term,
                .leader = self.self_index,
            };
        };
        const base = self.ledger.journal.base;
        if (base.position.index == 0) return error.SnapshotRequired;
        if (self.snapshot_wanted) return error.SnapshotRetirementPending;
        var buffer: [snapshot_store.name_bytes_max]u8 = undefined;
        const name = try snapshot_store.archive_name(&buffer, base);
        const file = try self.snapshots.store.directory.openFile(self.io, name, .{});
        const id = meta_mod.random_uuid(self.io);
        const now = snapshot_transfer.now_ms(self.io);
        self.source_leases[slot] = .{
            .id = id,
            .base = base,
            .term = authority.term,
            .deadline_ms = now + self.options.snapshot_policy.transfer_idle_ms,
        };
        return .{
            .file = file,
            .authority = authority,
            .base = base,
            .bytes_max = self.snapshots.store.bytes_max,
            .catchup_until = self.ledger.journal.durable.index,
            .id = id,
            .now = now,
            .idle_ms = self.options.snapshot_policy.transfer_idle_ms,
            .life_ms = self.options.snapshot_policy.transfer_life_ms,
        };
    }

    fn note_snapshot_response(
        self: *Node,
        slot: usize,
        value: *snapshot_sender.Sender,
        response: snapshot_sender.Reply,
    ) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.role != .leader or self.term != value.offer.authority.term) return;
        const peer = &self.peers[slot];
        peer.last_ack_ms = now_ms(self.io);
        if (response.installed) {
            peer.match = value.offer.base.position.index;
            peer.next = peer.match + 1;
            peer.sent_commit = 0;
            peer.poke = true;
            self.advance_commit_locked();
        }
        if (response.wait) peer.retry_after_ms = now_ms(self.io) + 50;
        self.changed.broadcast(self.io);
    }

    fn refresh_source_lease(self: *Node, slot: usize, value: *const snapshot_sender.Sender) void {
        self.snapshot_lock.lockUncancelable(self.io);
        defer self.snapshot_lock.unlock(self.io);
        if (self.source_leases[slot]) |current| {
            if (std.mem.eql(u8, &current.id, &value.offer.id)) {
                self.source_leases[slot] = value.lease();
            }
        }
    }

    fn clear_source_lease(self: *Node, slot: usize, id: [16]u8) void {
        self.snapshot_lock.lockUncancelable(self.io);
        defer self.snapshot_lock.unlock(self.io);
        if (self.source_leases[slot]) |current| {
            if (std.mem.eql(u8, &current.id, &id)) self.source_leases[slot] = null;
        }
    }

    fn close_snapshot_sender(self: *Node, slot: usize, outgoing: *?snapshot_sender.Sender) void {
        if (outgoing.*) |*value| {
            self.clear_source_lease(slot, value.offer.id);
            value.deinit();
            outgoing.* = null;
        }
    }

    fn maintain_snapshot_sender(self: *Node, slot: usize, outgoing: *?snapshot_sender.Sender) void {
        const value = if (outgoing.*) |*current| current else return;
        const done = blk: {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            break :blk self.role != .leader or self.term != value.offer.authority.term or
                (value.phase == .catchup and self.peers[slot].match >= value.catchup_until);
        };
        const pinned = blk: {
            self.snapshot_lock.lockUncancelable(self.io);
            defer self.snapshot_lock.unlock(self.io);
            const lease = self.source_leases[slot] orelse break :blk false;
            break :blk std.mem.eql(u8, &lease.id, &value.offer.id);
        };
        if (done or !pinned or snapshot_transfer.now_ms(self.io) > value.deadline_ms) {
            self.close_snapshot_sender(slot, outgoing);
        }
    }

    /// Holding snapshot_lock and ledger_lock. A lease protects image plus tail,
    /// never just an inode. Expired or former-leader leases cannot pin forever.
    fn snapshot_retirement_allowed(self: *Node, new_base: u64) !void {
        self.mutex.lockUncancelable(self.io);
        const term = self.term;
        const leader = self.role == .leader;
        self.mutex.unlock(self.io);
        const now = snapshot_transfer.now_ms(self.io);
        for (&self.source_leases) |*entry| {
            const lease = entry.* orelse continue;
            if (!leader or lease.term != term or lease.deadline_ms < now) {
                entry.* = null;
            } else if (new_base > lease.base.position.index) return error.SnapshotTransferPinned;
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
        if (reply.get("reason")) |reason| {
            if (reason == .string and std.mem.eql(u8, reason.string, "not initialized")) {
                return self.seed_peer(slot, arena);
            }
        }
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

    /// A member that never joined cannot vote, and only a leader's append
    /// makes it join: an initiator that loses its majority (or crashes) before
    /// its first append lands would leave the set without a leader forever.
    /// Entry 1, the initial config, is a prefix of every history this cluster
    /// can have, so any member holding it may deliver the term-1 leader's
    /// first append itself. mongod also spreads a config by heartbeat.
    fn seed_peer(self: *Node, slot: usize, arena: std.mem.Allocator) !void {
        const built = try self.build_entries(arena, 1);
        // Compacted past entry 1: a majority joined and elections work.
        if (built.prev.position.index != 0 or built.entries.len == 0) return;
        var prev: [3]bson.Pair = undefined;
        put_anchor(&prev, built.prev);
        const reply = try self.peers[slot].client.call(arena, &.{
            .{ .key = "mfReplAppend", .value = .{ .int32 = 1 } },
            .{ .key = "setName", .value = .{ .string = self.options.set_name } },
            .{ .key = "term", .value = .{ .int64 = 1 } },
            .{ .key = "leader", .value = .{ .int32 = @intCast(self.self_index) } },
            .{ .key = "cluster", .value = .{ .binary = .{ .subtype = 4, .data = &self.meta.?.cluster } } },
            .{ .key = "prev", .value = .{ .doc = &prev } },
            .{ .key = "entries", .value = .{ .array = built.entries[0..1] } },
            .{ .key = "commit", .value = .{ .int64 = 0 } },
            .{ .key = "$db", .value = .{ .string = "admin" } },
        }, self.rpc_timeout_ms());
        try peer_mod.expect_ok(reply);
        std.log.info("seeded member {d} with the initial config", .{slot});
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
        const floor = if (!success) try self.peer_retry_floor(&reply) else 1;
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
            p.next = @max(floor, @min(p.next - 1, match + 1));
            p.poke = true;
        }
        self.changed.broadcast(self.io);
    }

    /// A peer may have compacted farther than us. It may raise our retry
    /// floor only when its exact committed anchor matches our retained branch.
    fn peer_retry_floor(self: *Node, reply: *const bson.Document) !u64 {
        const value = reply.get("base") orelse return 1;
        const base = read_anchor(value) orelse return error.PeerProtocol;
        if (base.position.index == 0) return 1;
        try self.ledger_lock.lock(self.io);
        defer self.ledger_lock.unlock(self.io);
        return member_storage.peer_floor(&self.ledger.journal, &base);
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
        const first_index = @max(next, self.ledger.journal.base.position.index + 1);
        const prev = try self.ledger.journal.anchor(first_index - 1);
        var entries: std.ArrayListUnmanaged(bson.Value) = .empty;
        var bytes: usize = 0;
        var index = first_index;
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
    peer_codec.put_anchor(out, anchor);
}

pub fn read_anchor(value: bson.Value) ?journal.Anchor {
    return peer_codec.read_anchor(value);
}

pub fn int_field(doc: bson.Document, name: []const u8) ?i64 {
    return int_pair(doc.pairs, name);
}

pub fn int_pair(pairs: []const bson.Pair, name: []const u8) ?i64 {
    return peer_codec.int_pair(pairs, name);
}

fn timeout(ms: i64) std.Io.Timeout {
    return .{ .duration = .{ .raw = .fromMilliseconds(@max(1, ms)), .clock = .awake } };
}

/// A journal fsync is on every majority write's path; a slow one is a pause.
fn log_slow_sync(io: std.Io, role: []const u8, from_ms: i64) void {
    const took_ms = db.awake_ms(io) - from_ms;
    if (took_ms >= 500) std.log.info("{s} journal fsync took {d} ms", .{ role, took_ms });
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

test "a member votes once per term, and the vote survives a restart" {
    // Two votes in one term let two candidates both reach a majority. The
    // cluster VOPR cannot reach this (pre-vote makes rival candidates in one
    // term rare). Mutation checks: drop the "already voted" refusal in
    // handle_vote and this goes red at the second request; drop its
    // save_term_vote and it goes red after the restart.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/member.log", .{tmp.sub_path});
    defer testing.allocator.free(path);
    var engine: db.Engine = undefined;
    var node = try checkpoint_test_member(io, path, &engine);
    defer node.deinit();

    const hosts = [_][]const u8{ "127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3" };
    var members: [3]bson.Value = undefined;
    var pairs: [3][2]bson.Pair = undefined;
    for (&members, &pairs, hosts, 0..) |*m, *p, host, i| {
        p.* = .{
            .{ .key = "_id", .value = .{ .int32 = @intCast(i) } },
            .{ .key = "host", .value = .{ .string = host } },
        };
        m.* = .{ .doc = p };
    }
    var config: std.ArrayListUnmanaged(u8) = .empty;
    defer config.deinit(testing.allocator);
    try bson.write_doc(&.{
        .{ .key = "_id", .value = .{ .string = "rs" } },
        .{ .key = "members", .value = .{ .array = &members } },
    }, testing.allocator, &config);
    var why: []const u8 = "";
    try node.initiate(config.items, &why);
    const last = node.tail;

    const a: [16]u8 = @splat(0xA);
    const b: [16]u8 = @splat(0xB);
    try testing.expect((try node.handle_vote(.{ .term = 2, .candidate = a, .last = last, .dry_run = false })).granted);
    const refused = try node.handle_vote(.{ .term = 2, .candidate = b, .last = last, .dry_run = false });
    try testing.expect(!refused.granted);
    try testing.expectEqualStrings("already voted", refused.reason);
    // Asking again is a retry, not a second vote.
    try testing.expect((try node.handle_vote(.{ .term = 2, .candidate = a, .last = last, .dry_run = false })).granted);

    node.deinit();
    node = try checkpoint_test_member(io, path, &engine);
    try testing.expect(!(try node.handle_vote(.{ .term = 2, .candidate = b, .last = last, .dry_run = false })).granted);
    // A later term is a fresh vote.
    try testing.expect((try node.handle_vote(.{ .term = 3, .candidate = b, .last = last, .dry_run = false })).granted);
}

test "the commit index is what a majority holds" {
    var three = [_]u64{ 7, 3, 5 };
    try testing.expectEqual(@as(u64, 5), quorum_index(&three, 2));
    var five = [_]u64{ 1, 9, 9, 2, 4 };
    try testing.expectEqual(@as(u64, 4), quorum_index(&five, 3));
    var alone = [_]u64{11};
    try testing.expectEqual(@as(u64, 11), quorum_index(&alone, 1));
}

test "snapshot nomination captured before installation never reads a retired entry" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer testing.allocator.free(path);
    const initial: @import("repl_state.zig").Snapshot = .{
        .generation = 1,
        .state = .{
            .current_term = 7,
            .voted_for = @splat(9),
            .committed = .{ .position = .{ .index = 5, .term = 2 }, .checksum = 8 },
        },
    };
    // Only nomination's ledger/volatile state exists; no Engine is borrowed.
    var node: Node = undefined;
    node.io = io;
    node.ledger_lock = .init;
    node.mutex = .init;
    node.failpoints = null;
    node.nominated_index = 5;
    node.commit_index = 5;
    node.ledger = try ledger_mod.Ledger.create_snapshot(testing.allocator, io, path, .{
        .cluster = @splat(1),
        .member = @splat(2),
    }, .{ .payload_bytes_max = 1024, .file_bytes_max = 4096 }, &initial);
    defer node.ledger.close();
    try node.nominate_captured(3);
    try testing.expectEqualDeep(initial, try node.ledger.snapshot());
    try testing.expectEqual(@as(u64, 5), node.nominated_index);
}

fn cancel_unprotected_nomination_sync(
    userdata: ?*anyopaque,
    file: std.Io.File,
) std.Io.File.SyncError!void {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    const protection = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(protection);
    if (protection != .blocked) return error.Canceled;
    try file.sync(io);
}

test "snapshot nomination defers cancellation through the voter fsync and restores protection" {
    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer testing.allocator.free(path);
    var node: Node = undefined;
    node.ledger_lock = .init;
    node.mutex = .init;
    node.failpoints = null;
    node.nominated_index = 0;
    node.commit_index = 1;
    node.ledger = try ledger_mod.Ledger.create(testing.allocator, io, path, .{
        .cluster = @splat(1),
        .member = @splat(2),
    }, .{ .payload_bytes_max = 1024, .file_bytes_max = 4096 });
    defer node.ledger.close();
    try node.ledger.save_term_vote(1, @splat(3));
    try node.ledger.append(.{ .index = 1, .term = 1 }, .noop, noop_payload);
    try node.ledger.sync();
    var vtable = io.vtable.*;
    vtable.fileSync = cancel_unprotected_nomination_sync;
    node.io = .{ .userdata = io.userdata, .vtable = &vtable };
    node.ledger.state.io = node.io;
    const Worker = struct {
        fn run(value: *Node) !void {
            try value.nominate_captured(1);
            const previous = value.io.swapCancelProtection(.blocked);
            defer _ = value.io.swapCancelProtection(previous);
            try testing.expectEqual(std.Io.CancelProtection.unblocked, previous);
        }
    };
    // Run on a spawned task: the main thread has no cancellation state.
    var future = try std.Io.concurrent(io, Worker.run, .{&node});
    try future.await(io);
    try testing.expectEqual(@as(u64, 1), node.nominated_index);
    try testing.expectEqual(
        @as(u64, 1),
        (try node.ledger.snapshot()).state.committed.position.index,
    );
    try testing.expect(!node.ledger.fenced);
}

test "snapshot retirement priority defers replacement leases before opening an image" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer testing.allocator.free(path);
    const initial: @import("repl_state.zig").Snapshot = .{
        .generation = 1,
        .state = .{
            .current_term = 7,
            .committed = .{ .position = .{ .index = 5, .term = 2 }, .checksum = 8 },
        },
    };
    // Capture borrows no Engine bytes. Only its locks, authority and Store
    // exist here; the missing archive proves the priority check precedes I/O.
    var node: Node = undefined;
    node.io = io;
    node.engine_lock = .init;
    node.engine_open = true;
    node.fenced = false;
    node.snapshot_lock = .init;
    node.ledger_lock = .init;
    node.mutex = .init;
    node.role = .leader;
    node.term = 7;
    node.self_index = 0;
    node.meta = .{ .cluster = @splat(1), .member = @splat(2), .generation = @splat(3) };
    node.source_leases = @splat(null);
    node.snapshot_wanted = true;
    node.ledger = try ledger_mod.Ledger.create_snapshot(testing.allocator, io, path, .{
        .cluster = @splat(1),
        .member = @splat(2),
    }, .{ .payload_bytes_max = 1024, .file_bytes_max = 4096 }, &initial);
    defer node.ledger.close();
    node.snapshots = try member_storage.Storage.init(testing.allocator, io, path, 1024 * 1024);
    defer node.snapshots.deinit();
    try testing.expectError(error.SnapshotRetirementPending, node.capture_snapshot_sender(1));
    try testing.expect(node.source_leases[1] == null);
    node.set_snapshot_wanted(false);
    try testing.expectError(error.FileNotFound, node.capture_snapshot_sender(1));
}

const CheckpointState = struct {
    voter: @import("repl_state.zig").Snapshot,
    meta: meta_mod.Meta,
    applied: journal.Anchor,
    uuid: [16]u8,

    fn capture(node: *Node) !CheckpointState {
        return .{
            .voter = try node.ledger.snapshot(),
            .meta = node.meta.?,
            .applied = node.engine.applied,
            .uuid = node.engine.get_collection("d", "a").?.uuid.?,
        };
    }

    fn expect(self: *const CheckpointState, node: *Node) !void {
        try testing.expectEqualDeep(self.voter, try node.ledger.snapshot());
        try testing.expectEqualDeep(self.meta, node.meta.?);
        try testing.expectEqualDeep(self.applied, node.engine.applied);
        try testing.expectEqualDeep(self.uuid, node.engine.get_collection("d", "a").?.uuid.?);
    }
};

fn checkpoint_test_member(io: std.Io, path: []const u8, engine: *db.Engine) !*Node {
    return Node.init(testing.allocator, io, .{
        .db_path = path,
        .set_name = "rs",
        .key = @splat(4),
        .me = "127.0.0.1:1",
        .journal_bytes_max = @import("repl_snapshot_generation_fixture.zig").options.file_bytes_max,
    }, engine);
}

fn checkpoint_sync_no_space(_: ?*anyopaque, _: std.Io.File) std.Io.File.SyncError!void {
    return error.NoSpaceLeft;
}

const LiveSessionFixture = struct {
    tmp: testing.TmpDir,
    path: []u8,
    engine: *db.Engine,
    node: *Node,
    node_open: bool = true,

    fn init(io: std.Io) !LiveSessionFixture {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/member.log", .{
            tmp.sub_path,
        });
        errdefer testing.allocator.free(path);
        const directory = try std.fmt.allocPrint(testing.allocator, "{s}.repl", .{path});
        defer testing.allocator.free(directory);
        try std.Io.Dir.cwd().createDirPath(io, directory);
        var ledger = try @import("repl_snapshot_generation_fixture.zig").create_receiver(
            testing.allocator,
            io,
            directory,
        );
        ledger.close();
        const engine = try testing.allocator.create(db.Engine);
        errdefer testing.allocator.destroy(engine);
        const node = try checkpoint_test_member(io, path, engine);
        errdefer node.deinit();
        node.role = .leader;
        node.writable = true;
        engine.sessions.idle_timeout_ms = 10;
        _ = try node.reap_sessions(100); // Durably retire the fixture's old history.
        return .{ .tmp = tmp, .path = path, .engine = engine, .node = node };
    }

    fn deinit(self: *LiveSessionFixture) void {
        if (self.node_open) self.node.deinit();
        testing.allocator.destroy(self.engine);
        testing.allocator.free(self.path);
        self.tmp.cleanup();
    }

    fn reopen(self: *LiveSessionFixture, io: std.Io) !void {
        self.node.deinit();
        self.node_open = false;
        self.node = try checkpoint_test_member(io, self.path, self.engine);
        self.node_open = true;
        self.node.role = .leader;
        self.node.writable = true;
        self.engine.sessions.idle_timeout_ms = 10;
    }

    fn record(self: *LiveSessionFixture, id: session.Id, txn: i64, wall_ms: i64) !void {
        const claimed = try self.node.checkout_session(id, txn, wall_ms);
        defer self.engine.sessions.checkin(self.node.io, claimed.row, wall_ms);
        try self.node.begin_write();
        var gated = true;
        defer if (gated) {
            _ = self.node.end_write() catch null;
        };
        const result: session.Outcome = .{
            .n = 1,
            .doc = recovery_fixture.post8,
        };
        try self.engine.sessions.reserve(self.node.io, claimed.row, 1, result.doc.len);
        self.engine.sessions.record(claimed.row, 0, result);
        try self.node.capture.record_retry(id, txn, wall_ms, &.{.{
            .stmt_id = 0,
            .outcome = result,
        }});
        gated = false;
        _ = try self.node.end_write();
    }
};

test "session live admission retires before reuse and survives WAL and checkpoint" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try LiveSessionFixture.init(io);
    defer env.deinit();
    env.engine.sessions.capacity = 2;
    try env.record(@splat(10), 9, 100);
    try env.record(@splat(11), 7, 101);
    try testing.expectEqual(@as(u32, 2), env.engine.sessions.live(io));
    try env.record(@splat(12), 3, 112);
    try testing.expect(!env.engine.sessions.map.contains(@splat(10)));
    try testing.expect(!env.engine.sessions.map.contains(@splat(11)));
    try env.record(@splat(10), 0, 113);
    const last = try env.node.ledger.journal.read(env.engine.applied.position.index);
    const view = try outcome.open(last.kind, last.payload, env.node.scratch);
    try testing.expect(view.explicit_retirement and view.history.?.txn_number == 0);
    for (0..2) |round| {
        try env.reopen(io);
        try testing.expect(env.engine.sessions.durable_retirement);
        try testing.expectEqual(@as(u32, 2), env.engine.sessions.live(io));
        try testing.expectEqual(@as(i64, 0), env.engine.sessions.map.get(@splat(10)).?.txn_number);
        const row = env.engine.sessions.map.get(@splat(12)).?;
        try testing.expectEqual(@as(i64, 3), row.txn_number);
        try testing.expectEqualSlices(u8, recovery_fixture.post8, row.at(0).outcome.doc);
        if (round == 0) try env.engine.checkpoint();
    }
}

test "session live lease retains canonical history without promoting unknown intent or gossip" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try LiveSessionFixture.init(io);
    defer env.deinit();
    try env.record(@splat(10), 7, 100);
    const applied_time = env.node.applied_time;
    env.engine.clock.advance(io, applied_time + 1000);
    const claimed = try env.node.checkout_session(@splat(10), 7, 109);
    env.engine.sessions.checkin(io, claimed.row, 109);
    const backwards = try env.node.checkout_session(@splat(10), 7, 105);
    env.engine.sessions.checkin(io, backwards.row, 105);
    try testing.expectEqual(@as(i64, 109), backwards.row.last_use_ms);
    try testing.expectEqual(@as(u32, 0), try env.node.reap_sessions(115));
    const intent = try env.node.checkout_session(@splat(11), 99, 115);
    env.engine.sessions.checkin(io, intent.row, 115);
    const entry = try env.node.ledger.journal.read(intent.index);
    const view = try outcome.open(entry.kind, entry.payload, env.node.scratch);
    try testing.expectEqual(applied_time, view.cluster_time);
    try testing.expect(view.session_update != null);
    try testing.expectEqual(repl_sessions.Mode.touch, view.session_update.?.mode);
    try env.reopen(io);
    try testing.expect(!env.engine.sessions.map.contains(@splat(11)));
    const row = env.engine.sessions.map.get(@splat(10)).?;
    try testing.expectEqual(@as(i64, 7), row.txn_number);
    try testing.expectEqual(@as(i64, 109), row.last_use_ms);
    try testing.expectEqual(@as(u32, 1), row.at(0).outcome.n);
    try testing.expectEqual(@as(u32, 1), try env.node.reap_sessions(119));
    try env.reopen(io);
    try testing.expectEqual(@as(u32, 0), env.engine.sessions.live(io));
}

test "session live retirement shortage leaves journal native anchor and rows unchanged" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try LiveSessionFixture.init(io);
    defer env.deinit();
    try env.record(@splat(10), 7, 100);
    const saved = env.engine.applied;
    const seq = env.engine.seq;
    const maximum = env.node.ledger.journal.file_bytes_max;
    env.node.ledger.journal.file_bytes_max = env.node.ledger.journal.tail.offset;
    try testing.expectError(error.ReplicationJournalFull, env.node.reap_sessions(110));
    env.node.ledger.journal.file_bytes_max = maximum;
    const allocator = env.engine.log.gpa;
    env.engine.log.scratch.deinit(allocator);
    env.engine.log.scratch = .empty;
    var failing = testing.FailingAllocator.init(allocator, .{ .fail_index = 0 });
    env.engine.log.gpa = failing.allocator();
    defer env.engine.log.gpa = allocator;
    try testing.expectError(error.OutOfMemory, env.node.reap_sessions(110));
    try testing.expectEqualDeep(saved, env.engine.applied);
    try testing.expectEqual(seq, env.engine.seq);
    try testing.expectEqualDeep(saved.position, env.node.ledger.journal.durable);
    try testing.expectEqual(@as(i64, 7), env.engine.sessions.map.get(@splat(10)).?.txn_number);
    try testing.expect(!env.engine.replication_fenced);
}

test "session live follower defers a busy retirement before native redo" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try LiveSessionFixture.init(io);
    defer env.deinit();
    try env.record(@splat(10), 7, 100);
    const saved = env.engine.applied;
    const seq = env.engine.seq;
    const generation = env.engine.log.identity.?.generation;
    var buffer: [128]u8 = undefined;
    const bytes = try repl_sessions.encode(&buffer, .{
        .mode = .retire,
        .ids = &.{@splat(10)},
        .cluster_time = env.node.applied_time,
        .wall_ms = 110,
    });
    try env.node.ledger.append(.{
        .index = saved.position.index + 1,
        .term = env.node.term,
    }, .outcome, bytes);
    try env.node.ledger.sync();
    env.node.role = .follower;
    const row = try env.engine.sessions.checkout(io, @splat(10), 7, 100);
    var held = true;
    defer if (held) env.engine.sessions.checkin(io, row, 100);
    try testing.expectError(error.ApplyDeferred, env.node.apply_next());
    try testing.expectEqualDeep(saved, env.engine.applied);
    try testing.expectEqual(seq, env.engine.seq);
    try testing.expectEqual(error.SessionBusy, env.node.deferred_cause);
    env.engine.sessions.checkin(io, row, 100);
    held = false;
    try env.node.apply_next();
    try testing.expectEqual(saved.position.index + 1, env.engine.applied.position.index);
    try testing.expect(!env.engine.sessions.map.contains(@splat(10)));
    try testing.expectEqualDeep(generation, env.engine.log.identity.?.generation);
    try env.reopen(io);
    try testing.expect(!env.engine.sessions.map.contains(@splat(10)));
}

test "session live checkout never holds the cluster gate while waiting for an owner" {
    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var env = try LiveSessionFixture.init(io);
    defer env.deinit();
    const id: session.Id = @splat(10);
    const claimed = try env.node.checkout_session(id, 0, 100);
    var held = true;
    defer if (held) env.engine.sessions.checkin(io, claimed.row, 100);
    const Worker = struct {
        fn run(node: *Node, value: session.Id) !void {
            const next = try node.checkout_session(value, 0, 100);
            node.engine.sessions.checkin(node.io, next.row, 100);
        }
    };
    var future = try std.Io.concurrent(io, Worker.run, .{ env.node, id });
    defer future.cancel(io) catch {};
    var waiting = false;
    for (0..2000) |_| {
        env.engine.sessions.mutex.lockUncancelable(io);
        waiting = claimed.row.waiters != 0;
        env.engine.sessions.mutex.unlock(io);
        if (waiting) break;
        try std.Io.sleep(io, .fromMilliseconds(1), .awake);
    }
    const gate_free = env.engine.cluster_gate.tryLock();
    if (gate_free) env.engine.cluster_gate.unlock(io);
    env.engine.sessions.checkin(io, claimed.row, 100);
    held = false;
    try future.await(io);
    try testing.expect(waiting);
    try testing.expect(gate_free);
}

const SessionSyncWitness = struct {
    var calls: std.atomic.Value(u32) = .init(0);
    var unprotected: std.atomic.Value(u32) = .init(0);

    fn sync(userdata: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
        const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
        const io = threaded.io();
        const previous = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(previous);
        _ = calls.fetchAdd(1, .monotonic);
        if (previous != .blocked) _ = unprotected.fetchAdd(1, .monotonic);
        try file.sync(io);
    }
};

test "session live retirement defers cancellation across both fsyncs and restores its caller" {
    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var env = try LiveSessionFixture.init(io);
    defer env.deinit();
    try env.record(@splat(10), 7, 100);
    SessionSyncWitness.calls.store(0, .monotonic);
    SessionSyncWitness.unprotected.store(0, .monotonic);
    var vtable = io.vtable.*;
    vtable.fileSync = SessionSyncWitness.sync;
    const tracked: std.Io = .{ .userdata = io.userdata, .vtable = &vtable };
    env.node.ledger.journal.io = tracked;
    env.engine.log.io = tracked;
    const Worker = struct {
        fn run(node: *Node) !void {
            try testing.expectEqual(@as(u32, 1), try node.reap_sessions(110));
            const previous = node.io.swapCancelProtection(.blocked);
            defer _ = node.io.swapCancelProtection(previous);
            try testing.expectEqual(std.Io.CancelProtection.unblocked, previous);
        }
    };
    var future = try std.Io.concurrent(io, Worker.run, .{env.node});
    try future.await(io);
    try testing.expect(SessionSyncWitness.calls.load(.monotonic) >= 2);
    try testing.expectEqual(@as(u32, 0), SessionSyncWitness.unprotected.load(.monotonic));
    try testing.expect(!env.engine.sessions.map.contains(@splat(10)));
}

test "session live follower can reap expired local-only intents before applying new history" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try LiveSessionFixture.init(io);
    defer env.deinit();
    env.engine.sessions.capacity = 2;
    for ([_]u8{ 10, 11 }) |id| {
        const claimed = try env.node.checkout_session(@splat(id), 99, 100);
        env.engine.sessions.checkin(io, claimed.row, 100);
    }
    try env.node.step_down(60_000, 0, true);
    var output: [1024]u8 = undefined;
    var scratch: [1024]u8 = undefined;
    const bytes = try outcome.encode(&output, &scratch, .{
        .cluster_time = env.node.applied_time + 1,
        .wall_ms = 110,
        .operations = &.{},
        .explicit_retirement = true,
        .history = .{ .mode = .retry, .session_id = @splat(12), .txn_number = 0, .last_use_ms = 110 },
        .statements = &.{.{ .stmt_id = 0, .outcome = .{ .n = 1, .doc = recovery_fixture.post8 } }},
    });
    const index = env.engine.applied.position.index + 1;
    try env.node.ledger.append(.{ .index = index, .term = env.node.term }, .outcome, bytes);
    try env.node.ledger.sync();
    try testing.expectError(error.ApplyDeferred, env.node.apply_next());
    try testing.expectEqual(error.TooManySessions, env.node.deferred_cause);
    try testing.expectEqual(@as(u32, 2), env.engine.sessions.sweep(io, 110));
    try env.node.apply_next();
    try testing.expectEqual(index, env.engine.applied.position.index);
    try testing.expectEqual(@as(u32, 1), env.engine.sessions.live(io));
    const row = env.engine.sessions.map.get(@splat(12)).?;
    try testing.expect(row.canonical_id);
    try testing.expectEqualSlices(u8, recovery_fixture.post8, row.at(0).outcome.doc);
    try testing.expectEqual(@as(u32, 0), env.engine.sessions.sweep(io, 120));
}

test "session live canonical provenance survives a higher intent and native checkpoint" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var env = try LiveSessionFixture.init(io);
    defer env.deinit();
    try env.record(@splat(10), 7, 100);
    const higher = try env.node.checkout_session(@splat(10), 99, 101);
    env.engine.sessions.checkin(io, higher.row, 101);
    const unknown = try env.node.checkout_session(@splat(11), 99, 101);
    env.engine.sessions.checkin(io, unknown.row, 101);
    try testing.expect(higher.row.canonical_id);
    try testing.expectEqual(@as(usize, 0), higher.row.count());
    try testing.expect(!unknown.row.canonical_id);
    try env.engine.checkpoint();
    try env.reopen(io);
    try testing.expectEqual(@as(u32, 4), env.engine.catalog_read_version);
    try env.node.step_down(60_000, 0, true);
    try testing.expectEqual(@as(u32, 1), env.engine.sessions.sweep(io, 111));
    try testing.expect(!env.engine.sessions.map.contains(@splat(11)));
    const row = env.engine.sessions.map.get(@splat(10)).?;
    try testing.expect(row.canonical_id);
    try testing.expectEqual(@as(i64, 99), row.txn_number);
    const next = try env.engine.sessions.checkout(io, @splat(10), 100, 112);
    env.engine.sessions.checkin(io, next, 112);
    try testing.expect(next.canonical_id);
    try testing.expectEqual(@as(u32, 0), env.engine.sessions.sweep(io, 122));
}

test "member checkpoint rearms failed native I/O and preserves authority identity and UUID" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/member.log", .{
        tmp.sub_path,
    });
    defer testing.allocator.free(path);
    const directory = try std.fmt.allocPrint(testing.allocator, "{s}.repl", .{path});
    defer testing.allocator.free(directory);
    try std.Io.Dir.cwd().createDirPath(io, directory);
    var ledger = try @import("repl_snapshot_generation_fixture.zig").create_receiver(
        testing.allocator,
        io,
        directory,
    );
    ledger.close();
    var saved: CheckpointState = undefined;
    {
        var engine: db.Engine = undefined;
        const node = try checkpoint_test_member(io, path, &engine);
        defer node.deinit();
        saved = try CheckpointState.capture(node);
        node.engine.checkpoint_threshold = 1;
        // Replay restores end_pos, but the since-open byte counter starts at
        // zero. Old retained WAL must still trigger maintenance after restart.
        node.engine.log.log_bytes = 0;
        node.engine.checkpoint_pending.store(false, .release);
        var vtable = io.vtable.*;
        vtable.fileSync = checkpoint_sync_no_space;
        const original_io = node.engine.pager.io;
        defer node.engine.pager.io = original_io;
        node.engine.pager.io = .{ .userdata = io.userdata, .vtable = &vtable };
        try testing.expectError(error.NoSpaceLeft, node.checkpoint_materialization());
        try testing.expect(node.engine.checkpoint_pending.load(.acquire));
        try saved.expect(node);
        node.engine.pager.io = original_io;
        try node.checkpoint_materialization();
        try testing.expect(!node.engine.checkpoint_pending.load(.acquire));
        try testing.expectEqual(
            @as(u64, node.engine.log.header_bytes),
            try node.engine.log.file.length(io),
        );
        try saved.expect(node);
    }
    var engine: db.Engine = undefined;
    const node = try checkpoint_test_member(io, path, &engine);
    defer node.deinit();
    try saved.expect(node);
}

fn heartbeat_test_node(io: std.Io) !*Node {
    const node = try testing.allocator.create(Node);
    errdefer testing.allocator.destroy(node);
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    errdefer arena.deinit();
    const members = try arena.allocator().alloc(MemberConfig, 3);
    for (members, 0..) |*member, i| member.* = .{ .id = @intCast(i), .host = "localhost:1" };
    node.* = undefined;
    node.io = io;
    node.mutex = .init;
    node.changed = .init;
    node.ledger_lock = .init;
    node.config = .{
        .arena = arena,
        .name = "rs",
        .version = 1,
        .members = members,
        .election_timeout_ms = 1000,
        .heartbeat_interval_ms = 200,
        .raw = &.{},
    };
    node.meta = .{ .cluster = @splat(1), .member = @splat(2), .generation = @splat(3) };
    node.self_index = 0;
    node.role = .follower;
    node.configured_cluster = @splat(1);
    node.term = 7;
    node.leader_index = 1;
    node.fenced = false;
    node.stopping = false;
    node.leader_contact_ms = 123;
    node.election_deadline_ms = 456;
    node.commit_index = 5;
    node.applied_index = 8;
    for (&node.peers) |*peer| peer.* = .{ .client = undefined, .heartbeat_client = undefined };
    return node;
}

fn heartbeat_test_deinit(node: *Node) void {
    node.config.?.deinit();
    testing.allocator.destroy(node);
}

test "heartbeat accepts only a previously accepted leader in the durable current term" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const node = try heartbeat_test_node(threaded.io());
    defer heartbeat_test_deinit(node);
    const request: Node.HeartbeatRequest = .{ .cluster = @splat(1), .term = 7, .leader = 1 };
    try testing.expect(node.handle_heartbeat(request).accepted);
    try testing.expect(node.leader_contact_ms > 123);
    const Case = struct {
        term: u64 = 7,
        leader: usize = 1,
        cluster: u8 = 1,
        role: Role = .follower,
        known: ?usize = 1,
        fenced: bool = false,
        stopping: bool = false,
    };
    const cases = [_]Case{
        .{ .term = 6 },     .{ .term = 8 },    .{ .leader = 0 },        .{ .leader = 2 },
        .{ .leader = 3 },   .{ .cluster = 9 }, .{ .role = .candidate }, .{ .role = .leader },
        .{ .known = null }, .{ .known = 2 },   .{ .fenced = true },     .{ .stopping = true },
    };
    for (cases) |case| {
        node.role = case.role;
        node.leader_index = case.known;
        node.fenced = case.fenced;
        node.stopping = case.stopping;
        node.leader_contact_ms = 123;
        node.election_deadline_ms = 456;
        const reply = node.handle_heartbeat(.{
            .cluster = @splat(case.cluster),
            .term = case.term,
            .leader = case.leader,
        });
        try testing.expect(!reply.accepted);
        try testing.expectEqual(@as(u64, 7), node.term);
        try testing.expectEqual(@as(i64, 123), node.leader_contact_ms);
        try testing.expectEqual(@as(i64, 456), node.election_deadline_ms);
    }
}

test "heartbeat contact completes while the journal lock is held" {
    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    const node = try heartbeat_test_node(io);
    defer heartbeat_test_deinit(node);
    var done: std.atomic.Value(bool) = .init(false);
    const Worker = struct {
        fn run(value: *Node, completed: *std.atomic.Value(bool)) bool {
            const accepted = value.handle_heartbeat(.{
                .cluster = @splat(1),
                .term = 7,
                .leader = 1,
            }).accepted;
            completed.store(true, .release);
            return accepted;
        }
    };
    node.ledger_lock.lockUncancelable(io);
    var locked = true;
    defer if (locked) node.ledger_lock.unlock(io);
    var future = try std.Io.concurrent(io, Worker.run, .{ node, &done });
    const deadline = now_ms(io) + 1000;
    while (!done.load(.acquire) and now_ms(io) < deadline) {
        try std.Io.sleep(io, .fromMilliseconds(5), .awake);
    }
    const before_release = done.load(.acquire);
    node.ledger_lock.unlock(io);
    locked = false;
    try testing.expect(future.await(io));
    try testing.expect(before_release);
}

test "heartbeat replies prove contact without advancing replication or commit" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const node = try heartbeat_test_node(threaded.io());
    defer heartbeat_test_deinit(node);
    node.role = .leader;
    node.peers[1].match = 3;
    node.peers[1].next = 4;
    node.peers[1].applied = 2;
    node.peers[1].applied_time = 42;
    node.note_heartbeat_response(1, 7, 7, true);
    try testing.expect(node.peers[1].last_ack_ms > 0);
    try testing.expectEqual(@as(u64, 3), node.peers[1].match);
    try testing.expectEqual(@as(u64, 4), node.peers[1].next);
    try testing.expectEqual(@as(u64, 2), node.peers[1].applied);
    try testing.expectEqual(@as(clock.Time, 42), node.peers[1].applied_time);
    try testing.expectEqual(@as(u64, 5), node.commit_index);
    try testing.expectEqual(@as(u64, 8), node.applied_index);
    const Case = struct { term: u64, reply: u64, accepted: bool, role: Role = .leader };
    const cases = [_]Case{
        .{ .term = 6, .reply = 6, .accepted = true },
        .{ .term = 7, .reply = 8, .accepted = true },
        .{ .term = 7, .reply = 6, .accepted = true },
        .{ .term = 7, .reply = 7, .accepted = false },
        .{ .term = 7, .reply = 7, .accepted = true, .role = .follower },
    };
    for (cases) |case| {
        node.peers[1].last_ack_ms = 0;
        node.role = case.role;
        node.note_heartbeat_response(1, case.term, case.reply, case.accepted);
        try testing.expectEqual(@as(i64, 0), node.peers[1].last_ack_ms);
    }
}
