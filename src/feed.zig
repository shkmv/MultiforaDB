//! The change feed: what `$changeStream` reads.
//!
//! The feed is not the log (`docs/M5_CHANGE_STREAMS_DESIGN_REVIEW.md` §2). A
//! log record holds a document's new bytes. It does not say whether the write
//! was an insert, an update or a replace, or what an update changed. A feed
//! rebuilt from the log would emit every update as a replace with no
//! `updateDescription`, and a client could not detect the error. So the write
//! path publishes events: it holds the verb and both documents at the moment
//! the write becomes visible.
//!
//! The feed lives in memory and does not survive a restart. mongod's window is
//! its oplog, and it answers `ChangeStreamHistoryLost` when a resume token falls
//! outside it. This feed answers the same code for the same reason. Its window
//! is smaller and a restart empties it.
const std = @import("std");
const atomic = @import("atomic.zig");
const bson = @import("bson.zig");
const assert_mod = @import("assert.zig");
const assert_msg = assert_mod.assert_msg;

/// The event type. `invalidate` is not a write: it tells every stream on a
/// namespace that the namespace is gone. It is an entry in the ring instead of a
/// flag on a cursor, so a reader parked in `getMore` wakes the same way it does
/// for a document.
pub const Verb = enum {
    insert,
    update,
    replace,
    delete,
    rename,
    drop,
    drop_database,
    invalidate,

    pub fn name(self: Verb) []const u8 {
        return switch (self) {
            .insert => "insert",
            .update => "update",
            .replace => "replace",
            .delete => "delete",
            .rename => "rename",
            .drop => "drop",
            .drop_database => "dropDatabase",
            .invalidate => "invalidate",
        };
    }
};

/// How many events the ring holds, and how many bytes they may occupy in total.
/// The two bounds cover different cases: a burst of small deletes exhausts the
/// count, and one 16 MB document exhausts the bytes. A reader too slow for
/// either gets `ChangeStreamHistoryLost`, a refusal instead of an unbounded
/// allocation (PLAN D5).
///
/// No data exists to choose these numbers, so they are flags. The right window
/// depends on the deployment: how fast its writers are and how far behind its
/// watchers may fall. These are the defaults; `--change-stream-events` and
/// `--change-stream-bytes` override them.
pub const default_capacity: usize = 1024;
pub const default_max_bytes: usize = 4 << 20;

const Entry = struct {
    seq: u64,
    /// A replica set member's position for this event: the journal entry that
    /// carried it and its ordinal within that entry (`stamp_of`). Zero on a
    /// standalone feed, which positions by `seq`.
    stamp: u64 = 0,
    /// Kept beside the bytes: a search of them matched any document that
    /// merely contained the string "invalidate" and closed the stream.
    invalidate: bool,
    /// Owned. The namespace is stored beside the event instead of parsed out of
    /// it, because every reader filters on it.
    db: []u8,
    coll: []u8,
    /// The serialized event document, built once at publication. A `getMore`
    /// copies it instead of rebuilding it, so the cost falls on the writer,
    /// where it is bounded, instead of on every reader.
    bytes: []u8,
    /// The allocation `bytes` sits at the front of. The event is written into a
    /// buffer sized up front and kept at that size, because shrinking it to fit
    /// cost one more copy of the document per write.
    allocation: []u8,

    fn deinit(self: *Entry, gpa: std.mem.Allocator) void {
        gpa.free(self.db);
        gpa.free(self.coll);
        gpa.free(self.allocation);
    }
};

/// What a publisher passes in. The caller has all of it at the write, and none
/// of it can be recovered afterwards, so publication cannot be deferred.
pub const Change = struct {
    verb: Verb,
    db: []const u8,
    coll: []const u8,
    /// `{_id: <value>}` as serialized BSON, or empty for a namespace event.
    document_key: []const u8 = &.{},
    /// The document after the write, for `insert` and `replace`. Empty
    /// otherwise: an `update` carries a description instead, and a `delete`
    /// carries nothing.
    full_document: []const u8 = &.{},
    /// `{updatedFields: {...}, removedFields: [...], truncatedArrays: []}` as
    /// serialized BSON, for `update` only.
    update_description: []const u8 = &.{},
    /// Where a renamed collection went. Only a `rename` sets them. The event is
    /// the only place a watcher of the old namespace learns the new name.
    to_db: []const u8 = &.{},
    to_coll: []const u8 = &.{},
    /// The cluster time the write took, so the event and the write's reported
    /// `operationTime` are the same value instead of two clock readings.
    cluster_time: u64,
    wall_ms: i64,
};

pub const Feed = struct {
    gpa: std.mem.Allocator,
    /// A leaf mutex like the clock's: no other lock is taken while it is held.
    /// It is taken inside the collection lock the write already holds, so the
    /// order is catalog -> collection -> feed, and an event is never published
    /// before its write is visible.
    mutex: std.Io.Mutex = .init,
    /// Signalled by every publication. A `getMore` waits holding no lock. A
    /// reader parked while holding the catalog lock would stop every writer,
    /// the deadlock the M4 lock work prevents.
    ready: std.Io.Condition = .init,
    entries: std.ArrayListUnmanaged(Entry) = .empty,
    /// Index of the oldest entry in `entries`, which is used as a ring.
    head: usize = 0,
    bytes: usize = 0,
    /// The seq the next event will get. Starts at 1: 0 is "before anything",
    /// which is what a stream opened on an empty server resumes from.
    next_seq: u64 = 1,
    /// The oldest seq still in the ring. A resume point below it has fallen out
    /// of the window. That case answers ChangeStreamHistoryLost instead of
    /// silently restarting from now.
    oldest_seq: u64 = 1,
    /// Drawn once per process, so a token from a previous run is rejected
    /// instead of accidentally valid. The seq space restarts at 1 on every
    /// open; without a generation, a stale token would name a real position in
    /// a feed that never held its event.
    generation: u32,
    /// How many events the ring holds and how many bytes they may occupy. Set
    /// per feed, not globally: the C API and the browser front-end each open
    /// their own engine, and one process may hold two with different windows.
    capacity: usize = default_capacity,
    max_bytes: usize = default_max_bytes,
    /// A replica set member's feed positions by the journal, not by `seq`
    /// (docs/P4_CLUSTER_DESIGN_REVIEW.md §5). Every member publishes an entry's
    /// events as it applies the entry, in journal order, so `(index, ordinal)`
    /// names the same event on every member and across a failover. A token
    /// carries it and the cluster's tag instead of a process generation. Only
    /// committed entries are visible, so a stream never shows a write a
    /// rollback could undo. Null on a standalone feed.
    cluster_tag: ?u32 = null,
    /// The journal entry whose events are being published now, and the
    /// ordinal of the next one; set by the member under its write gate.
    stamp_index: u64 = 0,
    stamp_ordinal: u64 = 0,
    /// The highest entry a reader may see: committed and applied here.
    visible_index: atomic.Value(u64) = .init(0),
    /// The highest stamp the ring has dropped; a position below it has lost
    /// history.
    dropped_stamp: u64 = 0,

    pub fn init(gpa: std.mem.Allocator, generation: u32) Feed {
        return .{ .gpa = gpa, .generation = generation };
    }

    /// `init` with a configured window. Zero means the default, not "no
    /// history": a feed with no room would drop every event and answer
    /// `ChangeStreamHistoryLost` to every read.
    pub fn init_with_window(gpa: std.mem.Allocator, generation: u32, events: usize, bytes: usize) Feed {
        return .{
            .gpa = gpa,
            .generation = generation,
            .capacity = if (events == 0) default_capacity else events,
            .max_bytes = if (bytes == 0) default_max_bytes else bytes,
        };
    }

    pub fn deinit(self: *Feed) void {
        for (self.entries.items) |*e| e.deinit(self.gpa);
        self.entries.deinit(self.gpa);
    }

    /// Append an event and wake every parked reader. Never fails the write it
    /// describes: a feed that cannot allocate drops the oldest history, which
    /// costs a slow reader its resume point and costs the writer nothing.
    ///
    /// Returns the sequence the event was given, or 0 if it was dropped. The
    /// caller keeps it, because it identifies the write outside the feed too:
    /// the MVCC version index is keyed by it, and `fullDocument: "updateLookup"`
    /// means the document as of this seq. One counter serves both so the two
    /// never need to be proved equal at each write.
    pub fn publish(self: *Feed, io: std.Io, change: Change) u64 {
        self.mutex.lock(io) catch {
            // Cancellation on the write path. The write has already happened,
            // and not publishing would hide it from every watcher forever, the
            // failure this module exists to prevent. So the event is dropped only
            // here, where the reader recovers through its resume token falling
            // out of the window (HistoryLost).
            return 0;
        };
        defer self.mutex.unlock(io);

        const seq = self.next_seq;
        const stamp = if (self.cluster_tag != null) stamp_of(self.stamp_index, self.stamp_ordinal) else 0;
        var doc = self.build(if (self.cluster_tag != null) stamp else seq, change) catch return 0;
        const db_copy = self.gpa.dupe(u8, change.db) catch {
            doc.deinit(self.gpa);
            return 0;
        };
        const coll_copy = self.gpa.dupe(u8, change.coll) catch {
            doc.deinit(self.gpa);
            self.gpa.free(db_copy);
            return 0;
        };
        var entry: Entry = .{
            .seq = seq,
            .stamp = stamp,
            .invalidate = change.verb == .invalidate,
            .db = db_copy,
            .coll = coll_copy,
            .bytes = doc.items,
            .allocation = doc.allocatedSlice(),
        };
        if (self.cluster_tag != null) self.stamp_ordinal += 1;

        if (self.entries.items.len < self.capacity) {
            self.entries.append(self.gpa, entry) catch {
                entry.deinit(self.gpa);
                return 0;
            };
        } else {
            // The ring is full: drop the oldest entry and move `oldest_seq`
            // with it. This is how the history window advances.
            var victim = &self.entries.items[self.head];
            self.bytes -= victim.bytes.len;
            self.dropped_stamp = @max(self.dropped_stamp, victim.stamp);
            victim.deinit(self.gpa);
            self.entries.items[self.head] = entry;
            self.head = (self.head + 1) % self.capacity;
        }
        self.bytes += entry.bytes.len;
        self.next_seq = seq + 1;
        self.trim();
        self.oldest_seq = self.oldest_in_ring();
        self.ready.broadcast(io);
        return seq;
    }

    /// Drop from the oldest end until the byte bound holds.
    fn trim(self: *Feed) void {
        if (self.bytes <= self.max_bytes) return;
        // Put the oldest entry first in memory before removing anything. A
        // wrapped ring (`head != 0`) that shrinks below capacity is appended to
        // at its physical end, which is the middle of its logical order, and
        // readers then skipped or repeated events. Unwrapped, the end is the
        // newest slot.
        if (self.head != 0) {
            std.mem.rotate(Entry, self.entries.items, self.head);
            self.head = 0;
        }
        while (self.bytes > self.max_bytes and self.entries.items.len > 1) {
            var victim = &self.entries.items[self.head];
            self.bytes -= victim.bytes.len;
            self.dropped_stamp = @max(self.dropped_stamp, victim.stamp);
            victim.deinit(self.gpa);
            _ = self.entries.orderedRemove(self.head);
            if (self.head >= self.entries.items.len) self.head = 0;
        }
    }

    fn oldest_in_ring(self: *const Feed) u64 {
        if (self.entries.items.len == 0) return self.next_seq;
        return self.entries.items[self.head].seq;
    }

    /// Which namespaces a stream watches. Both null means the whole deployment,
    /// which is what `client.watch()` opens.
    pub const Scope = struct {
        db: ?[]const u8 = null,
        coll: ?[]const u8 = null,

        fn covers(self: Scope, db: []const u8, coll: []const u8) bool {
            if (self.db) |d| {
                if (!std.mem.eql(u8, d, db)) return false;
            }
            if (self.coll) |c| {
                if (!std.mem.eql(u8, c, coll)) return false;
            }
            return true;
        }
    };

    pub const ReadError = error{
        /// The resume point is older than anything the ring still holds, or it
        /// names a generation this process never issued.
        HistoryLost,
        OutOfMemory,
    };

    pub const Batch = struct {
        /// Serialized event documents, owned by the caller's arena.
        docs: []const []const u8,
        /// The reader's new position, reported as `postBatchResumeToken`. It
        /// advances past events the scope filtered out. That is why it is
        /// reported separately from the last event's `_id`: a filtered stream
        /// that resumed from its last delivered event would replay everything
        /// it had skipped.
        next: u64,
        /// Whether the batch contains an `invalidate`, the only event that
        /// closes a change-stream cursor.
        invalidated: bool,
    };

    /// Everything after `from`, within `scope`, up to `limit` events.
    pub fn read(
        self: *Feed,
        io: std.Io,
        arena: std.mem.Allocator,
        from: u64,
        scope: Scope,
        limit: usize,
    ) ReadError!Batch {
        self.mutex.lock(io) catch return error.HistoryLost;
        defer self.mutex.unlock(io);
        return self.read_locked(arena, from, scope, limit);
    }

    fn read_locked(
        self: *Feed,
        arena: std.mem.Allocator,
        from: u64,
        scope: Scope,
        limit: usize,
    ) ReadError!Batch {
        if (self.cluster_tag != null) return self.read_clustered(arena, from, scope, limit);
        // `from + 1 < oldest_seq`, not `from < oldest_seq`: a reader positioned
        // at the oldest event's predecessor has lost nothing.
        if (from + 1 < self.oldest_seq and self.entries.items.len > 0) return error.HistoryLost;
        var docs: std.ArrayListUnmanaged([]const u8) = .empty;
        var next = if (from + 1 > self.next_seq) self.next_seq else from;
        var invalidated = false;
        var i: usize = 0;
        while (i < self.entries.items.len) : (i += 1) {
            const e = &self.entries.items[(self.head + i) % self.entries.items.len];
            if (e.seq <= from) continue;
            // The position advances over a filtered-out event too.
            next = e.seq;
            if (!scope.covers(e.db, e.coll)) continue;
            try docs.append(arena, try arena.dupe(u8, e.bytes));
            if (e.invalidate) invalidated = true;
            if (docs.items.len >= limit) break;
        }
        return .{ .docs = docs.items, .next = next, .invalidated = invalidated };
    }

    /// The member's half of `read_locked`: positions are stamps, and the walk
    /// stops at the first entry the set has not committed (events are in
    /// stamp order, so nothing after it is visible either).
    fn read_clustered(
        self: *Feed,
        arena: std.mem.Allocator,
        from: u64,
        scope: Scope,
        limit: usize,
    ) ReadError!Batch {
        if (from < self.dropped_stamp) return error.HistoryLost;
        const visible = self.visible_index.load(.acquire);
        var docs: std.ArrayListUnmanaged([]const u8) = .empty;
        var next = from;
        var invalidated = false;
        var i: usize = 0;
        while (i < self.entries.items.len) : (i += 1) {
            const e = &self.entries.items[(self.head + i) % self.entries.items.len];
            if (e.stamp <= from) continue;
            if (e.stamp >> ordinal_bits > visible) break;
            next = e.stamp;
            if (!scope.covers(e.db, e.coll)) continue;
            try docs.append(arena, try arena.dupe(u8, e.bytes));
            if (e.invalidate) invalidated = true;
            if (docs.items.len >= limit) break;
        }
        return .{ .docs = docs.items, .next = next, .invalidated = invalidated };
    }

    /// The position a stream opened now starts from. Everything already in the
    /// ring is in the past.
    pub fn head_seq(self: *Feed, io: std.Io) u64 {
        self.mutex.lock(io) catch return 0;
        defer self.mutex.unlock(io);
        if (self.cluster_tag != null) {
            return stamp_of(self.visible_index.load(.acquire), ordinal_max);
        }
        return self.next_seq - 1;
    }

    pub const ordinal_bits = 20;
    const ordinal_max: u64 = (1 << ordinal_bits) - 1;

    pub fn stamp_of(index: u64, ordinal: u64) u64 {
        return (index << ordinal_bits) | @min(ordinal, ordinal_max);
    }

    /// Make this a replica set member's feed (see `cluster_tag`).
    pub fn set_clustered(self: *Feed, tag: u32) void {
        self.cluster_tag = tag;
    }

    /// Number the next event after `seq`. An Engine opened from its log has
    /// already counted that many writes into `last_write_seq`, and later
    /// snapshots and versions are compared against the numbers this feed hands
    /// out. Restarting them at 1 would put new writes below old snapshots.
    pub fn continue_after(self: *Feed, io: std.Io, seq: u64) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (seq >= self.next_seq) self.next_seq = seq + 1;
    }

    /// The journal entry the events published next belong to.
    pub fn set_stamp(self: *Feed, io: std.Io, index: u64) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.stamp_index = index;
        self.stamp_ordinal = 0;
    }

    pub fn set_visible(self: *Feed, index: u64) void {
        self.visible_index.store(index, .release);
    }

    /// Park until an event newer than `from` arrives or the budget runs out.
    ///
    /// Polls instead of waiting on a condition. `std.Io.Condition` in Zig 0.16
    /// has `wait` and `waitUncancelable` but no timed form, and a change
    /// stream's `getMore` must return even if nothing is written. A plain
    /// `wait` on a quiet server would park the client's fiber until the next
    /// write. So this sleeps in slices and re-checks: one wakeup per slice on an
    /// idle stream, and the wait is bounded.
    ///
    /// It holds no lock while sleeping; the feed's mutex is taken and released
    /// around each check. A reader parked while holding the catalog lock would
    /// stop every writer, the deadlock the M4 lock work prevents.
    pub fn wait(self: *Feed, io: std.Io, from: u64, timeout_ns: u64) void {
        const slice_ns: u64 = 10 * std.time.ns_per_ms;
        var waited: u64 = 0;
        while (waited < timeout_ns) : (waited += slice_ns) {
            if (self.has_after(io, from)) return;
            std.Io.sleep(io, .fromNanoseconds(@intCast(slice_ns)), .awake) catch return;
        }
    }

    fn has_after(self: *Feed, io: std.Io, from: u64) bool {
        self.mutex.lock(io) catch return true;
        defer self.mutex.unlock(io);
        if (self.cluster_tag != null) {
            const visible = self.visible_index.load(.acquire);
            var i: usize = 0;
            while (i < self.entries.items.len) : (i += 1) {
                const e = &self.entries.items[(self.head + i) % self.entries.items.len];
                if (e.stamp > from and e.stamp >> ordinal_bits <= visible) return true;
            }
            return false;
        }
        return self.next_seq > from + 1;
    }

    // -- the resume token ---------------------------------------------------
    //
    // mongod's `_data` is a hex-encoded KeyString with a timestamp, a UUID, the
    // operation type and the document key. This token does not reproduce it. A
    // client treats the token as opaque: it hands it back and compares two for
    // equality. The token must be orderable and recognisable as this server's.

    const token_tag: u8 = 0xC5;
    /// A replica set member's token: the cluster's tag and a stamp, valid on
    /// every member of that set.
    const cluster_token_tag: u8 = 0xC6;

    /// `<tag><generation><seq>` in hex: 26 characters, uppercase like mongod's,
    /// so a token is easy to recognise in a log.
    pub fn token(self: *const Feed, arena: std.mem.Allocator, seq: u64) ![]u8 {
        var raw: [13]u8 = undefined;
        raw[0] = if (self.cluster_tag != null) cluster_token_tag else token_tag;
        std.mem.writeInt(u32, raw[1..5], self.cluster_tag orelse self.generation, .big);
        std.mem.writeInt(u64, raw[5..13], seq, .big);
        const out = try arena.alloc(u8, raw.len * 2);
        _ = std.fmt.bufPrint(out, "{X:0>26}", .{std.mem.readInt(u104, &raw, .big)}) catch {
            // The width is fixed and the buffer is exact; a failure here is a
            // programming error.
            unreachable;
        };
        return out;
    }

    /// The seq a `resumeAfter`/`startAfter` token names, or null if this feed
    /// did not issue it (another server, or before a restart). Both cases
    /// answer HistoryLost instead of silently restarting from now.
    pub fn parse_token(self: *const Feed, data: []const u8) ?u64 {
        if (data.len != 26) return null;
        var raw: [13]u8 = undefined;
        var i: usize = 0;
        while (i < raw.len) : (i += 1) {
            raw[i] = std.fmt.parseInt(u8, data[i * 2 .. i * 2 + 2], 16) catch return null;
        }
        if (raw[0] != (if (self.cluster_tag != null) cluster_token_tag else token_tag)) return null;
        if (std.mem.readInt(u32, raw[1..5], .big) != (self.cluster_tag orelse self.generation)) return null;
        return std.mem.readInt(u64, raw[5..13], .big);
    }

    // -- building an event --------------------------------------------------

    /// Builds the event in mongod's field order: `_id`, `operationType`,
    /// `clusterTime`, `wallTime`, the payload, then `ns` and `documentKey`.
    fn build(self: *Feed, seq: u64, change: Change) !std.ArrayListUnmanaged(u8) {
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        const a = arena.allocator();

        var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
        const tok = try self.token(a, seq);
        const id_pairs = try a.alloc(bson.Pair, 1);
        id_pairs[0] = .{ .key = "_data", .value = .{ .string = tok } };
        try pairs.append(a, .{ .key = "_id", .value = .{ .doc = id_pairs } });
        try pairs.append(a, .{ .key = "operationType", .value = .{ .string = change.verb.name() } });
        try pairs.append(a, .{ .key = "clusterTime", .value = .{ .timestamp = change.cluster_time } });
        try pairs.append(a, .{ .key = "wallTime", .value = .{ .datetime = change.wall_ms } });

        if (change.full_document.len > 0) {
            // Written as the stored bytes: parsing the document only to write
            // it back out took a fifth of a bulk insert's engine time. The
            // length prefix bounds it, because a stored record may have a
            // trailer after the document.
            if (change.full_document.len < 5) return error.InvalidBson;
            const len = std.mem.readInt(u32, change.full_document[0..4], .little);
            if (len < 5 or len > change.full_document.len) return error.InvalidBson;
            try pairs.append(a, .{
                .key = "fullDocument",
                .value = .{ .opaque_val = .{ .kind = 0x03, .data = change.full_document[0..len] } },
            });
        }
        if (change.update_description.len > 0) {
            try pairs.append(a, .{
                .key = "updateDescription",
                .value = .{ .doc = (try bson.Document.parse(a, change.update_description)).pairs },
            });
        }
        // `invalidate` carries no `ns`; `drop` carries `ns` and no
        // `documentKey`. Measured against mongod.
        if (change.verb != .invalidate) {
            const ns = try a.alloc(bson.Pair, if (change.coll.len > 0) 2 else 1);
            ns[0] = .{ .key = "db", .value = .{ .string = change.db } };
            if (change.coll.len > 0) ns[1] = .{ .key = "coll", .value = .{ .string = change.coll } };
            try pairs.append(a, .{ .key = "ns", .value = .{ .doc = ns } });
        }
        // `to` names where the documents went. Only a rename has it.
        if (change.to_coll.len > 0) {
            const to = try a.alloc(bson.Pair, 2);
            to[0] = .{ .key = "db", .value = .{ .string = change.to_db } };
            to[1] = .{ .key = "coll", .value = .{ .string = change.to_coll } };
            try pairs.append(a, .{ .key = "to", .value = .{ .doc = to } });
        }
        if (change.document_key.len > 0) {
            try pairs.append(a, .{
                .key = "documentKey",
                .value = .{ .doc = (try bson.Document.parse(a, change.document_key)).pairs },
            });
        }

        var out: std.ArrayListUnmanaged(u8) = .empty;
        errdefer out.deinit(self.gpa);
        // Reserve the documents plus a few hundred bytes of envelope once.
        // Grown by doubling, a 16 KiB event was copied at every step.
        try out.ensureTotalCapacityPrecise(self.gpa, change.full_document.len +
            change.update_description.len + change.document_key.len + 512);
        try bson.write_doc(pairs.items, self.gpa, &out);
        return out;
    }
};

test "the ring keeps a window and refuses what has fallen out of it" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var feed = Feed.init(std.testing.allocator, 7);
    defer feed.deinit();

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    // An empty feed reads nothing and loses nothing.
    const empty = try feed.read(io, arena.allocator(), 0, .{}, 100);
    try std.testing.expectEqual(@as(usize, 0), empty.docs.len);

    var i: usize = 0;
    while (i < default_capacity + 10) : (i += 1) {
        _ = feed.publish(io, .{
            .verb = .insert,
            .db = "d",
            .coll = "c",
            .cluster_time = 1,
            .wall_ms = 0,
        });
    }
    // The oldest events are gone. Asking for them is an error, not a silent
    // restart from the middle.
    try std.testing.expectError(error.HistoryLost, feed.read(io, arena.allocator(), 1, .{}, 10));
    const recent = try feed.read(io, arena.allocator(), feed.next_seq - 3, .{}, 10);
    try std.testing.expectEqual(@as(usize, 2), recent.docs.len);

    // A token round-trips, and one from another generation does not.
    const tok = try feed.token(arena.allocator(), 42);
    try std.testing.expectEqual(@as(?u64, 42), feed.parse_token(tok));
    var other = Feed.init(std.testing.allocator, 8);
    defer other.deinit();
    try std.testing.expectEqual(@as(?u64, null), other.parse_token(tok));
}

test "the window is a flag, and a smaller one loses history sooner" {
    // The two bounds are `--change-stream-events` and `--change-stream-bytes`.
    // A four-event window must lose history after four events, where the
    // default window does not.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    var small = Feed.init_with_window(std.testing.allocator, 1, 4, default_max_bytes);
    defer small.deinit();
    var i: usize = 0;
    while (i < 9) : (i += 1) {
        _ = small.publish(io, .{ .verb = .insert, .db = "d", .coll = "c", .cluster_time = 1, .wall_ms = 0 });
    }
    // Nine events into a window of four: the first five are gone, and asking
    // for one is ChangeStreamHistoryLost, not a silent restart.
    try std.testing.expectError(error.HistoryLost, small.read(io, arena.allocator(), 1, .{}, 20));
    const tail = try small.read(io, arena.allocator(), small.next_seq - 5, .{}, 20);
    try std.testing.expectEqual(@as(usize, 4), tail.docs.len);

    // The same nine events in the default window are all kept, so the check
    // above tests the flag and not the ring.
    var big = Feed.init(std.testing.allocator, 1);
    defer big.deinit();
    i = 0;
    while (i < 9) : (i += 1) {
        _ = big.publish(io, .{ .verb = .insert, .db = "d", .coll = "c", .cluster_time = 1, .wall_ms = 0 });
    }
    const all = try big.read(io, arena.allocator(), 0, .{}, 20);
    try std.testing.expectEqual(@as(usize, 9), all.docs.len);

    // The byte budget is checked separately. One event is always kept, because
    // a feed that can hold nothing is broken.
    var tiny = Feed.init_with_window(std.testing.allocator, 1, default_capacity, 1);
    defer tiny.deinit();
    _ = tiny.publish(io, .{ .verb = .insert, .db = "d", .coll = "c", .cluster_time = 1, .wall_ms = 0 });
    _ = tiny.publish(io, .{ .verb = .insert, .db = "d", .coll = "c", .cluster_time = 1, .wall_ms = 0 });
    // Inspect the ring directly: `read` returns events after a seq, so how much
    // history survived is checked on the entries.
    try std.testing.expectEqual(@as(usize, 1), tiny.entries.items.len);
    try std.testing.expectEqual(@as(u64, 2), tiny.oldest_seq);

    // Zero means the default, not "no history", so the flag cannot switch
    // change streams off by accident.
    var zeroed = Feed.init_with_window(std.testing.allocator, 1, 0, 0);
    defer zeroed.deinit();
    try std.testing.expectEqual(default_capacity, zeroed.capacity);
    try std.testing.expectEqual(default_max_bytes, zeroed.max_bytes);
}

test "a scope filters events but the position advances past them" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var feed = Feed.init(std.testing.allocator, 1);
    defer feed.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    _ = feed.publish(io, .{ .verb = .insert, .db = "a", .coll = "x", .cluster_time = 1, .wall_ms = 0 });
    _ = feed.publish(io, .{ .verb = .insert, .db = "b", .coll = "y", .cluster_time = 1, .wall_ms = 0 });
    _ = feed.publish(io, .{ .verb = .insert, .db = "a", .coll = "x", .cluster_time = 1, .wall_ms = 0 });

    const scoped = try feed.read(io, arena.allocator(), 0, .{ .db = "a", .coll = "x" }, 10);
    try std.testing.expectEqual(@as(usize, 2), scoped.docs.len);
    // Three events happened, and the reader is past all three, not only the two
    // it received. A stream that resumed from its last delivered event would
    // replay the one it filtered out.
    try std.testing.expectEqual(@as(u64, 3), scoped.next);
}

test "a document containing the word invalidate does not close the stream" {
    // Mutation check: search `e.bytes` for "invalidate" again and this fails.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var feed = Feed.init(std.testing.allocator, 1);
    defer feed.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    var doc: std.ArrayListUnmanaged(u8) = .empty;
    try bson.write_doc(&.{.{ .key = "value", .value = .{ .string = "invalidate" } }}, arena.allocator(), &doc);
    _ = feed.publish(io, .{
        .verb = .insert,
        .db = "d",
        .coll = "c",
        .full_document = doc.items,
        .cluster_time = 1,
        .wall_ms = 0,
    });
    const plain = try feed.read(io, arena.allocator(), 0, .{}, 10);
    try std.testing.expectEqual(@as(usize, 1), plain.docs.len);
    try std.testing.expect(!plain.invalidated);

    _ = feed.publish(io, .{ .verb = .invalidate, .db = "d", .coll = "c", .cluster_time = 1, .wall_ms = 0 });
    const closed = try feed.read(io, arena.allocator(), plain.next, .{}, 10);
    try std.testing.expect(closed.invalidated);
}

test "a byte trim of a wrapped ring keeps events in order" {
    // A full ring rotates `head`. A byte trim then shrank it below capacity, and
    // the next event was appended at the physical end, the middle of the
    // logical order, so a reader taking one event at a time skipped one.
    //
    // Mutation check: drop the rotate at the top of `trim` and the walk below
    // sees a position jump.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var feed = Feed.init_with_window(std.testing.allocator, 7, 4, default_max_bytes);
    defer feed.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const change: Change = .{
        .verb = .insert,
        .db = "d",
        .coll = "c",
        .cluster_time = 1,
        .wall_ms = 0,
    };
    // Five into four slots leaves `head` mid-ring, where the trim keeps it.
    for (0..5) |_| _ = feed.publish(io, change);
    try std.testing.expect(feed.head != 0);
    feed.max_bytes = feed.bytes - 1;
    _ = feed.publish(io, change);
    feed.max_bytes = default_max_bytes;
    for (0..2) |_| _ = feed.publish(io, change);

    var from = feed.oldest_seq - 1;
    var visited: usize = 0;
    while (from + 1 < feed.next_seq) : (visited += 1) {
        const batch = try feed.read(io, arena.allocator(), from, .{}, 1);
        try std.testing.expectEqual(@as(usize, 1), batch.docs.len);
        try std.testing.expectEqual(from + 1, batch.next);
        from = batch.next;
    }
    // Every event still held is reachable. With the ring out of order,
    // `oldest_seq` was read from the wrong slot and hid the older events.
    try std.testing.expectEqual(feed.entries.items.len, visited);
}
