//! The change feed: what `$changeStream` reads.
//!
//! **It is not the log, and that is the milestone's central finding**
//! (`docs/M5_CHANGE_STREAMS_DESIGN_REVIEW.md` §2). A log record says a document
//! now has these bytes; it does not say whether that was an insert, an update
//! or a replace, and it cannot say what an update *changed*. Rebuilding a feed
//! from it would emit every update as a replace with no `updateDescription` --
//! plausible, wrong, and undetectable by a client. So events are published by
//! the write path, which holds the verb and both documents, at the moment the
//! write becomes visible.
//!
//! What that costs is stated rather than hidden: this feed lives in memory, so
//! it does not survive a restart. mongod's window is its oplog's and answers
//! `ChangeStreamHistoryLost` when a resume token falls outside it; this answers
//! the same code for the same reason, with a window that is smaller and
//! emptied by a restart.
const std = @import("std");
const atomic = @import("atomic.zig");
const bson = @import("bson.zig");
const assert_mod = @import("assert.zig");
const assert_msg = assert_mod.assert_msg;

/// What happened. `invalidate` is not a write -- it is the event that tells
/// every stream on a namespace that its namespace is gone, and it is an entry
/// in the ring rather than a flag on a cursor so that a reader parked in
/// `getMore` is woken by the same mechanism that wakes it for a document.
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

/// How many events the ring holds, and how many bytes they may occupy between
/// them. Both bounds matter and they bound different mistakes: a burst of tiny
/// deletes exhausts the count, and one 16 MB document exhausts the bytes. A
/// reader too slow for either gets `ChangeStreamHistoryLost`, which is a
/// refusal rather than an unbounded allocation -- PLAN D5.
///
/// The numbers are a policy nobody has data for, which is the argument for
/// making them a *flag* rather than picking better constants: the right window
/// is a property of the deployment -- how fast its writers are and how far
/// behind its watchers may fall -- and nothing in this repository can measure
/// that for someone else. These are the defaults, and `--change-stream-events`
/// and `--change-stream-bytes` are how a deployment disagrees.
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
    /// Owned. The namespace is kept beside the event rather than parsed back
    /// out of it, because every reader filters on it and none of them should
    /// have to walk a document to do so.
    db: []u8,
    coll: []u8,
    /// The serialized event document, built once at publication. A `getMore`
    /// is then a copy rather than a rebuild, which keeps the cost of a change
    /// stream on the *writer* -- where it is bounded and visible -- rather than
    /// on every reader of it.
    bytes: []u8,
    /// The allocation `bytes` sits at the front of. The event is written into
    /// a buffer sized up front and kept at that size, because shrinking it to
    /// fit was one more copy of the document per write.
    allocation: []u8,

    fn deinit(self: *Entry, gpa: std.mem.Allocator) void {
        gpa.free(self.db);
        gpa.free(self.coll);
        gpa.free(self.allocation);
    }
};

/// What a publisher hands over. The caller has all of it in hand at the write;
/// nothing here can be recovered afterwards, which is why publication is not
/// deferrable.
pub const Change = struct {
    verb: Verb,
    db: []const u8,
    coll: []const u8,
    /// `{_id: <value>}` as serialized BSON, or empty for a namespace event.
    document_key: []const u8 = &.{},
    /// The document after the write, for `insert` and `replace`. Empty
    /// otherwise -- an `update` carries a description instead, and a `delete`
    /// carries nothing at all.
    full_document: []const u8 = &.{},
    /// `{updatedFields: {...}, removedFields: [...], truncatedArrays: []}` as
    /// serialized BSON, for `update` only.
    update_description: []const u8 = &.{},
    /// Where a renamed collection went. Only a `rename` carries them, and the
    /// event is the only place a watcher of the old namespace learns it.
    to_db: []const u8 = &.{},
    to_coll: []const u8 = &.{},
    /// The cluster time the write took, so an event and the `operationTime` the
    /// same write reported are the same number rather than two readings.
    cluster_time: u64,
    wall_ms: i64,
};

pub const Feed = struct {
    gpa: std.mem.Allocator,
    /// A **leaf** mutex like the clock's: nothing else is taken while it is
    /// held. It is taken *inside* the collection lock a write already holds, so
    /// the order is catalog -> collection -> feed and an event can never be
    /// published before the write it describes is visible.
    mutex: std.Io.Mutex = .init,
    /// Signalled by every publication. A `getMore` waits here holding no lock
    /// at all -- a reader parked while holding the catalog lock stops every
    /// writer, which is the deadlock the M4 lock work exists to prevent.
    ready: std.Io.Condition = .init,
    entries: std.ArrayListUnmanaged(Entry) = .empty,
    /// Index of the oldest entry in `entries`, which is used as a ring.
    head: usize = 0,
    bytes: usize = 0,
    /// The seq the next event will get. Starts at 1: 0 is "before anything",
    /// which is what a stream opened on an empty server resumes from.
    next_seq: u64 = 1,
    /// The oldest seq still in the ring. A resume point below this has fallen
    /// out of the window, and that is the one case that owes
    /// ChangeStreamHistoryLost rather than a silent restart from now.
    oldest_seq: u64 = 1,
    /// Drawn once per process. It is what makes a token from a previous run
    /// recognisably not resumable rather than accidentally valid -- the seq
    /// space restarts at 1 on every open, so without a generation a stale token
    /// would name a real position in a feed that never held its event.
    generation: u32,
    /// How many events the ring holds and how many bytes they may occupy.
    /// Per feed rather than global: the C API and the browser front-end each
    /// open their own engine, and a process holding two should not have to
    /// agree with itself about a window.
    capacity: usize = default_capacity,
    max_bytes: usize = default_max_bytes,
    /// **A replica set member's feed positions by the journal, not by `seq`**
    /// (docs/P4_CLUSTER_DESIGN_REVIEW.md §5). Every member publishes the events
    /// of an entry as it applies it, in journal order, so `(index, ordinal)`
    /// names the same event on every member and across a failover; a token
    /// carries it and the cluster's tag instead of a process generation. Only
    /// entries the set has committed are visible: a stream never shows a write
    /// a rollback could take back. Null on a standalone feed.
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

    /// The same, with the window a deployment asked for. Zero means "the
    /// default", not "no history": a feed with no room drops every event and
    /// answers `ChangeStreamHistoryLost` to everything, which is a way to break
    /// change streams rather than a way to configure them.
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
    /// describes: a feed that cannot allocate drops the *oldest* history, which
    /// costs a slow reader its resume point and costs the writer nothing.
    ///
    /// Returns the sequence the event was given, or 0 if it was dropped. **The
    /// caller keeps it**, because that number is the write's identity for more
    /// than the feed: the MVCC review's version index is keyed by it, and
    /// `fullDocument: "updateLookup"` is "the document as of *this* seq". One
    /// counter for both is not tidiness -- two would have to be proved equal at
    /// every write, and this way there is nothing to prove.
    pub fn publish(self: *Feed, io: std.Io, change: Change) u64 {
        self.mutex.lock(io) catch {
            // Cancellation on the write path. The write has happened; refusing
            // to publish would make it invisible to every watcher forever,
            // which is the one failure this module exists to prevent -- so the
            // event is dropped only here, where it is recoverable by the
            // reader's resume token falling out of the window.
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
            // The ring is full: the oldest goes, and `oldest_seq` moves with
            // it. That subtraction is the whole of the history window.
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

    /// Drop from the oldest end until the byte bound holds. Count and bytes are
    /// two bounds because they bound different mistakes.
    fn trim(self: *Feed) void {
        if (self.bytes <= self.max_bytes) return;
        // Oldest first in memory before anything is removed. A wrapped ring
        // (`head != 0`) that shrinks below capacity is appended to at its
        // physical end, which is the middle of its logical order: readers then
        // skipped or repeated events. Unwrapped, the end is the newest slot.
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

    /// Which namespaces a stream watches. Both null is the whole deployment,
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
        /// Where the reader now is: the seq *after* the last event returned,
        /// which is what `postBatchResumeToken` reports. It advances past
        /// events the scope filtered out, which is the whole reason the token
        /// is reported separately from the last event's `_id` -- a filtered
        /// stream that resumed from its last *delivered* event would replay
        /// everything it had already skipped.
        next: u64,
        /// Whether an `invalidate` is among them, which is the one thing that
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
        // `from + 1 < oldest_seq` rather than `<`: a reader positioned exactly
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

    /// The position a stream opened *now* starts from: everything already in
    /// the ring is in the past.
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

    /// Number the next event after `seq`. An Engine that opened from its log
    /// has already counted that many writes into `last_write_seq`, and every
    /// snapshot and version from then on is compared against the numbers this
    /// feed hands out; restarting them at 1 would put new writes below old
    /// snapshots.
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
    /// **Polled rather than waited on a condition**, and the reason is the
    /// standard library rather than taste: `std.Io.Condition` in Zig 0.16 has
    /// `wait` and `waitUncancelable` and no timed form, and a change stream's
    /// `getMore` must come back whether or not anything is ever written -- a
    /// plain `wait` on a quiet server parks the client's fiber until the next
    /// write, which may be never. So this sleeps in slices and re-checks, which
    /// costs one wakeup per slice on an idle stream and bounds the wait exactly.
    ///
    /// It holds **no lock at all** while sleeping: the feed's own mutex is
    /// taken and dropped around each check. A reader parked while holding the
    /// catalog lock stops every writer, which is the deadlock the M4 lock work
    /// exists to prevent.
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
    // mongod's `_data` is a hex-encoded KeyString carrying a timestamp, a UUID,
    // the operation type and the document key. This does not reproduce that and
    // should not pretend to: a client treats the token as opaque and does
    // exactly two things with one -- hands it back, and compares two for
    // equality. What it must be is orderable, and recognisable as *ours*.

    const token_tag: u8 = 0xC5;
    /// A replica set member's token: the cluster's tag and a stamp, valid on
    /// every member of that set.
    const cluster_token_tag: u8 = 0xC6;

    /// `<tag><generation><seq>` in hex. 26 characters, uppercase like mongod's,
    /// so a token is visibly a token in a log.
    pub fn token(self: *const Feed, arena: std.mem.Allocator, seq: u64) ![]u8 {
        var raw: [13]u8 = undefined;
        raw[0] = if (self.cluster_tag != null) cluster_token_tag else token_tag;
        std.mem.writeInt(u32, raw[1..5], self.cluster_tag orelse self.generation, .big);
        std.mem.writeInt(u64, raw[5..13], seq, .big);
        const out = try arena.alloc(u8, raw.len * 2);
        _ = std.fmt.bufPrint(out, "{X:0>26}", .{std.mem.readInt(u104, &raw, .big)}) catch {
            // Width is fixed and the buffer is exact; a failure here would be a
            // programming error rather than a runtime one.
            unreachable;
        };
        return out;
    }

    /// The seq a `resumeAfter`/`startAfter` token names, or null if it is not
    /// one of ours -- a token from another server, or from before a restart.
    /// Both cases owe HistoryLost rather than a silent restart from now.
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

    /// mongod's field order, which costs nothing to match: `_id`,
    /// `operationType`, `clusterTime`, `wallTime`, then the payload, then `ns`
    /// and `documentKey`.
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
            // Embedded as the stored bytes: parsing a whole document only to
            // write it back out was a fifth of a bulk insert's engine time. The
            // length prefix bounds it, because a stored record may carry a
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
        // **`invalidate` carries no `ns` at all**, where `drop` carries one and
        // no `documentKey`. Measured; nothing about the events suggests it.
        if (change.verb != .invalidate) {
            const ns = try a.alloc(bson.Pair, if (change.coll.len > 0) 2 else 1);
            ns[0] = .{ .key = "db", .value = .{ .string = change.db } };
            if (change.coll.len > 0) ns[1] = .{ .key = "coll", .value = .{ .string = change.coll } };
            try pairs.append(a, .{ .key = "ns", .value = .{ .doc = ns } });
        }
        // `to` names where the documents went, and only a rename has one.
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
        // The documents plus an envelope of a few hundred bytes, reserved once:
        // grown by doubling, a 16 KiB event was copied on every step.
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
    // The oldest events are gone, and asking for them is an error rather than a
    // quiet restart from the middle.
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
    // What a flag has to be worth is *observable behaviour*: a four-event window
    // must lose history after four events, where the default would not have.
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
    // for one is ChangeStreamHistoryLost rather than a quiet restart.
    try std.testing.expectError(error.HistoryLost, small.read(io, arena.allocator(), 1, .{}, 20));
    const tail = try small.read(io, arena.allocator(), small.next_seq - 5, .{}, 20);
    try std.testing.expectEqual(@as(usize, 4), tail.docs.len);

    // The same nine events in the default window are all still there, which is
    // what makes the assertion above about the flag and not about the ring.
    var big = Feed.init(std.testing.allocator, 1);
    defer big.deinit();
    i = 0;
    while (i < 9) : (i += 1) {
        _ = big.publish(io, .{ .verb = .insert, .db = "d", .coll = "c", .cluster_time = 1, .wall_ms = 0 });
    }
    const all = try big.read(io, arena.allocator(), 0, .{}, 20);
    try std.testing.expectEqual(@as(usize, 9), all.docs.len);

    // The byte budget bounds a different mistake, so it is checked separately:
    // one event is always kept, because a feed that can hold nothing is a
    // broken feed rather than a configured one.
    var tiny = Feed.init_with_window(std.testing.allocator, 1, default_capacity, 1);
    defer tiny.deinit();
    _ = tiny.publish(io, .{ .verb = .insert, .db = "d", .coll = "c", .cluster_time = 1, .wall_ms = 0 });
    _ = tiny.publish(io, .{ .verb = .insert, .db = "d", .coll = "c", .cluster_time = 1, .wall_ms = 0 });
    // The ring itself, not a read: `read` is "events after this seq", so the
    // question "how much history survived" is asked of the entries.
    try std.testing.expectEqual(@as(usize, 1), tiny.entries.items.len);
    try std.testing.expectEqual(@as(u64, 2), tiny.oldest_seq);

    // Zero means the default and not "no history": a flag that could switch
    // change streams off by looking like a small number is a footgun.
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
    // Three events happened; the reader is past all three, not past the two it
    // was given. A stream that resumed from its last *delivered* event would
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
    // A full ring rotates `head`; a byte trim then shrank it below capacity and
    // the next event was appended at the physical end -- the middle of the
    // logical order -- so a reader one event at a time skipped one.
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
    // Every event still held is reachable: out of order, `oldest_seq` was read
    // off the wrong slot and hid the older ones.
    try std.testing.expectEqual(feed.entries.items.len, visited);
}
