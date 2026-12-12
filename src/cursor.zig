//! Server-side cursor state: what a `find`/`aggregate` leaves behind so a later
//! `getMore` can carry on, and the fixed-capacity registry that holds it.
//!
//! This module holds state and policy only, no execution. It does not import
//! `db.zig` or `commands.zig`, so `db.Engine` can own a `Store` without an
//! import cycle, and the batch policy can be tested without an engine, a socket
//! or an allocator. Filling a batch is done in `commands.zig`, which owns
//! orchestration the way `index.zig` owns planning.
//!
//! **Batching rule: never look ahead.** A batch ends for one of two reasons. It
//! reached its target: the cursor stays open. Or the source reported EOF: the
//! cursor closes with `id: 0` in the same reply. A batch that reached its target
//! leaves the cursor open even when the source is exhausted. So four documents
//! at `batchSize: 2` take a third command that answers `nextBatch: []` with
//! `id: 0`. That empty last batch is correct, and the pinned spec suites assert
//! that command count.
//!
//! ## What a cursor may remember
//!
//! A cursor holds no lock between requests, so everything it saves must survive
//! concurrent mutation. Nothing here is a pointer. Two values look like stable
//! addresses but are not:
//!
//!   - A tree position `(leaf, slot)` is invalidated by `Index.reset_tree`,
//!     which clears the node table, so ids 0 and 1 become a live but unrelated
//!     root and leaf. Guarded by `Stream.index_epoch`.
//!   - A slab offset is invalidated by `rebuild_collection`, which moves every
//!     document. Guarded by `layout_epoch`.
//!
//! Both are checked as error returns, not assertions, because a client can hit
//! either one by keeping a cursor open across maintenance.

const std = @import("std");
const authz_command = @import("authz_command.zig");
const bson = @import("bson.zig");
const index = @import("index.zig");
// Always active, including in the default ReleaseFast build. See assert.zig.
const assert = @import("assert.zig").assert;
const assert_msg = @import("assert.zig").assert_msg;

// ---------------------------------------------------------------------------
// Bounds
// ---------------------------------------------------------------------------

/// Longest index key kept inline in a `.stream` cursor's anchor. Equal to the
/// B+tree's inline limit: a longer key has already spilled to the overflow
/// slab. The bound lets the anchor be a fixed inline array instead of an
/// allocation.
///
/// Without a bound this is a memory denial of service: `bson.encode_key`
/// escapes NULs, so a 16 MB string doubles, and a compound index may carry 32
/// of them.
pub const anchor_key_max: usize = 1024;

comptime {
    // The bound must equal the tree's spill threshold. If the page size or the
    // spill fraction changes, this fails to compile.
    std.debug.assert(anchor_key_max == index.inline_limit);
}

pub const ns_db_max: usize = 64;
pub const ns_coll_max: usize = 192;
pub const index_name_max: usize = 128;

/// Documents in a first batch when the client names no `batchSize`. MongoDB's
/// default (`internalQueryFindCommandBatchSize`).
pub const default_first_batch: u32 = 101;

/// Cap on a batch's document payload: `maxBsonObjectSize`. It leaves room for
/// the reply envelope inside the 48 MiB message limit.
pub const batch_bytes_max: u64 = 16 * 1024 * 1024;

/// Idle milliseconds before the sweep reaps a cursor. MongoDB's
/// `cursorTimeoutMillis`.
pub const default_idle_timeout_ms: i64 = 10 * 60 * 1000;

/// Slots in the registry unless configured otherwise.
pub const default_capacity: u32 = 4096;

/// Low bits of a cursor id that address its slot; the rest is the nonce.
const slot_bits: u6 = 20;
const slot_mask: u64 = (@as(u64, 1) << slot_bits) - 1;
/// Nonce width, leaving the sign bit clear so every id is a positive i64.
const nonce_mask: u64 = (@as(u64, 1) << (63 - slot_bits)) - 1;

pub const max_capacity: u32 = @intCast(slot_mask);

// ---------------------------------------------------------------------------
// Cursor state
// ---------------------------------------------------------------------------

/// A namespace, by value. A cursor cannot hold a `*Collection`: `drop` frees
/// it and the pointer would dangle, as the M0 notes on heap-allocating
/// collections describe.
pub const Ns = struct {
    db: []const u8,
    coll: []const u8,
};

/// Where the remaining documents come from.
pub const Source = union(enum) {
    /// An index-ordered scan, resumed from a value-typed anchor. Uses O(key)
    /// memory, so a cursor can walk a collection much larger than memory. This
    /// is why M0 made whole-index scans stream.
    stream: Stream,
    /// Matched slab offsets, 8 bytes each, that `scan_sorted` has already
    /// materialized for a narrowed plan.
    ///
    /// Safe against an offset recycled by the planned document free list,
    /// because every batch re-applies the full filter (the index invariant).
    /// A recycled offset is either rejected or resolves to a document that
    /// matches. This needs one guarantee from the free list, recorded in PLAN:
    /// an offset that was ever a record start must stay a record start, since
    /// `doc_bytes` reads a length prefix in place.
    offsets: struct { items: []u64, next: u32 = 0 },
    /// Canonical BSON bytes owned by the cursor's arena, for results with no
    /// stable backing store to point at: a sort no index provides, and
    /// aggregate/listCollections/listIndexes output.
    buffered: struct { docs: []const []const u8, next: u32 = 0 },
    /// A position in the change feed, plus the scope it watches. The only
    /// source that is never exhausted: a change stream's cursor id survives an
    /// empty batch, while every other cursor closes when it runs dry. On the
    /// wire, that is all "tailable" means
    /// (`docs/M5_CHANGE_STREAMS_DESIGN_REVIEW.md` §1).
    ///
    /// Empty `db`/`coll` mean "everything": `client.watch()` watches the
    /// deployment, `db.watch()` one database. They are stored here instead of
    /// read from the cursor's namespace, because that namespace is what the
    /// reply names, and for a whole-deployment stream the two differ.
    change: struct {
        at: u64,
        /// Whether this stream asked for `fullDocument: "updateLookup"`.
        lookup: bool = false,
        db_len: u8 = 0,
        db_buf: [ns_db_max]u8 = undefined,
        coll_len: u8 = 0,
        coll_buf: [ns_coll_max]u8 = undefined,

        pub fn scope_db(self: *const @This()) ?[]const u8 {
            return if (self.db_len == 0) null else self.db_buf[0..self.db_len];
        }
        pub fn scope_coll(self: *const @This()) ?[]const u8 {
            return if (self.coll_len == 0) null else self.coll_buf[0..self.coll_len];
        }
    },
};

/// A resumable index scan. Every field is a value; nothing here is a pointer
/// into the tree, the slab or the request that created it.
pub const Stream = struct {
    /// Empty means the implicit `_id_` index. Re-resolved by name on every
    /// `getMore`, so a `dropIndexes` cannot leave a dangling `*Index`.
    index_name_buf: [index_name_max]u8 = undefined,
    index_name_len: u8 = 0,
    /// Bumped by `reset_tree`/`replace_root_with_leaf`. If it changed, the hint
    /// below addresses a different tree and must not be used.
    index_epoch: u64 = 0,
    backward: bool = false,
    anchor_buf: [anchor_key_max]u8 = undefined,
    anchor_len: u16 = 0,
    /// The whole anchor when it is longer than `anchor_key_max`, for example a
    /// long string `_id`. During a request it borrows the index's own bytes,
    /// which the collection lock keeps stable. `Store.keep_source` copies it
    /// into memory the cursor owns before the request ends.
    anchor_long: []const u8 = &.{},
    /// A long anchor could not be kept (out of memory), so the resume point is
    /// unknown. The next `getMore` is refused instead of guessing.
    anchor_truncated: bool = false,
    anchor_off: u64 = 0,
    /// Entries with the anchor's key that this cursor has already yielded.
    /// Without it, an anchor whose document was deleted between batches would
    /// resume past the whole equal-key band. On a three-value index that can
    /// silently skip millions of documents.
    band_index: u64 = 0,
    /// Last known position of the anchor. A hint, always verified by
    /// re-reading the entry there. It makes resume O(1) instead of a walk down
    /// the equal-key band, so a low-cardinality `sort({status: 1})` does not
    /// cost O(band) per batch.
    hint_leaf: u32 = 0,
    hint_slot: u32 = 0,

    pub fn index_name(self: *const Stream) []const u8 {
        return self.index_name_buf[0..self.index_name_len];
    }

    pub fn anchor_key(self: *const Stream) []const u8 {
        if (self.anchor_long.len > 0) return self.anchor_long;
        return self.anchor_buf[0..self.anchor_len];
    }

    /// Whether anything has been yielded yet. Derived, not stored: an encoded
    /// index key always begins with `bson.encode_key`'s rank byte, so it is
    /// never empty. A separate `started` flag would have to be kept in sync.
    ///
    /// It can be false on a live cursor: `batchSize: 0` returns an empty first
    /// batch without consuming anything, and such a cursor starts at
    /// `iter()`/`iter_reverse()` instead of resuming.
    pub fn started(self: *const Stream) bool {
        return self.anchor_len > 0;
    }

    /// Record the entry just yielded as the point to resume after.
    ///
    /// Asserts the anchor advances in scan order. This check catches resume
    /// bugs: moving backwards duplicates documents, and standing still makes
    /// `getMore` loop forever. Both are easier to see here than in a client's
    /// result set. Equal keys are legal (a duplicate band), which is why
    /// `band_index` also has to move.
    ///
    /// A key longer than `anchor_key_max` (for example a 2 KB string `_id`) is
    /// held by reference in `anchor_long`. This was an assert before: one long
    /// `_id` and a `find({})` aborted the server.
    pub fn advance(self: *Stream, key: []const u8, off: u64, leaf: u32, slot: u32) void {
        // `started()` depends on this, so assert it here.
        assert_msg(key.len > 0, "an encoded index key is never empty");
        if (self.started()) {
            const order = std.mem.order(u8, key, self.anchor_key());
            if (self.backward) {
                assert_msg(order != .gt, "a reverse cursor's anchor moved forward");
            } else {
                assert_msg(order != .lt, "a forward cursor's anchor moved backward");
            }
            if (order == .eq) {
                assert_msg(
                    off != self.anchor_off or self.band_index > 0,
                    "a cursor re-anchored on the entry it just yielded",
                );
                // Still inside the anchor's band. The position within it must
                // move, or a resume could not tell the two entries apart.
                self.band_index += 1;
            } else {
                self.band_index = 0;
            }
        }
        const kept = key[0..@min(key.len, anchor_key_max)];
        @memcpy(self.anchor_buf[0..kept.len], kept);
        self.anchor_len = @intCast(kept.len);
        self.anchor_long = if (key.len > anchor_key_max) key else &.{};
        self.anchor_truncated = false;
        self.anchor_off = off;
        self.hint_leaf = leaf;
        self.hint_slot = slot;
    }
};

pub const Cursor = struct {
    /// Positive and never 0: `id: 0` is "no cursor" on the wire.
    id: i64,
    owner: [32]u8 = @splat(0),
    requirements: []const authz_command.Requirement = &.{},
    ns_db_buf: [ns_db_max]u8 = undefined,
    ns_db_len: u8 = 0,
    ns_coll_buf: [ns_coll_max]u8 = undefined,
    ns_coll_len: u8 = 0,
    /// Bumped when a rebuild moves documents, so a saved offset or anchor
    /// offset is stale. Also the drop detector.
    layout_epoch: u64 = 0,
    /// Serialized so they outlive the request that parsed them: a parsed
    /// `[]bson.Pair` points into the per-request message arena, and the reply
    /// arena is reset on every request.
    filter_bytes: []const u8 = &.{},
    proj_bytes: []const u8 = &.{},
    /// Documents still owed across all remaining batches; null is unbounded.
    /// Reaching 0 acts as an EOF source, so the cursor closes in the batch
    /// that exhausts the limit, not one round trip later. Optional, not
    /// "0 means unbounded", because 0 keeps its literal meaning here.
    remaining_limit: ?u64 = null,
    /// The client's `batchSize`, reused when a `getMore` names none.
    batch_size: ?u32 = null,
    /// Exempt from the idle sweep. Can still be killed by `killCursors` and by
    /// eviction, because a fixed-capacity registry cannot promise "never
    /// expires".
    no_timeout: bool = false,
    /// The instant this cursor reads as of, or 0 for "whatever is current".
    /// A `readConcern: "snapshot"` cursor keeps it so every batch comes from
    /// one point in time. Only `getMore` batches need it: one command already
    /// scans under the collection lock.
    snapshot: ?u64 = null,
    /// A request is using this cursor now. Concurrent use is rejected, not
    /// queued: queueing would let one client turn a single cursor into a
    /// connection-count denial of service.
    pinned: bool = false,
    /// `killCursors` arrived while pinned; the in-flight request frees it.
    kill_requested: bool = false,
    last_use_ms: i64 = 0,
    arena: std.heap.ArenaAllocator,
    source: Source,
    /// A stream's long anchor (`Stream.anchor_long`), owned by the store's gpa.
    /// Replaced on each batch instead of accumulating in the arena.
    long_anchor: []u8 = &.{},

    pub fn ns(self: *const Cursor) Ns {
        return .{
            .db = self.ns_db_buf[0..self.ns_db_len],
            .coll = self.ns_coll_buf[0..self.ns_coll_len],
        };
    }

    pub fn ns_matches(self: *const Cursor, other: Ns) bool {
        const own = self.ns();
        return std.mem.eql(u8, own.db, other.db) and std.mem.eql(u8, own.coll, other.coll);
    }
};

/// Everything a caller must decide before a cursor can exist. Grouped so
/// `open` cannot be called with arguments in the wrong order.
pub const OpenSpec = struct {
    ns: Ns,
    owner: [32]u8 = @splat(0),
    requirements: []const authz_command.Requirement = &.{},
    layout_epoch: u64,
    filter_bytes: []const u8 = &.{},
    proj_bytes: []const u8 = &.{},
    remaining_limit: ?u64 = null,
    batch_size: ?u32 = null,
    no_timeout: bool = false,
    /// See `Cursor.snapshot`.
    snapshot: ?u64 = null,
    source: Source,
};

pub const OpenError = error{
    /// The namespace does not fit the fixed buffers. Callers fall back to a
    /// single batch instead of failing the query.
    NameTooLong,
    /// Every slot is pinned by an in-flight request.
    TooManyCursors,
    OutOfMemory,
    /// Taking the store mutex was cancelled (shutdown).
    Canceled,
};

pub const PinError = error{
    CursorNotFound,
    CursorOwnerMismatch,
    /// The id exists but belongs to another namespace. Separate from
    /// `CursorNotFound` because mongod answers this with `Unauthorized` (13),
    /// not 43, and leaves the cursor alive.
    CursorNamespaceMismatch,
    CursorInUse,
    Canceled,
};

/// Owned storage for a namespace copied out of the store, so an error message
/// can name a cursor's namespace without holding the store's mutex or a pointer
/// into its slots.
pub const NsBuf = struct {
    db_buf: [ns_db_max]u8 = undefined,
    db_len: u8 = 0,
    coll_buf: [ns_coll_max]u8 = undefined,
    coll_len: u8 = 0,

    pub fn ns(self: *const NsBuf) Ns {
        return .{ .db = self.db_buf[0..self.db_len], .coll = self.coll_buf[0..self.coll_len] };
    }

    fn set(self: *NsBuf, from: Ns) void {
        @memcpy(self.db_buf[0..from.db.len], from.db);
        self.db_len = @intCast(from.db.len);
        @memcpy(self.coll_buf[0..from.coll.len], from.coll);
        self.coll_len = @intCast(from.coll.len);
    }
};

pub const KillOutcome = enum { killed, not_found };

// ---------------------------------------------------------------------------
// The registry
// ---------------------------------------------------------------------------

pub const Store = struct {
    /// Guards every field below. A leaf lock: no other lock (catalog,
    /// collection, log) is acquired while it is held, so it cannot be part of
    /// a cycle. A `getMore` copies what it needs, releases this lock, and then
    /// iterates under the collection lock. Otherwise the reaper would wait
    /// behind a full scan.
    mutex: std.Io.Mutex = .init,
    /// Boxed, not inline. A `Cursor` inlines its anchor and namespace buffers,
    /// so it is ~1.5 KiB. At the default capacity an inline table would be
    /// 6.2 MiB, allocated and zeroed on every `Engine.open` (server, C library, wasm,
    /// and all ~47 engine opens in the unit suite), to hold zero
    /// cursors. A pointer table is 32 KiB, and a cursor is allocated when it is
    /// opened, which is when its arena is created anyway.
    slots: []?*Cursor,
    /// Mixed into every id so ids cannot be guessed across processes, and so a
    /// reused slot rejects the previous id. Without it, a stale `getMore` could
    /// address a recycled slot and read another client's cursor.
    nonce: u64,
    live: u32 = 0,
    idle_timeout_ms: i64 = default_idle_timeout_ms,
    gpa: std.mem.Allocator,

    pub fn init(
        gpa: std.mem.Allocator,
        io: std.Io,
        capacity: u32,
        idle_timeout_ms: i64,
    ) !Store {
        assert(capacity > 0 and capacity <= max_capacity);
        var seed: [8]u8 = undefined;
        io.random(&seed);
        const slots = try gpa.alloc(?*Cursor, capacity);
        @memset(slots, null);
        return .{
            .slots = slots,
            // A zero nonce would make the first slot's id equal to its index,
            // so slot 0's id would be 0, which means "no cursor".
            .nonce = std.mem.readInt(u64, &seed, .little) | 1,
            .idle_timeout_ms = idle_timeout_ms,
            .gpa = gpa,
        };
    }

    pub fn deinit(self: *Store) void {
        for (self.slots) |maybe| {
            if (maybe) |c| destroy_cursor(self.gpa, c);
        }
        self.gpa.free(self.slots);
        self.slots = &.{};
    }

    /// Free a cursor: its arena first, then the box the slot pointed at.
    fn destroy_cursor(gpa: std.mem.Allocator, c: *Cursor) void {
        gpa.free(c.long_anchor);
        c.arena.deinit();
        gpa.destroy(c);
    }

    fn slot_of(id: i64) usize {
        return @intCast(@as(u64, @bitCast(id)) & slot_mask);
    }

    /// Build the id for `slot` at the store's current nonce, then advance the
    /// nonce so the next cursor in this slot gets a different id.
    fn mint(self: *Store, slot: usize) i64 {
        const n = self.nonce & nonce_mask;
        self.nonce +%= 1;
        const raw = (n << slot_bits) | @as(u64, @intCast(slot));
        const id: i64 = @intCast(raw & ~(@as(u64, 1) << 63));
        // The wire and the slot lookup both depend on these.
        assert_msg(id > 0, "a cursor id must be a positive int64");
        assert_msg(slot_of(id) == slot, "a cursor id must address its own slot");
        return id;
    }

    /// Save a batch's position into `c`. A stream anchored on a long key borrows
    /// the index's bytes for the request; they are copied here into memory the
    /// cursor owns, replacing the previous copy. The caller owns `c` (it is
    /// pinned, or not yet published).
    pub fn keep_source(self: *Store, c: *Cursor, source: Source) void {
        c.source = source;
        if (c.source != .stream) return;
        const st = &c.source.stream;
        if (st.anchor_long.len == 0 or st.anchor_long.ptr == c.long_anchor.ptr) return;
        const copy = self.gpa.dupe(u8, st.anchor_long) catch {
            st.anchor_long = &.{};
            st.anchor_truncated = true;
            return;
        };
        self.gpa.free(c.long_anchor);
        c.long_anchor = copy;
        st.anchor_long = copy;
    }

    /// Register a cursor and return its id. On `NameTooLong` the caller answers
    /// in a single batch instead of failing the query.
    ///
    /// Takes ownership of `spec.source` and of the arena backing it.
    pub fn open(
        self: *Store,
        io: std.Io,
        now_ms: i64,
        arena: std.heap.ArenaAllocator,
        spec: OpenSpec,
    ) OpenError!i64 {
        if (spec.ns.db.len > ns_db_max or spec.ns.coll.len > ns_coll_max) {
            return error.NameTooLong;
        }
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);

        const slot = self.free_slot(now_ms) orelse return error.TooManyCursors;
        assert(self.slots[slot] == null);

        const c = try self.gpa.create(Cursor);
        errdefer self.gpa.destroy(c);
        c.* = .{
            .id = self.mint(slot),
            .owner = spec.owner,
            .requirements = spec.requirements,
            .layout_epoch = spec.layout_epoch,
            .filter_bytes = spec.filter_bytes,
            .proj_bytes = spec.proj_bytes,
            .remaining_limit = spec.remaining_limit,
            .batch_size = spec.batch_size,
            .no_timeout = spec.no_timeout,
            .snapshot = spec.snapshot,
            .last_use_ms = now_ms,
            .arena = arena,
            .source = undefined,
        };
        self.keep_source(c, spec.source);
        @memcpy(c.ns_db_buf[0..spec.ns.db.len], spec.ns.db);
        c.ns_db_len = @intCast(spec.ns.db.len);
        @memcpy(c.ns_coll_buf[0..spec.ns.coll.len], spec.ns.coll);
        c.ns_coll_len = @intCast(spec.ns.coll.len);

        self.slots[slot] = c;
        self.live += 1;
        return c.id;
    }

    /// An empty slot: a free one, else the least recently used unpinned
    /// cursor's. Eviction is safe: the victim's client gets `CursorNotFound`
    /// on its next `getMore`, the same answer as an idle timeout, which every
    /// driver handles. Caller holds the mutex.
    fn free_slot(self: *Store, now_ms: i64) ?usize {
        var lru: ?usize = null;
        var lru_ms: i64 = std.math.maxInt(i64);
        for (self.slots, 0..) |maybe, i| {
            const c = maybe orelse return i;
            // Reap expired cursors here too, so an idle store does not wait
            // for the sweep tick to reclaim them.
            if (self.expired(c, now_ms)) {
                self.destroy(i);
                return i;
            }
            if (c.pinned) continue;
            if (c.last_use_ms < lru_ms) {
                lru_ms = c.last_use_ms;
                lru = i;
            }
        }
        if (lru) |i| {
            self.destroy(i);
            return i;
        }
        return null;
    }

    /// Caller holds the mutex.
    fn expired(self: *const Store, c: *const Cursor, now_ms: i64) bool {
        if (c.pinned or c.no_timeout or self.idle_timeout_ms <= 0) return false;
        return now_ms -| c.last_use_ms >= self.idle_timeout_ms;
    }

    /// Caller holds the mutex.
    fn destroy(self: *Store, slot: usize) void {
        const c = self.slots[slot] orelse return;
        assert_msg(!c.pinned, "a pinned cursor must not be destroyed under its user");
        destroy_cursor(self.gpa, c);
        self.slots[slot] = null;
        self.live -= 1;
    }

    /// Claim a cursor for one request. The returned pointer is stable only
    /// until `release`, and only the pinning request may touch it.
    ///
    /// The namespace check is required: `dispatch` locks the collection named
    /// in the message. Without the check, a `getMore` with one cursor's id and
    /// another collection's name would iterate the first collection's index
    /// while holding the second collection's lock. A mismatch leaves the
    /// cursor alive.
    pub fn pin(self: *Store, io: std.Io, id: i64, ns: Ns, now_ms: i64) PinError!*Cursor {
        return self.pin_owned(io, id, ns, now_ms, null);
    }

    pub fn pin_owned(
        self: *Store,
        io: std.Io,
        id: i64,
        ns: Ns,
        now_ms: i64,
        owner: ?[32]u8,
    ) PinError!*Cursor {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        if (id <= 0) return error.CursorNotFound;
        const slot = slot_of(id);
        if (slot >= self.slots.len) return error.CursorNotFound;
        const c = self.slots[slot] orelse return error.CursorNotFound;
        // Compare the whole id, not only the slot, so a recycled slot rejects
        // its predecessor's id.
        if (c.id != id) return error.CursorNotFound;
        if (owner) |uid| {
            if (!std.mem.eql(u8, &uid, &c.owner)) return error.CursorOwnerMismatch;
        }
        if (self.expired(c, now_ms)) {
            self.destroy(slot);
            return error.CursorNotFound;
        }
        if (!c.ns_matches(ns)) return error.CursorNamespaceMismatch;
        if (c.pinned) return error.CursorInUse;
        c.pinned = true;
        c.last_use_ms = now_ms;
        return c;
    }

    /// The namespace of a live cursor, copied out. Used only to build the
    /// namespace-mismatch error message. Taking the lock a second time on the
    /// error path avoids an out-parameter on the success path.
    pub fn ns_of(self: *Store, io: std.Io, id: i64, out: *NsBuf) bool {
        self.mutex.lock(io) catch return false;
        defer self.mutex.unlock(io);
        if (id <= 0) return false;
        const slot = slot_of(id);
        if (slot >= self.slots.len) return false;
        const c = self.slots[slot] orelse return false;
        if (c.id != id) return false;
        out.set(c.ns());
        return true;
    }

    /// Hand a pinned cursor back. `exhausted` destroys it, and so does a
    /// `killCursors` that arrived while it was pinned.
    pub fn release(self: *Store, io: std.Io, c: *Cursor, now_ms: i64, exhausted: bool) void {
        self.mutex.lock(io) catch {
            // Without this, cancellation here would leave the cursor pinned
            // forever and never reaped. Unpinning without the lock is safe
            // enough: only the request that owns the pin writes the field.
            c.pinned = false;
            return;
        };
        defer self.mutex.unlock(io);
        assert_msg(c.pinned, "released a cursor that was not pinned");
        c.pinned = false;
        c.last_use_ms = now_ms;
        if (exhausted or c.kill_requested) {
            const slot = slot_of(c.id);
            assert(self.slots[slot].? == c);
            self.destroy(slot);
        }
    }

    /// `killCursors` for one id. A pinned cursor is marked and reported killed.
    /// The in-flight request frees it on release. Storage is never freed under
    /// a running request.
    pub fn kill(self: *Store, io: std.Io, id: i64, ns: Ns) KillOutcome {
        return self.kill_owned(io, id, ns, null);
    }

    pub fn kill_owned(self: *Store, io: std.Io, id: i64, ns: Ns, owner: ?[32]u8) KillOutcome {
        self.mutex.lock(io) catch return .not_found;
        defer self.mutex.unlock(io);
        if (id <= 0) return .not_found;
        const slot = slot_of(id);
        if (slot >= self.slots.len) return .not_found;
        const c = self.slots[slot] orelse return .not_found;
        if (c.id != id or !c.ns_matches(ns)) return .not_found;
        if (owner) |uid| {
            if (!std.mem.eql(u8, &uid, &c.owner)) return .not_found;
        }
        if (c.pinned) {
            c.kill_requested = true;
            return .killed;
        }
        self.destroy(slot);
        return .killed;
    }

    /// Validate the entire killCursors batch before marking or freeing any id.
    pub fn may_kill(self: *Store, io: std.Io, id: i64, owner: [32]u8) bool {
        self.mutex.lock(io) catch return false;
        defer self.mutex.unlock(io);
        if (id <= 0) return true;
        const slot = slot_of(id);
        if (slot >= self.slots.len) return true;
        const c = self.slots[slot] orelse return true;
        if (c.id != id) return true;
        return std.mem.eql(u8, &owner, &c.owner);
    }

    /// Preflight before dispatch checks out a transaction/session. Pin repeats
    /// the owner check after locking; a recycled id cannot adopt another cursor.
    pub fn authorized(
        self: *Store,
        io: std.Io,
        id: i64,
        ns: Ns,
        owner: [32]u8,
        grants: *const @import("authz.zig").Grants,
    ) bool {
        self.mutex.lock(io) catch return false;
        defer self.mutex.unlock(io);
        if (id <= 0) return true;
        const slot = slot_of(id);
        if (slot >= self.slots.len) return true;
        const c = self.slots[slot] orelse return true;
        if (c.id != id) return true;
        if (!std.mem.eql(u8, &owner, &c.owner) or !c.ns_matches(ns)) return false;
        for (c.requirements) |required| {
            if (!grants.allows(required.action, required.db, required.coll)) return false;
        }
        return true;
    }

    pub fn copy_permissions(
        self: *Store,
        io: std.Io,
        id: i64,
        out: *[128]@import("authz.zig").Required,
    ) !usize {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        if (id <= 0) return 0;
        const slot = slot_of(id);
        if (slot >= self.slots.len) return 0;
        const c = self.slots[slot] orelse return 0;
        if (c.id != id) return 0;
        var count: usize = 0;
        for (c.requirements) |entry| {
            const required = try @import("authz.zig").Required.init(
                entry.action,
                entry.db,
                entry.coll,
            );
            var duplicate = false;
            for (out[0..count]) |*old| if (old.equal(&required)) {
                duplicate = true;
            };
            if (duplicate) continue;
            if (count == out.len) return error.PermissionLimit;
            out[count] = required;
            count += 1;
        }
        return count;
    }

    /// Kill every cursor on a namespace. Called when the collection or its
    /// database is dropped. A later `getMore` would fail anyway, since the
    /// cursor holds names, not a pointer. Reaping here frees the slots at once
    /// and keeps the open-cursor metric correct.
    pub fn kill_namespace(
        self: *Store,
        io: std.Io,
        db_name: []const u8,
        coll_name: ?[]const u8,
    ) u32 {
        self.mutex.lock(io) catch return 0;
        defer self.mutex.unlock(io);
        var n: u32 = 0;
        for (self.slots, 0..) |maybe, i| {
            const c = maybe orelse continue;
            const own = c.ns();
            if (!std.mem.eql(u8, own.db, db_name)) continue;
            if (coll_name) |name| {
                if (!std.mem.eql(u8, own.coll, name)) continue;
            }
            if (c.pinned) {
                c.kill_requested = true;
            } else {
                self.destroy(i);
            }
            n += 1;
        }
        return n;
    }

    /// Reap idle cursors. Returns how many went.
    pub fn sweep(self: *Store, io: std.Io, now_ms: i64) u32 {
        self.mutex.lock(io) catch return 0;
        defer self.mutex.unlock(io);
        if (self.live == 0) return 0;
        var n: u32 = 0;
        for (self.slots, 0..) |maybe, i| {
            const c = maybe orelse continue;
            if (!self.expired(c, now_ms)) continue;
            self.destroy(i);
            n += 1;
        }
        return n;
    }
};

// ---------------------------------------------------------------------------
// Batch policy
// ---------------------------------------------------------------------------

/// What `offer` decided about one document.
pub const Offered = enum {
    appended,
    /// The batch is full. Not EOF: the cursor stays open, and this document was
    /// not consumed. The caller must pass it to the next batch.
    batch_full,
};

/// Accumulates one batch and owns the two limits that end it.
///
/// Separate from the emit path so the policy is a pure function of
/// `(target, emitted, bytes, size)`, unit-tested without an engine, a socket
/// or an allocator. The edge cases: a null target is unbounded (a `getMore`
/// with no `batchSize`); a `batchSize: 0` first batch is a target reached
/// immediately; and the byte cap must let the first document through, or an
/// oversized document would stall the cursor, returning empty batches forever.
pub const BatchBuilder = struct {
    /// Documents wanted; null means no document target, fill to the byte cap.
    /// Optional, not "0 means unbounded", because `batchSize: 0` is a real
    /// request for an empty batch. Treating the two the same returned the
    /// whole collection where mongod returns nothing.
    target: ?u32,
    bytes_max: u64 = batch_bytes_max,
    emitted: u32 = 0,
    bytes: u64 = 0,

    pub fn init(target: ?u32) BatchBuilder {
        return .{ .target = target };
    }

    /// Whether the batch has met its document target. Checked before pulling
    /// from the source, so a full batch never consumes a document it cannot
    /// carry.
    pub fn full(self: *const BatchBuilder) bool {
        const t = self.target orelse return false;
        return self.emitted >= t;
    }

    /// Account for a document of `size` serialized bytes.
    pub fn offer(self: *BatchBuilder, size: u64) Offered {
        assert_msg(!self.full(), "offered a document to a batch that was already full");
        // An empty batch takes the document whatever its size. Stored
        // documents cannot exceed the cap (inserts enforce 16 MiB), so this
        // only happens for a generated one.
        if (self.emitted > 0 and self.bytes + size > self.bytes_max) return .batch_full;
        self.emitted += 1;
        self.bytes += size;
        return .appended;
    }
};

/// The document target for a batch: the client's `batchSize` if it named one,
/// otherwise 101 for a first batch and no document target for a `getMore`.
///
/// Both defaults were measured against mongod 8.3.7.
/// `internalQueryFindCommandBatchSize` reports 101. A `getMore` with no
/// `batchSize` after a `find` with `batchSize: 2` returns 4998 of 5000
/// documents. So a bare `getMore` is bounded by bytes only and does not
/// inherit the `batchSize` the cursor was created with.
pub fn batch_target(batch_size: ?u32, first: bool) ?u32 {
    if (batch_size) |n| return n;
    return if (first) default_first_batch else null;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

/// A Store for tests, with a threaded Io so the mutex is real.
const TestStore = struct {
    threaded: std.Io.Threaded,
    store: Store,

    fn init(capacity: u32, idle_timeout_ms: i64) !TestStore {
        var self: TestStore = undefined;
        self.threaded = std.Io.Threaded.init(testing.allocator, .{});
        self.store = try Store.init(
            testing.allocator,
            self.threaded.io(),
            capacity,
            idle_timeout_ms,
        );
        return self;
    }

    fn io(self: *TestStore) std.Io {
        return self.threaded.io();
    }

    fn deinit(self: *TestStore) void {
        self.store.deinit();
        self.threaded.deinit();
    }

    fn open_one(self: *TestStore, coll: []const u8, now_ms: i64) !i64 {
        const arena = std.heap.ArenaAllocator.init(testing.allocator);
        return self.store.open(self.io(), now_ms, arena, .{
            .ns = .{ .db = "t", .coll = coll },
            .layout_epoch = 0,
            .source = .{ .buffered = .{ .docs = &.{} } },
        });
    }
};

test "cursor ids are positive, address their slot, and never repeat" {
    var ts = try TestStore.init(4, default_idle_timeout_ms);
    defer ts.deinit();

    var seen: [16]i64 = undefined;
    for (0..16) |i| {
        const id = try ts.open_one("c", 0);
        try testing.expect(id > 0);
        // Freeing the slot at once makes the next open reuse it, the case the
        // nonce must handle.
        const killed = ts.store.kill(ts.io(), id, .{ .db = "t", .coll = "c" });
        try testing.expectEqual(KillOutcome.killed, killed);
        seen[i] = id;
    }
    for (seen, 0..) |a, i| {
        for (seen[i + 1 ..]) |b| try testing.expect(a != b);
    }
}

test "cursor ownership rejects another user without extending or consuming it" {
    var ts = try TestStore.init(2, default_idle_timeout_ms);
    defer ts.deinit();
    const ns: Ns = .{ .db = "t", .coll = "c" };
    const owner: [32]u8 = @splat(1);
    const other: [32]u8 = @splat(2);
    const arena = std.heap.ArenaAllocator.init(testing.allocator);
    const id = try ts.store.open(ts.io(), 0, arena, .{
        .ns = ns,
        .owner = owner,
        .layout_epoch = 0,
        .source = .{ .buffered = .{ .docs = &.{} } },
    });
    try testing.expectError(
        error.CursorOwnerMismatch,
        ts.store.pin_owned(ts.io(), id, ns, 1, other),
    );
    try testing.expect(!ts.store.may_kill(ts.io(), id, other));
    try testing.expectEqual(KillOutcome.not_found, ts.store.kill_owned(ts.io(), id, ns, other));
    const pinned = try ts.store.pin_owned(ts.io(), id, ns, 2, owner);
    try testing.expectEqual(@as(i64, 2), pinned.last_use_ms);
    ts.store.release(ts.io(), pinned, 3, false);
    try testing.expect(ts.store.may_kill(ts.io(), id, owner));
    try testing.expectEqual(KillOutcome.killed, ts.store.kill_owned(ts.io(), id, ns, owner));
}

test "a recycled slot rejects the id it used to hold" {
    // This keeps one client from reading another's cursor. Without the nonce
    // in the id, `slot_of(stale) == slot_of(fresh)` and the stale getMore
    // would get the new cursor's documents.
    var ts = try TestStore.init(1, default_idle_timeout_ms);
    defer ts.deinit();
    const ns = Ns{ .db = "t", .coll = "c" };

    const stale = try ts.open_one("c", 0);
    try testing.expectEqual(KillOutcome.killed, ts.store.kill(ts.io(), stale, ns));
    const fresh = try ts.open_one("c", 0);

    try testing.expectEqual(Store.slot_of(stale), Store.slot_of(fresh));
    try testing.expect(stale != fresh);
    try testing.expectError(error.CursorNotFound, ts.store.pin(ts.io(), stale, ns, 0));
    _ = try ts.store.pin(ts.io(), fresh, ns, 0);
}

test "pin rejects a wrong namespace and a second holder, and leaves the cursor alive" {
    var ts = try TestStore.init(4, default_idle_timeout_ms);
    defer ts.deinit();
    const ns = Ns{ .db = "t", .coll = "c" };
    const id = try ts.open_one("c", 0);

    // A wrong namespace must not kill the cursor: the client may retry with
    // the right one. Reported separately from CursorNotFound because mongod
    // answers it with Unauthorized (13).
    const wrong_coll = Ns{ .db = "t", .coll = "other" };
    const wrong_db = Ns{ .db = "other", .coll = "c" };
    const mismatch = error.CursorNamespaceMismatch;
    try testing.expectError(mismatch, ts.store.pin(ts.io(), id, wrong_coll, 0));
    try testing.expectError(mismatch, ts.store.pin(ts.io(), id, wrong_db, 0));

    var found: NsBuf = .{};
    try testing.expect(ts.store.ns_of(ts.io(), id, &found));
    try testing.expectEqualStrings("t", found.ns().db);
    try testing.expectEqualStrings("c", found.ns().coll);

    const c = try ts.store.pin(ts.io(), id, ns, 0);
    try testing.expectError(error.CursorInUse, ts.store.pin(ts.io(), id, ns, 0));
    ts.store.release(ts.io(), c, 1, false);
    // Released, so it can be pinned again.
    const again = try ts.store.pin(ts.io(), id, ns, 2);
    ts.store.release(ts.io(), again, 3, true);
    try testing.expectError(error.CursorNotFound, ts.store.pin(ts.io(), id, ns, 4));
}

test "a full store evicts the least recently used unpinned cursor" {
    var ts = try TestStore.init(3, default_idle_timeout_ms);
    defer ts.deinit();
    const ns = Ns{ .db = "t", .coll = "c" };

    const a = try ts.open_one("c", 100);
    const b = try ts.open_one("c", 200);
    const c = try ts.open_one("c", 300);
    // Touch `a` so `b` becomes the least recently used.
    const pinned_a = try ts.store.pin(ts.io(), a, ns, 400);
    ts.store.release(ts.io(), pinned_a, 400, false);

    const d = try ts.open_one("c", 500);
    try testing.expectError(error.CursorNotFound, ts.store.pin(ts.io(), b, ns, 500));
    for ([_]i64{ a, c, d }) |id| {
        const live = try ts.store.pin(ts.io(), id, ns, 500);
        ts.store.release(ts.io(), live, 500, false);
    }
}

test "a store whose every slot is pinned refuses rather than evicting" {
    var ts = try TestStore.init(2, default_idle_timeout_ms);
    defer ts.deinit();
    const ns = Ns{ .db = "t", .coll = "c" };
    const a = try ts.open_one("c", 0);
    const b = try ts.open_one("c", 0);
    _ = try ts.store.pin(ts.io(), a, ns, 0);
    _ = try ts.store.pin(ts.io(), b, ns, 0);
    try testing.expectError(error.TooManyCursors, ts.open_one("c", 0));
}

test "the sweep reaps idle cursors and spares noCursorTimeout" {
    var ts = try TestStore.init(4, 1000);
    defer ts.deinit();
    const ns = Ns{ .db = "t", .coll = "c" };

    const perishable = try ts.open_one("c", 0);
    const arena = std.heap.ArenaAllocator.init(testing.allocator);
    const immortal = try ts.store.open(ts.io(), 0, arena, .{
        .ns = ns,
        .layout_epoch = 0,
        .no_timeout = true,
        .source = .{ .buffered = .{ .docs = &.{} } },
    });

    // Just short of the timeout: nothing goes.
    try testing.expectEqual(@as(u32, 0), ts.store.sweep(ts.io(), 999));
    try testing.expectEqual(@as(u32, 1), ts.store.sweep(ts.io(), 1000));
    try testing.expectError(error.CursorNotFound, ts.store.pin(ts.io(), perishable, ns, 1000));

    // The exempt cursor survives past the timeout...
    try testing.expectEqual(@as(u32, 0), ts.store.sweep(ts.io(), 100_000));
    const live = try ts.store.pin(ts.io(), immortal, ns, 100_000);
    ts.store.release(ts.io(), live, 100_000, false);
    // ...but is still killable explicitly.
    try testing.expectEqual(KillOutcome.killed, ts.store.kill(ts.io(), immortal, ns));
}

test "killCursors reports a pinned cursor killed and frees it on release" {
    var ts = try TestStore.init(4, default_idle_timeout_ms);
    defer ts.deinit();
    const ns = Ns{ .db = "t", .coll = "c" };
    const id = try ts.open_one("c", 0);
    const c = try ts.store.pin(ts.io(), id, ns, 0);

    try testing.expectEqual(KillOutcome.killed, ts.store.kill(ts.io(), id, ns));
    // Still pinned, so its storage must not have been freed under the request.
    try testing.expect(c.kill_requested);
    // Not exhausted, but the pending kill wins.
    ts.store.release(ts.io(), c, 1, false);
    try testing.expectError(error.CursorNotFound, ts.store.pin(ts.io(), id, ns, 2));
    try testing.expectEqual(KillOutcome.not_found, ts.store.kill(ts.io(), id, ns));
}

test "kill_namespace reaps a collection's cursors and leaves the rest" {
    var ts = try TestStore.init(8, default_idle_timeout_ms);
    defer ts.deinit();
    const doomed = try ts.open_one("doomed", 0);
    const spared = try ts.open_one("spared", 0);

    try testing.expectEqual(@as(u32, 1), ts.store.kill_namespace(ts.io(), "t", "doomed"));
    const doomed_ns = Ns{ .db = "t", .coll = "doomed" };
    try testing.expectError(error.CursorNotFound, ts.store.pin(ts.io(), doomed, doomed_ns, 0));
    const live = try ts.store.pin(ts.io(), spared, .{ .db = "t", .coll = "spared" }, 0);
    ts.store.release(ts.io(), live, 0, false);

    // Whole-database form.
    try testing.expectEqual(@as(u32, 1), ts.store.kill_namespace(ts.io(), "t", null));
    try testing.expectEqual(@as(u32, 0), ts.store.live);
}

test "a namespace too long for the fixed buffers declines rather than failing" {
    var ts = try TestStore.init(2, default_idle_timeout_ms);
    defer ts.deinit();
    const long = @as([ns_coll_max + 1]u8, @splat('c'));
    try testing.expectError(error.NameTooLong, ts.open_one(&long, 0));
}

test "batch_target: 101 for a first batch, unbounded for a getMore, honoured when given" {
    try testing.expectEqual(@as(?u32, default_first_batch), batch_target(null, true));
    // A bare getMore has no document target at all. Measured against mongod:
    // it does not inherit the batchSize the cursor was created with.
    try testing.expectEqual(@as(?u32, null), batch_target(null, false));
    try testing.expectEqual(@as(?u32, 7), batch_target(7, true));

    // batchSize: 0 is a target of zero: an empty first batch with a live
    // cursor, which drivers use to get a cursor cheaply. It must not mean
    // "unbounded", or the whole collection is returned where mongod returns
    // nothing. The optional target prevents that bug.
    try testing.expectEqual(@as(?u32, 0), batch_target(0, true));
    var zero = BatchBuilder.init(batch_target(0, true));
    try testing.expect(zero.full());
    var bare = BatchBuilder.init(batch_target(null, false));
    try testing.expect(!bare.full());
}

test "BatchBuilder stops at its document target" {
    var b = BatchBuilder.init(2);
    try testing.expect(!b.full());
    try testing.expectEqual(Offered.appended, b.offer(10));
    try testing.expect(!b.full());
    try testing.expectEqual(Offered.appended, b.offer(10));
    try testing.expect(b.full());
    try testing.expectEqual(@as(u32, 2), b.emitted);
}

test "BatchBuilder: a null target is unbounded by documents" {
    var b = BatchBuilder.init(null);
    for (0..5000) |_| {
        try testing.expect(!b.full());
        try testing.expectEqual(Offered.appended, b.offer(1));
    }
    try testing.expect(!b.full());
}

test "BatchBuilder stops on bytes, but always takes at least one document" {
    // Hitting the byte cap is not EOF. Otherwise the cursor would close and
    // drop the rest of the result.
    var b = BatchBuilder.init(null);
    b.bytes_max = 100;
    try testing.expectEqual(Offered.appended, b.offer(60));
    try testing.expectEqual(Offered.batch_full, b.offer(60));
    // The refused document was not accounted for, so the caller can hand it to
    // the next batch.
    try testing.expectEqual(@as(u32, 1), b.emitted);
    try testing.expectEqual(@as(u64, 60), b.bytes);

    // An oversized document on an empty batch is accepted. Refusing it would
    // stall the cursor, returning empty batches forever.
    var solo = BatchBuilder.init(null);
    solo.bytes_max = 100;
    try testing.expectEqual(Offered.appended, solo.offer(1_000_000));
    try testing.expectEqual(@as(u32, 1), solo.emitted);
    try testing.expectEqual(Offered.batch_full, solo.offer(1));
}

test "Stream.advance records the anchor and counts an equal-key band" {
    var s = Stream{};
    try testing.expect(!s.started());

    s.advance("aaa", 10, 3, 4);
    try testing.expect(s.started());
    try testing.expectEqualStrings("aaa", s.anchor_key());
    try testing.expectEqual(@as(u64, 10), s.anchor_off);
    try testing.expectEqual(@as(u32, 3), s.hint_leaf);
    try testing.expectEqual(@as(u32, 4), s.hint_slot);
    try testing.expectEqual(@as(u64, 0), s.band_index);

    // Same key, different document: still inside the band. The position in it
    // must advance, or a resume could not tell the entries apart.
    s.advance("aaa", 11, 3, 5);
    try testing.expectEqual(@as(u64, 1), s.band_index);
    s.advance("aaa", 12, 3, 6);
    try testing.expectEqual(@as(u64, 2), s.band_index);

    // A new key ends the band.
    s.advance("bbb", 13, 3, 7);
    try testing.expectEqual(@as(u64, 0), s.band_index);
    try testing.expectEqualStrings("bbb", s.anchor_key());
}

test "Stream.advance accepts a reverse cursor moving down" {
    var s = Stream{ .backward = true };
    s.advance("ccc", 1, 1, 5);
    s.advance("bbb", 2, 1, 4);
    s.advance("aaa", 3, 1, 3);
    try testing.expectEqualStrings("aaa", s.anchor_key());
}

test "a key past the anchor bound is anchored whole" {
    // This was an assert: one 2 KB string `_id` and a `find({})` aborted the
    // server.
    var s: Stream = .{};
    var long: [anchor_key_max * 2]u8 = @splat('k');
    s.advance(&long, 1, 0, 0);
    try testing.expectEqual(long.len, s.anchor_key().len);
    var longer = long;
    longer[longer.len - 1] = 'z';
    s.advance(&longer, 2, 0, 1);
    try testing.expectEqualSlices(u8, &longer, s.anchor_key());
    s.advance("l", 3, 0, 2);
    try testing.expectEqualStrings("l", s.anchor_key());
}
