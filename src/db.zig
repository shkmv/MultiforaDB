//! Database engine over an mmap'd data file with the append-only log in front
//! of it as the write-ahead log. Maps db -> collection -> `_id_` B+tree ->
//! absolute slab offset; documents, tree pages and overflow records all live in
//! the data file, so resident memory is the working set rather than the size of
//! the database. All mutations are logged and synced before they become visible,
//! so a crash never loses a committed write, and a checkpoint publishes the data
//! file and truncates the log so an open does not replay everything ever
//! written. Callers must hold the write lock (`lock`) around any command that
//! mutates state, and the read lock (`lock_read`) around read-only commands so
//! reads overlap with each other.
//!
//! Two invariants the rest of this file depends on. A checkpoint never renumbers
//! slab offsets, because index leaves hold them physically -- only `compact`
//! moves documents, and it rebuilds every index in the same pass. And an index
//! must never under-approximate: it generates candidates and the full filter is
//! re-applied to those, so a missing entry is a missing query result that
//! nothing else detects (see `assert_indexes_cover_every_document`).

const std = @import("std");
const atomic = @import("atomic.zig");
const builtin = @import("builtin");
const bson = @import("bson.zig");
const xxh3 = @import("xxh3.zig");
const storage = @import("storage.zig");
const index = @import("index.zig");
const pgr = @import("pager.zig");
const cursor = @import("cursor.zig");
const op = @import("op.zig");
const session = @import("session.zig");
const clock = @import("clock.zig");
const feed_mod = @import("feed.zig");
const versions_mod = @import("versions.zig");
const auth_mod = @import("auth.zig");
const scram_mod = @import("scram.zig");
const materialization = @import("materialization.zig");
const repl_journal = @import("repl_journal.zig");
const repl_ledger = @import("repl_ledger.zig");
const repl_redo = @import("repl_redo.zig");
const repl_recovery = @import("repl_recovery.zig");
const repl_capture = @import("repl_capture.zig");
const repl_outcome = @import("repl_outcome.zig");
// Always active, including in the default ReleaseFast build -- see assert.zig
// for why std.debug.assert is the wrong tool for these invariants.
const assert = @import("assert.zig").assert;
// For the durability invariants: a panic carries no expression text, so the
// message is all an operator gets.
const assert_msg = @import("assert.zig").assert_msg;

/// The largest document a write may store: mongod's maxBsonObjectSize, which
/// `wire` advertises and `commands` asserts is the same number.
pub const max_document_bytes: usize = 16 * 1024 * 1024;

/// Bytes after each document's BSON in the slab: the low 32 bits of its xxh3.
/// A document never changes once placed, so the trailer is written with it and
/// checked on read -- a damaged document is refused, never returned. B+tree
/// pages are not covered: they are rewritten in place after a checkpoint
/// publishes them, so a page hash taken at any one moment can disagree with a
/// recoverable page after a crash.
pub const doc_trailer_len: usize = 4;

/// Slab bytes a document of `doc_len` BSON bytes occupies.
pub fn record_len(doc_len: usize) usize {
    return doc_len + doc_trailer_len;
}

fn doc_trailer(doc: []const u8) [doc_trailer_len]u8 {
    var out: [doc_trailer_len]u8 = undefined;
    std.mem.writeInt(u32, &out, @truncate(xxh3.hash(0, doc)), .little);
    return out;
}

/// Pages in a standard slab extent: 8 MiB, as the old in-memory segments were.
/// Slack is bounded by one extent per collection.
const slab_extent_pages: u32 = (8 * 1024 * 1024) / pgr.page_size;

/// Pages in a collection's first slab extent: 256 KiB.
///
/// An extent is claimed whole and filled document by document, and since the pager
/// began backing what it hands out with disk blocks (`Pager.back_with_blocks`) the
/// unwritten end of every collection's current extent costs real disk. At a flat
/// 8 MiB that was 322 MB for 40 collections holding 4 MB between them. So a
/// collection starts small and each extent is about as large as the slab it
/// already has (`next_extent_pages`), reaching the standard size once it holds
/// that much: the unwritten remainder stays under half of what is written.
const slab_extent_first_pages: u32 = 64;

/// Shortest run worth taking off the free list for a slab, 1 MiB. Below this
/// the extent is exhausted after a few documents, and every exhaustion writes
/// off whatever is left of the one before it.
const slab_run_min_pages: u32 = slab_extent_pages / 8;

/// The five bytes of an empty BSON document, for the records whose whole
/// content is the namespace in their header.
const empty_doc = [_]u8{ 5, 0, 0, 0, 0 };

const LogKind = enum {
    upsert,
    delete,
    index_create,
    index_drop,
    session,
    drop_collection,
    drop_database,
    rename,
    user,
    collection_identity,
};

/// Dead bytes in one `map_align` window. The window is the unit of reclamation
/// -- a whole system page is the smallest thing `mark_appendable` and
/// `protect_stable` can hand back -- so a counter never exceeds `map_align`,
/// and the width follows from that rather than being chosen.
///
/// Two bytes per window on the usual platforms. That is the entire memory cost
/// of knowing where a collection's garbage is: 2.7 MB for a 21 GB slab on
/// 16 KiB pages, 10.6 MB on 4 KiB ones. The alternative shapes -- an interval
/// set, a free-run list -- cost memory proportional to the number of *dead
/// documents*, which for 200-byte documents at that scale is gigabytes, and
/// would make `evict_doc` allocate after the write is already committed.
const WindowDead = if (pgr.map_align <= std.math.maxInt(u16)) u16 else u32;

/// A run of pages a collection's slab owns, plus where its garbage is.
///
/// This replaced a bare `pgr.Extent` because an extent can only be given back
/// whole, and a churning collection almost never empties one. A run is split
/// instead: the windows inside it with nothing live left go to the pager and
/// the run becomes two shorter ones. So the list is kept sorted by page number,
/// which makes `run_of` a binary search and the sortedness itself an assert --
/// allocation order stopped being meaningful once a run could be recycled to a
/// *lower* address than one already owned.
const SlabRun = struct {
    first: u32,
    pages: u32,
    /// Dead bytes per window, `dead[i]` covering
    /// `[window_first() + i*map_align, +map_align)`. `map_align` means the
    /// window holds nothing live and can be handed back.
    dead: []WindowDead,
    /// How many of those have reached `map_align`, so a reclamation scan can
    /// skip a run with nothing to give without touching its counters. Always
    /// zero in a run that survived a reclamation, because every full window is
    /// taken.
    full: u32,

    /// Windows wholly inside the pages `[first, first+pages)`. The bytes
    /// outside them -- below `window_first`, and the tail after the last whole
    /// window -- are real slab that documents do live in; their garbage is
    /// counted in `Collection.dead_unlocated` instead, because it can never be
    /// reclaimed on its own.
    fn window_count(first: u32, pages: u32) usize {
        const from = @as(u64, first) << pgr.page_shift;
        const to = from + (@as(u64, pages) << pgr.page_shift);
        const wf = std.mem.alignForward(u64, from, pgr.map_align);
        const we = std.mem.alignBackward(u64, to, pgr.map_align);
        return if (we > wf) @intCast((we - wf) / pgr.map_align) else 0;
    }

    fn start(self: SlabRun) u64 {
        return @as(u64, self.first) << pgr.page_shift;
    }

    /// The run's start, rounded up to `map_align`: the first offset that begins
    /// a whole window. `alloc_pages` works in 4 KiB pages, so a run need not
    /// start on a system page. Derived rather than stored, so it cannot
    /// disagree with `first`.
    fn window_first(self: SlabRun) u64 {
        return std.mem.alignForward(u64, self.start(), pgr.map_align);
    }

    fn end(self: SlabRun) u64 {
        return (@as(u64, self.first) + self.pages) << pgr.page_shift;
    }

    /// One past the last byte covered by a window counter.
    fn window_end(self: SlabRun) u64 {
        return self.window_first() + self.dead.len * pgr.map_align;
    }
};

/// Whether any pinned offset falls in `[from, to)`. Linear in the pinned list,
/// which is empty on every ordinary reclamation -- so this is a length check
/// unless a snapshot is open.
fn offset_in_range(pinned: []const u64, from: u64, to: u64) bool {
    for (pinned) |off| {
        if (off >= from and off < to) return true;
    }
    return false;
}

pub const Collection = struct {
    /// Persistent only in the explicit experimental materialization format.
    /// Rename and slab rebuild preserve it; dropping/recreating changes it.
    uuid: ?[16]u8 = null,
    /// Documents live as canonical BSON bytes in the data file, in extents this
    /// collection owns; the map holds each document's offset. Those are
    /// *absolute file offsets* now, which is what makes doc_bytes a single add
    /// rather than a binary search over segment starts -- and what removes the
    /// dangling-pointer hazard the old segment list had, since the mapping's
    /// base never moves.
    ///
    /// Removed documents leave garbage bytes until a rebuild rewrites them. A
    /// checkpoint must never renumber these offsets: every index leaf holds one
    /// (PLAN amendment A3).
    /// Live documents. The `_id_` index is the lookup now, so this is only a
    /// count -- kept because the compaction trigger and `collStats` want it and
    /// the tree cannot answer it in O(1).
    doc_count: u64,
    /// The data file this collection's documents live in.
    pager: *pgr.Pager,
    /// Page runs owned by this collection's slab, sorted by page number, each
    /// carrying the map of where its dead bytes are. See `SlabRun`.
    slab_runs: std.ArrayListUnmanaged(SlabRun),
    /// Absolute file offset of the next document write, and the end of the
    /// extent it falls in.
    slab_tail: u64,
    slab_end: u64,
    /// Slab this collection has consumed and not yet given back. `slab_tail`
    /// cannot answer that -- it is an absolute file offset, so it jumps forward
    /// whenever a fresh extent is taken.
    ///
    /// It used to mean "bytes ever appended since the last rebuild", which was
    /// the same thing while a rebuild was the only way to get slab back. Window
    /// reclamation subtracts from it, and that is what keeps
    /// `slab_used - live_bytes` equal to the garbage the collection still has
    /// -- with no new persistent field, since both halves are already in the
    /// catalog.
    slab_used: u64,
    /// This collection's outstanding page promise, for the document slab. Per
    /// collection because concurrent writers must not release each other's --
    /// see `pager.Reservation`.
    hold: pgr.Reservation,
    /// Of those bytes, the ones still reachable. `slab_used - live_bytes` is
    /// this collection's slab garbage, which only a rebuild reclaims. Kept per
    /// collection so dropping one can move the right amount from the engine's
    /// live total to its dead total.
    live_bytes: u64,
    /// Garbage this collection knows it has but cannot place in a window: the
    /// edges of a run that fall outside any whole window, and -- the larger
    /// share -- everything that died before the last restart, since the window
    /// map is not persisted.
    ///
    /// It exists to keep one identity exact:
    ///
    ///     sum of every window counter + dead_unlocated == slab_used - live_bytes
    ///
    /// Without it the two halves of the accounting would drift apart at every
    /// open, and there would be no assert that could tell drift from a lost
    /// update. What it costs is only that garbage from before a restart is not
    /// reclaimed window-wise; it still arms compaction like any other.
    dead_unlocated: u64,
    /// The other half of it: garbage that *is* in a window, i.e. the sum of
    /// every run's counters. Maintained rather than summed, so the identity
    /// above is an O(1) check on a path that runs in every build -- summing it
    /// walked every window of the slab, doubling the scan the reclamation was
    /// about to make anyway (1.38M counters at the 21 GB the gate targets).
    /// The scan cross-checks it while it is there.
    dead_located: u64,
    /// Windows whose counter has reached `map_align`, i.e. how much there is
    /// for the next checkpoint to give back.
    ///
    /// It exists so that a checkpoint costs nothing on a collection with
    /// nothing to reclaim. Scanning would otherwise be O(slab) per checkpoint
    /// whatever the workload -- and the workload this design is *known* not to
    /// help, small documents on large system pages, is exactly the one that
    /// would pay that for no return.
    full_windows: u32,
    /// Secondary indexes (persisted through the log). Heap-allocated, so an
    /// `*Index` handed out by `find_index` or `create_index` stays valid when
    /// a sibling index is dropped. Held by value, `orderedRemove` memmoved the
    /// whole ~5 KB struct and every live pointer into the list -- a query
    /// plan's `index` field, or a slice into an index's promoted-key buffer --
    /// silently aimed at a different index or past the end. Nothing exercised
    /// that concurrently yet; the mmap work makes it worse, since an Index
    /// will own a mapping.
    indexes: std.ArrayListUnmanaged(*index.Index),
    /// Guards this collection's docs/slab/indexes. Writers take it
    /// exclusive, readers shared; never held while taking the catalog lock,
    /// and never more than one collection lock at a time.
    lock: std.Io.RwLock = .init,
    /// The secondary index that rejected the most recent unique write
    /// (duplicate-key error path); per-collection so concurrent writers on
    /// other collections cannot clobber it mid-command.
    dup_index: ?[]const u8 = null,
    /// The implicit _id_ index: every document has an _id and it is not
    /// sparse, so entry count equals document count and a full scan of it
    /// cannot miss a document — which is what the sort planner's full-scan
    /// plan relies on. Kept out of `indexes` so the listing/drop commands
    /// and the log format are unchanged (it is rebuilt on open like
    /// everything else). `bson.encode_key` keys are canonical, so it also
    /// replaces the old serialization-guarded docs-map fast path for
    /// integer/string/etc. _id lookups.
    id_index: index.Index,
    /// Identity-and-layout token for open cursors. Drawn from
    /// `Engine.layout_epoch_seq`, so it is unique across the engine's life and
    /// bumped again by every rebuild.
    ///
    /// It answers two questions a cursor cannot answer any other way. A rebuild
    /// moves every document, so a saved slab offset (or a saved index anchor's
    /// offset) is stale -- and the keys surviving unchanged makes that *worse*,
    /// because a lookup then succeeds and quietly resolves to the wrong bytes.
    /// And a cursor holds namespace *strings*, not a `*Collection`, so a
    /// drop-and-recreate under the same name would otherwise be invisible to it;
    /// drawing from an engine-wide sequence rather than starting each collection
    /// at zero is what makes the recreated one compare unequal.
    layout_epoch: u64,

    fn init(gpa: std.mem.Allocator, pager: *pgr.Pager, layout_epoch: u64) !Collection {
        var self: Collection = .{
            .doc_count = 0,
            .pager = pager,
            .slab_runs = .empty,
            .slab_tail = 0,
            .slab_end = 0,
            .slab_used = 0,
            .live_bytes = 0,
            .dead_unlocated = 0,
            .dead_located = 0,
            .full_windows = 0,
            .hold = .{},
            .indexes = .empty,
            .id_index = undefined,
            .layout_epoch = layout_epoch,
        };
        const keys = [_]index.IndexKey{.{ .path = "_id" }};
        // unique: the tree, not the docs map, is what enforces _id uniqueness
        // now (PLAN A3/A4). It is keyed on bson.encode_key, which is canonical
        // where serialize_value is not, so int32 1 / int64 1 / double 1.0
        // collide as they do in MongoDB -- see the migration note in
        // apply_record.
        self.id_index = try index.Index.init(gpa, pager, "_id_", &keys, true, false, null);
        return self;
    }

    /// The secondary index with this name, or null. The single by-name
    /// lookup: index lifetime (who calls Index.deinit, and when) is decided
    /// here rather than at each caller.
    pub fn find_index(self: *Collection, name: []const u8) ?*index.Index {
        for (self.indexes.items) |ix| {
            if (std.mem.eql(u8, ix.name, name)) return ix;
        }
        return null;
    }

    /// Take ownership of a page run, keeping `slab_runs` sorted by page number.
    /// The only place a run enters the list, so the sort order and the window
    /// map are established together and cannot disagree.
    fn insert_run(self: *Collection, gpa: std.mem.Allocator, first: u32, pages: u32) !void {
        const dead = try gpa.alloc(WindowDead, SlabRun.window_count(first, pages));
        errdefer gpa.free(dead);
        @memset(dead, 0);
        const at = self.run_lower_bound(first);
        // A recycled run must not overlap one this collection already owns:
        // that would be the pager handing out pages twice, and the symptom
        // would be a document quietly overwritten rather than anything failing.
        if (at > 0) {
            const prev = self.slab_runs.items[at - 1];
            assert_msg(prev.first + prev.pages <= first, "a slab run overlaps the one below it");
        }
        if (at < self.slab_runs.items.len) {
            assert_msg(first + pages <= self.slab_runs.items[at].first, "a slab run overlaps the one above it");
        }
        try self.slab_runs.insert(gpa, at, .{
            .first = first,
            .pages = pages,
            .dead = dead,
            .full = 0,
        });
    }

    /// The first run at or past `page`. The one search over the sorted list:
    /// `run_of` adds a range test to it and `insert_run` uses it as the
    /// insertion point, so the ordering is interpreted in one place.
    ///
    /// Binary rather than linear, which matters at both ends: `mark_dead` runs
    /// once per evicted document, and `read_catalog` inserts every run of a
    /// fragmented collection at open.
    fn run_lower_bound(self: *const Collection, page: u32) usize {
        var lo: usize = 0;
        var hi: usize = self.slab_runs.items.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (self.slab_runs.items[mid].first < page) lo = mid + 1 else hi = mid;
        }
        return lo;
    }

    /// The run holding `off`, or null if no run does.
    fn run_of(self: *const Collection, off: u64) ?usize {
        const page: u32 = @intCast(off >> pgr.page_shift);
        // `lower_bound` lands on the run starting at `page` if there is one,
        // otherwise on the one after it -- so the candidate is that one or its
        // predecessor, and only the predecessor can contain an interior page.
        const at = self.run_lower_bound(page);
        if (at < self.slab_runs.items.len and self.slab_runs.items[at].first == page) return at;
        if (at == 0) return null;
        const prev = &self.slab_runs.items[at - 1];
        return if (page < prev.first + prev.pages) at - 1 else null;
    }

    /// Record that `[off, off+len)` of slab is garbage.
    ///
    /// Infallible, and that is the constraint the whole representation was
    /// chosen around: the two callers are `evict_doc`, which runs after the
    /// log record is already durable, and the appender's skip accounting. An
    /// allocation here would be a failure with nowhere to report it.
    ///
    /// Bytes that fall outside a whole window -- the head of a run before its
    /// first window boundary, and the tail after its last -- go to
    /// `dead_unlocated`. They are not lost, only unreclaimable on their own.
    fn mark_dead(self: *Collection, off: u64, len: u64) void {
        if (len == 0) return;
        const ri = self.run_of(off) orelse {
            assert_msg(false, "dead slab bytes fall outside every run the collection owns");
            unreachable;
        };
        const r = &self.slab_runs.items[ri];
        const stop = off + len;
        // A document is written inside one extent by construction
        // (`slab_reserve` never lets an append cross `slab_end`), so a dead
        // range that crosses a run boundary means an offset from a different
        // layout -- a stale index entry, which is the failure the layout epoch
        // exists to prevent.
        assert_msg(stop <= r.end(), "a dead slab range crosses the end of the run holding it");
        const window_first = r.window_first();
        var pos = off;
        if (pos < window_first) {
            const n = @min(stop, window_first) - pos;
            self.dead_unlocated += n;
            pos += n;
        }
        const win_end = r.window_end();
        while (pos < stop and pos < win_end) {
            const w: usize = @intCast((pos - window_first) / pgr.map_align);
            const w_end = window_first + (w + 1) * pgr.map_align;
            const n = @min(stop, w_end) - pos;
            // A window cannot hold more dead bytes than it has bytes. Tripping
            // this means the same range was marked twice -- a double eviction,
            // or a recycled offset marked against the previous owner's map.
            assert_msg(r.dead[w] + n <= pgr.map_align, "a slab window holds more dead bytes than it has");
            r.dead[w] += @intCast(n);
            if (r.dead[w] == pgr.map_align and n > 0) {
                // Just filled: `n > 0` and the bound above mean this cannot be
                // a window that was already full.
                r.full += 1;
                self.full_windows += 1;
            }
            self.dead_located += n;
            pos += n;
        }
        if (pos < stop) self.dead_unlocated += stop - pos;
    }

    /// Drop the window maps and the run list, and forget where the garbage was.
    /// The pages themselves are the caller's business -- a drop hands them to
    /// the pager, a rebuild has already done so.
    fn free_runs(self: *Collection, gpa: std.mem.Allocator) void {
        free_window_maps(gpa, self.slab_runs.items);
        self.slab_runs.clearRetainingCapacity();
        self.full_windows = 0;
        self.dead_located = 0;
    }

    /// Release the window map of every run in `runs`. The one place a map is
    /// freed, because there are four callers and missing one is a leak nothing
    /// would notice.
    fn free_window_maps(gpa: std.mem.Allocator, runs: []const SlabRun) void {
        for (runs) |r| gpa.free(r.dead);
    }

    /// One piece of a run that survives reclamation, with a window map of its
    /// own copied out of the original.
    ///
    /// Every kept piece gets a fresh array, including a run nothing was taken
    /// from. Moving the original array instead would save a copy and make the
    /// failure path have to know which arrays it still owns -- the version that
    /// tried it had a double free in the out-of-memory case, which is the one
    /// case nothing exercises.
    fn keep_piece(
        out: *std.ArrayListUnmanaged(SlabRun),
        gpa: std.mem.Allocator,
        r: SlabRun,
        p0: u32,
        p1: u32,
    ) !void {
        const piece: SlabRun = .{ .first = p0, .pages = p1 - p0, .dead = &.{}, .full = 0 };
        const count = SlabRun.window_count(p0, p1 - p0);
        const dead = try gpa.alloc(WindowDead, count);
        errdefer gpa.free(dead);
        // A piece boundary is either the run's own start/end or a window
        // boundary, so the piece's windows line up with a contiguous stretch of
        // the original's and the counters can be copied rather than rebuilt.
        const base: usize = @intCast((piece.window_first() - r.window_first()) / pgr.map_align);
        @memcpy(dead, r.dead[base..][0..count]);
        // `full` stays zero: every full window is taken, so what survives has
        // none. Asserted by the caller, which knows the whole run's count.
        try out.append(gpa, .{ .first = p0, .pages = p1 - p0, .dead = dead, .full = 0 });
    }

    /// Give back every window with nothing live left in it, splitting the runs
    /// around what is kept. Returns the bytes handed to the pager.
    ///
    /// Counting is the whole test: a window reaches `map_align` dead only once
    /// every document with a byte in it has been through `evict_doc`, which
    /// removes its index entries before marking it. So "no live bytes" and "no
    /// reference to these bytes" are the same statement, and nothing has to be
    /// scanned to establish it.
    ///
    /// Fallible, and arranged so a failure changes nothing: the replacement
    /// list is built whole before the old one is touched. The garbage simply
    /// stays and the next checkpoint tries again.
    fn reclaim_windows(self: *Collection, gpa: std.mem.Allocator, pinned: []const u64) !u64 {
        assert_msg(
            self.slab_used >= self.live_bytes,
            "a collection cannot hold more live bytes than it ever appended",
        );
        // The identity the window map rests on. O(1), because both halves are
        // maintained by `mark_dead`; the scan below cross-checks the located
        // half against the counters themselves.
        assert_msg(
            self.dead_located + self.dead_unlocated == self.slab_used - self.live_bytes,
            "the collection's placed and unplaced garbage must add up to its garbage",
        );
        var out: std.ArrayListUnmanaged(SlabRun) = .empty;
        errdefer {
            free_window_maps(gpa, out.items);
            out.deinit(gpa);
        }
        var give: std.ArrayListUnmanaged(pgr.Extent) = .empty;
        defer give.deinit(gpa);

        var freed: u64 = 0;
        var full_seen: u32 = 0;
        for (self.slab_runs.items) |r| {
            full_seen += r.full;
            // The common case, and what `full` is for: a run with nothing to
            // give is copied without its counters being looked at.
            if (r.full == 0) {
                try keep_piece(&out, gpa, r, r.first, r.first + r.pages);
                continue;
            }
            freed += try self.reclaim_run(gpa, r, &out, &give, pinned);
        }
        // `full_windows` is the gate that decides whether a collection is
        // scanned at all, so a drift low silently stops reclaiming it -- and the
        // symptom would be "the ratio did not move", which is the one conclusion
        // this milestone had to work hardest to tell apart from a real result.
        assert_msg(full_seen == self.full_windows, "the collection's full-window count disagrees with its runs");
        if (freed == 0) {
            free_window_maps(gpa, out.items);
            out.deinit(gpa);
            return 0;
        }

        // Past the last fallible step: swap the list in, then hand the pages
        // over. A `free_pages` that fails here leaks the run -- it is no longer
        // the collection's and not yet the pager's -- which costs space and
        // nothing else. The other order would leave the same pages owned twice.
        free_window_maps(gpa, self.slab_runs.items);
        self.slab_runs.deinit(gpa);
        self.slab_runs = out;
        // What survived, not zero: a window pinned by a live snapshot is still
        // full and the next checkpoint must still find it. Assuming none
        // survived is what would have broken the invariant this function opens
        // by asserting.
        var still_full: u32 = 0;
        for (self.slab_runs.items) |r| still_full += r.full;
        self.full_windows = still_full;
        for (give.items) |e| self.pager.free_pages(e.first, e.pages) catch {};
        assert_msg(self.slab_used >= self.live_bytes + freed, "reclaiming more slab than the collection has");
        self.slab_used -= freed;
        self.dead_located -= freed;
        return freed;
    }

    /// The full-window stretches of one run: `give` collects the extents handed
    /// back, `out` the pieces that survive around them. Returns the bytes freed.
    fn reclaim_run(
        self: *const Collection,
        gpa: std.mem.Allocator,
        r: SlabRun,
        out: *std.ArrayListUnmanaged(SlabRun),
        give: *std.ArrayListUnmanaged(pgr.Extent),
        pinned: []const u64,
    ) !u64 {
        const window_first = r.window_first();
        var freed: u64 = 0;
        var keep_from = r.first;
        var i: usize = 0;
        while (i < r.dead.len) {
            if (r.dead[i] != pgr.map_align) {
                i += 1;
                continue;
            }
            var j = i + 1;
            while (j < r.dead.len and r.dead[j] == pgr.map_align) j += 1;
            const from = window_first + i * pgr.map_align;
            const to = window_first + j * pgr.map_align;
            // The appender's own extent is off limits, and not by filtering:
            // bytes above the cursor have never been written, so no window
            // covering them can have reached `map_align` dead. Tripping this
            // means a range was marked dead twice.
            assert_msg(
                to <= self.slab_tail or from >= self.slab_end,
                "reclaiming a slab window the append cursor is still walking",
            );
            // A window holding a version some snapshot still reads stays, even
            // though every byte in it is dead by the accounting: "dead" means
            // unreachable from the `_id` index, and a snapshot reaches past it.
            if (offset_in_range(pinned, from, to)) {
                i = j;
                continue;
            }
            const p_from: u32 = @intCast(from >> pgr.page_shift);
            const p_to: u32 = @intCast(to >> pgr.page_shift);
            if (p_from > keep_from) try keep_piece(out, gpa, r, keep_from, p_from);
            try give.append(gpa, .{ .first = p_from, .pages = p_to - p_from });
            freed += to - from;
            keep_from = p_to;
            i = j;
        }
        if (keep_from < r.first + r.pages) try keep_piece(out, gpa, r, keep_from, r.first + r.pages);
        return freed;
    }

    /// Append `bytes` to the slab, returning its flat offset. The last
    /// segment holds up to `slab_segment_size`; a full one starts the next.
    /// Make room for a document of `len` bytes, so the append that follows
    /// cannot fail.
    ///
    /// Separated from the append because the append runs *after* the log
    /// record is durable, where failure has nowhere to go: the write is already
    /// committed and reporting an error for it would be a lie the next open
    /// contradicts. Reserving first keeps the fallible half before the log.
    ///
    /// Returns the slab bytes it wrote off along the way, for the caller to
    /// charge to the engine's dead total. See `note_skip`.
    fn slab_reserve(self: *Collection, gpa: std.mem.Allocator, len: usize) !u64 {
        return self.slab_reserve_preferred(gpa, len, null);
    }

    fn slab_reserve_preferred(
        self: *Collection,
        gpa: std.mem.Allocator,
        len: usize,
        preferred_pages: ?u32,
    ) !u64 {
        // A checkpoint can land in the middle of an extent, which freezes the
        // page the tail points into. Appending there would store inside the
        // durable image, so abandon the rest of the extent and start a fresh
        // one. The waste is bounded by one extent per collection per checkpoint.
        //
        // `is_unpublished_at` rather than a comparison against the stable mark:
        // an extent recycled off the free list starts *below* the mark and is
        // still writable. Asking the mark meant every recycled extent was thrown
        // away after one document, so churn never reused anything.
        //
        // Room is checked from the *rounded-up* cursor rather than the cursor
        // itself, so the round-up `slab_append` may have to do is guaranteed to
        // fit. Without that the append's own re-check could discover it needs a
        // fresh extent, which is fallible, after the log record is already
        // durable. Costs under one system page per extent.
        if (self.pager.is_unpublished_at(self.slab_tail) and self.appendable_end(len)) return 0;
        // The page holding the tail is frozen, but the *rest* of the extent is
        // not: nothing above the live cursor is referenced by the image or by an
        // index. So skip to the next system page and keep the extent, instead of
        // throwing away what is left of 8 MiB.
        //
        // This is what the plan called for ("append cursors are rounded up to the
        // system page size at each checkpoint") and it matters more than it
        // sounds: abandoning the extent costs ~8 MiB per collection per
        // checkpoint, and a pure-insert workload generates no garbage, so
        // compaction never fires and nothing ever gives it back. Measured at 40
        // collections: the data file reached 11.8x the live data and grew by
        // ~335 MB per checkpoint, heading for DatabaseTooLarge at around 6 GB of
        // real data.
        if (self.appendable_end(len)) {
            const resumed = std.mem.alignForward(u64, self.slab_tail, pgr.map_align);
            const skipped = self.note_skip(resumed - self.slab_tail);
            self.pager.mark_appendable(resumed, self.slab_end);
            self.slab_tail = resumed;
            return skipped;
        }
        return self.slab_reserve_extent(gpa, len, preferred_pages);
    }

    fn slab_reserve_extent(
        self: *Collection,
        gpa: std.mem.Allocator,
        len: usize,
        preferred_pages: ?u32,
    ) !u64 {
        // Nothing will ever be written between the cursor and the end of the
        // extent this collection is walking away from -- the extent stays
        // allocated to it and every byte above the cursor is unreachable. That
        // is garbage, in the whole 8 MiB, and the reservation is the only place
        // that knows about it.
        assert_msg(self.slab_tail <= self.slab_end, "the slab cursor is past the end of its extent");
        // Measured now, charged only once the new extent is ours. Everything between
        // here and the cursor move can fail -- the reservation with `NoSpaceLeft`
        // on a full disk, `insert_run` with `OutOfMemory` -- and a failure leaves the
        // cursor where it was, so the next write walks away from the same tail
        // again. Charging first made that a double charge, and the second one
        // tripped `mark_dead`'s window assert: the first write to a full disk was
        // refused cleanly and the second killed the server.
        const abandoned = self.slab_end - self.slab_tail;
        // A document larger than the standard extent gets one of its own; BSON
        // reaches 16 MB and the standard extent is 8 MiB.
        const want_pages: u32 = @max(
            preferred_pages orelse self.next_extent_pages(),
            pgr.pages_for(len),
        );
        try self.pager.reserve_pages(&self.hold, want_pages);
        // Off the free list first, or window reclamation is decorative: the
        // pages come back, nothing asks for them in a shape they arrive in, and
        // the file grows by the whole write volume anyway. A floor of 1 MiB,
        // because a shorter extent is exhausted after a handful of documents
        // and every exhaustion abandons what is left of it -- and because the
        // floor is what makes trimming a larger run harmless.
        const min_pages: u32 = @min(want_pages, @max(pgr.pages_for(len), slab_run_min_pages));
        const run = self.pager.alloc_slab_run(&self.hold, min_pages, want_pages) orelse pgr.Extent{
            .first = self.pager.alloc_pages_assume_reserved(&self.hold, want_pages),
            .pages = want_pages,
        };
        self.insert_run(gpa, run.first, run.pages) catch |err| {
            self.pager.free_pages(run.first, run.pages) catch {};
            return err;
        };
        // Against the old run, which `insert_run` left alone: runs are
        // independent, each with its own window map, so charging after the new
        // one is in the list changes nothing about where the dead bytes land.
        const skipped = self.note_skip(abandoned);
        self.slab_tail = @as(u64, run.first) << pgr.page_shift;
        self.slab_end = self.slab_tail + (@as(u64, run.pages) << pgr.page_shift);
        return skipped;
    }

    /// Count `bytes` of slab that no document will ever occupy, and hand the
    /// same number back so the caller can charge the engine's dead total.
    ///
    /// The appender skips slab in two places -- rounding the cursor up to a
    /// system page after a checkpoint froze the page it pointed into, and
    /// abandoning the tail of an extent that no longer has room. Neither used to
    /// be counted anywhere: not in `slab_used`, which only ever grew by a
    /// document's length, and so not in the engine's `dead_bytes` either. It is
    /// garbage all the same -- only a rebuild gets it back -- and it was
    /// invisible to the trigger that decides whether a rebuild is worth doing.
    ///
    /// Two collections churning against a checkpoint every 32 MiB skip up to a
    /// system page each per checkpoint, and an abandoned extent tail can be
    /// most of 8 MiB. Counted here, that garbage arms compaction like any other.
    ///
    /// Skipped slab always starts at the cursor -- all three callers write off
    /// the bytes in front of it and then move it -- so this is also where the
    /// window map learns about it. That matters more for the abandoned tail
    /// than for the round-up: most of 8 MiB of a run is whole windows, dead on
    /// arrival, and reclaiming them is free.
    fn note_skip(self: *Collection, bytes: u64) u64 {
        self.slab_used += bytes;
        self.mark_dead(self.slab_tail, bytes);
        return bytes;
    }

    /// Pages to ask for when this collection needs another slab extent: as many
    /// as it has already used, rounded up to a power of two, between the first
    /// extent's size and the standard one. Derived from `slab_used` rather than
    /// kept, so it needs no persisting and a reopened collection finds its own
    /// size again.
    fn next_extent_pages(self: *const Collection) u32 {
        const used_pages = std.math.divCeil(u64, self.slab_used, pgr.page_size) catch unreachable;
        const doubled = std.math.ceilPowerOfTwoAssert(u64, @max(used_pages, slab_extent_first_pages));
        return @intCast(@min(doubled, slab_extent_pages));
    }

    /// Whether a document of `len` bytes fits in this extent even if the cursor
    /// first has to be rounded up to a system page. The reservation and the
    /// append both ask this, so they agree on what "there is room" means.
    fn appendable_end(self: *const Collection, len: usize) bool {
        return std.mem.alignForward(u64, self.slab_tail, pgr.map_align) + len <= self.slab_end;
    }

    /// Where a document landed, and what the landing cost besides its own
    /// length. `skipped` is `note_skip`'s tally for this append.
    const Appended = struct { off: u64, skipped: u64 };

    /// Copy `bytes` into the slab and return its absolute file offset.
    /// Infallible: slab_reserve must have run for at least this many bytes.
    fn slab_append(self: *Collection, bytes: []const u8, trailer: [doc_trailer_len]u8) Appended {
        // The cursor was checked in `slab_reserve`, but a checkpoint can have
        // published since -- the reservation runs before the log append and this
        // runs after it, with an fsync in between. `publish` clears the whole
        // unpublished set, so a cursor that was writable then can be inside the
        // frozen image now, and the copy below would store into it: a bus error
        // where the protection is compiled in, and a silent overwrite of durable
        // data in ReleaseFast, where it is not.
        //
        // Re-arming is infallible because `slab_reserve` measured its room from
        // the rounded-up cursor. The pager's append lock holds off the next
        // publish for the rest of this function, so the answer stays true.
        self.pager.lock_append();
        defer self.pager.unlock_append();
        var skipped: u64 = 0;
        if (!self.pager.is_unpublished_at(self.slab_tail)) {
            const resumed = std.mem.alignForward(u64, self.slab_tail, pgr.map_align);
            skipped = self.note_skip(resumed - self.slab_tail);
            self.pager.mark_appendable(resumed, self.slab_end);
            self.slab_tail = resumed;
        }
        const len = record_len(bytes.len);
        assert_msg(
            self.slab_tail + len <= self.slab_end,
            "document append overran the slab reservation",
        );
        const off = self.slab_tail;
        self.pager.store(off, bytes);
        self.pager.store(off + bytes.len, &trailer);
        self.slab_tail += len;
        self.slab_used += len;
        // Here rather than at the call site: a rebuild appends through this same
        // path, and its copies are live by definition.
        self.live_bytes += len;
        return .{ .off = off, .skipped = skipped };
    }

    /// The canonical bytes of the document stored at `off` — a slice into a
    /// segment, stable until the collection is freed or rebuilt — after its
    /// trailer has been checked. `DocumentCorrupt` is answered to the client as
    /// DataCorruptionDetected; the server and the rest of the data stay up.
    pub fn doc_bytes(self: *const Collection, off: u64) error{DocumentCorrupt}![]const u8 {
        return doc_checked_in(self.pager, off);
    }

    /// Unchecked, for paths that cannot fail -- the post-WAL eviction, the
    /// rebuild's copy -- and for size accounting. Never for a client's answer.
    pub fn doc_bytes_raw(self: *const Collection, off: u64) []const u8 {
        return doc_bytes_in(self.pager, off);
    }

    /// Remove and free the index with this name. Returns whether it existed.
    /// `orderedRemove` now moves 8-byte pointers rather than whole Index
    /// structs, so the surviving indexes do not move and pointers to them stay
    /// valid; only the removed one dies, here.
    fn remove_index(self: *Collection, gpa: std.mem.Allocator, name: []const u8) bool {
        for (self.indexes.items, 0..) |ix, i| {
            if (std.mem.eql(u8, ix.name, name)) {
                _ = self.indexes.orderedRemove(i);
                ix.deinit(gpa);
                gpa.destroy(ix);
                return true;
            }
        }
        return false;
    }
};

pub const Db = struct {
    /// Collections are heap-allocated so their addresses are stable while a
    /// command holds a collection lock — the map may reallocate under the
    /// catalog lock, but the pointers it holds do not move.
    collections: std.StringHashMapUnmanaged(*Collection),
};

pub const Engine = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    // Legacy whole-engine lock, used by the unit tests' explicit
    // lock()/lock_read() calls. The server uses the finer-grained locks
    // below: catalog (maps), per-collection (docs/slab/indexes), and
    // log_lock (append + commit).
    rwlock: std.Io.RwLock,
    /// Guards the dbs/collections maps. Commands hold it shared for their
    /// whole duration so a concurrent DDL cannot mutate the maps under
    /// them; DDL takes it exclusive.
    catalog_lock: std.Io.RwLock = .init,
    /// Whether `catalog_lock` is held *exclusively* right now, so a path that
    /// mutates the maps can assert it rather than trust its callers.
    ///
    /// `std.Io.RwLock` cannot be asked what it is holding, and the question is
    /// worth asking: `drop_collection` frees a `*Collection` other fibers may
    /// be reading, and it takes no lock of its own because every caller was
    /// *written* to hold the catalog exclusive. One of them did not
    /// (`apply_pending_write`, the `$out`/`$merge` epilogue), and nothing said
    /// so for five milestones -- it took a legacy engine-wide lock that no
    /// other production path takes, so it excluded nobody. A comment is what
    /// failed here; this is the same claim in a form that fails loudly.
    ///
    /// Written only under the lock it describes, so a stale `true` cannot be
    /// observed: the store to `false` happens before the unlock.
    catalog_exclusive: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// The retryable statement the write in flight belongs to, or null.
    ///
    /// Ambient rather than a parameter, and the reason is where the two facts
    /// live: the statement id belongs to the *command* layer, which loops over
    /// a batch, and `log_append` is four calls deep inside the engine's write
    /// path. Threading it through `upsert`, `remove`, `replace`,
    /// `update_in_place` and their callers would put a parameter nothing else
    /// reads on a dozen signatures.
    ///
    /// Safe as ambient state for the same reason `last_write_seq` is: a write
    /// command holds its collection lock exclusively for its whole duration, so
    /// there is exactly one write in flight per collection and the key is set
    /// immediately before the write it describes. `Command.claim_stmt` is the
    /// only setter and it clears on the way out, so a write outside a retryable
    /// statement cannot inherit the last one's key.
    stmt_key: ?storage.StmtKey = null,
    /// This engine has exactly one fiber and no server in front of it, so the
    /// maps cannot be read while they are being mutated and the assertions
    /// above are satisfied without a lock.
    ///
    /// Only the unit tests set it, through `open_single_fiber`, and it is a
    /// declaration rather than an exemption: they build a bare `Engine` and
    /// insert into it directly, which is a legitimate way to test the storage
    /// layer and not a path that forgot to lock. The alternative was to weaken
    /// the assertions until every test satisfied them, which would have meant
    /// removing the only check that catches the bug they exist for.
    single_fiber: bool = false,
    /// Serializes log appends, seals and the commit sync.
    log_lock: std.Io.Mutex = .init,
    /// Serializes commit decisions; the group-commit leader holds it while
    /// sealing and syncing.
    commit_lock: std.Io.Mutex = .init,
    /// Sequence number covered by the last completed commit. A seq rather
    /// than a file position: an append leaves its bytes in the log's open
    /// block without moving end_pos, so a position comparison would call
    /// buffered-but-unwritten records durable.
    committed_seq: u64 = 0,
    /// Writers increment before appending and decrement after; the commit
    /// leader waits for this to reach zero so its seal covers every append
    /// in flight, coalescing many writers' fsyncs into one.
    pending_appends: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    committing: bool = false,
    commit_done: std.Io.Condition = std.Io.Condition.init,
    /// Set when the garbage ratio crosses the compaction threshold; the
    /// write command's epilogue runs compact after releasing its locks.
    /// Atomic because it is set under a *collection* lock (see `note_compact`)
    /// but read by the epilogue holding no lock at all.
    compact_pending: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// A drop freed enough pages to be worth handing back now (`free_collection`).
    reclaim_pending: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// Set while a compaction runs, so only one runs at a time. Compactions
    /// share one tmp path and each ends in a rename onto the log, so two at
    /// once would publish one compaction's half-written file as the database.
    ///
    /// A loser here *skips*, where a loser on `checkpoint_lock` waits, and the
    /// difference is what the caller is owed. A compaction is idempotent and
    /// its garbage keeps, so the winner's pass covers the loser's reason for
    /// asking. A checkpoint is a postcondition its caller depends on -- most of
    /// all `compact`, which needs reclamation to have run before it copies --
    /// so skipping one would silently break that.
    compacting: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// Collections rewritten by a rebuild since the process started, and slab
    /// handed back by window reclamation. Reported by `serverStatus`, because
    /// "the ratio improved" and "the ratio improved because reclamation worked
    /// rather than because a rebuild ran" are different results and no ratio
    /// distinguishes them. Both under `counter_lock`.
    ///
    /// On the engine rather than per collection, which is how they are read and
    /// also the only place they can be honest: a dropped collection's share of
    /// a life-of-the-process total must not vanish with it.
    compactions: u64 = 0,
    reclaimed_bytes: u64 = 0,
    log: storage.Log,
    /// The data file: documents live here, and the B+tree arenas follow.
    ///
    /// Heap-allocated because `open` builds an Engine on the stack and returns
    /// it by value: every Collection holds a `*Pager`, and those were taken
    /// during replay, before the move. They all dangled -- which surfaced as a
    /// corrupt docs hashmap on the *second* engine in a test, not as anything
    /// resembling its cause.
    pager: *pgr.Pager,
    dbs: std.StringHashMapUnmanaged(Db),
    seq: u64,
    /// Floor for the compaction trigger. The real trigger also scales with
    /// the live data size — see `note_compact`.
    compact_threshold: u64,
    /// Documents currently resident across every collection, and documents
    /// superseded or deleted since the last compaction. Their ratio is the
    /// share of the log that is garbage, which is what decides whether a
    /// rewrite is worth doing — see `note_compact`.
    live_docs: u64 = 0,
    dead_docs: u64 = 0,
    /// Hands out `Collection.layout_epoch` values. Monotonic and never reset, so
    /// no two collection instances -- including a drop followed by a recreate
    /// under the same name -- ever share one.
    layout_epoch_seq: u64 = 0,
    /// Open cursors. Lives on the engine rather than the server because the C
    /// API seam (PLAN D1) lists cursor iteration, and because the unit tests
    /// build an Engine with no server at all. Its mutex is a leaf: see
    /// `cursor.Store`.
    cursors: cursor.Store,
    /// Retryable-write session state: what a `(lsid, txnNumber, stmtId)` did
    /// last time, so the same key arriving twice writes once.
    ///
    /// Beside `cursors` and for the same reasons -- the unit tests build an
    /// Engine with no server at all, and the C API seam owns neither. Its mutex
    /// is a leaf and is taken before any catalog or collection lock, never
    /// after: see `session.Table`.
    sessions: session.Table,
    /// Operations in flight, so `currentOp` can name one and `killOp` can ask
    /// it to stop. Beside `cursors` and `sessions` for the same three reasons:
    /// its mutex is a leaf, the unit tests build an Engine with no server, and
    /// the C API seam owns neither.
    ops: op.Registry,
    /// The cluster clock: what `operationTime` and `$clusterTime` report.
    ///
    /// Advanced by `log_append` and by nothing else, which is measured rather
    /// than simplified -- a real replica set's clock stands still while it is
    /// idle. Its mutex is a leaf and is taken inside `log_lock`, never the
    /// other way round.
    clock: clock.Clock = .{},
    /// The change feed. Engine-wide rather than per collection: a client-level
    /// `watch()` sees every namespace, and merging N rings in order at read
    /// time would be strictly more work than filtering one.
    ///
    /// Published to by the write functions below rather than by the command
    /// handlers, which is what makes the TTL sweeper -- and `$out`, and a
    /// transaction's commit -- publish for free. A path that writes without
    /// publishing is an event that silently never happened, and those paths are
    /// not all in the handlers (`docs/M5_CHANGE_STREAMS_DESIGN_REVIEW.md` §5).
    feed: feed_mod.Feed = undefined,
    /// The sequence of the most recent write this engine published, which is
    /// the same counter the change feed stamps events with -- deliberately one
    /// number rather than two that would have to be proved equal at every
    /// write. It is what a snapshot will be taken *at*, and what a version in
    /// the index designed in `docs/M4_5_MVCC_DESIGN_REVIEW.md` is keyed by.
    ///
    /// Zero until the first write, which is the seq a reader gets for "before
    /// anything happened".
    last_write_seq: u64 = 0,
    /// Slab offsets a live snapshot may still be sent to, for the duration of one
    /// reclamation pass. Empty otherwise, which is why a window check is a
    /// comparison against nothing on the ordinary path.
    pinned_offsets: []const u64 = &.{},
    /// Which version of a document a snapshot should read. Filled by the write
    /// paths below and read by nothing yet: slice 2 of
    /// `docs/M4_5_MVCC_DESIGN_REVIEW.md`, deliberately additive.
    doc_versions: versions_mod.Index = undefined,
    /// Who may connect. Durable through its own log record, like the session
    /// table and for the same reason: a log-only record would be lost at a
    /// checkpoint, and a credential that vanishes on a restart locks everyone
    /// out.
    users: auth_mod.Table = undefined,
    /// Keys the salt `saslStart` answers for a user that does not exist, so it
    /// is stable per name, as a real user's is, and no outsider can compute it.
    decoy_key: [32]u8 = @splat(0),
    /// Loading must never create a new identity or append a WAL record.
    restoring: bool = true,
    replaying_outcome: bool = false,
    applied: repl_journal.Anchor = .{},
    recovery_context: ?*repl_recovery.Context = null,
    catalog_read_version: u32 = 0,
    replication_fenced: bool = false,
    /// Cluster mode: the leader's outcome for the write command holding
    /// `cluster_gate`. While armed, `log_append` records resolved operations
    /// instead of WAL records; the cluster journals them at the command's end.
    capture: ?*repl_capture.Capture = null,
    /// Cluster mode: serializes every mutation so the journal is a total order,
    /// and keeps a checkpoint from describing effects not yet journaled. Taken
    /// before checkpoint_lock and catalog_lock (docs/P4_CLUSTER_DESIGN_REVIEW.md §3).
    cluster_gate: std.Io.Mutex = .init,
    /// Cluster mode: the write sequence at the set's commit point while this
    /// member holds applied writes the set has not committed, 0 otherwise.
    /// Version history at and above it is kept, so a `majority` read can be
    /// served as of the commit point (docs/P4_CLUSTER_DESIGN_REVIEW.md §5).
    majority_floor: atomic.Value(u64) = .init(0),
    /// The same question in bytes, about the *data file* rather than the log.
    /// Once a checkpoint truncates the log, the log no longer holds the garbage
    /// -- the doc slab does, and only a rebuild reclaims it. These are what
    /// `note_compact` gates on; counting documents would let one collection of
    /// 16 KiB documents and one of 40 B documents look identical.
    live_bytes: u64 = 0,
    dead_bytes: u64 = 0,
    /// Guards the four counters above -- `live_docs`, `dead_docs`,
    /// `live_bytes`, `dead_bytes` -- and nothing else.
    ///
    /// They are the only engine-wide mutable state a writer touches while
    /// holding nothing but its own collection's lock, so two writers on
    /// different collections reach them with no lock in common. The lost update
    /// that allows is the smaller half of the problem. The larger half is that a
    /// reader had no way to see them consistently with the per-collection totals
    /// they are supposed to equal: `checkpoint` reads each collection's counters
    /// under that collection's lock -- which orders it against that
    /// collection's writer -- and then read these with no lock at all, so it
    /// could see a total that predated a write it had just serialized. Its own
    /// assertion then aborted the server, correctly, about a database that was
    /// consistent.
    ///
    /// A leaf: nothing else is taken while it is held, and it is never held
    /// across an append, an fsync, or an allocation.
    counter_lock: std.Io.Mutex = .init,
    /// One checkpoint at a time.
    ///
    /// Two can be in flight without it -- a writer's epilogue claims the
    /// pending flag while another writer's epilogue is inside `compact`, which
    /// checkpoints of its own. The publish itself was always safe, because it
    /// runs under `log_lock`; what is not is the phase in front of it, which is
    /// new. `reclaim_slabs` frees pages under a collection's lock, and the
    /// other checkpoint's `write_catalog` may already have serialized that
    /// collection's runs. It then publishes a catalog claiming pages that are
    /// on the free list, and two generations later they are handed out and
    /// written over -- so the crash that falls back to that generation reads a
    /// document that is no longer there. The `seq` retry cannot see it, because
    /// neither a reclamation nor a rebuild appends a log record.
    ///
    /// The argument is by construction; no test reproduces the interleaving.
    /// What would catch it is the ownership assertion in `write_catalog`, which
    /// is armed in test and Debug builds and is proven to fire.
    ///
    /// Taken before `catalog_lock`, so the order is checkpoint -> catalog ->
    /// collection, the same descent everything else makes.
    checkpoint_lock: std.Io.Mutex = .init,
    /// Serialize wire user-management authorization, snapshot and replacement.
    /// Taken before checkpoint_lock; checkpoint never takes this mutex.
    user_command_lock: std.Io.Mutex = .init,
    /// The checkpoint's own page promise, for the catalog and free-list pages it
    /// writes. Separate from any collection's for the same reason those are
    /// separate from each other.
    hold: pgr.Reservation = .{},
    /// Set when the log has grown enough since the last checkpoint to be worth
    /// reclaiming. Read by the write epilogue and the TTL monitor, both of which
    /// run without holding a collection lock.
    checkpoint_pending: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// Log bytes that trigger a checkpoint. Distinct from the compaction
    /// threshold: compaction is about the *garbage share* of the data, a
    /// checkpoint is about how much replay an open would otherwise have to do.
    checkpoint_threshold: u64 = 32 * 1024 * 1024,
    /// Whether replay must maintain index entries as it goes.
    ///
    /// A full replay does not: it puts documents in place and lets
    /// `build_all_indexes` bulk-pack every index afterwards, which is O(n log n)
    /// once instead of per record. After a checkpoint that is wrong -- the
    /// indexes arrive already populated, `rebuild_index` skips a non-empty one by
    /// design, and the records replayed on top would be invisible to every
    /// index. The symptom was a document present in the collection and missing
    /// from `_id_`, which after the hashmap goes away means simply missing.
    replay_maintains_indexes: bool = false,
    /// Set to the failing index's own stable name when an upsert is
    /// rejected by a unique secondary index (error.DuplicateKeyIndex). The
    /// command reads it while still holding the write lock.
    dup_index: ?[]const u8 = null,

    /// The registry an embedded caller gets without configuring anything; the
    /// CLI replaces it through `reconfigure_cursors`.
    fn default_cursor_store(gpa: std.mem.Allocator, io: std.Io) !cursor.Store {
        return cursor.Store.init(gpa, io, cursor.default_capacity, cursor.default_idle_timeout_ms);
    }

    pub fn open(gpa: std.mem.Allocator, io: std.Io, path: []const u8) !Engine {
        return open_internal(gpa, io, path, null, null);
    }

    /// Experimental identity foundation, not a follower-ready Engine or server mode.
    /// The CLI/C API continue to use `open` and the legacy standalone format.
    pub fn open_materialized(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: materialization.Identity,
    ) !Engine {
        return open_internal(gpa, io, path, identity, null);
    }

    /// Experimental, single-owner startup recovery. The ledger must be opened
    /// first and remain unchanged until this returns. No live writes are enabled.
    pub fn open_recovery(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: materialization.Identity,
        ledger: *repl_ledger.Ledger,
    ) !Engine {
        return open_recovery_options(gpa, io, path, identity, ledger, .{});
    }

    pub fn open_recovery_options(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: materialization.Identity,
        ledger: *repl_ledger.Ledger,
        options: repl_recovery.Options,
    ) !Engine {
        var recovery = try repl_recovery.Context.init(gpa, ledger, identity, options);
        defer recovery.deinit(gpa);
        return open_internal(gpa, io, path, identity, &recovery);
    }

    /// A cluster member's open: the caller keeps `recovery` after this returns,
    /// for the redo records of every outcome the running member journals.
    pub fn open_cluster(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: materialization.Identity,
        recovery: *repl_recovery.Context,
    ) !Engine {
        return open_internal(gpa, io, path, identity, recovery);
    }

    fn open_internal(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: ?materialization.Identity,
        recovery: ?*repl_recovery.Context,
    ) !Engine {
        var log = if (recovery != null and recovery.?.options.snapshot_builder)
            try storage.Log.create_snapshot_builder(gpa, io, path, identity.?)
        else if (recovery != null)
            try storage.Log.open_recovery(gpa, io, path, identity.?)
        else if (identity) |value|
            try storage.Log.open_materialized(gpa, io, path, value)
        else
            try storage.Log.open(gpa, io, path);
        var log_owned = true;
        errdefer if (log_owned) log.close();

        // The data file sits beside the log and is *kept*: a valid watermark in
        // it means most of the log never has to be replayed.
        const data_path = try std.fmt.allocPrint(gpa, "{s}.data", .{log.path});
        defer gpa.free(data_path);

        const pager_box = try gpa.create(pgr.Pager);
        errdefer gpa.destroy(pager_box);
        if (identity != null) try validate_materialized_data(io, data_path, log.header_created);
        pager_box.* = try pgr.Pager.open(gpa, io, data_path, .{
            .uuid = if (identity) |value| std.mem.readInt(u128, &value.generation, .little) else 0,
        });
        var initializing = true;
        errdefer if (initializing) pager_box.deinit();
        var cursors = try default_cursor_store(gpa, io);
        errdefer if (initializing) cursors.deinit();
        var operations = try op.Registry.init(gpa, io, op.default_capacity);
        errdefer if (initializing) operations.deinit();

        // **Everything below builds the maps holding no lock, and that is
        // correct rather than sloppy**: `engine` is a local and nothing else can
        // reach it until this function returns it. Reading the catalog out of
        // the data file creates collections, and so does replay. Declaring "no
        // one to exclude" to the catalog assertions is better than exempting
        // the two paths from them -- it is the same claim `single_fiber` makes,
        // and it is true for exactly as long as this call.
        var engine = Engine{
            .catalog_exclusive = std.atomic.Value(bool).init(true),
            .gpa = gpa,
            .io = io,
            .recovery_context = recovery,
            .rwlock = .init,
            .log = log,
            .pager = pager_box,
            .dbs = .empty,
            .seq = 0,
            .compact_threshold = 16 * 1024 * 1024,
            .cursors = cursors,
            .ops = operations,
            .sessions = session.Table.init(
                gpa,
                if (recovery) |ctx| ctx.options.session_capacity else session.default_capacity,
                if (recovery) |ctx|
                    ctx.options.session_budget_bytes
                else
                    session.default_budget_bytes,
            ),
            // The generation is drawn once per open and stamped into every
            // resume token, so a token from a previous run is recognisably not
            // resumable rather than accidentally valid: the feed's seq space
            // restarts at 1 here, and without a generation a stale token would
            // name a real position in a feed that never held its event.
            .doc_versions = versions_mod.Index.init(gpa),
            .users = auth_mod.Table.init(gpa),
            .decoy_key = blk: {
                var key: [32]u8 = undefined;
                io.random(&key);
                break :blk key;
            },
            .feed = feed_mod.Feed.init(gpa, blk: {
                var bytes: [4]u8 = undefined;
                io.random(&bytes);
                break :blk std.mem.readInt(u32, &bytes, .big);
            }),
        };
        initializing = false;
        log_owned = false;
        errdefer {
            engine.discard_catalog_allocations();
            engine.users.deinit();
            engine.doc_versions.deinit();
            engine.feed.deinit();
            engine.cursors.deinit();
            engine.ops.deinit();
            engine.sessions.deinit();
            engine.pager.deinit();
            engine.dbs.deinit(gpa);
            engine.log.close();
        }

        // A checkpoint, if the data file has one, decides where replay starts.
        // Nothing below the watermark needs re-applying: the data file already
        // holds its effect.
        var replay_from: u64 = 0;
        if (engine.pager.loaded.generation != 0) {
            if (engine.log.snapshot_builder) return error.SnapshotTargetNotEmpty;
            // **Refused, not replayed around.** Every checkpoint truncates the
            // log, so the log holds only what came after this image: replaying
            // it "in full" opened a database holding the last few writes, and
            // the next two checkpoints overwrote the image that held the rest.
            // Refusing leaves the file intact for a repair or a restore, which
            // is the only way back from damage this deep (ground rule 4 covers
            // damage the database can recover from itself).
            engine.read_catalog() catch |err| {
                std.log.warn(
                    "the data file's checkpoint catalog is unreadable ({s}); the log " ++
                        "holds only what came after it, so opening would lose the rest. " ++
                        "Restore from a backup, or keep the files for repair.",
                    .{@errorName(err)},
                );
                return err;
            };
            // An empty collection catalog may still hold users and sessions.
            // Its watermark must seed the sequence just like a populated one.
            {
                replay_from = engine.pager.loaded.seq;
                engine.replay_maintains_indexes = true;
                engine.seq = replay_from;
                engine.committed_seq = replay_from;
                engine.live_docs = engine.pager.loaded.live_docs;
                // `dead_bytes` is *not* restored from the watermark. It is
                // derived, not stored: `read_catalog` has already summed
                // `slab_used - live_bytes` over the collections the catalog
                // still lists. The watermark's copy is a hint for anything
                // inspecting the header without parsing the catalog, and it
                // would be wrong here in one specific way -- a collection
                // dropped after the last checkpoint takes its garbage with it,
                // and the hint would keep charging the engine for it.
            }
        }

        if (recovery) |context| {
            try context.restore_base(&engine);
            replay_from = @max(replay_from, engine.seq);
            try context.validate_applied(engine.applied);
            context.watermark_seq = replay_from;
            engine.replay_maintains_indexes = true;
            if (!engine.log.snapshot_builder) {
                try engine.log.replay_recovery(
                    &engine,
                    apply_record,
                    repl_recovery.Context.replay,
                    replay_from,
                );
            }
            try context.finish(&engine);
            engine.recovery_context = null;
        } else try engine.log.replay(&engine, apply_record, replay_from);
        // Replay registers empty indexes; build them from the live docs
        // once replay completes (order-independent). A checkpointed open finds
        // them already populated, and the guard in rebuild_index skips them.
        if (recovery == null) try engine.build_all_indexes();
        engine.assert_indexes_cover_every_document();
        // Everything replayed is durable by definition -- it was read back off
        // the log -- so the commit watermark starts level with the sequence.
        if (!engine.log.snapshot_builder) engine.committed_seq = engine.seq;
        engine.restoring = engine.log.snapshot_builder;
        engine.catalog_exclusive.store(false, .release);
        // **The clock starts at the wall clock, not at zero.**
        //
        // `add_cluster_time` sends nothing while the clock reads zero, so a
        // server that has never been written to reported no `$clusterTime` and
        // no `operationTime` at all -- and a driver with no `operationTime` for
        // a session cannot attach `afterClusterTime` to its next transaction.
        // That is one upstream transaction case (`abort`), and it was the last
        // one separating this server's score from the reference's.
        //
        // **Monotonic across the restore, not in spite of it.** The checkpoint's
        // catalog section carries the clock, so by this line it may already hold
        // a time *ahead* of the wall clock -- a client is allowed to gossip one
        // up to a year out. `tick` is what makes seeding safe: a wall second
        // that is earlier than the stored one takes the next ordinal instead of
        // the earlier second, so this can only ever move the clock forward.
        if (recovery == null) _ = engine.clock.tick(engine.io, wall_secs(engine.io));
        return engine;
    }

    /// `open`, plus the declaration that this engine has one fiber and no
    /// server in front of it. See `single_fiber`: only a unit test can say that
    /// truthfully, and saying it is what keeps the catalog assertions on for
    /// every path that is not a unit test.
    pub fn open_single_fiber(gpa: std.mem.Allocator, io: std.Io, path: []const u8) !Engine {
        var engine = try open(gpa, io, path);
        engine.single_fiber = true;
        return engine;
    }

    /// Whether the maps may be mutated right now: the catalog held exclusively,
    /// or an engine that has declared it has no other fiber to exclude.
    fn catalog_guarded(self: *const Engine) bool {
        return self.single_fiber or self.catalog_exclusive.load(.acquire);
    }

    /// Set the change-stream window: how many events the feed keeps and how many
    /// bytes they may occupy. Zero on either means the default.
    ///
    /// Only legal before the first event is published, and asserted rather than
    /// commented for the same reason `reconfigure_cursors` asserts: the entries
    /// list is used as a ring and `head` is an index modulo the capacity, so
    /// changing it under a non-empty ring would not lose history, it would
    /// misread it -- a reader would be handed another event's bytes, which is
    /// the worst answer a change stream can give.
    pub fn reconfigure_feed(self: *Engine, events: usize, bytes: usize) void {
        assert_msg(self.feed.entries.items.len == 0, "resized the change-stream window with events in it");
        if (events != 0) self.feed.capacity = events;
        if (bytes != 0) self.feed.max_bytes = bytes;
    }

    /// Replace the cursor registry with one of a different shape. Only legal
    /// before the server starts accepting connections, because it drops every
    /// cursor -- asserted rather than left to the comment, since the method is
    /// public and a later caller would otherwise get silent data loss.
    pub fn reconfigure_cursors(self: *Engine, capacity: u32, idle_timeout_ms: i64) !void {
        assert_msg(self.cursors.live == 0, "reconfigured the cursor registry with cursors open");
        const fresh = try cursor.Store.init(self.gpa, self.io, capacity, idle_timeout_ms);
        self.cursors.deinit();
        self.cursors = fresh;
    }

    pub fn deinit(self: *Engine) void {
        var db_it = self.dbs.iterator();
        while (db_it.next()) |db_entry| {
            self.free_db(db_entry.value_ptr);
            self.gpa.free(db_entry.key_ptr.*);
        }
        self.dbs.deinit(self.gpa);
        // Before the pager: a cursor's arena is its own, but freeing cursors
        // first keeps the teardown order the same as the construction order
        // reversed, which is the only order that stays obviously correct as
        // cursors grow to hold more.
        self.cursors.deinit();
        self.ops.deinit();
        self.sessions.deinit();
        self.feed.deinit();
        self.doc_versions.deinit();
        self.users.deinit();
        self.pager.deinit();
        self.gpa.destroy(self.pager);
        self.log.close();
    }

    /// Slab a reservation wrote off, on the engine's books. Its own acquisition
    /// rather than the reservation's caller adding to the field: skips cluster
    /// at a checkpoint -- `publish` freezes every collection's append cursor at
    /// once, so the next write to each of them skips -- which is precisely when
    /// several writers reach this counter at the same moment.
    fn count_slab_skip(self: *Engine, bytes: u64) void {
        if (bytes == 0) return;
        self.counter_lock.lockUncancelable(self.io);
        defer self.counter_lock.unlock(self.io);
        self.dead_bytes += bytes;
    }

    /// A snapshot of the four counters, taken together. Both readers reason
    /// about a *relation* -- the compaction trigger about the ratio of two of
    /// them, the checkpoint about how they compare to the sum over collections
    /// -- so reading them one at a time would be comparing two moments.
    const Counters = struct {
        live_docs: u64,
        dead_docs: u64,
        live_bytes: u64,
        dead_bytes: u64,
        compactions: u64,
        reclaimed_bytes: u64,
    };

    fn counters(self: *Engine) Counters {
        self.counter_lock.lockUncancelable(self.io);
        defer self.counter_lock.unlock(self.io);
        return .{
            .live_docs = self.live_docs,
            .dead_docs = self.dead_docs,
            .live_bytes = self.live_bytes,
            .dead_bytes = self.dead_bytes,
            .compactions = self.compactions,
            .reclaimed_bytes = self.reclaimed_bytes,
        };
    }

    /// Free every document in a collection along with its owned _id keys
    /// and secondary indexes (whose entries alias the documents — freed
    /// first).
    fn free_collection(self: *Engine, coll: *Collection) void {
        self.counter_lock.lockUncancelable(self.io);
        // Dropping a collection turns all of its records into garbage. The
        // engine's live count includes every collection's documents, so it can
        // never be smaller than this one's -- and a u64 underflow here would
        // read as an astronomically large live count, permanently suppressing
        // compaction rather than crashing.
        assert_msg(self.live_docs >= coll.doc_count, "dropping a collection would underflow the engine's live count");
        self.live_docs -= coll.doc_count;
        self.dead_docs += coll.doc_count;
        assert_msg(self.live_bytes >= coll.live_bytes, "dropping a collection would underflow the engine's live bytes");
        self.live_bytes -= coll.live_bytes;
        // A drop *reclaims*, it does not deaden. The loop below hands every page
        // this collection owned back to the pager, so its live bytes are not
        // garbage waiting for a rebuild -- they are already gone. Adding them to
        // `dead_bytes` armed a compaction for space that had just been returned,
        // and a rebuild costs a full copy of every *other* collection.
        //
        // Its garbage goes the other way, for the same reason: the bytes this
        // collection had already lost to eviction were counted in `dead_bytes`
        // when they died, and those pages are being freed too. That keeps
        // `dead_bytes` exactly the sum of `slab_used - live_bytes` over the
        // collections that still exist, which is what `read_catalog` recomputes
        // on open and what `write_catalog` asserts.
        assert_msg(
            coll.slab_used >= coll.live_bytes,
            "a collection cannot hold more live bytes than it ever appended",
        );
        const coll_dead = coll.slab_used - coll.live_bytes;
        assert_msg(
            self.dead_bytes >= coll_dead,
            "dropping a collection would underflow the engine's dead bytes",
        );
        self.dead_bytes -= coll_dead;
        self.counter_lock.unlock(self.io);
        coll.id_index.deinit(self.gpa);
        for (coll.indexes.items) |ix| {
            ix.deinit(self.gpa);
            self.gpa.destroy(ix);
        }
        coll.indexes.deinit(self.gpa);
        // Give the slab's pages back. They become reusable two generations
        // later, so a fallback to the previous image still finds them intact.
        var freed_pages: u64 = 0;
        for (coll.slab_runs.items) |r| {
            self.pager.free_pages(r.first, r.pages) catch {};
            freed_pages += r.pages;
        }
        // Enough to be worth two checkpoints now rather than whenever the log
        // next asks for one: the pages only return to the file system once both
        // images that could still reference them are gone (`Pager.punch_free`).
        if (freed_pages << pgr.page_shift >= reclaim_bytes_min) self.reclaim_pending.store(true, .release);
        coll.free_runs(self.gpa);
        coll.slab_runs.deinit(self.gpa);
        self.gpa.destroy(coll);
    }

    /// Free every collection in a database along with its owned name keys.
    fn free_db(self: *Engine, db: *Db) void {
        var coll_it = db.collections.iterator();
        while (coll_it.next()) |coll_entry| {
            self.free_collection(coll_entry.value_ptr.*);
            self.gpa.free(coll_entry.key_ptr.*);
        }
        db.collections.deinit(self.gpa);
    }

    /// Drop the document stored under `id_key`, freeing it and its key.
    /// No-op when the id is absent. This is the single chokepoint where a
    /// document dies, so index entries are removed here, keyed by the slab
    /// offset the map hands back. It used to matter that the map key was still
    /// alive at this point, because entries aliased it; entries carry an
    /// offset now, so that constraint is gone.
    ///
    /// The document itself is handed to the index: entries are located by
    /// regenerating them from it, which is far cheaper than scanning.
    /// `id_enc` is `bson.encode_key` of the document's `_id` -- the canonical
    /// encoding, which is what the `_id_` index is keyed on.
    /// Copy a new document's bytes into the collection's slab and count them as
    /// live at both levels. `Collection.slab_append` maintains the collection's
    /// own total (a rebuild appends through it too, and its copies are live by
    /// definition); the engine's total only moves when a document actually
    /// becomes live, which a rebuild's copies do not.
    /// Drop the unclaimed part of every promise a write to this collection took:
    /// the slab's and one per index. Called after the write is published, under
    /// the same collection lock the reservations were taken under.
    fn release_write_reservations(self: *Engine, coll: *Collection) void {
        self.pager.release_reservation(&coll.hold);
        self.pager.release_reservation(&coll.id_index.hold);
        for (coll.indexes.items) |ix| self.pager.release_reservation(&ix.hold);
    }

    /// A document becoming live: its bytes into the slab, and every engine
    /// counter that describes. The document count moved here from the two call
    /// sites so that one document costs one acquisition of `counter_lock` and
    /// leaves the totals agreeing at every moment a reader could look.
    fn publish_doc_bytes(self: *Engine, coll: *Collection, bytes: []const u8) u64 {
        const appended = coll.slab_append(bytes, doc_trailer(bytes));
        self.counter_lock.lockUncancelable(self.io);
        defer self.counter_lock.unlock(self.io);
        self.live_bytes += record_len(bytes.len);
        self.live_docs += 1;
        // Slab the append had to write off. Charged here, under the same
        // collection lock the append ran under, so a checkpoint's catalog walk
        // never sees the collection's total moved and the engine's not.
        self.dead_bytes += appended.skipped;
        return appended.off;
    }

    fn evict_doc(self: *Engine, coll: *Collection, id_enc: []const u8) void {
        const off = coll.id_index.lookup_exact(id_enc) orelse return;
        // Resolve the bytes before any mutation; the slab is untouched by
        // index removal, so the slice is safe for the call.
        const old_bytes = coll.doc_bytes_raw(off);
        coll.id_index.remove_doc(self.gpa, old_bytes, off);
        for (coll.indexes.items) |ix| ix.remove_doc(self.gpa, old_bytes, off);
        self.retire_resolved_document(coll, off);
    }

    /// Index removals are already prepared and performed by the serialized apply gate.
    pub fn retire_resolved_document(self: *Engine, coll: *Collection, off: u64) void {
        const old_len = record_len(coll.doc_bytes_raw(off).len);
        // This document's log record (and its slab bytes) just became garbage.
        {
            self.counter_lock.lockUncancelable(self.io);
            defer self.counter_lock.unlock(self.io);
            assert_msg(self.live_docs >= 1, "evicting a document would underflow the engine's live count");
            self.live_docs -= 1;
            self.dead_docs += 1;
            assert_msg(self.live_bytes >= old_len, "evicting a document would underflow the engine's live bytes");
            self.live_bytes -= old_len;
            self.dead_bytes += old_len;
        }
        assert_msg(coll.doc_count >= 1, "evicting a document would underflow the collection's count");
        coll.doc_count -= 1;
        assert_msg(coll.live_bytes >= old_len, "evicting a document would underflow the collection's live bytes");
        coll.live_bytes -= old_len;
        // Last, and after every index entry naming these bytes is gone. That
        // ordering is what makes window reclamation safe to do by counting
        // alone: a window only reaches `map_align` dead once every document
        // touching it has been through here, so nothing reachable is inside it.
        coll.mark_dead(off, old_len);
    }

    pub fn reserve_resolved_slab(self: *Engine, coll: *Collection, len: usize) !void {
        // Cleanup can retire a claimed run if its window-map allocation fails.
        try self.pager.reserve_cow(&coll.hold, 1);
        // A large resolved batch needs one append region. Rounding that region
        // to a full growth extent can strand almost half of every 8 MiB run.
        // Keep the ordinary document policy for small requests; reserve a
        // page-aligned batch plus alignment headroom for large ones.
        const preferred_pages: ?u32 = if (len >= slab_run_min_pages * pgr.page_size)
            pgr.pages_for(len + pgr.map_align)
        else
            null;
        self.count_slab_skip(try coll.slab_reserve_preferred(self.gpa, len, preferred_pages));
    }

    pub fn publish_resolved_document(self: *Engine, coll: *Collection, bytes: []const u8) u64 {
        const off = self.publish_doc_bytes(coll, bytes);
        coll.doc_count += 1;
        return off;
    }

    /// `bson.encode_key` of a stored document's `_id`, owned by the caller.
    fn id_enc_of(gpa: std.mem.Allocator, doc_bytes: []const u8) ![]u8 {
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const id_value = (try bson.get_at(arena.allocator(), doc_bytes, "_id")) orelse
            return error.MissingId;
        var enc: std.ArrayListUnmanaged(u8) = .empty;
        errdefer enc.deinit(gpa);
        try bson.encode_key(id_value, gpa, &enc);
        return enc.toOwnedSlice(gpa);
    }

    // -- commands (callers must hold the matching lock) ---------------------

    /// Exclusive lock: for commands that mutate the engine.
    pub fn lock(self: *Engine) !void {
        try self.rwlock.lock(self.io);
        if (self.replication_fenced) {
            self.rwlock.unlock(self.io);
            return error.EngineFenced;
        }
    }

    pub fn unlock(self: *Engine) void {
        self.rwlock.unlock(self.io);
    }

    /// Shared lock: for read-only commands (find, count, aggregate, list*).
    /// Multiple readers may hold it simultaneously; writers wait for them.
    pub fn lock_read(self: *Engine) !void {
        try self.rwlock.lockShared(self.io);
        if (self.replication_fenced) {
            self.rwlock.unlockShared(self.io);
            return error.EngineFenced;
        }
    }

    pub fn unlock_read(self: *Engine) void {
        self.rwlock.unlockShared(self.io);
    }

    // -- per-collection locking (the server's command dispatch) ------------

    /// Lock the catalog for a command's duration.
    pub fn lock_catalog(self: *Engine, exclusive: bool) !void {
        if (self.log.snapshot_builder) return error.SnapshotBuilderOnly;
        try self.lock_catalog_internal(exclusive);
    }

    /// Export is the only catalog-lock entry point for disposable recovery.
    pub fn lock_snapshot_catalog(self: *Engine) !void {
        if (self.log.snapshot_builder and !self.restoring) return error.RecoveryOnly;
        try self.lock_catalog_internal(true);
    }

    fn lock_catalog_internal(self: *Engine, exclusive: bool) !void {
        if (exclusive) {
            try self.catalog_lock.lock(self.io);
            self.catalog_exclusive.store(true, .release);
        } else {
            try self.catalog_lock.lockShared(self.io);
        }
        if (self.replication_fenced) {
            self.unlock_catalog(exclusive);
            return error.EngineFenced;
        }
    }

    pub fn unlock_catalog(self: *Engine, exclusive: bool) void {
        if (exclusive) {
            self.catalog_exclusive.store(false, .release);
            self.catalog_lock.unlock(self.io);
        } else {
            self.catalog_lock.unlockShared(self.io);
        }
    }

    /// With the catalog lock held, resolve the target collection and take
    /// its lock. When the collection is missing and `create` is set, the
    /// catalog lock is upgraded to exclusive and stays exclusive until the
    /// caller releases the collection lock. Restoring shared while holding the
    /// collection would invert the catalog -> collection order against another
    /// creator or DDL command. `catalog_write` tracks which lock the caller owns,
    /// including on an error return.
    /// Returns null when the collection does not exist (and create is off).
    pub fn lock_collection(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        write: bool,
        create: bool,
        catalog_write: *bool,
    ) !?*Collection {
        var coll = self.get_collection(db_name, coll_name);
        if (coll == null and create) {
            if (!catalog_write.*) {
                self.catalog_lock.unlockShared(self.io);
                self.catalog_lock.lock(self.io) catch |err| {
                    // Dispatch still owns a catalog lock on every error path.
                    self.catalog_lock.lockSharedUncancelable(self.io);
                    return err;
                };
                self.catalog_exclusive.store(true, .release);
                catalog_write.* = true;
            }
            coll = try self.get_or_create_collection(db_name, coll_name);
            try self.lock_one(coll.?, write);
            return coll;
        }
        if (coll) |c| try self.lock_one(c, write);
        return coll;
    }

    /// How many collections one operation may hold at once. A transaction
    /// spanning more namespaces than this is refused rather than deadlocked --
    /// the bound is what keeps the set on the stack and the ordering check
    /// linear.
    pub const max_locked_collections = 8;

    /// Several collection locks, taken in one order by everyone.
    ///
    /// `Collection.lock`'s header has always said "never more than one
    /// collection lock at a time", and nothing enforced it -- there was never
    /// a second lock to order against, so every path was simply *written* to
    /// hold the rule (see `docs/M4_LOCK_MODEL_DESIGN_REVIEW.md` §1). A
    /// transaction spanning two collections is the first thing that needs two
    /// at once, and two callers taking `(a, b)` and `(b, a)` deadlock.
    ///
    /// The order is `(db, coll)` lexical, and it is not a convention here: the
    /// set sorts itself and `acquire` asserts the result is strictly
    /// increasing, so an unordered acquisition cannot be written. `dbs` is a
    /// hash map whose iteration order is not stable, which is why "take them in
    /// map order" would not have been an order at all.
    pub const LockSet = struct {
        engine: *Engine,
        names: [max_locked_collections]Name = undefined,
        held: [max_locked_collections]*Collection = undefined,
        n: usize = 0,
        n_held: usize = 0,
        write: bool,

        pub const Name = struct { db: []const u8, coll: []const u8 };

        pub const Error = error{TooManyCollections};

        pub fn init(engine: *Engine, write: bool) LockSet {
            return .{ .engine = engine, .write = write };
        }

        /// Name a collection this operation will touch. Idempotent: naming one
        /// twice is a caller reading and writing the same namespace, not an
        /// error, and taking its lock twice would self-deadlock.
        pub fn add(self: *LockSet, db_name: []const u8, coll_name: []const u8) Error!void {
            for (self.names[0..self.n]) |have| {
                if (std.mem.eql(u8, have.db, db_name) and std.mem.eql(u8, have.coll, coll_name)) return;
            }
            if (self.n == self.names.len) return error.TooManyCollections;
            self.names[self.n] = .{ .db = db_name, .coll = coll_name };
            self.n += 1;
        }

        /// Take every named collection's lock, lowest name first. Collections
        /// that do not exist are skipped rather than created: a transaction
        /// that only read a missing namespace has nothing to lock, and one
        /// that writes to it creates it under the catalog lock first.
        ///
        /// The caller must hold the catalog lock, as `lock_collection`'s
        /// callers do -- that is what stops a drop freeing a collection
        /// between the sort and the acquisition.
        pub fn acquire(self: *LockSet) !void {
            assert_msg(self.n_held == 0, "lock set acquired twice");
            std.mem.sort(Name, self.names[0..self.n], {}, less_name);
            for (self.names[0..self.n], 0..) |name, i| {
                // Strictly increasing: `add` deduplicates, so an equal
                // neighbour here means the dedup failed and the second
                // acquisition would block on the first forever.
                if (i > 0) {
                    assert_msg(
                        less_name({}, self.names[i - 1], name),
                        "collection locks acquired out of order",
                    );
                }
                const coll = self.engine.get_collection(name.db, name.coll) orelse continue;
                try self.engine.lock_one(coll, self.write);
                self.held[self.n_held] = coll;
                self.n_held += 1;
            }
        }

        /// Release in reverse, which is not required for correctness with
        /// these locks but keeps the trace symmetric with the acquisition.
        pub fn release(self: *LockSet) void {
            while (self.n_held > 0) {
                self.n_held -= 1;
                self.engine.unlock_collection(self.held[self.n_held], self.write);
            }
        }

        fn less_name(_: void, a: Name, b: Name) bool {
            return switch (std.mem.order(u8, a.db, b.db)) {
                .lt => true,
                .gt => false,
                .eq => std.mem.order(u8, a.coll, b.coll) == .lt,
            };
        }
    };

    fn lock_one(self: *Engine, coll: *Collection, write: bool) !void {
        if (write) {
            try coll.lock.lock(self.io);
        } else {
            try coll.lock.lockShared(self.io);
        }
    }

    pub fn unlock_collection(self: *Engine, coll: *Collection, write: bool) void {
        if (write) coll.lock.unlock(self.io) else coll.lock.unlockShared(self.io);
    }

    /// Ensure this command's appends are durable. The commit leader waits
    /// for writers mid-append to finish, then seals and syncs once, covering
    /// every append in flight — followers that arrived during the leader's
    /// commit find their records already covered and return without a sync
    /// of their own. Every acknowledged write is fsynced before its reply,
    /// so the crash guarantees are unchanged.
    pub fn commit(self: *Engine) !void {
        if (self.log.snapshot_builder) return error.SnapshotBuilderOnly;
        try self.commit_lock.lock(self.io);
        defer self.commit_lock.unlock(self.io);
        // A commit can never have sealed more than was ever appended.
        assert_msg(self.committed_seq <= self.seq, "commit claims to have sealed more than was appended");
        // Everything this command appended is at or below the current seq.
        // Read it before waiting, so a leader that sealed before this
        // command's appends cannot be mistaken for one that covered them.
        try self.log_lock.lock(self.io);
        const want = self.seq;
        self.log_lock.unlock(self.io);
        // A commit is in flight; wait for it, then check whether the
        // leader's seal covered this writer's append.
        //
        // The error propagates rather than being swallowed: this function
        // returning success is what tells the caller its write is on disk, so
        // reporting success after a failed wait acknowledges a write that was
        // never synced. A canceled connection has no reason to wait out
        // another writer's commit, so cancelable is right here.
        //
        // And it stops as soon as this writer is covered, not when no commit is
        // in flight: by the time a woken follower re-takes the lock the next
        // leader may already have started, and waiting for *it* to finish held
        // writers whose records were durable through one more fsync after
        // another -- measured as a 40 ms wait behind 8 ms fsyncs at 32 clients.
        while (self.committing and self.committed_seq < want) {
            try self.commit_done.wait(self.io, &self.commit_lock);
        }
        if (self.committed_seq >= want) {
            return; // a concurrent commit already synced this writer's records
        }
        // Become the leader: the flag is set before the wait below, so any
        // commit that arrives during it waits as a follower.
        self.committing = true;
        var done = false;
        defer {
            if (!done) {
                self.committing = false;
                // Broadcast: followers sleeping on `committing` all need to
                // re-check it, not just one of them.
                self.commit_done.broadcast(self.io);
            }
        }
        // Wait for writers mid-append to finish so the seal covers them.
        //
        // Uncancelable: `committing` is set, so every other writer is now
        // parked behind this leader. Abandoning the commit here would strand
        // them for a full extra round trip, and the drain is bounded anyway --
        // an in-flight append only holds log_lock long enough to buffer its
        // record. Finishing is strictly better than bailing out.
        while (self.pending_appends.load(.acquire) > 0) {
            self.commit_done.waitUncancelable(self.io, &self.commit_lock);
        }
        // The drain is what makes the seal below cover every append in flight.
        // Not asserted as pending_appends == 0 here: a new append can start
        // at any moment (it increments without commit_lock), so a fresh
        // writer can be in flight between the drain's last check and this
        // point. The seal still covers every append that wrote bytes before
        // the sync — appends serialize with it on log_lock — and any append
        // that starts after it is sealed by its own commit.
        //
        // Sealed under the log lock, synced outside it *and* outside
        // `commit_lock`: an fsync is the longest wait on the write path. With
        // the log lock held no other writer could even append, and with
        // `commit_lock` held every append still stalled in its wakeup below --
        // a write appends twice, its document and its session record, so each
        // writer waited out two fsyncs and the group never formed: measured at
        // one fsync per document from 8 clients. `committing` is what keeps a
        // second leader out meanwhile; followers wait on the condition.
        self.commit_lock.unlock(self.io);
        const synced = self.seal_and_sync();
        self.commit_lock.lockUncancelable(self.io);
        const sealed = try synced;
        // Published under both locks: followers read it under `commit_lock`,
        // the checkpoint under the log lock.
        {
            self.log_lock.lockUncancelable(self.io);
            defer self.log_lock.unlock(self.io);
            assert_msg(sealed >= self.committed_seq, "a commit must never move the durable mark back");
            self.committed_seq = sealed;
        }
        // This writer's own records are now durable: the postcondition the
        // caller relies on before it acknowledges the write. Paired with the
        // same check in the dispatch epilogue (see commands.zig).
        assert_msg(self.committed_seq >= want, "commit returning success without sealing this writer's records");
        done = true;
        self.committing = false;
        // Broadcast: every follower waiting on `committing` must wake to see
        // it cleared — a single signal would wake only one and strand the
        // rest.
        self.commit_done.broadcast(self.io);
    }

    /// Seal every record appended so far and make it durable; the seq the seal
    /// covered. The caller is the commit leader and holds no lock.
    fn seal_and_sync(self: *Engine) !u64 {
        const sealed = blk: {
            try self.log_lock.lock(self.io);
            defer self.log_lock.unlock(self.io);
            try self.log.seal();
            break :blk self.seq;
        };
        try self.log.sync_sealed();
        return sealed;
    }

    /// Reserve native framing/compression under the log lock before advancing
    /// the journal. The caller holds the cluster gate or owns a private Engine.
    pub fn reserve_redo(self: *Engine, len: usize) !void {
        if (self.log.snapshot_builder) return error.SnapshotBuilderOnly;
        try self.log_lock.lock(self.io);
        defer self.log_lock.unlock(self.io);
        try self.log.reserve_redo(len);
        assert_msg(self.log.scratch.capacity >= len, "redo reservation must cover its payload");
    }

    /// Cluster mode: append one complete outcome's redo record and make it
    /// durable. The record carries its own journal anchor, so it is the whole
    /// of what replay needs to restore the outcome.
    pub fn append_redo(self: *Engine, bytes: []const u8) !void {
        if (self.log.snapshot_builder) return error.SnapshotBuilderOnly;
        {
            try self.log_lock.lock(self.io);
            defer self.log_lock.unlock(self.io);
            const seq = std.math.add(u64, self.seq, 1) catch return error.RedoSequenceExhausted;
            try self.log.append_redo(bytes, seq);
            self.seq = seq;
        }
        try self.commit();
    }

    /// Log an append (and its seq increment) under the log lock, marking
    /// the append as in flight so a commit leader's seal covers it.
    fn log_append(
        self: *Engine,
        comptime kind: LogKind,
        db: []const u8,
        coll: []const u8,
        doc: []const u8,
    ) !void {
        try self.require_mutation_mode();
        if (self.replaying_outcome) return;
        if (self.capture) |cap| return self.capture_record(cap, kind, db, coll, doc);
        _ = self.pending_appends.fetchAdd(1, .acq_rel);
        defer {
            // The increment above pairs with this decrement on every return
            // path, so the count can never be zero here.
            assert_msg(self.pending_appends.load(.acquire) > 0, "log_append decrementing an already-zero in-flight count");
            _ = self.pending_appends.fetchSub(1, .acq_rel);
            // Wake a commit leader waiting for in-flight appends. The
            // signal must be delivered while holding commit_lock: a leader
            // between its pending_appends check and its wait() still holds
            // the lock, so a signal here can never land in that window and
            // be lost (which froze every writer once a few connections
            // committed concurrently). The leader's wait() releases the
            // lock, so this lock only blocks until it starts waiting.
            // Broadcast rather than signal: if a follower waiting on
            // `committing` snatches the single wakeup, the leader would
            // sleep forever even with pending_appends back at zero.
            //
            // lockUncancelable, not lock: this is a cleanup path, and the
            // cancelable variant can fail. Swallowing that failure and
            // unlocking anyway would release a mutex we never took, which
            // Mutex.unlock treats as `unreachable` -- a panic in ReleaseSafe
            // and silent memory corruption in the default ReleaseFast build.
            self.commit_lock.lockUncancelable(self.io);
            self.commit_done.broadcast(self.io);
            self.commit_lock.unlock(self.io);
        }
        try self.log_lock.lock(self.io);
        defer self.log_lock.unlock(self.io);
        // Before the seq moves and before anything is appended, so a write the
        // volume has no room for is refused whole: nothing is in the buffer, nothing
        // is published, and no seq number is spent on it. See `Log.reserve_room`.
        try self.log.reserve_room(storage.Log.record_room_max(db, coll, doc));
        self.seq += 1;
        // Seqs start at 1 and only ever increase; 0 means "nothing appended",
        // which is what committed_seq is compared against.
        assert_msg(self.seq > 0, "log_append produced a zero seq");
        // Here, and only here: this is the one place a mutation is serialized,
        // so it is the one place the cluster clock can advance without two
        // writers being able to disagree about the order they did it in. A
        // session record is a mutation like any other -- a client that gossips
        // the time it got back for a retryable write must not see it go
        // backwards on the retry.
        _ = self.clock.tick(self.io, wall_secs(self.io));
        switch (kind) {
            .upsert => try self.log.append_upsert(db, coll, doc, self.seq, self.stmt_key),
            .delete => try self.log.append_delete(db, coll, doc, self.seq, self.stmt_key),
            .index_create => try self.log.append_index_create(db, coll, doc, self.seq),
            .index_drop => try self.log.append_index_drop(db, coll, doc, self.seq),
            .session => try self.log.append_session(doc, self.seq),
            .drop_collection, .drop_database => try self.log.append_drop(db, coll, doc, self.seq),
            .rename => try self.log.append_rename(db, coll, doc, self.seq),
            .user => try self.log.append_user(db, coll, doc, self.seq),
            .collection_identity => try self.log.append_collection_identity(
                db,
                coll,
                doc,
                self.seq,
            ),
        }
    }

    /// One resolved document write for the cluster journal. `old` is the stored
    /// document an update replaced, for the description a follower's change
    /// stream reports.
    fn capture_document(
        self: *Engine,
        cap: *repl_capture.Capture,
        coll: *const Collection,
        db_name: []const u8,
        coll_name: []const u8,
        action: repl_outcome.Action,
        id_value: bson.Value,
        post: []const u8,
        old: ?[]const u8,
    ) !void {
        var key: std.ArrayListUnmanaged(u8) = .empty;
        defer key.deinit(self.gpa);
        try bson.write_doc(&[_]bson.Pair{.{ .key = "_id", .value = id_value }}, self.gpa, &key);
        var desc: std.ArrayListUnmanaged(u8) = .empty;
        defer desc.deinit(self.gpa);
        if (action == .update) {
            // A description the diff could not produce is an empty one: the
            // follower applies the post-image either way.
            self.build_update_description(old orelse post, post, &desc) catch {
                desc.clearRetainingCapacity();
                try self.build_update_description(post, post, &desc);
            };
        }
        try self.capture_operation(cap, .{
            .action = action,
            .ns = .{ .db = db_name, .coll = coll_name },
            .collection_id = coll.uuid orelse return error.InvalidCollectionIdentity,
            .key = key.items,
            .post_image = post,
            .detail = desc.items,
        });
    }

    /// Stamp an operation with its own cluster time, as `log_append` stamps a
    /// WAL record, and hand it to the capture. Takes no lock: the cluster gate
    /// already serializes every capturing writer.
    fn capture_operation(
        self: *Engine,
        cap: *repl_capture.Capture,
        operation: repl_outcome.Operation,
    ) !void {
        var stamped = operation;
        stamped.cluster_time = self.clock.tick(self.io, wall_secs(self.io));
        stamped.wall_ms = std.Io.Timestamp.now(self.io, .real).toMilliseconds();
        try cap.add(stamped);
    }

    /// The catalog and security records, translated into resolved operations.
    /// Called at the point `log_append` would have written them, which is
    /// before each of them is published.
    fn capture_record(
        self: *Engine,
        cap: *repl_capture.Capture,
        comptime kind: LogKind,
        db: []const u8,
        coll: []const u8,
        doc: []const u8,
    ) !void {
        var operation: repl_outcome.Operation = .{ .action = .insert, .ns = .{ .db = db, .coll = coll } };
        switch (kind) {
            .upsert, .delete, .session => unreachable,
            .collection_identity => {
                operation.action = .create_collection;
                operation.collection_id = doc[15..31].*;
                operation.detail = &empty_doc;
            },
            .index_create, .index_drop => {
                operation.action = if (kind == .index_create) .create_index else .drop_index;
                operation.collection_id = try self.collection_uuid(db, coll);
                operation.detail = doc;
                if (kind == .index_create) try repl_recovery.check_index_options(self.gpa, doc);
            },
            .drop_collection => {
                operation.action = .drop_collection;
                operation.collection_id = try self.collection_uuid(db, coll);
            },
            .drop_database => operation.action = .drop_database,
            .rename => {
                var arena = std.heap.ArenaAllocator.init(self.gpa);
                defer arena.deinit();
                const parsed = try bson.Document.parse(arena.allocator(), doc);
                operation.action = .rename_collection;
                operation.collection_id = try self.collection_uuid(db, coll);
                operation.to = .{
                    .db = parsed.get("toDb").?.string,
                    .coll = parsed.get("toColl").?.string,
                };
                if (self.get_collection(operation.to.db, operation.to.coll) != null) {
                    operation.replaced_id = try self.collection_uuid(operation.to.db, operation.to.coll);
                }
                return self.capture_operation(cap, operation);
            },
            .user => {
                const dropping = std.mem.eql(u8, doc, &empty_doc);
                operation.action = if (dropping) .user_drop else .user_upsert;
                if (!dropping) operation.detail = doc;
            },
        }
        try self.capture_operation(cap, operation);
    }

    fn collection_uuid(self: *Engine, db: []const u8, coll: []const u8) ![16]u8 {
        const found = self.get_collection(db, coll) orelse return error.ReplicationCollectionMissing;
        return found.uuid orelse error.InvalidCollectionIdentity;
    }

    /// Append what a retryable write just recorded, so a reopen still knows it.
    ///
    /// Called with the command's writes already appended and its commit not yet
    /// taken, so the record reaches disk in the same fsync they do -- see
    /// `storage.Log.append_session` for why it goes after them rather than
    /// before.
    ///
    /// Short keys: this rides beside every retryable write, and `lsid` alone
    /// would be four bytes of name per record for no reader's benefit -- nothing
    /// but `restore_session` ever parses it.
    pub fn log_session(
        self: *Engine,
        id: session.Id,
        txn: i64,
        last_use_ms: i64,
        stmts: []const session.Session.Recorded,
    ) !void {
        assert(stmts.len > 0);
        if (self.capture) |cap| return cap.record_retry(id, txn, last_use_ms, stmts);
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        const a = arena.allocator();

        const items = try a.alloc(bson.Value, stmts.len);
        for (stmts, 0..) |st, i| {
            var f: std.ArrayListUnmanaged(bson.Pair) = .empty;
            try f.append(a, .{ .key = "i", .value = .{ .int32 = st.stmt_id } });
            try f.append(a, .{ .key = "n", .value = .{ .int32 = @intCast(st.outcome.n) } });
            try f.append(a, .{ .key = "m", .value = .{ .int32 = @intCast(st.outcome.n_modified) } });
            // Binary, not a sub-document: these bytes are already a canonical
            // document and re-parsing them to nest and re-serialize would be
            // work whose only possible effect is to change them.
            if (st.outcome.doc.len > 0) try f.append(a, .{
                .key = "d",
                .value = .{ .binary = .{ .subtype = 0, .data = st.outcome.doc } },
            });
            items[i] = .{ .doc = try f.toOwnedSlice(a) };
        }
        const body = [_]bson.Pair{
            .{ .key = "l", .value = .{ .binary = .{ .subtype = 4, .data = &id } } },
            .{ .key = "t", .value = .{ .int64 = txn } },
            .{ .key = "u", .value = .{ .int64 = last_use_ms } },
            .{ .key = "s", .value = .{ .array = items } },
        };
        var out: std.ArrayListUnmanaged(u8) = .empty;
        try bson.write_doc(&body, a, &out);
        try self.log_append(.session, "", "", out.items);
    }

    /// The inverse, during replay. Restores rather than checks out: an open is
    /// replaying history, and history does not get to be refused.
    fn restore_session(self: *Engine, doc: *const bson.Document) !void {
        const id_bin = switch (doc.get("l") orelse return error.CorruptSessionRecord) {
            .binary => |b| b.data,
            else => return error.CorruptSessionRecord,
        };
        if (id_bin.len != @typeInfo(session.Id).array.len) return error.CorruptSessionRecord;
        var id: session.Id = undefined;
        @memcpy(&id, id_bin);
        const txn = switch (doc.get("t") orelse return error.CorruptSessionRecord) {
            .int64 => |v| v,
            else => return error.CorruptSessionRecord,
        };
        const last_use_ms = switch (doc.get("u") orelse return error.CorruptSessionRecord) {
            .int64 => |v| v,
            else => return error.CorruptSessionRecord,
        };
        const items = switch (doc.get("s") orelse return error.CorruptSessionRecord) {
            .array => |a| a,
            else => return error.CorruptSessionRecord,
        };

        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        const stmts = try arena.allocator().alloc(session.Session.Recorded, items.len);
        for (items, 0..) |it, i| {
            const f = switch (it) {
                .doc => |d| d,
                else => return error.CorruptSessionRecord,
            };
            stmts[i] = .{
                .stmt_id = int32_field(f, "i") orelse return error.CorruptSessionRecord,
                .outcome = .{
                    .n = @intCast(@max(0, int32_field(f, "n") orelse 0)),
                    .n_modified = @intCast(@max(0, int32_field(f, "m") orelse 0)),
                    .doc = switch (bson.get_pair(f, "d") orelse bson.Value.null) {
                        .binary => |b| b.data,
                        else => &.{},
                    },
                },
            };
        }
        try self.sessions.restore(self.io, id, txn, last_use_ms, stmts);
    }

    /// This machine's wall clock in whole seconds, which is the unit a MongoDB
    /// `Timestamp` counts in.
    fn wall_secs(io: std.Io) u32 {
        const ms = std.Io.Timestamp.now(io, .real).toMilliseconds();
        return if (ms <= 0) 0 else @intCast(@divFloor(ms, 1000));
    }

    /// An int32 out of a session record's statement, tolerating the int64 a
    /// future writer might use. Only `restore_session` needs it.
    fn int32_field(pairs: []const bson.Pair, key: []const u8) ?i32 {
        return switch (bson.get_pair(pairs, key) orelse return null) {
            .int32 => |v| v,
            .int64 => |v| std.math.cast(i32, v),
            else => null,
        };
    }

    /// Insert a document. Fails with error.DuplicateKey if the _id exists.
    /// Generates an ObjectId _id when absent.
    pub fn insert(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        doc: *const bson.Document,
        oid_gen: *bson.ObjectIdGen,
    ) !void {
        _ = try self.upsert(db_name, coll_name, doc, oid_gen, .insert);
    }

    // -- two-phase insert -----------------------------------------------------
    //
    // `upsert` logs a document and publishes it before it looks at the next one,
    // and the command's fsync starts only after the last. For a large insert
    // that serializes the two biggest costs of the write: the fsync, and the
    // copy of every document into pages the file has never had. Here the batch
    // is checked and logged first, the commit is started, and the documents are
    // published while it runs -- the same work as `upsert`, in two passes:
    //
    //   stage_insert   per document: everything fallible that needs no log
    //                  record -- the checks `upsert` makes before its append.
    //   reserve_batch  the index reservations for the whole batch at once.
    //   log_staged     per document: slab room, placement, the log append.
    //   publish_staged every logged document: copy, index, feed, versions.
    //
    // Two facts make publishing late safe. The command holds its collection
    // lock exclusively from the first stage to the last publish, and a
    // checkpoint's catalog walk takes every collection's lock, so no image can
    // describe this collection between the passes. A publish can still land in
    // between and freeze pages the batch was placed on -- but the batch starts
    // on a page of its own (`log_staged`), so a frozen page holds nothing the
    // image references and the copy cannot tear durable bytes.

    pub const InsertBatch = struct {
        coll: ?*Collection = null,
        items: std.ArrayListUnmanaged(Item) = .empty,
        /// `_id`s staged so far, which the tree cannot answer for yet. Keys
        /// borrow the items' `id_enc`.
        ids: std.StringHashMapUnmanaged(void) = .empty,
        /// Items `[0, logged)` have a log record and a slab place.
        logged: usize = 0,
        reserved: bool = false,
        /// `publish_staged` has run; it runs once.
        published: bool = false,

        pub const Item = struct {
            /// The command's statement index, for the caller's bookkeeping.
            stmt: usize,
            bytes: []const u8,
            owned: bool,
            id_enc: []u8,
            key_doc: []u8,
            built: []Built,
            /// `.insert`, or the verb of an update or replacement.
            mode: feed_mod.Verb = .insert,
            /// Where the document was before this write; null for an insert.
            prev_off: ?u64 = null,
            /// The bytes it replaces, for an update's change description.
            old_copy: ?[]u8 = null,
            off: u64 = 0,
            skipped: u64 = 0,
        };

        pub fn deinit(self: *InsertBatch, gpa: std.mem.Allocator) void {
            for (self.items.items) |*item| {
                if (item.owned) gpa.free(item.bytes);
                gpa.free(item.id_enc);
                gpa.free(item.key_doc);
                for (item.built) |*b| b.built.deinit(gpa);
                gpa.free(item.built);
                if (item.old_copy) |old| gpa.free(old);
            }
            self.items.deinit(gpa);
            self.ids.deinit(gpa);
        }
    };

    /// Whether `insert_batch` may take this write: a plain standalone write,
    /// into a collection whose only unique index is `_id_`. A unique secondary
    /// would need its own set of staged keys; it keeps the one-pass path.
    pub fn batch_insert_eligible(self: *Engine, db_name: []const u8, coll_name: []const u8) bool {
        if (self.capture != null or self.replaying_outcome or self.restoring) return false;
        if (self.log.snapshot_builder or self.log.redo_enabled) return false;
        const coll = self.get_collection(db_name, coll_name) orelse return true;
        for (coll.indexes.items) |ix| if (ix.unique) return false;
        return true;
    }

    pub fn stage_insert(
        self: *Engine,
        batch: *InsertBatch,
        db_name: []const u8,
        coll_name: []const u8,
        doc: *const bson.Document,
        oid_gen: *bson.ObjectIdGen,
        stmt: usize,
    ) !void {
        _ = try self.stage_upsert(batch, db_name, coll_name, doc, oid_gen, stmt, .insert);
    }

    /// Check one document and add it to the batch. The errors are `upsert`'s,
    /// for the same reasons, and so is `.unchanged`: a write that would store
    /// the bytes already there is not staged at all. Nothing is logged or
    /// reserved. `_id` cannot change in an update, and the batch admits no
    /// unique secondary (`batch_insert_eligible`), so no staged write can make
    /// another one's uniqueness check stale.
    pub fn stage_upsert(
        self: *Engine,
        batch: *InsertBatch,
        db_name: []const u8,
        coll_name: []const u8,
        doc: *const bson.Document,
        oid_gen: *bson.ObjectIdGen,
        stmt: usize,
        mode: feed_mod.Verb,
    ) !Written {
        assert(!batch.reserved);
        try self.require_mutation_mode();
        const borrowed = doc.raw.len > 0 and doc.pairs.len > 0 and
            std.mem.eql(u8, doc.pairs[0].key, "_id");
        const bytes = if (borrowed) doc.raw else try self.serialize_with_id(doc, oid_gen);
        var owned_bytes = !borrowed;
        defer if (owned_bytes) self.gpa.free(bytes);
        if (bytes.len > max_document_bytes) return error.DocumentTooLarge;
        const coll = batch.coll orelse try self.get_or_create_collection(db_name, coll_name);
        batch.coll = coll;
        coll.dup_index = null;

        var id_arena = std.heap.ArenaAllocator.init(self.gpa);
        defer id_arena.deinit();
        const id_value = (try bson.get_at(id_arena.allocator(), bytes, "_id")) orelse unreachable;
        var id_enc: std.ArrayListUnmanaged(u8) = .empty;
        defer id_enc.deinit(self.gpa);
        try bson.encode_key(id_value, self.gpa, &id_enc);
        const prev_off: ?u64 = if (mode == .insert) null else coll.id_index.lookup_exact(id_enc.items);
        if (batch.ids.contains(id_enc.items)) return error.DuplicateKey;
        if (prev_off == null and coll.id_index.lookup_exact(id_enc.items) != null) return error.DuplicateKey;
        var old_copy: ?[]u8 = null;
        errdefer if (old_copy) |old| self.gpa.free(old);
        if (prev_off) |old_off| {
            const old_bytes = try coll.doc_bytes(old_off);
            if (std.mem.eql(u8, old_bytes, bytes)) return .unchanged;
            if (mode == .update) old_copy = self.gpa.dupe(u8, old_bytes) catch null;
        }

        const built = try self.gpa.alloc(Built, 1 + coll.indexes.items.len);
        var built_n: usize = 0;
        defer if (built_n != built.len) {
            for (built[0..built_n]) |*b| b.built.deinit(self.gpa);
            self.gpa.free(built);
        };
        built[0] = .{ .built = try coll.id_index.build_entries(self.gpa, bytes), .ix = &coll.id_index };
        built_n = 1;
        for (coll.indexes.items) |ix| {
            built[built_n] = .{ .built = try ix.build_entries(self.gpa, bytes), .ix = ix };
            built_n += 1;
        }

        var key_doc: std.ArrayListUnmanaged(u8) = .empty;
        defer key_doc.deinit(self.gpa);
        try bson.write_doc(&[_]bson.Pair{.{ .key = "_id", .value = id_value }}, self.gpa, &key_doc);

        try batch.items.ensureUnusedCapacity(self.gpa, 1);
        try batch.ids.ensureUnusedCapacity(self.gpa, 1);
        const id_owned = try id_enc.toOwnedSlice(self.gpa);
        errdefer self.gpa.free(id_owned);
        const key_owned = try key_doc.toOwnedSlice(self.gpa);
        batch.items.appendAssumeCapacity(.{
            .stmt = stmt,
            .bytes = bytes,
            .owned = owned_bytes,
            .id_enc = id_owned,
            .key_doc = key_owned,
            .built = built,
            .mode = mode,
            .prev_off = prev_off,
            .old_copy = old_copy,
        });
        batch.ids.putAssumeCapacity(id_owned, {});
        owned_bytes = false;
        built_n = built.len;
        old_copy = null;
        return .modified;
    }

    /// Reserve what publishing every staged document needs from the index
    /// trees, in one reservation per index: `reserve_for` is sized for a batch,
    /// and its node capacity does not add up across separate calls.
    pub fn reserve_batch(self: *Engine, batch: *InsertBatch) !void {
        assert(!batch.reserved);
        const coll = batch.coll orelse return;
        errdefer self.release_write_reservations(coll);
        var entries: std.ArrayListUnmanaged(index.Entry) = .empty;
        defer entries.deinit(self.gpa);
        const indexes = 1 + coll.indexes.items.len;
        for (0..indexes) |k| {
            entries.clearRetainingCapacity();
            for (batch.items.items) |item| {
                try entries.appendSlice(self.gpa, item.built[k].built.entries.items);
            }
            try item_index(batch, k).reserve_for(self.gpa, entries.items);
        }
        batch.reserved = true;
    }

    fn item_index(batch: *InsertBatch, k: usize) *index.Index {
        return batch.items.items[0].built[k].ix;
    }

    /// Append staged document `j`'s log record and place it in the slab. The
    /// caller sets the statement key first. The slab room is reserved before
    /// the append and the place taken after it, as in `upsert`, so a failure
    /// leaves `[0, j)` logged for `publish_staged` and nothing half-counted.
    pub fn log_staged(self: *Engine, batch: *InsertBatch, db_name: []const u8, coll_name: []const u8, j: usize) !void {
        assert(batch.reserved and j == batch.logged);
        const coll = batch.coll.?;
        const item = &batch.items.items[j];
        self.count_slab_skip(try coll.slab_reserve(self.gpa, record_len(item.bytes.len)));
        try self.log_append(.upsert, db_name, coll_name, item.bytes);
        coll.pager.lock_append();
        defer coll.pager.unlock_append();
        // The batch starts on a system page of its own: a publish before
        // `publish_staged` freezes the page the cursor is on, and the page
        // before the batch holds documents an image may reference. Either
        // round-up is one `slab_reserve` measured room for.
        var skipped: u64 = 0;
        if (!coll.pager.is_unpublished_at(coll.slab_tail)) {
            const resumed = std.mem.alignForward(u64, coll.slab_tail, pgr.map_align);
            skipped = coll.note_skip(resumed - coll.slab_tail);
            coll.pager.mark_appendable(resumed, coll.slab_end);
            coll.slab_tail = resumed;
        } else if (j == 0 and coll.slab_tail % pgr.map_align != 0) {
            const resumed = std.mem.alignForward(u64, coll.slab_tail, pgr.map_align);
            skipped = coll.note_skip(resumed - coll.slab_tail);
            coll.slab_tail = resumed;
        }
        const len = record_len(item.bytes.len);
        assert_msg(
            coll.slab_tail + len <= coll.slab_end,
            "a staged document overran its slab reservation",
        );
        item.off = coll.slab_tail;
        item.skipped = skipped;
        // Now, while `lock_append` keeps the page writable: a plain store, where
        // `publish_staged`'s `store_placed` is a pwrite per call.
        coll.pager.store(item.off + item.bytes.len, &doc_trailer(item.bytes));
        coll.slab_tail += len;
        coll.slab_used += len;
        coll.live_bytes += len;
        batch.logged = j + 1;
    }

    /// Publish every logged document, in order. Infallible: the reservations
    /// and placements were made before the records were appended.
    pub fn publish_staged(self: *Engine, batch: *InsertBatch, db_name: []const u8, coll_name: []const u8) void {
        assert(!batch.published);
        batch.published = true;
        const coll = batch.coll orelse return;
        defer if (batch.reserved) {
            self.release_write_reservations(coll);
            batch.reserved = false;
        };
        for (batch.items.items[0..batch.logged]) |*item| {
            // The version it replaces goes first, as in `upsert`.
            if (item.prev_off != null) self.evict_doc(coll, item.id_enc);
            // Possibly a page a publish froze since the placement, and so
            // hardware read-only in safe builds; see the section comment for
            // why storing into it is sound.
            coll.pager.store_placed(item.off, item.bytes);
            {
                self.counter_lock.lockUncancelable(self.io);
                defer self.counter_lock.unlock(self.io);
                self.live_bytes += record_len(item.bytes.len);
                self.live_docs += 1;
                self.dead_bytes += item.skipped;
            }
            coll.doc_count += 1;
            for (item.built) |*b| {
                if (b.built.multikey) b.ix.multikey = true;
                b.ix.insert_entries(&b.built, item.off);
            }
            var desc: std.ArrayListUnmanaged(u8) = .empty;
            defer desc.deinit(self.gpa);
            if (item.old_copy) |old| {
                self.build_update_description(old, item.bytes, &desc) catch desc.clearRetainingCapacity();
            }
            self.last_write_seq = self.feed.publish(self.io, .{
                .verb = item.mode,
                .db = db_name,
                .coll = coll_name,
                .document_key = item.key_doc,
                .full_document = if (item.mode == .update) &.{} else item.bytes,
                .update_description = desc.items,
                .cluster_time = self.clock.read(self.io),
                .wall_ms = std.Io.Timestamp.now(self.io, .real).toMilliseconds(),
            });
            self.doc_versions.note(self.io, db_name, coll_name, item.id_enc, self.last_write_seq, item.prev_off);
        }
        self.note_compact();
        self.note_checkpoint();
    }

    /// Whether a write changed anything. A replace whose result is byte-identical
    /// to what is stored is not an error and not a write: MongoDB reports it as
    /// matched but not modified, and writes no oplog entry for it.
    pub const Written = enum { modified, unchanged };

    /// Insert or replace a document by _id (upsert without existence check).
    /// Returns `.unchanged` when the stored document already had these exact
    /// bytes -- see `Written`.
    pub fn replace(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        doc: *const bson.Document,
        oid_gen: *bson.ObjectIdGen,
    ) !Written {
        return self.upsert(db_name, coll_name, doc, oid_gen, .replace);
    }

    /// The same write, told to a watcher as an `update`.
    ///
    /// The engine cannot tell the two apart -- a document with these bytes
    /// replaces the one that was there either way -- but a change stream must,
    /// because `update` and `replace` are different `operationType`s and a
    /// client acts on them differently. So the verb comes from the caller, which
    /// is the only place that knows whether operators or a whole document did
    /// it.
    pub fn update_in_place(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        doc: *const bson.Document,
        oid_gen: *bson.ObjectIdGen,
    ) !Written {
        return self.upsert(db_name, coll_name, doc, oid_gen, .update);
    }

    /// One document's built entries for one index, tracked so a failure
    /// anywhere before the log append frees them all.
    const Built = struct {
        built: index.BuiltEntries,
        ix: *index.Index,
    };

    /// Shared body of `insert` and `replace`: they differ only in how an
    /// existing _id is treated. Logs (and syncs) the new document before it
    /// becomes visible in memory.
    fn upsert(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        doc: *const bson.Document,
        oid_gen: *bson.ObjectIdGen,
        /// The verb a *watcher* is told, which is finer than the write needs:
        /// `.replace` and `.update` are one operation here and two
        /// `operationType`s on a change stream. Everything below therefore asks
        /// `!= .insert` rather than `== .replace` -- an update overwrites an
        /// existing document exactly as a replacement does, and reading the
        /// comparison the other way silently turned every operator update into
        /// an insert that failed on a duplicate `_id`.
        mode: feed_mod.Verb,
    ) !Written {
        try self.require_mutation_mode();
        // A request's own bytes when they are already the stored form: `_id`
        // first and nothing `write_doc` would renumber. Re-encoding a document
        // that arrived encoded was a fifth of a bulk insert's engine time.
        const borrowed = doc.raw.len > 0 and doc.pairs.len > 0 and
            std.mem.eql(u8, doc.pairs[0].key, "_id");
        const doc_bytes = if (borrowed) doc.raw else try self.serialize_with_id(doc, oid_gen);
        defer if (!borrowed) self.gpa.free(doc_bytes);
        // mongod's limit, checked before anything is logged: replay refuses a
        // record this large, so storing one made the next open fail.
        if (doc_bytes.len > max_document_bytes) return error.DocumentTooLarge;
        const coll = try self.get_or_create_collection(db_name, coll_name);
        // A document _id materializes a spine; free it right after the key
        // is serialized.
        var id_arena = std.heap.ArenaAllocator.init(self.gpa);
        defer id_arena.deinit();
        const id_value = (try bson.get_at(id_arena.allocator(), doc_bytes, "_id")) orelse unreachable;
        // The canonical encoding, because that is what `_id_` is keyed on. It
        // used to be serialize_value, for a hashmap that no longer exists.
        var id_enc_list: std.ArrayListUnmanaged(u8) = .empty;
        defer id_enc_list.deinit(self.gpa);
        try bson.encode_key(id_value, self.gpa, &id_enc_list);
        const id_enc = id_enc_list.items;
        coll.dup_index = null;

        // 1. Build entries for every index. ParallelArrays escapes here,
        //    before anything is logged or mutated.
        var built_list: std.ArrayListUnmanaged(Built) = .empty;
        defer {
            for (built_list.items) |*b| b.built.deinit(self.gpa);
            built_list.deinit(self.gpa);
        }
        {
            // The implicit _id_ index, through the same protocol: reserved
            // before the log append, inserted infallibly after it. Built
            // *first* so it is checked first below -- MongoDB reports _id_
            // when a write violates both it and a unique secondary.
            var built = try coll.id_index.build_entries(self.gpa, doc_bytes);
            built_list.append(self.gpa, .{ .built = built, .ix = &coll.id_index }) catch |err| {
                built.deinit(self.gpa);
                return err;
            };
        }
        for (coll.indexes.items) |ix| {
            var built = try ix.build_entries(self.gpa, doc_bytes);
            built_list.append(self.gpa, .{ .built = built, .ix = ix }) catch |err| {
                built.deinit(self.gpa);
                return err;
            };
        }

        // A replace that would store the same bytes is not a write at all. It
        // has to be decided here -- after the document is serialized, so the
        // comparison is against what would actually be stored, and before the
        // log append, so a no-op costs no log record, no fsync, no slab bytes
        // and no garbage. `nModified` is the visible half of this: MongoDB
        // counts a document as modified only if the update altered it, so
        // `$set: {x: 11}` on a document already holding `x: 11` is matched and
        // not modified.
        // Kept for the change event below: after the write the old bytes are
        // garbage in the slab, and a watcher's `updateDescription` is the one
        // thing that cannot be recomputed from anything that survives.
        var old_copy: ?[]u8 = null;
        defer if (old_copy) |b| self.gpa.free(b);
        // The offset this document had *before* this write, which is the whole
        // of what a snapshot needs: the bytes are still in the slab until a
        // rebuild or a window takes them, so naming the offset names the
        // version. `null` for an insert, which is how a reader older than the
        // insert is told "not there" rather than shown a document from its
        // future.
        const prev_off: ?u64 = if (mode == .insert) null else coll.id_index.lookup_exact(id_enc);
        if (mode != .insert) {
            if (coll.id_index.lookup_exact(id_enc)) |old_off| {
                const old_bytes = try coll.doc_bytes(old_off);
                if (std.mem.eql(u8, old_bytes, doc_bytes)) return .unchanged;
                if (mode == .update) old_copy = self.gpa.dupe(u8, old_bytes) catch null;
            }
        }
        const old_bytes_for_diff = old_copy;

        // 2. Unique-index checks, _id_ included; a rejected write never
        //    reaches the log. `_id` uniqueness used to be a `docs.contains`
        //    probe here, which the docs map will not be around to answer
        //    (PLAN amendment A3) -- and the tree answers it better, since it
        //    is keyed on the canonical encode_key rather than serialize_value
        //    (A4). Exclude-self is null for an insert: the document has no
        //    entries yet, and passing its offset would hide precisely the
        //    same-_id collision this must catch. For a replace it is the
        //    document's *current* slab offset, since that is what its existing
        //    entries carry -- the new offset does not exist yet.
        const exclude: ?u64 = if (mode != .insert) coll.id_index.lookup_exact(id_enc) else null;
        for (built_list.items) |*b| {
            if (!b.ix.unique) continue;
            b.ix.check_unique(b.built.entries.items, exclude) catch {
                // The implicit index keeps its own error identity, so
                // commands.zig renders E11000 with index "_id_" exactly as
                // before and needs no change; `dup_index` stays null, which is
                // what that rendering treats as "the _id_ index".
                if (b.ix == &coll.id_index) return error.DuplicateKey;
                coll.dup_index = b.ix.name;
                return error.DuplicateKeyIndex;
            };
        }

        // 4. Reserve everything the publish step needs -- tree capacity and
        //    slab room -- as the last fallible work, so nothing after the log
        //    append can fail. The slab reservation used to be absent because
        //    appending to an in-memory ArrayList was the only failure mode; a
        //    file-backed slab can also fail on growth, and failing *after* the
        //    record is durable would report an error for a write the next open
        //    would produce anyway.
        for (built_list.items) |*b| {
            try b.ix.reserve_for(self.gpa, b.built.entries.items);
        }
        self.count_slab_skip(try coll.slab_reserve(self.gpa, record_len(doc_bytes.len)));

        // 5. Log (and sync) before anything becomes visible. The append
        //    takes the log lock; durability (fsync) is the command's commit.
        //    In cluster mode the resolved write is captured for the journal
        //    instead, with the verb a follower must apply.
        if (self.capture) |cap| {
            const action: repl_outcome.Action = if (prev_off == null)
                .insert
            else if (mode == .update) .update else .replace;
            try self.capture_document(cap, coll, db_name, coll_name, action, id_value, doc_bytes, old_bytes_for_diff);
        } else try self.log_append(.upsert, db_name, coll_name, doc_bytes);

        // 6. Replace drops the old document (and its index entries).
        if (mode != .insert) self.evict_doc(coll, id_enc);

        // 7. Publish the document and its entries: copy the bytes into the
        //    slab and record the offset. Infallible from here.
        const off = self.publish_doc_bytes(coll, doc_bytes);
        coll.doc_count += 1;
        for (built_list.items) |*b| {
            if (b.built.multikey) b.ix.multikey = true;
            b.ix.insert_entries(&b.built, off);
        }
        // The write is published; anything the reservations above did not claim
        // is dead. Leaving it promised would grow the file on every write. Every
        // consumer this upsert reserved through, and only those: another
        // collection may be mid-write on another thread.
        self.release_write_reservations(coll);
        self.note_compact();
        self.note_checkpoint();
        if (self.replaying_outcome and self.restoring) return .modified;
        // Published *after* the write is visible and while the collection lock
        // is still held, so an event can never describe a write a concurrent
        // reader cannot yet see, and two writers cannot interleave their events
        // out of order.
        // **What an update changed**, computed here because this is the only
        // place that still holds both documents: the log has the new one and
        // the old bytes are about to be evicted. `updatedFields` carries every
        // path whose value differs, `removedFields` every path that is gone;
        // both are dotted, which is how mongod names a nested change.
        //
        // Only for `.update`: a replacement's event carries the whole document
        // instead, and computing a diff for it would be work nobody reads.
        var desc: std.ArrayListUnmanaged(u8) = .empty;
        defer desc.deinit(self.gpa);
        if (mode == .update) {
            if (old_bytes_for_diff) |old_bytes| {
                self.build_update_description(old_bytes, doc_bytes, &desc) catch desc.clearRetainingCapacity();
            }
        }
        // `{_id: <value>}`, which is every event's `documentKey`. Built here
        // rather than in the feed because this frame is the only place that
        // still has the parsed value.
        var key_doc: std.ArrayListUnmanaged(u8) = .empty;
        defer key_doc.deinit(self.gpa);
        bson.write_doc(&[_]bson.Pair{.{ .key = "_id", .value = id_value }}, self.gpa, &key_doc) catch {};
        // Kept, not discarded: this is the write's identity for the version
        // index the MVCC review designs, and the engine is where a reader will
        // ask for it. Recorded now so that slice 2 has nothing to thread.
        self.last_write_seq = self.feed.publish(self.io, .{
            // The verb is the *command's*, not the engine's: an update whose
            // operators produced these bytes and a replacement that produced
            // the same bytes are one write here and two different events to a
            // watcher, and only the caller knows which happened.
            .verb = mode,
            .db = db_name,
            .coll = coll_name,
            .document_key = key_doc.items,
            .full_document = if (mode == .update) &.{} else doc_bytes,
            .update_description = desc.items,
            .cluster_time = self.clock.read(self.io),
            .wall_ms = std.Io.Timestamp.now(self.io, .real).toMilliseconds(),
        });
        self.doc_versions.note(self.io, db_name, coll_name, id_enc, self.last_write_seq, prev_off);
        return .modified;
    }

    /// Remove a document by its `_id` value. Returns true if it existed.
    /// The serialized-key encoding stays private to the engine.
    pub fn remove_by_id(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        id: bson.Value,
    ) !bool {
        var enc: std.ArrayListUnmanaged(u8) = .empty;
        defer enc.deinit(self.gpa);
        try bson.encode_key(id, self.gpa, &enc);
        return self.remove(db_name, coll_name, enc.items);
    }

    /// Remove by an already-encoded `_id`. Public because a transaction buffers
    /// the encoded key rather than the value: the document the key came from
    /// belongs to a message that is long gone by the time the commit applies it.
    pub fn remove_by_id_key(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        id_enc: []const u8,
    ) !bool {
        try self.require_mutation_mode();
        return self.remove(db_name, coll_name, id_enc);
    }

    /// `id_enc` is `bson.encode_key` of the `_id`.
    fn remove(self: *Engine, db_name: []const u8, coll_name: []const u8, id_enc: []const u8) !bool {
        const db = self.dbs.get(db_name) orelse return false;
        const coll = db.collections.get(coll_name) orelse return false;
        const off = coll.id_index.lookup_exact(id_enc) orelse return false;

        // Log (and sync) the delete before removing it from memory, so the
        // log always describes at least as much as the in-memory state.
        // Replay only reads _id out of a delete record, so log just that
        // rather than a copy of the whole document.
        const id_bytes = try coll.doc_bytes(off);
        var id_arena = std.heap.ArenaAllocator.init(self.gpa);
        defer id_arena.deinit();
        const id_pairs = [_]bson.Pair{.{ .key = "_id", .value = (try bson.get_at(id_arena.allocator(), id_bytes, "_id")) orelse unreachable }};
        var id_doc: std.ArrayListUnmanaged(u8) = .empty;
        defer id_doc.deinit(self.gpa);
        try bson.write_doc(&id_pairs, self.gpa, &id_doc);
        if (self.capture) |cap| {
            try self.capture_operation(cap, .{
                .action = .delete,
                .ns = .{ .db = db_name, .coll = coll_name },
                .collection_id = coll.uuid orelse return error.InvalidCollectionIdentity,
                .key = id_doc.items,
            });
        } else try self.log_append(.delete, db_name, coll_name, id_doc.items);

        // The delete's event, published before the eviction only in the sense
        // that the document's bytes are still readable here: `id_doc` is
        // exactly the `{_id: ...}` the log record carries, which is also the
        // event's `documentKey`.
        const removed_off = off;
        if (self.replaying_outcome and self.restoring) {
            self.evict_doc(coll, id_enc);
            return true;
        }
        self.last_write_seq = self.feed.publish(self.io, .{
            .verb = .delete,
            .db = db_name,
            .coll = coll_name,
            .document_key = id_doc.items,
            .cluster_time = self.clock.read(self.io),
            .wall_ms = std.Io.Timestamp.now(self.io, .real).toMilliseconds(),
        });
        self.doc_versions.note(self.io, db_name, coll_name, id_enc, self.last_write_seq, removed_off);
        self.evict_doc(coll, id_enc);
        // Deletes grow the log too. Without this a delete-heavy workload
        // never compacts, because only upsert and ttl_sweep used to check.
        self.note_compact();
        // And the same omission a second time, found by the churn harness: a
        // checkpoint is what reclaims empty slab windows, and only `upsert`
        // armed one. So deleting half a collection reclaimed nothing until the
        // *rebuild* trigger fired, and the rebuild then reset the window map it
        // would have used -- six rounds of delete-and-refill, six rebuilds, 1 MB
        // reclaimed. Armed where the garbage is made, it is 256 MB.
        self.note_checkpoint();
        return true;
    }

    pub fn get_collection(self: *Engine, db_name: []const u8, coll_name: []const u8) ?*Collection {
        const db = self.dbs.get(db_name) orelse return null;
        return db.collections.get(coll_name);
    }

    pub fn get_doc(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        /// `bson.encode_key` of the `_id`.
        id_enc: []const u8,
    ) ?[]const u8 {
        const coll = self.get_collection(db_name, coll_name) orelse return null;
        const off = coll.id_index.lookup_exact(id_enc) orelse return null;
        return coll.doc_bytes_raw(off);
    }

    /// Create a user, durably. The credential is derived by the caller so that
    /// this function never sees a password -- the record it writes and the table
    /// it fills hold the same thing, and neither holds anything that verifies a
    /// password directly.
    pub fn create_user(
        self: *Engine,
        db_name: []const u8,
        name: []const u8,
        cred: scram_mod.Credential,
        roles: []const u8,
    ) !void {
        try self.require_mutation_mode();
        // Exclude checkpoint through both the WAL append and the table update.
        // A snapshot between them would omit a user while covering its record.
        try self.checkpoint_lock.lock(self.io);
        defer self.checkpoint_lock.unlock(self.io);
        var prepared = try self.users.prepare_add(self.io, db_name, name, cred, roles);
        errdefer prepared.deinit();
        try self.append_user_record(db_name, name, cred, roles);
        self.users.publish_add(self.io, prepared);
    }

    fn append_user_record(
        self: *Engine,
        db_name: []const u8,
        name: []const u8,
        cred: scram_mod.Credential,
        roles: []const u8,
    ) !void {
        var rec: std.ArrayListUnmanaged(u8) = .empty;
        defer rec.deinit(self.gpa);
        try bson.write_doc(&[_]bson.Pair{
            .{ .key = "iterations", .value = .{ .int32 = @intCast(cred.iterations) } },
            .{ .key = "salt", .value = .{ .binary = .{ .subtype = 0, .data = cred.salt_bytes() } } },
            .{ .key = "storedKey", .value = .{ .binary = .{ .subtype = 0, .data = cred.stored() } } },
            .{ .key = "serverKey", .value = .{ .binary = .{ .subtype = 0, .data = cred.server() } } },
            .{ .key = "roles", .value = .{ .binary = .{ .subtype = 0, .data = roles } } },
        }, self.gpa, &rec);
        try self.log_append(.user, db_name, name, rec.items);
    }

    /// Full replacement using the existing user WAL record. Prepare role bytes
    /// before appending, then replace without allocation while excluding checkpoint.
    pub fn update_user(
        self: *Engine,
        db_name: []const u8,
        name: []const u8,
        cred: scram_mod.Credential,
        roles: []const u8,
    ) !void {
        try self.require_mutation_mode();
        try self.checkpoint_lock.lock(self.io);
        defer self.checkpoint_lock.unlock(self.io);
        if (self.users.credential(self.io, db_name, name) == null) return error.UserNotFound;
        const owned = try self.gpa.dupe(u8, roles);
        errdefer self.gpa.free(owned);
        try self.append_user_record(db_name, name, cred, roles);
        const replaced = self.users.replace_owned(self.io, db_name, name, cred, owned);
        assert_msg(replaced, "a user vanished while checkpoint_lock excluded user mutation");
    }

    /// Drop a user. Logged as a record with an empty document, which is how the
    /// drops already spell "this is gone" -- replay reads the absence of keys.
    pub fn drop_user(self: *Engine, db_name: []const u8, name: []const u8) !bool {
        try self.require_mutation_mode();
        try self.checkpoint_lock.lock(self.io);
        defer self.checkpoint_lock.unlock(self.io);
        if (self.users.credential(self.io, db_name, name) == null) return false;
        try self.log_append(.user, db_name, name, &empty_doc);
        return self.users.remove(self.io, db_name, name);
    }

    pub const RenameError = error{ SourceMissing, TargetExists };

    /// Move a collection to another name, and possibly to another database --
    /// mongod allows both through one command and so does this.
    ///
    /// The move is a catalog operation and nothing else: the documents stay
    /// where they are in the slab, the indexes stay attached to the same
    /// `*Collection`, and no offset changes. That is what makes it cheap here and
    /// what makes it *safe* -- a rename that rewrote documents would have to
    /// renumber every index leaf (PLAN amendment A3).
    ///
    /// Logged before the catalog moves, like every drop: a rename the client was
    /// told about has to survive the next open, and replay must make the same
    /// decision about an existing target rather than re-decide it.
    pub fn rename_collection(
        self: *Engine,
        from_db: []const u8,
        from_coll: []const u8,
        to_db: []const u8,
        to_coll: []const u8,
        drop_target: bool,
    ) !void {
        try self.require_mutation_mode();
        const src = self.dbs.getPtr(from_db) orelse return error.SourceMissing;
        if (!src.collections.contains(from_coll)) return error.SourceMissing;
        if (self.get_collection(to_db, to_coll) != null) {
            if (!drop_target) return error.TargetExists;
        }

        var rec: std.ArrayListUnmanaged(u8) = .empty;
        defer rec.deinit(self.gpa);
        try bson.write_doc(&[_]bson.Pair{
            .{ .key = "toDb", .value = .{ .string = to_db } },
            .{ .key = "toColl", .value = .{ .string = to_coll } },
            .{ .key = "dropTarget", .value = .{ .bool = drop_target } },
        }, self.gpa, &rec);
        try self.log_append(.rename, from_db, from_coll, rec.items);

        try self.rename_in_catalog(from_db, from_coll, to_db, to_coll);

        // Cursors hold namespace *names*, so one open on the old name can never
        // answer again; killing them is what turns that into an error the client
        // sees rather than an empty batch. The version index is keyed by name
        // too, and a snapshot of a namespace that no longer exists is not a
        // snapshot of anything.
        _ = self.cursors.kill_namespace(self.io, from_db, from_coll);
        self.doc_versions.forget_namespace(self.io, from_db, from_coll);
        if (self.replaying_outcome and self.restoring) return;

        const ct = self.clock.read(self.io);
        const wall = std.Io.Timestamp.now(self.io, .real).toMilliseconds();
        // **Two events, and the second closes every stream on the old name** --
        // the same pair a drop publishes, because to a watcher of the old
        // namespace a rename is a disappearance. `to` is what tells it where the
        // documents went.
        self.last_write_seq = self.feed.publish(self.io, .{
            .verb = .rename,
            .db = from_db,
            .coll = from_coll,
            .to_db = to_db,
            .to_coll = to_coll,
            .cluster_time = ct,
            .wall_ms = wall,
        });
        self.last_write_seq = self.feed.publish(self.io, .{
            .verb = .invalidate,
            .db = from_db,
            .coll = from_coll,
            .cluster_time = ct,
            .wall_ms = wall,
        });
        self.note_compact();
    }

    /// The catalog half, shared with replay so the two cannot disagree.
    fn rename_in_catalog(
        self: *Engine,
        from_db: []const u8,
        from_coll: []const u8,
        to_db: []const u8,
        to_coll: []const u8,
    ) !void {
        // The target goes first: `drop_target` was decided by the caller, and by
        // here the decision is made.
        if (self.dbs.getPtr(to_db)) |dst| {
            if (dst.collections.fetchRemove(to_coll)) |old| {
                self.free_collection(old.value);
                self.gpa.free(old.key);
            }
        }
        const src = self.dbs.getPtr(from_db) orelse return error.SourceMissing;
        const moved = src.collections.fetchRemove(from_coll) orelse return error.SourceMissing;
        errdefer {
            // Put it back rather than lose it: a failure between the two halves
            // would otherwise drop a collection the log says was renamed.
            src.collections.put(self.gpa, moved.key, moved.value) catch {};
        }
        const dst_db = self.dbs.getPtr(to_db) orelse blk: {
            const key = try self.gpa.dupe(u8, to_db);
            errdefer self.gpa.free(key);
            try self.dbs.put(self.gpa, key, .{ .collections = .empty });
            break :blk self.dbs.getPtr(to_db).?;
        };
        const new_key = try self.gpa.dupe(u8, to_coll);
        errdefer self.gpa.free(new_key);
        try dst_db.collections.put(self.gpa, new_key, moved.value);
        self.gpa.free(moved.key);
        // A rename is a layout change to every cursor that saved a position:
        // the namespace it recorded is gone.
        self.layout_epoch_seq += 1;
        moved.value.layout_epoch = self.layout_epoch_seq;
    }

    pub fn drop_collection(self: *Engine, db_name: []const u8, coll_name: []const u8) !bool {
        try self.require_mutation_mode();
        // This frees a `*Collection` that any other fiber may be holding a
        // pointer to, and it takes no lock of its own -- the catalog lock held
        // exclusively is what makes that safe, and it is the caller's to hold.
        // Asserted rather than commented: the comment was there and one caller
        // still did not hold it. `drop_collection_replay` is the twin for the
        // one caller that legitimately holds nothing, because replay runs
        // before the engine is reachable.
        assert_msg(self.catalog_guarded(), "dropped a collection without the catalog lock");
        const db = self.dbs.getPtr(db_name) orelse return false;
        if (!db.collections.contains(coll_name)) return false;
        // Logged *before* the namespace goes, so a drop the client was told
        // about survives the next open. Nothing was logged at all before this,
        // and the consequence was as bad as it sounds: replay rebuilt the
        // collection from the records still in the log and handed back every
        // document, indexes included. `dropDatabase` did the same.
        try self.log_append(.drop_collection, db_name, coll_name, &empty_doc);
        const removed = db.collections.fetchRemove(coll_name) orelse return false;
        self.free_collection(removed.value);
        self.gpa.free(removed.key);
        if (self.replaying_outcome and self.restoring) return true;
        // **Two events, and the second one closes every stream on this
        // namespace.** `drop` carries an `ns` and no `documentKey`;
        // `invalidate` carries neither. Measured -- nothing about the two
        // suggests the asymmetry.
        //
        // The invalidate is an entry in the feed rather than a flag on a
        // cursor, which is what makes it reach a reader that is parked in
        // `getMore` right now: waking it is the same mechanism as delivering a
        // document to it.
        const ct = self.clock.read(self.io);
        const wall = std.Io.Timestamp.now(self.io, .real).toMilliseconds();
        self.last_write_seq = self.feed.publish(self.io, .{
            .verb = .drop,
            .db = db_name,
            .coll = coll_name,
            .cluster_time = ct,
            .wall_ms = wall,
        });
        self.doc_versions.forget_namespace(self.io, db_name, coll_name);
        self.last_write_seq = self.feed.publish(self.io, .{
            .verb = .invalidate,
            .db = db_name,
            .coll = coll_name,
            .cluster_time = ct,
            .wall_ms = wall,
        });
        // A cursor on this namespace is already safe -- it holds names, so its
        // next getMore finds nothing to lock -- but reaping here frees the slots
        // now instead of at the idle timeout, and keeps the open-cursor metric
        // describing cursors that can still return something.
        _ = self.cursors.kill_namespace(self.io, db_name, coll_name);
        return true;
    }

    /// The two halves of a drop that replay needs and the command path does
    /// not: no log record (the record being replayed *is* the drop) and no
    /// cursor reaping (a replay has no cursors to reap).
    fn drop_collection_replay(self: *Engine, db_name: []const u8, coll_name: []const u8) bool {
        const db = self.dbs.getPtr(db_name) orelse return false;
        const removed = db.collections.fetchRemove(coll_name) orelse return false;
        self.free_collection(removed.value);
        self.gpa.free(removed.key);
        return true;
    }

    fn drop_database_replay(self: *Engine, db_name: []const u8) bool {
        var removed = self.dbs.fetchRemove(db_name) orelse return false;
        self.free_db(&removed.value);
        self.gpa.free(removed.key);
        return true;
    }

    pub fn drop_database(self: *Engine, db_name: []const u8) !bool {
        try self.require_mutation_mode();
        if (!self.dbs.contains(db_name)) return false;
        try self.log_append(.drop_database, db_name, "", &empty_doc);
        var removed = self.dbs.fetchRemove(db_name) orelse return false;
        self.free_db(&removed.value);
        self.gpa.free(removed.key);
        _ = self.cursors.kill_namespace(self.io, db_name, null);
        return true;
    }

    /// Build and register a secondary index from a spec document
    /// ({key, name, unique?, sparse?}). The create record is written only
    /// after the index builds over the existing documents and passes
    /// uniqueness, so a rejected create persists nothing. Returns the new
    /// index (or the existing one when the spec matches — idempotent).
    pub fn create_index(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        spec_doc: *const bson.Document,
    ) !*index.Index {
        try self.require_mutation_mode();
        const coll = try self.get_or_create_collection(db_name, coll_name);
        const parsed = try index.parse_spec(self.gpa, self.pager, spec_doc);
        // Boxed before anything is built into it, so publishing is a pointer
        // append rather than a struct copy. An Index will own a mapping once
        // the arena is file-backed, and copying one then would duplicate that
        // ownership.
        const ix = self.gpa.create(index.Index) catch |err| {
            var dead = parsed;
            dead.deinit(self.gpa);
            return err;
        };
        ix.* = parsed;
        var committed = false;
        // Runs on every return path (including the idempotent no-op): the
        // parsed spec is only owned by the collection once committed.
        defer if (!committed) {
            ix.deinit(self.gpa);
            self.gpa.destroy(ix);
        };

        if (coll.find_index(ix.name)) |existing| {
            if (index.Index.spec_equal(existing, ix)) return existing;
            // mongod splits the two, measured: a differing option under the
            // same name is IndexOptionsConflict (85), and a differing
            // *filter* is IndexKeySpecsConflict (86) -- the filter is part of
            // which documents the index is over, not of how it behaves.
            const filter_differs = (existing.partial == null) != (ix.partial == null) or
                (existing.partial != null and bson.compare(
                    .{ .doc = existing.partial.?.pairs },
                    .{ .doc = ix.partial.?.pairs },
                ) != .eq);
            return if (filter_differs) error.IndexKeySpecsConflict else error.IndexOptionsConflict;
        }

        // Build entries over the existing documents (the index is not
        // exposed until the end, so mutating it is safe). Entries are
        // appended unsorted and ordered once at the end — inserting each
        // document into a sorted array memmoves the tail every time, which
        // is what made this quadratic. On any failure the deferred
        // ix.deinit frees every appended key. Nothing is persisted.
        var doc_it = coll.id_index.iter();
        while (doc_it.next()) |entry| {
            try ix.append_doc_entries(self.gpa, try coll.doc_bytes(entry.off), entry.off);
        }
        _ = try ix.finish_bulk(self.gpa, true);
        self.pager.release_reservation(&ix.hold);

        // Reserve the collection slot, then persist and publish.
        try coll.indexes.ensureUnusedCapacity(self.gpa, 1);
        var spec_bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer spec_bytes.deinit(self.gpa);
        try ix.write_spec(self.gpa, &spec_bytes);
        try self.log_append(.index_create, db_name, coll_name, spec_bytes.items);

        coll.indexes.appendAssumeCapacity(ix);
        committed = true;
        return ix;
    }

    /// Remove a secondary index by name, persisting a drop record first.
    /// Returns false when no such index exists.
    pub fn drop_index(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        index_name: []const u8,
    ) !bool {
        try self.require_mutation_mode();
        const db = self.dbs.get(db_name) orelse return false;
        const coll = db.collections.get(coll_name) orelse return false;
        if (coll.find_index(index_name) == null) return false;

        const name_pairs = [_]bson.Pair{.{ .key = "name", .value = .{ .string = index_name } }};
        var name_doc: std.ArrayListUnmanaged(u8) = .empty;
        defer name_doc.deinit(self.gpa);
        try bson.write_doc(&name_pairs, self.gpa, &name_doc);
        try self.log_append(.index_drop, db_name, coll_name, name_doc.items);

        _ = coll.remove_index(self.gpa, index_name);
        return true;
    }

    /// Delete every document expired as of `now_ms` (Unix milliseconds)
    /// under some TTL index, and return how many were deleted. Callers must
    /// hold the write lock; the server's monitor coroutine (src/server.zig)
    /// is the only caller in production, tests call it with a fixed clock.
    ///
    /// Each expiry goes through `remove`, so it is logged and fsynced like
    /// any other delete and survives a restart. Expiry is therefore coarse
    /// by design (as in MongoDB): an expired document stays visible until
    /// the next sweep.
    pub fn ttl_sweep(self: *Engine, now_ms: i64) !usize {
        var deleted: usize = 0;
        // Catalog lock for the whole sweep (the collection pointers stay
        // valid); each collection is swept under its own write lock, one at
        // a time, never two at once.
        try self.catalog_lock.lockShared(self.io);
        defer self.catalog_lock.unlockShared(self.io);
        var db_it = self.dbs.iterator();
        while (db_it.next()) |db_entry| {
            var coll_it = db_entry.value_ptr.collections.iterator();
            while (coll_it.next()) |coll_entry| {
                const coll = coll_entry.value_ptr.*;
                deleted += try self.ttl_sweep_coll(coll, now_ms, db_entry.key_ptr.*, coll_entry.key_ptr.*);
            }
        }
        // A TTL-only workload never reaches the threshold checks in `upsert`,
        // so the log would otherwise grow without bound and nothing would ever
        // reclaim the slab the expired documents left behind.
        if (deleted > 0) {
            self.note_compact();
            self.note_checkpoint();
        }
        return deleted;
    }

    /// Sweep one collection under its write lock; the lock is released on
    /// every return path. Returns how many documents were removed.
    fn ttl_sweep_coll(
        self: *Engine,
        coll: *Collection,
        now_ms: i64,
        db_name: []const u8,
        coll_name: []const u8,
    ) !usize {
        try coll.lock.lock(self.io);
        defer coll.lock.unlock(self.io);
        // Offsets, collected before any removal. They are values, so unlike
        // the id slices this used to dupe -- which aliased a docs-map key that
        // `remove` would free out from under the rest of the batch -- there is
        // nothing to own here. Collect-then-remove still matters, because the
        // iterator below aliases tree pages that removal reshapes.
        var offs: std.ArrayListUnmanaged(u64) = .empty;
        defer offs.deinit(self.gpa);

        for (coll.indexes.items) |ix| {
            const ttl = ix.ttl orelse continue;
            const cutoff: i128 = @as(i128, now_ms) - @as(i128, ttl) * 1000;
            // bson compare order ranks datetime above null, numbers
            // and strings and below only timestamp and maxKey, so
            // datetimes form a contiguous band in the encoded key
            // order: seek the minimum datetime and stop when the
            // leading type changes or the cutoff is passed.
            const min_dt = [_]u8{ bson.encoded_datetime_tag, 0, 0, 0, 0, 0, 0, 0, 0 };
            var it = ix.seek(&min_dt);
            while (it.next()) |e| {
                const ms = bson.encoded_leading_datetime(e.key) orelse break;
                if (@as(i128, ms) > cutoff) break;
                try offs.append(self.gpa, e.off);
            }
        }
        if (offs.items.len == 0) return 0;

        // One document can be expired by several entries (an array
        // of dates) or by several TTL indexes.
        std.mem.sort(u64, offs.items, {}, std.sort.asc(u64));
        var w: usize = 1;
        for (offs.items[1..]) |off| {
            if (off != offs.items[w - 1]) {
                offs.items[w] = off;
                w += 1;
            }
        }
        offs.items.len = w;

        // `remove` works by _id, so recover each one from the document its
        // offset names. get_at materializes a spine, hence the arena; the slab
        // is untouched by the removals, so the bytes stay valid throughout.
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        var removed: usize = 0;
        for (offs.items) |off| {
            const id_value = (try bson.get_at(arena.allocator(), try coll.doc_bytes(off), "_id")) orelse continue;
            var enc: std.ArrayListUnmanaged(u8) = .empty;
            try bson.encode_key(id_value, arena.allocator(), &enc);
            if (try self.remove(db_name, coll_name, enc.items)) removed += 1;
        }
        return removed;
    }

    pub fn database_names(self: *Engine, out: *std.ArrayListUnmanaged([]const u8)) !void {
        var it = self.dbs.iterator();
        while (it.next()) |entry| try out.append(self.gpa, entry.key_ptr.*);
    }

    /// Whether a database holds no collections at all. `listDatabases` reports
    /// it, and it is not the same question as holding no documents.
    pub fn database_is_empty(self: *Engine, db_name: []const u8) bool {
        const database = self.dbs.get(db_name) orelse return true;
        return database.collections.count() == 0;
    }

    pub fn collection_names(
        self: *Engine,
        db_name: []const u8,
        out: *std.ArrayListUnmanaged([]const u8),
    ) !void {
        const db = self.dbs.get(db_name) orelse return;
        var it = db.collections.iterator();
        while (it.next()) |entry| try out.append(self.gpa, entry.key_ptr.*);
    }

    // -- internals -----------------------------------------------------------

    /// A redo-mode Engine mutates only by applying a journaled outcome or while
    /// a cluster write command's capture is armed.
    fn require_mutation_mode(self: *const Engine) !void {
        if (self.log.snapshot_builder and (!self.restoring or !self.replaying_outcome)) {
            return error.SnapshotBuilderOnly;
        }
        if (self.log.redo_enabled and !self.replaying_outcome and self.capture == null) {
            return error.UnjournaledMutation;
        }
    }

    pub fn get_or_create_collection(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
    ) !*Collection {
        if (self.log.snapshot_builder and !self.replaying_outcome) return error.SnapshotBuilderOnly;
        if (self.log.redo_enabled and !self.restoring and !self.replaying_outcome and
            self.capture == null and
            self.get_collection(db_name, coll_name) == null) return error.UnjournaledMutation;
        const db = self.dbs.getPtr(db_name) orelse {
            // Creating, so the same rule `drop_collection` states: the maps may
            // only be mutated by a fiber holding the catalog exclusively. A
            // *lookup* that finds what it wanted is fine under the shared lock
            // every command already holds, which is why the assertion is on the
            // two creating branches and not at the top of the function.
            assert_msg(self.catalog_guarded(), "created a database without the catalog lock");
            const db_key = try self.gpa.dupe(u8, db_name);
            errdefer self.gpa.free(db_key);
            try self.dbs.put(self.gpa, db_key, .{ .collections = .empty });
            return self.get_or_create_collection(db_name, coll_name);
        };
        if (db.collections.get(coll_name)) |coll| return coll;
        assert_msg(self.catalog_guarded(), "created a collection without the catalog lock");
        const coll_key = try self.gpa.dupe(u8, coll_name);
        errdefer self.gpa.free(coll_key);
        const new_coll = try self.gpa.create(Collection);
        errdefer self.gpa.destroy(new_coll);
        self.layout_epoch_seq += 1;
        new_coll.* = try Collection.init(self.gpa, self.pager, self.layout_epoch_seq);
        errdefer new_coll.id_index.deinit(self.gpa);
        try db.collections.ensureUnusedCapacity(self.gpa, 1);
        if (self.log.identity != null and !self.restoring and !self.replaying_outcome) {
            try self.assign_collection_identity(db_name, coll_name, new_coll);
        }
        // No allocation or other fallible work after the identity WAL append.
        db.collections.putAssumeCapacity(coll_key, new_coll);
        return new_coll;
    }

    fn assign_collection_identity(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        coll: *Collection,
    ) !void {
        var uuid: [16]u8 = undefined;
        self.io.random(&uuid);
        if (!materialization.uuid_valid(uuid)) return error.InvalidCollectionIdentity;
        try self.check_collection_identity(uuid);
        // BSON {uuid: Binary(subtype UUID, 16 bytes)}; fixed-width, no allocation.
        var bytes: [32]u8 = @splat(0);
        std.mem.writeInt(u32, bytes[0..4], bytes.len, .little);
        bytes[4] = 5;
        @memcpy(bytes[5..10], "uuid\x00");
        std.mem.writeInt(u32, bytes[10..14], 16, .little);
        bytes[14] = 4;
        @memcpy(bytes[15..31], &uuid);
        try self.log_append(.collection_identity, db_name, coll_name, &bytes);
        coll.uuid = uuid;
    }

    pub fn restore_resolved_collection(
        self: *Engine,
        db_name: []const u8,
        coll_name: []const u8,
        uuid: [16]u8,
    ) !void {
        if (!self.replaying_outcome) return error.RecoveryOnly;
        if (!materialization.uuid_valid(uuid)) return error.InvalidCollectionIdentity;
        if (self.get_collection(db_name, coll_name) != null) {
            return error.ReplicationCollectionExists;
        }
        try self.check_collection_identity(uuid);
        const coll = try self.get_or_create_collection(db_name, coll_name);
        coll.uuid = uuid;
    }

    fn check_collection_identity(self: *Engine, uuid: [16]u8) !void {
        var db_it = self.dbs.valueIterator();
        while (db_it.next()) |database| {
            var coll_it = database.collections.valueIterator();
            while (coll_it.next()) |collection| {
                if (collection.*.uuid) |existing| {
                    if (std.mem.eql(u8, &uuid, &existing)) return error.DuplicateCollectionIdentity;
                }
            }
        }
    }

    fn restore_collection_identity(
        self: *Engine,
        record: storage.Record,
        doc: *const bson.Document,
    ) !void {
        if (self.log.identity == null or record.stmt_key != null or
            record.db.len == 0 or record.coll.len == 0 or doc.pairs.len != 1)
        {
            return error.InvalidCollectionIdentity;
        }
        const binary = switch (doc.get("uuid") orelse return error.InvalidCollectionIdentity) {
            .binary => |value| value,
            else => return error.InvalidCollectionIdentity,
        };
        if (binary.subtype != 4 or binary.data.len != 16) return error.InvalidCollectionIdentity;
        const uuid: [16]u8 = binary.data[0..16].*;
        if (!materialization.uuid_valid(uuid)) return error.InvalidCollectionIdentity;
        try self.check_collection_identity(uuid);
        if (self.get_collection(record.db, record.coll) != null) {
            return error.DuplicateCollectionIdentity;
        }
        const coll = try self.get_or_create_collection(record.db, record.coll);
        coll.uuid = uuid;
    }

    /// Deep-copy a document into engine-owned storage, prepending a
    /// generated ObjectId `_id` when absent.
    /// The canonical bytes of `doc`, with an ObjectId `_id` generated when
    /// absent. The result is owned by the caller.
    /// Public because a transaction buffers documents before any of them
    /// reaches `upsert`, and "how a document gets its `_id`" must have one
    /// definition -- the M3 corpus found the cost of a second one, where an
    /// upsert minted an id the caller's tree never saw.
    pub fn serialize_with_id(
        self: *Engine,
        doc: *const bson.Document,
        oid_gen: *bson.ObjectIdGen,
    ) ![]u8 {
        // `_id` first, always -- generated here, or moved if the client put it
        // later. MongoDB stores it first whatever order it arrives in, and the
        // Node driver arrives in the other order: it fills a missing `_id` by
        // assigning the property, which in JavaScript appends it, so an
        // `insertOne({name, age})` reaches us as `{name, age, _id}`.
        //
        // Two things depend on this beyond field order in results. A replacement
        // keeps `_id` at the front, so storing it elsewhere made replacing a
        // document with itself a byte-level change and therefore a write. And
        // the position is part of the stored bytes, so it has to be settled once,
        // here, rather than by every reader.
        if (doc.pairs.len > 0 and std.mem.eql(u8, doc.pairs[0].key, "_id")) {
            return serialize_doc(self.gpa, doc);
        }
        var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
        defer pairs.deinit(self.gpa);
        if (doc.get("_id")) |id| {
            try pairs.append(self.gpa, .{ .key = "_id", .value = id });
            for (doc.pairs) |p| {
                if (std.mem.eql(u8, p.key, "_id")) continue;
                try pairs.append(self.gpa, p);
            }
        } else {
            const oid = oid_gen.new(self.io);
            try pairs.append(self.gpa, .{ .key = "_id", .value = .{ .object_id = oid } });
            try pairs.appendSlice(self.gpa, doc.pairs);
        }

        var out: std.ArrayListUnmanaged(u8) = .empty;
        defer out.deinit(self.gpa);
        try out.ensureTotalCapacityPrecise(self.gpa, doc.parsed_len + 17);
        try bson.write_doc(pairs.items, self.gpa, &out);
        return out.toOwnedSlice(self.gpa);
    }

    /// Keep the log file at roughly 1.5x the live data, rather than
    /// compacting every fixed number of appended bytes.
    ///
    /// A fixed byte trigger makes total rewrite traffic quadratic: a 1 GB
    /// dataset with a 16 MiB threshold compacts ~64 times, rewriting 1 GB
    /// each time. Triggering on file size relative to the live size makes
    /// successive compactions geometric, so the total bytes rewritten over
    /// the life of the log is O(n) rather than O(n²) — and it bounds the
    /// disk footprint directly, which is what the threshold is really for.
    ///
    /// The other half of the problem is the opposite workload: a pure bulk
    /// insert has no garbage at all, so every compaction rewrites a
    /// perfectly compact file for nothing. `compact` reports how much it
    /// reclaimed; when that is little, we back the baseline off
    /// multiplicatively so a garbage-free log is left alone.
    /// Called at the end of a write command's in-lock section: when the
    /// garbage share crosses the threshold, record that a compaction is
    /// wanted. It runs in the command epilogue, after the collection lock is
    /// released — never inline, since compact takes the collection locks
    /// itself and would deadlock against the caller's.
    /// Arm a checkpoint from the retained sealed bytes, including bytes replayed
    /// on open. The since-open counter alone would miss an old oversized WAL.
    pub fn note_checkpoint(self: *Engine) void {
        assert(self.log.end_pos >= self.log.header_bytes);
        if (self.log.end_pos - self.log.header_bytes < self.checkpoint_threshold) return;
        self.checkpoint_pending.store(true, .release);
    }

    /// Claim a pending checkpoint, if there is one.
    pub fn take_checkpoint(self: *Engine) bool {
        return self.checkpoint_pending.swap(false, .acq_rel);
    }

    fn note_compact(self: *Engine) void {
        // Garbage is measured in the *data file*, not the log. This used to read
        // `log.data_bytes`, which was the right question while the log was the
        // only copy of the data -- but a checkpoint now truncates the log and
        // `truncate_to_header` resets that counter, so the first gate stopped
        // being reachable and compaction silently never fired again. The churn
        // gate caught it: 50% churn over three rounds left the data file at 4.1x
        // the live data, with a trigger that had been dead since the log started
        // being reclaimed.
        //
        // One snapshot, because the second gate is a ratio: reading the two
        // totals separately compares a live figure from one moment against a
        // dead figure from another, and under concurrent writers that is how a
        // rebuild fires on a database that does not want one.
        const c = self.counters();
        // Absolute volume first: a rewrite costs a full copy of the live data,
        // so it is not worth doing for a few kilobytes however bad the ratio.
        if (c.dead_bytes < self.compact_threshold) return;
        // Then the share: the file stays near 1.25x the live data and each
        // rebuild is paid for by the space it reclaims.
        if (!worth_rewriting(c.dead_bytes, c.live_bytes)) return;
        self.compact_pending.store(true, .release);
    }

    /// Whether a compaction is wanted; clears the flag atomically so only one
    /// of several concurrent writers takes the request. `compact` excludes
    /// itself besides, so a caller that wins here still yields to a rewrite
    /// already in progress.
    pub fn take_compact(self: *Engine) bool {
        return self.compact_pending.swap(false, .acq_rel);
    }

    /// Whether a drop asked for its pages back; clears the request.
    pub fn take_reclaim(self: *Engine) bool {
        return self.reclaim_pending.swap(false, .acq_rel);
    }

    /// Two checkpoints: the first retires the image that referenced the freed
    /// pages, the second the fallback that still did, at which point the pager
    /// returns them to the file system. `compact` does the same for a rebuild.
    pub fn reclaim(self: *Engine) !void {
        try self.checkpoint();
        try self.checkpoint();
    }

    /// Re-arm the compaction request. For a caller that took the request but
    /// could not carry it out (a failed or abandoned rewrite), so the garbage
    /// is reconsidered by a later, quieter epilogue instead of being forgotten.
    pub fn request_compact(self: *Engine) void {
        self.compact_pending.store(true, .release);
    }

    /// Rewrite the log with only live documents, atomically swapping the
    /// file. Runs outside every collection lock (called from a write
    /// command's epilogue). The snapshot takes the collection locks one at
    /// a time without the log lock — so a concurrent writer can always
    /// finish its append — then takes the log lock and retries until no
    /// writer appended during the snapshot (detected via the record seq),
    /// which makes the snapshot consistent with what the log contains.
    ///
    /// Only one compaction runs at a time; a second caller returns immediately.
    /// One document's new home during a rebuild: its docs-map key and the offset
    /// it was copied to. Named rather than anonymous so the rebuild and the
    /// repack agree on the type.
    const Moved = struct { off: u64 };

    /// Reclaim what a checkpoint cannot: dead document bytes and abandoned
    /// pages.
    ///
    /// A checkpoint publishes the structures where they already are. It cannot
    /// move a document, because every index leaf holds that document's physical
    /// offset -- so reclaiming a replaced document's bytes means rewriting the
    /// documents *and* every index that points at them, together, which is what
    /// this does.
    ///
    /// It used to rewrite the *log* instead: re-emit every live document into a
    /// fresh log and rename it over the old one. That is now the wrong shape
    /// twice over. The log is no longer where the data lives, and a re-emitted
    /// record carries a sequence that a later watermark can cover, which would
    /// make the next open skip it (PLAN section 4). The log is simply truncated
    /// by the checkpoint at the end.
    pub fn compact(self: *Engine) !void {
        if (self.log.redo_enabled) return error.ReplicationCompactionUnsupported;
        // Claim it, or leave it to the one already running. A caller that loses
        // this race has nothing to do: the winner's rebuild covers its garbage.
        if (self.compacting.swap(true, .acq_rel)) return;
        defer self.compacting.store(false, .release);
        // A rebuild moves every document and frees the pages they left, and an
        // open snapshot may still be sent to one of those by the version index.
        // `reclaim_slabs` pins such pages; a rebuild cannot, so it waits. No
        // re-arm: the next write that finds the garbage over the threshold arms
        // it again, and nothing here has cost a checkpoint.
        if (self.snapshot_floor() != null) return;

        // Reclamation first, because it is the cheap half of the same job: a
        // checkpoint hands back whole windows for the cost of one publish,
        // where a rebuild copies every live byte in the database. Whatever it
        // takes, the per-collection gate below no longer sees, so a collection
        // whose garbage was all in empty windows is not rewritten at all.
        //
        // Belt and braces rather than the mechanism: `remove` and the TTL sweep
        // arm a checkpoint of their own, so reclamation runs on the cadence of
        // garbage production rather than waiting for the rebuild trigger. What
        // this guarantees is only the local ordering -- that whatever the
        // collections are about to be judged on has already had the cheap half
        // applied to it.
        try self.checkpoint();

        try self.catalog_lock.lockShared(self.io);
        var rebuild_err: ?anyerror = null;
        var db_it = self.dbs.iterator();
        outer: while (db_it.next()) |db_entry| {
            var coll_it = db_entry.value_ptr.collections.iterator();
            while (coll_it.next()) |coll_entry| {
                self.rebuild_collection(coll_entry.value_ptr.*) catch |err| {
                    rebuild_err = err;
                    break :outer;
                };
            }
        }
        // Before releasing the catalog, and whether the walk finished or gave up
        // part way: a rebuild resets a collection's totals, so an incremental
        // `dead_bytes` now describes collections that no longer exist in that
        // shape. It used to be zeroed here, which was true only if a repack
        // leaves nothing behind -- it does not. A checkpoint landing mid-rebuild
        // forces the copy's own append cursor up to a system page, and those
        // skipped bytes are as dead as the ones being reclaimed.
        const dead_after = self.sum_dead_bytes();
        self.catalog_lock.unlockShared(self.io);
        self.counter_lock.lockUncancelable(self.io);
        self.dead_bytes = dead_after;
        self.dead_docs = 0;
        self.counter_lock.unlock(self.io);
        if (rebuild_err) |err| return err;

        // Publish the rebuilt layout, which is also what reclaims the log. Until
        // this lands the old pages are still referenced by the previous
        // watermark, so a crash mid-rebuild simply loses the rebuild.
        try self.checkpoint();
        // And again, to walk the pages the rebuild just abandoned the rest of the
        // way down the free list: one publish moves them from `pending` to
        // `hold`, a second from `hold` to `ready`. Without this the space a
        // rebuild reclaims is not reusable until two unrelated checkpoints have
        // happened, so the next rebuild grows the file instead of reusing it --
        // measured as ~1.2x of extra steady-state size under sustained churn.
        //
        // Safe for the same reason the delay exists: what the second publish
        // releases is the pages the *pre-rebuild* image referenced, and that
        // image is no longer the fallback -- the first publish made the rebuilt
        // one current and the one before it the fallback. Both remain intact.
        try self.checkpoint();
    }

    /// Whether rewriting this collection would pay for itself. The caller holds
    /// its lock.
    ///
    /// A rebuild copies a collection's live bytes to reclaim its dead ones, so
    /// the one thing it must not do is copy a collection that has none. It used
    /// to: `compact` walked every collection unconditionally, so garbage in one
    /// paid for a full copy of the other thirty-nine.
    ///
    /// The share is the same one `note_compact` applies to the engine's totals,
    /// and that is what keeps the two from disagreeing. If no collection passes
    /// this test then `dead_i < live_i / 4` for every one of them, so
    /// `sum(dead) < sum(live) / 4` and the engine's trigger could not have fired
    /// either. So a compaction that runs always rebuilds at least one
    /// collection, and cannot spin re-arming itself over garbage no rebuild will
    /// take. An absolute floor per collection would break exactly that: forty
    /// collections each under the floor can sum to well over it.
    fn wants_rebuild(coll: *const Collection) bool {
        assert_msg(
            coll.slab_used >= coll.live_bytes,
            "a collection cannot hold more live bytes than it ever appended",
        );
        return worth_rewriting(coll.slab_used - coll.live_bytes, coll.live_bytes);
    }

    /// dead / (live + dead) at or above ~20%. The one share both the engine's
    /// trigger and the per-collection gate apply, written once so the argument
    /// above -- that a compaction which runs always rebuilds something -- is
    /// enforced by construction rather than by two literals agreeing.
    ///
    /// Bytes rather than document counts, because a rewrite copies bytes: 100k
    /// evicted 40 B documents are not worth the same rebuild as 100k evicted
    /// 16 KiB ones.
    fn worth_rewriting(dead: u64, live: u64) bool {
        return dead > 0 and dead * 4 >= live;
    }

    /// Copy one collection's live documents into fresh extents and rebuild every
    /// index against the new offsets.
    ///
    /// Documents and indexes have to move together: an index leaf holds a
    /// physical offset, so a document that moves without its indexes being
    /// rebuilt is a stale entry pointing at whatever now occupies those bytes.
    ///
    fn rebuild_collection(self: *Engine, coll: *Collection) !void {
        try coll.lock.lock(self.io);
        defer coll.lock.unlock(self.io);
        if (!wants_rebuild(coll)) return;

        var old_extents = try self.gpa.alloc(pgr.Extent, coll.slab_runs.items.len);
        defer self.gpa.free(old_extents);
        for (coll.slab_runs.items, 0..) |r, i| old_extents[i] = .{ .first = r.first, .pages = r.pages };
        var moved: std.ArrayListUnmanaged(Moved) = .empty;
        defer moved.deinit(self.gpa);
        try moved.ensureTotalCapacity(self.gpa, @intCast(coll.doc_count));

        // **No way back from here.** The runs and counters are reset and the
        // indexes are rebuilt in place, so a failure part way -- a full disk in
        // `slab_reserve`, say -- left an `_id_` index naming offsets no run owned,
        // and the next delete of one tripped an always-on assert, on every open
        // after the next checkpoint published it. `compact` checkpointed just
        // before this, so the image on disk and the log hold every committed
        // write: stopping here loses nothing, and the restart rebuilds memory
        // from them.
        self.rebuild_moved(coll, old_extents, &moved) catch |err| std.debug.panic(
            "compaction failed after it began moving documents ({s}); the last " ++
                "checkpoint and the log are intact -- restart to recover",
            .{@errorName(err)},
        );

        // Every document has moved, so every offset an open cursor is holding
        // now names different bytes. Bumped last, after the rebuild can no
        // longer fail: a cursor invalidated by a rebuild that then errored out
        // would have been invalidated for nothing.
        self.layout_epoch_seq += 1;
        coll.layout_epoch = self.layout_epoch_seq;
        self.counter_lock.lockUncancelable(self.io);
        self.compactions += 1;
        self.counter_lock.unlock(self.io);
    }

    /// The half of `rebuild_collection` that cannot be undone: a fresh slab,
    /// every document copied into it, every index rebuilt from the new offsets.
    fn rebuild_moved(
        self: *Engine,
        coll: *Collection,
        old_extents: []const pgr.Extent,
        moved: *std.ArrayListUnmanaged(Moved),
    ) !void {
        // Fresh slab. The old extents stay allocated until the free list
        // releases them, two generations on.
        coll.free_runs(self.gpa);
        coll.slab_tail = 0;
        coll.slab_end = 0;
        coll.slab_used = 0;
        coll.live_bytes = 0;
        // The rebuild is the one place the located and unlocated halves are
        // both reset: every byte it copies is live, so a fresh slab has no
        // garbage to place. Anything the copy skips is marked as it happens.
        coll.dead_unlocated = 0;

        // The `_id_` tree is the enumeration, and it is in key order -- so the
        // new slab ends up ordered and a later scan reads it sequentially.
        var it = coll.id_index.iter();
        while (it.next()) |entry| {
            const bytes = doc_bytes_in(self.pager, entry.off);
            // The skips are dropped rather than charged: this collection's
            // totals were reset above and `compact` recomputes the engine's from
            // what the rebuild leaves behind.
            _ = try coll.slab_reserve(self.gpa, record_len(bytes.len));
            const appended = coll.slab_append(bytes, stored_trailer(self.pager, entry.off, bytes.len));
            self.pager.release_reservation(&coll.hold);
            try moved.append(self.gpa, .{ .off = appended.off });
        }

        // Rebuild every index from the new offsets, bulk-packed.
        try self.repack_index(coll, &coll.id_index, moved.items);
        for (coll.indexes.items) |ix| try self.repack_index(coll, ix, moved.items);

        for (old_extents) |e| try self.pager.free_pages(e.first, e.pages);
    }

    /// What the slab is doing, for `serverStatus`. Collections under the same
    /// catalog-then-collection order everything else uses.
    ///
    /// It exists because the milestone's own gate cannot be read without it. A
    /// steady-state size ratio can look healthy while reclamation does nothing
    /// -- the file grows, a rebuild periodically halves it, and the average
    /// comes out fine. `reclaimed_bytes` climbing while `alloc_tail` stays put
    /// is the shape that says the free list is load-bearing; either one alone
    /// says very little.
    pub const SlabStats = struct {
        live_bytes: u64 = 0,
        dead_bytes: u64 = 0,
        slab_bytes: u64 = 0,
        reclaimed_bytes: u64 = 0,
        slab_runs: u64 = 0,
        /// Bytes, like every other figure here. Pages would make a reader
        /// outside the process supply `page_size` from somewhere, and the
        /// harness that reads this is a Node script.
        free_ready_bytes: u64 = 0,
        alloc_tail_bytes: u64 = 0,
        compactions: u64 = 0,
    };

    /// What `collStats` reports about one collection. Bytes throughout.
    ///
    /// Every figure here is a counter the engine already maintains, which is
    /// why this is a read and not a scan: `doc_count` exists because the
    /// compaction trigger needs it, `live_bytes` and `slab_used` because the
    /// reclamation accounting is asserted against them. A `collStats` that had
    /// to walk a collection would be a different kind of command -- one an
    /// operator learns not to run.
    pub const CollStats = struct {
        doc_count: u64 = 0,
        /// Live document bytes: mongod's `size`, and `dataSize` when summed.
        data_size: u64 = 0,
        /// Slab this collection has taken and not given back: mongod's
        /// `storageSize`. Larger than `data_size` by exactly the garbage a
        /// rebuild would reclaim.
        storage_size: u64 = 0,
        /// That garbage. mongod calls it `freeStorageSize` and means the same
        /// thing: bytes the file holds that hold nothing.
        free_storage: u64 = 0,
        /// Including `_id_`, which is how mongod counts `nindexes`.
        index_count: u32 = 0,
        index_bytes: u64 = 0,
    };

    /// Caller holds this collection's lock; shared is enough.
    pub fn collection_stats(coll: *const Collection) CollStats {
        var out: CollStats = .{
            .doc_count = coll.doc_count,
            .data_size = coll.live_bytes,
            .storage_size = coll.slab_used,
            .index_count = @intCast(coll.indexes.items.len + 1),
            .index_bytes = coll.id_index.stored_bytes(),
        };
        assert_msg(coll.slab_used >= coll.live_bytes, "the slab cannot hold more live bytes than it has");
        out.free_storage = coll.slab_used - coll.live_bytes;
        for (coll.indexes.items) |ix| out.index_bytes += ix.stored_bytes();
        return out;
    }

    /// The same, summed over a database. `collections` counts them; the rest add.
    pub const DbStats = struct {
        collections: u64 = 0,
        objects: u64 = 0,
        data_size: u64 = 0,
        storage_size: u64 = 0,
        free_storage: u64 = 0,
        indexes: u64 = 0,
        index_bytes: u64 = 0,
    };

    /// Takes the catalog lock shared and each collection's in turn -- one at a
    /// time, never two at once, which is the discipline `Collection.lock`
    /// documents and the reason this needs no lock order.
    ///
    /// A database that does not exist is not an error here: it reports zeros,
    /// which is what mongod answers, and `collections: 0` is how a caller tells
    /// that apart from an empty one.
    pub fn database_stats(self: *Engine, db_name: []const u8) DbStats {
        self.catalog_lock.lockSharedUncancelable(self.io);
        defer self.catalog_lock.unlockShared(self.io);
        return self.database_stats_locked(db_name);
    }

    /// `{updatedFields: {...}, removedFields: [...], truncatedArrays: []}` for
    /// two versions of one document.
    ///
    /// Paths are dotted into subdocuments, which is what mongod reports and
    /// what a client parses: setting `a.b` reports `{"a.b": 2}` and not
    /// `{a: {b: 2, c: 1}}`. The coarser answer this used to give was never
    /// wrong -- a client re-reading the field saw the same value -- but it made
    /// a watcher that diffs `updatedFields` believe every sibling of the
    /// changed field had changed too.
    pub fn build_update_description(
        self: *Engine,
        old_bytes: []const u8,
        new_bytes: []const u8,
        out: *std.ArrayListUnmanaged(u8),
    ) !void {
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        const a = arena.allocator();
        // Borrowed: both outlive the diff, and copying every string of two
        // whole documents to compare them was half of an update's CPU.
        const old_pairs = try bson.spine(a, old_bytes);
        const new_pairs = try bson.spine(a, new_bytes);

        var updated: std.ArrayListUnmanaged(bson.Pair) = .empty;
        var removed: std.ArrayListUnmanaged(bson.Value) = .empty;
        try diff_pairs(a, old_pairs, new_pairs, "", &updated, &removed, 0);
        const pairs = try a.alloc(bson.Pair, 3);
        pairs[0] = .{ .key = "updatedFields", .value = .{ .doc = updated.items } };
        pairs[1] = .{ .key = "removedFields", .value = .{ .array = removed.items } };
        // Always present and always empty: this engine never truncates an array
        // in place, so there is nothing to report and mongod sends the field
        // regardless.
        pairs[2] = .{ .key = "truncatedArrays", .value = .{ .array = &.{} } };
        try bson.write_doc(pairs, self.gpa, out);
    }

    /// One level of the diff, dotted into subdocuments.
    ///
    /// Two rules decide the shape, and both are mongod's. A field present in
    /// both versions and a *document* in both is descended into, so only the
    /// leaves that changed are reported. Anything else that differs is reported
    /// whole at its own path -- including an array, and including a field whose
    /// type changed, because "this array is now that array" is the honest
    /// summary of a change this engine does not track element by element.
    ///
    /// `depth` is bounded for the reason every walk over client input in this
    /// repository is: a document nested past it reports the subtree whole,
    /// which is the coarser answer rather than a wrong one.
    fn diff_pairs(
        a: std.mem.Allocator,
        old_pairs: []const bson.Pair,
        new_pairs: []const bson.Pair,
        prefix: []const u8,
        updated: *std.ArrayListUnmanaged(bson.Pair),
        removed: *std.ArrayListUnmanaged(bson.Value),
        depth: usize,
    ) !void {
        const max_depth = 16;
        for (new_pairs) |p| {
            const path = if (prefix.len == 0)
                p.key
            else
                try std.fmt.allocPrint(a, "{s}.{s}", .{ prefix, p.key });
            const before = bson.get_pair(old_pairs, p.key);
            if (before == null) {
                try updated.append(a, .{ .key = path, .value = p.value });
                continue;
            }
            if (bson.compare(before.?, p.value) == .eq) continue;
            if (before.? == .doc and p.value == .doc and depth < max_depth) {
                try diff_pairs(a, before.?.doc, p.value.doc, path, updated, removed, depth + 1);
                continue;
            }
            try updated.append(a, .{ .key = path, .value = p.value });
        }
        for (old_pairs) |p| {
            const still = bson.get_pair(new_pairs, p.key);
            // A field that survived is not removed, and one that survived as a
            // document has already had its own removals reported by the descent
            // above.
            if (still != null) continue;
            const path = if (prefix.len == 0)
                p.key
            else
                try std.fmt.allocPrint(a, "{s}.{s}", .{ prefix, p.key });
            try removed.append(a, .{ .string = path });
        }
    }

    /// The same, for a caller that already holds the catalog lock -- which is
    /// every command that declares one. Taking it twice from one fiber is not
    /// safe to assume of an RwLock with a writer queued behind it, so the split
    /// is the lock discipline rather than a convenience.
    pub fn database_stats_locked(self: *Engine, db_name: []const u8) DbStats {
        var out: DbStats = .{};
        const database = self.dbs.get(db_name) orelse return out;
        var it = database.collections.iterator();
        while (it.next()) |entry| {
            const coll = entry.value_ptr.*;
            coll.lock.lockSharedUncancelable(self.io);
            defer coll.lock.unlockShared(self.io);
            const s = collection_stats(coll);
            out.collections += 1;
            out.objects += s.doc_count;
            out.data_size += s.data_size;
            out.storage_size += s.storage_size;
            out.free_storage += s.free_storage;
            out.indexes += s.index_count;
            out.index_bytes += s.index_bytes;
        }
        return out;
    }

    pub fn slab_stats(self: *Engine) SlabStats {
        var out: SlabStats = .{};
        self.catalog_lock.lockSharedUncancelable(self.io);
        var db_it = self.dbs.iterator();
        while (db_it.next()) |db_entry| {
            var coll_it = db_entry.value_ptr.collections.iterator();
            while (coll_it.next()) |ce| {
                const coll = ce.value_ptr.*;
                coll.lock.lockSharedUncancelable(self.io);
                defer coll.lock.unlockShared(self.io);
                out.live_bytes += coll.live_bytes;
                out.slab_bytes += coll.slab_used;
                out.slab_runs += coll.slab_runs.items.len;
            }
        }
        self.catalog_lock.unlockShared(self.io);
        // From the collections rather than the engine's running total, so this
        // is the same figure `write_catalog` asserts against rather than a
        // second opinion about it.
        assert_msg(out.slab_bytes >= out.live_bytes, "the slab cannot hold more live bytes than it has");
        out.dead_bytes = out.slab_bytes - out.live_bytes;
        out.free_ready_bytes = @as(u64, self.pager.free_ready_pages()) << pgr.page_shift;
        out.alloc_tail_bytes = self.pager.allocated_bytes();
        const c = self.counters();
        out.compactions = c.compactions;
        out.reclaimed_bytes = c.reclaimed_bytes;
        return out;
    }

    /// The engine's dead-byte total, recomputed from the collections that
    /// exist. Everywhere else the counter is incremental; a rebuild is the one
    /// place that has to reset it, and the answer after a rebuild is not zero --
    /// the copying skips slab of its own whenever a checkpoint lands mid-walk.
    ///
    /// Each collection is read under its own lock, catalog then collection: the
    /// order `compact` and `write_catalog` both use. Uncancelable, because the
    /// caller has already rewritten the collections and the counter describing
    /// them cannot be left behind.
    fn sum_dead_bytes(self: *Engine) u64 {
        var sum: u64 = 0;
        var db_it = self.dbs.iterator();
        while (db_it.next()) |db_entry| {
            var coll_it = db_entry.value_ptr.collections.iterator();
            while (coll_it.next()) |ce| {
                const coll = ce.value_ptr.*;
                coll.lock.lockSharedUncancelable(self.io);
                defer coll.lock.unlockShared(self.io);
                assert_msg(
                    coll.slab_used >= coll.live_bytes,
                    "a collection cannot hold more live bytes than it ever appended",
                );
                sum += coll.slab_used - coll.live_bytes;
            }
        }
        return sum;
    }

    fn repack_index(
        self: *Engine,
        coll: *Collection,
        ix: *index.Index,
        moved: []const Moved,
    ) !void {
        _ = coll;
        ix.reset_tree(self.gpa) catch |err| return err;
        for (moved) |m| {
            ix.append_doc_entries(self.gpa, doc_bytes_in(self.pager, m.off), m.off) catch |err| switch (err) {
                // Neither is reachable: an insert and a createIndex both
                // refuse the document that would produce it. Skipped rather
                // than propagated for the reason `rebuild_index` states --
                // a maintenance task must not be able to take the database
                // down over one document it cannot index.
                error.ParallelArrays, error.HashedArray => continue,
                else => return err,
            };
        }
        // Duplicates are tolerated here for the same reason they are on open:
        // refusing would make a maintenance task able to take the database down.
        _ = ix.finish_bulk(self.gpa, false) catch |err| return err;
        self.pager.release_reservation(&ix.hold);
    }

    /// Re-emit one collection's index specs and documents into the compacted
    /// log, under the collection's write lock (released on every return
    /// path, including errors).
    /// Rebuild every empty index from the live documents. Runs after replay
    /// completes, so it is order-independent: a create record, the documents
    /// it indexes, and any drop record all replay first. A duplicate under a
    /// unique index logs a loud warning and keeps the index (still correct
    /// as a candidate generator; future writes are still enforced) — the
    /// database always opens, leaving dropIndexes as an in-band recovery
    /// path.
    /// Every document is reachable through every index that is supposed to cover
    /// it, checked once at the end of an open.
    ///
    /// An index that is merely *incomplete* is the worst failure this engine can
    /// have, because nothing reports it: the index only generates candidates and
    /// the full filter is re-applied to those, so a missing entry is a missing
    /// query result and every other check still passes. That is exactly how the
    /// replay-time `createIndex` bug survived -- `countDocuments` was right,
    /// `find({})` was right, and only `find({k: v})` was quietly short.
    ///
    /// `_id_` is exact: one entry per document, always. A secondary index is
    /// checked only when its shape makes the count exact -- `sparse` omits
    /// documents missing the key, and `multikey` contributes several entries for
    /// one document -- so those are compared as a lower bound instead of an
    /// equality. Debug and ReleaseSafe only; an open is not a hot path, but a
    /// full index walk per collection is not free either.
    fn assert_indexes_cover_every_document(self: *Engine) void {
        if (builtin.mode == .fast or builtin.mode == .small) return;
        var db_it = self.dbs.iterator();
        while (db_it.next()) |db_entry| {
            var coll_it = db_entry.value_ptr.collections.iterator();
            while (coll_it.next()) |coll_entry| {
                const coll = coll_entry.value_ptr.*;
                assert_msg(
                    coll.id_index.count() == coll.doc_count,
                    "the _id_ index must hold exactly one entry per document after an open",
                );
                assert_msg(
                    coll.id_index.unreachable_key_count() == 0,
                    "every _id_ entry must be findable by descent, not only by iteration",
                );
                for (coll.indexes.items) |ix| {
                    // Reachability applies to every index whatever its shape: an
                    // entry in the leaf chain that a descent cannot find is a
                    // query result that silently goes missing.
                    if (ix.unreachable_key_count() != 0) {
                        ix.dbg_root();
                        @panic("unreachable index entries");
                    }
                    // Three shapes hold fewer entries than there are
                    // documents, by design: a sparse index skips a missing
                    // path, a multikey one has no fixed ratio at all, and a
                    // partial one holds only what its filter selects. Every
                    // other index covers the collection, and an open that
                    // produced less than that has lost entries.
                    if (ix.sparse or ix.multikey or ix.partial != null) continue;
                    assert_msg(
                        ix.count() >= coll.doc_count,
                        "an index that is not sparse, multikey or partial must cover every " ++
                            "document after an open",
                    );
                }
            }
        }
    }

    fn build_all_indexes(self: *Engine) !void {
        var db_it = self.dbs.iterator();
        while (db_it.next()) |db_entry| {
            var coll_it = db_entry.value_ptr.collections.iterator();
            while (coll_it.next()) |coll_entry| {
                for (coll_entry.value_ptr.*.indexes.items) |ix| {
                    try self.rebuild_index(coll_entry.value_ptr.*, ix);
                }
                try self.rebuild_index(coll_entry.value_ptr.*, &coll_entry.value_ptr.*.id_index);
            }
        }
    }

    /// Rebuild one index from the live documents. Runs after replay, so it
    /// is order-independent; indexes already holding entries (maintained
    /// live) are skipped defensively. A duplicate under a unique index logs
    /// a loud warning and keeps the index (still correct as a candidate
    /// generator; future writes are still enforced) — the database always
    /// opens, leaving dropIndexes as an in-band recovery path.
    fn rebuild_index(self: *Engine, coll: *Collection, ix: *index.Index) !void {
        if (ix.count() > 0) return; // defensive
        // The `_id_` tree is the enumeration of live documents now. It is also
        // ordered, so this reads the slab sequentially where the hashmap read it
        // in hash order.
        var doc_it = coll.id_index.iter();
        while (doc_it.next()) |entry| {
            ix.append_doc_entries(self.gpa, coll.doc_bytes_raw(entry.off), entry.off) catch |err| switch (err) {
                error.ParallelArrays, error.HashedArray => {
                    std.log.warn(
                        "index '{s}' cannot index an existing " ++
                            "document; entry skipped",
                        .{
                            ix.name,
                        },
                    );
                    continue;
                },
                else => return err,
            };
        }
        // Tolerated, not enforced: the database must always open.
        defer self.pager.release_reservation(&ix.hold);
        if (try ix.finish_bulk(self.gpa, false)) {
            std.log.warn(
                "unique index '{s}' has duplicate keys in existing " ++
                    "data; duplicates not enforced for existing documents",
                .{
                    ix.name,
                },
            );
        }
    }

    // -- checkpoint ---------------------------------------------------------

    /// The catalog: everything about where the engine's structures live that is
    /// not recoverable by looking at the pages themselves.
    ///
    /// Written wholesale into freshly allocated pages at every checkpoint, never
    /// mutated in place, so the previous copy stays intact and referenced by the
    /// previous watermark until the new one switches over. That is what makes it
    /// untearable, and it is why there is no incremental catalog update path.
    ///
    /// Format (little-endian throughout):
    ///   u32 magic "MFCT", u32 version, u64 live_docs, u32 db_count
    ///   per db:    u32 name_len, name, u32 coll_count
    ///   per coll:  u32 name_len, name, u64 slab_tail, u64 slab_end,
    ///              u32 extent_count, (u32 first, u32 pages)*, u32 index_count
    ///              index 0 is always the implicit _id_
    ///   per index: u32 name_len, name, u32 key_count,
    ///              (u32 path_len, path, u8 descending)*,
    ///              u8 flags(unique|sparse|multikey|has_ttl), i64 ttl,
    ///              u32 root, u32 first_leaf, u32 leaf_count, u32 depth,
    ///              u64 entry_count, u64 ovf_tail, u64 ovf_end,
    ///              u32 ovf_extent_count, (u32 first, u32 pages)*,
    ///              u32 node_count, (u32 page)*
    ///   u64 xxhash3 over everything above
    const catalog_magic: u32 = 0x4D464354; // "MFCT"
    const catalog_version: u32 = 1;

    fn write_catalog_identity(self: *Engine, out: *std.ArrayListUnmanaged(u8)) !void {
        try put_u32(self.gpa, out, self.materialization_catalog_version());
        if (self.log.identity) |identity| {
            const bytes = identity.encode();
            try out.appendSlice(self.gpa, &bytes);
        }
        if (self.log.redo_enabled) {
            var bytes: [24]u8 = undefined;
            repl_redo.write_anchor(&bytes, self.applied);
            try out.appendSlice(self.gpa, &bytes);
        }
    }

    fn read_catalog_identity(self: *Engine, reader: *Reader) !void {
        const version = try reader.read_u32();
        if (version != self.materialization_catalog_version() and
            !(self.log.redo_enabled and version == 3))
        {
            return error.MaterializationFormatMismatch;
        }
        self.catalog_read_version = version;
        if (self.log.identity) |identity| {
            if (!identity.matches(try reader.take(materialization.Identity.encoded_len))) {
                return error.MaterializationIdentityMismatch;
            }
        }
        if (self.log.redo_enabled) {
            self.applied = repl_redo.read_anchor((try reader.take(24))[0..24]);
        }
    }

    fn materialization_catalog_version(self: *const Engine) u32 {
        return if (self.log.redo_enabled)
            4
        else if (self.log.identity != null)
            2
        else
            catalog_version;
    }

    /// Failed restore may leave partial counters/catalogs. Free heap ownership
    /// without using live-drop accounting or publishing any checkpoint.
    fn discard_catalog_allocations(self: *Engine) void {
        var db_it = self.dbs.iterator();
        while (db_it.next()) |database| {
            var coll_it = database.value_ptr.collections.iterator();
            while (coll_it.next()) |collection| {
                const coll = collection.value_ptr.*;
                coll.id_index.deinit(self.gpa);
                for (coll.indexes.items) |ix| {
                    ix.deinit(self.gpa);
                    self.gpa.destroy(ix);
                }
                coll.indexes.deinit(self.gpa);
                coll.free_runs(self.gpa);
                coll.slab_runs.deinit(self.gpa);
                self.gpa.destroy(coll);
                self.gpa.free(collection.key_ptr.*);
            }
            database.value_ptr.collections.deinit(self.gpa);
            self.gpa.free(database.key_ptr.*);
        }
        self.dbs.clearRetainingCapacity();
    }

    /// What a catalog walk observed, for the caller to check the engine's own
    /// running totals against.
    const CatalogSums = struct { live: u64, dead: u64 };

    /// Serialize the catalog and return the byte totals it observed.
    ///
    /// The engine's own totals are by definition the sums over collections, and
    /// `read_catalog` rebuilds them that way, so a divergence means some path
    /// published or evicted bytes at one level and not the other -- with a
    /// compaction trigger that fires never or always as the visible symptom.
    /// The check is worth making and this is where every collection is walked
    /// anyway, but it cannot be made *here*: the sums are accumulated across
    /// collections over time while the engine's totals move under them, so a
    /// writer landing mid-walk would trip it on a database that is perfectly
    /// consistent. The caller asserts them after the `seq` check has established
    /// that no writer landed at all.
    fn write_catalog(self: *Engine, out: *std.ArrayListUnmanaged(u8)) !CatalogSums {
        const gpa = self.gpa;
        var live_sum: u64 = 0;
        var dead_sum: u64 = 0;
        try put_u32(gpa, out, catalog_magic);
        try self.write_catalog_identity(out);
        try put_u64(gpa, out, self.counters().live_docs);
        try put_u32(gpa, out, @intCast(self.dbs.count()));
        var db_it = self.dbs.iterator();
        while (db_it.next()) |db_entry| {
            try put_bytes(gpa, out, db_entry.key_ptr.*);
            const colls = &db_entry.value_ptr.collections;
            try put_u32(gpa, out, @intCast(colls.count()));
            var coll_it = colls.iterator();
            while (coll_it.next()) |ce| {
                const coll = ce.value_ptr.*;
                // Everything below this line is written by a collection's own
                // writer under its own lock, and `slab_runs` is an ArrayList
                // that `slab_reserve` appends to -- so reading it under only the
                // shared catalog lock could walk a slice a concurrent append had
                // already reallocated. Lock order is catalog then collection,
                // the same order `compact` uses.
                try coll.lock.lockShared(self.io);
                defer coll.lock.unlockShared(self.io);
                try put_bytes(gpa, out, ce.key_ptr.*);
                if (self.log.identity != null) {
                    const uuid = coll.uuid orelse return error.InvalidCollectionIdentity;
                    try out.appendSlice(gpa, &uuid);
                }
                try put_u64(gpa, out, coll.slab_tail);
                try put_u64(gpa, out, coll.slab_end);
                try put_u64(gpa, out, coll.slab_used);
                try put_u64(gpa, out, coll.live_bytes);
                live_sum += coll.live_bytes;
                assert_msg(
                    coll.live_bytes <= coll.slab_used,
                    "a collection cannot hold more live bytes than it ever appended",
                );
                dead_sum += coll.slab_used - coll.live_bytes;
                // Runs, not extents, but the same two u32s: only the window map
                // is new and it is deliberately not persisted (see
                // `dead_unlocated`), so `catalog_version` stays 1 and there is
                // no second read path to keep working.
                try put_u32(gpa, out, @intCast(coll.slab_runs.items.len));
                for (coll.slab_runs.items) |r| {
                    // A catalog that claims a page already on the free list is
                    // the one failure this whole design can produce silently:
                    // the page is handed out two generations later, written
                    // over, and the crash that falls back to this generation
                    // reads a document that is no longer there. Nothing else
                    // notices. Checked where every run is walked anyway, in the
                    // builds that can afford three list scans.
                    // Off in ReleaseFast only, the same line `protect_stable`
                    // draws: the check is O(runs x free list) and the builds
                    // that do the checking are the ones that pay for it.
                    if (builtin.mode != .fast) assert_msg(
                        !self.pager.owns_freed(r.first, r.pages),
                        "the catalog claims a slab run that is already on the free list",
                    );
                    try put_u32(gpa, out, r.first);
                    try put_u32(gpa, out, r.pages);
                }
                try put_u32(gpa, out, @intCast(coll.indexes.items.len + 1));
                try write_index_catalog(gpa, out, &coll.id_index);
                for (coll.indexes.items) |ix| try write_index_catalog(gpa, out, ix);
            }
        }
        // Before the hash, which covers everything above it -- appending after
        // it puts the section outside the checksummed body, and `read_catalog`
        // then reads this section's last eight bytes as the hash and refuses
        // the whole catalog. Which is exactly what happened, and what the
        // crash test caught once it was made to assert a checkpoint had run.
        try self.write_session_catalog(out);
        // A second trailing section, after the first and by the same argument:
        // eight bytes, absent in a file written before it existed, and a
        // reader that stops early simply starts the clock at zero. It is here
        // so a restart cannot move the clock *backwards* -- a client holding a
        // timestamp from before it would otherwise have its `afterClusterTime`
        // refused for a write that did happen.
        try put_u64(gpa, out, self.clock.read(self.io));
        try self.write_user_catalog(out);
        try put_u64(gpa, out, xxh3.hash(0, out.items));
        return .{ .live = live_sum, .dead = dead_sum };
    }

    fn write_index_catalog(
        gpa: std.mem.Allocator,
        out: *std.ArrayListUnmanaged(u8),
        ix: *const index.Index,
    ) !void {
        try put_bytes(gpa, out, ix.name);
        try put_u32(gpa, out, @intCast(ix.keys.len));
        for (ix.keys) |k| {
            try put_bytes(gpa, out, k.path);
            // The per-component byte that used to be a bare `descending`
            // flag. It has only ever held 0 or 1, so a third value costs no
            // format change: an older file reads back exactly as it did, and
            // `catalog_version` stays 1. That is also why hashed is *not* a
            // sixth bit in the flags byte below -- hashed belongs to a
            // component, and a compound index may hold one beside range ones.
            const stored = k.stored_kind();
            try out.append(gpa, @backingInt(stored));
            // A fourth value, and the format stays version 1 by the same
            // argument the third used: no file written before this could hold
            // it, and one written after only does when a client asked for a
            // direction that is not +/-1. The eight bytes are the number
            // itself -- the sign is the direction, and the value exists so
            // `listIndexes` can hand back what was written.
            if (stored == .unusual) try put_u64(gpa, out, @bitCast(k.direction));
        }
        var flags: u8 = 0;
        if (ix.unique) flags |= 1;
        if (ix.sparse) flags |= 2;
        if (ix.multikey) flags |= 4;
        if (ix.ttl != null) flags |= 8;
        // A fifth bit, and the format stays version 1: a file written before
        // partial indexes existed never sets it, so it reads back exactly as
        // it did. Same argument the free list used for its own change.
        if (ix.partial != null) flags |= 16;
        try out.append(gpa, flags);
        try put_u64(gpa, out, @bitCast(ix.ttl orelse 0));
        if (ix.partial) |d| {
            const bytes = try bson.serialize_value(gpa, .{ .doc = d.pairs });
            defer gpa.free(bytes);
            // `serialize_value` prefixes the element type tag; the document
            // body is what `Document.parse` reads back.
            try put_bytes(gpa, out, bytes[1..]);
        }
        try put_u32(gpa, out, ix.root);
        try put_u32(gpa, out, ix.first_leaf);
        try put_u32(gpa, out, ix.leaf_count);
        try put_u32(gpa, out, ix.depth);
        try put_u64(gpa, out, ix.entry_count);
        try put_u64(gpa, out, ix.ovf_tail);
        try put_u64(gpa, out, ix.ovf_end);
        try put_u32(gpa, out, @intCast(ix.ovf_extents.items.len));
        for (ix.ovf_extents.items) |e| {
            try put_u32(gpa, out, e.first);
            try put_u32(gpa, out, e.pages);
        }
        try put_u32(gpa, out, @intCast(ix.node_pages.items.len));
        for (ix.node_pages.items) |pg| try put_u32(gpa, out, pg);
    }

    /// Rebuild the catalog from the data file. On any inconsistency this returns
    /// an error and the caller falls back to a full replay.
    fn read_catalog(self: *Engine) !void {
        const wm = self.pager.loaded;
        if (wm.catalog_len == 0) return error.NoCatalog;
        const buf = self.pager.bytes(@as(u64, wm.catalog_page) << pgr.page_shift, @intCast(wm.catalog_len));
        if (buf.len < 8) return error.CorruptCatalog;
        const body = buf[0 .. buf.len - 8];
        if (xxh3.hash(0, body) != std.mem.readInt(u64, buf[buf.len - 8 ..][0..8], .little)) {
            return error.CorruptCatalog;
        }
        var r: Reader = .{ .b = body };
        if (try r.read_u32() != catalog_magic) return error.CorruptCatalog;
        try self.read_catalog_identity(&r);
        self.live_docs = try r.read_u64();
        const ndbs = try r.read_u32();
        var d: u32 = 0;
        while (d < ndbs) : (d += 1) {
            const db_name = try r.read_bytes();
            const ncolls = try r.read_u32();
            var c: u32 = 0;
            while (c < ncolls) : (c += 1) {
                const coll_name = try r.read_bytes();
                const coll = try self.get_or_create_collection(db_name, coll_name);
                if (self.log.identity != null) {
                    const uuid: [16]u8 = (try r.take(16))[0..16].*;
                    if (!materialization.uuid_valid(uuid)) return error.InvalidCollectionIdentity;
                    try self.check_collection_identity(uuid);
                    coll.uuid = uuid;
                }
                coll.slab_tail = try r.read_u64();
                coll.slab_end = try r.read_u64();
                coll.slab_used = try r.read_u64();
                coll.live_bytes = try r.read_u64();
                // Both engine totals are sums over collections rather than
                // separately stored fields, so neither can disagree with the
                // catalog. `slab_used - live_bytes` is this collection's slab
                // garbage by definition -- bytes it appended and no longer
                // reaches -- which is exactly what the rebuild trigger counts.
                if (coll.slab_used < coll.live_bytes) return error.CorruptCatalog;
                self.live_bytes += coll.live_bytes;
                self.dead_bytes += coll.slab_used - coll.live_bytes;
                // An open knows *that* the collection has garbage but not
                // *where*: the window map is rebuilt empty, and the whole
                // amount starts out unlocated. The consequence runs one way --
                // a forgotten dead byte is a window that is not handed back,
                // never a live window that is.
                coll.dead_unlocated = coll.slab_used - coll.live_bytes;
                const nex = try r.read_u32();
                var e: u32 = 0;
                while (e < nex) : (e += 1) {
                    const first = try r.read_u32();
                    const pages = try r.read_u32();
                    // Sorted insert rather than append: a catalog written
                    // before runs were address-ordered holds them in
                    // allocation order, and `run_of` is a binary search.
                    try coll.insert_run(self.gpa, first, pages);
                }
                const nix = try r.read_u32();
                // Index 0 is the implicit _id_, already created by
                // get_or_create_collection; the rest are registered here.
                try read_index_catalog(self.gpa, &r, &coll.id_index);
                var i: u32 = 1;
                while (i < nix) : (i += 1) {
                    const boxed = try self.gpa.create(index.Index);
                    errdefer self.gpa.destroy(boxed);
                    boxed.* = try index.Index.init(self.gpa, self.pager, "", &.{}, false, false, null);
                    read_index_catalog(self.gpa, &r, boxed) catch |err| {
                        boxed.deinit(self.gpa);
                        self.gpa.destroy(boxed);
                        return err;
                    };
                    try coll.indexes.append(self.gpa, boxed);
                }
                // Nothing else to rebuild. The `_id_` tree *is* the lookup, and
                // it is already in the file -- which is the whole reason an open
                // no longer touches a single document page. The version of this
                // that kept a hashmap had to read every document here to recover
                // its `_id`, and that alone faulted the entire database in.
                coll.doc_count = coll.id_index.count();
            }
        }
        try self.read_session_catalog(&r);
        // Order matters and is the only thing holding these two sections
        // together: sessions were written first, so they are read first.
        if (!r.eof()) self.clock.restore(try r.read_u64());
        try self.read_user_catalog(&r);
    }

    /// Authentication state belongs in the checksummed image before the WAL is
    /// truncated. Appended after the clock so pre-authentication catalogs open
    /// without a version change; they end before this optional section.
    fn write_user_catalog(self: *Engine, out: *std.ArrayListUnmanaged(u8)) !void {
        try self.users.mutex.lock(self.io);
        defer self.users.mutex.unlock(self.io);
        assert_msg(self.users.map.count() <= auth_mod.max_users, "user table beyond its bound");
        try put_u32(self.gpa, out, @intCast(self.users.map.count()));
        var it = self.users.map.valueIterator();
        while (it.next()) |user| {
            assert_msg(
                user.cred.mechanism == .sha256,
                "unsupported stored authentication mechanism",
            );
            try put_bytes(self.gpa, out, user.db);
            try put_bytes(self.gpa, out, user.name);
            try put_u32(self.gpa, out, user.cred.iterations);
            try put_bytes(self.gpa, out, user.cred.salt_bytes());
            try put_bytes(self.gpa, out, user.cred.stored());
            try put_bytes(self.gpa, out, user.cred.server());
            try put_bytes(self.gpa, out, user.roles);
        }
    }

    fn read_user_catalog(self: *Engine, reader: *Reader) !void {
        if (reader.eof()) return;
        const count = try reader.read_u32();
        if (count > auth_mod.max_users) return error.CorruptCatalog;
        var i: u32 = 0;
        while (i < count) : (i += 1) {
            const db_name = try reader.read_bytes();
            const name = try reader.read_bytes();
            const iterations = try reader.read_u32();
            const salt = try reader.read_bytes();
            const stored = try reader.read_bytes();
            const server_key = try reader.read_bytes();
            const roles = try reader.read_bytes();
            if (iterations == 0 or salt.len == 0 or salt.len > scram_mod.max_salt) {
                return error.CorruptCatalog;
            }
            if (stored.len != scram_mod.max_key or server_key.len != scram_mod.max_key) {
                return error.CorruptCatalog;
            }
            var cred: scram_mod.Credential = .{
                .mechanism = .sha256,
                .iterations = iterations,
                .salt_len = @intCast(salt.len),
                .key_len = @intCast(stored.len),
            };
            @memcpy(cred.salt[0..salt.len], salt);
            @memcpy(cred.stored_key[0..stored.len], stored);
            @memcpy(cred.server_key[0..server_key.len], server_key);
            self.users.add(self.io, db_name, name, cred, roles) catch return error.CorruptCatalog;
        }
        if (!reader.eof()) return error.CorruptCatalog;
        assert_msg(self.users.map.count() == count, "user catalog did not restore every row");
    }

    /// The session table, restored from the end of the catalog.
    ///
    /// A *trailing* section, and read only if there is anything left, so
    /// `catalog_version` stays 1: a file written before this existed simply
    /// ends where the collections end and opens with an empty table. The same
    /// argument the free list and partial indexes both used for their own
    /// additions -- and here it matters more than tidiness, because bumping the
    /// version would make every existing database fall back to a full replay.
    fn read_session_catalog(self: *Engine, r: *Reader) !void {
        if (r.eof()) return;
        const nsessions = try r.read_u32();
        if (self.log.redo_enabled and nsessions > self.sessions.capacity) {
            return error.CorruptCatalog;
        }
        var i: u32 = 0;
        while (i < nsessions) : (i += 1) {
            const id_bytes = try r.take(@typeInfo(session.Id).array.len);
            var id: session.Id = undefined;
            @memcpy(&id, id_bytes);
            const txn: i64 = @bitCast(try r.read_u64());
            const last_use_ms: i64 = @bitCast(try r.read_u64());
            const canonical = try self.read_session_canonical(r);
            const commit_reply = if (self.log.redo_enabled) try r.read_bytes() else &.{};
            const nstmts = try r.read_u32();
            if (self.log.redo_enabled and
                nstmts > self.sessions.budget_bytes / session.statement_bytes)
            {
                return error.CorruptCatalog;
            }
            var stmts = try self.gpa.alloc(session.Session.Recorded, nstmts);
            defer self.gpa.free(stmts);
            var j: u32 = 0;
            while (j < nstmts) : (j += 1) {
                stmts[j] = .{
                    .stmt_id = @bitCast(try r.read_u32()),
                    .outcome = .{
                        .n = try r.read_u32(),
                        .n_modified = try r.read_u32(),
                        .doc = try r.read_bytes(),
                    },
                };
                if (self.log.redo_enabled) {
                    const flag = try r.read_byte();
                    if (flag > 1) return error.CorruptCatalog;
                    stmts[j].outcome.incomplete = flag == 1;
                    if (stmts[j].outcome.n_modified > stmts[j].outcome.n) {
                        return error.CorruptCatalog;
                    }
                }
            }
            self.sessions.restore(self.io, id, txn, last_use_ms, stmts) catch |err| {
                if (self.log.redo_enabled) return err;
                // Same one-way consequence as everywhere else in this feature:
                // a session that could not be restored means a retry of it runs
                // again, which is the thirty-minute cliff arriving early. Never
                // a reason to refuse to open.
                std.log.warn(
                    "a session could not be restored from the " ++
                        "catalog ({s}); a retry of it will run a second time",
                    .{@errorName(err)},
                );
            };
            if (commit_reply.len != 0) {
                try validate_commit_reply(self.gpa, commit_reply);
                try self.sessions.restore_committed(self.io, id, txn, last_use_ms, commit_reply);
            }
            if (canonical) self.sessions.mark_canonical(self.io, id);
        }
    }

    fn read_session_canonical(self: *Engine, r: *Reader) !bool {
        if (!self.log.redo_enabled) return false;
        if (self.catalog_read_version == 3) return true;
        const flag = try r.read_byte();
        if (flag > 1) return error.CorruptCatalog;
        return flag == 1;
    }

    /// Write the session table out, last, so the section can be absent in a
    /// file this version did not write. See `read_session_catalog`.
    ///
    /// This is what makes a retryable write survive a checkpoint: the log is
    /// truncated by one, so a table living only in the log would forget a
    /// session at a checkpoint boundary rather than at thirty minutes -- a
    /// correctness cliff wearing a performance parameter's clothes, which is
    /// the reason the design review picked a catalog section over the log-only
    /// shape mongod uses. mongod can point into its oplog because its oplog is
    /// a capped collection; ours is truncated.
    fn write_session_catalog(self: *Engine, out: *std.ArrayListUnmanaged(u8)) !void {
        const gpa = self.gpa;
        // Under the table's own mutex for the whole walk: it is a leaf, and a
        // checkpoint reading half of a session while a writer records into the
        // other half would publish a row that never existed.
        try self.sessions.mutex.lock(self.io);
        defer self.sessions.mutex.unlock(self.io);
        const live = self.sessions.rows();
        try put_u32(gpa, out, @intCast(live.len));
        for (live) |sess| {
            try out.appendSlice(gpa, &sess.id);
            try put_u64(gpa, out, @bitCast(sess.txn_number));
            try put_u64(gpa, out, @bitCast(sess.last_use_ms));
            if (self.log.redo_enabled) {
                try out.append(gpa, @intFromBool(sess.canonical_id));
                if ((sess.txn_state == .committed) != (sess.txn_reply_len != 0)) {
                    return error.InvalidCommitReply;
                }
                try put_bytes(gpa, out, sess.commit_reply());
            }
            try put_u32(gpa, out, @intCast(sess.count()));
            for (0..sess.count()) |i| {
                const st = sess.at(i);
                try put_u32(gpa, out, @bitCast(st.stmt_id));
                try put_u32(gpa, out, st.outcome.n);
                try put_u32(gpa, out, st.outcome.n_modified);
                try put_bytes(gpa, out, st.outcome.doc);
                if (self.log.redo_enabled) try out.append(gpa, @intFromBool(st.outcome.incomplete));
            }
        }
    }

    /// Replace an index's identity and tree position from the catalog. The index
    /// arrives freshly initialised, so its own two starting pages are discarded
    /// in favour of what was published.
    fn read_index_catalog(
        gpa: std.mem.Allocator,
        r: *Reader,
        ix: *index.Index,
    ) !void {
        const name = try r.read_bytes();
        const nkeys = try r.read_u32();
        if (nkeys == 0 or nkeys > index.max_index_keys) return error.CorruptCatalog;
        var keys = try gpa.alloc(index.IndexKey, nkeys);
        var built: usize = 0;
        errdefer {
            for (keys[0..built]) |k| gpa.free(k.path);
            gpa.free(keys);
        }
        var hashed: usize = 0;
        while (built < nkeys) : (built += 1) {
            const path = try r.read_bytes();
            const kind_byte = try r.read_byte();
            if (kind_byte > @backingInt(index.KeyKind.unusual)) return error.CorruptCatalog;
            const stored: index.KeyKind = @fromBackingInt(@intCast(kind_byte));
            if (stored == .hashed) hashed += 1;
            const direction: f64 = switch (stored) {
                .descending => -1,
                .unusual => @bitCast(try r.read_u64()),
                else => 1,
            };
            // A stored direction of zero or NaN never left `key_component`, so
            // a file holding one is damaged rather than old.
            if (stored == .unusual and (direction == 0 or std.math.isNan(direction))) {
                return error.CorruptCatalog;
            }
            keys[built] = .{
                .path = try gpa.dupe(u8, path),
                .kind = if (stored == .unusual)
                    (if (direction < 0) .descending else .ascending)
                else
                    stored,
                .direction = direction,
            };
        }
        // The two rules `parse_spec` enforces, restated against the file:
        // `Index.init` asserts both, and this reader swaps its keys in behind
        // init's back, so a file claiming otherwise has to be rejected here or
        // it would trip an assertion in a build that has them on.
        if (hashed > 1) return error.CorruptCatalog;
        const flags = try r.read_byte();
        if (hashed > 0 and flags & 1 != 0) return error.CorruptCatalog;
        const ttl_raw: i64 = @bitCast(try r.read_u64());
        // Read in the same order it was written, and *before* the identity
        // swap below: a corrupt filter has to fail with the index untouched.
        var partial_doc: ?bson.Document = null;
        errdefer if (partial_doc) |*d| d.deinit();
        var partial_pairs: ?[]const bson.Pair = null;
        if (flags & 16 != 0) {
            partial_doc = try bson.Document.parse(gpa, try r.read_bytes());
            partial_pairs = partial_doc.?.pairs;
        }
        defer if (partial_doc) |*d| d.deinit();

        const new_name = try gpa.dupe(u8, name);
        errdefer gpa.free(new_name);

        // Swap in the published identity, freeing what init made.
        for (ix.keys) |k| gpa.free(k.path);
        gpa.free(ix.keys);
        gpa.free(ix.name);
        ix.name = new_name;
        ix.keys = keys;
        ix.unique = flags & 1 != 0;
        ix.sparse = flags & 2 != 0;
        ix.multikey = flags & 4 != 0;
        ix.ttl = if (flags & 8 != 0) ttl_raw else null;
        if (flags & 16 != 0) try ix.set_partial(gpa, partial_pairs.?);
        ix.root = try r.read_u32();
        ix.first_leaf = try r.read_u32();
        ix.leaf_count = try r.read_u32();
        ix.depth = try r.read_u32();
        ix.entry_count = @intCast(try r.read_u64());
        ix.ovf_tail = try r.read_u64();
        ix.ovf_end = try r.read_u64();
        const novf = try r.read_u32();
        var o: u32 = 0;
        while (o < novf) : (o += 1) {
            const first = try r.read_u32();
            const pages = try r.read_u32();
            try ix.ovf_extents.append(gpa, .{ .first = first, .pages = pages });
        }
        const nnodes = try r.read_u32();
        if (nnodes < 2) return error.CorruptCatalog;
        ix.node_pages.clearRetainingCapacity();
        try ix.node_pages.ensureTotalCapacity(gpa, nnodes);
        var n: u32 = 0;
        while (n < nnodes) : (n += 1) ix.node_pages.appendAssumeCapacity(try r.read_u32());
    }

    /// Add a replayed document's entries to every index that is already
    /// populated. Best effort and infallible: replay must not refuse to start,
    /// and an index that cannot key this document is reported and left alone --
    /// the same tolerance `rebuild_index` has always had.
    fn index_doc_on_replay(self: *Engine, coll: *Collection, doc_bytes: []const u8, off: u64) void {
        self.index_one(&coll.id_index, doc_bytes, off);
        for (coll.indexes.items) |ix| self.index_one(ix, doc_bytes, off);
    }

    fn index_one(self: *Engine, ix: *index.Index, doc_bytes: []const u8, off: u64) void {
        var built = ix.build_entries(self.gpa, doc_bytes) catch return;
        defer built.deinit(self.gpa);
        if (built.multikey) ix.multikey = true;
        ix.reserve_for(self.gpa, built.entries.items) catch return;
        ix.insert_entries(&built, off);
    }

    fn rebuild_docs_map(self: *Engine, coll: *Collection) !void {
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        var it = coll.id_index.iter();
        while (it.next()) |e| {
            _ = arena.reset(.retain_capacity);
            const id_value = (try bson.get_at(arena.allocator(), try coll.doc_bytes(e.off), "_id")) orelse continue;
            const id_key = try bson.serialize_value(self.gpa, id_value);
            errdefer self.gpa.free(id_key);
            try coll.docs.put(self.gpa, id_key, e.off);
        }
    }

    /// Discard everything a failed catalog load put in place, so the caller can
    /// replay the log into a clean engine.
    /// Hand back every slab window with nothing live left in it, across every
    /// collection. The first phase of a checkpoint.
    ///
    /// Inside the checkpoint rather than a hook after it, and that placement is
    /// the whole safety argument. Reclamation changes two things: it splits
    /// `slab_runs`, which the catalog describes, and it calls
    /// `pager.free_pages`, which the free list describes. The checkpoint's
    /// single `publish` makes both durable together, so a crash before it
    /// leaves the old catalog and the old free list -- no reclamation happened
    /// -- and a crash after leaves both describing the new ownership. There is
    /// no order in between to get wrong, and no new record type or replay path.
    ///
    /// Batched with the checkpoint for a second reason: the write path pays
    /// only for a counter update, and the cadence of actually returning pages
    /// is the checkpoint threshold rather than per-delete.
    ///
    /// Catalog shared, then each collection exclusive, one at a time -- the
    /// order `compact` and `write_catalog` both use.
    /// Whether any snapshot is open, i.e. whether a superseded document version
    /// may still be read. **This is the reclamation horizon**, in its
    /// conservative form: while a transaction is open, no slab window is given
    /// back at all.
    ///
    /// A precise horizon would free the windows below the oldest open snapshot
    /// and keep the rest; this frees none, which is correct and coarse. The
    /// review (`docs/M4_5_MVCC_DESIGN_REVIEW.md` §7) prices the difference: what
    /// this costs is that a long-open transaction stops reclamation entirely
    /// rather than partly, and what it buys is that a version index full of
    /// offsets can never point into a window that has been handed back -- which
    /// would not be a wrong answer but a read of whatever was written there
    /// next, and it would parse.
    fn snapshot_open(self: *Engine) bool {
        return self.sessions.any_open_transaction(self.io);
    }

    /// The oldest snapshot a reader may still hold -- an open transaction's or
    /// the majority read floor -- or null when nothing older than now is held.
    fn snapshot_floor(self: *Engine) ?u64 {
        const floor = self.majority_floor.load(.acquire);
        const oldest = self.sessions.oldest_snapshot(self.io);
        return if (floor == 0) oldest else if (oldest) |o| @min(o, floor) else floor;
    }

    fn reclaim_slabs(self: *Engine) void {
        // **The horizon, precisely.** It used to be "any open transaction stops
        // reclamation entirely", which was correct and coarse: a long-open
        // transaction meant a server that never gave back a byte. What actually
        // has to hold still is narrower -- the *offsets* a live snapshot could
        // still be sent to -- so those are pinned and everything else is freed.
        //
        // With no snapshot open there is nothing to pin and nothing to keep, so
        // the index is trimmed to empty on the way: history nobody can ask for is
        // history worth forgetting.
        var pinned: std.ArrayListUnmanaged(u64) = .empty;
        defer pinned.deinit(self.gpa);
        if (self.snapshot_floor()) |horizon| {
            self.doc_versions.trim_below(self.io, horizon);
            self.doc_versions.pinned_offsets(self.io, self.gpa, horizon, &pinned) catch {
                // Could not enumerate what to keep, so keep everything: the
                // coarse behaviour, reached only when an allocation fails.
                return;
            };
        } else {
            self.doc_versions.trim_below(self.io, self.last_write_seq);
        }
        self.pinned_offsets = pinned.items;
        defer self.pinned_offsets = &.{};
        self.catalog_lock.lockSharedUncancelable(self.io);
        defer self.catalog_lock.unlockShared(self.io);
        var db_it = self.dbs.iterator();
        while (db_it.next()) |db_entry| {
            var coll_it = db_entry.value_ptr.collections.iterator();
            while (coll_it.next()) |ce| self.reclaim_collection(ce.value_ptr.*);
        }
    }

    fn reclaim_collection(self: *Engine, coll: *Collection) void {
        coll.lock.lockUncancelable(self.io);
        defer coll.lock.unlock(self.io);
        // The common case, and the reason this is affordable at every
        // checkpoint: a collection with no full window is not scanned at all.
        if (coll.full_windows == 0) return;
        // Out of memory here means the garbage stays where it is. Nothing is
        // lost and the next checkpoint tries again.
        const freed = coll.reclaim_windows(self.gpa, self.pinned_offsets) catch return;
        if (freed == 0) return;
        self.counter_lock.lockUncancelable(self.io);
        assert_msg(self.dead_bytes >= freed, "reclaiming more slab than the engine counts as dead");
        self.dead_bytes -= freed;
        self.reclaimed_bytes += freed;
        self.counter_lock.unlock(self.io);
        // A cursor holding slab offsets is now holding some that name pages
        // this collection no longer owns -- and reading them would succeed,
        // since the pages are only on the free list, so the answer would be
        // plausible garbage rather than an error. `cursor_still_valid` compares
        // this epoch and kills such a cursor with QueryPlanKilled, which is
        // what a rebuild already does to it.
        //
        // Only when something was actually given back: a collection that
        // reclaimed nothing must not have its cursors killed on the cadence of
        // the checkpoint.
        self.layout_epoch_seq += 1;
        coll.layout_epoch = self.layout_epoch_seq;
    }

    /// Private reconstruction owns this Engine exclusively between whole entries.
    /// Reuse garbage without inventing a durable image or advancing a watermark.
    pub fn recycle_snapshot_pages(self: *Engine, force: bool) !bool {
        if (!self.log.snapshot_builder or !self.restoring or self.replaying_outcome or
            self.committed_seq != 0 or self.log.end_pos != self.log.header_bytes)
        {
            return error.SnapshotBuilderOnly;
        }
        if (force or self.dead_bytes >= 32 * 1024 * 1024) self.reclaim_slabs();
        return self.pager.recycle_disposable(force);
    }

    /// Publish the current state as a checkpoint.
    ///
    /// The watermark equals the sequence the log has already made durable, never
    /// more: `commit` first, then snapshot, and the snapshot is validated against
    /// an unchanged `seq` under the log lock -- the same bounded-retry shape
    /// compaction has always used. That is the crash-recovery invariant (PLAN
    /// D6) reduced to an ordering.
    pub fn checkpoint(self: *Engine) !void {
        if (self.log.snapshot_builder) return error.SnapshotBuilderOnly;
        // A cluster member's memory may hold a leader's captured effects or a
        // follower's half-applied outcome; neither may reach a catalog whose
        // applied anchor does not cover it.
        const gated = self.log.redo_enabled and !self.restoring;
        // Most of the data file's dirty pages, before the gate stops writers.
        if (gated) try self.pager.write_back();
        if (gated) try self.cluster_gate.lock(self.io);
        defer if (gated) self.cluster_gate.unlock(self.io);
        const held_from = awake_ms(self.io);
        var publish_ms: i64 = 0;
        defer if (gated) log_gate_hold(self.io, "checkpoint", held_from, publish_ms);
        try self.checkpoint_lock.lock(self.io);
        defer self.checkpoint_lock.unlock(self.io);
        if (self.replication_fenced) return error.EngineFenced;
        try self.commit();
        self.reclaim_slabs();

        var buf: std.ArrayListUnmanaged(u8) = .empty;
        defer buf.deinit(self.gpa);

        var attempt: usize = 0;
        const attempt_max = 8;
        while (attempt < attempt_max) : (attempt += 1) {
            buf.clearRetainingCapacity();
            try self.catalog_lock.lockShared(self.io);
            const snapshot_seq = self.seq;
            const before = self.counters();
            const sums = self.write_catalog(&buf) catch |err| {
                self.catalog_lock.unlockShared(self.io);
                return err;
            };
            self.catalog_lock.unlockShared(self.io);

            try self.log_lock.lock(self.io);
            if (self.seq != snapshot_seq) {
                // A writer landed mid-snapshot; the catalog describes a state
                // that no longer matches the log. Retry rather than publish it.
                self.log_lock.unlock(self.io);
                continue;
            }
            if (snapshot_seq > self.committed_seq) {
                // A writer appended before the snapshot and its commit has not
                // landed yet -- it is between `insert` and `commit`, or inside
                // one, waiting on the leader's fsync. The seq check above does
                // not catch this: nothing appended *during* the walk, the
                // append was already there when it started.
                //
                // Publishing here would claim durability for a record that is
                // still in the log's buffer, and the truncation that follows a
                // checkpoint would then throw it away. That is the one thing
                // the whole watermark ordering exists to prevent (PLAN D6), and
                // it used to be an assertion -- so the failure mode was a
                // server abort under exactly the load that makes checkpoints
                // frequent. Reproduced in seconds by four writers against a
                // checkpoint loop, and the window is as wide as an fsync.
                //
                // Seal it and take the snapshot again rather than spinning:
                // `commit` covers every append made so far, so one more round
                // is enough. Outside `log_lock`, which `commit` takes itself.
                self.log_lock.unlock(self.io);
                try self.commit();
                continue;
            }
            // Only when the walk was quiet. An unchanged `seq` is not enough on
            // its own: a writer bumps it when it appends the log record and
            // updates the byte counters afterwards, so it can be past the seq
            // the snapshot captured and still be about to move `live_bytes`
            // under a collection the walk has already been through. Requiring
            // the engine total to be unmoved across the whole walk closes that,
            // at the cost of skipping the check under sustained writes -- which
            // is the right trade, because what it guards against is a code path
            // that updates one level and not the other, and that is
            // deterministic wherever it exists.
            //
            // Both reads go through `counters`, which is the only way the
            // comparison means anything: the sums were gathered under each
            // collection's lock, which orders them against that collection's
            // writer, and an unsynchronized read of the engine's own totals is
            // ordered against nothing at all -- so it could return a figure from
            // before a write the walk had already serialized, and the assertion
            // would abort a server whose accounting was correct.
            const after = self.counters();
            if (after.live_bytes == before.live_bytes) assert_msg(
                sums.live == before.live_bytes,
                "the engine's live-byte total must equal the sum over collections",
            );
            // The same argument, for the total the rebuild trigger reads. This
            // is what makes a drop's accounting checkable: charge the engine for
            // a dropped collection's bytes and the two sides part company here.
            if (after.dead_bytes == before.dead_bytes) assert_msg(
                sums.dead == before.dead_bytes,
                "the engine's dead-byte total must equal the sum over collections",
            );
            const pages: u32 = @intCast((buf.items.len + pgr.page_size - 1) / pgr.page_size);
            const first = self.pager.alloc_pages(pages) catch |err| {
                self.log_lock.unlock(self.io);
                return err;
            };
            @memcpy(self.pager.bytes_mut(@as(u64, first) << pgr.page_shift, buf.items.len), buf.items);
            // The invariant, on the line that would break it: `log_lock` has
            // been held since the check above and `committed_seq` only grows.
            assert_msg(
                snapshot_seq <= self.committed_seq,
                "checkpoint watermark past the durable log tail",
            );
            const publish_from = awake_ms(self.io);
            defer publish_ms = awake_ms(self.io) - publish_from;
            self.pager.publish(.{
                .seq = snapshot_seq,
                .catalog_page = first,
                .catalog_len = buf.items.len,
                .live_docs = after.live_docs,
                .dead_bytes = after.dead_bytes,
            }) catch |err| {
                self.log_lock.unlock(self.io);
                return err;
            };
            self.pager.release_reservation(&self.hold);
            // The watermark is durable, so every record it covers is now
            // redundant. Strictly after the publish: the other order loses data
            // if a crash lands between them.
            self.log.truncate_to_header() catch |err| {
                // A failed truncation wastes space and costs replay time on the
                // next open; it does not lose anything, because the records are
                // still there and still above no watermark. Not worth failing
                // the checkpoint that already succeeded.
                std.log.warn("log truncation failed: {s}", .{@errorName(err)});
            };
            self.committed_seq = snapshot_seq;
            self.log_lock.unlock(self.io);
            return;
        }
        std.log.warn("checkpoint gave up after {d} attempts under sustained writes", .{attempt_max});
    }

    /// Register an (empty) index from a persisted spec document. A repeated
    /// create record for the same name is an idempotent no-op.
    /// Register an index from a logged spec. Returns the new index, or null when
    /// one of that name was already present (a re-registration is a no-op, not an
    /// error). The caller needs the pointer because an index registered during
    /// replay may have to be built over documents that replay will never see.
    fn register_index_from_spec(
        self: *Engine,
        coll: *Collection,
        spec_doc: *const bson.Document,
    ) !?*index.Index {
        const parsed = try index.parse_spec(self.gpa, self.pager, spec_doc);
        const ix = self.gpa.create(index.Index) catch |err| {
            var dead = parsed;
            dead.deinit(self.gpa);
            return err;
        };
        ix.* = parsed;
        var committed = false;
        defer if (!committed) {
            ix.deinit(self.gpa);
            self.gpa.destroy(ix);
        };
        if (coll.find_index(ix.name) != null) return null;
        try coll.indexes.append(self.gpa, ix);
        committed = true;
        return ix;
    }
};

fn parent_dir(path: []const u8) []const u8 {
    const last = std.mem.lastIndexOfScalar(u8, path, '/') orelse return ".";
    if (last == 0) return "/";
    return path[0..last];
}

/// How much a drop must free before its pages are reclaimed at once.
const reclaim_bytes_min: u64 = 32 * 1024 * 1024;

fn serialize_doc(gpa: std.mem.Allocator, doc: *const bson.Document) ![]u8 {
    var out: std.ArrayListUnmanaged(u8) = .empty;
    errdefer out.deinit(gpa);
    // Sized once: grown by doubling, a 16 KiB document went through page-sized
    // reallocations, each a fresh mapping.
    try out.ensureTotalCapacityPrecise(gpa, doc.parsed_len);
    try doc.to_bytes(gpa, &out);
    return out.toOwnedSlice(gpa);
}

fn validate_commit_reply(gpa: std.mem.Allocator, bytes: []const u8) !void {
    if (bytes.len < 5 or std.mem.readInt(u32, bytes[0..4], .little) != bytes.len) {
        return error.InvalidCommitReply;
    }
    var document = try bson.Document.parse(gpa, bytes);
    defer document.deinit();
    const ok = document.get("ok") orelse return error.InvalidCommitReply;
    if (!ok.is_number() or ok.as_f128() != 1) return error.InvalidCommitReply;
}

fn apply_record(ctx: *anyopaque, record: storage.Record, doc: *bson.Document) anyerror!void {
    const self: *Engine = @ptrCast(@alignCast(ctx));
    // The document is transient: only its canonical bytes are stored in the
    // collection slab. Always owned by this frame.
    defer {
        doc.deinit();
        self.gpa.destroy(doc);
    }

    if (self.log.identity != null) self.seq = @max(self.seq, record.seq);
    if (record.type == storage.record_type_collection_identity) {
        try self.restore_collection_identity(record, doc);
        return;
    }

    // **The statement key, before anything else this record does.** It says a
    // retryable statement ran, and it is on the write record itself precisely so
    // that it cannot be separated from the write by a torn commit: the session
    // record describing the same statement is appended after the writes and can
    // be in a block that never reached disk. What is noted here is only that the
    // statement happened -- the record, when it survived, arrives later in the
    // replay and replaces this with what the statement answered.
    //
    // Never a reason to refuse the open: a key that cannot be noted means a
    // retry of that statement runs a second time, which is exactly the state
    // this whole mechanism improves on and not a worse one.
    if (record.stmt_key) |key| {
        self.sessions.note_ran_replay(self.io, key.lsid, key.txn, key.stmt_id) catch |err| {
            std.log.warn(
                "a retryable write's statement key could not be " ++
                    "noted ({s}); a retry of it will run a second time",
                .{@errorName(err)},
            );
        };
    }

    // A session record names no collection -- a session spans them -- so it is
    // answered before the namespace is resolved, or replay would create a
    // collection named "" for every retryable write ever made.
    if (record.type == storage.record_type_session) {
        self.restore_session(doc) catch |err| {
            // The database must always open. A session that could not be
            // restored means a retry of it re-executes, which is the same cliff
            // the thirty-minute reap has -- worth a line, not a refusal.
            std.log.warn(
                "a retryable-write session record could not be " ++
                    "restored ({s}); a retry of it will run a second time",
                .{@errorName(err)},
            );
        };
        return;
    }

    const coll_optional = try replay_collection(self, record);
    if (coll_optional == null and self.log.identity == null) return;

    // Index records carry no _id — handle them before the lookup. Replay
    // registers indexes empty; Engine.open builds them from the live docs
    // after replay completes.
    switch (record.type) {
        storage.record_type_index_create => {
            const coll = coll_optional orelse return error.InvalidCollectionIdentity;
            const registered = self.register_index_from_spec(coll, doc) catch |err| {
                std.log.warn("index create record failed to apply: {s}", .{
                    @errorName(err),
                });
                return;
            };
            // A checkpointed open replays only what the watermark does not cover,
            // so the documents already in the image never reach this index. Build
            // it over them now, which is what the live `create_index` command
            // does with pre-existing documents.
            //
            // Leaving it to `build_all_indexes` does not work and fails silently:
            // the next upsert in the log puts one entry in, and a non-empty index
            // is skipped by the `count() > 0` guard there -- so the index ends up
            // holding the documents logged after its creation and none of the
            // ones logged before, which is an index that under-approximates.
            //
            // Only for a maintaining replay. A full replay leaves every secondary
            // index empty on purpose and `build_all_indexes` fills them in one
            // pass at the end, which is cheaper than one pass per index here.
            if (self.replay_maintains_indexes) {
                if (registered) |ix| self.rebuild_index(coll, ix) catch |err| {
                    // The database must always open (ground rule 4). A failure
                    // here leaves the index short, so say so rather than leaving
                    // a query to be quietly wrong about it.
                    std.log.warn(
                        "index '{s}' could not be built over existing " ++
                            "documents during replay: {s}; drop and re-create it",
                        .{ ix.name, @errorName(err) },
                    );
                };
            }
            return;
        },
        // A drop, replayed: the namespace goes, and it goes *after* whatever
        // records preceded it in the log, which is what makes the order the
        // answer -- a collection created again after a drop keeps the records
        // written after the drop and loses the ones before it.
        storage.record_type_drop_collection => {
            _ = self.drop_collection_replay(record.db, record.coll);
            return;
        },
        storage.record_type_user => {
            // An empty document is a drop, which is the same convention the
            // collection drops use.
            if (bson.get_pair(doc.pairs, "storedKey") == null) {
                _ = self.users.remove(self.io, record.db, record.coll);
                return;
            }
            var cred: scram_mod.Credential = .{ .mechanism = .sha256, .iterations = 15_000 };
            const iterations = switch (bson.get_pair(doc.pairs, "iterations") orelse return) {
                .int32 => |v| v,
                else => return,
            };
            if (iterations <= 0) return;
            cred.iterations = @intCast(iterations);
            const salt = switch (bson.get_pair(doc.pairs, "salt") orelse return) {
                .binary => |b| b.data,
                else => return,
            };
            const stored = switch (bson.get_pair(doc.pairs, "storedKey") orelse return) {
                .binary => |b| b.data,
                else => return,
            };
            const server_key = switch (bson.get_pair(doc.pairs, "serverKey") orelse return) {
                .binary => |b| b.data,
                else => return,
            };
            const roles = switch (bson.get_pair(doc.pairs, "roles") orelse bson.Value{ .binary = .{ .subtype = 0, .data = &.{} } }) {
                .binary => |b| b.data,
                else => &.{},
            };
            if (salt.len == 0 or salt.len > scram_mod.max_salt or
                stored.len != 32 or server_key.len != 32) return;
            cred.salt_len = @intCast(salt.len);
            @memcpy(cred.salt[0..salt.len], salt);
            cred.key_len = @intCast(stored.len);
            @memcpy(cred.stored_key[0..stored.len], stored);
            @memcpy(cred.server_key[0..server_key.len], server_key);
            if (self.users.credential(self.io, record.db, record.coll) != null) {
                const owned = try self.gpa.dupe(u8, roles);
                if (!self.users.replace_owned(self.io, record.db, record.coll, cred, owned)) {
                    self.gpa.free(owned);
                }
            } else {
                const added = self.users.add(self.io, record.db, record.coll, cred, roles);
                added catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => {},
                };
            }
            return;
        },
        storage.record_type_rename => {
            // `doc` here is the already-parsed record document.
            const to_db = switch (bson.get_pair(doc.pairs, "toDb") orelse return) {
                .string => |v| v,
                else => return,
            };
            const to_coll = switch (bson.get_pair(doc.pairs, "toColl") orelse return) {
                .string => |v| v,
                else => return,
            };
            // The decision about an existing target was made when the command
            // ran and is in the record; replay performs it rather than deciding
            // again, which is the difference between replaying a rename and
            // re-running one.
            self.rename_in_catalog(record.db, record.coll, to_db, to_coll) catch {};
            return;
        },
        storage.record_type_drop_database => {
            _ = self.drop_database_replay(record.db);
            return;
        },
        storage.record_type_index_drop => {
            const coll = coll_optional orelse return error.InvalidCollectionIdentity;
            const name_value = doc.get("name") orelse return;
            const name = switch (name_value) {
                .string => |s| s,
                else => return,
            };
            _ = coll.remove_index(self.gpa, name);
            return;
        },
        else => {},
    }

    const coll = coll_optional orelse return error.InvalidCollectionIdentity;

    const id_value = doc.get("_id") orelse {
        std.log.warn("log record without _id, skipping", .{});
        return;
    };
    var id_enc_list: std.ArrayListUnmanaged(u8) = .empty;
    defer id_enc_list.deinit(self.gpa);
    bson.encode_key(id_value, self.gpa, &id_enc_list) catch return;
    const id_enc = id_enc_list.items;

    // Engine.seq used to restart at 0 on every open, which was harmless while
    // the log was always replayed in full and fatal the moment a watermark
    // exists: the first append after an open would reuse a sequence at or below
    // it, and the *next* open would discard that record as already-checkpointed.
    self.seq = @max(self.seq, record.seq);

    switch (record.type) {
        storage.record_type_upsert => {
            // A record that supersedes one already present. Worth reporting when
            // the two `_id`s are not byte-identical, because that means the
            // database predates `_id_` being canonical and held two documents
            // whose ids compare equal -- int32 1 and int64 1, say. One of them is
            // being dropped here, which is MongoDB's semantics but is also silent
            // data loss for an existing file (PLAN amendment A4).
            if (coll.id_index.lookup_exact(id_enc)) |old_off| {
                warn_on_equal_id_collision(self.gpa, coll, old_off, doc, record);
            }
            self.evict_doc(coll, id_enc);
            const doc_bytes = try serialize_doc(self.gpa, doc);
            defer self.gpa.free(doc_bytes);
            self.count_slab_skip(try coll.slab_reserve(self.gpa, record_len(doc_bytes.len)));
            const off = self.publish_doc_bytes(coll, doc_bytes);
            coll.doc_count += 1;
            // The `_id_` entry is added *now*, not after replay: it is the only
            // way the next record can find this document to supersede it. The
            // secondaries can still wait for the bulk build, unless this open
            // came from a checkpoint that already populated them.
            if (self.replay_maintains_indexes) {
                self.index_doc_on_replay(coll, doc_bytes, off);
            } else {
                self.index_one(&coll.id_index, doc_bytes, off);
            }
            self.release_write_reservations(coll);
            // The _id_ entry is added after replay, in build_all_indexes,
            // together with the secondary indexes.
            //
            // Which is why making _id_ unique cannot lose a document here:
            // eviction above goes through the docs map, keyed on
            // serialize_value, so a database holding both {_id: int32 1} and
            // {_id: int64 1} keeps both. The bulk build then finds duplicate
            // canonical keys, tolerates them and warns (rule: the database
            // must always open). The commit that drops the docs map is where
            // that stops being true -- see PLAN amendment A4.
        },
        storage.record_type_delete => self.evict_doc(coll, id_enc),
        else => {},
    }
}

/// Existing materializations never initialize a missing data file implicitly.
fn validate_materialized_data(io: std.Io, path: []const u8, fresh: bool) !void {
    const file = std.Io.Dir.cwd().openFile(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => {
            if (fresh) return;
            return error.MissingMaterializationData;
        },
        else => return err,
    };
    defer file.close(io);
    if (fresh) return error.MaterializationDataExists;
    if (try file.length(io) == 0) return error.MissingMaterializationData;
}

/// Data/index records require earlier namespace identity in the explicit format.
/// User/drop/rename records must not create phantom collections during replay.
fn replay_collection(self: *Engine, record: storage.Record) !?*Collection {
    if (self.log.identity == null) {
        return self.get_or_create_collection(record.db, record.coll) catch null;
    }
    switch (record.type) {
        storage.record_type_user,
        storage.record_type_drop_collection,
        storage.record_type_drop_database,
        storage.record_type_rename,
        => return null,
        storage.record_type_upsert,
        storage.record_type_delete,
        storage.record_type_index_create,
        storage.record_type_index_drop,
        => {
            const coll = self.get_collection(record.db, record.coll) orelse
                return error.InvalidCollectionIdentity;
            if (coll.uuid == null) return error.InvalidCollectionIdentity;
            return coll;
        },
        else => return error.InvalidLog,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

const TmpLog = storage.TmpLog;

fn test_env(threaded: *std.Io.Threaded) struct { io: std.Io, gen: bson.ObjectIdGen } {
    const io = threaded.io();
    const gen = bson.ObjectIdGen.init(io);
    return .{ .io = io, .gen = gen };
}

fn make_doc(gpa: std.mem.Allocator, id: i32, name: []const u8) !bson.Document {
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const pairs = try arena.allocator().alloc(bson.Pair, 2);
    pairs[0] = .{ .key = try arena.allocator().dupe(u8, "_id"), .value = .{ .int32 = id } };
    pairs[1] = .{ .key = try arena.allocator().dupe(u8, "name"), .value = .{ .string = try arena.allocator().dupe(u8, name) } };
    return .{ .arena = arena, .pairs = pairs };
}

test "a write refused for want of pages can be retried" {
    // The full-disk crash had a second half. The first write the volume could not
    // hold was refused cleanly; the *second* killed the server, because
    // `slab_reserve` had already charged the abandoned tail of the extent to the
    // collection when the reservation failed, and the retry charged it again --
    // which `mark_dead` refuses by assertion. A client retrying into a full disk
    // is the ordinary case, so a refusal has to leave the accounting where it was.
    //
    // The refusal is provoked without a full volume: the address space is cut to
    // what is already mapped, so the first reservation past it is
    // `DatabaseTooLarge`, which takes the same path out of `reserve_pages` that
    // `NoSpaceLeft` does.
    //
    // Mutation check: charge `note_skip` before the reservation again, as the
    // line `const abandoned = ...` used to, and the retry below panics.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/refuse.log", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    var engine = try Engine.open_single_fiber(std.testing.allocator, io, path);
    defer engine.deinit();
    var gen = bson.ObjectIdGen.init(io);

    const real_len = engine.pager.reserve.len;
    engine.pager.reserve.len = @as(usize, engine.pager.mapped_pages) << pgr.page_shift;
    defer engine.pager.reserve.len = real_len; // before `deinit` unmaps it

    var pad: [3000]u8 = undefined;
    @memset(&pad, 'p');
    var id: i32 = 0;
    var refused: ?anyerror = null;
    while (refused == null and id < 100_000) : (id += 1) {
        const d = bson.Document{ .arena = undefined, .pairs = &.{
            .{ .key = "_id", .value = .{ .int32 = id } },
            .{ .key = "pad", .value = .{ .string = &pad } },
        } };
        engine.insert("d", "c", &d, &gen) catch |err| {
            refused = err;
        };
    }
    try std.testing.expectEqual(@as(?anyerror, error.DatabaseTooLarge), refused);

    // The same refusal, again and again: nothing was charged by the first.
    for (0..4) |_| {
        const d = bson.Document{ .arena = undefined, .pairs = &.{
            .{ .key = "_id", .value = .{ .int32 = id } },
            .{ .key = "pad", .value = .{ .string = &pad } },
        } };
        try std.testing.expectError(error.DatabaseTooLarge, engine.insert("d", "c", &d, &gen));
    }

    // And once there is room again the write goes through.
    engine.pager.reserve.len = real_len;
    const d = bson.Document{ .arena = undefined, .pairs = &.{
        .{ .key = "_id", .value = .{ .int32 = id } },
        .{ .key = "pad", .value = .{ .string = &pad } },
    } };
    try engine.insert("d", "c", &d, &gen);
}

test "a rebuild waits while a snapshot can still read old versions" {
    // A rebuild frees the pages documents moved off, and the version index may
    // still send an open transaction to one of them -- a read of whatever the
    // pager handed that page to next.
    //
    // Mutation check: drop the `snapshot_floor` return in `compact` and the
    // version below moves out from under the snapshot.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(
        std.testing.allocator,
        ".zig-cache/tmp/{s}/rb.log",
        .{tmp.sub_path},
    );
    defer std.testing.allocator.free(path);
    var engine = try Engine.open_single_fiber(std.testing.allocator, io, path);
    defer engine.deinit();
    var gen = bson.ObjectIdGen.init(io);

    const v1 = bson.Document{ .arena = undefined, .pairs = &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "v", .value = .{ .int32 = 1 } },
    } };
    try engine.insert("d", "c", &v1, &gen);
    const live = engine.last_write_seq;
    var s = try engine.sessions.checkout(io, @as([16]u8, @splat(0xE2)), 1, now_ms_for_test(io));
    s.txn_state = .open;
    s.txn_snapshot = live;
    engine.sessions.checkin(io, s, now_ms_for_test(io));
    const v2 = bson.Document{ .arena = undefined, .pairs = &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "v", .value = .{ .int32 = 2 } },
    } };
    _ = try engine.replace("d", "c", &v2, &gen);

    var id_enc: std.ArrayListUnmanaged(u8) = .empty;
    defer id_enc.deinit(std.testing.allocator);
    try bson.encode_key(.{ .int32 = 1 }, std.testing.allocator, &id_enc);
    const before = engine.doc_versions.as_of(io, "d", "c", id_enc.items, live);
    try std.testing.expect(before == .older);
    const coll = engine.dbs.get("d").?.collections.get("c").?;
    const runs_before = coll.slab_runs.items.len;
    const first_before = coll.slab_runs.items[0].first;

    try engine.compact();
    // Nothing moved: the run the old version lives in is still the collection's.
    try std.testing.expectEqual(runs_before, coll.slab_runs.items.len);
    try std.testing.expectEqual(first_before, coll.slab_runs.items[0].first);
}

test "reclamation keeps what a snapshot reads and frees the rest" {
    // The precise horizon. It used to be "any open transaction stops reclamation
    // entirely", which was correct and coarse -- a long-open transaction meant a
    // server that never gave back a byte. What has to hold still is narrower: the
    // offsets a live snapshot could still be sent to.
    //
    // Mutation check: drop the pinned-window check in `reclaim_run` and the
    // snapshot's read fails, because the version it needed was handed back to the
    // pager -- and it fails by reading whatever was written there next, which is
    // why this is asserted on the *document* rather than on a byte count.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/hor.log", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    var engine = try Engine.open_single_fiber(std.testing.allocator, io, path);
    defer engine.deinit();
    var gen = bson.ObjectIdGen.init(io);

    // A document, and a snapshot taken while it holds its first value.
    const v1 = bson.Document{ .arena = undefined, .pairs = &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "v", .value = .{ .int32 = 1 } },
    } };
    try engine.insert("d", "c", &v1, &gen);
    const snapshot = engine.last_write_seq;

    // Rewrite it many times, so its earlier versions become garbage the
    // reclamation would like to have.
    var i: i32 = 2;
    while (i <= 200) : (i += 1) {
        const v = bson.Document{ .arena = undefined, .pairs = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "v", .value = .{ .int32 = i } },
            .{ .key = "pad", .value = .{ .string = "0123456789abcdef0123456789abcdef" } },
        } };
        _ = try engine.replace("d", "c", &v, &gen);
    }

    var id_enc: std.ArrayListUnmanaged(u8) = .empty;
    defer id_enc.deinit(std.testing.allocator);
    try bson.encode_key(.{ .int32 = 1 }, std.testing.allocator, &id_enc);

    // Two hundred rewrites is past the per-document chain cap, so this snapshot
    // is already `too_old` on its own -- which is the bound doing its job, and
    // the reason the pinned half below uses one rewrite instead of two hundred.
    try std.testing.expectEqual(
        versions_mod.Resolved.too_old,
        engine.doc_versions.as_of(io, "d", "c", id_enc.items, snapshot),
    );

    // A checkpoint with no snapshot open: the version index is trimmed to
    // nothing, because nobody can ask for any of it.
    try engine.checkpoint();
    try std.testing.expectEqual(
        versions_mod.Resolved.too_old,
        engine.doc_versions.as_of(io, "d", "c", id_enc.items, snapshot),
    );

    // Now with a snapshot open: what it needs stays readable across a
    // checkpoint, which is the claim.
    const v2 = bson.Document{ .arena = undefined, .pairs = &.{
        .{ .key = "_id", .value = .{ .int32 = 2 } },
        .{ .key = "v", .value = .{ .int32 = 1 } },
    } };
    try engine.insert("d", "c", &v2, &gen);
    const live = engine.last_write_seq;
    var s = try engine.sessions.checkout(io, @as([16]u8, @splat(0xE1)), 1, now_ms_for_test(io));
    s.txn_state = .open;
    s.txn_snapshot = live;
    engine.sessions.checkin(io, s, now_ms_for_test(io));
    // Big enough, and often enough, that whole windows of garbage accumulate --
    // a window is `pgr.map_align` bytes and reclamation only frees full ones, so
    // a handful of small rewrites would leave nothing for the pinning to protect
    // and the test would pass whether or not the pin worked. Fewer rewrites than
    // the per-document chain cap, so the snapshot's version is still named.
    const pad = try std.testing.allocator.alloc(u8, pgr.map_align);
    defer std.testing.allocator.free(pad);
    @memset(pad, 'x');
    var k: i32 = 2;
    while (k <= 40) : (k += 1) {
        const vn = bson.Document{ .arena = undefined, .pairs = &.{
            .{ .key = "_id", .value = .{ .int32 = 2 } },
            .{ .key = "v", .value = .{ .int32 = k } },
            .{ .key = "pad", .value = .{ .string = pad } },
        } };
        _ = try engine.replace("d", "c", &vn, &gen);
    }

    var id2: std.ArrayListUnmanaged(u8) = .empty;
    defer id2.deinit(std.testing.allocator);
    try bson.encode_key(.{ .int32 = 2 }, std.testing.allocator, &id2);
    const pinned_before = engine.doc_versions.as_of(io, "d", "c", id2.items, live);
    try std.testing.expect(pinned_before == .older);

    try engine.checkpoint();

    // **Then write enough to make the pager hand the freed pages back out.** A
    // window that was freed but not yet reused still holds its old bytes, so a
    // test that read the snapshot straight after the checkpoint would pass
    // whether or not the pin worked -- which it did, until this loop was added.
    var f: i32 = 1000;
    while (f < 1100) : (f += 1) {
        const fill = bson.Document{ .arena = undefined, .pairs = &.{
            .{ .key = "_id", .value = .{ .int32 = f } },
            .{ .key = "pad", .value = .{ .string = pad } },
        } };
        try engine.insert("d", "c", &fill, &gen);
    }

    // The snapshot still resolves, and the bytes it points at still parse to the
    // document it was promised.
    const pinned_after = engine.doc_versions.as_of(io, "d", "c", id2.items, live);
    try std.testing.expect(pinned_after == .older);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const coll = engine.get_collection("d", "c").?;
    const doc = try bson.Document.parse(arena.allocator(), try coll.doc_bytes(pinned_after.older));
    try std.testing.expectEqual(@as(i32, 1), bson.get_pair(doc.pairs, "v").?.int32);
}

pub fn awake_ms(io: std.Io) i64 {
    return std.Io.Timestamp.now(io, .awake).toMilliseconds();
}

/// A long hold of a member's write gate is what its clients see as a write
/// pause; said with the part of it spent making the data file durable.
pub fn log_gate_hold(io: std.Io, what: []const u8, from_ms: i64, sync_ms: i64) void {
    const held_ms = awake_ms(io) - from_ms;
    if (held_ms < 500) return;
    std.log.info("{s} held the write gate {d} ms ({d} ms durable I/O)", .{ what, held_ms, sync_ms });
}

fn now_ms_for_test(io: std.Io) i64 {
    return std.Io.Timestamp.now(io, .real).toMilliseconds();
}

test "a torn commit leaves the statement known, because the key is on the write" {
    // PLAN §6's torn-commit row. The session record is appended *after* the
    // writes it describes, so a command whose records span more than one block
    // can lose the record and keep the writes -- and a retry then re-executes a
    // write the client was never told about. The key on the write record is what
    // makes the two inseparable.
    //
    // Staged at the log rather than by crashing a server: the tear is "the
    // session record never reached disk", and truncating the log after the write
    // and before the record *is* that state, exactly and every time.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const gpa = std.testing.allocator;
    const path = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}/torn.log", .{tmp.sub_path});
    defer gpa.free(path);

    const lsid: session.Id = @splat(7);
    var torn_at: u64 = 0;

    {
        var engine = try Engine.open_single_fiber(gpa, io, path);
        defer engine.deinit();
        var gen = bson.ObjectIdGen.init(io);
        engine.stmt_key = .{ .lsid = lsid, .txn = 1, .stmt_id = 0 };
        const doc = bson.Document{ .arena = undefined, .pairs = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "v", .value = .{ .int32 = 42 } },
        } };
        try engine.insert("t", "c", &doc, &gen);
        engine.stmt_key = null;
        try engine.commit();
        // Everything up to here is durable. The session record is what the
        // tear takes.
        torn_at = engine.log.end_pos;
        try engine.log_session(lsid, 1, 0, &.{.{ .stmt_id = 0, .outcome = .{ .n = 1 } }});
        try engine.commit();
    }

    // The whole record, present: the retry replays the answer it recorded.
    {
        var engine = try Engine.open_single_fiber(gpa, io, path);
        defer engine.deinit();
        const s = try engine.sessions.checkout(io, lsid, 1, 0);
        defer engine.sessions.checkin(io, s, 0);
        const seen = s.recorded(0) orelse return error.TestExpectedRecord;
        try std.testing.expect(!seen.incomplete);
        try std.testing.expectEqual(@as(u32, 1), seen.n);
    }

    // Now tear it: the writes are durable, the session record is not.
    {
        var file = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
        defer file.close(io);
        try file.setLength(io, torn_at);
    }

    {
        var engine = try Engine.open_single_fiber(gpa, io, path);
        defer engine.deinit();
        // The write survived, which is the half that makes a re-execution a
        // duplicate rather than a repair.
        const coll = engine.get_collection("t", "c") orelse return error.TestExpectedCollection;
        try std.testing.expectEqual(@as(u64, 1), coll.doc_count);
        const s = try engine.sessions.checkout(io, lsid, 1, 0);
        defer engine.sessions.checkin(io, s, 0);
        // And the statement is known to have run. Without the key on the write
        // record there is nothing here at all, and the retry runs again.
        const seen = s.recorded(0) orelse return error.TestExpectedRecord;
        try std.testing.expect(seen.incomplete);
    }
}

test "a user survives a reopen, and a drop survives it too" {
    // The reason users are a log record rather than documents: a credential that
    // vanishes on a restart locks everyone out, and one that comes back after
    // being dropped lets someone in. Both directions are asserted, because the
    // drop is the one a "just replay the creates" implementation gets wrong.
    //
    // Mutation check: skip the `log_append` in `create_user` and the reopen finds
    // no user; skip it in `drop_user` and the dropped user comes back.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/users.log", .{tmp.sub_path});
    defer std.testing.allocator.free(path);

    const cred = try scram_mod.derive(
        .sha256,
        "alice",
        "secret",
        "0123456789abcdef0123456789ab",
        4096,
    );
    {
        var engine = try Engine.open_single_fiber(std.testing.allocator, io, path);
        defer engine.deinit();
        try engine.create_user("admin", "alice", cred, &.{});
        try engine.create_user("admin", "bob", cred, &.{});
        try std.testing.expect(try engine.drop_user("admin", "bob"));
        try std.testing.expect(!try engine.drop_user("admin", "nobody"));
    }
    {
        var engine = try Engine.open_single_fiber(std.testing.allocator, io, path);
        defer engine.deinit();
        const back = engine.users.credential(io, "admin", "alice") orelse return error.TestUnexpectedResult;
        // The stored key came back byte for byte, which is what a proof will be
        // checked against.
        try std.testing.expectEqualSlices(u8, cred.stored(), back.stored());
        try std.testing.expectEqual(cred.iterations, back.iterations);
        try std.testing.expectEqualSlices(u8, cred.salt_bytes(), back.salt_bytes());
        // And the dropped one stayed dropped.
        try std.testing.expect(engine.users.credential(io, "admin", "bob") == null);
    }
}

test "user creation allocates before its WAL publication" {
    const gpa = std.testing.allocator;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const cred = try scram_mod.derive(.sha256, "alice", "secret", "0123456789abcdef", 4096);
    for (0..6) |fail_at| {
        var tmp = try TmpLog.init(gpa);
        defer tmp.deinit(gpa);
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        var failing = std.testing.FailingAllocator.init(gpa, .{ .fail_index = fail_at });
        engine.users.gpa = failing.allocator();
        defer engine.users.gpa = gpa;
        const before = engine.seq;
        if (engine.create_user("admin", "alice", cred, "role bytes")) |_| {
            try std.testing.expectEqual(@as(usize, 5), fail_at);
            try std.testing.expectEqual(before + 1, engine.seq);
            try std.testing.expect(engine.users.credential(io, "admin", "alice") != null);
        } else |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expectEqual(before, engine.seq);
            try std.testing.expect(engine.users.is_empty(io));
        }
    }
}

test "user replacement survives WAL replay checkpoint and compaction" {
    const gpa = std.testing.allocator;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const original = try scram_mod.derive(.sha256, "alice", "secret", "0123456789abcdef", 4096);
    var changed = original;
    changed.stored_key[0] ^= 1;
    for (0..3) |mode| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}/roles.log", .{tmp.sub_path});
        defer gpa.free(path);
        {
            var engine = try Engine.open_single_fiber(gpa, io, path);
            defer engine.deinit();
            try engine.create_user("admin", "alice", original, "original grants");
            try engine.checkpoint();
            try engine.update_user("admin", "alice", changed, "changed grants");
            try engine.commit();
            if (mode == 1) try engine.checkpoint();
            if (mode == 2) try engine.compact();
        }
        {
            var engine = try Engine.open_single_fiber(gpa, io, path);
            defer engine.deinit();
            var arena = std.heap.ArenaAllocator.init(gpa);
            defer arena.deinit();
            const row = try engine.users.row(io, arena.allocator(), "admin", "alice") orelse
                return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings("changed grants", row.roles);
            try std.testing.expectEqualSlices(u8, changed.stored(), row.cred.stored());
        }
    }
}

test "users survive checkpoints compaction and WAL replay after checkpoint" {
    // Authentication state must be in the checkpoint before its WAL is removed.
    // Both checkpoint and compact reach that boundary; test the image and the
    // later WAL separately so a replay-only implementation cannot pass.
    const gpa = std.testing.allocator;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const salt = "0123456789abcdef0123456789ab";
    const cred = try scram_mod.derive(.sha256, "alice", "secret", salt, 4096);
    for ([_]bool{ false, true }) |compact| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}/users.log", .{tmp.sub_path});
        defer gpa.free(path);
        {
            var engine = try Engine.open_single_fiber(gpa, io, path);
            defer engine.deinit();
            try engine.create_user("admin", "alice", cred, "opaque grants");
            try engine.create_user("app", "bob", cred, &.{});
            try std.testing.expect(try engine.drop_user("app", "bob"));
            if (compact) {
                try engine.compact();
            } else {
                try engine.checkpoint();
            }
            try std.testing.expect(engine.pager.loaded.seq > 0);
            try std.testing.expectEqual(
                @as(u64, storage.file_header_len),
                try engine.log.file.length(io),
            );
        }
        {
            var engine = try Engine.open_single_fiber(gpa, io, path);
            defer engine.deinit();
            const back = engine.users.credential(io, "admin", "alice") orelse
                return error.TestUnexpectedResult;
            try std.testing.expectEqual(engine.pager.loaded.seq, engine.seq);
            try std.testing.expectEqualSlices(u8, cred.stored(), back.stored());
            try std.testing.expectEqualSlices(u8, cred.server(), back.server());
            try std.testing.expectEqualSlices(u8, cred.salt_bytes(), back.salt_bytes());
            try std.testing.expectEqual(cred.iterations, back.iterations);
            var rows: std.ArrayListUnmanaged(auth_mod.Table.Row) = .empty;
            var arena = std.heap.ArenaAllocator.init(gpa);
            defer arena.deinit();
            try engine.users.list(io, arena.allocator(), null, &rows);
            try std.testing.expectEqual(@as(usize, 1), rows.items.len);
            try std.testing.expectEqualStrings("opaque grants", rows.items[0].roles);
            try std.testing.expect(engine.users.credential(io, "app", "bob") == null);
            try engine.create_user("app", "carol", cred, "tail grants");
            try std.testing.expect(try engine.drop_user("admin", "alice"));
        }
        {
            var engine = try Engine.open_single_fiber(gpa, io, path);
            defer engine.deinit();
            try std.testing.expect(engine.users.credential(io, "admin", "alice") == null);
            try std.testing.expect(engine.users.credential(io, "app", "bob") == null);
            try std.testing.expect(engine.users.credential(io, "app", "carol") != null);
        }
    }
}

test "a rename moves the catalog, survives a reopen, and tells the watchers" {
    // Three claims in one, because they fail independently: the documents and
    // indexes follow the name, the log carries the rename so the next open agrees
    // -- the mistake drops made once, where replay rebuilt the collection from
    // the records still in the log -- and a watcher of the old namespace is told
    // `rename` and then `invalidate`.
    //
    // Mutation check: skip the `log_append` and the reopen assertion fails with
    // the collection back under its old name; drop the invalidate publish and the
    // event count falls to one.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/ren.log", .{tmp.sub_path});
    defer std.testing.allocator.free(path);

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var seq_before: u64 = 0;
    {
        var engine = try Engine.open_single_fiber(std.testing.allocator, io, path);
        defer engine.deinit();
        var gen = bson.ObjectIdGen.init(io);
        const doc = bson.Document{ .arena = undefined, .pairs = &.{
            .{ .key = "_id", .value = .{ .int32 = 1 } },
            .{ .key = "x", .value = .{ .int32 = 7 } },
        } };
        try engine.insert("d", "from", &doc, &gen);
        const spec = bson.Document{ .arena = undefined, .pairs = &.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "x", .value = .{ .int32 = 1 } }} } },
            .{ .key = "name", .value = .{ .string = "x_1" } },
        } };
        _ = try engine.create_index("d", "from", &spec);
        seq_before = engine.last_write_seq;

        try engine.rename_collection("d", "from", "d", "to", false);

        // The documents and the index went with the name, and the old name is
        // gone rather than emptied.
        try std.testing.expect(engine.get_collection("d", "from") == null);
        const moved = engine.get_collection("d", "to").?;
        try std.testing.expectEqual(@as(u64, 1), moved.doc_count);
        try std.testing.expectEqual(@as(usize, 1), moved.indexes.items.len);

        // A watcher of the old namespace gets both events, in order.
        const batch = try engine.feed.read(io, arena.allocator(), seq_before, .{ .db = "d", .coll = "from" }, 10);
        try std.testing.expectEqual(@as(usize, 2), batch.docs.len);
        const first = try bson.Document.parse(arena.allocator(), batch.docs[0]);
        try std.testing.expectEqualStrings("rename", bson.get_pair(first.pairs, "operationType").?.string);
        const to = bson.get_pair(first.pairs, "to").?.doc;
        try std.testing.expectEqualStrings("to", bson.get_pair(to, "coll").?.string);
        const second = try bson.Document.parse(arena.allocator(), batch.docs[1]);
        try std.testing.expectEqualStrings("invalidate", bson.get_pair(second.pairs, "operationType").?.string);
        try std.testing.expect(batch.invalidated);

        // A rename is a layout change: a cursor that saved a position under the
        // old name cannot be resumed against the new one.
        try std.testing.expect(moved.layout_epoch > 0);
    }

    // And the next open agrees, which is the half a missing log record would
    // have taken away.
    {
        var engine = try Engine.open_single_fiber(std.testing.allocator, io, path);
        defer engine.deinit();
        try std.testing.expect(engine.get_collection("d", "from") == null);
        const moved = engine.get_collection("d", "to").?;
        try std.testing.expectEqual(@as(u64, 1), moved.doc_count);
        try std.testing.expectEqual(@as(usize, 1), moved.indexes.items.len);
    }
}

test "a snapshot taken before a write still reads the document it saw" {
    // Slices 2 and 3 end to end, through the engine rather than the index's own
    // unit: a write records what the document's offset *was*, and asking as of a
    // sequence before that write hands back bytes that still parse to the older
    // document. That the old bytes are still there is not luck -- a replace
    // writes the new document at a new offset and nothing reclaims the old one
    // until a rebuild or a window does.
    //
    // Mutation check: pass `null` for `prev_off` on a replace and the
    // `.older` assertion fails; drop the `note` call and it comes back
    // `.current`, which is the answer that would silently show a reader its own
    // future.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/mvcc.log", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    var engine = try Engine.open_single_fiber(std.testing.allocator, io, path);
    defer engine.deinit();
    var gen = bson.ObjectIdGen.init(io);

    const v1 = bson.Document{ .arena = undefined, .pairs = &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "v", .value = .{ .int32 = 1 } },
    } };
    try engine.insert("d", "c", &v1, &gen);
    const after_insert = engine.last_write_seq;

    const v2 = bson.Document{ .arena = undefined, .pairs = &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "v", .value = .{ .int32 = 2 } },
    } };
    _ = try engine.replace("d", "c", &v2, &gen);

    var id_enc: std.ArrayListUnmanaged(u8) = .empty;
    defer id_enc.deinit(std.testing.allocator);
    try bson.encode_key(.{ .int32 = 1 }, std.testing.allocator, &id_enc);

    // A reader from before the insert sees nothing.
    try std.testing.expectEqual(
        versions_mod.Resolved.absent,
        engine.doc_versions.as_of(io, "d", "c", id_enc.items, after_insert - 1),
    );
    // A reader from between the two writes sees the first version, and its
    // bytes are still readable.
    const resolved = engine.doc_versions.as_of(io, "d", "c", id_enc.items, after_insert);
    try std.testing.expect(resolved == .older);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const coll = engine.get_collection("d", "c").?;
    const old_doc = try bson.Document.parse(arena.allocator(), try coll.doc_bytes(resolved.older));
    try std.testing.expectEqual(@as(i32, 1), bson.get_pair(old_doc.pairs, "v").?.int32);
    // And the current version is the second one.
    const cur_off = coll.id_index.lookup_exact(id_enc.items).?;
    const cur = try bson.Document.parse(arena.allocator(), try coll.doc_bytes(cur_off));
    try std.testing.expectEqual(@as(i32, 2), bson.get_pair(cur.pairs, "v").?.int32);

    // A reader as of now needs no older version at all.
    try std.testing.expectEqual(
        versions_mod.Resolved.current,
        engine.doc_versions.as_of(io, "d", "c", id_enc.items, engine.last_write_seq),
    );
}

test "the write sequence is the engine's, and it is the feed's own" {
    // Slice 1 of the MVCC review: one counter, not two. A snapshot will be
    // taken at a write sequence and a version will be keyed by it, so the
    // number a reader asks about has to be the number the feed stamped -- and
    // the way to make that true is to have one number rather than to prove two
    // equal at every write.
    //
    // Mutation check: return a constant from `Feed.publish` and the last
    // assertion fails; keep the engine's own counter instead and the middle one
    // does, because the feed's event and the engine's idea of "now" drift apart
    // on the first write.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/seq.log", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    var engine = try Engine.open_single_fiber(std.testing.allocator, io, path);
    defer engine.deinit();
    var gen = bson.ObjectIdGen.init(io);

    // Before anything happened.
    try std.testing.expectEqual(@as(u64, 0), engine.last_write_seq);

    const doc = bson.Document{ .arena = undefined, .pairs = &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
    } };
    try engine.insert("d", "c", &doc, &gen);
    try std.testing.expectEqual(@as(u64, 1), engine.last_write_seq);
    try std.testing.expect(try engine.remove_by_id("d", "c", .{ .int32 = 1 }));
    try std.testing.expectEqual(@as(u64, 2), engine.last_write_seq);

    // And it is the same number the event carries, which is the point: a
    // resume token built from the feed's seq and a snapshot taken at the
    // engine's name the same instant.
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const batch = try engine.feed.read(io, arena.allocator(), 1, .{}, 10);
    try std.testing.expectEqual(@as(usize, 1), batch.docs.len);
    try std.testing.expectEqual(engine.last_write_seq, batch.next);
}

test "updateDescription dots into subdocuments and reports only the leaves that moved" {
    // The shape a watcher parses. `$set: {"a.b": 5}` on `{a: {b: 1, c: 2}}` is
    // `{"a.b": 5}` on mongod; this used to report `{a: {b: 5, c: 2}}`, which is
    // not a wrong *value* but tells a client that `a.c` changed too.
    const gpa = testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();

    const Case = struct { what: []const u8, old: []const bson.Pair, new: []const bson.Pair, want: []const u8 };
    const cases = [_]Case{
        .{
            .what = "a leaf inside a subdocument",
            .old = &.{.{ .key = "a", .value = .{ .doc = &.{
                .{ .key = "b", .value = .{ .int32 = 1 } },
                .{ .key = "c", .value = .{ .int32 = 2 } },
            } } }},
            .new = &.{.{ .key = "a", .value = .{ .doc = &.{
                .{ .key = "b", .value = .{ .int32 = 5 } },
                .{ .key = "c", .value = .{ .int32 = 2 } },
            } } }},
            .want = "a.b",
        },
        .{
            .what = "two levels down",
            .old = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "b", .value = .{ .doc = &.{
                .{ .key = "c", .value = .{ .int32 = 1 } },
            } } }} } }},
            .new = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "b", .value = .{ .doc = &.{
                .{ .key = "c", .value = .{ .int32 = 2 } },
            } } }} } }},
            .want = "a.b.c",
        },
        .{
            .what = "a top-level scalar is still top-level",
            .old = &.{.{ .key = "z", .value = .{ .int32 = 1 } }},
            .new = &.{.{ .key = "z", .value = .{ .int32 = 2 } }},
            .want = "z",
        },
        .{
            // An array is reported whole: this engine does not track which
            // element moved, and "this array is now that array" is the honest
            // summary rather than a guess.
            .what = "an array is reported whole",
            .old = &.{.{ .key = "t", .value = .{ .array = &.{.{ .int32 = 1 }} } }},
            .new = &.{.{ .key = "t", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } }},
            .want = "t",
        },
        .{
            // A document replaced by a scalar is not a descent: the field
            // itself changed, so the field is what is reported.
            .what = "a subdocument replaced by a scalar",
            .old = &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} } }},
            .new = &.{.{ .key = "a", .value = .{ .int32 = 7 } }},
            .want = "a",
        },
    };

    for (cases) |c| {
        errdefer std.debug.print("case: {s}\n", .{c.what});
        var old_bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer old_bytes.deinit(gpa);
        var new_bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer new_bytes.deinit(gpa);
        try bson.write_doc(c.old, gpa, &old_bytes);
        try bson.write_doc(c.new, gpa, &new_bytes);
        var desc: std.ArrayListUnmanaged(u8) = .empty;
        defer desc.deinit(gpa);
        try engine.build_update_description(old_bytes.items, new_bytes.items, &desc);

        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const parsed = try bson.Document.parse(arena.allocator(), desc.items);
        const fields = bson.get_pair(parsed.pairs, "updatedFields").?.doc;
        try testing.expectEqual(@as(usize, 1), fields.len);
        try testing.expectEqualStrings(c.want, fields[0].key);
    }

    // A removal inside a subdocument is dotted too, and the surviving sibling
    // is not reported as having changed.
    {
        const old_pairs: []const bson.Pair = &.{.{ .key = "a", .value = .{ .doc = &.{
            .{ .key = "b", .value = .{ .int32 = 1 } },
            .{ .key = "c", .value = .{ .int32 = 2 } },
        } } }};
        const new_pairs: []const bson.Pair = &.{.{ .key = "a", .value = .{ .doc = &.{
            .{ .key = "b", .value = .{ .int32 = 1 } },
        } } }};
        var old_bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer old_bytes.deinit(gpa);
        var new_bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer new_bytes.deinit(gpa);
        try bson.write_doc(old_pairs, gpa, &old_bytes);
        try bson.write_doc(new_pairs, gpa, &new_bytes);
        var desc: std.ArrayListUnmanaged(u8) = .empty;
        defer desc.deinit(gpa);
        try engine.build_update_description(old_bytes.items, new_bytes.items, &desc);
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const parsed = try bson.Document.parse(arena.allocator(), desc.items);
        try testing.expectEqual(@as(usize, 0), bson.get_pair(parsed.pairs, "updatedFields").?.doc.len);
        const gone = bson.get_pair(parsed.pairs, "removedFields").?.array;
        try testing.expectEqual(@as(usize, 1), gone.len);
        try testing.expectEqualStrings("a.c", gone[0].string);
    }
}

test "a write publishes a change, and the verb is the write's own" {
    // The feed is fed here rather than in the command handlers, which is what
    // makes the TTL sweeper and `$out` publish for free. This asserts the
    // engine end of that: an insert, a replace and a delete each produce one
    // event, with the verb the *engine* performed and the `_id` of the document
    // it performed it on.
    //
    // Mutation check: drop the publish call in `upsert` and the first
    // assertion fails on a count of zero -- which is the failure that would
    // otherwise be invisible, since nothing about a write breaks when nobody is
    // told about it.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/feed.log", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    var engine = try Engine.open_single_fiber(std.testing.allocator, io, path);
    defer engine.deinit();
    var gen = bson.ObjectIdGen.init(io);

    const doc = bson.Document{ .arena = undefined, .pairs = &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "a", .value = .{ .int32 = 1 } },
    } };
    try engine.insert("d", "c", &doc, &gen);
    const doc2 = bson.Document{ .arena = undefined, .pairs = &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "a", .value = .{ .int32 = 2 } },
    } };
    _ = try engine.replace("d", "c", &doc2, &gen);
    try std.testing.expect(try engine.remove_by_id("d", "c", .{ .int32 = 1 }));

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const batch = try engine.feed.read(io, arena.allocator(), 0, .{}, 100);
    try std.testing.expectEqual(@as(usize, 3), batch.docs.len);

    const verbs = [_][]const u8{ "insert", "replace", "delete" };
    for (batch.docs, verbs) |raw, want| {
        const ev = try bson.Document.parse(arena.allocator(), raw);
        try std.testing.expectEqualStrings(want, bson.get_pair(ev.pairs, "operationType").?.string);
        const ns = bson.get_pair(ev.pairs, "ns").?.doc;
        try std.testing.expectEqualStrings("d", bson.get_pair(ns, "db").?.string);
        try std.testing.expectEqualStrings("c", bson.get_pair(ns, "coll").?.string);
        const key = bson.get_pair(ev.pairs, "documentKey").?.doc;
        try std.testing.expectEqual(@as(i32, 1), bson.get_pair(key, "_id").?.int32);
        // A resume token on every event: an event a client cannot resume past
        // is one mongod kills the stream rather than emit.
        const id = bson.get_pair(ev.pairs, "_id").?.doc;
        try std.testing.expect(bson.get_pair(id, "_data").?.string.len == 26);
    }
    // The payload differs by verb: a delete carries no document, an insert and
    // a replace carry the whole one.
    const inserted = try bson.Document.parse(arena.allocator(), batch.docs[0]);
    try std.testing.expect(bson.get_pair(inserted.pairs, "fullDocument") != null);
    const deleted = try bson.Document.parse(arena.allocator(), batch.docs[2]);
    try std.testing.expect(bson.get_pair(deleted.pairs, "fullDocument") == null);
}

test "the cluster clock advances on writes and survives a restart" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);

    var carried: clock.Time = 0;
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        // A fresh database reports the wall clock rather than zero. It used to
        // read 0, and `add_cluster_time` sends nothing at 0 -- so a server that
        // had never been written to told a driver no `operationTime`, and a
        // driver with none cannot attach `afterClusterTime` to a transaction.
        // That cost the upstream `abort` case, which is the reason this line
        // changed.
        const fresh = engine.clock.read(io);
        try testing.expect(fresh > 0);
        try testing.expect(clock.secs_of(fresh) > 1_700_000_000);

        var d1 = try make_doc(gpa, 1, "alice");
        defer d1.deinit();
        try engine.lock();
        try engine.insert("app", "users", &d1, &env.gen);
        engine.unlock();
        const after_one = engine.clock.read(io);
        try testing.expect(after_one > fresh);

        var d2 = try make_doc(gpa, 2, "bob");
        defer d2.deinit();
        try engine.lock();
        try engine.insert("app", "users", &d2, &env.gen);
        engine.unlock();
        try testing.expect(engine.clock.read(io) > after_one);

        // Reading does not move it -- measured on mongod, which stands still
        // while it is idle. Mutation: tick in `commit` as well as in
        // `log_append`, and this goes red.
        const quiet = engine.clock.read(io);
        try engine.lock_read();
        const seen = engine.get_collection("app", "users").?.doc_count;
        engine.unlock_read();
        try testing.expectEqual(@as(u64, 2), seen);
        try testing.expectEqual(quiet, engine.clock.read(io));

        try engine.checkpoint();
        carried = engine.clock.read(io);
    }

    var reopened = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer reopened.deinit();
    // The point: a client holding `carried` must not be told it is in the
    // future. Mutation: drop the catalog section and this reads 0.
    try testing.expect(reopened.clock.read(io) >= carried);
    var d3 = try make_doc(gpa, 3, "carol");
    defer d3.deinit();
    try reopened.lock();
    try reopened.insert("app", "users", &d3, &env.gen);
    reopened.unlock();
    try testing.expect(reopened.clock.read(io) > carried);
}

test "a document over the BSON limit is refused before it is logged" {
    // Two acknowledged 9 MB `$set`s once stored an 18 MB document that replay
    // refused, so the database would not open again after a kill -9.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, env.io, tmp.path);
    defer engine.deinit();

    const big = try gpa.alloc(u8, max_document_bytes);
    defer gpa.free(big);
    @memset(big, 'x');
    var doc = try make_doc(gpa, 1, big);
    defer doc.deinit();
    try engine.lock();
    defer engine.unlock();
    try testing.expectError(error.DocumentTooLarge, engine.insert("app", "big", &doc, &env.gen));
    try testing.expect(engine.log.data_bytes == 0);
}

test "insert, query, remove" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();

    var d1 = try make_doc(gpa, 1, "alice");
    defer d1.deinit();
    var d2 = try make_doc(gpa, 2, "bob");
    defer d2.deinit();

    try engine.lock();
    try engine.insert("app", "users", &d1, &env.gen);
    try engine.insert("app", "users", &d2, &env.gen);
    engine.unlock();

    // duplicate key
    var d3 = try make_doc(gpa, 1, "alice2");
    defer d3.deinit();
    try engine.lock();
    try testing.expectError(error.DuplicateKey, engine.insert("app", "users", &d3, &env.gen));
    engine.unlock();

    // find by id
    const id_key = try id_key_for(gpa, bson.Value{ .int32 = 2 });
    defer gpa.free(id_key);
    try engine.lock();
    const found = engine.get_doc("app", "users", id_key).?;
    try testing.expectEqualStrings("bob", (try bson.get_at(gpa, found, "name")).?.string);
    const removed = try engine.remove_by_id("app", "users", .{ .int32 = 2 });
    try testing.expect(removed);
    engine.unlock();
}

test "live/dead doc accounting drives compaction" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    // Keep compaction from firing and resetting dead_docs mid-test.
    engine.compact_threshold = std.math.maxInt(u64);

    var d1 = try make_doc(gpa, 1, "alice");
    defer d1.deinit();
    var d2 = try make_doc(gpa, 2, "bob");
    defer d2.deinit();

    try engine.lock();
    defer engine.unlock();

    try engine.insert("app", "users", &d1, &env.gen);
    try engine.insert("app", "users", &d2, &env.gen);
    try testing.expectEqual(@as(u64, 2), engine.live_docs);
    try testing.expectEqual(@as(u64, 0), engine.dead_docs);

    // A replace supersedes one record: live is unchanged, garbage grows.
    var d1b = try make_doc(gpa, 1, "alice2");
    defer d1b.deinit();
    _ = try engine.replace("app", "users", &d1b, &env.gen);
    try testing.expectEqual(@as(u64, 2), engine.live_docs);
    try testing.expectEqual(@as(u64, 1), engine.dead_docs);

    // A delete drops a live doc and leaves its record behind as garbage.
    try testing.expect(try engine.remove_by_id("app", "users", .{ .int32 = 2 }));
    try testing.expectEqual(@as(u64, 1), engine.live_docs);
    try testing.expectEqual(@as(u64, 2), engine.dead_docs);

    // Removing something absent must not move either counter.
    try testing.expect(!try engine.remove_by_id("app", "users", .{ .int32 = 99 }));
    try testing.expectEqual(@as(u64, 1), engine.live_docs);
    try testing.expectEqual(@as(u64, 2), engine.dead_docs);

    // Dropping the collection accounts for everything it still held, and
    // must leave live_docs at zero rather than wrapping.
    try engine.lock_catalog(true);
    try testing.expect(try engine.drop_collection("app", "users"));
    engine.unlock_catalog(true);
    try testing.expectEqual(@as(u64, 0), engine.live_docs);
    try testing.expectEqual(@as(u64, 3), engine.dead_docs);
}

test "compaction reclaims garbage but leaves a garbage-free log alone" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = 4096; // small enough to be crossed here

    try engine.lock();
    defer engine.unlock();

    // Pure inserts produce no garbage, so the log must never be rewritten.
    for (0..200) |i| {
        var d = try make_doc(gpa, @intCast(i), "x");
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    try engine.commit();
    try testing.expectEqual(@as(u64, 0), engine.dead_docs);
    // The compaction threshold counts data volume (uncompressed bytes), not
    // the compressed on-disk size.
    const after_insert = engine.log.data_bytes;
    try testing.expect(after_insert > engine.compact_threshold);

    // Rewriting every document makes the log mostly garbage; compaction
    // must fire and bring the file back down near the live size.
    for (0..200) |round| {
        for (0..200) |i| {
            var d = try make_doc(gpa, @intCast(i), if (round % 2 == 0) "yy" else "z");
            defer d.deinit();
            _ = try engine.replace("app", "c", &d, &env.gen);
        }
        try engine.commit();
        if (engine.log.data_bytes >= after_insert * 2) break;
    }
    // The server runs compaction in a write command's epilogue; the tests
    // drive it directly.
    if (engine.take_compact()) try engine.compact();
    try engine.commit();
    try testing.expectEqual(@as(u64, 200), engine.live_docs);
    // Bounded well below the ~40x of record bytes those rewrites wrote.
    try testing.expect(engine.log.data_bytes < after_insert * 2);
}

test "a secondary index stays reachable across checkpoints, churn and a rebuild" {
    // The one path the index unit tests cannot reach: copy-on-write. `test_pager`
    // never publishes a watermark, so `stable_pages` is 0 there and every page is
    // writable in place -- no node page is ever relocated. Through the engine a
    // checkpoint makes the whole image stable, so the next tree mutation copies
    // each node it touches to a fresh page and rewrites the id->page slot.
    //
    // Few distinct keys on purpose: ten values over thousands of documents means
    // each value spans many leaves and most interior separators are duplicates,
    // which is the shape the crash fuzzer fails on.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = 64 * 1024; // rebuild often, like --heavy
    try engine.lock();
    defer engine.unlock();

    var spec = try index_spec(gpa, "k", "k_1", false, false, null);
    defer spec.deinit();
    _ = try engine.create_index("app", "c", &spec);

    const n_keys: i32 = 10;
    const n: i32 = 1200;
    var id: i32 = 0;
    while (id < n) : (id += 1) {
        var d = try make_keyed(gpa, id, @mod(id, n_keys));
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);

        // Checkpoint, churn and rebuild interleaved with the writes, so tree
        // mutations land on pages the last checkpoint froze.
        if (@mod(id, 150) == 0) {
            try engine.commit();
            try engine.checkpoint();
        }
        if (@mod(id, 7) == 0 and id > 20) {
            _ = try engine.remove_by_id("app", "c", .{ .int32 = id - 20 });
        }
        if (engine.take_compact()) try engine.compact();
    }
    try engine.commit();
    try engine.checkpoint();

    const coll = engine.get_collection("app", "c").?;
    const ix = coll.find_index("k_1").?;

    // Every entry the leaf chain holds must also be findable by descending from
    // the root, which is the only way a query reaches it.
    try testing.expectEqual(@as(u32, 0), ix.unreachable_key_count());
    try testing.expectEqual(@as(u32, 0), coll.id_index.unreachable_key_count());

    // And per key, the index must agree with a scan of the documents.
    var k: i32 = 0;
    while (k < n_keys) : (k += 1) {
        var want: usize = 0;
        var scan = coll.id_index.iter();
        while (scan.next()) |e| {
            const kv = try bson.get_at(gpa, try coll.doc_bytes(e.off), "k");
            if (kv) |v| if (v.int32 == k) {
                want += 1;
            };
        }
        var out: std.ArrayListUnmanaged(u64) = .empty;
        defer out.deinit(gpa);
        try ix.lookup_eq(gpa, &.{.{ .int32 = k }}, &out);
        testing.expectEqual(want, out.items.len) catch |err| {
            std.debug.print("  key {d}: index {d}, scan {d}, entry_count {d}\n", .{
                k,
                out.items.len,
                want,
                ix.count(),
            });
            return err;
        };
    }
}

test "an index created after the checkpoint indexes the documents that predate it" {
    // Found by tests/fuzz/crash-fuzz.js in --heavy mode, roughly once per 700
    // crash/reopen cycles, as `find({k:v})` returning nothing for a key that has
    // documents. `countDocuments` and `find({})` were right, so the documents
    // were there and only the index's answer about them was wrong -- an index
    // that under-approximates, which is silent by construction: the index only
    // generates candidates and the full filter is re-applied to those, so a
    // missing entry is a missing result and nothing complains.
    //
    // The sequence needs three things at once: a checkpoint, a `createIndex`
    // logged after it, and a write after that.
    //
    //   1. documents exist and a checkpoint puts them in the durable image
    //   2. createIndex is logged *after* the watermark
    //   3. another document is written, also after the watermark
    //
    // On reopen the catalog restores step 1's documents but not the index, so
    // replay starts at the watermark and never sees them. Replay registers the
    // index empty and -- because a checkpointed open maintains indexes as it
    // replays -- step 3's document goes in. The index is now non-empty and
    // incomplete, so `rebuild_index`'s `count() > 0` guard skips it and step 1's
    // documents are never indexed at all.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        try engine.lock();

        // 1. Two documents, made durable in the data file.
        var d1 = try make_user(gpa, 1, "a@x.io");
        defer d1.deinit();
        var d2 = try make_user(gpa, 2, "b@x.io");
        defer d2.deinit();
        try engine.insert("app", "users", &d1, &env.gen);
        try engine.insert("app", "users", &d2, &env.gen);
        try engine.commit();
        try engine.checkpoint();

        // 2. The index arrives after the watermark.
        var spec = try index_spec(gpa, "email", "email_1", false, false, null);
        defer spec.deinit();
        _ = try engine.create_index("app", "users", &spec);

        // 3. And a write after that, which is what makes the index non-empty on
        //    replay and so hides the two documents behind the `count() > 0` guard.
        var d3 = try make_user(gpa, 3, "c@x.io");
        defer d3.deinit();
        try engine.insert("app", "users", &d3, &env.gen);
        try engine.commit();
        engine.unlock();
        // No second checkpoint: the watermark still predates the createIndex.
    }

    var engine2 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine2.deinit();
    const coll = engine2.get_collection("app", "users").?;
    const ix = coll.find_index("email_1").?;

    // One entry per document. Under-approximation is the whole failure mode, so
    // the count is the assertion that matters.
    try testing.expectEqual(@as(u64, 3), coll.doc_count);
    try testing.expectEqual(@as(usize, 3), ix.count());

    // And every entry resolves to a document whose email re-encodes to its key,
    // so the entries are the right ones and not merely the right number.
    var seen: [3]bool = .{ false, false, false };
    var it = ix.iter();
    while (it.next()) |entry| {
        const doc_id = (try bson.get_at(gpa, try coll.doc_bytes(entry.off), "_id")).?;
        const idx: usize = @intCast(doc_id.int32 - 1);
        try testing.expect(idx < seen.len);
        try testing.expect(!seen[idx]);
        seen[idx] = true;
    }
    try testing.expect(seen[0] and seen[1] and seen[2]);
}

test "an index direction that is not 1 or -1 survives the catalog" {
    // `{a: 2}` is a legal index spec on mongod, which echoes the 2 back from
    // `listIndexes`. Keeping it means the catalog storing the number, and it
    // does that behind a fourth value of the per-component kind byte -- so a
    // file written before this reads back exactly as it did, and
    // `catalog_version` stays 1.
    //
    // A checkpoint on purpose: without one the reopen replays the log, which
    // carries the spec document itself and would prove nothing about the
    // catalog. Mutation check: write `@intFromEnum(k.kind)` as this used to
    // and the direction comes back 1, red on the last two expectations.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        try engine.lock();
        var bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer bytes.deinit(gpa);
        try bson.write_doc(&.{
            .{ .key = "key", .value = .{ .doc = &.{
                .{ .key = "k", .value = .{ .double = -2.5 } },
            } } },
            .{ .key = "name", .value = .{ .string = "k_2" } },
        }, gpa, &bytes);
        var spec = try bson.Document.parse(gpa, bytes.items);
        defer spec.deinit();
        _ = try engine.create_index("app", "c", &spec);
        var d = try make_doc(gpa, 1, "x");
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
        try engine.commit();
        try engine.checkpoint();
        engine.unlock();
    }

    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    const coll = engine.get_collection("app", "c").?;
    const ix = coll.find_index("k_2").?;
    try testing.expectEqual(@as(f64, -2.5), ix.keys[0].direction);
    // The sign is still what orders the component, and the value is what a
    // client is told.
    try testing.expect(ix.keys[0].descending());
    try testing.expectEqual(@as(f64, -2.5), ix.keys[0].pattern_value().double);
}

test "reopening without a checkpoint reuses the data file instead of appending to it" {
    // Mutation check: delete the `loaded.generation == 0` reset of `alloc_tail`
    // in `Pager.open`. Red -- each reopen starts allocating above the previous
    // file end, so the file grows by a slab extent every time and no watermark
    // exists to put the abandoned copy on a free list. Unbounded, and it needs no
    // crash: a database too small to reach the checkpoint threshold never
    // publishes a watermark, so every clean reopen took that path. Measured
    // through the server at 20 documents per cycle: +17 MB per reopen.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);

    // Three rounds of open, write a little, close -- with no checkpoint, so the
    // data file never gets a watermark and replay rebuilds everything each time.
    var tails: [3]u32 = undefined;
    for (0..3) |round| {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        try testing.expectEqual(@as(u64, 0), engine.pager.loaded.generation);
        try engine.lock();
        for (0..5) |i| {
            var d = try make_doc(gpa, @intCast(round * 10 + i), "x");
            defer d.deinit();
            try engine.insert("app", "c", &d, &env.gen);
        }
        try engine.commit();
        engine.unlock();
        tails[round] = engine.pager.alloc_tail;
        // Every document written so far is readable, so reuse is not data loss.
        try testing.expectEqual(@as(u64, (round + 1) * 5), engine.live_docs);
    }

    // The third open must not have allocated a third copy of the arena. Reuse
    // makes the tail essentially flat; appending makes it grow by a slab extent
    // (2048 pages) per round.
    try testing.expect(tails[2] < tails[0] + slab_extent_pages);
    try testing.expect(tails[1] < tails[0] + slab_extent_pages);
}

test "an append after a checkpoint keeps its extent instead of abandoning it" {
    // Mutation check: delete the `resumed` branch in `slab_reserve`. Red on the
    // extent count -- every checkpoint would take a fresh 8 MiB extent per
    // collection and leave the old one's remaining space stranded, reclaimable
    // only by a rebuild. A pure-insert workload produces no garbage, so no
    // rebuild is ever triggered and nothing gives it back: measured at 40
    // collections, the data file reached 11.8x the live data and grew ~335 MB per
    // checkpoint, on course for DatabaseTooLarge at ~6 GB of real data.
    //
    // Second mutation: round `resumed` to `pgr.page_size` instead of
    // `pgr.map_align`. Red on the frozen-page assertion below on any host whose
    // system page is larger than 4 KiB (16 KiB on Apple Silicon) -- a 4 KiB store
    // dirties the whole system page, so a torn writeback would take the published
    // bytes sharing it.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64); // no rebuild may intervene
    try engine.lock();
    defer engine.unlock();

    var first = try make_doc(gpa, 1, "alice");
    defer first.deinit();
    try engine.insert("app", "users", &first, &env.gen);
    try engine.commit();

    const coll = engine.get_collection("app", "users").?;
    try testing.expectEqual(@as(usize, 1), coll.slab_runs.items.len);
    const extent_start = coll.slab_runs.items[0].start();

    try engine.checkpoint();
    const tail_at_checkpoint = coll.slab_tail;
    try testing.expect(tail_at_checkpoint > extent_start);
    const tail_before = engine.pager.alloc_tail;

    // The next write must land in the same extent, past the frozen page.
    var second = try make_doc(gpa, 2, "bob");
    defer second.deinit();
    try engine.insert("app", "users", &second, &env.gen);
    try engine.commit();

    try testing.expectEqual(@as(usize, 1), coll.slab_runs.items.len);
    // A page or two for the tree's copy-on-write is expected; a whole slab
    // extent is the regression this guards against.
    try testing.expect(engine.pager.alloc_tail < tail_before + slab_extent_pages);
    try testing.expect(coll.slab_tail > tail_at_checkpoint);

    // The document itself landed on the next system-page boundary past the
    // frozen tail -- checked at the offset the index recorded, since `slab_tail`
    // has already advanced past it by the document's length.
    const bob_enc = try id_key_for(gpa, bson.Value{ .int32 = 2 });
    defer gpa.free(bob_enc);
    const bob_off = coll.id_index.lookup_exact(bob_enc).?;
    try testing.expectEqual(std.mem.alignForward(u64, tail_at_checkpoint, pgr.map_align), bob_off);

    // And the page holding the last published byte is still frozen, so the
    // resumed append cannot have shared a page with the durable image.
    try testing.expect(!engine.pager.is_unpublished_at(tail_at_checkpoint - 1));

    // Both documents readable, and the first one -- which lives below the
    // checkpoint's tail -- unharmed.
    try testing.expectEqual(@as(u64, 2), engine.live_docs);
    for ([_]i32{ 1, 2 }) |id| {
        const id_enc = try id_key_for(gpa, bson.Value{ .int32 = id });
        defer gpa.free(id_enc);
        const off = coll.id_index.lookup_exact(id_enc).?;
        const name = try bson.get_at(gpa, try coll.doc_bytes(off), "name");
        try testing.expectEqualStrings(if (id == 1) "alice" else "bob", name.?.string);
    }
}

/// A document of roughly `size` bytes, so a test can fill extents without
/// writing tens of thousands of records.
fn make_padded(gpa: std.mem.Allocator, id: i32, size: usize) !bson.Document {
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const a = arena.allocator();
    const pad = try a.alloc(u8, size);
    @memset(pad, 'x');
    const pairs = try a.alloc(bson.Pair, 2);
    pairs[0] = .{ .key = try a.dupe(u8, "_id"), .value = .{ .int32 = id } };
    pairs[1] = .{ .key = try a.dupe(u8, "pad"), .value = .{ .string = pad } };
    return .{ .arena = arena, .pairs = pairs };
}

/// Every dead byte the collection knows about, placed or not.
fn dead_total(coll: *const Collection) u64 {
    return coll.dead_located + coll.dead_unlocated;
}

test "every dead slab byte is counted in exactly one place" {
    // The identity the window map rests on:
    //
    //     sum of window counters + dead_unlocated == slab_used - live_bytes
    //
    // The left side is where the garbage is, the right side is how much there
    // is; reclamation reads the first and the compaction trigger reads the
    // second, so a drift between them is a rebuild that fires on a clean
    // database or a window that is handed back with a document in it.
    //
    // Both kinds of death are exercised: evicted documents, and the slab the
    // appender writes off when a checkpoint freezes the page its cursor points
    // into.
    //
    // Mutation check: drop the `mark_dead` call from `note_skip`, or the
    // `mark_dead` call from `evict_doc` -- each removes one of the two ways
    // slab dies and the sides part company by that amount. The run *edges* are
    // covered separately, by the test below, because whether a run's start is
    // `map_align`-aligned is up to the allocator and not something an
    // engine-level test can arrange.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64); // no rebuild may intervene
    try engine.lock();
    defer engine.unlock();

    var i: i32 = 0;
    while (i < 40) : (i += 1) {
        var d = try make_padded(gpa, i, 6000);
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
        // A checkpoint every few documents, so the appender keeps having to
        // round its cursor up to a system page and skipping the bytes between.
        if (@mod(i, 7) == 6) {
            try engine.commit();
            try engine.checkpoint();
        }
    }
    try engine.commit();

    const coll = engine.get_collection("app", "c").?;
    // Some skipping must actually have happened, or the test proves only the
    // easy half. 6000-byte documents never land flush against a page boundary.
    try testing.expect(coll.slab_used > coll.live_bytes);
    try testing.expectEqual(coll.slab_used - coll.live_bytes, dead_total(coll));

    // Now the other kind: evictions.
    i = 0;
    while (i < 40) : (i += 2) {
        try testing.expect(try engine.remove_by_id("app", "c", .{ .int32 = i }));
    }
    try engine.commit();
    try testing.expectEqual(coll.slab_used - coll.live_bytes, dead_total(coll));
    // And the evicted bytes are mostly placeable: 6000-byte documents are far
    // smaller than a window, so they fall inside one rather than off its edge.
    try testing.expect(coll.dead_located > coll.dead_unlocated);
}

test "dead bytes outside a whole window are counted but not placed" {
    // A run is allocated in 4 KiB pages but reclaimed in `map_align` windows,
    // so unless the allocator happens to hand back an aligned run there is a
    // head below its first window boundary and a tail above its last. Bytes
    // that die there can never be given back on their own -- but they are
    // still garbage, and if they were simply dropped the amount of garbage the
    // collection reports would fall short of the amount it has, which is a
    // compaction that never fires.
    //
    // Driven against `mark_dead` directly: the alignment of a real slab extent
    // is the allocator's business and an engine-level test cannot arrange for
    // an unaligned one.
    //
    // Mutation checks, each red on its own: drop the trailing `if (pos <
    // stop)` and the tail bytes go uncounted; drop the leading `if (pos <
    // r.window_first)` and the window index underflows instead, which takes
    // down half the suite.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, env.io, tmp.path);
    defer engine.deinit();
    try engine.lock();
    defer engine.unlock();

    var d = try make_doc(gpa, 1, "alice");
    defer d.deinit();
    try engine.insert("app", "c", &d, &env.gen);
    const coll = engine.get_collection("app", "c").?;

    // A run deliberately starting one 4 KiB page past a window boundary, long
    // enough to hold two whole windows plus a partial one at each end.
    const pages_per_window: u32 = @intCast(pgr.map_align / pgr.page_size);
    if (pages_per_window < 2) return error.SkipZigTest; // no edges to test
    const owned = coll.slab_runs.items[0];
    const aligned = std.mem.alignForward(u32, owned.first + owned.pages + 8, pages_per_window);
    try coll.insert_run(gpa, aligned + 1, 3 * pages_per_window);
    const ri = coll.run_of(@as(u64, aligned + 1) << pgr.page_shift).?;
    const r = coll.slab_runs.items[ri];
    try testing.expectEqual(@as(usize, 2), r.dead.len);
    try testing.expect(r.window_first() > r.start());
    try testing.expect(r.window_end() < r.end());

    const before = coll.dead_unlocated;
    // The head, one whole window, and the tail.
    coll.mark_dead(r.start(), r.window_first() - r.start());
    coll.mark_dead(r.window_first(), pgr.map_align);
    coll.mark_dead(r.window_end(), r.end() - r.window_end());

    try testing.expectEqual(@as(u64, pgr.map_align), coll.dead_located);
    try testing.expectEqual(
        before + (r.window_first() - r.start()) + (r.end() - r.window_end()),
        coll.dead_unlocated,
    );
    // The whole window is full and the one beside it untouched: the head and
    // tail bytes did not leak into a counter that would hand a window back.
    try testing.expectEqual(@as(WindowDead, pgr.map_align), r.dead[0]);
    try testing.expectEqual(@as(WindowDead, 0), r.dead[1]);
}

test "a slab run holds whole documents" {
    // `mark_dead` charges a document to the run holding its first byte and
    // asserts the rest is in the same run. That is only sound because
    // `slab_reserve` never lets an append cross `slab_end` -- so check it
    // against a collection that owns several runs, including one taken for a
    // single oversized document.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64);
    try engine.lock();
    defer engine.unlock();

    var small = try make_padded(gpa, 1, 1000);
    defer small.deinit();
    try engine.insert("app", "c", &small, &env.gen);
    // Larger than the standard 8 MiB extent, so it gets a run of its own and
    // the next document forces a third.
    var huge = try make_padded(gpa, 2, 9 * 1024 * 1024);
    defer huge.deinit();
    try engine.insert("app", "c", &huge, &env.gen);
    var after = try make_padded(gpa, 3, 1000);
    defer after.deinit();
    try engine.insert("app", "c", &after, &env.gen);
    try engine.commit();

    const coll = engine.get_collection("app", "c").?;
    try testing.expect(coll.slab_runs.items.len >= 2);
    // Sorted by page number, and non-overlapping.
    for (coll.slab_runs.items[1..], 0..) |r, k| {
        const prev = coll.slab_runs.items[k];
        try testing.expect(prev.first + prev.pages <= r.first);
    }
    var it = coll.id_index.iter();
    while (it.next()) |entry| {
        const ri = coll.run_of(entry.off) orelse return error.TestUnexpectedResult;
        const r = coll.slab_runs.items[ri];
        try testing.expect(entry.off + (try coll.doc_bytes(entry.off)).len <= r.end());
    }
}

test "a slab run recycled to a lower address keeps the list sorted" {
    // Runs used to be held in allocation order, which was fine while an extent
    // could only be appended. Reclamation makes a recycled run arrive at an
    // address *below* one the collection already owns, and `run_of` is a binary
    // search -- so the list has to be ordered by page, not by age.
    //
    // Exercised on the structure directly: producing a lower-addressed
    // allocation through the engine needs the free list to be primed, which is
    // 3.3's business, and this invariant should hold before then.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, env.io, tmp.path);
    defer engine.deinit();
    try engine.lock();
    defer engine.unlock();

    var d = try make_doc(gpa, 1, "alice");
    defer d.deinit();
    try engine.insert("app", "c", &d, &env.gen);
    const coll = engine.get_collection("app", "c").?;

    // Three more runs, arriving out of order and clear of the one the insert
    // took. They are never written to, so no pages need to exist.
    const base: u32 = coll.slab_runs.items[0].first + coll.slab_runs.items[0].pages + 16;
    try coll.insert_run(gpa, base + 200, 8);
    try coll.insert_run(gpa, base, 8);
    try coll.insert_run(gpa, base + 100, 8);
    try testing.expectEqual(@as(usize, 4), coll.slab_runs.items.len);
    for (coll.slab_runs.items[1..], 0..) |r, k| {
        try testing.expect(coll.slab_runs.items[k].first < r.first);
    }
    // And every one of them is findable at its own address, which is the point
    // of the ordering.
    for ([_]u32{ base, base + 100, base + 200 }) |first| {
        const off = @as(u64, first) << pgr.page_shift;
        const ri = coll.run_of(off) orelse return error.TestUnexpectedResult;
        try testing.expectEqual(first, coll.slab_runs.items[ri].first);
    }
    try testing.expect(coll.run_of(@as(u64, base + 8) << pgr.page_shift) == null);
}

test "a restart forgets where the garbage is, not that there is any" {
    // The window map is deliberately not persisted: it would be a new catalog
    // field, a new version, and a second read path, to save re-deriving
    // something the collection can live without. What must survive is the
    // *amount*, because that is what arms compaction -- so an open puts the
    // whole of it into `dead_unlocated` and the identity still holds with every
    // window counter at zero.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var dead_before: u64 = 0;
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        engine.compact_threshold = std.math.maxInt(u64);
        try engine.lock();
        defer engine.unlock();
        var i: i32 = 0;
        while (i < 20) : (i += 1) {
            var d = try make_padded(gpa, i, 4000);
            defer d.deinit();
            try engine.insert("app", "c", &d, &env.gen);
        }
        i = 0;
        while (i < 20) : (i += 2) {
            _ = try engine.remove_by_id("app", "c", .{ .int32 = i });
        }
        try engine.commit();
        const coll = engine.get_collection("app", "c").?;
        try testing.expect(coll.dead_located > 0);
        dead_before = coll.slab_used - coll.live_bytes;
        try engine.checkpoint();
    }

    var engine2 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine2.deinit();
    const coll = engine2.get_collection("app", "c").?;
    try testing.expectEqual(dead_before, coll.slab_used - coll.live_bytes);
    try testing.expectEqual(@as(u64, 0), coll.dead_located);
    try testing.expectEqual(dead_before, coll.dead_unlocated);
    try testing.expectEqual(dead_before, dead_total(coll));
    // The runs came back too, and in a shape `run_of` can use.
    var it = coll.id_index.iter();
    while (it.next()) |entry| try testing.expect(coll.run_of(entry.off) != null);
}

/// Whether `page` falls in one of the pager's free-list generations.
fn in_extents(list: []const pgr.Extent, page: u32) bool {
    for (list) |e| if (page >= e.first and page < e.first + e.pages) return true;
    return false;
}

test "a slab window with one live document in it is never given back" {
    // The load-bearing test of window reclamation. A window goes back when its
    // counter reaches `map_align`, which is a statement about *bytes*, not
    // about documents -- so the thing that must never happen is a window handed
    // to the pager while a document still sits in it. The document would still
    // read, because a freed page is only on a list, so the failure would be
    // silent until the pages were handed out again and overwritten.
    //
    // Mutation check: relax the fullness test in `reclaim_windows` to
    // `r.dead[i] + 2048 < pgr.map_align`, so a window 2 KiB short of empty
    // qualifies. On its own that aborts the whole suite on the append-cursor
    // assertion instead -- the appender's own window is the first thing a
    // loosened test reaches, which is worth knowing. Drop that assertion too
    // and this is the test that goes red, alone.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64); // no rebuild may intervene
    try engine.lock();
    defer engine.unlock();

    var i: i32 = 0;
    while (i < 200) : (i += 1) {
        var d = try make_padded(gpa, i, 2000);
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    try engine.commit();
    const coll = engine.get_collection("app", "c").?;

    // Everything dies but one document, roughly in the middle of the slab.
    i = 0;
    while (i < 200) : (i += 1) {
        if (i == 100) continue;
        try testing.expect(try engine.remove_by_id("app", "c", .{ .int32 = i }));
    }
    try engine.commit();
    const survivor_enc = try id_key_for(gpa, bson.Value{ .int32 = 100 });
    defer gpa.free(survivor_enc);
    const survivor = coll.id_index.lookup_exact(survivor_enc).?;

    try engine.checkpoint();
    // Most of the slab went back...
    try testing.expect(engine.reclaimed_bytes > 100 * 2000);
    // ...but not the window the survivor is in, and it still reads.
    try testing.expect(coll.run_of(survivor) != null);
    try testing.expect(std.mem.indexOf(u8, try coll.doc_bytes(survivor), "xxxx") != null);
    // The accounting followed the pages: what is left is what is left.
    try testing.expectEqual(coll.slab_used - coll.live_bytes, engine.dead_bytes);
    try testing.expectEqual(
        coll.slab_used - coll.live_bytes,
        coll.dead_located + coll.dead_unlocated,
    );

    // And once the survivor is gone, its window goes too.
    try testing.expect(try engine.remove_by_id("app", "c", .{ .int32 = 100 }));
    try engine.commit();
    try engine.checkpoint();
    try testing.expect(coll.run_of(survivor) == null);
}

test "a reclaimed slab window is not reusable until two publishes later" {
    // Reclamation hands pages to `free_pages`, which withholds them for two
    // generations -- and it has to, because the image one generation back is
    // still the fallback a crash would open, and its catalog still claims them.
    // Handing them straight out would let a write land on pages the recovery
    // path is about to read as documents.
    //
    // Asserted on the pager's own lists rather than on `free_ready_pages()`,
    // whose total also moves for copy-on-write victims and the catalog stream.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64);
    try engine.lock();
    defer engine.unlock();

    var i: i32 = 0;
    while (i < 200) : (i += 1) {
        var d = try make_padded(gpa, i, 2000);
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    try engine.commit();
    const coll = engine.get_collection("app", "c").?;
    const owned_before = coll.slab_runs.items[0];

    i = 0;
    while (i < 200) : (i += 1) _ = try engine.remove_by_id("app", "c", .{ .int32 = i });
    try engine.commit();
    try engine.checkpoint();
    try testing.expect(engine.reclaimed_bytes > 0);

    // A page from the first window given back: the run's first window is all
    // dead now, so its first page is no longer the collection's.
    const gone = @as(u32, @intCast(owned_before.window_first() >> pgr.page_shift));
    try testing.expect(coll.run_of(@as(u64, gone) << pgr.page_shift) == null);
    try testing.expect(gone >= owned_before.first);

    // One publish has happened, so it is held, not ready.
    try testing.expect(!in_extents(engine.pager.free_ready.items, gone));
    try testing.expect(in_extents(engine.pager.free_hold.items, gone));

    // The second publish is what makes it allocatable.
    try engine.checkpoint();
    try testing.expect(in_extents(engine.pager.free_ready.items, gone));
}

test "a churning collection reuses its slab instead of growing the file" {
    // The one that decides whether any of this was worth doing. Reclamation can
    // be working perfectly -- windows counted, pages handed back,
    // `reclaimed_bytes` climbing -- and the file still grow by the whole write
    // volume, because nothing asks for the pages in the shape they come back
    // in. That is what `alloc_slab_run` is for, and this is what says so.
    //
    // Delete-and-refill in rounds, with checkpoints per round so reclamation
    // gets to run and what it frees becomes allocatable. The first round has to
    // grow the file; the ones after it must not.
    //
    // Measured here: 2068 pages after the first round, 2083 after three more of
    // the same volume -- 15 pages of growth against 4800 pages written.
    //
    // Mutation check: raise `slab_run_min_pages` to a whole extent, so no
    // reclaimed run is ever long enough to qualify and every extent request
    // bumps the tail. Red -- which is also the measurement that says the floor
    // has to stay well below an extent to be any use.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64); // reuse, not rebuild
    try engine.lock();
    defer engine.unlock();

    // Documents a whole window wide, which is the case the design is built for
    // -- see the note on small documents in the churn gate.
    const doc_size = pgr.map_align;
    const per_round = 400;
    var round: i32 = 0;
    var tail_after_first: u32 = 0;
    while (round < 4) : (round += 1) {
        var i: i32 = 0;
        while (i < per_round) : (i += 1) {
            var d = try make_padded(gpa, round * per_round + i, doc_size);
            defer d.deinit();
            try engine.insert("app", "c", &d, &env.gen);
        }
        try engine.commit();
        i = 0;
        while (i < per_round) : (i += 1) {
            _ = try engine.remove_by_id("app", "c", .{ .int32 = round * per_round + i });
        }
        try engine.commit();
        // Two, so what this round freed is allocatable in the next one.
        try engine.checkpoint();
        try engine.checkpoint();
        if (round == 0) tail_after_first = engine.pager.alloc_tail;
    }

    try testing.expect(engine.reclaimed_bytes > 0);
    // Three more rounds of the same volume after the first. Anything left is
    // fragmentation the windows could not cover, not the write volume.
    const grew = engine.pager.alloc_tail - tail_after_first;
    try testing.expect(grew < 3 * per_round * doc_size / pgr.page_size / 4);
}

test "a rebuild copies only the collections that have garbage" {
    // `compact` walked every collection unconditionally, so garbage in one paid
    // for a full copy of all the others -- and a copy is not free even when it
    // reclaims nothing: it rewrites every document and every index, and it
    // bumps the layout epoch, which kills every open cursor on a collection
    // that had no reason to be touched.
    //
    // The epoch is the observable, and it is also the user-visible harm: the
    // clean collection's cursors survive.
    //
    // Mutation check: delete the `wants_rebuild` guard. Red -- the clean
    // collection's epoch moves too.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64); // rebuild only when told to
    try engine.lock();

    var i: i32 = 0;
    while (i < 40) : (i += 1) {
        var d = try make_padded(gpa, i, 3000);
        defer d.deinit();
        try engine.insert("app", "dirty", &d, &env.gen);
        var c = try make_padded(gpa, i, 3000);
        defer c.deinit();
        try engine.insert("app", "clean", &c, &env.gen);
    }
    // Only one of them loses anything.
    i = 0;
    while (i < 40) : (i += 2) _ = try engine.remove_by_id("app", "dirty", .{ .int32 = i });
    try engine.commit();

    const dirty = engine.get_collection("app", "dirty").?;
    const clean = engine.get_collection("app", "clean").?;
    const dirty_epoch = dirty.layout_epoch;
    const clean_epoch = clean.layout_epoch;
    const clean_used = clean.slab_used;
    engine.unlock();

    try engine.compact();

    try testing.expect(dirty.layout_epoch != dirty_epoch);
    try testing.expectEqual(clean_epoch, clean.layout_epoch);
    // And it was not rewritten: a repack starts the slab over, so its byte
    // count would not survive one unchanged.
    try testing.expectEqual(clean_used, clean.slab_used);
    try testing.expectEqual(@as(u64, 0), clean.slab_used - clean.live_bytes);
}

test "a replace that changes nothing is not a write" {
    // Mutation check: delete the byte comparison in `upsert`'s `.replace` arm.
    // Red on all three: the log grows, the document is superseded so the engine
    // counts garbage that does not exist, and `replace` claims `.modified` --
    // which is what `nModified` reports to the client.
    //
    // MongoDB counts a document as modified only if the update altered it, and
    // writes no oplog entry when it did not. `$set: {x: 11}` on a document
    // already holding `x: 11` is matched and not modified.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64);
    try engine.lock();
    defer engine.unlock();

    var d = try make_doc(gpa, 1, "alice");
    defer d.deinit();
    try engine.insert("app", "users", &d, &env.gen);
    try engine.commit();
    const log_after_insert = engine.log.data_bytes;

    // The same document again, byte for byte.
    var same = try make_doc(gpa, 1, "alice");
    defer same.deinit();
    try testing.expectEqual(Engine.Written.unchanged, try engine.replace("app", "users", &same, &env.gen));
    try engine.commit();
    try testing.expectEqual(log_after_insert, engine.log.data_bytes);
    try testing.expectEqual(@as(u64, 0), engine.dead_docs);
    try testing.expectEqual(@as(u64, 0), engine.dead_bytes);
    try testing.expectEqual(@as(u64, 1), engine.live_docs);

    // A different one is a write, and is reported as one.
    var changed = try make_doc(gpa, 1, "bob");
    defer changed.deinit();
    try testing.expectEqual(Engine.Written.modified, try engine.replace("app", "users", &changed, &env.gen));
    try engine.commit();
    try testing.expect(engine.log.data_bytes > log_after_insert);
    try testing.expectEqual(@as(u64, 1), engine.dead_docs);
    try testing.expectEqual(@as(u64, 1), engine.live_docs);

    // And the skipped write left the document readable and correctly indexed.
    const id_enc = try id_key_for(gpa, bson.Value{ .int32 = 1 });
    defer gpa.free(id_enc);
    const coll = engine.get_collection("app", "users").?;
    const off = coll.id_index.lookup_exact(id_enc).?;
    const stored = try bson.get_at(gpa, try coll.doc_bytes(off), "name");
    try testing.expectEqualStrings("bob", stored.?.string);
}

test "a damaged document is refused on read and stays detectable through compaction" {
    // Mutation: return `doc` before the trailer comparison in `doc_checked_in`
    // and the first expectError goes red; hash the bytes again in the rebuild
    // (`doc_trailer(bytes)` for `stored_trailer`) and the second one does.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;
    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();

    for (1..4) |i| {
        var d = try make_doc(gpa, @intCast(i), "intact");
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    // A third of the slab dead, so `compact` really rebuilds the collection.
    const gone_enc = try id_key_for(gpa, bson.Value{ .int32 = 3 });
    defer gpa.free(gone_enc);
    try testing.expect(try engine.remove("app", "c", gone_enc));
    try engine.commit();
    const coll = engine.get_collection("app", "c").?;
    const damaged_enc = try id_key_for(gpa, bson.Value{ .int32 = 1 });
    defer gpa.free(damaged_enc);
    const intact_enc = try id_key_for(gpa, bson.Value{ .int32 = 2 });
    defer gpa.free(intact_enc);

    const off = coll.id_index.lookup_exact(damaged_enc).?;
    const len = coll.doc_bytes_raw(off).len;
    engine.pager.bytes_mut(off + len - 3, 1)[0] ^= 0x20; // a byte of "intact"
    try testing.expectError(error.DocumentCorrupt, coll.doc_bytes(off));
    _ = try coll.doc_bytes(coll.id_index.lookup_exact(intact_enc).?);

    // A damaged length prefix is refused too, not read past the mapping.
    const prefix = engine.pager.bytes_mut(off, 4);
    const saved = prefix[0..4].*;
    std.mem.writeInt(u32, prefix[0..4], std.math.maxInt(u32), .little);
    try testing.expectError(error.DocumentCorrupt, coll.doc_bytes(off));
    prefix[0..4].* = saved;

    try engine.compact();
    const moved = coll.id_index.lookup_exact(damaged_enc).?;
    try testing.expect(moved != off);
    try testing.expectError(error.DocumentCorrupt, coll.doc_bytes(moved));
    _ = try coll.doc_bytes(coll.id_index.lookup_exact(intact_enc).?);
}

test "compaction still triggers after a checkpoint has truncated the log" {
    // Mutation: gate `note_compact` on `self.log.data_bytes` (what it read
    // before the checkpoint existed) instead of `self.dead_bytes`. Red, because
    // `truncate_to_header` zeroes that counter at every checkpoint -- the trigger
    // then never fires and the doc slab grows without bound. This test exists
    // because the churn gate measured exactly that: 4.1x live data.
    //
    // Second mutation: drop the `dead_bytes` accumulation from `read_catalog`.
    // Red in "reopen carries the garbage counter across a restart", which is
    // where the counter has to survive a restart.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);

    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    // 200 documents of a few dozen bytes each, so the volume gate has to be
    // small enough for their garbage to clear it.
    engine.compact_threshold = 1024;
    try engine.lock();
    defer engine.unlock();

    for (0..200) |i| {
        var d = try make_doc(gpa, @intCast(i), "x");
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    try engine.commit();

    // A checkpoint, which is what truncates the log. From here on the log says
    // nothing about how much garbage the database holds.
    try engine.checkpoint();
    try testing.expectEqual(@as(u64, 0), engine.log.data_bytes);
    const live_after_load = engine.live_bytes;
    try testing.expect(live_after_load > 0);

    // Now make garbage. Every replace supersedes a document, so its slab bytes
    // are dead: the data file holds them and only a rebuild reclaims them.
    _ = engine.take_compact();
    for (0..200) |i| {
        var d = try make_doc(gpa, @intCast(i), "yy");
        defer d.deinit();
        _ = try engine.replace("app", "c", &d, &env.gen);
    }
    try engine.commit();

    try testing.expectEqual(live_after_load + 200, engine.live_bytes);
    // Every superseded document, plus what the first replace after the
    // checkpoint had to skip: that checkpoint froze the page the append cursor
    // pointed into, so the cursor moved up to the next system page and the gap
    // it stepped over is garbage too. Both are in the same total, which is the
    // point -- the trigger reads one number.
    const superseded = live_after_load;
    try testing.expect(engine.dead_bytes >= superseded);
    try testing.expect(engine.dead_bytes - superseded < pgr.map_align);
    try testing.expect(engine.dead_bytes >= engine.compact_threshold);
    try testing.expect(engine.take_compact());

    // And the rebuild actually clears the garbage it was called for.
    try engine.compact();
    try testing.expectEqual(@as(u64, 0), engine.dead_bytes);
    try testing.expectEqual(@as(u64, 200), engine.live_docs);
    // The engine's live total is the sum over collections, both after a rebuild
    // and after the catalog round trip below.
    const coll = engine.get_collection("app", "c").?;
    try testing.expectEqual(engine.live_bytes, coll.live_bytes);
    try testing.expectEqual(coll.slab_used, coll.live_bytes);
}

test "a rebuild leaves the space it reclaimed ready to reuse" {
    // Mutation check: delete the second `checkpoint()` at the end of `compact`.
    // Red -- one publish only moves the abandoned extents from `pending` to
    // `hold`, so nothing is reusable and the next rebuild grows the file instead.
    // Measured on the churn gate as ~1.2x of extra steady-state size (3.58x live
    // data against 2.47x) under sustained update churn.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = 1024;
    try engine.lock();
    defer engine.unlock();

    for (0..300) |i| {
        var d = try make_doc(gpa, @intCast(i), "x");
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    // Every other one, so the garbage is interleaved with live documents and no
    // window of the slab is wholly dead: window reclamation cannot take it and
    // only a rebuild can. Replacing all of them made the dead prefix tile whole
    // windows once documents grew a trailer, and `compact` then had nothing left
    // to rebuild.
    for (0..300) |i| {
        if (i % 2 == 1) continue;
        var d = try make_doc(gpa, @intCast(i), "yy");
        defer d.deinit();
        _ = try engine.replace("app", "c", &d, &env.gen);
    }
    try engine.commit();
    try testing.expect(engine.take_compact());
    const slab_before = engine.get_collection("app", "c").?.slab_runs.items[0].first;
    try engine.compact();
    try testing.expect(engine.get_collection("app", "c").?.slab_runs.items[0].first != slab_before);

    // The rebuild abandoned the old slab extent and every page the old trees
    // occupied. Those must be handed back, not merely queued.
    try testing.expect(engine.pager.free_ready_pages() > 0);

    // And the next allocation actually uses them rather than the tail.
    const tail_before = engine.pager.alloc_tail;
    for (0..300) |i| {
        var d = try make_doc(gpa, @intCast(i), "zzz");
        defer d.deinit();
        _ = try engine.replace("app", "c", &d, &env.gen);
    }
    try engine.commit();
    try testing.expect(engine.pager.alloc_tail < tail_before + engine.pager.free_ready_pages() + 64);
    try testing.expectEqual(@as(u64, 300), engine.live_docs);
}

test "reopen carries the garbage counter across a restart" {
    // It carries it by *recomputing* it: `read_catalog` sums
    // `slab_used - live_bytes` over the collections the catalog lists, rather
    // than trusting the watermark's cached copy. That is a stronger claim than
    // the hint was -- a collection dropped since the last checkpoint is simply
    // not in the sum, where the hint kept charging the engine for it.
    //
    // Mutation: drop the accumulation in `read_catalog`; `engine2.dead_bytes`
    // reads zero below.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var dead_before: u64 = 0;
    var live_before: u64 = 0;
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        engine.compact_threshold = std.math.maxInt(u64); // never rebuild here
        try engine.lock();
        for (0..100) |i| {
            var d = try make_doc(gpa, @intCast(i), "x");
            defer d.deinit();
            try engine.insert("app", "c", &d, &env.gen);
        }
        for (0..50) |i| {
            var d = try make_doc(gpa, @intCast(i), "yy");
            defer d.deinit();
            _ = try engine.replace("app", "c", &d, &env.gen);
        }
        try engine.commit();
        try engine.checkpoint();
        dead_before = engine.dead_bytes;
        live_before = engine.live_bytes;
        engine.unlock();
        try testing.expect(dead_before > 0);
    }

    var engine2 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine2.deinit();
    try testing.expectEqual(dead_before, engine2.dead_bytes);
    try testing.expectEqual(live_before, engine2.live_bytes);
    // And it is the sum over collections on both sides of the restart, not a
    // number kept beside them.
    const reopened = engine2.get_collection("app", "c").?;
    try testing.expectEqual(reopened.slab_used - reopened.live_bytes, engine2.dead_bytes);
}

test "the slab counts what the appender skips" {
    // `slab_used` only ever grew by a document's length, so the two places the
    // appender writes slab off went uncounted: the gap left when a checkpoint
    // freezes the page the cursor points into and the cursor moves up to the
    // next system page, and the tail of an extent abandoned for a document that
    // no longer fits. Real garbage -- only a rebuild gets it back -- and
    // invisible to the trigger that decides whether a rebuild is worth doing.
    //
    // Mutation: drop either `note_skip` call in `slab_reserve`. Red on the
    // matching half below. Dropping the one in `slab_append` is not covered
    // here: it needs a publish between the reservation and the append, which is
    // what "a checkpoint runs alongside writers on several collections"
    // arranges, and the accounting assertion in `checkpoint` is what catches it.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);

    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64); // no rebuild mid-test
    try engine.lock();
    defer engine.unlock();

    for (0..200) |i| {
        var d = try make_doc(gpa, @intCast(i), "x");
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    try engine.commit();
    const coll = engine.get_collection("app", "c").?;
    // Nothing is dead yet: every document inserted is still live and the slab
    // has been walked straight through.
    try testing.expectEqual(@as(u64, 0), engine.dead_bytes);
    try testing.expectEqual(coll.slab_used, coll.live_bytes);

    // 1. The round-up. The checkpoint freezes the page the cursor is in, so the
    //    next append resumes at the next system page and the bytes in between
    //    are never written.
    try engine.checkpoint();
    const tail_before = coll.slab_tail;
    const gap = std.mem.alignForward(u64, tail_before, pgr.map_align) - tail_before;
    try testing.expect(gap > 0);
    {
        var d = try make_doc(gpa, 1000, "x");
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    try engine.commit();
    try testing.expectEqual(gap, engine.dead_bytes);
    try testing.expectEqual(coll.slab_used - coll.live_bytes, engine.dead_bytes);

    // 2. The abandoned tail. A document bigger than the standard extent takes
    //    one of its own, and everything left in the extent being walked away
    //    from is unreachable -- the extent stays allocated to this collection.
    //
    // 200 small documents have used a few KB of the collection's first extent,
    // which is 256 KiB (`slab_extent_first_pages`), so nearly all of it is left.
    const abandoned = coll.slab_end - coll.slab_tail;
    try testing.expect(abandoned > 128 * 1024);
    {
        const big = try gpa.alloc(u8, 9 * 1024 * 1024);
        defer gpa.free(big);
        @memset(big, 'z');
        var d = try make_doc(gpa, 1001, big);
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    try engine.commit();
    try testing.expectEqual(gap + abandoned, engine.dead_bytes);
    try testing.expectEqual(coll.slab_used - coll.live_bytes, engine.dead_bytes);

    // And the next checkpoint gives most of it straight back. An abandoned
    // extent tail is whole windows with nothing live in them, which is exactly
    // what window reclamation is for -- so counting it was not bookkeeping for
    // its own sake, it is what made this reclaimable at all.
    //
    // What stays is the edges: the round-up gap, which shares its window with
    // the live documents below it, and the bytes of the run outside any whole
    // window.
    try engine.checkpoint();
    try testing.expect(engine.reclaimed_bytes > 128 * 1024);
    try testing.expectEqual(gap + abandoned - engine.reclaimed_bytes, engine.dead_bytes);
    try testing.expectEqual(coll.slab_used - coll.live_bytes, engine.dead_bytes);
    try testing.expect(engine.dead_bytes < gap + 2 * pgr.map_align);
}

test "a rebuild leaves behind what its own copying skipped" {
    // `compact` used to set `dead_bytes = 0`, on the reasoning that a repack
    // holds only live bytes. It does not: the repack appends through the same
    // slab, so it abandons an extent tail whenever the next document no longer
    // fits. Zeroing the counter there broke the identity the checkpoint asserts
    // -- and understated the garbage, so a collection that fragments on every
    // rebuild would never be rebuilt again.
    //
    // Mutation: put `self.dead_bytes = 0;` back. Red below, and the checkpoint
    // inside `compact` aborts on the accounting assertion before it gets there.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);

    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64); // rebuild only when told to
    try engine.lock();
    defer engine.unlock();

    // Documents big enough that two of them do not fit in one 8 MiB extent, so
    // the copying itself has to abandon a tail.
    const big = try gpa.alloc(u8, 5 * 1024 * 1024);
    defer gpa.free(big);
    @memset(big, 'z');
    for (0..3) |i| {
        var d = try make_doc(gpa, @intCast(i), big);
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    try engine.commit();

    // One of them becomes garbage, which is what the rebuild is for.
    try testing.expect(try engine.remove_by_id("app", "c", .{ .int32 = 1 }));
    try engine.commit();

    try engine.compact();

    const coll = engine.get_collection("app", "c").?;
    try testing.expectEqual(@as(u64, 2), coll.doc_count);
    // The deleted document is gone from the slab, and the gap the copy left
    // between the two survivors is now mostly gone too -- `compact` ends in a
    // checkpoint, and a checkpoint reclaims whole windows. What survives is the
    // edges of that gap, which is a smaller number than this test used to
    // assert but the same statement: the counter is *not* zeroed, and it equals
    // what the collection actually has.
    try testing.expectEqual(coll.slab_used - coll.live_bytes, engine.dead_bytes);
    try testing.expect(engine.reclaimed_bytes > 2 * 1024 * 1024);
    try testing.expect(engine.dead_bytes > 0);
    try testing.expect(engine.dead_bytes < 4 * pgr.map_align);
}

test "dropping a collection does not arm compaction" {
    // `free_collection` charged the engine's `dead_bytes` with the dropped
    // collection's *live* bytes, having just handed every page it owned back to
    // the pager on the following line. A drop of a large collection therefore
    // asked for a rebuild -- a full copy of every collection that was left --
    // to reclaim space that had already been reclaimed. Its own garbage was
    // wrong the other way: it stayed on the engine's books after the pages
    // holding it were gone.
    //
    // Mutation: restore `self.dead_bytes += coll.live_bytes;`, or delete the
    // subtraction of `coll.slab_used - coll.live_bytes`. Either one is red on
    // the equality below, and the first also re-arms the trigger.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);

    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64); // no rebuild while setting up
    try engine.lock();
    defer engine.unlock();

    // A small collection that survives, and a large one that does not. Both
    // hold garbage, so the drop has to keep one collection's and discard the
    // other's.
    for (0..40) |i| {
        var d = try make_doc(gpa, @intCast(i), "x");
        defer d.deinit();
        try engine.insert("app", "keep", &d, &env.gen);
    }
    for (0..200) |i| {
        var d = try make_doc(gpa, @intCast(i), "x");
        defer d.deinit();
        try engine.insert("app", "gone", &d, &env.gen);
    }
    for (0..10) |i| {
        var d = try make_doc(gpa, @intCast(i), "yy");
        defer d.deinit();
        _ = try engine.replace("app", "keep", &d, &env.gen);
    }
    for (0..200) |i| {
        var d = try make_doc(gpa, @intCast(i), "yy");
        defer d.deinit();
        _ = try engine.replace("app", "gone", &d, &env.gen);
    }
    try engine.commit();

    const keep = engine.get_collection("app", "keep").?;
    const keep_dead = keep.slab_used - keep.live_bytes;
    const keep_live = keep.live_bytes;
    try testing.expect(keep_dead > 0);
    try testing.expect(engine.dead_bytes > keep_dead);

    // Arm the trigger for what the two of them hold between them.
    engine.compact_threshold = keep_dead + 1;
    engine.note_compact();
    try testing.expect(engine.take_compact());

    try engine.lock_catalog(true);
    try testing.expect(try engine.drop_collection("app", "gone"));
    engine.unlock_catalog(true);
    try testing.expectEqual(keep_dead, engine.dead_bytes);
    try testing.expectEqual(keep_live, engine.live_bytes);

    // The next write reconsiders the trigger and finds nothing worth a rebuild:
    // what the drop reclaimed is not garbage, it is free.
    engine.note_compact();
    try testing.expect(!engine.take_compact());

    // The catalog agrees, which is what the reopened engine will read.
    try engine.checkpoint();
    try testing.expectEqual(keep_dead, engine.dead_bytes);
}

test "several collection locks are taken in one order, whatever order they are named in" {
    // `Collection.lock`'s header has said "never more than one collection lock
    // at a time" since it was written, and nothing enforced it -- there was
    // never a second lock to order against. A transaction spanning two
    // collections is the first thing that needs two, and two callers taking
    // (a, b) and (b, a) deadlock rather than failing.
    //
    // The order is `(db, coll)` lexical and the set sorts itself, so the
    // failure this test is really about -- an unordered acquisition -- cannot
    // be written. What it checks is that the sort is the one claimed, that
    // naming a collection twice takes its lock once (twice would self-deadlock
    // on an RwLock), and that a missing namespace is skipped rather than
    // created.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    try engine.lock();
    for ([_][2][]const u8{
        .{ "b", "z" }, .{ "a", "m" }, .{ "b", "a" }, .{ "a", "a" },
    }) |ns| {
        var d = try make_doc(gpa, 1, "x");
        defer d.deinit();
        try engine.insert(ns[0], ns[1], &d, &env.gen);
    }
    engine.unlock();

    var set = Engine.LockSet.init(&engine, true);
    try set.add("b", "z");
    try set.add("a", "m");
    try set.add("b", "a");
    try set.add("a", "a");
    try set.add("b", "z"); // named twice on purpose
    try set.add("a", "gone"); // never created
    try testing.expectEqual(@as(usize, 5), set.n);

    try engine.lock_catalog(false);
    try set.acquire();
    // Four exist, so four locks; the missing one is skipped.
    try testing.expectEqual(@as(usize, 4), set.n_held);
    // And they were taken lowest-first: (a,a) (a,m) (b,a) (b,z).
    const want = [_][2][]const u8{ .{ "a", "a" }, .{ "a", "m" }, .{ "b", "a" }, .{ "b", "z" } };
    for (want, 0..) |ns, i| {
        try testing.expect(set.held[i] == engine.get_collection(ns[0], ns[1]).?);
    }
    set.release();
    engine.unlock_catalog(false);
    try testing.expectEqual(@as(usize, 0), set.n_held);

    // Released for real: the same set can be taken again, which it could not
    // if `release` had left one held.
    try engine.lock_catalog(false);
    try set.acquire();
    set.release();
    engine.unlock_catalog(false);

    // And the bound is a refusal rather than an overflow.
    var wide = Engine.LockSet.init(&engine, false);
    var names: [Engine.max_locked_collections + 1][8]u8 = undefined;
    for (&names, 0..) |*buf, i| {
        _ = std.fmt.bufPrint(buf, "c{d}", .{i}) catch unreachable;
    }
    for (names[0..Engine.max_locked_collections], 0..) |*buf, i| {
        try wide.add("d", buf[0..if (i < 10) @as(usize, 2) else 3]);
    }
    try testing.expectError(
        error.TooManyCollections,
        wide.add("d", "one-too-many"),
    );
}

test "a dropped namespace stays dropped across a reopen" {
    // It did not. Neither `drop` nor `dropDatabase` wrote a log record, so
    // replay rebuilt the collection out of the records that preceded the drop
    // and handed back every document -- a client was told its data was gone
    // and the next restart disagreed.
    //
    // Mutation check: remove the `log_append(.drop_collection, ...)` and the
    // first expectation here goes red with the documents back.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        try engine.lock();
        for ([_]i32{ 1, 2 }) |id| {
            var d = try make_doc(gpa, id, "x");
            defer d.deinit();
            try engine.insert("app", "users", &d, &env.gen);
        }
        var keep = try make_doc(gpa, 9, "keep");
        defer keep.deinit();
        try engine.insert("app", "other", &keep, &env.gen);
        var elsewhere = try make_doc(gpa, 1, "elsewhere");
        defer elsewhere.deinit();
        try engine.insert("scratch", "t", &elsewhere, &env.gen);

        try engine.lock_catalog(true);
        try testing.expect(try engine.drop_collection("app", "users"));
        engine.unlock_catalog(true);
        try testing.expect(try engine.drop_database("scratch"));

        // Re-created *after* the drop: what survives is the write that came
        // after it, and nothing from before -- which is the ordering the
        // replay has to respect rather than a special case.
        var again = try make_doc(gpa, 3, "again");
        defer again.deinit();
        try engine.insert("app", "users", &again, &env.gen);
        try engine.commit();
        engine.unlock();
    }

    var engine2 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine2.deinit();
    try engine2.lock();
    defer engine2.unlock();
    const users = engine2.get_collection("app", "users").?;
    try testing.expectEqual(@as(u64, 1), users.doc_count);
    for ([_]i32{ 1, 2 }) |id| {
        const k = try id_key_for(gpa, bson.Value{ .int32 = id });
        defer gpa.free(k);
        try testing.expect(engine2.get_doc("app", "users", k) == null);
    }
    const k3 = try id_key_for(gpa, bson.Value{ .int32 = 3 });
    defer gpa.free(k3);
    try testing.expect(engine2.get_doc("app", "users", k3) != null);
    // The collection beside it, and the database that was never dropped, are
    // untouched; the dropped database is gone whole.
    try testing.expect(engine2.get_collection("app", "other") != null);
    try testing.expect(engine2.get_collection("scratch", "t") == null);
}

test "reopen replays log" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        var d1 = try make_doc(gpa, 1, "alice");
        defer d1.deinit();
        var d2 = try make_doc(gpa, 2, "bob");
        defer d2.deinit();
        try engine.lock();
        try engine.insert("app", "users", &d1, &env.gen);
        try engine.insert("app", "users", &d2, &env.gen);
        _ = try engine.remove_by_id("app", "users", .{ .int32 = 2 });
        engine.unlock();
    }

    var engine2 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine2.deinit();
    try engine2.lock();
    const id_key = try id_key_for(gpa, bson.Value{ .int32 = 2 });
    defer gpa.free(id_key);
    try testing.expect(engine2.get_doc("app", "users", id_key) == null);
    const id_key1 = try id_key_for(gpa, bson.Value{ .int32 = 1 });
    defer gpa.free(id_key1);
    try testing.expectEqualStrings("alice", (try bson.get_at(gpa, engine2.get_doc("app", "users", id_key1).?, "name")).?.string);
    engine2.unlock();
}

test "auto _id generation survives reopen" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();

        var doc = try make_doc(gpa, 0, "no-id-here");
        defer doc.deinit();
        // strip _id
        const stripped = doc.pairs[1..];

        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        var d2 = try bson.Document.alloc(gpa, try arena.allocator().dupe(bson.Pair, stripped));
        defer d2.deinit();

        try engine.lock();
        try engine.insert("app", "no_ids", &d2, &env.gen);
        engine.unlock();
    }

    var engine2 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine2.deinit();
    const coll = engine2.get_collection("app", "no_ids").?;
    var it = coll.id_index.iter();
    var count: usize = 0;
    while (it.next()) |entry| {
        count += 1;
        const b = try coll.doc_bytes(entry.off);
        try testing.expect((try bson.get_at(gpa, b, "_id")).?.object_id.len == 12);
    }
    try testing.expectEqual(@as(usize, 1), count);
}

test "compaction rewrites log and keeps data" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        engine.compact_threshold = 1; // always compact
        defer engine.deinit();

        var docs: [4]bson.Document = undefined;
        defer for (&docs) |*d| d.deinit();
        try engine.lock();
        for (0..4) |i| {
            docs[i] = try make_doc(gpa, @intCast(i + 1), "user-{d}");
            try engine.insert("app", "users", &docs[i], &env.gen);
        }
        try engine.commit();
        // threshold 1 makes every write want a compaction; run it.
        if (engine.take_compact()) try engine.compact();
        engine.unlock();
    }

    // Reopen after compaction and keep writing: with the log reopened at
    // end_pos 0, appends would clobber the compacted records.
    var engine2 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine2.deinit();
    try engine2.lock();
    var extra = try make_doc(gpa, 5, "eve");
    defer extra.deinit();
    try engine2.insert("app", "users", &extra, &env.gen);
    try engine2.commit();
    engine2.unlock();

    var engine3 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine3.deinit();
    try engine3.lock();
    for (1..6) |i| {
        const id_key = try id_key_for(gpa, bson.Value{ .int32 = @intCast(i) });
        defer gpa.free(id_key);
        try testing.expect(engine3.get_doc("app", "users", id_key) != null);
    }
    engine3.unlock();
}

test "collection creation keeps the catalog exclusive until the collection is unlocked" {
    const gpa = testing.allocator;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open(gpa, io, tmp.path);
    defer engine.deinit();

    var catalog_write = false;
    try engine.lock_catalog(false);
    defer engine.unlock_catalog(catalog_write);
    const coll = (try engine.lock_collection("app", "new", true, true, &catalog_write)).?;
    defer engine.unlock_collection(coll, true);
    // Reacquiring a shared catalog lock while holding the collection can wait
    // behind another creator that holds the catalog and waits for this lock.
    try testing.expect(catalog_write);
    try testing.expect(engine.catalog_exclusive.load(.acquire));
}

test "a checkpoint runs alongside writers on several collections" {
    // `write_catalog` reads each collection's slab extents, indexes and byte
    // counters while holding only the *shared catalog* lock -- and a writer
    // holds that same lock shared, taking the collection's lock exclusively.
    // So the snapshot walked structures its owner was free to mutate, and
    // `slab_runs` is an ArrayList a new extent inserts into: a reallocation
    // mid-walk leaves the serializer reading freed memory.
    //
    // Several collections rather than one, because the interesting overlap is a
    // writer on collection B while the catalog is serializing collection A.
    //
    // Mutation check: drop the `lockShared` from `write_catalog`'s collection
    // loop. Not reliably red -- a data race never is -- but it runs under
    // ReleaseSafe, where the reads it makes are bounds-checked.
    const gpa = testing.allocator;
    var threaded: std.Io.Threaded = .init(gpa, .{ .async_limit = .nothing });
    defer threaded.deinit();
    const io = threaded.io();

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();

    const colls = [_][]const u8{ "a", "b", "c", "d" };
    const per_coll: i32 = 150;
    var done = std.atomic.Value(usize).init(colls.len);

    const Worker = struct {
        fn writer(
            e: *Engine,
            name: []const u8,
            left: *std.atomic.Value(usize),
            alloc: std.mem.Allocator,
        ) error{Canceled}!void {
            defer _ = left.fetchSub(1, .release);
            for (1..per_coll + 1) |i| {
                var doc = make_doc(alloc, @intCast(i), "user") catch return error.Canceled;
                defer doc.deinit();
                {
                    var catalog_write = false;
                    e.lock_catalog(false) catch return error.Canceled;
                    defer e.unlock_catalog(catalog_write);
                    const coll = (e.lock_collection("app", name, true, true, &catalog_write) catch
                        return error.Canceled) orelse return error.Canceled;
                    defer e.unlock_collection(coll, true);
                    e.insert("app", name, &doc, undefined) catch return error.Canceled;
                }
                // As the dispatch epilogue does (commands.zig): the append bumps
                // `seq`, the commit is what makes it durable, and a checkpoint
                // may only describe what is durable.
                e.commit() catch return error.Canceled;
            }
        }

        fn checkpointer(e: *Engine, left: *std.atomic.Value(usize)) error{Canceled}!void {
            while (left.load(.acquire) > 0) {
                try e.io.checkCancel();
                // Errors are the point of the retry loop inside `checkpoint`,
                // not a failure of this test; a checkpoint that gives up under
                // sustained writes has still not corrupted anything.
                e.checkpoint() catch {};
            }
        }
    };

    var group: std.Io.Group = .init;
    defer group.cancel(io);
    for (colls) |name| try group.concurrent(io, Worker.writer, .{ &engine, name, &done, gpa });
    try group.concurrent(io, Worker.checkpointer, .{ &engine, &done });
    try group.await(io);

    // Every write is still there, and the catalog the checkpoints wrote agrees
    // with the engine -- the second half is what `write_catalog`'s own assertion
    // checks on the way through.
    try engine.checkpoint();
    try engine.lock_read();
    defer engine.unlock_read();
    var live_sum: u64 = 0;
    var dead_sum: u64 = 0;
    var docs_sum: u64 = 0;
    for (colls) |name| {
        const coll = engine.get_collection("app", name) orelse return error.TestUnexpectedResult;
        try testing.expectEqual(@as(usize, @intCast(per_coll)), coll.id_index.count());
        live_sum += coll.live_bytes;
        dead_sum += coll.slab_used - coll.live_bytes;
        docs_sum += coll.doc_count;
    }
    // The engine's counters are the sums over collections, checked once
    // everything is quiet rather than left to `checkpoint`'s own assertion --
    // which only runs on a checkpoint that happened to fall in a gap between
    // writes, so under sustained load it can go a whole run without firing.
    // Every writer here held nothing but its own collection's lock while moving
    // these, so a lost update lands exactly as a mismatch on one of these three.
    try testing.expectEqual(live_sum, engine.live_bytes);
    try testing.expectEqual(dead_sum, engine.dead_bytes);
    try testing.expectEqual(docs_sum, engine.live_docs);
}

test "checkpoints reclaim under concurrent writers without losing a page" {
    // Reclamation is now a checkpoint phase, so it runs concurrently with
    // writers and with a second checkpoint -- two are reachable without
    // contrivance, since a writer's epilogue can claim the pending flag while
    // another is inside `compact`, which checkpoints of its own.
    //
    // The ownership assertion in `write_catalog` is armed here: no collection
    // may claim a run the pager has already been given. That is the one failure
    // this design can produce silently, and it is proven to fire -- have
    // `reclaim_windows` free the pages and keep the old run list, and this test
    // panics on it.
    //
    // What it does *not* do is reproduce the interleaving `checkpoint_lock`
    // exists for; removing that lock leaves this green. The lock is there by
    // argument, and this is the harness that would catch the argument being
    // wrong. Said plainly rather than left to be assumed.
    const gpa = testing.allocator;
    var threaded: std.Io.Threaded = .init(gpa, .{ .async_limit = .nothing });
    defer threaded.deinit();
    const io = threaded.io();

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = std.math.maxInt(u64); // no rebuild may intervene

    var done = std.atomic.Value(usize).init(1);
    const Worker = struct {
        fn writer(e: *Engine, left: *std.atomic.Value(usize), alloc: std.mem.Allocator) error{Canceled}!void {
            defer _ = left.fetchSub(1, .release);
            for (0..300) |i| {
                var doc = make_padded(alloc, @intCast(i), 4000) catch return error.Canceled;
                defer doc.deinit();
                {
                    var catalog_write = false;
                    e.lock_catalog(false) catch return error.Canceled;
                    defer e.unlock_catalog(catalog_write);
                    const coll = (e.lock_collection("app", "c", true, true, &catalog_write) catch
                        return error.Canceled) orelse return error.Canceled;
                    defer e.unlock_collection(coll, true);
                    e.insert("app", "c", &doc, undefined) catch return error.Canceled;
                    if (i % 3 == 2) _ = e.remove_by_id("app", "c", .{ .int32 = @intCast(i - 1) }) catch
                        return error.Canceled;
                }
                e.commit() catch return error.Canceled;
            }
        }

        fn checkpointer(e: *Engine, left: *std.atomic.Value(usize)) error{Canceled}!void {
            while (left.load(.acquire) > 0) {
                try e.io.checkCancel();
                e.checkpoint() catch {};
            }
        }
    };

    var group: std.Io.Group = .init;
    defer group.cancel(io);
    try group.concurrent(io, Worker.writer, .{ &engine, &done, gpa });
    try group.concurrent(io, Worker.checkpointer, .{ &engine, &done });
    try group.concurrent(io, Worker.checkpointer, .{ &engine, &done });
    try group.await(io);

    // Checkpoints actually happened, and the last one published cleanly: the
    // watermark the pager loaded is the generation it just wrote.
    const generation = engine.pager.generation;
    try testing.expect(generation > 1);
    try engine.checkpoint();
    try testing.expectEqual(generation + 1, engine.pager.generation);
    try testing.expectEqual(generation + 1, engine.pager.loaded.generation);

    // And the accounting the two of them were racing on still adds up.
    const coll = engine.get_collection("app", "c").?;
    try testing.expectEqual(coll.slab_used - coll.live_bytes, engine.dead_bytes);
    try testing.expectEqual(
        coll.slab_used - coll.live_bytes,
        coll.dead_located + coll.dead_unlocated,
    );
}

test "concurrent readers and writers on a threaded Io" {
    // Real worker threads: writers hold the exclusive lock, readers the
    // shared lock. Proves the RwLock split keeps committed writes visible
    // to concurrent readers and never corrupts the maps.
    const gpa = testing.allocator;
    var threaded: std.Io.Threaded = .init(gpa, .{ .async_limit = .nothing });
    defer threaded.deinit();
    const io = threaded.io();

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();

    const writers = 4;
    const readers = 4;
    const per_writer: i32 = 200;
    const total: i32 = writers * per_writer;
    var next_id = std.atomic.Value(i32).init(1);
    var remaining = std.atomic.Value(usize).init(writers);

    const Worker = struct {
        fn writer(
            e: *Engine,
            id_counter: *std.atomic.Value(i32),
            pending: *std.atomic.Value(usize),
            alloc: std.mem.Allocator,
        ) error{Canceled}!void {
            defer _ = pending.fetchSub(1, .release);
            while (true) {
                const id = id_counter.fetchAdd(1, .monotonic);
                if (id > total) return;
                var doc = make_doc(alloc, id, "user") catch return error.Canceled;
                defer doc.deinit();
                e.lock() catch return error.Canceled;
                defer e.unlock();
                e.insert("app", "users", &doc, undefined) catch return error.Canceled;
            }
        }

        fn reader(e: *Engine, pending: *std.atomic.Value(usize)) error{Canceled}!void {
            while (pending.load(.acquire) > 0) {
                try e.io.checkCancel();
                e.lock_read() catch return error.Canceled;
                defer e.unlock_read();
                if (e.get_collection("app", "users")) |coll| {
                    var n: usize = 0;
                    var it = coll.id_index.iter();
                    while (it.next()) |_| n += 1;
                    // A reader must never observe more docs than can exist.
                    if (n > @as(usize, @intCast(total))) return error.Canceled;
                }
            }
        }
    };

    var group: std.Io.Group = .init;
    defer group.cancel(io);
    for (0..readers) |_| try group.concurrent(io, Worker.reader, .{ &engine, &remaining });
    for (0..writers) |_| try group.concurrent(io, Worker.writer, .{ &engine, &next_id, &remaining, gpa });
    try group.await(io);

    // Every committed write must be visible once all writers finish.
    try engine.lock_read();
    defer engine.unlock_read();
    const coll = engine.get_collection("app", "users") orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(usize, @intCast(total)), coll.id_index.count());
    for (1..total + 1) |i| {
        const id_key = try id_key_for(gpa, bson.Value{ .int32 = @intCast(i) });
        defer gpa.free(id_key);
        try testing.expect(engine.get_doc("app", "users", id_key) != null);
    }
}

test "compact yields to a compaction already in flight" {
    // The guard's contract, checked deterministically. Two compactions at once
    // share one tmp path and each ends in a rename onto the log, so the second
    // truncates and rewrites the file the first is about to publish -- and the
    // first then renames whatever the second left there over the live log.
    //
    // The real interleaving is hard to force: `compact_snapshot_coll` holds each
    // collection's write lock while writing its snapshot, so two compactions
    // serialize there, and an insert cannot re-arm `compact_pending` while that
    // lock is held either. The overlap window is only between the end of one
    // snapshot and its rename. Rather than race for it, drive the flag directly
    // and pin what the guard promises.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    engine.compact_threshold = 1;

    // Leave real garbage behind, so a compaction that ran would be visible:
    // `compact` resets dead_docs to zero and nothing else does.
    try engine.lock();
    var doc = try make_doc(gpa, 1, "alice");
    defer doc.deinit();
    try engine.insert("app", "users", &doc, &env.gen);
    var doc2 = try make_doc(gpa, 1, "alice-again");
    defer doc2.deinit();
    // A replace supersedes the first record, leaving it behind as garbage.
    _ = try engine.replace("app", "users", &doc2, &env.gen);
    try engine.commit();
    engine.unlock();
    try testing.expect(engine.dead_docs > 0);
    const dead_before = engine.dead_docs;

    // With a compaction "in flight", compact must return without rewriting.
    engine.compacting.store(true, .release);
    try engine.compact();
    try testing.expectEqual(dead_before, engine.dead_docs);

    // With the slot free, the same call does the work -- proving the assertion
    // above came from the guard and not from there being nothing to do.
    engine.compacting.store(false, .release);
    try engine.compact();
    try testing.expectEqual(@as(u64, 0), engine.dead_docs);
}

test "concurrent writers compacting: the log survives a reopen" {
    // Real worker threads driving compaction while other writers append, each
    // following the lock sequence the server's dispatch uses (catalog ->
    // collection -> release both -> commit -> compact). Every other compaction
    // test is single-threaded, so this is the only coverage of the whole write
    // path under genuine contention.
    //
    // What it proves: concurrent compaction leaves a log that replays to
    // exactly the right documents. The count is checked exactly -- too few
    // means a rewrite was published half-written, too many means a stale tmp
    // tail was replayed as live data.
    //
    // What it does not prove: that either specific race is fixed. Both windows
    // are too narrow to hit reliably (see the test above), and this test passes
    // with the `compacting` guard removed. It is a smoke test for the path, not
    // a regression test for the guard; the deterministic tests above and in
    // storage.zig are what pin those two invariants.
    const gpa = testing.allocator;
    var threaded: std.Io.Threaded = .init(gpa, .{ .async_limit = .nothing });
    defer threaded.deinit();
    const io = threaded.io();

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);

    const writers = 4;
    const per_writer: i32 = 60;
    const total: i32 = writers * per_writer;

    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        // Every write wants a compaction, so writers pile into compact() with
        // maximum overlap -- the point of the test.
        engine.compact_threshold = 1;

        var next_id = std.atomic.Value(i32).init(1);

        const Worker = struct {
            /// The in-lock half of a write command: the collection lock is
            /// taken under the catalog lock, and both are released on return --
            /// so the caller's commit runs holding neither, exactly as the
            /// server's dispatch epilogue does.
            fn insert_locked(e: *Engine, doc: *bson.Document) !void {
                var catalog_write = false;
                try e.lock_catalog(false);
                defer e.unlock_catalog(catalog_write);
                const coll = try e.lock_collection("app", "users", true, true, &catalog_write);
                if (coll) |c| {
                    defer e.unlock_collection(c, true);
                    try e.insert("app", "users", doc, undefined);
                }
            }

            fn writer(
                e: *Engine,
                id_counter: *std.atomic.Value(i32),
                alloc: std.mem.Allocator,
            ) error{Canceled}!void {
                while (true) {
                    const id = id_counter.fetchAdd(1, .monotonic);
                    if (id > total) return;
                    var doc = make_doc(alloc, id, "user") catch return error.Canceled;
                    defer doc.deinit();
                    // Ids come from the shared counter, so no insert here can
                    // legitimately fail; any error is a real defect.
                    insert_locked(e, &doc) catch return error.Canceled;
                    e.commit() catch return error.Canceled;
                    if (e.take_compact()) e.compact() catch return error.Canceled;
                }
            }
        };

        var group: std.Io.Group = .init;
        defer group.cancel(io);
        for (0..writers) |_| try group.concurrent(io, Worker.writer, .{ &engine, &next_id, gpa });
        try group.await(io);
    }

    // Reopen from disk: this replays the log that compaction left behind, which
    // is the only place the races above are observable.
    var reopened = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer reopened.deinit();
    try reopened.lock_read();
    defer reopened.unlock_read();
    const coll = reopened.get_collection("app", "users") orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(usize, @intCast(total)), coll.id_index.count());
    for (1..total + 1) |i| {
        const id_key = try id_key_for(gpa, bson.Value{ .int32 = @intCast(i) });
        defer gpa.free(id_key);
        try testing.expect(reopened.get_doc("app", "users", id_key) != null);
    }
}

// -- index tests -----------------------------------------------------------

/// A spec document for a single-path index, built by serializing and
/// re-parsing so the pairs are arena-owned.
fn index_spec(
    gpa: std.mem.Allocator,
    path: []const u8,
    name: []const u8,
    unique: bool,
    sparse: bool,
    ttl: ?i64,
) !bson.Document {
    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(gpa);
    var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
    defer pairs.deinit(gpa);
    try pairs.appendSlice(gpa, &.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = path, .value = .{ .int32 = 1 } }} } },
        .{ .key = "name", .value = .{ .string = name } },
        .{ .key = "unique", .value = .{ .bool = unique } },
        .{ .key = "sparse", .value = .{ .bool = sparse } },
    });
    if (ttl) |secs| try pairs.append(gpa, .{ .key = "expireAfterSeconds", .value = .{ .int64 = secs } });
    try bson.write_doc(pairs.items, gpa, &out);
    return bson.Document.parse(gpa, out.items);
}

/// Number of entries the named index has for a single-value equality key.
fn index_count(
    gpa: std.mem.Allocator,
    engine: *Engine,
    db_name: []const u8,
    coll_name: []const u8,
    name: []const u8,
    key_value: bson.Value,
) !usize {
    const coll = engine.get_collection(db_name, coll_name) orelse return 0;
    for (coll.indexes.items) |ix| {
        if (std.mem.eql(u8, ix.name, name)) {
            var out: std.ArrayListUnmanaged(u64) = .empty;
            defer out.deinit(gpa);
            try ix.lookup_eq(gpa, &.{key_value}, &out);
            return out.items.len;
        }
    }
    return 0;
}

fn make_keyed(gpa: std.mem.Allocator, id: i32, k: i32) !bson.Document {
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const pairs = try arena.allocator().alloc(bson.Pair, 2);
    pairs[0] = .{ .key = try arena.allocator().dupe(u8, "_id"), .value = .{ .int32 = id } };
    pairs[1] = .{ .key = try arena.allocator().dupe(u8, "k"), .value = .{ .int32 = k } };
    return .{ .arena = arena, .pairs = pairs };
}

fn make_user(gpa: std.mem.Allocator, id: i32, email: []const u8) !bson.Document {
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const pairs = try arena.allocator().alloc(bson.Pair, 2);
    pairs[0] = .{ .key = try arena.allocator().dupe(u8, "_id"), .value = .{ .int32 = id } };
    pairs[1] = .{ .key = try arena.allocator().dupe(u8, "email"), .value = .{ .string = try arena.allocator().dupe(u8, email) } };
    return .{ .arena = arena, .pairs = pairs };
}

test "unique index enforced on insert, replace, and upsert-conflict" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();

    var spec = try index_spec(gpa, "email", "email_1", true, false, null);
    defer spec.deinit();
    try engine.lock();
    _ = try engine.create_index("app", "users", &spec);

    var d1 = try make_user(gpa, 1, "a@x.io");
    defer d1.deinit();
    try engine.insert("app", "users", &d1, &env.gen);

    // A second doc with the same email is rejected and never logged.
    var d2 = try make_user(gpa, 2, "a@x.io");
    defer d2.deinit();
    try testing.expectError(error.DuplicateKeyIndex, engine.insert("app", "users", &d2, &env.gen));
    try testing.expectEqualStrings("email_1", engine.get_collection("app", "users").?.dup_index.?);

    // A replace that keeps its own email is fine (own entries excluded).
    var d1b = try make_user(gpa, 1, "a@x.io");
    defer d1b.deinit();
    _ = try engine.replace("app", "users", &d1b, &env.gen);
    try testing.expectEqual(@as(usize, 1), try index_count(gpa, &engine, "app", "users", "email_1", .{ .string = "a@x.io" }));

    // An update that would collide is rejected.
    var d2b = try make_user(gpa, 2, "a@x.io");
    defer d2b.deinit();
    try testing.expectError(error.DuplicateKeyIndex, engine.replace("app", "users", &d2b, &env.gen));

    // A different email still inserts.
    var d3 = try make_user(gpa, 3, "b@x.io");
    defer d3.deinit();
    try engine.insert("app", "users", &d3, &env.gen);
    engine.unlock();
}

test "index maintained across update and delete" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();

    var spec = try index_spec(gpa, "a", "a_1", false, false, null);
    defer spec.deinit();
    try engine.lock();
    _ = try engine.create_index("app", "items", &spec);

    var d1 = try doc_with_a(gpa, 1, 10);
    defer d1.deinit();
    var d2 = try doc_with_a(gpa, 2, 20);
    defer d2.deinit();
    try engine.insert("app", "items", &d1, &env.gen);
    try engine.insert("app", "items", &d2, &env.gen);
    try testing.expectEqual(@as(usize, 1), try index_count(gpa, &engine, "app", "items", "a_1", .{ .int32 = 20 }));

    // Replace doc 1 with a new value: old entry gone, new entry present.
    var d1b = try doc_with_a(gpa, 1, 30);
    defer d1b.deinit();
    _ = try engine.replace("app", "items", &d1b, &env.gen);
    try testing.expectEqual(@as(usize, 0), try index_count(gpa, &engine, "app", "items", "a_1", .{ .int32 = 10 }));
    try testing.expectEqual(@as(usize, 1), try index_count(gpa, &engine, "app", "items", "a_1", .{ .int32 = 30 }));

    // Delete doc 2: its entry is removed.
    _ = try engine.remove_by_id("app", "items", .{ .int32 = 2 });
    try testing.expectEqual(@as(usize, 0), try index_count(gpa, &engine, "app", "items", "a_1", .{ .int32 = 20 }));
    engine.unlock();
}

/// A document with an integer `a` field (on top of _id + name).
fn doc_with_a(gpa: std.mem.Allocator, id: i32, a: i32) !bson.Document {
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const pairs = try arena.allocator().alloc(bson.Pair, 3);
    pairs[0] = .{ .key = try arena.allocator().dupe(u8, "_id"), .value = .{ .int32 = id } };
    pairs[1] = .{ .key = try arena.allocator().dupe(u8, "name"), .value = .{ .string = try arena.allocator().dupe(u8, "x") } };
    pairs[2] = .{ .key = try arena.allocator().dupe(u8, "a"), .value = .{ .int32 = a } };
    return .{ .arena = arena, .pairs = pairs };
}

test "index survives reopen and compaction" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        engine.compact_threshold = 1; // every write compacts
        var spec = try index_spec(gpa, "email", "email_1", false, false, null);
        defer spec.deinit();
        try engine.lock();
        _ = try engine.create_index("app", "users", &spec);
        var d1 = try make_user(gpa, 1, "a@x.io");
        defer d1.deinit();
        var d2 = try make_user(gpa, 2, "b@x.io");
        defer d2.deinit();
        try engine.insert("app", "users", &d1, &env.gen);
        try engine.insert("app", "users", &d2, &env.gen);
        engine.unlock();
    }

    // Reopen: the index (rebuilt from the compacted log) still finds docs.
    var engine2 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine2.deinit();
    try engine2.lock();
    try testing.expectEqual(@as(usize, 1), try index_count(gpa, &engine2, "app", "users", "email_1", .{ .string = "b@x.io" }));
    engine2.unlock();
}

test "a checkpoint lets the next open skip the log it covers" {
    // The point of the whole milestone: an open that finds a watermark loads the
    // data file and replays only what happened after it, instead of rebuilding
    // everything from the log.
    //
    // Mutation checks, red: publishing a watermark seq of 0; and removing the
    // index maintenance in apply_record, which leaves a replayed document
    // present in the collection and absent from `_id_` -- which, once the
    // hashmap goes, means simply absent.
    //
    // Not covered, and worth stating rather than implying: removing
    // `self.seq = @max(self.seq, record.seq)` from apply_record leaves this
    // green. The sequence is seeded from the watermark on a checkpointed open,
    // so it only drifts by the records replayed on top -- and every sequence
    // reachable from here has the catalog carrying those same records, which
    // masks the drift. Observing it needs a crash between a duplicate-sequence
    // append and the checkpoint that would have captured it, which is the
    // crash-injection harness's job, not this test's. The line stays because a
    // log whose sequences are not monotonic has no total order, and
    // `committed_seq <= seq` is asserted on every commit.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    const data_path = try std.fmt.allocPrint(gpa, "{s}.data", .{tmp.path});
    defer gpa.free(data_path);
    defer std.Io.Dir.cwd().deleteFile(io, data_path) catch {};

    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        try engine.lock();
        var i: i32 = 0;
        while (i < 40) : (i += 1) {
            var d = try make_user(gpa, i, "a@x.io");
            defer d.deinit();
            try engine.insert("app", "users", &d, &env.gen);
        }
        engine.unlock();
        try engine.checkpoint();
        try testing.expect(engine.pager.loaded.generation >= 1);
        try testing.expectEqual(engine.seq, engine.pager.loaded.seq);

        // Writes after the checkpoint are the ones a reopen must replay.
        try engine.lock();
        i = 100;
        while (i < 105) : (i += 1) {
            var d = try make_user(gpa, i, "b@x.io");
            defer d.deinit();
            try engine.insert("app", "users", &d, &env.gen);
        }
        engine.unlock();
    }

    // Reopen: the checkpoint is loaded, so only the five later records apply.
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        try engine.lock();
        defer engine.unlock();
        try testing.expect(engine.pager.loaded.generation >= 1);
        const coll = engine.get_collection("app", "users").?;
        try testing.expectEqual(@as(usize, 45), coll.id_index.count());
        try testing.expectEqual(@as(usize, 45), coll.id_index.count());
        // And the sequence continued from the watermark rather than restarting.
        try testing.expect(engine.seq >= engine.pager.loaded.seq);
    }

    // A second reopen, to catch a sequence that restarted: the writes made after
    // the first reopen must survive it.
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        try engine.lock();
        var d = try make_user(gpa, 500, "c@x.io");
        defer d.deinit();
        try engine.insert("app", "users", &d, &env.gen);
        engine.unlock();
        try engine.checkpoint();
    }
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        try engine.lock();
        defer engine.unlock();
        const coll = engine.get_collection("app", "users").?;
        try testing.expectEqual(@as(usize, 46), coll.id_index.count());
        const id_key = try id_key_for(gpa, .{ .int32 = 500 });
        defer gpa.free(id_key);
        try testing.expect(engine.get_doc("app", "users", id_key) != null);
    }
}

test "a checkpoint reclaims the log and the data survives" {
    // The payoff of a lagging checkpoint: once the data file holds the effect of
    // a record, the record is redundant and the log can be reclaimed. Without
    // this the log only ever grows and every open pays for every write ever made.
    //
    // Mutation check, red: skipping the truncation.
    //
    // Not covered: moving the truncation *before* the publish. That is still
    // correct in the absence of a crash -- the publish follows immediately -- and
    // the hazard is precisely a crash landing between the two, with the records
    // gone from the log and not yet in any image. Catching it needs process-level
    // crash injection, which the milestone's gates cover; an in-process test
    // cannot express "stop here and die". The order stays because it is the
    // whole reason a lagging checkpoint is safe.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    const data_path = try std.fmt.allocPrint(gpa, "{s}.data", .{tmp.path});
    defer gpa.free(data_path);
    defer std.Io.Dir.cwd().deleteFile(io, data_path) catch {};

    var log_after_checkpoint: u64 = 0;
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        try engine.lock();
        var i: i32 = 0;
        while (i < 200) : (i += 1) {
            var d = try make_user(gpa, i, "a@x.io");
            defer d.deinit();
            try engine.insert("app", "users", &d, &env.gen);
        }
        engine.unlock();

        // Commit first, so the records are actually on disk: appends buffer in
        // the log's open block, and only a commit seals and writes it. Measuring
        // before that reads a file that is still just its header.
        try engine.commit();
        const before = try engine.log.file.length(io);
        try testing.expect(before > storage.file_header_len);

        try engine.checkpoint();
        log_after_checkpoint = try engine.log.file.length(io);
        // The log is back to just its header.
        try testing.expect(log_after_checkpoint < before);
        try testing.expectEqual(@as(u64, storage.file_header_len), log_after_checkpoint);
        // And writing still works afterwards, at a sequence above the watermark.
        try engine.lock();
        var d = try make_user(gpa, 999, "z@x.io");
        defer d.deinit();
        try engine.insert("app", "users", &d, &env.gen);
        engine.unlock();
        try testing.expect(engine.seq > engine.pager.loaded.seq);
    }

    // Everything is still there after a reopen: 200 from the image, 1 from the
    // log records written after the truncation.
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        try engine.lock();
        defer engine.unlock();
        const coll = engine.get_collection("app", "users").?;
        try testing.expectEqual(@as(usize, 201), coll.id_index.count());
        try testing.expectEqual(@as(usize, 201), coll.id_index.count());
        const id_key = try id_key_for(gpa, .{ .int32 = 999 });
        defer gpa.free(id_key);
        try testing.expect(engine.get_doc("app", "users", id_key) != null);
        const first_key = try id_key_for(gpa, .{ .int32 = 0 });
        defer gpa.free(first_key);
        try testing.expect(engine.get_doc("app", "users", first_key) != null);
    }
}

test "a rebuild reclaims dead document bytes and keeps every index valid" {
    // What a checkpoint cannot do. A replaced document leaves its old bytes
    // behind, and they cannot be reclaimed in place because every index leaf
    // holds a physical offset -- so the rebuild has to move the documents *and*
    // repack the indexes against the new offsets, together.
    //
    // The assertion that matters is not the size but the second half: after the
    // rebuild every document is still findable through both the _id_ index and a
    // secondary one. A rebuild that moved documents and left one stale entry
    // behind would shrink the file and return wrong answers.
    //
    // Mutation checks: skip the repack and the lookups go red (stale offsets);
    // skip the slab reset and the file never shrinks.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    const data_path = try std.fmt.allocPrint(gpa, "{s}.data", .{tmp.path});
    defer gpa.free(data_path);
    defer std.Io.Dir.cwd().deleteFile(io, data_path) catch {};

    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();

    try engine.lock();
    var spec = try index_spec(gpa, "email", "email_1", false, false, null);
    defer spec.deinit();
    _ = try engine.create_index("app", "users", &spec);
    var i: i32 = 0;
    while (i < 60) : (i += 1) {
        var d = try make_user(gpa, i, "a@x.io");
        defer d.deinit();
        try engine.insert("app", "users", &d, &env.gen);
    }
    // Replace every one of them, which is what makes the old bytes garbage.
    i = 0;
    while (i < 60) : (i += 1) {
        var d = try make_user(gpa, i, "b@x.io");
        defer d.deinit();
        _ = try engine.replace("app", "users", &d, &env.gen);
    }
    engine.unlock();

    const coll = engine.get_collection("app", "users").?;
    const before_used = coll.slab_used;
    try engine.compact();

    // 60 live documents occupy less than the 120 writes that produced them.
    try testing.expect(coll.slab_used < before_used);
    try testing.expect(coll.slab_used > 0);
    try testing.expectEqual(@as(usize, 60), coll.id_index.count());
    try testing.expectEqual(@as(usize, 60), coll.id_index.count());

    // The assertions that matter. Content alone proves nothing here: the old
    // extents are only handed to the free list, not overwritten, so a stale
    // offset still reads a plausible document. What distinguishes a repacked
    // index from a stale one is *where* the offset points -- every live offset
    // must fall inside an extent the collection currently owns.
    try engine.lock();
    defer engine.unlock();
    i = 0;
    while (i < 60) : (i += 1) {
        const id_key = try id_key_for(gpa, .{ .int32 = i });
        defer gpa.free(id_key);

        var enc: std.ArrayListUnmanaged(u8) = .empty;
        defer enc.deinit(gpa);
        try bson.encode_key(.{ .int32 = i }, gpa, &enc);
        const from_index = coll.id_index.lookup_exact(enc.items) orelse return error.TestUnexpectedResult;
        // The offset must be in the new slab. With the hashmap gone this is the
        // whole check: there is no second structure to disagree with, so a
        // rebuild that left stale offsets behind shows up here and nowhere else.
        try testing.expect(offset_in_extents(coll, from_index));
        try testing.expect(std.mem.indexOf(u8, try coll.doc_bytes(from_index), "b@x.io") != null);
    }
    // The secondary index too, by the same standard.
    var found: std.ArrayListUnmanaged(u64) = .empty;
    defer found.deinit(gpa);
    const email_ix = coll.find_index("email_1").?;
    try email_ix.lookup_eq(gpa, &.{.{ .string = "b@x.io" }}, &found);
    try testing.expectEqual(@as(usize, 60), found.items.len);
    for (found.items) |off| try testing.expect(offset_in_extents(coll, off));
}

test "index drop survives reopen" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        var spec = try index_spec(gpa, "email", "email_1", false, false, null);
        defer spec.deinit();
        try engine.lock();
        _ = try engine.create_index("app", "users", &spec);
        var d1 = try make_user(gpa, 1, "a@x.io");
        defer d1.deinit();
        try engine.insert("app", "users", &d1, &env.gen);
        try testing.expect(try engine.drop_index("app", "users", "email_1"));
        engine.unlock();
    }

    var engine2 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine2.deinit();
    try engine2.lock();
    try testing.expectEqual(@as(usize, 0), engine2.get_collection("app", "users").?.indexes.items.len);
    engine2.unlock();
}

test "dropping an index does not move its siblings" {
    // Indexes used to be stored by value, so `orderedRemove` memmoved the
    // whole list and every `*Index` already handed out -- notably a query
    // plan's `index` field -- silently referred to a *different* index
    // afterwards. Nothing caught it: the collection's own bookkeeping stayed
    // consistent, so only a caller holding a pointer across a drop would see
    // it, and none of the tests did.
    //
    // Mutation check: restore `indexes` to ArrayListUnmanaged(index.Index)
    // (with the by-value append/remove that goes with it) and the b_1
    // assertion below reads "c_1", because slot 1 now holds what used to be in
    // slot 2.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    try engine.lock();
    defer engine.unlock();

    for ([_][]const u8{ "a", "b", "c" }) |field| {
        const name = try std.fmt.allocPrint(gpa, "{s}_1", .{field});
        defer gpa.free(name);
        var spec = try index_spec(gpa, field, name, false, false, null);
        defer spec.deinit();
        _ = try engine.create_index("app", "users", &spec);
    }

    const coll = engine.get_collection("app", "users").?;
    // Hold pointers across the drop, which is the whole point.
    const b_ix = coll.find_index("b_1").?;
    const c_ix = coll.find_index("c_1").?;

    try testing.expect(try engine.drop_index("app", "users", "a_1"));

    try testing.expectEqual(@as(usize, 2), coll.indexes.items.len);
    try testing.expectEqualStrings("b_1", b_ix.name);
    try testing.expectEqualStrings("c_1", c_ix.name);
    // And they are still the collection's own indexes, not detached copies.
    try testing.expectEqual(b_ix, coll.find_index("b_1").?);
    try testing.expectEqual(c_ix, coll.find_index("c_1").?);
}

test "drop_collection frees indexes; log without index records replays" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        var spec = try index_spec(gpa, "email", "email_1", false, false, null);
        defer spec.deinit();
        try engine.lock();
        _ = try engine.create_index("app", "users", &spec);
        var d1 = try make_user(gpa, 1, "a@x.io");
        defer d1.deinit();
        try engine.insert("app", "users", &d1, &env.gen);
        // Dropped in memory; free_collection releases the index memory
        // (verified by testing.allocator at engine.deinit).
        try engine.lock_catalog(true);
        try testing.expect(try engine.drop_collection("app", "users"));
        engine.unlock_catalog(true);
        try testing.expect(engine.get_collection("app", "users") == null);
        // A log that only ever contained plain upserts replays fine.
        var d2 = try make_doc(gpa, 2, "bob");
        defer d2.deinit();
        try engine.insert("app", "plain", &d2, &env.gen);
        engine.unlock();
    }

    var engine2 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine2.deinit();
    try engine2.lock();
    const id_key = try id_key_for(gpa, bson.Value{ .int32 = 2 });
    defer gpa.free(id_key);
    try testing.expect(engine2.get_doc("app", "plain", id_key) != null);
    // The drop is logged now, so the collection stays dropped and its index
    // with it. This assertion used to read the other way round and cited the
    // README, which documented the resurrection as a limitation; it was a
    // client being told its data was gone and a restart disagreeing.
    try testing.expect(engine2.get_collection("app", "users") == null);
    engine2.unlock();
}

/// A document with an `expireAt` field of any type (omitted when null).
fn doc_with_expire(gpa: std.mem.Allocator, id: i32, expire: ?bson.Value) !bson.Document {
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const n: usize = if (expire == null) 1 else 2;
    const pairs = try arena.allocator().alloc(bson.Pair, n);
    pairs[0] = .{ .key = try arena.allocator().dupe(u8, "_id"), .value = .{ .int32 = id } };
    if (expire) |v| {
        const value = switch (v) {
            .string => |s| bson.Value{ .string = try arena.allocator().dupe(u8, s) },
            else => v,
        };
        pairs[1] = .{ .key = try arena.allocator().dupe(u8, "expireAt"), .value = value };
    }
    return .{ .arena = arena, .pairs = pairs };
}

test "ttl_sweep deletes expired documents and the deletion survives reopen" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    // A fixed clock: the sweep takes `now` as a parameter precisely so the
    // test does not depend on the wall clock.
    const now_ms: i64 = 1_700_000_000_000;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        var spec = try index_spec(gpa, "expireAt", "expireAt_1", false, false, 60);
        defer spec.deinit();
        try engine.lock();
        defer engine.unlock();
        _ = try engine.create_index("app", "sessions", &spec);

        const docs = [_]struct { id: i32, expire: ?bson.Value }{
            .{ .id = 1, .expire = .{ .datetime = now_ms - 120_000 } }, // long expired
            .{ .id = 2, .expire = .{ .datetime = now_ms - 60_000 } }, // exactly at the cutoff
            .{ .id = 3, .expire = .{ .datetime = now_ms - 30_000 } }, // not yet
            .{ .id = 4, .expire = .{ .datetime = now_ms + 3_600_000 } }, // future
            .{ .id = 5, .expire = .{ .string = "tomorrow" } }, // not a date: never expires
            .{ .id = 6, .expire = null }, // no field: indexed as null
        };
        for (docs) |d| {
            var doc = try doc_with_expire(gpa, d.id, d.expire);
            defer doc.deinit();
            try engine.insert("app", "sessions", &doc, &env.gen);
        }
        const coll = engine.get_collection("app", "sessions").?;
        try testing.expectEqual(@as(usize, 6), coll.id_index.count());
        try testing.expectEqual(@as(usize, 6), coll.indexes.items[0].count());

        // The cutoff is inclusive: doc 2 goes with doc 1.
        try testing.expectEqual(@as(usize, 2), try engine.ttl_sweep(now_ms));
        try testing.expectEqual(@as(usize, 4), coll.id_index.count());
        try testing.expectEqual(@as(usize, 4), coll.indexes.items[0].count());
        try testing.expectEqual(@as(usize, 0), try index_count(gpa, &engine, "app", "sessions", "expireAt_1", .{ .datetime = now_ms - 120_000 }));
        // The string and the missing field are untouched by any sweep.
        try testing.expectEqual(@as(usize, 1), try index_count(gpa, &engine, "app", "sessions", "expireAt_1", .{ .string = "tomorrow" }));
        try testing.expectEqual(@as(usize, 1), try index_count(gpa, &engine, "app", "sessions", "expireAt_1", .null));

        // Idempotent: nothing else is expired at the same instant.
        try testing.expectEqual(@as(usize, 0), try engine.ttl_sweep(now_ms));
        // An hour later doc 3 has expired too; doc 4 still has not.
        try testing.expectEqual(@as(usize, 1), try engine.ttl_sweep(now_ms + 3_000_000));
        try testing.expectEqual(@as(usize, 3), coll.id_index.count());
    }

    // Sweeps go through `remove`, so they are logged: the deletions hold
    // across a restart, and the TTL index comes back with its expiry.
    var engine2 = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine2.deinit();
    try engine2.lock();
    defer engine2.unlock();
    const coll = engine2.get_collection("app", "sessions").?;
    try testing.expectEqual(@as(usize, 3), coll.id_index.count());
    try testing.expectEqual(@as(usize, 1), coll.indexes.items.len);
    try testing.expectEqual(@as(?i64, 60), coll.indexes.items[0].ttl);
    try testing.expectEqual(@as(usize, 3), coll.indexes.items[0].count());
    for ([_]i32{ 1, 2, 3 }) |id| {
        const id_key = try id_key_for(gpa, bson.Value{ .int32 = id });
        defer gpa.free(id_key);
        try testing.expect(engine2.get_doc("app", "sessions", id_key) == null);
    }
    const alive = try id_key_for(gpa, bson.Value{ .int32 = 4 });
    defer gpa.free(alive);
    try testing.expect(engine2.get_doc("app", "sessions", alive) != null);
}

test "ttl_sweep spans collections and several TTL indexes on one collection" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;
    const now_ms: i64 = 1_700_000_000_000;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();
    try engine.lock();
    defer engine.unlock();

    // Two TTL indexes over the same collection (MongoDB allows this): one
    // document is expired by both, and must only be deleted once.
    var spec_a = try index_spec(gpa, "expireAt", "expireAt_1", false, false, 60);
    defer spec_a.deinit();
    var spec_b = try index_spec(gpa, "seenAt", "seenAt_1", false, false, 10);
    defer spec_b.deinit();
    _ = try engine.create_index("app", "sessions", &spec_a);
    _ = try engine.create_index("app", "sessions", &spec_b);

    var both = try bson.Document.alloc(gpa, &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "expireAt", .value = .{ .datetime = now_ms - 120_000 } },
        .{ .key = "seenAt", .value = .{ .datetime = now_ms - 120_000 } },
    });
    defer both.deinit();
    try engine.insert("app", "sessions", &both, &env.gen);

    // A second collection with its own TTL index, and a plain collection
    // that no sweep may touch.
    var spec_c = try index_spec(gpa, "at", "at_1", false, false, 0);
    defer spec_c.deinit();
    _ = try engine.create_index("app", "events", &spec_c);
    var ev = try bson.Document.alloc(gpa, &.{
        .{ .key = "_id", .value = .{ .int32 = 2 } },
        // expireAfterSeconds 0: expires at exactly the stored instant.
        .{ .key = "at", .value = .{ .datetime = now_ms } },
    });
    defer ev.deinit();
    try engine.insert("app", "events", &ev, &env.gen);
    var plain = try make_doc(gpa, 3, "keep");
    defer plain.deinit();
    try engine.insert("other", "plain", &plain, &env.gen);

    try testing.expectEqual(@as(usize, 2), try engine.ttl_sweep(now_ms));
    try testing.expectEqual(@as(usize, 0), engine.get_collection("app", "sessions").?.doc_count);
    try testing.expectEqual(@as(usize, 0), engine.get_collection("app", "events").?.doc_count);
    try testing.expectEqual(@as(usize, 1), engine.get_collection("other", "plain").?.doc_count);
}

/// Report a replay eviction whose `_id` bytes differ from the incoming record's.
///
/// `_id_` is keyed on the canonical `bson.encode_key`, under which int32 1,
/// int64 1 and double 1.0 are one key -- as they are in MongoDB. A database
/// written before that could legitimately hold two such documents, and replaying
/// it now drops one. That is the intended semantics and a one-way migration, so
/// it has to be said out loud rather than discovered.
///
/// Best effort by design: this runs during replay, where nothing may refuse to
/// start.
fn warn_on_equal_id_collision(
    gpa: std.mem.Allocator,
    coll: *const Collection,
    old_off: u64,
    doc: *const bson.Document,
    record: storage.Record,
) void {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const stored = coll.doc_bytes(old_off) catch return;
    const old_id = (bson.get_at(a, stored, "_id") catch return) orelse return;
    const new_id = doc.get("_id") orelse return;
    const old_bytes = bson.serialize_value(a, old_id) catch return;
    const new_bytes = bson.serialize_value(a, new_id) catch return;
    if (std.mem.eql(u8, old_bytes, new_bytes)) return; // an ordinary replace
    std.log.warn(
        "{s}.{s} holds two documents whose _id values compare " ++
            "equal but were stored differently; keeping the later one. This is a " ++
            "one-way migration -- _id uniqueness is canonical now, as in MongoDB.",
        .{ record.db, record.coll },
    );
}

/// The canonical `_id` key the engine looks documents up by, owned by the caller.
/// Tests used `bson.serialize_value` when a hashmap keyed on it; `_id_` is keyed
/// on `bson.encode_key`, which is the canonical encoding.
fn id_key_for(gpa: std.mem.Allocator, v: bson.Value) ![]u8 {
    var enc: std.ArrayListUnmanaged(u8) = .empty;
    errdefer enc.deinit(gpa);
    try bson.encode_key(v, gpa, &enc);
    return enc.toOwnedSlice(gpa);
}

/// Whether an offset falls inside one of the collection's current slab extents.
/// After a rebuild every live offset must, and that is what tells a repacked
/// index from one still holding pre-rebuild offsets -- the old bytes are on the
/// free list rather than overwritten, so reading them still succeeds.
fn offset_in_extents(coll: *const Collection, off: u64) bool {
    return coll.run_of(off) != null;
}

/// Document bytes at an absolute file offset, without needing the Collection.
/// The rebuild works from offsets while the collection's own slab cursors are
/// being replaced under it.
fn doc_bytes_in(pager: *const pgr.Pager, off: u64) []const u8 {
    const len: usize = std.mem.readInt(u32, pager.bytes(off, 4)[0..4], .little);
    return pager.bytes(off, len);
}

/// `doc_bytes_in` with the trailer checked. The length prefix is bounds-checked
/// first: a damaged one must not become a read past the mapping.
fn doc_checked_in(pager: *const pgr.Pager, off: u64) error{DocumentCorrupt}![]const u8 {
    const mapped: u64 = @as(u64, pager.mapped_pages) << pgr.page_shift;
    if (off + 4 > mapped) return error.DocumentCorrupt;
    const len: u64 = std.mem.readInt(u32, pager.bytes(off, 4)[0..4], .little);
    if (len < 5 or off + len + doc_trailer_len > mapped) return error.DocumentCorrupt;
    const doc = pager.bytes(off, @intCast(len));
    const stored = pager.bytes(off + len, doc_trailer_len);
    if (!std.mem.eql(u8, &doc_trailer(doc), stored)) return error.DocumentCorrupt;
    return doc;
}

/// The trailer as stored, for the rebuild: a copy keeps it rather than hashing
/// the bytes again, so a damaged document stays detectably damaged.
fn stored_trailer(pager: *const pgr.Pager, off: u64, doc_len: usize) [doc_trailer_len]u8 {
    return pager.bytes(off + doc_len, doc_trailer_len)[0..doc_trailer_len].*;
}

// ---------------------------------------------------------------------------
// Catalog encoding helpers
// ---------------------------------------------------------------------------

fn put_u32(gpa: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), v: u32) !void {
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, v, .little);
    try out.appendSlice(gpa, &b);
}

fn put_u64(gpa: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), v: u64) !void {
    var b: [8]u8 = undefined;
    std.mem.writeInt(u64, &b, v, .little);
    try out.appendSlice(gpa, &b);
}

fn put_bytes(gpa: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), v: []const u8) !void {
    try put_u32(gpa, out, @intCast(v.len));
    try out.appendSlice(gpa, v);
}

/// A bounds-checked cursor over the catalog. Every read is checked because the
/// bytes come off disk: a truncated or scrambled catalog must produce an error
/// the caller can fall back from, never a read past the end.
const Reader = struct {
    b: []const u8,
    at: usize = 0,

    fn take(self: *Reader, n: usize) ![]const u8 {
        if (self.at + n > self.b.len) return error.CorruptCatalog;
        defer self.at += n;
        return self.b[self.at..][0..n];
    }

    fn read_byte(self: *Reader) !u8 {
        return (try self.take(1))[0];
    }

    fn read_u32(self: *Reader) !u32 {
        return std.mem.readInt(u32, (try self.take(4))[0..4], .little);
    }

    fn read_u64(self: *Reader) !u64 {
        return std.mem.readInt(u64, (try self.take(8))[0..8], .little);
    }

    fn read_bytes(self: *Reader) ![]const u8 {
        const n = try self.read_u32();
        return self.take(n);
    }

    /// Whether anything is left. What lets a section be appended to the format
    /// without a version bump: a catalog written before it simply ends here.
    fn eof(self: *const Reader) bool {
        return self.at >= self.b.len;
    }
};

test "session live native provenance validates booleans and conservatively reads v3" {
    // This pure field reader needs only these fields; no Engine resources open.
    var engine: Engine = undefined;
    engine.log.redo_enabled = true;
    engine.catalog_read_version = 4;
    var byte: [1]u8 = undefined;
    for (0..256) |number| {
        byte[0] = @intCast(number);
        var reader: Reader = .{ .b = &byte };
        if (number <= 1) {
            try testing.expectEqual(number == 1, try engine.read_session_canonical(&reader));
        } else {
            try testing.expectError(error.CorruptCatalog, engine.read_session_canonical(&reader));
        }
    }
    engine.catalog_read_version = 3;
    var legacy: Reader = .{ .b = &.{} };
    try testing.expect(try engine.read_session_canonical(&legacy));
    try testing.expectEqual(@as(usize, 0), legacy.at);
    engine.log.redo_enabled = false;
    try testing.expect(!try engine.read_session_canonical(&legacy));
    try testing.expectEqual(@as(usize, 0), legacy.at);
}

test "the epochs that invalidate a cursor move exactly when they must" {
    // Three separate promises, each one load-bearing for an open cursor:
    //
    //  - a rebuild moves every document, so a saved slab offset is stale;
    //  - a drop-and-recreate under the same name is a different collection,
    //    which a cursor holding only namespace strings cannot otherwise see;
    //  - `Index.reset_tree` re-creates node ids 0 and 1 as different nodes, so a
    //    saved (leaf, slot) position becomes valid-and-wrong rather than absent.
    //
    // A cursor's whole safety story is these three bumps, so assert them here
    // rather than inferring them from cursor behaviour later.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
    defer engine.deinit();

    try engine.lock();
    var i: i32 = 0;
    while (i < 40) : (i += 1) {
        var d = try make_doc(gpa, i, "payload");
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    // Garbage, so the collection is worth rewriting: `compact` skips a
    // collection with nothing to reclaim.
    i = 0;
    while (i < 20) : (i += 1) _ = try engine.remove_by_id("app", "c", .{ .int32 = i });
    try engine.commit();
    const before = engine.get_collection("app", "c").?.layout_epoch;
    engine.unlock();
    try testing.expect(before != 0);

    // A rebuild moves documents, so the epoch must move with them.
    try engine.compact();
    try engine.lock();
    const after_rebuild = engine.get_collection("app", "c").?.layout_epoch;
    engine.unlock();
    try testing.expect(after_rebuild != before);

    // A recreated collection must not be mistaken for the one that was
    // dropped. Starting each collection's epoch at zero would fail here.
    try engine.lock();
    try engine.lock_catalog(true);
    try testing.expect(try engine.drop_collection("app", "c"));
    engine.unlock_catalog(true);
    var fresh_doc = try make_doc(gpa, 1, "fresh");
    defer fresh_doc.deinit();
    try engine.insert("app", "c", &fresh_doc, &env.gen);
    const after_recreate = engine.get_collection("app", "c").?.layout_epoch;
    engine.unlock();
    try testing.expect(after_recreate != after_rebuild);
    try testing.expect(after_recreate != before);

    // Reclamation does not move a live document, so a cursor's *live* offsets
    // stay good -- but the pages it gives back can be handed out again, and a
    // cursor's saved offset list may name one of them. Same remedy, and the
    // same token.
    //
    // Both halves matter. A checkpoint that reclaims nothing must leave the
    // epoch alone, or every open cursor on a busy collection dies on the
    // checkpoint cadence for nothing.
    try engine.lock();
    var j: i32 = 0;
    while (j < 200) : (j += 1) {
        var d = try make_padded(gpa, 1000 + j, 2000);
        defer d.deinit();
        try engine.insert("app", "c", &d, &env.gen);
    }
    try engine.commit();
    const quiet_before = engine.get_collection("app", "c").?.layout_epoch;
    try engine.checkpoint();
    try testing.expectEqual(quiet_before, engine.get_collection("app", "c").?.layout_epoch);

    j = 0;
    while (j < 200) : (j += 1) _ = try engine.remove_by_id("app", "c", .{ .int32 = 1000 + j });
    try engine.commit();
    try engine.checkpoint();
    const after_reclaim = engine.get_collection("app", "c").?.layout_epoch;
    try testing.expect(engine.reclaimed_bytes > 0);
    try testing.expect(after_reclaim != quiet_before);

    // And the index-level token, which guards the position hint.
    const coll = engine.get_collection("app", "c").?;
    const index_before = coll.id_index.epoch;
    try coll.id_index.reset_tree(gpa);
    try testing.expect(coll.id_index.epoch != index_before);
    engine.unlock();
}

/// An index spec with a `partialFilterExpression`, which `index_spec` has no
/// parameter for -- the filter is the only option that is a document.
fn partial_index_spec(
    gpa: std.mem.Allocator,
    path: []const u8,
    name: []const u8,
    unique: bool,
    filter_key: []const u8,
    filter_value: bson.Value,
) !bson.Document {
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const a = arena.allocator();
    const key = try a.alloc(bson.Pair, 1);
    key[0] = .{ .key = try a.dupe(u8, path), .value = .{ .int32 = 1 } };
    const filter = try a.alloc(bson.Pair, 1);
    filter[0] = .{ .key = try a.dupe(u8, filter_key), .value = filter_value };
    const pairs = try a.alloc(bson.Pair, 4);
    pairs[0] = .{ .key = try a.dupe(u8, "key"), .value = .{ .doc = key } };
    pairs[1] = .{ .key = try a.dupe(u8, "name"), .value = .{ .string = try a.dupe(u8, name) } };
    pairs[2] = .{ .key = try a.dupe(u8, "unique"), .value = .{ .bool = unique } };
    pairs[3] = .{ .key = try a.dupe(u8, "partialFilterExpression"), .value = .{ .doc = filter } };
    return .{ .arena = arena, .pairs = pairs };
}

fn doc_at(gpa: std.mem.Allocator, id: i32, a_val: i32, t: bool) !bson.Document {
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const al = arena.allocator();
    const pairs = try al.alloc(bson.Pair, 3);
    pairs[0] = .{ .key = try al.dupe(u8, "_id"), .value = .{ .int32 = id } };
    pairs[1] = .{ .key = try al.dupe(u8, "a"), .value = .{ .int32 = a_val } };
    pairs[2] = .{ .key = try al.dupe(u8, "t"), .value = .{ .bool = t } };
    return .{ .arena = arena, .pairs = pairs };
}

test "a unique partial index constrains only the documents its filter selects" {
    // The row the whole feature exists for, and the one this server used to
    // get wrong in the direction that refuses legal writes.
    //
    // Mutation check: delete the `self.partial` block in `build_entries` and
    // the first insert pair goes red with E11000 -- which is exactly the
    // answer this server gave before the filter was honoured.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        var spec = try partial_index_spec(gpa, "a", "a_1", true, "t", .{ .bool = true });
        defer spec.deinit();
        try engine.lock();
        defer engine.unlock();
        _ = try engine.create_index("app", "acct", &spec);

        // Two documents with the same `a`, both outside the filter: accepted,
        // because neither is in the index at all.
        for ([_]i32{ 1, 2 }) |id| {
            var doc = try doc_at(gpa, id, 7, false);
            defer doc.deinit();
            try engine.insert("app", "acct", &doc, &env.gen);
        }
        const coll = engine.get_collection("app", "acct").?;
        try testing.expectEqual(@as(usize, 2), coll.id_index.count());
        try testing.expectEqual(@as(usize, 0), coll.indexes.items[0].count());

        // The same value inside the filter: the first is indexed, the second
        // collides.
        var inside = try doc_at(gpa, 3, 9, true);
        defer inside.deinit();
        try engine.insert("app", "acct", &inside, &env.gen);
        try testing.expectEqual(@as(usize, 1), coll.indexes.items[0].count());
        var dup = try doc_at(gpa, 4, 9, true);
        defer dup.deinit();
        try testing.expectError(error.DuplicateKeyIndex, engine.insert("app", "acct", &dup, &env.gen));

        // A document leaving the filter frees the value it held. This is the
        // half that needs the insert and the remove path to agree about which
        // documents the index holds -- they do, because both go through
        // `build_entries`.
        var left = try doc_at(gpa, 3, 9, false);
        defer left.deinit();
        _ = try engine.replace("app", "acct", &left, &env.gen);
        try testing.expectEqual(@as(usize, 0), coll.indexes.items[0].count());
        var retake = try doc_at(gpa, 5, 9, true);
        defer retake.deinit();
        try engine.insert("app", "acct", &retake, &env.gen);
        try testing.expectEqual(@as(usize, 1), coll.indexes.items[0].count());

        try engine.checkpoint();
    }

    // The filter is part of the index, so it has to come back with it: a
    // reopen that forgot it would index every document and start refusing the
    // writes above. Mutation check: drop the flag bit in
    // `write_index_catalog` and this reopen sees an index over 4 documents.
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        const coll = engine.get_collection("app", "acct").?;
        try testing.expectEqual(@as(usize, 1), coll.indexes.items.len);
        const ix = coll.indexes.items[0];
        try testing.expect(ix.partial != null);
        try testing.expectEqual(@as(usize, 1), ix.count());

        try engine.lock();
        defer engine.unlock();
        var dup = try doc_at(gpa, 6, 9, true);
        defer dup.deinit();
        try testing.expectError(error.DuplicateKeyIndex, engine.insert("app", "acct", &dup, &env.gen));
        var outside = try doc_at(gpa, 7, 9, false);
        defer outside.deinit();
        try engine.insert("app", "acct", &outside, &env.gen);
    }
}

test "a hashed key survives a checkpoint as a hash, not as a direction" {
    // The per-component byte the catalog has always written held 0 or 1 and
    // now holds 2. Reading it back as a bool would leave an index whose
    // entries are hashes and whose lookups are not -- a tree that answers
    // nothing and reports no error.
    //
    // Mutation check: write `@intFromBool(k.kind == .descending)` in
    // `write_index_catalog` and the lookup after the reopen returns 0 rows.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = test_env(&threaded);
    const io = env.io;
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    const spec = bson.Document{ .arena = undefined, .pairs = &.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .string = "hashed" } }} } },
    } };
    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        try engine.lock();
        defer engine.unlock();
        const ix = try engine.create_index("app", "acct", &spec);
        try testing.expectEqualStrings("a_hashed", ix.name);

        for ([_]i32{ 1, 2, 3 }) |id| {
            var doc = try doc_at(gpa, id, id * 10, true);
            defer doc.deinit();
            try engine.insert("app", "acct", &doc, &env.gen);
        }
        try engine.checkpoint();
    }

    {
        var engine = try Engine.open_single_fiber(gpa, io, tmp.path);
        defer engine.deinit();
        const coll = engine.get_collection("app", "acct").?;
        const ix = coll.indexes.items[0];
        try testing.expectEqual(index.KeyKind.hashed, ix.keys[0].kind);
        try testing.expectEqual(@as(usize, 3), ix.count());

        // Found through the reopened tree, and through a numeric type the
        // document was not stored with -- the two halves of the encoding
        // agreeing across a restart.
        var offs: std.ArrayListUnmanaged(u64) = .empty;
        defer offs.deinit(gpa);
        try ix.lookup_eq(gpa, &.{.{ .double = 20.0 }}, &offs);
        try testing.expectEqual(@as(usize, 1), offs.items.len);

        // And uniqueness is still off, which is what makes a collision
        // harmless: `unique` was refused at creation, so nothing here depends
        // on two distinct values having distinct hashes.
        try testing.expect(!ix.unique);
    }
}
