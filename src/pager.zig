//! The data file: a checkpoint of the engine's structures, mapped instead of
//! parsed. The log (storage.zig) is the WAL and the source of truth. This file
//! is a snapshot at some sequence number. On open, the log replays the records
//! after it (PLAN D4).
//!
//! File layout: an array of 4 KiB pages.
//!   page 0        header. Written at create, never rewritten.
//!     [0..4)      u32 magic "MFDB" (0x4D464442)
//!     [4]         u8  format version (2: slab documents carry an xxh3 trailer)
//!     [5]         u8  page_shift (12)
//!     [6..8)      u16 reserved (0)
//!     [8..24)     u128 database uuid. Must match the log's, so a data file
//!                 is never paired with a foreign log
//!     [24..32)    u64 xxhash3 over [0..24)
//!     [32..4096)  zero
//!   pages 1,2     watermark slots A and B. Generation N writes slot (N & 1),
//!                 so a torn write never leaves zero valid slots (writing a new
//!                 generation over the only copy of the old one could).
//!                 The newer slot whose hash validates is authoritative.
//!     [0..8)      u64 generation (monotonic, >= 1)
//!     [8..16)     u64 seq          the log sequence this image covers
//!     [16..24)    u64 alloc_tail   pages [0, alloc_tail) are allocated
//!     [24..32)    u64 file_pages
//!     [32..40)    u64 catalog_page first page of the catalog stream
//!     [40..48)    u64 catalog_len  its length in bytes
//!     [48..56)    u64 freelist_page
//!     [56..64)    u64 freelist_len
//!     [64..72)    u64 prev_generation  kept intact for fallback
//!     [72..80)    u64 live_docs    cached hint
//!     [80..88)    u64 dead_bytes   cached hint; the engine recomputes it
//!                                  from the catalog on open
//!     [88..4088)  reserved (zero)
//!     [4088..4096) u64 xxhash3 over [0..4088)
//!   pages 3..     data, handed out by a tail-bump extent allocator
//!
//! At every checkpoint the catalog stream and the free list are written whole
//! into freshly allocated pages, never mutated in place. So they cannot tear:
//! the previous copy stays intact and referenced by the previous watermark
//! until the new watermark switches over.
//!
//! Every persisted reference is a page number (u32) or an absolute file byte
//! offset (u64), never a pointer, so the mapping address does not matter. Node
//! pages are raw host memory (D4: on-disk format == in-memory format, no
//! serialization on page-in), so the data file is little-endian only. The log
//! is framed field by field and stays portable.
//!
//! PLAN D6.1 called for a region table. That does not work here: there is one
//! node arena per index and one document slab per collection, so the region
//! count is dynamic and unbounded, and N contiguous regions cannot all grow at
//! the tail. With one page array and extent allocation there is one growth
//! path, so the write-then-extend discipline lives in one place, and `ls`/`du`
//! report the real size for backups (D6.6).
//!
//! This file uses std.posix instead of std.Io, against the house style, because
//! `std.Io.File.MemoryMap`:
//!   - prefaults by default (`populate = true`), which breaks "RSS = working
//!     set";
//!   - exposes no NORESERVE, FIXED or address hint, so it cannot express an
//!     address-space reservation;
//!   - implements `setLength` with mremap on Linux and does not support it on
//!     darwin, where this project is developed.
//! Everything else here goes through std.Io.File.

const std = @import("std");
const builtin = @import("builtin");
const assert = @import("assert.zig").assert;
const assert_msg = @import("assert.zig").assert_msg;
const prealloc = @import("prealloc.zig");

/// How the data file is made addressable.
///
/// `.mmap` is the only supported deployment: MAP_SHARED over the file, so a
/// store lands in the page cache and `msync` publishes a range of it. The rest
/// of this file is written against that contract.
///
/// `.buffer` meets the same contract eagerly. One heap allocation stands in for
/// the mapping, and `flush_range` pwrites the range that `msync` would have
/// published. It exists for wasm32, which has neither mmap nor an MMU: linear
/// memory is the address space, so there is nothing to map a file into.
///
/// The substitution is exact. Nothing here depends on writeback of a range it
/// never flushed: `sync` flushes [0, allocated_bytes), `publish` flushes the
/// watermark slot explicitly, and recovery is `image + replay(seq > watermark)`
/// under either backing. `.buffer` is the stricter of the two: losing the
/// process loses every page no `publish` covered. That is the power-loss case
/// the step ordering in `publish` exists for, and the case a `kill -9` cannot
/// produce (see `track_dirty` below).
///
/// `.buffer` is not a deployment and gives no durability guarantee. The browser
/// build is for demonstration only.
const Backing = enum { mmap, buffer };
/// The cluster simulator (src/vopr_cluster.zig) runs native but on a simulated
/// disk that has no mmap, so a build root may name the backing itself.
const root = @import("root");
const backing: Backing = if (@hasDecl(root, "multifora_pager_backing"))
    root.multifora_pager_backing
else if (builtin.cpu.arch.isWasm()) .buffer else .mmap;

/// Test-only: record which pages were written since the last sync, so a test
/// can simulate the one failure a `kill -9` cannot produce: writeback that never
/// happened.
///
/// The crash-recovery argument depends on the ordering this guards, and it is
/// otherwise untestable. Killing a process does not lose page-cache writes, so
/// removing the msync before the watermark keeps every test green while making
/// a real power loss unrecoverable. Compiled out outside tests, so `page_mut`
/// has no extra branch in a real build.
const track_dirty = builtin.is_test;

/// Make the published image read-only in hardware, in builds that can afford
/// it.
///
/// The assert in `page_mut` catches a caller that asks for a writable page below
/// the stable mark. It cannot catch a caller that got a pointer before the mark
/// moved and writes through it afterwards. That is the likely mistake, because
/// tree code holds `*Node` across calls. mprotect turns it into an immediate
/// segfault at the bad store instead of a corrupt database after a power loss.
///
/// Off in ReleaseFast so the hot path has no extra syscall, on everywhere else.
/// The cost is one mprotect per checkpoint over one range.
///
/// Also off under `.buffer` backing: page protection is a property of a
/// mapping, and there is no mapping to protect. Leaving it on would report
/// `protect_ok = false` forever, a weaker test build under a misleading name.
const protect_stable = builtin.mode != .fast and backing == .mmap;

pub const page_shift: u6 = 12;
pub const page_size: usize = 1 << page_shift;

/// Page numbers of the fixed-position pages.
pub const page_header: u32 = 0;
pub const page_watermark_a: u32 = 1;
pub const page_watermark_b: u32 = 2;
/// The first page the allocator may hand out.
pub const page_first_data: u32 = 3;

const magic: u32 = 0x4D464442; // "MFDB"
const format_version: u8 = 2;
const header_hashed_len: usize = 24;

/// The alignment mmap requires: the system page size, not ours. It is 16 KiB on
/// Apple Silicon against a 4 KiB logical page, so four logical pages share one
/// system page there. That is why the checkpoint rounds its append cursors up to
/// this instead of to page_size.
pub const map_align = std.heap.page_size_min;

/// Logical pages per system page. At least one: the comptime block below only
/// requires one of the two sizes to divide the other.
pub const pages_per_map_align: u32 = @max(1, map_align / page_size);

/// Growth granularity. Large enough that growth is rare and each `setLength`
/// covers many allocations, and a multiple of every supported system page size.
const grow_chunk_pages: u32 = 2048; // 8 MiB

/// Granularity of disk-block reservation (`back_with_blocks`), in pages. Smaller
/// than the growth chunk on purpose. The file length may run ahead of the
/// mapping because a hole costs nothing. A reserved block is real disk, so it is
/// claimed in steps of what a write might touch, not of what the file might
/// grow to. 1 MiB means one syscall per megabyte of growth.
const block_chunk_pages: u32 = 256;

/// Address space reserved by default. Reserved, not committed: a PROT_NONE
/// anonymous NORESERVE mapping is one VMA and zero pages. Sized for the
/// tens-of-GB target (D3) with room to spare.
///
/// Under `.buffer` backing the reservation is a real allocation inside a linear
/// memory that wasm32 caps at 4 GiB, so it is a hard ceiling. 64 GiB does not
/// fit in a 32-bit `usize`. 256 MiB is enough for a demonstration, and reaching
/// its end makes `grow_to` return the existing `DatabaseTooLarge` error.
pub const default_reserve_bytes: usize = if (@hasDecl(root, "multifora_reserve_bytes"))
    root.multifora_reserve_bytes
else switch (backing) {
    .mmap => 64 << 30,
    .buffer => 256 << 20,
};

comptime {
    assert(page_size == 4096);
    assert(page_first_data == 3);
    assert(grow_chunk_pages * page_size % map_align == 0);
    assert(map_align % page_size == 0 or page_size % map_align == 0);
    // Node pages are raw host memory in this file (see the header comment).
    assert(@import("builtin").cpu.arch.endian() == .little);
}

/// A run of contiguous pages.
pub const Extent = struct {
    first: u32,
    pages: u32,
};

/// Pages a run of `len` bytes occupies, rounded up. The only place the
/// partial-page rule is written.
pub fn pages_for(len: u64) u32 {
    return @intCast((len + page_size - 1) / page_size);
}

/// One generation's two streams, as page runs. Page counts instead of byte
/// lengths, because the free list works in pages and the free-list stream is
/// allocated from an upper bound that its final length can fall short of.
pub const Streams = struct {
    catalog_page: u32 = 0,
    catalog_pages: u32 = 0,
    freelist_page: u32 = 0,
    freelist_pages: u32 = 0,
};

/// What a checkpoint publishes. Everything here is authoritative except the
/// two cached counters, which are hints the engine recomputes if they look
/// wrong.
pub const Watermark = struct {
    generation: u64 = 0,
    /// The log sequence this image covers. The crash-recovery invariant is that
    /// this never exceeds the durable log tail (PLAN D6), so replay after open
    /// is exactly the records above it.
    seq: u64 = 0,
    alloc_tail: u32 = page_first_data,
    file_pages: u32 = page_first_data,
    catalog_page: u32 = 0,
    catalog_len: u64 = 0,
    freelist_page: u32 = 0,
    freelist_len: u64 = 0,
    prev_generation: u64 = 0,
    live_docs: u64 = 0,
    dead_bytes: u64 = 0,
};

/// The slot's hashed fields; the hash follows them. Fields and hash share the
/// first 512-byte sector, the unit a disk writes atomically, so a torn slot
/// write leaves the old sector or the new one, never half of each. The rest of
/// the page is zeroes either way. When the hash sat at the page's end, a first
/// checkpoint torn between sectors 0 and 7 left gen 1's fields without their
/// hash and slot B still zero, and the open refused that crash as damage (VOPR
/// seed 9622741966906573067). pg_control stays under 512 bytes for the same
/// reason.
const wm_hashed_len: usize = 88;
comptime {
    assert(wm_hashed_len + 8 <= 512);
}

pub const Error = error{
    /// Not a data file, or a version this build cannot read.
    InvalidDataFile,
    /// The file belongs to a different database than the log beside it.
    DatabaseMismatch,
    /// Growth would exceed the reserved address space.
    DatabaseTooLarge,
    /// The file system could not back a page the pager had promised. Raised from
    /// the reservation, before the log append, so it is an ordinary failed write.
    /// Before this, the same shortage was found by a store into a page with
    /// nothing behind it, which the kernel reports as SIGBUS and no error path
    /// can catch.
    NoSpaceLeft,
};

pub const OpenOptions = struct {
    /// Must match the log's uuid. Zero means "adopt whatever the file has",
    /// which is only for tests that do not care.
    uuid: u128 = 0,
    reserve_bytes: usize = default_reserve_bytes,
};

/// One consumer's outstanding promise, in pages.
///
/// The promise used to be a single counter on the pager, which concurrent
/// writers cannot share. Two upserts on different collections run at the same
/// time (they hold different collection locks), and each ends by dropping what
/// is still promised. The first to finish zeroed the second's promise, and the
/// second's allocation then failed its assertion:
///
///   assertion failed: page allocation overran reserve_pages' promise
///     src/index.zig:955 in alloc_node
///
/// This reproduced at four concurrent clients on the first benchmark run after
/// the data file landed (PLAN risk 3). Now each consumer (every index, every
/// collection's slab, the checkpoint) holds and releases only its own. The
/// pager keeps the sum, which is all `grow_to` needs.
pub const Reservation = struct {
    pages: u32 = 0,
    retirements: u32 = 0,
};

pub const Pager = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    file: std.Io.File,
    path: []u8,
    uuid: u128,

    /// The address-space reservation. It never moves for the life of the
    /// process, so a pointer from `page`/`page_mut` stays valid across growth.
    /// The old ArrayList-backed arena could not promise that, and this removes a
    /// class of dangling-pointer bugs.
    reserve: []align(map_align) u8,
    /// Pages mapped to the file. Always >= alloc_tail.
    mapped_pages: u32,
    /// Pages the file is long enough to hold.
    file_pages: u32,
    /// Pages [0, blocks_pages) have disk blocks behind them, so a store into any
    /// of them cannot fail for want of space. Under `.mmap` on Linux that is
    /// `fallocate`'s doing; everywhere else it only records what was asked for,
    /// and the file stays sparse (see `back_with_blocks`).
    ///
    /// A prefix, because every page handed out is below `alloc_tail +
    /// reserved_pages`, which is what `grow_to` backs. Zero at open: a reopened
    /// file may hold holes below its tail (the unwritten end of a slab extent),
    /// so the first reservation backs all of it instead of trusting a mark that
    /// was never persisted. Guarded by `alloc_lock`.
    blocks_pages: u32,
    /// Pages [0, alloc_tail) have been handed out.
    alloc_tail: u32,
    /// Pages promised by `reserve_pages` and not yet handed out.
    ///
    /// A count instead of a tail mark, because there is more than one consumer:
    /// an upsert reserves tree pages for every index and slab room for the
    /// document, all before the log append. With a tail mark the second
    /// reserver overwrites the first one's promise, and the first one's
    /// allocation then asserts. This happened on a 512 MB load; the assertion in
    /// alloc_node caught it.
    reserved_pages: u32,
    reserved_retirements: u32 = 0,
    /// Serialises the allocator's bookkeeping: the tail, the reservation total,
    /// the free lists, the unpublished set and file growth. Writers on different
    /// collections hold different collection locks and allocate from this one
    /// pager, so none of that can be a plain field (PLAN risk 3).
    ///
    /// Taken uncancelable: the critical section is bookkeeping that leaves the
    /// allocator inconsistent if abandoned half way. It is never held across the
    /// log append; per-consumer reservations make that possible.
    alloc_lock: std.Io.Mutex,

    /// Separates a publish from the appends that are mid-flight.
    ///
    /// An appender asks `is_unpublished_at` whether its cursor is still
    /// writable, then copies bytes there. Without this lock, `publish` could
    /// clear the unpublished set and mprotect the image between those two steps.
    /// The answer was then stale and the copy landed in the published image:
    /// SIGBUS where the protection is compiled in, a silent store into the
    /// durable image in ReleaseFast.
    ///
    /// Appenders take it shared, so writers on different collections still run
    /// concurrently (the lock decomposition measured in ROADMAP item 5 is kept).
    /// Taken exclusive only for the tail of a publish, once per checkpoint.
    append_lock: std.Io.RwLock,

    /// True when this file was created by this open (no checkpoint to load).
    fresh: bool,

    /// The watermark this pager opened from, or a zero one when fresh. The
    /// engine reads `seq` to decide where replay starts.
    loaded: Watermark,
    /// The generation the next checkpoint will publish.
    generation: u64,

    /// Where the catalog and free-list streams of the two most recent
    /// generations live, so the one that falls out of reference can be freed.
    ///
    /// Both streams are written into fresh pages at every publish, so a crash
    /// leaves the previous copy intact. Before this, those pages were never
    /// freed: a database checkpointing every 32 MiB of log leaked two runs per
    /// checkpoint, and the catalog carries a `u32` per index node page, so at the
    /// tens-of-GB target each leak is hundreds of KB.
    ///
    /// Process-local, not in the watermark: only a running pager needs it. An
    /// open reads the slot it loads, and the other slot is the fallback. Two
    /// generations, because a publish overwrites the slot of the generation two
    /// back, and nothing can reach that one again.
    streams_cur: Streams,
    streams_prev: Streams,

    /// Pages below this belong to the last published image and must never be
    /// stored into (PLAN amendment A1). Zero until a checkpoint publishes one,
    /// which is why copy-on-write is inert before then.
    ///
    /// A bound, not the membership test: see `unpublished`.
    stable_pages: u32,

    /// Pages handed out since the last publish. No durable image references
    /// them, so they may be written in place whatever their page number.
    ///
    /// `p >= stable_pages` was used for this before, and it answers a different
    /// question. It is right for tail-bumped pages and wrong for recycled ones,
    /// which come off the free list below the mark and are still writable. With
    /// the numeric test, every write to a recycled node page copied it and freed
    /// it again, and every recycled slab extent was abandoned after one
    /// document. Nothing was reused and the file grew without bound under churn:
    /// the churn gate measured 7.2x live data over six rounds, still climbing
    /// linearly.
    ///
    /// One bit per page: 32 KiB per GiB of database, and one load on the COW
    /// path against the 4 KiB copy it avoids. Cleared wholesale at each publish,
    /// when every allocated page becomes part of the image.
    unpublished: std.DynamicBitSetUnmanaged,

    /// Free pages, in three stages. `ready` may be handed out now; `hold` was
    /// freed one generation ago; `pending` was freed during this generation.
    ///
    /// The two-generation delay keeps generation N-1 a usable image: its pages
    /// stay allocated while N is current, so a torn watermark or a bad catalog
    /// can fall back to it instead of discarding the database. Releasing one
    /// generation early would silently remove that fallback.
    free_ready: std.ArrayListUnmanaged(Extent),
    free_hold: std.ArrayListUnmanaged(Extent),
    free_pending: std.ArrayListUnmanaged(Extent),

    /// See `track_dirty`. Pages written since the last sync.
    dirty: if (track_dirty) std.AutoHashMapUnmanaged(u32, void) else void,
    /// Guards `dirty` only. Writers to the file are kept apart by the locks
    /// their owners hold (a collection's, an index's), and the pages two of them
    /// touch never overlap. This set is the one thing they share: two appenders
    /// on different collections can record into the same hash map at once and
    /// corrupt it. Test-only instrumentation, so the server pays nothing.
    dirty_lock: if (track_dirty) std.Io.Mutex else void,
    /// Whether the last `protect_image` took effect. Checked by a test: an
    /// mprotect that fails silently would look present and do nothing.
    protect_ok: bool,

    pub fn open(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        opts: OpenOptions,
    ) !Pager {
        // Absolute, as in storage.Log: the rebuild renames this file and must
        // not depend on the caller's working directory.
        const owned_path = blk: {
            if (path.len > 0 and path[0] == '/') break :blk try gpa.dupe(u8, path);
            const cwd = try std.process.currentPathAlloc(io, gpa);
            defer gpa.free(cwd);
            break :blk try std.fmt.allocPrint(gpa, "{s}/{s}", .{ cwd, path });
        };
        errdefer gpa.free(owned_path);

        const dir = std.Io.Dir.cwd();
        var created = false;
        var file = dir.openFile(io, owned_path, .{ .mode = .read_write }) catch |err| switch (err) {
            error.FileNotFound => blk: {
                created = true;
                break :blk try dir.createFile(io, owned_path, .{ .read = true });
            },
            else => return err,
        };
        errdefer file.close(io);

        // A zero-length file counts as absent: a create that died before its
        // header was written must not look like a corrupt database.
        const existing_len = try file.length(io);
        if (existing_len == 0) created = true;

        const reserve = try reserve_address_space(gpa, opts.reserve_bytes);
        errdefer release_address_space(gpa, reserve);

        var self: Pager = .{
            .gpa = gpa,
            .io = io,
            .file = file,
            .path = owned_path,
            .uuid = opts.uuid,
            .reserve = reserve,
            .mapped_pages = 0,
            .file_pages = @intCast(existing_len / page_size),
            .blocks_pages = 0,
            .alloc_tail = page_first_data,
            .reserved_pages = 0,
            .alloc_lock = .init,
            .append_lock = .init,
            .fresh = created,
            .loaded = .{},
            .generation = 0,
            .streams_cur = .{},
            .streams_prev = .{},
            .stable_pages = 0,
            .unpublished = .{},
            .free_ready = .empty,
            .free_hold = .empty,
            .free_pending = .empty,
            .dirty = if (track_dirty) .empty else {},
            .dirty_lock = if (track_dirty) .init else {},
            .protect_ok = false,
        };
        // The bit set is the only heap allocation `self` owns before `deinit` is
        // reachable: a rejected header returns from the middle of this function.
        errdefer self.unpublished.deinit(gpa);
        // Sized for the whole reservation now and never resized. `is_unpublished`
        // reads it without a lock from every writer. Growing it while another
        // collection's writer grew the file freed the masks under the reader and
        // segfaulted `page_mut_cow` under concurrent bulk inserts.
        // One bit per 4 KiB page: 2 MiB for the default 64 GiB.
        try self.unpublished.resize(gpa, @intCast(reserve.len >> page_shift), false);

        if (!created) {
            // Mapped, not backed: the file may be tens of GB, and backing it here
            // would walk every extent at every open. The first reservation backs
            // what it needs, and nothing stores into a page before one.
            try self.extend_mapping(@max(page_first_data, self.file_pages));
            // Same as the zero-length case above, one step later: the create's
            // size change reached the disk and its header did not. Nothing is
            // synced until the first checkpoint, and a power loss may keep either.
            // Found by the simulator (tests/sim, seed 34). Correct because a
            // checkpoint syncs the header before it publishes a watermark, so an
            // all-zero header and watermark pair means no checkpoint ever existed
            // and the log holds everything.
            if (self.page_zero(page_header) and !self.watermark_attempted()) {
                created = true;
                self.fresh = true;
            }
        }
        if (created) {
            try self.grow_to(page_first_data);
            try self.write_header();
        } else {
            try self.read_header();
            // Everything already in the file is allocated until a watermark
            // narrows it down.
            self.alloc_tail = @max(page_first_data, self.file_pages);
            try self.load_watermark();
            if (self.loaded.generation == 0) {
                // No usable checkpoint: none was published, or both watermark
                // slots were unreadable. Then nothing in this file is referenced.
                // The log holds everything, and replay rebuilds the slab, the
                // trees and the overflow from it, so the file is free space.
                //
                // Leaving `alloc_tail` at the file end made every reopen append a
                // fresh copy above the last one, with no watermark and so no free
                // list to reclaim the old copy. Growth was linear per open and
                // unbounded, without a crash: a database too small to reach the
                // checkpoint threshold never publishes a watermark, so every clean
                // reopen took this path. Measured at 20 documents per cycle:
                // +17 MB per reopen, 269 MB after twelve, heading for
                // DatabaseTooLarge.
                //
                // The file is not truncated here on purpose. The mapping already
                // covers these pages, and `grow_to` extends the file only when the
                // mapping is too small, so shortening the file under the mapping
                // would turn a later write into SIGBUS. Reusing from the front
                // bounds the file at its high-water mark, which fixes the growth.
                self.alloc_tail = page_first_data;
            }
        }
        return self;
    }

    pub fn deinit(self: *Pager) void {
        self.unpublished.deinit(self.gpa);
        self.free_ready.deinit(self.gpa);
        self.free_hold.deinit(self.gpa);
        self.free_pending.deinit(self.gpa);
        if (track_dirty) self.dirty.deinit(self.gpa);
        release_address_space(self.gpa, self.reserve);
        self.file.close(self.io);
        self.gpa.free(self.path);
    }

    // -- page access --------------------------------------------------------

    /// The page's bytes, for reading.
    pub inline fn page(self: *const Pager, p: u32) *align(page_size) const [page_size]u8 {
        assert_msg(p < self.mapped_pages, "read of a page past the mapped end of the data file");
        return @ptrCast(@alignCast(self.reserve.ptr + (@as(usize, p) << page_shift)));
    }

    /// The page's bytes, for writing. Callers holding a page number that can be
    /// updated use `page_mut_cow`; append-only consumers pass a page they
    /// allocated themselves.
    ///
    /// No assert on the page number, on purpose. A page recycled off the free
    /// list is below the stable mark and is writable: it was freed two
    /// generations ago and no live image references it. So the page number alone
    /// cannot tell a violation from a reuse. `unpublished` can, but asserting it
    /// here would repeat what `page_mut_cow` already decided one frame up.
    ///
    /// The invariant is enforced the two ways PLAN amendment A1 describes:
    /// structurally, because every write to a tree node goes through
    /// `page_mut_cow`, and mechanically, because `protect_stable` builds make the
    /// image read-only in hardware, and `unprotect` lifts that only for the pages
    /// recycling hands back.
    pub inline fn page_mut(self: *Pager, p: u32) *align(page_size) [page_size]u8 {
        assert_msg(p < self.mapped_pages, "write to a page past the mapped end of the data file");
        self.note_dirty(p, p);
        return @ptrCast(@alignCast(self.reserve.ptr + (@as(usize, p) << page_shift)));
    }

    /// A writable page for an owner that can be told where the page moved.
    ///
    /// `slot` must be the only owner of this page number. The scheme depends on
    /// it: copy-on-write relocates the page, and a second reference would still
    /// point at the abandoned copy. For the B+tree the owner is the id->page
    /// table entry, which is why node ids are not page numbers (PLAN amendment
    /// A1).
    ///
    /// The victim goes on the free list, which withholds it for two generations,
    /// so the image that still references it stays intact and usable.
    pub fn page_mut_cow(self: *Pager, slot: *u32) !*align(page_size) [page_size]u8 {
        if (self.is_unpublished(slot.*)) return self.page_mut(slot.*);
        const copy = try self.alloc_pages(1);
        @memcpy(
            @as(*[page_size]u8, @ptrCast(self.page_mut(copy))),
            @as(*const [page_size]u8, @ptrCast(self.page(slot.*))),
        );
        try self.free_pages(slot.*, 1);
        slot.* = copy;
        return self.page_mut(copy);
    }

    /// Single-owner prepared publication: both page and retirement room precede WAL fsync.
    pub fn reserve_cow(self: *Pager, hold: *Reservation, pages: u32) !void {
        self.alloc_lock.lockUncancelable(self.io);
        defer self.alloc_lock.unlock(self.io);
        try self.free_pending.ensureUnusedCapacity(self.gpa, self.reserved_retirements + pages);
        try self.reserve_pages_locked(hold, pages);
        self.reserved_retirements += pages;
        hold.retirements += pages;
    }

    pub fn reserve_publication_tracking(self: *Pager) !void {
        if (track_dirty) try self.dirty.ensureTotalCapacity(self.gpa, self.mapped_pages);
    }

    pub fn page_mut_cow_reserved(
        self: *Pager,
        slot: *u32,
        hold: *Reservation,
    ) *align(page_size) [page_size]u8 {
        if (self.is_unpublished(slot.*)) return self.page_mut(slot.*);
        const copy = self.alloc_pages_assume_reserved(hold, 1);
        @memcpy(self.page_mut(copy), self.page(slot.*));
        self.alloc_lock.lockUncancelable(self.io);
        assert(hold.retirements > 0 and self.reserved_retirements > 0);
        assert(self.free_pending.items.len < self.free_pending.capacity);
        self.free_pending.appendAssumeCapacity(.{ .first = slot.*, .pages = 1 });
        hold.retirements -= 1;
        self.reserved_retirements -= 1;
        self.alloc_lock.unlock(self.io);
        slot.* = copy;
        return self.page_mut(copy);
    }

    /// Whether this page was handed out since the last publish, and so may be
    /// written in place. See the `unpublished` field.
    pub inline fn is_unpublished(self: *const Pager, p: u32) bool {
        return p < self.unpublished.bit_length and self.unpublished.isSet(p);
    }

    /// Reclaim the unwritten tail of an extent for appending again after a
    /// checkpoint, from `off` (which must already be clear of every byte the
    /// published image references) to the end of the extent.
    ///
    /// The append cursors need this because `publish` clears `unpublished`
    /// wholesale, so an extent the appender still owns reads as part of the
    /// image. Without this, the only safe move was to abandon the rest of the
    /// extent and take a fresh one: ~8 MiB per collection at every checkpoint,
    /// never reclaimed when the workload leaves no garbage for compaction.
    /// Measured: 40 collections of pure inserts put the data file at 11.8x the
    /// live data, rising by ~335 MB per checkpoint, which would exhaust the
    /// address-space reservation after about 6 GB of real data.
    ///
    /// Caller contract, which makes this safe: `off` is rounded up past the live
    /// append cursor to a system-page boundary, so no page in `[off, end)` holds
    /// a byte referenced by the image or by the live indexes. System pages, not
    /// 4 KiB ones, because writeback tears at the kernel's page granularity: a
    /// 4 KiB store dirties the whole 16 KiB page on Apple Silicon, and a torn
    /// writeback there would destroy the image bytes sharing it.
    pub fn mark_appendable(self: *Pager, off: u64, end: u64) void {
        assert(off <= end);
        assert(off % map_align == 0);
        const first: u32 = @intCast(off >> page_shift);
        const last: u32 = @intCast(end >> page_shift); // exclusive
        if (last <= first) return;
        self.alloc_lock.lockUncancelable(self.io);
        defer self.alloc_lock.unlock(self.io);
        assert_msg(
            last <= self.mapped_pages,
            "marking pages appendable past the mapped end of the data file",
        );
        self.unpublished.setRangeValue(.{ .start = first, .end = last }, true);
        // These pages may sit below the stable mark, where `protect_image` has
        // made them hardware read-only.
        self.unprotect(first, last - first);
    }

    /// The same question for byte-offset consumers: may an append at `off` land
    /// in place, or does its page belong to the durable image? Used by the
    /// document slab and the overflow slab. They used to guess from the offset
    /// with `stable_bytes`, which was wrong for every recycled extent.
    pub inline fn is_unpublished_at(self: *const Pager, off: u64) bool {
        return self.is_unpublished(@intCast(off >> page_shift));
    }

    /// Hold off the next publish while an append decides where to put its bytes
    /// and puts them there. Uncancelable and infallible: the append runs after
    /// the log record is durable, where there is nowhere to report a failure.
    /// See `append_lock`.
    pub fn lock_append(self: *Pager) void {
        self.append_lock.lockSharedUncancelable(self.io);
    }

    pub fn unlock_append(self: *Pager) void {
        self.append_lock.unlockShared(self.io);
    }

    /// The only page below the stable mark a write may land on: a watermark
    /// slot. Publication works by overwriting the inactive slot, and alternating
    /// by generation parity makes that safe. Every other page below the mark is
    /// part of the image a crash must find unchanged.
    ///
    /// Private and narrow on purpose: it takes the slot number and asserts it is
    /// one, so it cannot become a general way around the check in `page_mut`.
    inline fn page_mut_slot(self: *Pager, p: u32) *align(page_size) [page_size]u8 {
        assert(p == page_watermark_a or p == page_watermark_b);
        assert_msg(p < self.mapped_pages, "write to a watermark slot past the mapped end");
        self.note_dirty(p, p);
        return @ptrCast(@alignCast(self.reserve.ptr + (@as(usize, p) << page_shift)));
    }

    /// Bytes above the stable mark, i.e. the first byte a write may touch.
    pub inline fn stable_bytes(self: *const Pager) u64 {
        return @as(u64, self.stable_pages) << page_shift;
    }

    /// Bytes at an absolute file offset, for consumers whose references are
    /// byte offsets instead of page numbers: the document slab and the overflow
    /// slab.
    pub inline fn bytes(self: *const Pager, off: u64, len: usize) []const u8 {
        assert_msg(off + len <= @as(u64, self.mapped_pages) << page_shift, "read past the mapped end of the data file");
        return self.reserve[@intCast(off)..][0..len];
    }

    pub inline fn bytes_mut(self: *Pager, off: u64, len: usize) []u8 {
        assert_msg(off + len <= @as(u64, self.mapped_pages) << page_shift, "write past the mapped end of the data file");
        if (track_dirty) {
            self.note_dirty(@intCast(off >> page_shift), @intCast((off + len - 1) >> page_shift));
        }
        return self.reserve[@intCast(off)..][0..len];
    }

    /// Copy `src` to an absolute file offset, as `bytes_mut` would.
    ///
    /// A large copy goes through `pwrite` on Linux: the mapping reads the same
    /// page cache, and the kernel fills fresh pages in a batch instead of
    /// taking a write fault per page. Measured on btrfs, 8 MiB of new pages took
    /// 2.5 ms by memcpy into the mapping and 1.2 ms by pwrite. `msync` covers a
    /// range's dirty pages however they were dirtied, so the checkpoint is
    /// unchanged. Tests keep the memcpy: their lost-writeback model tracks
    /// stores through the mapping. A failed pwrite falls back to the copy.
    pub fn store(self: *Pager, off: u64, src: []const u8) void {
        const pwrite_min = 8 * 1024;
        if (backing == .mmap and builtin.os.tag == .linux and !track_dirty and
            src.len >= pwrite_min)
        {
            assert_msg(off + src.len <= @as(u64, self.mapped_pages) << page_shift, "write past the mapped end of the data file");
            if (self.file.writePositionalAll(self.io, src, off)) |_| return else |_| {}
        }
        @memcpy(self.bytes_mut(off, src.len), src);
    }

    /// `store` for `Engine.publish_staged`, whose range may lie on a page a
    /// publish froze after the bytes were placed there. Nothing an image
    /// references is on such a page, but the page may be hardware read-only,
    /// so the copy goes through the file, which the protection does not cover.
    pub fn store_placed(self: *Pager, off: u64, src: []const u8) void {
        assert_msg(off + src.len <= @as(u64, self.mapped_pages) << page_shift, "write past the mapped end of the data file");
        const first: u32 = @intCast(off >> page_shift);
        const last: u32 = @intCast((off + src.len - 1) >> page_shift);
        if (backing == .mmap) {
            if (track_dirty) self.note_dirty(first, last);
            if (self.file.writePositionalAll(self.io, src, off)) |_| return else |_| {}
            self.unprotect(first, last - first + 1);
        }
        @memcpy(self.reserve[@intCast(off)..][0..src.len], src);
        if (backing != .mmap and track_dirty) self.note_dirty(first, last);
    }

    /// Record pages `first..=last` as written since the last sync. See
    /// `dirty_lock` for why this is the only shared structure on the write path.
    inline fn note_dirty(self: *Pager, first: u32, last: u32) void {
        if (!track_dirty) return;
        self.dirty_lock.lockUncancelable(self.io);
        defer self.dirty_lock.unlock(self.io);
        var p = first;
        while (p <= last) : (p += 1) self.dirty.put(self.gpa, p, {}) catch {};
    }

    // -- allocation ---------------------------------------------------------

    /// Hand out `n` contiguous pages, growing the file if needed. For callers
    /// that need no protection against failure (copy-on-write, the catalog),
    /// where reserving and claiming are one step.
    pub fn alloc_pages(self: *Pager, n: u32) !u32 {
        assert(n > 0);
        var hold: Reservation = .{};
        try self.reserve_pages(&hold, n);
        return self.alloc_pages_assume_reserved(&hold, n);
    }

    /// Guarantee that `hold` can have `n` more pages handed out without failing.
    /// Fallible, and meant to run before the log append on a write path, so that
    /// publishing afterwards cannot fail. This invariant keeps a document from
    /// ever being live but unindexed.
    ///
    /// Nothing is dirtied here, but the blocks are claimed (`back_with_blocks`),
    /// so a reservation uses disk: `du` grows with it, up to one block chunk past
    /// the request. That is the cost of failing here with an error instead of
    /// SIGBUS later, and why a reservation must be sized by what a write may
    /// touch (see `Collection.next_extent_pages`).
    ///
    /// Fails with `NoSpaceLeft` when the file system cannot back them. Nothing
    /// has changed by then: the promise is made after the blocks are.
    pub fn reserve_pages(self: *Pager, hold: *Reservation, n: u32) !void {
        self.alloc_lock.lockUncancelable(self.io);
        defer self.alloc_lock.unlock(self.io);
        return self.reserve_pages_locked(hold, n);
    }

    /// For callers already holding `alloc_lock`. The lock is not reentrant, so
    /// this split lets `write_freelist` hold it across reading the lists and
    /// allocating the pages it writes them into.
    fn reserve_pages_locked(self: *Pager, hold: *Reservation, n: u32) !void {
        // Additive: room for every outstanding promise plus this one.
        // Two consumers reserving before the same log append must both be able to
        // rely on their promise.
        try self.grow_to(self.alloc_tail + self.reserved_pages + n);
        self.reserved_pages += n;
        hold.pages += n;
    }

    /// Drop whatever `hold` still promises but has not claimed.
    ///
    /// A reservation is scoped to one write: it is taken before the log append
    /// so the publish afterwards cannot fail, and anything unclaimed after the
    /// publish is unused. Without this the promise accumulates. A tree
    /// reservation covers the worst case of several splits and a typical insert
    /// causes none, so the total grew by a few pages per write and pulled the
    /// file up with it: a 1.89 GB data file for 512 MB of documents.
    pub fn release_reservation(self: *Pager, hold: *Reservation) void {
        self.alloc_lock.lockUncancelable(self.io);
        defer self.alloc_lock.unlock(self.io);
        assert_msg(
            self.reserved_pages >= hold.pages,
            "a consumer released more pages than the pager had promised",
        );
        self.reserved_pages -= hold.pages;
        hold.pages = 0;
        assert(self.reserved_retirements >= hold.retirements);
        self.reserved_retirements -= hold.retirements;
        hold.retirements = 0;
    }

    /// Hand out `n` pages against a previous `reserve_pages`. Infallible.
    /// Take a run from the free list if one fits, else bump the tail. A recycled
    /// page was inside a published image once, so its protection has to be
    /// lifted before it is handed out again.
    /// Best fit, not first fit. With first fit, single-page requests break up
    /// the large runs: copy-on-write asks for one page thousands of times per
    /// generation, each taking a page off the front of the first run, and a
    /// 2048-page slab extent is cut down page by page without ever being used as
    /// an extent. The churn gate saw this: the free list drained to zero every
    /// generation while the file still grew by the full write volume. Smallest
    /// sufficient run keeps the big runs whole for the consumers that need them;
    /// nothing else wants the one-page holes.
    fn take_free(self: *Pager, n: u32) ?u32 {
        // The `pages == n` early exit is only the exact-match shortcut; removing
        // it must not change behaviour. Turning the loop into a plain first-fit
        // `break` is the mutation the extent test names.
        var best: ?usize = null;
        for (self.free_ready.items, 0..) |e, i| {
            if (e.pages < n) continue;
            if (best == null or e.pages < self.free_ready.items[best.?].pages) best = i;
            if (e.pages == n) break; // cannot do better than exact
        }
        const i = best orelse return null;
        const e = self.free_ready.items[i];
        const first = e.first;
        if (e.pages == n) {
            _ = self.free_ready.swapRemove(i);
        } else {
            self.free_ready.items[i] = .{ .first = e.first + n, .pages = e.pages - n };
        }
        return first;
    }

    /// Take a run off the free list for a document slab: at least `min_pages`,
    /// at most `max_pages`, starting and ending on a system-page boundary.
    /// Returns null when nothing on the list qualifies, and the caller bumps the
    /// tail instead.
    ///
    /// `take_free` cannot serve this. It is best fit (smallest sufficient run) on
    /// purpose, so the thousands of single-page copy-on-write requests per
    /// generation cannot break up the large runs. A slab extent asks for 2048
    /// pages, and window reclamation gives back runs a few pages at a time. With
    /// an exact-size rule the free list could fill with reclaimed slab that no
    /// slab request would take: pages come back, the file keeps growing, and the
    /// file-to-data ratio does not improve. This milestone is measured against
    /// that failure.
    ///
    /// So this function takes a partial run when it cannot get a whole one, and
    /// may trim a larger one. That does not fragment the list: the request is
    /// itself large (the caller's floor is 1 MiB), so what it leaves is still a
    /// usable run. One-page requests still go through `take_free` unchanged, and
    /// its pinned mutation test is unchanged.
    ///
    /// The alignment matters. `map_align` is the granularity of writeback and of
    /// reclamation. A run that starts mid-system-page wastes its first window and
    /// shares a kernel page with whatever holds the rest of it. If that is a page
    /// still in the published image, this is the tearing `mark_appendable`
    /// avoids.
    pub fn alloc_slab_run(self: *Pager, hold: *Reservation, min_pages: u32, max_pages: u32) ?Extent {
        assert(min_pages > 0);
        assert(min_pages <= max_pages);
        self.alloc_lock.lockUncancelable(self.io);
        defer self.alloc_lock.unlock(self.io);

        // A split can leave a piece at each end, so one entry may become two.
        // Out of memory before anything is disturbed: the caller falls back to
        // bumping the tail, which is what it would have done anyway.
        self.free_ready.ensureUnusedCapacity(self.gpa, 1) catch return null;

        var best: ?usize = null;
        var best_first: u32 = 0;
        var best_take: u32 = 0;
        var best_src: u32 = 0;
        for (self.free_ready.items, 0..) |e, i| {
            const from = std.mem.alignForward(u32, e.first, pages_per_map_align);
            const to = std.mem.alignBackward(u32, e.first + e.pages, pages_per_map_align);
            if (to <= from) continue;
            const usable = to - from;
            if (usable < min_pages) continue;
            const take = @min(usable, max_pages);
            // The longest run available, so the collection switches extents as
            // rarely as possible: every switch abandons the rest of the previous
            // one. Ties go to the smallest source run, which keeps the big ones
            // whole. `best_take` starts at zero and every candidate takes at
            // least `min_pages`, so zero already means "nothing yet".
            if (take > best_take or (take == best_take and e.pages < best_src)) {
                best = i;
                best_first = from;
                best_take = take;
                best_src = e.pages;
            }
        }
        const i = best orelse return null;
        const e = self.free_ready.items[i];
        const head = best_first - e.first;
        const tail_first = best_first + best_take;
        const tail = (e.first + e.pages) - tail_first;
        if (head > 0) {
            self.free_ready.items[i] = .{ .first = e.first, .pages = head };
            if (tail > 0) self.free_ready.appendAssumeCapacity(.{ .first = tail_first, .pages = tail });
        } else if (tail > 0) {
            self.free_ready.items[i] = .{ .first = tail_first, .pages = tail };
        } else {
            _ = self.free_ready.swapRemove(i);
        }
        self.claim_locked(hold, best_first, best_take);
        return .{ .first = best_first, .pages = best_take };
    }

    /// Merge adjacent runs, so the holes single-page frees leave behind can add
    /// up to an extent again. Without it the free list only fragments: every
    /// generation returns thousands of one-page copy-on-write victims, and an
    /// 8 MiB slab extent request never finds a home however much space is free.
    /// Once per publish, over a list whose length is the generation's free count.
    fn coalesce_free_ready(self: *Pager) void {
        const items = self.free_ready.items;
        if (items.len < 2) return;
        std.mem.sort(Extent, items, {}, struct {
            fn less(_: void, a: Extent, b: Extent) bool {
                return a.first < b.first;
            }
        }.less);
        var w: usize = 0;
        for (items[1..]) |e| {
            const prev = &items[w];
            if (prev.first + prev.pages == e.first) {
                prev.pages += e.pages;
            } else {
                w += 1;
                items[w] = e;
            }
        }
        self.free_ready.items.len = w + 1;
    }

    pub fn alloc_pages_assume_reserved(self: *Pager, hold: *Reservation, n: u32) u32 {
        self.alloc_lock.lockUncancelable(self.io);
        defer self.alloc_lock.unlock(self.io);
        return self.alloc_assume_reserved_locked(hold, n);
    }

    /// For callers already holding `alloc_lock`; see `reserve_pages_locked`.
    fn alloc_assume_reserved_locked(self: *Pager, hold: *Reservation, n: u32) u32 {
        assert(n > 0);
        assert_msg(
            self.alloc_tail + n <= self.mapped_pages,
            "page allocation past the mapped end of the data file",
        );
        // Reuse before growing. Without this the free list is never used and the
        // file grows without bound under churn, because copy-on-write abandons
        // every page it touches in every generation (PLAN amendment A2).
        if (self.take_free(n)) |recycled| {
            self.claim_locked(hold, recycled, n);
            return recycled;
        }
        const first = self.alloc_tail;
        self.alloc_tail += n;
        self.claim_locked(hold, first, n);
        return first;
    }

    /// Charge `[first, first+pages)` against the reservation and make it
    /// writable. The only place a claim is booked: two allocation policies use
    /// it, and copies drift. The copy that was in `alloc_slab_run` had already
    /// lost one of the preconditions.
    fn claim_locked(self: *Pager, hold: *Reservation, first: u32, pages: u32) void {
        assert_msg(pages <= hold.pages, "page allocation overran reserve_pages' promise");
        assert_msg(pages <= self.reserved_pages, "page allocation overran the pager's total promise");
        self.reserved_pages -= pages;
        hold.pages -= pages;
        // A recycled page was once inside a published image, so its protection
        // must be lifted before it is handed out again.
        self.unprotect(first, pages);
        self.mark_unpublished(first, pages);
    }

    fn mark_unpublished(self: *Pager, first: u32, n: u32) void {
        // `grow_to` sizes the set to the mapping, and `reserve_pages` has already
        // grown the mapping past this run, so the range is in bounds.
        assert_msg(
            @as(usize, first) + n <= self.unpublished.bit_length,
            "allocated a page outside the unpublished set",
        );
        self.unpublished.setRangeValue(.{ .start = first, .end = first + n }, true);
    }

    /// Bytes currently allocated, i.e. the extent of the live image.
    pub fn allocated_bytes(self: *const Pager) u64 {
        return @as(u64, self.alloc_tail) << page_shift;
    }

    // -- durability ---------------------------------------------------------

    /// Publish `[start, end)` of the image to the file.
    ///
    /// Under `.mmap` the bytes are already in the page cache and this is the
    /// barrier that orders them against what follows. Under `.buffer` the bytes
    /// exist only on the heap and this is the write itself. Either way, on
    /// return the range is in the file. The caller still has to `file.sync` for
    /// the inode.
    ///
    /// Callers pass the exact byte range. Widening it to `map_align` happens
    /// here, in the one arm that needs it: `msync` requires a page-aligned
    /// address, a property of the mapping, not of the data. Rounding at the call
    /// sites put the same arithmetic in three places and applied it to a backing
    /// without that constraint, so publishing a 32-byte header wrote 64 KiB.
    fn flush_range(self: *Pager, start: usize, end: usize) !void {
        assert(start <= end);
        assert(end <= self.reserve.len);
        if (end == start) return;
        switch (backing) {
            .mmap => {
                const lo = std.mem.alignBackward(usize, start, map_align);
                const hi = @min(std.mem.alignForward(usize, end, map_align), self.reserve.len);
                try std.posix.msync(@alignCast(self.reserve[lo..hi]), std.posix.MSF.SYNC);
            },
            .buffer => try self.file.writePositionalAll(self.io, self.reserve[start..end], start),
        }
    }

    /// Write dirty pages back without publishing anything, so the `publish`
    /// that follows under the caller's locks has little left to flush. Safe at
    /// any moment: an early write-back orders nothing, and the reservation keeps
    /// every page below the tail mapped while the file grows.
    pub fn write_back(self: *Pager) !void {
        const end = blk: {
            self.alloc_lock.lockUncancelable(self.io);
            defer self.alloc_lock.unlock(self.io);
            break :blk self.allocated_bytes();
        };
        try self.flush_range(0, @intCast(end));
    }

    /// Flush every allocated page and the inode. Only the checkpoint calls
    /// this. Between checkpoints dirty pages may stay in the page cache
    /// indefinitely, because recovery is `image + replay(seq > watermark)` and
    /// the image's pages are never changed in place. This keeps the write path at
    /// one fsync, the WAL's (PLAN amendment A1).
    pub fn sync(self: *Pager) !void {
        try self.flush_range(0, @intCast(self.allocated_bytes()));
        try self.file.sync(self.io);
        if (track_dirty) {
            self.dirty_lock.lockUncancelable(self.io);
            defer self.dirty_lock.unlock(self.io);
            self.dirty.clearRetainingCapacity();
        }
    }

    /// Make the published image read-only at the hardware level. See
    /// `protect_stable`. The watermark slots stay writable: overwriting the
    /// inactive one is the publication mechanism, not a violation.
    fn protect_image(self: *Pager) void {
        if (!protect_stable) return;
        const first = std.mem.alignForward(usize, @as(usize, page_first_data) << page_shift, map_align);
        const end = std.mem.alignBackward(usize, @as(usize, self.stable_pages) << page_shift, map_align);
        if (end <= first) return;
        // Best effort for the database: losing the check leaves a weaker test
        // build, not wrong data. The result is recorded so a test can tell a
        // working protection from one that silently does nothing. The system
        // layer provides mprotect without adding a libc dependency to the
        // static Linux server.
        self.protect_ok = self.protect_range(first, end, .read_only);
    }

    /// Lift the protection over a range that is about to leave the image. Only
    /// copy-on-write does that, when it recycles a freed page.
    fn unprotect(self: *Pager, first_page: u32, pages: u32) void {
        if (!protect_stable) return;
        const first = std.mem.alignBackward(usize, @as(usize, first_page) << page_shift, map_align);
        const end = std.mem.alignForward(usize, @as(usize, first_page + pages) << page_shift, map_align);
        _ = self.protect_range(first, end, .read_write);
    }

    /// Set hardware protection over `[first, end)`, reporting whether it took.
    ///
    /// A `switch` on `backing` instead of an early return, so the `.buffer` build
    /// never analyses the system call: a wasm engine has no mapped durable image
    /// to protect.
    const ProtectMode = enum { read_only, read_write };

    fn protect_range(self: *Pager, first: usize, end: usize, mode: ProtectMode) bool {
        switch (backing) {
            .mmap => {
                const prot: std.posix.PROT = switch (mode) {
                    .read_only => .{ .READ = true },
                    .read_write => .{ .READ = true, .WRITE = true },
                };
                // Both callers align `first` to `map_align` before asking.
                // Keep that alignment for libc hosts; Linux takes byte pointers.
                const base: [*]align(map_align) u8 = @alignCast(self.reserve.ptr + first);
                const rc = std.posix.system.mprotect(base, end - first, prot);
                return std.posix.errno(rc) == .SUCCESS;
            },
            .buffer => return false,
        }
    }

    /// Test-only: overwrite, in the file, every page written since the last
    /// sync. A power loss can leave this state behind; a `kill -9` cannot. Call
    /// it with the mapping already closed.
    fn simulate_lost_writeback(gpa: std.mem.Allocator, io: std.Io, path: []const u8, lost: []const u32) !void {
        var f = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
        defer f.close(io);
        const junk = try gpa.alloc(u8, page_size);
        defer gpa.free(junk);
        // Not zeroes: zero is a plausible value, and a test that passes because
        // a lost page reads as zero proves nothing.
        @memset(junk, 0xDD);
        for (lost) |p| try f.writePositionalAll(io, junk, @as(u64, p) << page_shift);
    }

    /// Test-only: the pages `simulate_lost_writeback` would discard.
    fn dirty_pages(self: *const Pager, gpa: std.mem.Allocator) ![]u32 {
        var out: std.ArrayListUnmanaged(u32) = .empty;
        errdefer out.deinit(gpa);
        var it = self.dirty.keyIterator();
        while (it.next()) |k| try out.append(gpa, k.*);
        return out.toOwnedSlice(gpa);
    }

    // -- growth -------------------------------------------------------------

    /// Make at least `want_pages` pages mapped, file-backed and backed by disk
    /// blocks.
    ///
    /// Two different shortages raise the same signal and need different fixes.
    /// A store past end-of-file is a bug, and `extend_mapping` sets the length
    /// before the mapping so it cannot happen. A store into a page inside the
    /// file that has no disk block is a full disk, not a bug: `setLength` leaves
    /// a hole, the hole is filled when the page is first dirtied, and a fill that
    /// finds no space is SIGBUS in the middle of a `memcpy`. The process died
    /// with no reply and no error, and died again at the next open while the
    /// disk stayed full.
    ///
    /// So the blocks are claimed here, where a failure is an error return that
    /// reaches the client as a refused write.
    fn grow_to(self: *Pager, want_pages: u32) !void {
        try self.extend_mapping(want_pages);
        try self.back_with_blocks(want_pages);
    }

    /// Claim disk blocks for every page below `want_pages` that has none yet.
    ///
    /// `fallocate` mode 0 instead of writing zeros: it reserves space without
    /// dirtying a page, so the cost is file-system bookkeeping, not 8 MiB of
    /// memory traffic per slab extent. Capped at the file's length, because mode
    /// 0 would otherwise extend the file, which is `extend_mapping`'s job.
    ///
    /// This makes the file physically as large as what has been reserved. A
    /// collection takes an 8 MiB slab extent at once and fills it document by
    /// document, so the unwritten tail of every collection's current extent now
    /// uses disk where it used to use only address space. Measured in the commit
    /// that introduced this; without it the database dies on a full disk.
    ///
    /// Linux only. macOS has `F_PREALLOCATE`, but it allocates from the physical
    /// end of file, not at an offset, so it is not a drop-in replacement and was
    /// not written without a way to test it. On macOS the file stays sparse and
    /// a full disk is still SIGBUS. `.buffer` has no file pages to claim.
    fn back_with_blocks(self: *Pager, want_pages: u32) !void {
        if (backing != .mmap or want_pages <= self.blocks_pages) return;
        assert(want_pages <= self.file_pages);
        const target = @min(
            self.file_pages,
            std.mem.alignForward(u32, want_pages, block_chunk_pages),
        );
        const from: u64 = @as(u64, self.blocks_pages) << page_shift;
        const len: u64 = (@as(u64, target) << page_shift) - from;
        try prealloc.back_range(self.file, from, len, false);
        self.blocks_pages = target;
    }

    /// Make at least `want_pages` pages mapped and file-backed.
    ///
    /// The order matters: extend the file, then map the new suffix. A store into
    /// a mapped page past end-of-file raises SIGBUS, which no Zig error path can
    /// catch, so the file must be long enough before any page in the range is
    /// reachable. The accessors assert against `mapped_pages` so a violation is a
    /// panic with a message instead of a signal.
    fn extend_mapping(self: *Pager, want_pages: u32) !void {
        if (want_pages <= self.mapped_pages) return;

        // Round up to a growth chunk, and to the system page size, so a
        // 16 KiB-page host never gets a partial mapping request.
        //
        // `alignForwardAnyAlign`, not `alignForward`: once the file passes
        // 64 MiB the chunk is a proportion of the current size, and
        // `mapped_pages / 8` is not a power of two. `alignForward` asserts that it
        // is. So this panicked in safe builds, and in ReleaseFast (assert compiled
        // out) computed `(addr + align - 1) & ~(align - 1)` with a non-power-of-two
        // mask, which can round down. This function exists to prevent a mapping
        // longer than the file: a store into a mapped page past end-of-file raises
        // SIGBUS, which no error path catches.
        //
        // No unit test grew a pager past 64 MiB, where the chunk stops being
        // `grow_chunk_pages`, so this went unnoticed.
        const chunk = @max(grow_chunk_pages, self.mapped_pages / 8);
        var new_pages = std.mem.alignForwardAnyAlign(u32, want_pages, chunk);
        const sys_pages: u32 = pages_per_map_align;
        if (sys_pages > 1) new_pages = std.mem.alignForward(u32, new_pages, sys_pages);

        if (@as(u64, new_pages) << page_shift > self.reserve.len) {
            // Retry with exactly the requested size: a reservation the chunking
            // would overshoot is still usable up to its end.
            new_pages = want_pages;
            if (sys_pages > 1) new_pages = std.mem.alignForward(u32, new_pages, sys_pages);
            if (@as(u64, new_pages) << page_shift > self.reserve.len) return Error.DatabaseTooLarge;
        }

        const new_len: u64 = @as(u64, new_pages) << page_shift;
        if (new_len > self.file_pages_bytes()) {
            try self.file.setLength(self.io, new_len);
            self.file_pages = new_pages;
        }

        // The set covers the whole reservation (see `open`), so every page the
        // mapping can reach already has a bit.
        assert(new_pages <= self.unpublished.bit_length);

        const off: usize = @as(usize, self.mapped_pages) << page_shift;
        const len: usize = @intCast(new_len - (@as(u64, self.mapped_pages) << page_shift));
        try self.map_file_range(off, len);
        self.mapped_pages = new_pages;
    }

    /// Make `[off, off + len)` of the file readable and writable at
    /// `reserve[off..]`. The file is already long enough to cover it: `grow_to`
    /// extends the file first, and that order is required.
    ///
    /// Under `.buffer` there is no mapping, so the file's current contents are
    /// read in. A range past the end of the file's data reads short, and the rest
    /// is zeroed, as a mapping over a freshly extended (sparse) file would show.
    /// On the growth path that is the whole range; on open it is the part of an
    /// existing database that the chunking rounded up to.
    fn map_file_range(self: *Pager, off: usize, len: usize) !void {
        switch (backing) {
            .mmap => _ = try std.posix.mmap(
                @alignCast(self.reserve.ptr + off),
                len,
                .{ .READ = true, .WRITE = true },
                .{ .TYPE = .SHARED, .FIXED = true },
                self.file.handle,
                off,
            ),
            .buffer => {
                const dest = self.reserve[off..][0..len];
                const got = try self.file.readPositionalAll(self.io, dest, off);
                assert(got <= len);
                @memset(dest[got..], 0);
            },
        }
    }

    fn file_pages_bytes(self: *const Pager) u64 {
        return @as(u64, self.file_pages) << page_shift;
    }

    // -- watermark ----------------------------------------------------------

    /// Adopt the newest valid watermark, or none when no checkpoint was ever
    /// written. Two slots exist so a torn write leaves the other intact. Both
    /// damaged is not a crash outcome but damage, and the open is refused.
    /// Treating it as "no checkpoint" replayed a log that every checkpoint had
    /// truncated, opened with only the newest writes, and let the next
    /// checkpoints overwrite the image that held the rest.
    fn load_watermark(self: *Pager) !void {
        const a = self.read_slot(page_watermark_a);
        const b = self.read_slot(page_watermark_b);
        // Validate first, compare generations second. The other order picks a
        // torn slot whenever its garbage generation happens to be larger.
        const pick: ?Watermark = if (a != null and b != null)
            (if (a.?.generation >= b.?.generation) a else b)
        else if (a != null) a else b;

        if (pick) |wm| {
            self.loaded = wm;
            self.generation = wm.generation;
            self.alloc_tail = wm.alloc_tail;
            self.reserved_pages = 0;
            // Everything the published image references is off limits to
            // writes from here on.
            self.stable_pages = wm.alloc_tail;
            // So the publish after next frees this generation's streams. Page
            // counts are derived from the lengths here, not remembered, which can
            // be one page short for a free-list stream whose final length fell
            // inside the page its bound reserved. That loses at most one page,
            // once per open, instead of the unbounded leak this replaced.
            self.streams_cur = .{
                .catalog_page = wm.catalog_page,
                .catalog_pages = pages_for(wm.catalog_len),
                .freelist_page = wm.freelist_page,
                .freelist_pages = pages_for(wm.freelist_len),
            };
            try self.read_freelist(wm);
        } else if (self.watermark_attempted()) {
            // A data file with no checkpoint yet is normal for a new database;
            // both slots written and unreadable is not.
            std.log.warn(
                "data file '{s}' has both checkpoint watermarks damaged; the log " ++
                    "holds only what came after the last checkpoint, so opening would " ++
                    "lose the rest. Restore from a backup, or keep the files for repair.",
                .{self.path},
            );
            return error.DamagedWatermark;
        }
    }

    /// Whether either slot holds anything at all. A never-checkpointed file has
    /// both slots as written by create: all zeroes.
    fn watermark_attempted(self: *const Pager) bool {
        return !self.page_zero(page_watermark_a) or !self.page_zero(page_watermark_b);
    }

    /// Whether page `p` holds only zeroes. A page past the end of the file
    /// counts as zero (it was never written) and is not read: the mapping always
    /// covers the first pages, and under `.mmap` touching a page past EOF is
    /// SIGBUS.
    fn page_zero(self: *const Pager, p: u32) bool {
        if (p >= self.file_pages or p >= self.mapped_pages) return true;
        for (self.page(p)) |byte| if (byte != 0) return false;
        return true;
    }

    fn read_slot(self: *const Pager, p: u32) ?Watermark {
        if (p >= self.mapped_pages) return null;
        const b = self.page(p);
        const want = std.mem.readInt(u64, b[wm_hashed_len..][0..8], .little);
        if (header_hash(b[0..wm_hashed_len]) != want) return null;
        const wm: Watermark = .{
            .generation = std.mem.readInt(u64, b[0..8], .little),
            .seq = std.mem.readInt(u64, b[8..16], .little),
            .alloc_tail = @intCast(std.mem.readInt(u64, b[16..24], .little)),
            .file_pages = @intCast(std.mem.readInt(u64, b[24..32], .little)),
            .catalog_page = @intCast(std.mem.readInt(u64, b[32..40], .little)),
            .catalog_len = std.mem.readInt(u64, b[40..48], .little),
            .freelist_page = @intCast(std.mem.readInt(u64, b[48..56], .little)),
            .freelist_len = std.mem.readInt(u64, b[56..64], .little),
            .prev_generation = std.mem.readInt(u64, b[64..72], .little),
            .live_docs = std.mem.readInt(u64, b[72..80], .little),
            .dead_bytes = std.mem.readInt(u64, b[80..88], .little),
        };
        // A slot whose hash matches but whose contents are impossible is worse
        // than a torn one, because it would be trusted.
        //
        // The generation check is redundant: the hash already rejects an
        // all-zero slot, so no test fails without it. It is kept because it is
        // free and every generation comparison depends on that field. The
        // alloc_tail check is not redundant: a slot can be rehashed to validate
        // with invalid contents, which the "hash-valid but impossible" test does.
        if (wm.generation == 0) return null;
        if (wm.alloc_tail < page_first_data) return null;
        return wm;
    }

    /// Publish `wm` as the new durable image.
    ///
    /// Crash recovery depends on this ordering: every page the watermark
    /// describes is made durable before the watermark itself. Reversed, a crash
    /// in between leaves a watermark pointing at pages that were never written,
    /// with the log already truncated below it, which is unrecoverable.
    ///
    /// The slot alternates by generation parity, so the previous watermark
    /// survives this write and a torn slot leaves the older one intact.
    pub fn publish(self: *Pager, wm_in: Watermark) !void {
        var wm = wm_in;
        wm.generation = self.generation + 1;
        wm.prev_generation = self.generation;

        // 1. every data page durable.
        try self.sync();

        // 2. the free list, into fresh pages so the old one stays intact.
        const fl = try self.write_freelist();
        wm.freelist_page = fl.first;
        wm.freelist_len = fl.len;
        try self.sync();

        // 3. record the extent only now, after the free list has taken its
        //    pages. Capturing alloc_tail earlier left those pages outside the
        //    published image, so the next open handed them out again while the
        //    watermark still pointed at them.
        wm.alloc_tail = self.alloc_tail;
        wm.file_pages = self.file_pages;

        // 4. the watermark itself, last.
        const slot = if (wm.generation & 1 == 1) page_watermark_a else page_watermark_b;
        const b = self.page_mut_slot(slot);
        @memset(b, 0);
        std.mem.writeInt(u64, b[0..8], wm.generation, .little);
        std.mem.writeInt(u64, b[8..16], wm.seq, .little);
        std.mem.writeInt(u64, b[16..24], wm.alloc_tail, .little);
        std.mem.writeInt(u64, b[24..32], wm.file_pages, .little);
        std.mem.writeInt(u64, b[32..40], wm.catalog_page, .little);
        std.mem.writeInt(u64, b[40..48], wm.catalog_len, .little);
        std.mem.writeInt(u64, b[48..56], wm.freelist_page, .little);
        std.mem.writeInt(u64, b[56..64], wm.freelist_len, .little);
        std.mem.writeInt(u64, b[64..72], wm.prev_generation, .little);
        std.mem.writeInt(u64, b[72..80], wm.live_docs, .little);
        std.mem.writeInt(u64, b[80..88], wm.dead_bytes, .little);
        std.mem.writeInt(u64, b[wm_hashed_len..][0..8], header_hash(b[0..wm_hashed_len]), .little);

        const off = @as(usize, slot) << page_shift;
        try self.flush_range(off, off + page_size);
        try self.file.sync(self.io);
        // The dirty record is not cleared, on purpose. After a correct publish
        // the only page left in it is this slot, which this msync just made
        // durable, so a test can discard everything else and assert the image
        // still loads. Clearing it here would make that check meaningless.

        // 5. the streams of the generation two back are now unreachable: the
        //    slot that named them is the one this publish just overwrote, and
        //    the two slots hold the new generation and its predecessor. Free
        //    their pages through the free list, so they are withheld for two
        //    more generations like any other page.
        //
        //    Before the lock below, which `free_pages` takes for itself.
        try self.free_pages(self.streams_prev.catalog_page, self.streams_prev.catalog_pages);
        try self.free_pages(self.streams_prev.freelist_page, self.streams_prev.freelist_pages);
        self.streams_prev = self.streams_cur;
        self.streams_cur = .{
            .catalog_page = wm.catalog_page,
            .catalog_pages = pages_for(wm.catalog_len),
            .freelist_page = fl.first,
            .freelist_pages = fl.pages,
        };

        // 6. only now is the new image current: advance the stable mark and
        //    rotate the free lists by one generation.
        //
        //    Exclusive against the appenders for this step only. Freezing the
        //    image while an appender is between "is my cursor still writable"
        //    and the copy that relies on the answer put documents into the
        //    durable image. Holding appenders off here keeps the answer valid
        //    when it is used. Taken before `alloc_lock`, the same order
        //    `mark_appendable` uses on the appender's side.
        self.append_lock.lockUncancelable(self.io);
        defer self.append_lock.unlock(self.io);
        self.generation = wm.generation;
        self.loaded = wm;
        // The free lists and the unpublished set are allocator state, so the
        // rotation below takes the same lock every allocation does.
        self.alloc_lock.lockUncancelable(self.io);
        defer self.alloc_lock.unlock(self.io);
        self.stable_pages = self.alloc_tail;
        self.protect_image();
        self.punch_free(self.free_hold.items);
        try self.free_ready.appendSlice(self.gpa, self.free_hold.items);
        self.free_hold.clearRetainingCapacity();
        try self.free_hold.appendSlice(self.gpa, self.free_pending.items);
        self.free_pending.clearRetainingCapacity();
        self.coalesce_free_ready();
        // Every page handed out so far is now part of the published image, so
        // none may be written in place until it is allocated again.
        self.unpublished.setRangeValue(.{ .start = 0, .end = self.mapped_pages }, false);
    }

    // -- free list ----------------------------------------------------------

    /// Hand the blocks of extents entering `free_ready` back to the file system.
    ///
    /// Safe from this point on and not before: neither the image just published
    /// nor its fallback references them, which is what makes them reusable, and
    /// a hole reads as zeros where reuse would overwrite anyway. Without this a
    /// dropped database kept its whole size on disk for the life of the file.
    ///
    /// Copy-on-write file systems only (`prealloc.copy_on_write_fs`). On other
    /// file systems a page refilled into a hole needs a fresh block that
    /// `back_with_blocks` already counted as promised, so a full disk would be
    /// SIGBUS again. On copy-on-write file systems every rewrite allocates a new
    /// block anyway, so punching adds no risk.
    fn punch_free(self: *Pager, extents: []const Extent) void {
        if (backing != .mmap or builtin.os.tag != .linux or track_dirty) return;
        if (extents.len == 0 or !prealloc.copy_on_write_fs(self.file)) return;
        const linux = std.os.linux;
        const punch_hole_keep_size = 0x02 | 0x01; // FALLOC_FL_PUNCH_HOLE | KEEP_SIZE
        for (extents) |e| {
            _ = linux.fallocate(
                self.file.handle,
                punch_hole_keep_size,
                @intCast(@as(u64, e.first) << page_shift),
                @intCast(@as(u64, e.pages) << page_shift),
            );
        }
    }

    /// Give back a run of pages. They become reusable two generations later
    /// (see the field comment on `free_ready`).
    ///
    /// Under the allocation lock, like every other free-list mutation. It used
    /// to run without it, and the hot caller is `page_mut_cow`, which runs under
    /// a collection lock: two collections doing copy-on-write concurrently
    /// appended to the same list while `publish` rotated all three lists. No
    /// caller already holds the lock (`page_mut_cow` takes it inside
    /// `alloc_pages` and has released it by here), so this cannot recurse.
    pub fn free_pages(self: *Pager, first: u32, pages: u32) !void {
        if (pages == 0) return;
        self.alloc_lock.lockUncancelable(self.io);
        defer self.alloc_lock.unlock(self.io);
        try self.free_pending.append(self.gpa, .{ .first = first, .pages = pages });
    }

    /// Only the disposable Engine owner may use this: no durable root has ever
    /// referenced these pages. Ordinary publication keeps its two-generation delay.
    pub fn recycle_disposable(self: *Pager, force: bool) !bool {
        self.alloc_lock.lockUncancelable(self.io);
        defer self.alloc_lock.unlock(self.io);
        if (self.generation != 0 or self.loaded.generation != 0 or self.loaded.seq != 0 or
            self.stable_pages != 0 or self.free_hold.items.len != 0)
        {
            return error.PublishedPager;
        }
        var pages: u64 = 0;
        for (self.free_pending.items) |extent| pages += extent.pages;
        // Amortize free-list sorting instead of sorting all earlier holes for
        // every small outcome. This does not bound fragmented live slab space.
        const minimum_pages = 32 * 1024 * 1024 / page_size;
        if (pages == 0 or (!force and pages < minimum_pages)) return false;
        try self.free_ready.ensureUnusedCapacity(self.gpa, self.free_pending.items.len);
        self.free_ready.appendSliceAssumeCapacity(self.free_pending.items);
        self.free_pending.clearRetainingCapacity();
        self.coalesce_free_ready();
        return true;
    }

    /// Whether any page of `[first, first+pages)` has been handed to the free
    /// list. A consumer that still claims one is claiming a page the pager will
    /// give to another consumer, and the symptom is a silently overwritten
    /// document, not a failure. This detects that, and is why the free lists
    /// are readable from outside.
    ///
    /// Walks three lists, so it is for assertions in test and Debug builds.
    pub fn owns_freed(self: *Pager, first: u32, pages: u32) bool {
        self.alloc_lock.lockUncancelable(self.io);
        defer self.alloc_lock.unlock(self.io);
        for ([_][]const Extent{
            self.free_pending.items,
            self.free_hold.items,
            self.free_ready.items,
        }) |list| {
            for (list) |e| {
                if (first < e.first + e.pages and e.first < first + pages) return true;
            }
        }
        return false;
    }

    /// Pages available for immediate reuse.
    pub fn free_ready_pages(self: *const Pager) u32 {
        var n: u32 = 0;
        for (self.free_ready.items) |e| n += e.pages;
        return n;
    }

    fn write_freelist(self: *Pager) !struct { first: u32, len: u64, pages: u32 } {
        // Size from an upper bound, then count the entries written.
        //
        // The allocation below takes its pages off this same list, and an exact
        // fit removes the entry it took (`take_free`). A count captured before
        // it claims one entry more than the loop writes: the hash lands eight
        // bytes short of where `read_freelist` looks for it, and the whole list
        // is dropped as corrupt on the next open. The stream is one page and a
        // one-page run is the most common entry, so this is the usual case.
        //
        // `take_free` never adds an entry, so the bound holds and one
        // allocation is enough.
        //
        // Under `alloc_lock` throughout, allocation included. Reading the three
        // lists needs the lock as much as appending does: a concurrent
        // `free_pages` (copy-on-write in some collection, which a checkpoint
        // does not exclude) grows `free_pending` while the loop below walks it,
        // and a reallocating growth leaves the loop on freed memory. A free that
        // arrives after this point waits for the next generation's list; the
        // page stays allocated one generation longer, which is safe.
        self.alloc_lock.lockUncancelable(self.io);
        defer self.alloc_lock.unlock(self.io);
        const bound = self.free_ready.items.len + self.free_hold.items.len + self.free_pending.items.len;
        const pages: u32 = pages_for(8 + bound * 8 + 8);
        var hold: Reservation = .{};
        try self.reserve_pages_locked(&hold, pages);
        const first = self.alloc_assume_reserved_locked(&hold, pages);
        const buf = self.bytes_mut(@as(u64, first) << page_shift, @as(usize, pages) << page_shift);
        @memset(buf, 0);
        var at: usize = 8;
        for ([_][]const Extent{
            self.free_ready.items,
            self.free_hold.items,
            self.free_pending.items,
        }) |list| {
            for (list) |e| {
                std.mem.writeInt(u32, buf[at..][0..4], e.first, .little);
                std.mem.writeInt(u32, buf[at + 4 ..][0..4], e.pages, .little);
                at += 8;
            }
        }
        const count = (at - 8) / 8;
        assert_msg(
            count == bound or count + 1 == bound,
            "the free list changed size while it was being written",
        );
        std.mem.writeInt(u64, buf[0..8], count, .little);
        std.mem.writeInt(u64, buf[at..][0..8], header_hash(buf[0..at]), .little);
        // `pages`, not `pages_for(len)`: the allocation was sized from the
        // bound, and the whole run must be freed when this generation is no
        // longer referenced.
        return .{ .first = first, .len = @as(u64, at) + 8, .pages = pages };
    }

    /// Load the free list a watermark points at. A damaged one is dropped with a
    /// warning instead of refused: losing it wastes space, refusing to open
    /// loses the database.
    fn read_freelist(self: *Pager, wm: Watermark) !void {
        if (wm.freelist_len == 0 or wm.freelist_page == 0) return;
        if (wm.freelist_page >= self.mapped_pages) return;
        const buf = self.bytes(@as(u64, wm.freelist_page) << page_shift, @intCast(wm.freelist_len));
        const count = std.mem.readInt(u64, buf[0..8], .little);
        const want_len = 8 + count * 8 + 8;
        if (want_len != wm.freelist_len) return;
        const at: usize = @intCast(8 + count * 8);
        if (header_hash(buf[0..at]) != std.mem.readInt(u64, buf[at..][0..8], .little)) {
            std.log.warn("data file free list is corrupt; its pages stay in use", .{});
            return;
        }
        // Everything the previous generations freed is reusable now: this open
        // is a new generation, and nothing freed before it is referenced.
        var i: usize = 0;
        while (i < count) : (i += 1) {
            const o = 8 + i * 8;
            try self.free_ready.append(self.gpa, .{
                .first = std.mem.readInt(u32, buf[o..][0..4], .little),
                .pages = std.mem.readInt(u32, buf[o + 4 ..][0..4], .little),
            });
        }
    }

    // -- header -------------------------------------------------------------

    /// Write the file's identifying header and flush it to the file immediately.
    ///
    /// The flush is required. Before it existed, this was the one place the two
    /// backings differed. Under `.mmap` a store into a MAP_SHARED page is
    /// visible to any later reader of the file (same page cache), so the header
    /// was readable as soon as it was written, without `msync`. Under `.buffer`
    /// an unflushed page exists only on the heap.
    ///
    /// That case is easy to reach. A database created and lost before its first
    /// checkpoint (no publish, so `sync` never ran) came back with a zeroed
    /// header and `error.InvalidDataFile`, which ground rule 4 forbids: the
    /// database must always open. Everything else written before a publish may
    /// be lost, because with no watermark the log holds everything and replay
    /// rebuilds the slab and the trees from it. The header is the exception: it
    /// makes the file readable at all, and the log cannot reconstruct it.
    ///
    /// One page, once, when the file is created.
    fn write_header(self: *Pager) !void {
        const h = self.page_mut(page_header);
        @memset(h, 0);
        std.mem.writeInt(u32, h[0..4], magic, .little);
        h[4] = format_version;
        h[5] = page_shift;
        std.mem.writeInt(u128, h[8..24], self.uuid, .little);
        std.mem.writeInt(u64, h[24..32], header_hash(h[0..header_hashed_len]), .little);
        try self.flush_range(0, page_size);
    }

    fn read_header(self: *Pager) !void {
        const h = self.page(page_header);
        if (std.mem.readInt(u32, h[0..4], .little) != magic) return Error.InvalidDataFile;
        if (h[4] != format_version) return Error.InvalidDataFile;
        if (h[5] != page_shift) return Error.InvalidDataFile;
        const want = std.mem.readInt(u64, h[24..32], .little);
        if (header_hash(h[0..header_hashed_len]) != want) return Error.InvalidDataFile;
        const file_uuid = std.mem.readInt(u128, h[8..24], .little);
        if (self.uuid == 0) {
            self.uuid = file_uuid;
        } else if (file_uuid != self.uuid) {
            return Error.DatabaseMismatch;
        }
    }
};

fn header_hash(b: []const u8) u64 {
    return std.hash.XxHash3.hash(0, b);
}

/// Reserve address space without committing memory: PROT_NONE, anonymous and
/// NORESERVE is one VMA and zero pages, and is not charged even under strict
/// overcommit. Nothing is mapped to the file yet, so nothing here can fault.
///
/// Under `.buffer` there is no reserving without committing, so this commits:
/// one zeroed allocation, which is what a fresh anonymous mapping reads as.
///
/// Halves the size on refusal instead of failing, so a container with a tight
/// address-space limit still opens with a smaller ceiling. `grow_to` reports
/// DatabaseTooLarge if that ceiling is reached. The floor is capped at the
/// request instead of a fixed 1 GiB: under `.buffer` the request may be well
/// under 1 GiB, and halving from 256 MiB down to 1 GiB never terminates.
fn reserve_address_space(gpa: std.mem.Allocator, want: usize) ![]align(map_align) u8 {
    const floor = @min(@as(usize, 1) << 30, std.mem.alignForward(usize, want, map_align));
    var len = std.mem.alignForward(usize, want, map_align);
    while (true) {
        if (reserve_once(gpa, len)) |m| {
            return m;
        } else |err| {
            if (len <= floor) return err;
            len /= 2;
        }
    }
}

fn reserve_once(gpa: std.mem.Allocator, len: usize) ![]align(map_align) u8 {
    switch (backing) {
        .mmap => return std.posix.mmap(
            null,
            len,
            .{}, // PROT_NONE
            .{ .TYPE = .PRIVATE, .ANONYMOUS = true, .NORESERVE = true },
            -1,
            0,
        ),
        .buffer => {
            const buf = try gpa.alignedAlloc(u8, comptime .fromByteUnits(map_align), len);
            @memset(buf, 0);
            return buf;
        },
    }
}

fn release_address_space(gpa: std.mem.Allocator, reserve: []align(map_align) u8) void {
    switch (backing) {
        .mmap => std.posix.munmap(reserve),
        .buffer => gpa.free(reserve),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

/// A pager over a temp file, with a reservation small enough that the growth
/// ceiling is reachable in a test.
const TmpPager = struct {
    tmp: std.testing.TmpDir,
    path: []u8,
    /// Optional so a test can close it early. Several tests break the file on
    /// purpose and should not have to reopen it just for teardown.
    pager: ?Pager,

    fn init(io: std.Io, reserve_bytes: usize) !TmpPager {
        const tmp = std.testing.tmpDir(.{});
        const path = try std.fmt.allocPrint(
            testing.allocator,
            ".zig-cache/tmp/{s}/data",
            .{tmp.sub_path},
        );
        return .{
            .tmp = tmp,
            .path = path,
            .pager = try Pager.open(testing.allocator, io, path, .{ .uuid = 7, .reserve_bytes = reserve_bytes }),
        };
    }

    fn deinit(self: *TmpPager) void {
        if (self.pager) |*p| p.deinit();
        self.pager = null;
        self.tmp.cleanup();
        testing.allocator.free(self.path);
    }

    fn close(self: *TmpPager) void {
        if (self.pager) |*p| p.deinit();
        self.pager = null;
    }

    fn pg(self: *TmpPager) *Pager {
        return &self.pager.?;
    }
};

test "pages survive growth and the mapping base never moves" {
    // The fixed reservation exists so a pointer handed out before a growth is
    // still valid after it. The ArrayList-backed arena it replaced could not
    // promise that, and the workarounds (copying promoted keys into a scratch
    // buffer) exist only because of it.
    //
    // Mutation check: make grow_to munmap and re-map the whole prefix at a
    // kernel-chosen address and the base assertion goes red.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 256 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    const base = @intFromPtr(pg.reserve.ptr);
    const first = try pg.alloc_pages(1);
    const first_ptr = pg.page_mut(first);
    @memset(first_ptr, 0xAB);

    // Grow well past several chunk boundaries.
    var written: std.ArrayListUnmanaged(u32) = .empty;
    defer written.deinit(testing.allocator);
    for (0..6000) |i| {
        const p = try pg.alloc_pages(1);
        const bytes = pg.page_mut(p);
        @memset(bytes, @truncate(i));
        try written.append(testing.allocator, p);
    }

    try testing.expectEqual(base, @intFromPtr(pg.reserve.ptr));
    // The pointer taken before all that growth still addresses its page.
    for (first_ptr) |b| try testing.expectEqual(@as(u8, 0xAB), b);
    for (written.items, 0..) |p, i| {
        const want: u8 = @truncate(i);
        try testing.expectEqual(want, pg.page(p)[0]);
        try testing.expectEqual(want, pg.page(p)[page_size - 1]);
    }
}

test "the file is extended before any page in the range is reachable" {
    // Write-then-extend, asserted as an ordering instead of by provoking the
    // failure. A store past end-of-file is SIGBUS, which cannot be caught
    // in-process, so the test checks that the file always covers everything
    // mapped and everything allocated is always mapped.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 256 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    for (0..40) |_| {
        _ = try pg.alloc_pages(97); // not a chunk divisor, so growth is ragged
        try testing.expect(pg.alloc_tail <= pg.mapped_pages);
        try testing.expect(pg.mapped_pages <= pg.file_pages);
        const on_disk = try pg.file.length(io);
        try testing.expect(on_disk >= @as(u64, pg.mapped_pages) << page_shift);
    }
}

/// Disk blocks allocated to `file`, in bytes, as the kernel counts them. This is
/// the number `du` prints, and the only way to tell a hole from a backed page.
/// `ls -l` and `file.length` cannot: both count the hole.
fn allocated_bytes(file: std.Io.File) !u64 {
    var stx: std.os.linux.Statx = undefined;
    const empty_path = 0x1000; // AT_EMPTY_PATH: stat the descriptor itself
    const rc = std.os.linux.statx(file.handle, "", empty_path, .{ .BLOCKS = true }, &stx);
    try testing.expectEqual(std.os.linux.E.SUCCESS, std.os.linux.errno(rc));
    return stx.blocks * 512;
}

test "a reservation is backed by disk blocks, not left as a hole" {
    // Asserts the property that prevents the full-disk crash: a page the pager
    // has promised has a block behind it before anything stores into it. A hole
    // is filled when its page is first dirtied, and a fill that finds the volume
    // full is SIGBUS in the middle of a memcpy, which cannot be caught. The
    // end-to-end gate (tests/e2e/diskfull.js) provokes the real failure; this is
    // the part a unit test can check without a special volume.
    //
    // Mutation check: make `prealloc.back_range` return at once and the allocated size
    // stays at a few pages while the file is 8 MiB long, so this goes red.
    if (builtin.os.tag != .linux or backing != .mmap) return error.SkipZigTest;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 256 << 20);
    defer tp.deinit();
    const pg = tp.pg();
    // Not claimed there on purpose (`prealloc.copy_on_write_fs`).
    if (prealloc.copy_on_write_fs(pg.file)) return error.SkipZigTest;

    // Even the header and the watermark slots have blocks: `write_header` stored
    // into page 0 before any reservation existed.
    try testing.expect(try allocated_bytes(pg.file) >= @as(u64, page_first_data) * page_size);

    var hold: Reservation = .{};
    try pg.reserve_pages(&hold, 3000);
    defer pg.release_reservation(&hold);
    const promised: u64 = @as(u64, pg.alloc_tail + pg.reserved_pages) * page_size;
    try testing.expect(try allocated_bytes(pg.file) >= promised);
    // The file is longer than what was claimed. The two are kept apart because
    // length is free and blocks are not.
    try testing.expect(pg.blocks_pages >= pg.alloc_tail + pg.reserved_pages);
    try testing.expect(pg.blocks_pages <= pg.file_pages);
}

test "a reopened file is backed again from the first reservation" {
    // `blocks_pages` is not persisted, and trusting an unpersisted value would be
    // a bug: the unwritten end of a slab extent is a hole in a file that was
    // healthy when it was closed. So an open starts from zero and the first
    // reservation claims everything below the tail, which costs the file system
    // one pass over extents it already has.
    if (builtin.os.tag != .linux or backing != .mmap) return error.SkipZigTest;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 256 << 20);
    defer tp.deinit();
    if (prealloc.copy_on_write_fs(tp.pg().file)) return error.SkipZigTest;
    {
        const pg = tp.pg();
        var hold: Reservation = .{};
        try pg.reserve_pages(&hold, 500);
        pg.release_reservation(&hold);
    }
    tp.close();
    tp.pager = try Pager.open(testing.allocator, io, tp.path, .{ .uuid = 7, .reserve_bytes = 256 << 20 });
    const pg = tp.pg();
    try testing.expectEqual(@as(u32, 0), pg.blocks_pages);

    var hold: Reservation = .{};
    try pg.reserve_pages(&hold, 10);
    defer pg.release_reservation(&hold);
    try testing.expect(pg.blocks_pages >= pg.alloc_tail + pg.reserved_pages);
    try testing.expect(try allocated_bytes(pg.file) >= @as(u64, pg.alloc_tail + pg.reserved_pages) * page_size);
}

test "two consumers reserving before one commit both keep their promise" {
    // Why the reservation is a count, not a tail mark. An upsert reserves tree
    // pages for every index and slab room for the document, all before the log
    // append, and both allocations happen after it. With a tail mark the second
    // reserver overwrote the first one's promise and the first one's allocation
    // then asserted. The assertion in alloc_node found this on a 512 MB load.
    //
    // Mutation check: make reserve_pages assign `alloc_tail + n` instead of
    // accumulating, and this goes red.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 256 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    // Consumer A reserves a few pages, then consumer B reserves a large extent
    // and takes it, in the order upsert uses.
    var a: Reservation = .{};
    var b: Reservation = .{};
    try pg.reserve_pages(&a, 8);
    try pg.reserve_pages(&b, 2048);
    const b_first = pg.alloc_pages_assume_reserved(&b, 2048);
    // A's promise must survive B's reservation and B's allocation.
    const a_first = pg.alloc_pages_assume_reserved(&a, 8);
    try testing.expect(a_first >= b_first + 2048);
    try testing.expectEqual(@as(u32, 0), pg.reserved_pages);
}

test "one consumer's release leaves another's promise intact" {
    // Mutation check: make `release_reservation` zero `self.reserved_pages`
    // (what it did when the promise was a single counter on the pager) and the
    // allocation below goes red on `overran the pager's total promise`.
    //
    // This happened: two upserts on different collections hold different
    // collection locks and run at the same time, so the first to publish
    // released the second's promise. It aborted the server reliably at four
    // concurrent clients (PLAN risk 3).
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 256 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    var writer_a: Reservation = .{};
    var writer_b: Reservation = .{};
    try pg.reserve_pages(&writer_a, 16);
    try pg.reserve_pages(&writer_b, 16);

    // A finishes its write and drops what it did not use.
    _ = pg.alloc_pages_assume_reserved(&writer_a, 4);
    pg.release_reservation(&writer_a);
    try testing.expectEqual(@as(u32, 0), writer_a.pages);

    // B's promise is untouched, and still claimable in full.
    try testing.expectEqual(@as(u32, 16), writer_b.pages);
    try testing.expectEqual(@as(u32, 16), pg.reserved_pages);
    for (0..16) |_| _ = pg.alloc_pages_assume_reserved(&writer_b, 1);
    try testing.expectEqual(@as(u32, 0), pg.reserved_pages);
}

test "a reservation makes the following allocation infallible" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 256 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    var hold: Reservation = .{};
    try pg.reserve_pages(&hold, 64);
    const before = pg.alloc_tail;
    // Exactly the promised amount, one page at a time.
    for (0..64) |_| _ = pg.alloc_pages_assume_reserved(&hold, 1);
    try testing.expectEqual(before + 64, pg.alloc_tail);
}

test "growth past the reservation is an error, not a crash" {
    // A bounded reservation must fail cleanly at its ceiling: this is the path
    // a container with a tight address-space limit takes.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 1 << 30);
    defer tp.deinit();
    const pg = tp.pg();

    const capacity: u32 = @intCast(pg.reserve.len / page_size);
    try testing.expectError(Error.DatabaseTooLarge, pg.alloc_pages(capacity + 1));
    // And the pager is still usable afterwards.
    const p = try pg.alloc_pages(1);
    @memset(pg.page_mut(p), 1);
}

test "header round-trips and rejects a foreign database" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();

    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    try testing.expect(tp.pg().fresh);
    const p = try tp.pg().alloc_pages(3);
    @memset(tp.pg().page_mut(p), 0x5A);
    try tp.pg().sync();
    const path = try testing.allocator.dupe(u8, tp.path);
    defer testing.allocator.free(path);
    tp.close();

    // Reopening finds the same header and is not fresh.
    var again = try Pager.open(testing.allocator, io, path, .{ .uuid = 7, .reserve_bytes = 64 << 20 });
    try testing.expect(!again.fresh);
    try testing.expectEqual(@as(u128, 7), again.uuid);
    try testing.expectEqual(@as(u8, 0x5A), again.page(p)[0]);
    again.deinit();

    // A different uuid is a different database; pairing them would silently
    // replay one database's log onto another's checkpoint.
    // Mutation check: drop the uuid comparison in read_header and this passes.
    try testing.expectError(
        Error.DatabaseMismatch,
        Pager.open(testing.allocator, io, path, .{ .uuid = 8, .reserve_bytes = 64 << 20 }),
    );
}

test "a corrupt header is rejected rather than misread" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();

    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    const path = try testing.allocator.dupe(u8, tp.path);
    defer testing.allocator.free(path);
    try tp.pg().sync();
    tp.close();

    // Flip a byte inside the hashed region.
    {
        var f = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
        defer f.close(io);
        var b: [1]u8 = undefined;
        _ = try f.readPositionalAll(io, &b, 6);
        b[0] ^= 0xFF;
        try f.writePositionalAll(io, &b, 6);
    }
    // Mutation check: drop the hash comparison in read_header and this passes.
    // An unchecked header is dangerous because it describes where every
    // structure in the file lives.
    try testing.expectError(
        Error.InvalidDataFile,
        Pager.open(testing.allocator, io, path, .{ .uuid = 7, .reserve_bytes = 64 << 20 }),
    );
}

/// Reopen the same file, so a test can check what survived a publish.
fn reopen(io: std.Io, path: []const u8) !Pager {
    return Pager.open(testing.allocator, io, path, .{ .uuid = 7, .reserve_bytes = 64 << 20 });
}

test "a published watermark is what the next open loads" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();

    const p = try tp.pg().alloc_pages(4);
    @memset(tp.pg().page_mut(p), 0xC3);
    try tp.pg().publish(.{ .seq = 4242, .catalog_page = p, .catalog_len = 99, .live_docs = 7 });
    // After publish, not before: publish allocates the free list's own pages,
    // and the watermark must cover them.
    const tail_at_publish = tp.pg().alloc_tail;
    tp.close();

    var again = try reopen(io, tp.path);
    defer again.deinit();
    try testing.expect(!again.fresh);
    try testing.expectEqual(@as(u64, 1), again.loaded.generation);
    try testing.expectEqual(@as(u64, 4242), again.loaded.seq);
    try testing.expectEqual(p, again.loaded.catalog_page);
    try testing.expectEqual(@as(u64, 99), again.loaded.catalog_len);
    try testing.expectEqual(@as(u64, 7), again.loaded.live_docs);
    try testing.expectEqual(tail_at_publish, again.alloc_tail);
    // Everything the image references is off limits to writes.
    try testing.expectEqual(tail_at_publish, again.stable_pages);
    try testing.expectEqual(@as(u8, 0xC3), again.page(p)[0]);
}

test "slots alternate by generation, so a torn write leaves the older one" {
    // Writing each new generation over the only copy of the previous one risks
    // having neither valid after a crash. Alternating makes a torn slot
    // survivable, so both parts are asserted: the parity, and that corrupting
    // the newer slot falls back instead of failing.
    //
    // Mutation checks: always write slot A, and the fallback finds nothing;
    // compare generations before validating the hash, and the torn slot wins.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();

    // Three generations: A, B, A.
    try tp.pg().publish(.{ .seq = 10 });
    try tp.pg().publish(.{ .seq = 20 });
    try tp.pg().publish(.{ .seq = 30 });
    try testing.expectEqual(@as(u64, 3), tp.pg().generation);
    // Generation 3 is odd, so slot A. Generation 2 must still be in slot B.
    const a_gen = std.mem.readInt(u64, tp.pg().page(page_watermark_a)[0..8], .little);
    const b_gen = std.mem.readInt(u64, tp.pg().page(page_watermark_b)[0..8], .little);
    try testing.expectEqual(@as(u64, 3), a_gen);
    try testing.expectEqual(@as(u64, 2), b_gen);
    tp.close();

    // Tear the newer slot: the open must fall back to generation 2, without
    // failing and without trusting the garbage.
    {
        var f = try std.Io.Dir.cwd().openFile(io, tp.path, .{ .mode = .read_write });
        defer f.close(io);
        var junk: [64]u8 = undefined;
        @memset(&junk, 0xFF);
        try f.writePositionalAll(io, &junk, page_size);
    }
    var again = try reopen(io, tp.path);
    defer again.deinit();
    try testing.expectEqual(@as(u64, 2), again.loaded.generation);
    try testing.expectEqual(@as(u64, 20), again.loaded.seq);
}

test "both slots unreadable is refused, not opened as empty" {
    // Once the log is truncated, opening "with no checkpoint" gives a database
    // holding only the newest writes, and its next checkpoints overwrite the
    // image that held the rest. Refusing the open keeps the file for repair.
    //
    // Mutation check: fall through to a full replay instead and the open below
    // succeeds.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    try tp.pg().publish(.{ .seq = 5 });
    try tp.pg().publish(.{ .seq = 6 });
    tp.close();

    {
        var f = try std.Io.Dir.cwd().openFile(io, tp.path, .{ .mode = .read_write });
        defer f.close(io);
        var junk: [page_size * 2]u8 = undefined;
        @memset(&junk, 0xA5);
        try f.writePositionalAll(io, &junk, page_size);
    }
    try testing.expectError(error.DamagedWatermark, reopen(io, tp.path));
}

test "a torn first checkpoint opens as never checkpointed" {
    // A tear keeps any subset of the slot's sectors. Only sector 0 may differ from
    // zero, so every tear is the whole slot or none of it, and none of it is a
    // database that never checkpointed. The first-sector case is checked directly.
    //
    // Mutation check: put the hash back at the end of the page and the slot keeps
    // bytes past sector 0, so this goes red.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    try tp.pg().publish(.{ .seq = 5 });
    for (tp.pg().page(page_watermark_a)[512..]) |byte| try testing.expectEqual(0, byte);
    tp.close();

    {
        var f = try std.Io.Dir.cwd().openFile(io, tp.path, .{ .mode = .read_write });
        defer f.close(io);
        const zero: [512]u8 = @splat(0);
        try f.writePositionalAll(io, &zero, page_size); // sector 0 of slot A lost
    }
    var again = try reopen(io, tp.path);
    defer again.deinit();
    try testing.expectEqual(@as(u64, 0), again.generation);
}

test "a hash-valid but impossible slot is refused" {
    // A slot that validates is trusted, so it must be checked for valid values
    // as well as integrity: a generation of 0 or an alloc_tail below the first
    // data page would be believed and would describe a file that does not exist.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    try tp.pg().publish(.{ .seq = 11 });
    tp.close();

    {
        var f = try std.Io.Dir.cwd().openFile(io, tp.path, .{ .mode = .read_write });
        defer f.close(io);
        var b: [page_size]u8 = undefined;
        _ = try f.readPositionalAll(io, &b, page_size); // slot A holds gen 1
        // alloc_tail = 1, below page_first_data, and re-hash so it validates.
        std.mem.writeInt(u64, b[16..24], 1, .little);
        std.mem.writeInt(u64, b[wm_hashed_len..][0..8], header_hash(b[0..wm_hashed_len]), .little);
        try f.writePositionalAll(io, &b, page_size);
    }
    // Refused: the only checkpoint is invalid, which is damage, not a database
    // that never checkpointed.
    try testing.expectError(error.DamagedWatermark, reopen(io, tp.path));
}

test "freed pages are withheld for two generations and survive a reopen" {
    // The delay keeps generation N-1 usable as a fallback image: its pages must
    // still be allocated while N is current.
    //
    // Mutation check: move free_pending straight into free_ready at publish and
    // the withholding assertions go red.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();

    const victim = try tp.pg().alloc_pages(2);
    @memset(tp.pg().page_mut(victim), 0x11);
    try tp.pg().publish(.{ .seq = 1 });

    try tp.pg().free_pages(victim, 2);
    try testing.expectEqual(@as(u32, 0), tp.pg().free_ready_pages());

    try tp.pg().publish(.{ .seq = 2 }); // pending -> hold
    try testing.expectEqual(@as(u32, 0), tp.pg().free_ready_pages());
    // Still intact, because generation 1 references it.
    try testing.expectEqual(@as(u8, 0x11), tp.pg().page(victim)[0]);

    try tp.pg().publish(.{ .seq = 3 }); // hold -> ready
    try testing.expectEqual(@as(u32, 2), tp.pg().free_ready_pages());
    tp.close();

    // And the list itself is durable.
    var again = try reopen(io, tp.path);
    defer again.deinit();
    try testing.expectEqual(@as(u32, 2), again.free_ready_pages());
}

test "the persisted free list survives allocating its own pages" {
    // `write_freelist` allocates the pages it writes into, and that allocation
    // goes through `take_free` like any other. An exact fit removes the entry,
    // so a count captured beforehand describes one entry more than the loop
    // writes, the hash lands short of where the reader looks, and the whole list
    // is dropped as corrupt on the next open.
    //
    // The stream is one page and a one-page run is the most common entry, so
    // this is the usual case. The two-generation test above misses it because
    // its free run is two pages and the stream asks for one: shrinking an entry
    // keeps the count right; only removing it does not.
    //
    // Mutation check: compute `count` before `alloc_pages` again and the reopen
    // assertion goes red with "data file free list is corrupt".
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();

    // Five pages, of which three are freed one at a time with a gap between
    // each. Adjacent runs would be coalesced into one, and the list would be
    // too short for a lost entry to show.
    const base = try tp.pg().alloc_pages(5);
    try tp.pg().publish(.{ .seq = 1 });
    try tp.pg().free_pages(base, 1);
    try tp.pg().free_pages(base + 2, 1);
    try tp.pg().free_pages(base + 4, 1);

    try tp.pg().publish(.{ .seq = 2 }); // pending -> hold
    try tp.pg().publish(.{ .seq = 3 }); // hold -> ready
    try testing.expectEqual(@as(u32, 3), tp.pg().free_ready_pages());

    // This publish triggers the bug: the free list is non-empty and holds a run
    // of exactly the one page the stream needs.
    try tp.pg().publish(.{ .seq = 4 });
    // Not a fixed number: a publish also recycles the streams of the generation
    // two back, so the list holds the three frees above, minus what the stream
    // allocations took, plus what they gave back. The test checks that a reopen
    // agrees with that value.
    const ready_before = tp.pg().free_ready_pages();
    try testing.expect(ready_before > 0);
    tp.close();

    var again = try reopen(io, tp.path);
    defer again.deinit();
    try testing.expectEqual(ready_before, again.free_ready_pages());
}

test "the watermark is never published before the pages it describes" {
    // The design depends on this ordering: every page a watermark describes is
    // durable before the watermark. Reversed, a crash in between leaves a
    // watermark pointing at pages that were never written, with the log already
    // truncated below it.
    //
    // A kill -9 cannot produce that state (the page cache survives the
    // process), so this simulates the lost writeback using the pager's record of
    // which pages were dirtied since the last sync. That is the only way to make
    // the ordering mutation-checkable. Without it, the mutation "delete the sync
    // before the watermark" leaves every other test in this file green.
    //
    // Mutation checks: publish syncs twice before the watermark (data pages,
    // then the free list), so removing either call alone is harmless and
    // correctly leaves this green. It catches removing both, or moving them
    // after the watermark write. The invariant is "at least one full sync
    // between the last data write and the watermark", not a particular call.
    const gpa = testing.allocator;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();

    // A page the checkpoint will reference, written and then published.
    const cat = try tp.pg().alloc_pages(2);
    @memset(tp.pg().page_mut(cat), 0x77);
    @memset(tp.pg().page_mut(cat + 1), 0x77);
    try tp.pg().publish(.{ .seq = 900, .catalog_page = cat, .catalog_len = 2 * page_size });

    // After a correct publish the only page still pending is the watermark slot,
    // which its own msync made durable. Everything else the watermark references
    // was flushed first, so discarding everything still pending except that slot
    // must leave a loadable image.
    const pending = try tp.pg().dirty_pages(gpa);
    defer gpa.free(pending);
    const slot: u32 = if (tp.pg().generation & 1 == 1) page_watermark_a else page_watermark_b;
    var lost: std.ArrayListUnmanaged(u32) = .empty;
    defer lost.deinit(gpa);
    for (pending) |pg_no| if (pg_no != slot) try lost.append(gpa, pg_no);
    tp.close();
    try Pager.simulate_lost_writeback(gpa, io, tp.path, lost.items);

    var again = try reopen(io, tp.path);
    defer again.deinit();
    try testing.expectEqual(@as(u64, 1), again.loaded.generation);
    try testing.expectEqual(@as(u64, 900), again.loaded.seq);
    try testing.expectEqual(cat, again.loaded.catalog_page);
    // The referenced page survived, because publish synced it first.
    for (again.page(cat)) |byte| try testing.expectEqual(@as(u8, 0x77), byte);
    for (again.page(cat + 1)) |byte| try testing.expectEqual(@as(u8, 0x77), byte);
}

test "copy-on-write leaves the published image byte-identical" {
    // The most important property in this milestone. Recovery is
    // `image + replay(seq > watermark)`, which is correct only because no page
    // the image references is changed after it is published. The rest of
    // the crash-recovery design follows from this.
    //
    // Mutation checks: make page_mut_cow return the page without copying, or
    // without updating the slot, and the snapshot comparison goes red. Remove
    // the stable-mark assert in page_mut and this still passes: that assert guards
    // callers that bypass COW entirely, and its own test is "a direct write
    // inside the image is refused" below.
    const gpa = testing.allocator;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 256 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    // Build an image of distinguishable pages, each owned by a slot, and
    // publish it.
    var slots: [64]u32 = undefined;
    for (&slots, 0..) |*slot, i| {
        slot.* = try pg.alloc_pages(1);
        @memset(pg.page_mut(slot.*), @truncate(i + 1));
    }
    try pg.publish(.{ .seq = 1 });

    // Snapshot every byte the image covers.
    const snapshot = try gpa.alloc(u8, @intCast(pg.stable_bytes()));
    defer gpa.free(snapshot);
    @memcpy(snapshot, pg.reserve[0..snapshot.len]);

    // Now rewrite every one of those pages through COW.
    for (&slots, 0..) |*slot, i| {
        const before = slot.*;
        const p = try pg.page_mut_cow(slot);
        @memset(p, @truncate(0x80 + i));
        // The page moved out of the image, and the slot followed it.
        try testing.expect(slot.* != before);
        try testing.expect(slot.* >= pg.stable_pages);
    }

    // The published image is untouched, byte for byte.
    try testing.expectEqualSlices(u8, snapshot, pg.reserve[0..snapshot.len]);
    // And the new contents are readable through the updated slots.
    for (slots, 0..) |slot, i| {
        const want: u8 = @truncate(0x80 + i);
        try testing.expectEqual(want, pg.page(slot)[0]);
    }
}

test "a page already above the mark is written in place, not copied" {
    // COW must not copy without need: a page allocated since the last publish
    // is not part of any image, so writing it in place is safe. Getting this
    // wrong would double the file on every write.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    try pg.publish(.{ .seq = 1 });
    var slot = try pg.alloc_pages(1); // fresh, above the mark
    const before = slot;
    for (0..10) |_| {
        const p = try pg.page_mut_cow(&slot);
        @memset(p, 0x42);
    }
    try testing.expectEqual(before, slot);
}

test "a recycled page is written in place rather than copied again" {
    // Mutation check: put `slot.* >= self.stable_pages` back in `page_mut_cow`
    // in place of `is_unpublished`. Red: a recycled page has a low page number
    // and would be copied and freed again, so nothing is reused. The churn gate
    // measured exactly this: a data file growing linearly without bound, at
    // 7.2x live data and still climbing when the run was stopped.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    // Free a page and publish until it is reusable.
    const doomed = try pg.alloc_pages(1);
    @memset(pg.page_mut(doomed), 0xAA);
    try pg.publish(.{ .seq = 1 });
    try pg.free_pages(doomed, 1);
    try pg.publish(.{ .seq = 2 });
    try pg.publish(.{ .seq = 3 });
    try testing.expect(pg.free_ready_pages() >= 1);

    // Recycling hands it back, below the stable mark.
    var slot = try pg.alloc_pages(1);
    try testing.expectEqual(doomed, slot);
    try testing.expect(slot < pg.stable_pages);
    @memset(pg.page_mut(slot), 0xBB);

    // A write through the COW path must land in place: the page is not part of
    // any published image, whatever its number.
    const tail_before = pg.alloc_tail;
    const before = slot;
    const p = try pg.page_mut_cow(&slot);
    @memset(p, 0xCC);
    try testing.expectEqual(before, slot);
    try testing.expectEqual(tail_before, pg.alloc_tail);
    try testing.expectEqual(@as(u8, 0xCC), pg.page(slot)[0]);
}

test "one-page requests do not carve up the runs the extents need" {
    // Mutation check: make `take_free` first-fit again (take the first extent
    // with `pages >= n`). Red: the single-page allocations below cut down the
    // large run and the extent request has to grow the file.
    //
    // The churn gate hit this pattern: copy-on-write asks for one page
    // thousands of times per generation while the document slab asks for
    // 2048-page extents, so first fit broke up every run before an extent could
    // use it. The free list drained to empty every generation and the file
    // still grew by the whole write volume.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    // A large run, plus enough single-page holes to serve the small requests.
    // Pages that are never freed separate the holes from each other and from the
    // run. Otherwise coalescing merges them into one run and the test no longer
    // tests fit.
    const run = try pg.alloc_pages(64);
    _ = try pg.alloc_pages(1); // separator, never freed
    var holes: [8]u32 = undefined;
    for (&holes) |*h| {
        h.* = try pg.alloc_pages(1);
        _ = try pg.alloc_pages(1); // separator, never freed
    }
    try pg.publish(.{ .seq = 1 });
    try pg.free_pages(run, 64);
    for (holes) |h| try pg.free_pages(h, 1);
    try pg.publish(.{ .seq = 2 });
    try pg.publish(.{ .seq = 3 });

    // Eight one-page allocations must come out of the eight holes.
    for (0..holes.len) |_| _ = try pg.alloc_pages(1);
    const tail_before = pg.alloc_tail;

    // So the run is still whole and the extent request is served from it.
    const reused = try pg.alloc_pages(64);
    try testing.expectEqual(run, reused);
    try testing.expectEqual(tail_before, pg.alloc_tail);
}

test "a slab run comes off the free list aligned, or not at all" {
    // `alloc_slab_run` is a second allocation policy in the same allocator.
    // It must:
    //
    //  - hand out runs that start and end on a system-page boundary, the
    //    granularity of writeback tearing and of reclamation;
    //  - leave alone a run too short to serve as an extent;
    //  - keep the pieces it trims off on the free list instead of leaking them.
    //
    // Mutation checks: drop the `alignForward`/`alignBackward` and the first
    // assertion goes red on the odd-page run; drop the `usable < min_pages`
    // test and the short run is handed out.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    const pg = tp.pg();
    const spp: u32 = pages_per_map_align;

    // A long run starting one logical page past a boundary, and a short one,
    // kept apart so coalescing cannot merge them. On a 4 KiB host every logical
    // page is already aligned; only larger system pages require trimming.
    _ = try pg.alloc_pages(std.mem.alignForward(u32, pg.alloc_tail, spp) - pg.alloc_tail + 1);
    const long = try pg.alloc_pages(400);
    _ = try pg.alloc_pages(1); // separator, never freed
    const short = try pg.alloc_pages(8);
    _ = try pg.alloc_pages(1); // separator, never freed
    if (spp > 1) try testing.expect(long % spp != 0);
    try pg.publish(.{ .seq = 1 });
    try pg.free_pages(long, 400);
    try pg.free_pages(short, 8);
    try pg.publish(.{ .seq = 2 });
    try pg.publish(.{ .seq = 3 });
    const ready_before = pg.free_ready_pages();

    var hold: Reservation = .{};
    try pg.reserve_pages(&hold, 256);
    const run = pg.alloc_slab_run(&hold, 64, 256) orelse return error.TestUnexpectedResult;
    pg.release_reservation(&hold);
    try testing.expectEqual(@as(u32, 0), run.first % spp);
    try testing.expectEqual(@as(u32, 0), run.pages % spp);
    try testing.expectEqual(@as(u32, 256), run.pages);
    // It came out of the long run, trimmed exactly to the host's alignment.
    try testing.expectEqual(std.mem.alignForward(u32, long, spp), run.first);
    try testing.expect(run.first < long + 400);
    // Everything not handed out is still on the list.
    try testing.expectEqual(ready_before - 256, pg.free_ready_pages());

    // The short run is below the floor and stays on the list; nothing else left
    // is long enough either.
    var hold2: Reservation = .{};
    try pg.reserve_pages(&hold2, 256);
    try testing.expect(pg.alloc_slab_run(&hold2, 200, 256) == null);
    pg.release_reservation(&hold2);
    try testing.expectEqual(ready_before - 256, pg.free_ready_pages());
}

test "a quiet checkpoint stops growing the file" {
    // Both streams a publish writes are allocated fresh every time, so a crash
    // leaves the previous copy readable. They were never freed, and a database
    // checkpoints on log volume even when nothing changed, so an idle server
    // grew the data file forever.
    //
    // Steady state is not zero growth: a publish allocates this generation's
    // streams and frees the ones from two generations back, which take two more
    // publishes to become reusable. So a few pages are always in flight; the
    // test asserts that the number does not grow with the publish count.
    //
    // Mutation check: drop the two `free_pages` calls from `publish` and this
    // goes red at 40-something pages instead of a handful.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();

    // Let the rotation reach its steady state before measuring.
    for (1..5) |i| try tp.pg().publish(.{ .seq = i });
    const settled = tp.pg().alloc_tail;

    for (5..45) |i| try tp.pg().publish(.{ .seq = i });
    try testing.expect(tp.pg().alloc_tail - settled <= 8);
}

test "concurrent frees lose no pages while a publish rotates the lists" {
    // `free_pages` mutates the same three lists `publish` rotates, and its hot
    // caller is `page_mut_cow` under a collection lock. So two collections
    // copying nodes concurrently appended to one `ArrayList` without
    // serialization while a checkpoint moved it.
    //
    // Pages are conserved across the rotation and across coalescing, so the sum
    // over all three lists is the invariant to assert. Like any data-race test
    // it is probabilistic: green proves nothing, red is evidence. Mutation
    // check: drop the lock from `free_pages` and this fails or crashes within a
    // few runs.
    const gpa = testing.allocator;
    var threaded: std.Io.Threaded = .init(gpa, .{ .async_limit = .nothing });
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();

    const freers = 4;
    const per_freer = 200;
    // One page each, allocated up front so no fiber is also growing the file.
    var pages: [freers * per_freer]u32 = undefined;
    for (&pages) |*p| p.* = try tp.pg().alloc_pages(1);
    try tp.pg().publish(.{ .seq = 1 });

    const Worker = struct {
        fn freer(p: *Pager, run: []const u32) error{Canceled}!void {
            for (run) |page| p.free_pages(page, 1) catch return error.Canceled;
        }
        fn publisher(p: *Pager, seq: *std.atomic.Value(u64)) error{Canceled}!void {
            for (0..8) |_| {
                p.publish(.{ .seq = seq.fetchAdd(1, .monotonic) }) catch return error.Canceled;
            }
        }
    };

    var seq = std.atomic.Value(u64).init(2);
    var group: std.Io.Group = .init;
    defer group.cancel(io);
    for (0..freers) |i| {
        try group.concurrent(io, Worker.freer, .{ tp.pg(), pages[i * per_freer ..][0..per_freer] });
    }
    try group.concurrent(io, Worker.publisher, .{ tp.pg(), &seq });
    try group.await(io);

    // Page identity, not a total: the publisher's own free-list streams are
    // allocated off this list, so a plain count would be short by the number of
    // publishes that found a fit. Every page still on the list must be one the
    // freers put there, exactly once. A lost or half-written append shows up as
    // a duplicate or as a page nobody freed; recycling produces neither.
    const lo = pages[0];
    var seen = try std.DynamicBitSetUnmanaged.initEmpty(gpa, pages.len);
    defer seen.deinit(gpa);
    var on_list: usize = 0;
    for ([_][]const Extent{
        tp.pg().free_ready.items,
        tp.pg().free_hold.items,
        tp.pg().free_pending.items,
    }) |list| for (list) |e| {
        for (0..e.pages) |i| {
            const p = e.first + @as(u32, @intCast(i));
            // Pages outside the freers' set are the publisher's own stream runs
            // coming back two generations later; this test ignores them.
            if (p < lo or p - lo >= pages.len) continue;
            try testing.expect(!seen.isSet(p - lo));
            seen.set(p - lo);
            on_list += 1;
        }
    };
    // The only pages missing are the ones a publish recycled into its stream,
    // and there were nine publishes at one page each.
    try testing.expect(pages.len - on_list <= 9);
}

test "freed pages that touch merge back into a usable run" {
    // Mutation check: drop the `coalesce_free_ready()` call from `publish`. Red:
    // the four one-page frees below stay four separate holes and the run of four
    // has to come from the tail. Under a real workload the free list then only
    // fragments, so an 8 MiB extent request never fits however much free space
    // has accumulated.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    var pages: [4]u32 = undefined;
    for (&pages) |*x| x.* = try pg.alloc_pages(1);
    try pg.publish(.{ .seq = 1 });
    // Freed out of order, one page at a time, which is how copy-on-write frees.
    try pg.free_pages(pages[2], 1);
    try pg.free_pages(pages[0], 1);
    try pg.free_pages(pages[3], 1);
    try pg.free_pages(pages[1], 1);
    try pg.publish(.{ .seq = 2 });
    try pg.publish(.{ .seq = 3 });

    const tail_before = pg.alloc_tail;
    const run = try pg.alloc_pages(4);
    try testing.expectEqual(pages[0], run);
    try testing.expectEqual(tail_before, pg.alloc_tail);
}

test "freed pages are recycled rather than growing the file" {
    // Copy-on-write abandons every page it touches, in every generation, so
    // without reuse a write-heavy workload grows the file by
    // `generations x touched_set` without bound. That is why PLAN amendment A2
    // makes the free list a prerequisite instead of the defense-in-depth D6.2
    // assumed.
    //
    // Mutation check: make alloc_pages_assume_reserved skip take_free and the
    // tail assertion goes red.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    var slots: [32]u32 = undefined;
    for (&slots, 0..) |*slot, i| {
        slot.* = try pg.alloc_pages(1);
        @memset(pg.page_mut(slot.*), @truncate(i + 1));
    }
    try pg.publish(.{ .seq = 1 });

    // Three rounds of rewriting every page. The first COWs each one and frees
    // the original; two publishes later those originals come back.
    var tail_after_first: u32 = 0;
    for (0..3) |round| {
        for (&slots) |*slot| {
            const p = try pg.page_mut_cow(slot);
            @memset(p, @truncate(round));
        }
        try pg.publish(.{ .seq = round + 2 });
        if (round == 0) tail_after_first = pg.alloc_tail;
    }

    // By round three the freed pages are being handed back, so the tail has
    // stopped climbing by a full working set per round.
    const grew = pg.alloc_tail - tail_after_first;
    try testing.expect(grew < slots.len * 2);
    // And the data is still correct through the current slots.
    for (slots) |slot| try testing.expectEqual(@as(u8, 2), pg.page(slot)[0]);
}

test "the published image is made hardware read-only where the build allows it" {
    // The protection described in `protect_stable`. It catches the mistake the
    // structural mechanism cannot: a caller writing through a `*Node` obtained
    // before the stable mark moved.
    //
    // This asserts that the protection is applied, not that a violating write
    // faults. A SIGSEGV cannot be caught in-process, so checking the fault would
    // need a child process, and the fault is the OS's behaviour, not this
    // code's. The failure guarded against is an mprotect that silently fails
    // and leaves a protection that does nothing.
    if (!protect_stable) return; // ReleaseFast: off on purpose
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    const pg = tp.pg();

    // Enough pages that the protected range spans at least one system page even
    // where those are 16 KiB.
    var i: usize = 0;
    while (i < 64) : (i += 1) {
        const p = try pg.alloc_pages(1);
        @memset(pg.page_mut(p), 0x31);
    }
    try pg.publish(.{ .seq = 1 });
    try testing.expect(pg.protect_ok);
    // Reads through the protection still work.
    try testing.expectEqual(@as(u8, 0x31), pg.page(page_first_data)[0]);
}

test "an empty file is treated as absent, not as corruption" {
    // A create that died before its header was written must not look like a
    // corrupt database: the engine must be able to open.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();

    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    const path = try testing.allocator.dupe(u8, tp.path);
    defer testing.allocator.free(path);
    tp.close();

    {
        var f = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
        defer f.close(io);
        try f.setLength(io, 0);
    }
    tp.pager = try Pager.open(testing.allocator, io, path, .{ .uuid = 7, .reserve_bytes = 64 << 20 });
    try testing.expect(tp.pg().fresh);
}

test "a created file is identifiable before it has ever been synced" {
    // The header must be in the file as soon as the file exists, not only in
    // whatever stands in for the mapping. A database created and lost before its
    // first checkpoint (no publish, so `sync` never ran) must still open.
    //
    // Limitation: this test cannot fail under `.mmap`, because a MAP_SHARED
    // store is already visible to a reader of the file, so the header is there
    // whether or not anything flushed. Mutation-checked: removing the flush from
    // `write_header` leaves the native suite green.
    //
    // It is kept for two reasons: it states the requirement next to the code,
    // and it still catches `write_header` being dropped or reordered, which
    // breaks both backings. The bug was found under the `.buffer` backing, as
    // `error.InvalidDataFile` from a browser tab after killing a database that
    // had never checkpointed. tests/wasm/smoke.js keeps that case; since `open`
    // reads an all-zero header as an unfinished create, it guards the open, not
    // this flush.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();

    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    const path = try testing.allocator.dupe(u8, tp.path);
    defer testing.allocator.free(path);

    // Nothing is written or synced, and the pager is abandoned instead of closed
    // cleanly: the pages are dropped, as in a power loss.
    tp.close();

    // Read the header from the file directly, bypassing the pager: the pager
    // could answer with a value that never left memory.
    var head: [32]u8 = undefined;
    {
        var f = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_only });
        defer f.close(io);
        const got = try f.readPositionalAll(io, &head, 0);
        try testing.expectEqual(@as(usize, 32), got);
    }
    try testing.expectEqual(magic, std.mem.readInt(u32, head[0..4], .little));
    try testing.expectEqual(format_version, head[4]);
    try testing.expectEqual(@as(u128, 7), std.mem.readInt(u128, head[8..24], .little));

    // And the pager agrees, which is what a caller depends on.
    tp.pager = try Pager.open(testing.allocator, io, path, .{
        .uuid = 7,
        .reserve_bytes = 64 << 20,
    });
    try testing.expect(!tp.pg().fresh);
}

test "a create whose header never reached the disk opens as fresh, and only then" {
    // The power-loss counterpart of the test above: the size change reached the
    // disk and the header page did not. Found by the simulator (tests/sim, seed
    // 34) as `InvalidDataFile` after a crash before the first checkpoint.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();

    var tp = try TmpPager.init(io, 64 << 20);
    defer tp.deinit();
    const path = try testing.allocator.dupe(u8, tp.path);
    defer testing.allocator.free(path);
    tp.close();

    const zeroes: [page_size]u8 = @splat(0);
    {
        var f = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
        defer f.close(io);
        try f.writePositionalAll(io, &zeroes, 0);
    }
    tp.pager = try Pager.open(testing.allocator, io, path, .{ .uuid = 7, .reserve_bytes = 64 << 20 });
    try testing.expect(tp.pg().fresh);
    try tp.pg().publish(.{ .generation = 1, .seq = 1 });
    tp.close();

    // A zero header beside a watermark is damage, not an unfinished create: a
    // checkpoint existed, so the log alone no longer holds everything.
    {
        var f = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
        defer f.close(io);
        try f.writePositionalAll(io, &zeroes, 0);
    }
    try testing.expectError(Error.InvalidDataFile, Pager.open(testing.allocator, io, path, .{
        .uuid = 7,
        .reserve_bytes = 64 << 20,
    }));
}

test "disposable reuse promotes and reuses pages without a publication" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try TmpPager.init(threaded.io(), 64 << 20);
    defer env.deinit();
    const pager = env.pg();
    const victim = try pager.alloc_pages(4);
    try testing.expectEqual(victim + 4, try pager.alloc_pages(4));
    try pager.free_pages(victim, 4);
    try pager.free_pages(victim + 4, 4);
    try testing.expect(!try pager.recycle_disposable(false));
    try testing.expectEqual(@as(u32, 0), pager.free_ready_pages());
    try testing.expect(try pager.recycle_disposable(true));
    try testing.expectEqual(@as(u32, 8), pager.free_ready_pages());
    try testing.expectEqual(victim, try pager.alloc_pages(8));
    @memset(pager.page_mut(victim), 0x73);
    try testing.expectEqual(@as(u8, 0x73), pager.page(victim)[0]);
    try testing.expectEqual(@as(u64, 0), pager.loaded.generation);
    try testing.expectEqual(@as(u64, 0), pager.loaded.seq);
    try testing.expectEqual(@as(u64, 0), pager.generation);
}

test "disposable reuse refuses a published root before changing either free list" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try TmpPager.init(threaded.io(), 64 << 20);
    defer env.deinit();
    const pager = env.pg();
    const victim = try pager.alloc_pages(2);
    @memset(pager.page_mut(victim), 0x54);
    try pager.publish(.{ .seq = 7 });
    try pager.free_pages(victim, 2);
    const pending = pager.free_pending.items.len;
    for ([_]bool{ false, true }) |force| {
        try testing.expectError(error.PublishedPager, pager.recycle_disposable(force));
        try testing.expectEqual(@as(u32, 0), pager.free_ready_pages());
        try testing.expectEqual(pending, pager.free_pending.items.len);
        try testing.expectEqual(@as(u8, 0x54), pager.page(victim)[0]);
    }
    try pager.publish(.{ .seq = 8 });
    try testing.expectEqual(@as(u32, 0), pager.free_ready_pages());
    try pager.publish(.{ .seq = 9 });
    try testing.expect(pager.free_ready_pages() >= 2);
}

test "disposable reuse leaves queues intact when free-list reservation fails" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try TmpPager.init(threaded.io(), 64 << 20);
    defer env.deinit();
    const pager = env.pg();
    const victim = try pager.alloc_pages(8);
    try pager.free_pages(victim, 8);
    const allocator = pager.gpa;
    defer pager.gpa = allocator;
    var failing = testing.FailingAllocator.init(allocator, .{ .fail_index = 0 });
    pager.gpa = failing.allocator();
    try testing.expectError(error.OutOfMemory, pager.recycle_disposable(true));
    try testing.expectEqual(@as(usize, 1), pager.free_pending.items.len);
    try testing.expectEqual(@as(u32, 0), pager.free_ready_pages());
    try testing.expectEqual(victim, pager.free_pending.items[0].first);
    try testing.expectEqual(@as(u32, 8), pager.free_pending.items[0].pages);
    pager.gpa = allocator;
    try testing.expect(try pager.recycle_disposable(true));
    try testing.expectEqual(victim, try pager.alloc_pages(8));
}
