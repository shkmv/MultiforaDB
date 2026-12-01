//! Append-only record log, block-framed and compressed (roadmap item 3).
//!
//! File layout:
//!   [0..4)    u32 magic "MLOG"
//!   [4]       u8 version (1)
//!   [5]       u8 codec (0 raw, 1 lz4) — the preferred codec for new blocks
//!   [6..8)    reserved
//!   [8..16)   u64 block_target — soft fill target per block (256 KiB)
//!   [16..)    blocks...
//!
//! Block layout:
//!   [0..4)    u32 total — block bytes including this header
//!   [4..12)   u64 hash over bytes [12..total) — the stored (compressed)
//!             payload exactly as it sits on disk, so the decompressor only
//!             ever sees input already proven intact
//!   [12]      u8 codec (0 raw, 1 lz4); a block falls back to raw when
//!             compression does not help
//!   [13..16)  reserved
//!   [16..)    payload — the block's records, raw or LZ4-compressed
//!
//! Each block holds the pre-existing record framing unchanged:
//!   [0..4)   u32 len — total record bytes
//!   [4..12)  u64 hash over bytes [12..len)
//!   [12..20) u64 seq
//!   [20]     u8 type
//!   [21..24) reserved
//!   [24..)   db\0 coll\0 bson doc
//! All integers little-endian. Records never straddle blocks: appends
//! accumulate into an in-memory block that is sealed (compressed, written,
//! and, when not group-committed, synced) once the next record would push
//! it past the target. Engine.apply_record is untouched — it still sees the
//! same records.
//!
//! Torn tail versus interior corruption stay distinguishable, exactly as
//! before: a short read, an impossible length, or a hash mismatch in the
//! final block means a crash mid-append — replay stops there and later
//! appends overwrite the garbage. A hash mismatch in any earlier block is
//! error.InvalidLog.
//!
//! The integrity hash is XxHash3, not CRC32. Both are checked for the same
//! thing — did these bytes survive intact — but std.hash.Crc32 is the
//! table-driven byte-at-a-time Crc32IsoHdlc, measured here at 408 MB/s
//! against XxHash3's 31 GB/s. On a 16 KiB document that is 38 us versus
//! 0.5 us, which was roughly two thirds of the entire bulk-insert cost. The
//! hash is `xxh3.zig`'s: Zig 0.17's std computes the same value at 0.65 GB/s.

const std = @import("std");
const bson = @import("bson.zig");
const xxh3 = @import("xxh3.zig");
const materialization = @import("materialization.zig");
const prealloc = @import("prealloc.zig");

pub const record_type_upsert: u8 = 1;
pub const record_type_delete: u8 = 2;
pub const record_type_index_create: u8 = 3;
pub const record_type_index_drop: u8 = 4;
/// A retryable-write session's record: which statements of `(lsid, txnNumber)`
/// have run and what they answered. Carries no namespace -- a session spans
/// collections -- so its `db` and `coll` are empty and `apply_record` is the
/// only thing that reads its payload.
pub const record_type_session: u8 = 5;
/// A dropped collection, and a dropped database. Neither used to be logged at
/// all, so a drop was announced to the client and then undone by the next
/// replay: the collection came back with every document in it. The record
/// carries only the namespace -- `coll` is empty for a database drop, which is
/// what tells the two apart on the way back in.
pub const record_type_drop_collection: u8 = 6;
pub const record_type_drop_database: u8 = 7;
/// A collection renamed. `db`/`coll` name the source; the document carries the
/// target and whether an existing target was dropped, because replay has to
/// make the same decision the command made rather than re-decide it.
pub const record_type_rename: u8 = 8;
/// A user created. Held as a record rather than as a document in a collection: a
/// credential a client could reach with an ordinary `update` is a larger surface
/// than authentication needs (`docs/M7_AUTH_DESIGN_REVIEW.md` §3).
pub const record_type_user: u8 = 9;
/// Experimental format only: namespace creation with a persistent collection UUID.
pub const record_type_collection_identity: u8 = 10;
pub const record_type_redo: u8 = 11;

pub const header_len: usize = 24; // per-record: len + hash + seq + type + flags + reserved

/// Header byte 21, which was reserved and zero in every record ever written.
///
/// Bit 0 says the record carries a statement key after its document. The rest
/// stay zero; an old log reads as "no flags", which is what it means.
pub const record_flag_stmt_key: u8 = 1 << 0;

/// A retryable write's identity, carried by the write record itself.
///
/// **Why it is on the record and not only in the session record.** The session
/// record is appended after the writes it describes, so a command whose records
/// span more than one 256 KiB block can be torn: the block holding the writes is
/// durable, the block holding the record is not, and a retry re-executes a write
/// that already happened. Writing the record first only trades that for a retry
/// answering success for a write that is not there, which is silent data loss
/// instead of a duplicate. The key on each write record is what makes the two
/// inseparable -- it is what mongod's oplog carries for the same reason.
///
/// Fixed width and appended *after* the document, which is what makes this a
/// compatible change in both directions: `bson.Document.parse` reads its length
/// prefix and ignores trailing bytes, so a reader that does not know about the
/// trailer parses the same record it always did, and a log written before this
/// existed has the flag clear and no trailer.
pub const StmtKey = extern struct {
    lsid: [16]u8,
    txn: i64,
    stmt_id: i32,

    pub const encoded_len: usize = 28;

    fn write(self: StmtKey, out: []u8) void {
        @memcpy(out[0..16], &self.lsid);
        std.mem.writeInt(i64, out[16..24], self.txn, .little);
        std.mem.writeInt(i32, out[24..28], self.stmt_id, .little);
    }

    fn read(bytes: []const u8) StmtKey {
        var key: StmtKey = undefined;
        @memcpy(&key.lsid, bytes[0..16]);
        key.txn = std.mem.readInt(i64, bytes[16..24], .little);
        key.stmt_id = std.mem.readInt(i32, bytes[24..28], .little);
        return key;
    }
};
pub const block_header_len: usize = 16; // block: total + hash + codec + reserved
pub const file_header_len: usize = 16; // magic + version + codec + block_target
pub const materialized_header_len: usize = 80;

const file_magic: u32 = 0x4D4C4F47; // "MLOG"
const file_version: u8 = 1;
pub const codec_raw: u8 = 0;
pub const codec_lz4: u8 = 1;

/// Soft fill target for a block's record region. Sealed when the next
/// record would push the block past this; a single oversized record gets
/// its own block.
pub const block_target: usize = 256 * 1024;

/// Integrity hash over a record's bytes after the length and hash fields,
/// or over a block's payload bytes after its header fields.
fn record_hash(bytes: []const u8) u64 {
    return xxh3.hash(0, bytes);
}

/// Largest record payload we will accept during replay. Matches the
/// announced maxBsonObjectSize with room for names and header.
pub const max_record_payload: usize = 16 * 1024 * 1024 + 64 * 1024;

/// Largest stored block payload: block_target plus one oversized record,
/// plus LZ4's worst-case expansion of it.
const max_block_payload: usize = max_record_payload + 1024 * 1024;

pub const Record = struct {
    seq: u64,
    type: u8,
    db: []const u8, // transient: valid only during replay callback
    coll: []const u8,
    /// Set when the record was written for a retryable write. Replay uses it to
    /// know that a statement ran even when the session record that described it
    /// was lost to a torn commit.
    stmt_key: ?StmtKey = null,
};

pub const Error = error{
    InvalidLog, // corrupt interior block or record (bad hash or impossible length)
    CorruptLz4, // the decoder saw structurally invalid input
};

/// Callback receives transient slices and a heap-allocated, freshly parsed
/// document. The callback takes ownership of the document (must deinit).
pub const ReplayFn = *const fn (ctx: *anyopaque, record: Record, doc: *bson.Document) anyerror!void;
pub const RawReplayFn = *const fn (
    ctx: *anyopaque,
    record: Record,
    bytes: []const u8,
) anyerror!void;

pub const Log = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    file: std.Io.File,
    path: []const u8,
    end_pos: u64,
    log_bytes: u64, // bytes written since the log was last rewritten
    /// Uncompressed record bytes appended since the log was last rewritten —
    /// the data volume, which the compaction threshold is really about (the
    /// on-disk size shrinks with compression and would under-trigger).
    data_bytes: u64 = 0,
    codec: u8,
    identity: ?materialization.Identity = null,
    header_bytes: usize = file_header_len,
    header_created: bool = false,
    redo_enabled: bool = false,
    /// Disposable snapshot reconstruction; never a recoverable native WAL.
    snapshot_builder: bool = false,
    /// An fsync of this file failed. The kernel may already have dropped the
    /// dirty pages, so a later fsync that succeeds proves nothing: every
    /// commit after this fails until the process restarts and replays.
    sync_failed: std.atomic.Value(bool) = .init(false),
    // Reused record-framing buffer. Appends are single-writer (the engine's
    // exclusive lock), so one buffer avoids a realloc cycle per record.
    scratch: std.ArrayListUnmanaged(u8),
    /// The current block's records, uncompressed, until the block is sealed.
    block: std.ArrayListUnmanaged(u8),
    /// LZ4 output buffer; also the sealed block's payload when raw.
    compressed: std.ArrayListUnmanaged(u8),
    /// LZ4 hash table (positions of recent 4-byte sequences).
    lz4_table: []u32,
    /// Bytes, from the start of the file, that disk blocks are already claimed for.
    /// Zero until the first `reserve_room`; the claim is `KEEP_SIZE`, so the file's
    /// length is unaffected and a replay sees no preallocated tail.
    allocated_end: u64 = 0,

    /// How far past the writes pending a `reserve_room` claims, in one step. Bounds
    /// the syscalls to one per megabyte of log.
    const room_chunk: u64 = 1 << 20;
    /// Room kept beyond what the record being appended needs, so that the records a
    /// command appends *after* its writes (the retryable-write session record, which
    /// is bounded) land in space already claimed and cannot be the one that finds
    /// the volume full.
    const room_headroom: u64 = 64 << 10;

    /// Whether an existing file's contents are kept or discarded.
    ///
    /// `.keep` is the database's own log: its bytes are the database, and
    /// `replay` reads them. `.truncate` is for a file being written from
    /// scratch (compaction's tmp), where leftover bytes from an earlier,
    /// longer file would survive past the new content as intact blocks and be
    /// replayed as live records.
    const OpenMode = enum { keep, truncate, snapshot_builder };

    /// Exclusive scratch file. Version four refuses ordinary opens, even if a
    /// crash leaves its uncheckpointed data beside it. Persist that marker and
    /// its directory entry before the caller may create any scratch data.
    pub fn create_snapshot_builder(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: materialization.Identity,
    ) !Log {
        try identity.validate();
        var log = try open_mode(gpa, io, path, .snapshot_builder, identity, true);
        errdefer log.close();
        var parent = try std.Io.Dir.cwd().openDir(io, std.Io.Dir.path.dirname(log.path).?, .{
            .iterate = true,
        });
        defer parent.close(io);
        const file: std.Io.File = .{ .handle = parent.handle, .flags = .{ .nonblocking = false } };
        try file.sync(io);
        return log;
    }

    /// Open the log at `path`, keeping whatever is already there for `replay`.
    pub fn open(gpa: std.mem.Allocator, io: std.Io, path: []const u8) !Log {
        return open_mode(gpa, io, path, .keep, null, false);
    }

    /// Explicit opt-in. Refuses legacy files and a different cluster/member/generation.
    pub fn open_materialized(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: materialization.Identity,
    ) !Log {
        try identity.validate();
        return open_mode(gpa, io, path, .keep, identity, false);
    }

    pub fn open_recovery(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: materialization.Identity,
    ) !Log {
        try identity.validate();
        return open_mode(gpa, io, path, .keep, identity, true);
    }

    /// Open `path` as a brand-new empty log, discarding anything already there.
    ///
    /// Compaction's tmp file must start empty. `open` keeps an existing file's
    /// bytes and only rewinds end_pos to the header, so a longer previous tmp
    /// (a retried or crashed compaction) would leave valid, hash-correct
    /// blocks past the new content -- which `replay` applies as live records
    /// once the rename publishes the file as the database, resurrecting
    /// documents that were deleted.
    pub fn create(gpa: std.mem.Allocator, io: std.Io, path: []const u8) !Log {
        return open_mode(gpa, io, path, .truncate, null, false);
    }

    fn open_mode(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        mode: OpenMode,
        identity: ?materialization.Identity,
        redo_enabled: bool,
    ) !Log {
        // Resolve to an absolute path so compaction can rename the file
        // without depending on the caller's working directory.
        const abs_path = blk: {
            if (path.len > 0 and path[0] == '/') break :blk try gpa.dupe(u8, path);
            const cwd = try std.process.currentPathAlloc(io, gpa);
            defer gpa.free(cwd);
            break :blk try std.fmt.allocPrint(gpa, "{s}/{s}", .{ cwd, path });
        };
        errdefer gpa.free(abs_path);

        const dir = std.Io.Dir.cwd();
        const file: std.Io.File = switch (mode) {
            // createFile truncates by default, so this both creates a missing
            // file and empties an existing one -- the whole point of .truncate.
            .truncate => try dir.createFile(io, abs_path, .{ .read = true, .truncate = true }),
            .snapshot_builder => try dir.createFile(io, abs_path, .{
                .read = true,
                .exclusive = true,
            }),
            .keep => dir.openFile(io, abs_path, .{ .mode = .read_write }) catch |err| switch (err) {
                error.FileNotFound => try dir.createFile(io, abs_path, .{ .read = true }),
                else => return err,
            },
        };

        var self: Log = .{
            .gpa = gpa,
            .io = io,
            .file = file,
            .path = abs_path,
            .end_pos = file_header_len,
            .log_bytes = 0,
            .codec = codec_lz4,
            .identity = identity,
            .redo_enabled = redo_enabled,
            .snapshot_builder = mode == .snapshot_builder,
            .header_bytes = if (identity != null) materialized_header_len else file_header_len,
            .scratch = .empty,
            .block = .empty,
            .compressed = .empty,
            .lz4_table = undefined,
        };
        errdefer {
            self.scratch.deinit(gpa);
            self.block.deinit(gpa);
            self.compressed.deinit(gpa);
            file.close(io);
        }
        self.lz4_table = try gpa.alloc(u32, lz4_table_size);
        errdefer gpa.free(self.lz4_table);

        try self.open_header();
        return self;
    }

    fn open_header(self: *Log) !void {
        var hdr: [materialized_header_len]u8 = @splat(0);
        const n = try self.file.readPositionalAll(self.io, hdr[0..self.header_bytes], 0);
        // A header of zeroes was never synced -- every fsync of this file covers
        // the header, written first -- so nothing after it was ever acknowledged
        // either: a power loss kept a later block and lost the header. Start
        // over, as for an empty file. Found by the simulator (tests/sim).
        const never_synced = n > 0 and std.mem.allEqual(u8, hdr[0..n], 0);
        if (never_synced) {
            try self.file.setLength(self.io, 0);
            @memset(&hdr, 0);
        }
        if (n == 0 or never_synced) {
            self.header_created = true;
            write_file_header(hdr[0..file_header_len], codec_lz4);
            if (self.identity) |identity| {
                hdr[4] = self.format_version();
                const bytes = identity.encode();
                @memcpy(hdr[16..64], &bytes);
                std.mem.writeInt(u64, hdr[72..80], record_hash(hdr[0..72]), .little);
            }
            try self.file.writePositionalAll(self.io, hdr[0..self.header_bytes], 0);
            if (self.identity != null) try self.file.sync(self.io);
        } else {
            if (n < self.header_bytes) return error.InvalidLog;
            if (std.mem.readInt(u32, hdr[0..4], .little) != file_magic) return error.InvalidLog;
            if (hdr[4] != self.format_version()) {
                return error.MaterializationFormatMismatch;
            }
            if (self.identity) |identity| {
                if (record_hash(hdr[0..72]) != std.mem.readInt(u64, hdr[72..80], .little) or
                    !std.mem.allEqual(u8, hdr[6..8], 0) or
                    !std.mem.allEqual(u8, hdr[64..72], 0) or
                    std.mem.readInt(u64, hdr[8..16], .little) != block_target)
                {
                    return error.InvalidLog;
                }
                if (!identity.matches(hdr[16..64])) return error.MaterializationIdentityMismatch;
            }
            self.codec = hdr[5];
            if (self.codec != codec_raw and self.codec != codec_lz4) return error.InvalidLog;
        }
        self.end_pos = self.header_bytes;
    }

    fn format_version(self: *const Log) u8 {
        if (self.snapshot_builder) return 4;
        return if (self.redo_enabled) 3 else if (self.identity != null) 2 else file_version;
    }

    pub fn close(self: *Log) void {
        // Best-effort: flush an unsealed block so nothing acknowledged is
        // left only in memory. The caller syncs before close on the paths
        // that care about durability.
        if (!self.snapshot_builder) self.seal_block() catch {};
        self.block.deinit(self.gpa);
        self.compressed.deinit(self.gpa);
        self.gpa.free(self.lz4_table);
        self.scratch.deinit(self.gpa);
        self.file.close(self.io);
        self.gpa.free(self.path);
    }

    /// Replay all valid records from the beginning of the file.
    /// Replay every record with `seq > from_seq`. Zero replays everything, which
    /// is what an engine with no checkpoint does.
    ///
    /// The walk still visits every block regardless, because that is what leaves
    /// `end_pos` correct for the next append. Skipping is about not *applying*
    /// records the data file already contains; making opens fast is the job of
    /// truncating the log once a checkpoint covers it.
    pub fn replay(self: *Log, ctx: *anyopaque, callback: ReplayFn, from_seq: u64) !void {
        return self.replay_internal(ctx, callback, null, from_seq);
    }

    pub fn replay_recovery(
        self: *Log,
        ctx: *anyopaque,
        callback: ReplayFn,
        raw_callback: RawReplayFn,
        from_seq: u64,
    ) !void {
        return self.replay_internal(ctx, callback, raw_callback, from_seq);
    }

    fn replay_internal(
        self: *Log,
        ctx: *anyopaque,
        callback: ReplayFn,
        raw_callback: ?RawReplayFn,
        from_seq: u64,
    ) !void {
        if (self.snapshot_builder) return error.SnapshotBuilderOnly;
        var decomp: std.ArrayListUnmanaged(u8) = .empty;
        defer decomp.deinit(self.gpa);
        var pos: u64 = self.header_bytes;

        while (try self.read_block(pos, &decomp)) |total| {
            var idx: usize = 0;
            while (idx < decomp.items.len) {
                idx += try self.parse_record(
                    decomp.items[idx..],
                    pos + idx,
                    ctx,
                    callback,
                    raw_callback,
                    from_seq,
                );
            }
            pos += total;
            self.end_pos = pos;
        }
        // Past the last valid block is an append no fsync covered. Leaving it
        // for later appends to overwrite let it outlive them: the next torn
        // append then had these bytes after it and read as interior corruption,
        // and the database refused to open. Found by the simulator (tests/sim).
        if (self.end_pos < try self.file.length(self.io)) {
            try self.file.setLength(self.io, self.end_pos);
            try self.file.sync(self.io);
        }
    }

    fn read_block(
        self: *Log,
        pos: u64,
        decomp: *std.ArrayListUnmanaged(u8),
    ) !?u32 {
        var hdr: [block_header_len]u8 = undefined;
        const n = self.file.readPositionalAll(self.io, &hdr, pos) catch |err| {
            std.log.warn("log read error at {d}: {s}", .{
                pos,
                @errorName(err),
            });
            return error.InvalidLog;
        };
        if (n == 0) return null; // clean end
        if (n < block_header_len) return null; // torn tail: partial block header
        const total: u32 = std.mem.readInt(u32, hdr[0..4], .little);
        if (total < block_header_len or total - block_header_len > max_block_payload) {
            std.log.warn("corrupt block length {d} at {d}", .{ total, pos });
            return null; // torn tail: impossible length, nothing to validate
        }
        const payload_len: usize = total - block_header_len;
        const payload = try self.gpa.alloc(u8, payload_len);
        defer self.gpa.free(payload);
        const payload_read = self.file.readPositionalAll(
            self.io,
            payload,
            pos + block_header_len,
        ) catch return error.InvalidLog;
        if (payload_read < payload_len) return null; // torn tail: crash mid-append

        const hash_stored: u64 = std.mem.readInt(u64, hdr[4..12], .little);
        const hash_actual = record_hash(payload);
        if (hash_stored != hash_actual) {
            // A mismatch in the final block is a torn append (the block
            // was partially flushed); a mismatch before more bytes
            // follow is interior corruption. The block header hash
            // covers the stored bytes, so the decompressor below only
            // runs on input already proven intact.
            const file_len = self.file.length(self.io) catch return error.InvalidLog;
            if (pos + total >= file_len) return null;
            return error.InvalidLog;
        }

        const codec = hdr[12];
        decomp.clearRetainingCapacity();
        switch (codec) {
            codec_raw => try decomp.appendSlice(self.gpa, payload),
            codec_lz4 => try lz4_decompress(self.gpa, payload, decomp),
            else => {
                std.log.warn("unknown block codec {d} at {d}", .{
                    codec,
                    pos,
                });
                return error.InvalidLog;
            },
        }
        // The block hash does not cover the codec byte. A torn header that kept
        // total and hash but not the byte after a sector boundary reads an LZ4
        // block as raw, and its records do not tile it (VOPR seed
        // 12455205149509863745). Final block: torn tail. Earlier: corruption.
        if (!records_tile(decomp.items)) {
            const file_len = self.file.length(self.io) catch return error.InvalidLog;
            if (pos + total >= file_len) {
                std.log.warn("torn block at {d}: records do not fill it", .{pos});
                return null;
            }
            return error.InvalidLog;
        }

        return total;
    }

    /// Whether `bytes` is a whole number of records by their length fields.
    fn records_tile(bytes: []const u8) bool {
        var idx: usize = 0;
        while (idx < bytes.len) {
            if (bytes.len - idx < header_len) return false;
            const len = std.mem.readInt(u32, bytes[idx..][0..4], .little);
            if (len < header_len or len > bytes.len - idx) return false;
            idx += len;
        }
        return true;
    }

    /// Parse one record from `bytes` (a block's decompressed record region)
    /// and deliver it. Returns the record's byte length. Any framing failure
    /// here is interior corruption: a block was sealed only with complete
    /// records, and its hash proved the stored bytes intact.
    fn parse_record(
        self: *Log,
        bytes: []const u8,
        pos: u64,
        ctx: *anyopaque,
        callback: ReplayFn,
        raw_callback: ?RawReplayFn,
        from_seq: u64,
    ) !usize {
        if (bytes.len < 4) return error.InvalidLog;
        const total: u32 = std.mem.readInt(u32, bytes[0..4], .little);
        if (total < header_len) {
            std.log.warn("corrupt record length {d} at {d}", .{ total, pos });
            return error.InvalidLog;
        }
        const payload_len: usize = total - 4;
        const redo = self.redo_enabled and total > header_len and bytes.len >= header_len and
            bytes[20] == record_type_redo;
        if (payload_len > max_record_payload + @as(usize, if (redo) 128 else 0)) {
            std.log.warn("record too large at {d}", .{pos});
            return error.InvalidLog;
        }
        if (bytes.len < total) return error.InvalidLog; // record crosses the block end
        const payload = bytes[4..total];
        const hash_stored: u64 = std.mem.readInt(u64, payload[0..8], .little);
        const hash_actual = record_hash(payload[8..]);
        if (hash_stored != hash_actual) return error.InvalidLog;

        try self.deliver_record(payload, pos, ctx, callback, raw_callback, from_seq);
        return total;
    }

    fn deliver_record(
        self: *Log,
        payload: []const u8,
        pos: u64,
        ctx: *anyopaque,
        callback: ReplayFn,
        raw_callback: ?RawReplayFn,
        from_seq: u64,
    ) !void {
        var idx: usize = header_len - 4;
        const seq: u64 = std.mem.readInt(u64, payload[8..16], .little);
        if (!self.redo_enabled and seq <= from_seq) return;
        // Below the checkpoint: the data file already holds its effect. Skipped
        // before the BSON parse, which is the expensive part.
        const rtype = payload[16];
        const flags = payload[17];
        const db = read_cstring(payload, &idx) orelse return error.InvalidLog;
        const coll = read_cstring(payload, &idx) orelse return error.InvalidLog;
        if (idx > payload.len) return error.InvalidLog;
        var doc_end = payload.len;
        var stmt_key: ?StmtKey = null;
        if (flags & record_flag_stmt_key != 0) {
            if (doc_end < idx + StmtKey.encoded_len) return error.InvalidLog;
            doc_end -= StmtKey.encoded_len;
            stmt_key = StmtKey.read(payload[doc_end..payload.len]);
        }
        const doc_bytes = payload[idx..doc_end];

        const record: Record = .{
            .stmt_key = stmt_key,
            .seq = seq,
            .type = rtype,
            .db = db,
            .coll = coll,
        };
        if (rtype == record_type_redo) {
            if (!self.redo_enabled or flags != 0 or seq == 0 or db.len != 0 or coll.len != 0 or
                !std.mem.allEqual(u8, payload[18..20], 0)) return error.InvalidLog;
            const raw = raw_callback orelse return error.InvalidLog;
            // Covered records still require generation and journal/snapshot validation.
            try raw(ctx, record, doc_bytes);
            return;
        }
        if (self.redo_enabled) return error.UnjournaledRecord;
        if (seq <= from_seq) return;
        try self.deliver_document(ctx, record, doc_bytes, pos, callback);
    }

    fn deliver_document(
        self: *Log,
        ctx: *anyopaque,
        record: Record,
        bytes: []const u8,
        pos: u64,
        callback: ReplayFn,
    ) !void {
        const doc = try self.gpa.create(bson.Document);
        doc.* = bson.Document.parse(self.gpa, bytes) catch {
            self.gpa.destroy(doc);
            std.log.warn("unparseable doc in log at {d}", .{pos});
            return error.InvalidLog;
        };
        try callback(ctx, record, doc);
    }

    pub fn append_redo(self: *Log, bytes: []const u8, seq: u64) !void {
        if (!self.redo_enabled) return error.MaterializationFormatMismatch;
        try self.append(record_type_redo, "", "", bytes, seq);
    }

    /// The live apply gate must reserve framing/compression before journal persistence.
    pub fn reserve_redo(self: *Log, len: usize) !void {
        if (self.snapshot_builder) return error.SnapshotBuilderOnly;
        if (!self.redo_enabled or self.block.items.len != 0) return error.InvalidRedoPreparation;
        const record_len = header_len + 2 + len;
        try self.scratch.ensureTotalCapacity(self.gpa, record_len);
        try self.block.ensureTotalCapacity(self.gpa, record_len);
        try self.compressed.ensureTotalCapacity(self.gpa, record_len + record_len / 255 + 16);
    }

    pub fn append_upsert(
        self: *Log,
        db: []const u8,
        coll: []const u8,
        doc: []const u8,
        seq: u64,
        stmt_key: ?StmtKey,
    ) !void {
        try self.append_keyed(record_type_upsert, db, coll, doc, seq, stmt_key);
    }

    pub fn append_collection_identity(
        self: *Log,
        db: []const u8,
        coll: []const u8,
        doc: []const u8,
        seq: u64,
    ) !void {
        if (self.identity == null) return error.MaterializationFormatMismatch;
        try self.append(record_type_collection_identity, db, coll, doc, seq);
    }

    pub fn append_delete(
        self: *Log,
        db: []const u8,
        coll: []const u8,
        doc: []const u8,
        seq: u64,
        stmt_key: ?StmtKey,
    ) !void {
        try self.append_keyed(record_type_delete, db, coll, doc, seq, stmt_key);
    }

    /// The payload is the canonical index spec document ({v, key, name,
    /// unique?, sparse?}); only apply_record interprets it.
    pub fn append_index_create(
        self: *Log,
        db: []const u8,
        coll: []const u8,
        doc: []const u8,
        seq: u64,
    ) !void {
        try self.append(record_type_index_create, db, coll, doc, seq);
    }

    /// The payload is the session record document; only apply_record reads it.
    ///
    /// Appended *after* the writes it describes, and the order is a choice with
    /// a cost either way. A torn commit truncates the log at a block boundary,
    /// so the two possible losses are "writes without their record" and "a
    /// record without its writes". The first makes a retry re-execute; the
    /// second makes it answer success for a write that is not there. Losing an
    /// unacknowledged write silently is worse than doing it twice, so the
    /// record goes last. See PLAN §6 for the exact window, which needs a batch
    /// larger than one block *and* a crash inside its own commit.
    pub fn append_session(self: *Log, doc: []const u8, seq: u64) !void {
        try self.append(record_type_session, "", "", doc, seq);
    }

    /// The payload is {name: "..."}; only apply_record interprets it.
    pub fn append_index_drop(
        self: *Log,
        db: []const u8,
        coll: []const u8,
        doc: []const u8,
        seq: u64,
    ) !void {
        try self.append(record_type_index_drop, db, coll, doc, seq);
    }

    /// A namespace that no longer exists. The payload is an empty document:
    /// the namespace in the header is the whole record, and `coll` being empty
    /// is what makes it a database drop rather than a collection one.
    pub fn append_user(
        self: *Log,
        db: []const u8,
        name: []const u8,
        doc: []const u8,
        seq: u64,
    ) !void {
        try self.append(record_type_user, db, name, doc, seq);
    }

    pub fn append_rename(
        self: *Log,
        db: []const u8,
        coll: []const u8,
        doc: []const u8,
        seq: u64,
    ) !void {
        try self.append(record_type_rename, db, coll, doc, seq);
    }

    pub fn append_drop(
        self: *Log,
        db: []const u8,
        coll: []const u8,
        doc: []const u8,
        seq: u64,
    ) !void {
        const rtype = if (coll.len == 0) record_type_drop_database else record_type_drop_collection;
        try self.append(rtype, db, coll, doc, seq);
    }

    fn append(
        self: *Log,
        rtype: u8,
        db: []const u8,
        coll: []const u8,
        doc: []const u8,
        seq: u64,
    ) !void {
        return self.append_keyed(rtype, db, coll, doc, seq, null);
    }

    fn append_keyed(
        self: *Log,
        rtype: u8,
        db: []const u8,
        coll: []const u8,
        doc: []const u8,
        seq: u64,
        stmt_key: ?StmtKey,
    ) !void {
        if (self.snapshot_builder) return error.SnapshotBuilderOnly;
        if (std.mem.indexOfScalar(u8, db, 0) != null or std.mem.indexOfScalar(u8, coll, 0) != null) {
            return error.NulInName;
        }
        const stmt_len: usize = if (stmt_key != null) StmtKey.encoded_len else 0;
        const len = header_len + db.len + 1 + coll.len + 1 + doc.len + stmt_len;
        // Nothing is written that replay would refuse: a record past this
        // bound made the next open fail.
        if (len - 4 > max_record_payload) return error.LogTooLarge;
        // Seal the current block when the next record would push it past the
        // target; a single oversized record keeps its own block.
        if (self.block.items.len > 0 and self.block.items.len + len > block_target) {
            try self.seal_block();
        }
        // Framed in place at the end of the block. It used to be built in
        // `scratch` and copied over: a second copy of every document.
        const rec = try self.block.addManyAsSlice(self.gpa, len);
        @memset(rec[0..header_len], 0);
        std.mem.writeInt(u32, rec[0..4], @intCast(len), .little);
        std.mem.writeInt(u64, rec[12..20], seq, .little);
        rec[20] = rtype;
        if (stmt_key != null) rec[21] = record_flag_stmt_key;
        var at: usize = header_len;
        @memcpy(rec[at..][0..db.len], db);
        at += db.len;
        rec[at] = 0;
        at += 1;
        @memcpy(rec[at..][0..coll.len], coll);
        at += coll.len;
        rec[at] = 0;
        at += 1;
        @memcpy(rec[at..][0..doc.len], doc);
        at += doc.len;
        // After the document, so a reader that does not know about it parses
        // the document exactly as before and stops at its length prefix.
        if (stmt_key) |key| key.write(rec[at..][0..StmtKey.encoded_len]);
        std.mem.writeInt(u64, rec[4..12], record_hash(rec[12..]), .little);
        self.data_bytes += len;
        // No sync here: durability is the commit point (Log.sync), which
        // runs once per write command and coalesces across connections.
    }

    /// Claim disk blocks for what is about to be appended, or refuse for want of
    /// space -- *before* the record is published.
    ///
    /// The refusal is the whole point. Without it the volume announces it is full
    /// when `sync` writes the block, after every record in it has been applied to
    /// memory and shown to readers, and that failure is an error for a write other
    /// readers have already seen. A full disk is a condition the operator fixes by freeing
    /// space, and the server should resume when they do; so it has to be caught here,
    /// where nothing has happened yet and the write can simply be refused.
    ///
    /// `extra` is the record about to be appended; what is already buffered counts
    /// too, because it is written at the same `end_pos`. Callers hold the log lock.
    pub fn reserve_room(self: *Log, extra: usize) !void {
        if (self.snapshot_builder) return error.SnapshotBuilderOnly;
        if (self.sync_failed.load(.acquire)) return error.LogSyncFailed;
        // Two block headers: the pending block can be sealed and a new one started
        // by this very append.
        const need = self.end_pos + 2 * block_header_len + self.block.items.len + extra + room_headroom;
        if (need <= self.allocated_end) return;
        const from = @max(self.allocated_end, self.end_pos);
        const to = std.mem.alignForward(u64, need, room_chunk);
        // A failure leaves `allocated_end` where it was: nothing is claimed, so the
        // next attempt asks for the same range again.
        try prealloc.back_range(self.file, from, to - from, true);
        self.allocated_end = to;
    }

    /// The most room a record for `db`/`coll`/`doc` can take in the log, for
    /// `reserve_room`: the framing, both names, the document, and the statement key
    /// whether or not this one carries it.
    pub fn record_room_max(db: []const u8, coll: []const u8, doc: []const u8) usize {
        return header_len + db.len + 1 + coll.len + 1 + doc.len + StmtKey.encoded_len;
    }

    /// Compress and write the current block, then reset it. No-op when it is
    /// empty. Blocks fall back to raw when compression does not help.
    fn seal_block(self: *Log) !void {
        if (self.block.items.len == 0) return;

        var codec: u8 = codec_raw;
        var payload: []const u8 = self.block.items;
        if (self.codec == codec_lz4) {
            const worst = self.block.items.len + self.block.items.len / 255 + 16;
            try self.compressed.ensureTotalCapacity(self.gpa, worst);
            const out = self.compressed.allocatedSlice()[0..worst];
            const n = lz4_compress(self.block.items, out, self.lz4_table);
            if (n < self.block.items.len) {
                payload = out[0..n];
                codec = codec_lz4;
            }
        }

        var hdr: [block_header_len]u8 = undefined;
        const total: u32 = @intCast(block_header_len + payload.len);
        std.mem.writeInt(u32, hdr[0..4], total, .little);
        std.mem.writeInt(u64, hdr[4..12], record_hash(payload), .little);
        hdr[12] = codec;
        hdr[13..block_header_len].* = [_]u8{ 0, 0, 0 };
        try self.file.writePositionalAll(self.io, &hdr, self.end_pos);
        try self.file.writePositionalAll(self.io, payload, self.end_pos + block_header_len);
        self.end_pos += total;
        self.log_bytes += total;
        // Cleared only once written. The block holds every concurrent writer's
        // records: dropping it on a failed write let the next commit leader
        // seal an empty block, fsync and acknowledge records that never
        // reached the file. Kept, the next commit rewrites it at the same spot.
        self.block.clearRetainingCapacity();
    }

    /// The log's only commit point: seal the open block, then one fsync.
    ///
    /// Appends never sync (see `append_record`), so nothing is durable until
    /// this returns -- which is why Engine.commit calls it exactly once per
    /// write command, coalescing every writer in flight into a single fsync.
    /// Discard every record, keeping only the file header.
    ///
    /// Only a checkpoint may call this, and only after the watermark that covers
    /// these records is durable. The whole point of a lagging checkpoint is that
    /// the log can be reclaimed once the data file holds its effect -- and the
    /// order is not negotiable: truncate before the watermark is durable and a
    /// crash in between leaves records gone from the log and absent from the
    /// image.
    ///
    /// Caller holds the log lock. The open block is dropped rather than sealed:
    /// its records are below the watermark too, so writing them out would only
    /// be work the next open throws away.
    pub fn truncate_to_header(self: *Log) !void {
        if (self.snapshot_builder) return error.SnapshotBuilderOnly;
        self.block.clearRetainingCapacity();
        try self.file.setLength(self.io, self.header_bytes);
        // Before the sync: once the length is set, the next block belongs at
        // the header whether or not the sync succeeds. Left at the old end, a
        // failed sync made the next commit write past a zero-filled hole that
        // the next open reads as a torn tail, dropping every write after it.
        self.end_pos = self.header_bytes;
        self.log_bytes = 0;
        self.data_bytes = 0;
        // The truncation gave back the blocks claimed past the new end.
        self.allocated_end = 0;
        try self.sync_file();
    }

    pub fn sync(self: *Log) !void {
        if (self.snapshot_builder) return error.SnapshotBuilderOnly;
        try self.seal_block();
        try self.sync_file();
    }

    /// `sync` in two halves, for a group commit: `seal` writes the open block
    /// under the log lock, and `sync_sealed` makes every block written so far
    /// durable without it, so appends for the next commit proceed meanwhile.
    /// Blocks sealed while it runs may or may not be covered; the caller claims
    /// only what it sealed before.
    pub fn seal(self: *Log) !void {
        if (self.snapshot_builder) return error.SnapshotBuilderOnly;
        try self.seal_block();
    }

    pub fn sync_sealed(self: *Log) !void {
        if (self.snapshot_builder) return error.SnapshotBuilderOnly;
        try self.sync_file();
    }

    fn sync_file(self: *Log) !void {
        if (self.sync_failed.load(.acquire)) return error.LogSyncFailed;
        self.file.sync(self.io) catch |err| {
            self.sync_failed.store(true, .release);
            return err;
        };
    }

    fn read_cstring(bytes: []const u8, idx: *usize) ?[]const u8 {
        const start = idx.*;
        while (idx.* < bytes.len and bytes[idx.*] != 0) idx.* += 1;
        if (idx.* >= bytes.len) return null;
        idx.* += 1;
        return bytes[start .. idx.* - 1];
    }
};

fn write_file_header(hdr: *[file_header_len]u8, codec: u8) void {
    std.mem.writeInt(u32, hdr[0..4], file_magic, .little);
    hdr[4] = file_version;
    hdr[5] = codec;
    hdr[6] = 0;
    hdr[7] = 0;
    std.mem.writeInt(u64, hdr[8..16], block_target, .little);
}

// ---------------------------------------------------------------------------
// LZ4 block codec
// ---------------------------------------------------------------------------
//
// The standard LZ4 block format: a sequence of (token, literals, offset,
// match-length) items. The token's high nibble is the literal length
// (15 = extended by bytes), the low nibble is the match length minus 4
// (15 = extended). Matches reference earlier output by a 16-bit offset and
// may overlap it. Self-contained: only this decoder reads this log.

const lz4_table_size: usize = 4096;

fn lz4_hash(v: u32) u32 {
    return (v *% 2654435761) >> 20;
}

/// Compress `src` into `dst`, which must hold at least
/// src.len + src.len/255 + 16 bytes. Returns the compressed length.
pub fn lz4_compress(src: []const u8, dst: []u8, table: []u32) usize {
    if (src.len == 0) return 0;
    @memset(table, 0);
    var out: usize = 0;
    var anchor: usize = 0; // start of the pending literal run
    var ip: usize = 0;
    // Matches may not start in the final 5 bytes (they end there), keeping
    // the stream standard-compliant: the last 5 bytes are always literals.
    const limit = if (src.len >= 5) src.len - 5 else 0;

    while (ip < limit) {
        // Scan for a 4-byte match via the hash table.
        var match_pos: ?usize = null;
        while (ip + 4 <= src.len) : (ip += 1) {
            const h = lz4_hash(std.mem.readInt(u32, src[ip..][0..4], .little));
            const cand = table[h];
            table[h] = @intCast(ip + 1); // 0 means empty; positions are stored +1
            if (cand != 0) {
                const cp = cand - 1;
                const back = ip - cp;
                // Any offset from 1: the decoder copies an overlapping match
                // forward, and a run of one byte only ever finds itself one
                // back. Refusing offsets below 4 left such runs as literals.
                if (back <= 65535 and
                    std.mem.readInt(u32, src[cp..][0..4], .little) == std.mem.readInt(u32, src[ip..][0..4], .little))
                {
                    match_pos = cp;
                    break;
                }
            }
        }
        const mp = match_pos orelse break;
        // Extend the match, stopping at the end or the 5-byte literal tail.
        var match_len: usize = lz4_min_match;
        const match_limit = src.len - 5;
        // Eight bytes at a time, then bytewise: the same length, found without a
        // compare per byte of a long run.
        while (ip + match_len + 8 <= match_limit) {
            const a = std.mem.readInt(u64, src[ip + match_len ..][0..8], .little);
            const b = std.mem.readInt(u64, src[mp + match_len ..][0..8], .little);
            if (a != b) {
                match_len += @ctz(a ^ b) / 8;
                break;
            }
            match_len += 8;
        } else {
            while (ip + match_len < match_limit and src[ip + match_len] == src[mp + match_len]) : (match_len += 1) {}
        }
        out += emit_sequence(dst[out..], src[anchor..ip], @intCast(ip - mp), match_len);
        ip += match_len;
        anchor = ip;
    }
    out += emit_literals(dst[out..], src[anchor..]);
    return out;
}

const lz4_min_match: usize = 4;

/// Emit one (token, literals, offset, match length) item.
fn emit_sequence(dst: []u8, literals: []const u8, offset: u16, match_len: usize) usize {
    var out: usize = 0;
    const lit_len = literals.len;
    var token: u8 = if (lit_len >= 15) 0xF0 else @intCast(lit_len << 4);
    const mlen = match_len - lz4_min_match;
    token |= if (mlen >= 15) 0x0F else @intCast(mlen);
    dst[out] = token;
    out += 1;
    if (lit_len >= 15) {
        var rem = lit_len - 15;
        while (rem >= 255) : (rem -= 255) {
            dst[out] = 255;
            out += 1;
        }
        dst[out] = @intCast(rem);
        out += 1;
    }
    @memcpy(dst[out .. out + lit_len], literals);
    out += lit_len;
    std.mem.writeInt(u16, dst[out..][0..2], offset, .little);
    out += 2;
    if (mlen >= 15) {
        var rem = mlen - 15;
        while (rem >= 255) : (rem -= 255) {
            dst[out] = 255;
            out += 1;
        }
        dst[out] = @intCast(rem);
        out += 1;
    }
    return out;
}

/// Emit a trailing literal run (a final item with no match).
fn emit_literals(dst: []u8, literals: []const u8) usize {
    if (literals.len == 0) return 0;
    var out: usize = 0;
    dst[out] = if (literals.len >= 15) 0xF0 else @intCast(literals.len << 4);
    out += 1;
    if (literals.len >= 15) {
        var rem = literals.len - 15;
        while (rem >= 255) : (rem -= 255) {
            dst[out] = 255;
            out += 1;
        }
        dst[out] = @intCast(rem);
        out += 1;
    }
    @memcpy(dst[out .. out + literals.len], literals);
    out += literals.len;
    return out;
}

/// Decompress an LZ4 block into `out` (appended). The block hash has
/// already proven the input intact when this runs during replay, so
/// structural failures here mean a bug or a raw-codec mismatch.
fn lz4_decompress(
    gpa: std.mem.Allocator,
    src: []const u8,
    out: *std.ArrayListUnmanaged(u8),
) error{ CorruptLz4, OutOfMemory }!void {
    var ip: usize = 0;
    const start = out.items.len;
    while (ip < src.len) {
        const token = src[ip];
        ip += 1;
        var lit_len: usize = token >> 4;
        if (lit_len == 15) {
            while (true) {
                if (ip >= src.len) return error.CorruptLz4;
                const b = src[ip];
                ip += 1;
                if (b > max_block_payload - lit_len) return error.CorruptLz4;
                lit_len += b;
                if (b != 255) break;
            }
        }
        if (ip + lit_len > src.len) return error.CorruptLz4;
        if (lit_len > max_block_payload - (out.items.len - start)) return error.CorruptLz4;
        try out.appendSlice(gpa, src[ip .. ip + lit_len]);
        ip += lit_len;
        if (ip >= src.len) break; // trailing literals only
        if (ip + 2 > src.len) return error.CorruptLz4;
        const offset = std.mem.readInt(u16, src[ip..][0..2], .little);
        ip += 2;
        if (offset == 0 or offset > out.items.len) return error.CorruptLz4;
        var match_len: usize = token & 0x0F;
        if (match_len == 15) {
            while (true) {
                if (ip >= src.len) return error.CorruptLz4;
                const b = src[ip];
                ip += 1;
                if (b > max_block_payload - match_len - lz4_min_match) return error.CorruptLz4;
                match_len += b;
                if (b != 255) break;
            }
        }
        match_len += lz4_min_match;
        if (match_len > max_block_payload - (out.items.len - start)) return error.CorruptLz4;
        const base = out.items.len - offset;
        // Grow once, then copy in place: the source cannot alias the
        // destination's old buffer across a realloc. The non-overlapping
        // prefix copies in one shot; the overlapping tail (offset < match
        // length) copies itself forward byte by byte.
        const region = try out.addManyAsSlice(gpa, match_len);
        const non_overlap = @min(match_len, offset);
        @memcpy(region[0..non_overlap], out.items[base .. base + non_overlap]);
        // @min(usize, u16) may infer u16. A match can extend far beyond 64 KiB.
        // The tail repeats with period `offset`, and `k` stays a multiple of
        // it, so the written prefix copies forward in doubling chunks rather
        // than a byte at a time.
        var k: usize = non_overlap;
        while (k < match_len) {
            const n = @min(k, match_len - k);
            @memcpy(region[k..][0..n], region[0..n]);
            k += n;
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

test "lz4 rejects expansion beyond one bounded block before allocating the match" {
    const gpa = testing.allocator;
    const extensions = max_block_payload / 255 + 2;
    const input = try gpa.alloc(u8, 4 + extensions + 1);
    defer gpa.free(input);
    @memcpy(input[0..4], &[_]u8{ 0x1f, 'x', 1, 0 });
    @memset(input[4 .. input.len - 1], 255);
    input[input.len - 1] = 0;
    var output: std.ArrayListUnmanaged(u8) = .empty;
    defer output.deinit(gpa);
    try testing.expectError(error.CorruptLz4, lz4_decompress(gpa, input, &output));
    try testing.expectEqualSlices(u8, "x", output.items);
}

/// Throwaway log file in the test temp dir, shared by the storage and
/// engine test suites.
pub const TmpLog = struct {
    tmp: std.testing.TmpDir,
    path: []u8,

    pub fn init(gpa: std.mem.Allocator) !TmpLog {
        const tmp = std.testing.tmpDir(.{});
        const path = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}/test.log", .{tmp.sub_path});
        return .{ .tmp = tmp, .path = path };
    }

    pub fn deinit(self: *TmpLog, gpa: std.mem.Allocator) void {
        self.tmp.cleanup();
        gpa.free(self.path);
    }
};

test "lz4 round-trips, including long runs and incompressible input" {
    const gpa = testing.allocator;
    var prng = std.Random.DefaultPrng.init(0x1A2B3C4D);
    const table = try gpa.alloc(u32, lz4_table_size);
    defer gpa.free(table);

    var src: std.ArrayListUnmanaged(u8) = .empty;
    defer src.deinit(gpa);
    // Highly compressible: a repeating pattern with some noise.
    for (0..100_000) |i| {
        try src.append(gpa, if (i % 37 == 0) @as(u8, @intCast(prng.next() & 0xFF)) else 'a' + @as(u8, @intCast(i % 26)));
    }
    const worst = src.items.len + src.items.len / 255 + 16;
    const dst = try gpa.alloc(u8, worst);
    defer gpa.free(dst);
    const n = lz4_compress(src.items, dst, table);
    try testing.expect(n < src.items.len / 3); // actually compressed
    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(gpa);
    try lz4_decompress(gpa, dst[0..n], &out);
    try testing.expectEqualSlices(u8, src.items, out.items);

    // Short periods: a run of one byte only matches one back, and the decoder
    // replays such an overlapping match in doubling chunks. Each must shrink to
    // a sliver and come back byte for byte.
    for ([_]usize{ 1, 2, 3, 5 }) |period| {
        src.clearRetainingCapacity();
        out.clearRetainingCapacity();
        try src.appendSlice(gpa, "head");
        for (0..70_000) |i| try src.append(gpa, 'p' + @as(u8, @intCast(i % period)));
        try src.appendSlice(gpa, "tail!");
        const m = lz4_compress(src.items, dst, table);
        try testing.expect(m < src.items.len / 100);
        try lz4_decompress(gpa, dst[0..m], &out);
        try testing.expectEqualSlices(u8, src.items, out.items);
    }

    // Incompressible input still round-trips (and expands).
    out.clearRetainingCapacity();
    src.clearRetainingCapacity();
    for (0..10_000) |_| try src.append(gpa, @intCast(prng.next() & 0xFF));
    const n2 = lz4_compress(src.items, dst, table);
    try testing.expect(n2 >= src.items.len);
    try lz4_decompress(gpa, dst[0..n2], &out);
    try testing.expectEqualSlices(u8, src.items, out.items);

    // Truncated input is rejected, not read out of bounds: a token
    // promising four literals with only two bytes left, and a match
    // sequence with no offset.
    try testing.expectError(error.CorruptLz4, lz4_decompress(gpa, &[_]u8{ 0x40, 1, 2 }, &out));
    try testing.expectError(error.CorruptLz4, lz4_decompress(gpa, &[_]u8{ 0x00, 0x00 }, &out));
}

test "append, replay, torn tail" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var log = try Log.open(gpa, io, tmp.path);
    defer log.close();

    const doc_bytes = [_]u8{
        0x0E, 0x00, 0x00, 0x00, // len 14
        0x10, '_', 'i', 'd', 0, 0x2A, 0x00, 0x00, 0x00, // _id: 42
        0x00,
    };
    try log.append_upsert("db1", "coll1", &doc_bytes, 1, null);
    try log.append_delete("db1", "coll1", &doc_bytes, 2, null);
    try log.sync();

    var seen: std.ArrayListUnmanaged(u8) = .empty;
    defer seen.deinit(gpa);
    const Ctx = struct {
        seen: *std.ArrayListUnmanaged(u8),
        gpa: std.mem.Allocator,
        fn apply(ctx: *anyopaque, record: Record, doc: *bson.Document) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.seen.append(self.gpa, record.type);
            try self.seen.append(self.gpa, @intCast(record.seq));
            doc.deinit();
            self.gpa.destroy(doc);
        }
    };
    var ctx = Ctx{ .seen = &seen, .gpa = gpa };
    try log.replay(@ptrCast(&ctx), Ctx.apply, 0);

    try testing.expectEqualSlices(u8, &[_]u8{ record_type_upsert, 1, record_type_delete, 2 }, seen.items);
}

test "record larger than the read chunk replays" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var log = try Log.open(gpa, io, tmp.path);
    defer log.close();

    // Build a doc whose payload pushes the record past the block target,
    // so it gets its own oversized block.
    const big = try gpa.alloc(u8, 80 * 1024);
    defer gpa.free(big);
    @memset(big, 'x');
    const pairs = [_]bson.Pair{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "blob", .value = .{ .binary = .{ .subtype = 0, .data = big } } },
    };
    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(gpa);
    try bson.write_doc(&pairs, gpa, &out);
    try log.append_upsert("db", "big", out.items, 1, null);
    try log.sync();

    var count: usize = 0;
    const Ctx = struct {
        count: *usize,
        gpa: std.mem.Allocator,
        fn apply(ctx: *anyopaque, _: Record, doc: *bson.Document) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try testing.expectEqual(@as(usize, 80 * 1024), doc.get("blob").?.binary.data.len);
            self.count.* += 1;
            doc.deinit();
            self.gpa.destroy(doc);
        }
    };
    var ctx = Ctx{ .count = &count, .gpa = gpa };
    try log.replay(@ptrCast(&ctx), Ctx.apply, 0);
    try testing.expectEqual(@as(usize, 1), count);
}

test "reject corrupt interior block" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    const path = tmp.path;

    var log = try Log.open(gpa, io, path);
    const doc_bytes = [_]u8{ 0x0E, 0, 0, 0, 0x10, '_', 'i', 'd', 0, 42, 0, 0, 0, 0 };
    try log.append_upsert("db", "c", &doc_bytes, 1, null);
    try log.append_upsert("db", "c", &doc_bytes, 2, null); // a second block
    try log.sync();
    log.close();

    // Corrupt the FIRST block's first record: flip a byte in the hashed
    // region. The first block's payload starts at the file header plus the
    // block header; the record framing puts db\0coll\0 before the doc.
    const corrupt_at = file_header_len + block_header_len + header_len + 5;
    const dir = std.Io.Dir.cwd();
    var f = try dir.openFile(io, path, .{ .mode = .read_write });
    var buf: [128]u8 = undefined;
    const n = try f.readPositionalAll(io, &buf, 0);
    _ = n;
    buf[corrupt_at] ^= 0xFF;
    try f.writePositionalAll(io, buf[0..128], 0);
    f.close(io);

    var log2 = try Log.open(gpa, io, path);
    defer log2.close();
    defer dir.deleteFile(io, path) catch {};
    var count: usize = 0;
    const Ctx = struct {
        count: *usize,
        gpa: std.mem.Allocator,
        fn apply(ctx: *anyopaque, _: Record, doc: *bson.Document) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.count.* += 1;
            doc.deinit();
            self.gpa.destroy(doc);
        }
    };
    var ctx = Ctx{ .count = &count, .gpa = gpa };
    try testing.expectError(error.InvalidLog, log2.replay(@ptrCast(&ctx), Ctx.apply, 0));
}

test "a final block whose codec byte was torn is a torn tail" {
    // Mutation check: drop the records_tile check in read_block and replay
    // returns InvalidLog here.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const gpa = testing.allocator;
    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    const dir = std.Io.Dir.cwd();
    defer dir.deleteFile(io, tmp.path) catch {};

    // {s: "aaa...a"}: 200 equal bytes, so the block compresses.
    var doc: [213]u8 = undefined;
    std.mem.writeInt(u32, doc[0..4], doc.len, .little);
    doc[4] = 0x02;
    @memcpy(doc[5..7], "s\x00");
    std.mem.writeInt(u32, doc[7..11], 201, .little);
    @memset(doc[11..211], 'a');
    doc[211] = 0;
    doc[212] = 0;

    var log = try Log.open(gpa, io, tmp.path);
    try log.append_upsert("db", "c", &doc, 1, null);
    try log.sync();
    const second = log.end_pos;
    try log.append_upsert("db", "c", &doc, 2, null);
    try log.sync();
    log.close();

    {
        var f = try dir.openFile(io, tmp.path, .{ .mode = .read_write });
        defer f.close(io);
        var codec: [1]u8 = undefined;
        _ = try f.readPositionalAll(io, &codec, second + 12);
        try testing.expectEqual(codec_lz4, codec[0]);
        try f.writePositionalAll(io, &[_]u8{codec_raw}, second + 12);
    }

    var log2 = try Log.open(gpa, io, tmp.path);
    defer log2.close();
    var count: usize = 0;
    const Ctx = struct {
        count: *usize,
        gpa: std.mem.Allocator,
        fn apply(ctx: *anyopaque, _: Record, d: *bson.Document) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.count.* += 1;
            d.deinit();
            self.gpa.destroy(d);
        }
    };
    var ctx = Ctx{ .count = &count, .gpa = gpa };
    try log2.replay(@ptrCast(&ctx), Ctx.apply, 0);
    try testing.expectEqual(@as(usize, 1), count);
    try testing.expectEqual(second, log2.end_pos);
}

test "torn tail truncates cleanly and appends overwrite it" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    const path = tmp.path;

    var log = try Log.open(gpa, io, path);
    const doc_bytes = [_]u8{ 0x0E, 0, 0, 0, 0x10, '_', 'i', 'd', 0, 42, 0, 0, 0, 0 };
    // One sync per record gives two blocks: the first is complete, the
    // second is the one torn by the truncation.
    try log.append_upsert("db", "c", &doc_bytes, 1, null);
    try log.sync();
    try log.append_upsert("db", "c", &doc_bytes, 2, null);
    try log.sync();
    log.close();

    // Cut the file in the middle of the second block: a crash mid-append.
    const dir = std.Io.Dir.cwd();
    var f = try dir.openFile(io, path, .{ .mode = .read_write });
    const full_len = try f.length(io);
    try f.setLength(io, full_len - 10);
    f.close(io);

    var log2 = try Log.open(gpa, io, path);
    defer log2.close();
    defer dir.deleteFile(io, path) catch {};
    var seen: std.ArrayListUnmanaged(u8) = .empty;
    defer seen.deinit(gpa);
    const Ctx = struct {
        seen: *std.ArrayListUnmanaged(u8),
        gpa: std.mem.Allocator,
        fn apply(ctx: *anyopaque, record: Record, doc: *bson.Document) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.seen.append(self.gpa, @intCast(record.seq));
            doc.deinit();
            self.gpa.destroy(doc);
        }
    };
    var ctx = Ctx{ .seen = &seen, .gpa = gpa };
    try log2.replay(@ptrCast(&ctx), Ctx.apply, 0);
    try testing.expectEqualSlices(u8, &[_]u8{1}, seen.items);

    // A new append overwrites from the replay end and replays cleanly.
    try log2.append_upsert("db", "c", &doc_bytes, 3, null);
    try log2.sync();
    seen.clearRetainingCapacity();
    var log3 = try Log.open(gpa, io, path);
    defer log3.close();
    ctx.seen = &seen;
    try log3.replay(@ptrCast(&ctx), Ctx.apply, 0);
    try testing.expectEqualSlices(u8, &[_]u8{ 1, 3 }, seen.items);
}

test "recovery cuts a torn tail, so the next torn append is a tail too" {
    // The simulator's shape (tests/sim): a power loss keeps a later block of an
    // unsynced append and loses its header; the next append is torn as well,
    // with the first one's leftovers after it -- which read as interior
    // corruption while recovery left them in the file.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    const path = tmp.path;
    const dir = std.Io.Dir.cwd();
    const doc_bytes = [_]u8{ 0x0E, 0, 0, 0, 0x10, '_', 'i', 'd', 0, 42, 0, 0, 0, 0 };

    var log = try Log.open(gpa, io, path);
    try log.append_upsert("db", "c", &doc_bytes, 1, null);
    try log.sync();
    const first_end = log.end_pos;
    for (2..4) |seq| {
        try log.append_upsert("db", "c", &doc_bytes, seq, null);
        try log.sync();
    }
    log.close();

    var f = try dir.openFile(io, path, .{ .mode = .read_write });
    try f.writePositionalAll(io, &[_]u8{ 0, 0, 0, 0 }, first_end); // the second block's length
    f.close(io);

    var seen: std.ArrayListUnmanaged(u8) = .empty;
    defer seen.deinit(gpa);
    const Ctx = struct {
        seen: *std.ArrayListUnmanaged(u8),
        gpa: std.mem.Allocator,
        fn apply(ctx: *anyopaque, record: Record, doc: *bson.Document) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.seen.append(self.gpa, @intCast(record.seq));
            doc.deinit();
            self.gpa.destroy(doc);
        }
    };
    var ctx = Ctx{ .seen = &seen, .gpa = gpa };
    var log2 = try Log.open(gpa, io, path);
    try log2.replay(@ptrCast(&ctx), Ctx.apply, 0);
    try testing.expectEqualSlices(u8, &[_]u8{1}, seen.items);
    try testing.expectEqual(first_end, try log2.file.length(io));
    try log2.append_upsert("db", "c", &doc_bytes, 4, null);
    try log2.sync();
    log2.close();

    f = try dir.openFile(io, path, .{ .mode = .read_write });
    try f.writePositionalAll(io, &[_]u8{0xFF}, first_end + block_header_len + 2); // torn payload
    f.close(io);

    seen.clearRetainingCapacity();
    var log3 = try Log.open(gpa, io, path);
    defer log3.close();
    try log3.replay(@ptrCast(&ctx), Ctx.apply, 0);
    try testing.expectEqualSlices(u8, &[_]u8{1}, seen.items);
}

test "a log header of zeroes is a create that never synced" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    // The header lost, a block of the unacknowledged append kept.
    {
        var f = try std.Io.Dir.cwd().createFile(io, tmp.path, .{});
        defer f.close(io);
        var bytes: [file_header_len + 40]u8 = @splat(0);
        @memset(bytes[file_header_len..], 0xAB);
        try f.writePositionalAll(io, &bytes, 0);
    }
    var log = try Log.open(gpa, io, tmp.path);
    defer log.close();
    const Ctx = struct {
        fn apply(_: *anyopaque, _: Record, _: *bson.Document) anyerror!void {
            return error.TestUnexpectedResult;
        }
    };
    var unused: u8 = 0;
    try log.replay(@ptrCast(&unused), Ctx.apply, 0);
    try testing.expectEqual(@as(u64, file_header_len), log.end_pos);
}

test "Log.create discards a leftover file; Log.open keeps it" {
    // Compaction reuses one tmp path, so a crashed or retried rewrite can leave
    // a *longer* file there. `open` only rewinds end_pos to the header, so the
    // predecessor's trailing blocks would survive past the new content -- and
    // they are intact and hash-correct, so replay applies them as live records
    // once the rename publishes the file. `create` is what prevents that.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    const path = tmp.path;
    const doc_bytes = [_]u8{ 0x0E, 0, 0, 0, 0x10, '_', 'i', 'd', 0, 42, 0, 0, 0, 0 };

    // Stand in for the abandoned rewrite: three records, synced, then closed.
    {
        var old = try Log.open(gpa, io, path);
        defer old.close();
        try old.append_upsert("db", "c", &doc_bytes, 1, null);
        try old.append_upsert("db", "c", &doc_bytes, 2, null);
        try old.append_upsert("db", "c", &doc_bytes, 3, null);
        try old.sync();
        try testing.expect(try old.file.length(io) > file_header_len);
    }

    const Ctx = struct {
        seen: *std.ArrayListUnmanaged(u8),
        gpa: std.mem.Allocator,
        fn apply(ctx: *anyopaque, record: Record, doc: *bson.Document) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.seen.append(self.gpa, @intCast(record.seq));
            doc.deinit();
            self.gpa.destroy(doc);
        }
    };
    var seen: std.ArrayListUnmanaged(u8) = .empty;
    defer seen.deinit(gpa);
    var ctx = Ctx{ .seen = &seen, .gpa = gpa };

    // `open` keeps the leftover bytes: this is the hazard being guarded against.
    {
        var kept = try Log.open(gpa, io, path);
        defer kept.close();
        try testing.expect(try kept.file.length(io) > file_header_len);
        try kept.replay(@ptrCast(&ctx), Ctx.apply, 0);
        try testing.expectEqualSlices(u8, &[_]u8{ 1, 2, 3 }, seen.items);
    }

    // `create` leaves an empty log: nothing past the header, on disk or in the
    // append position, so no stale record can be replayed.
    {
        var fresh = try Log.create(gpa, io, path);
        defer fresh.close();
        try testing.expectEqual(@as(u64, file_header_len), try fresh.file.length(io));
        try testing.expectEqual(@as(u64, file_header_len), fresh.end_pos);

        // One short record where three used to be: replay must see only it,
        // proving the old tail is gone rather than merely skipped.
        try fresh.append_upsert("db", "c", &doc_bytes, 9, null);
        try fresh.sync();
        try testing.expectEqual(try fresh.file.length(io), fresh.end_pos);
    }
    seen.clearRetainingCapacity();
    var reopened = try Log.open(gpa, io, path);
    defer reopened.close();
    try reopened.replay(@ptrCast(&ctx), Ctx.apply, 0);
    try testing.expectEqualSlices(u8, &[_]u8{9}, seen.items);
}

test "a failed block write keeps the records for the next commit" {
    // Group commit shares one block between writers. Dropping it on a failed
    // write let the next leader fsync an empty block and acknowledge records
    // that were never written.
    //
    // Mutation check: put `defer self.block.clearRetainingCapacity();` back at
    // the top of `seal_block` and the replay below sees nothing.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const gpa = testing.allocator;

    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    var log = try Log.open(gpa, io, tmp.path);
    defer log.close();

    const doc_bytes = [_]u8{
        0x0E, 0x00, 0x00, 0x00, // len 14
        0x10, '_', 'i', 'd', 0, 0x2A, 0x00, 0x00, 0x00, // _id: 42
        0x00,
    };
    try log.append_upsert("db1", "coll1", &doc_bytes, 1, null);

    // A handle that cannot write stands in for a full disk.
    const writable = log.file;
    log.file = try std.Io.Dir.cwd().openFile(io, tmp.path, .{ .mode = .read_only });
    try testing.expect(std.meta.isError(log.sync()));
    log.file.close(io);
    log.file = writable;
    try testing.expect(!log.sync_failed.load(.monotonic));

    try log.sync();
    var count: usize = 0;
    const Ctx = struct {
        count: *usize,
        gpa: std.mem.Allocator,
        fn apply(ctx: *anyopaque, record: Record, doc: *bson.Document) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try testing.expectEqual(@as(u64, 1), record.seq);
            self.count.* += 1;
            doc.deinit();
            self.gpa.destroy(doc);
        }
    };
    var ctx = Ctx{ .count = &count, .gpa = gpa };
    try log.replay(@ptrCast(&ctx), Ctx.apply, 0);
    try testing.expectEqual(@as(usize, 1), count);
}

/// Disk blocks allocated to `file`, in bytes, as the kernel counts them -- the number
/// `du` prints. `file.length` cannot tell a claimed block from a hole, and past the
/// end of the file it cannot see a claim at all.
fn allocated_bytes(file: std.Io.File) !u64 {
    var stx: std.os.linux.Statx = undefined;
    const empty_path = 0x1000; // AT_EMPTY_PATH: stat the descriptor itself
    const rc = std.os.linux.statx(file.handle, "", empty_path, .{ .BLOCKS = true }, &stx);
    try testing.expectEqual(std.os.linux.E.SUCCESS, std.os.linux.errno(rc));
    return stx.blocks * 512;
}

test "room is claimed past the end of the log without moving the end" {
    // Space is refused up front, so the write that finds the volume full is the one
    // that has not been appended yet. The claim must not show up as a zero-filled
    // tail: a log's end is its length, and replay reads a zero where a block header
    // should be as a corrupt block.
    //
    // Mutation check: make `prealloc.back_range` return at once and the allocated
    // size stays at a few KB while `allocated_end` says a megabyte, so this goes red.
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const gpa = testing.allocator;
    var tmp = try TmpLog.init(gpa);
    defer tmp.deinit(gpa);
    const doc_bytes = [_]u8{ 0x0E, 0, 0, 0, 0x10, '_', 'i', 'd', 0, 42, 0, 0, 0, 0 };

    var log = try Log.open(gpa, io, tmp.path);
    defer log.close();
    // Not claimed there on purpose (`prealloc.copy_on_write_fs`).
    if (prealloc.copy_on_write_fs(log.file)) return error.SkipZigTest;
    try testing.expectEqual(@as(u64, 0), log.allocated_end);
    try log.reserve_room(Log.record_room_max("db", "c", &doc_bytes));
    try testing.expect(log.allocated_end >= log.end_pos + Log.room_headroom);
    try testing.expect(try allocated_bytes(log.file) >= Log.room_chunk);
    // Claimed, and the file is no longer for it.
    try testing.expectEqual(@as(u64, file_header_len), try log.file.length(io));

    try log.append_upsert("db", "c", &doc_bytes, 1, null);
    try log.sync();
    try testing.expectEqual(log.end_pos, try log.file.length(io));

    // Room already claimed is not claimed again.
    const claimed = log.allocated_end;
    try log.reserve_room(Log.record_room_max("db", "c", &doc_bytes));
    try testing.expectEqual(claimed, log.allocated_end);

    // And a truncation gives it back, so the next claim starts from the new end.
    try log.truncate_to_header();
    try testing.expectEqual(@as(u64, 0), log.allocated_end);
}
