//! P4 journal framing: legacy genesis journals and snapshot-based tails.
//! See docs/P4_REPLICATION_DESIGN_REVIEW.md §4.1 for the format/failure protocol.
//! Single owner, one process, no concurrent operations or shared data directory.
//! Payloads are opaque resolved outcomes: this module does not apply mutations.
//! Close never flushes. An I/O failure poisons the handle until reopen; local
//! durable coverage is advanced only after fsync and is NOT quorum commitment.

const std = @import("std");
const assert_msg = @import("assert.zig").assert_msg;
const Hash = std.hash.XxHash3;

pub const file_header_len = 64;
pub const based_header_len = 96;
pub const entry_header_len = 64;
pub const entry_footer_len = 16;
pub const payload_bytes_limit = 16 * 1024 * 1024 + 64 * 1024;
pub const sparse_stride_bytes = 64 * 1024;
const file_magic = "MFREPL01";
const entry_magic = "MFENTRY1";
const footer_magic = "MFDONE01";
const format_version = 1;

pub const Identity = struct {
    cluster: [16]u8,
    member: [16]u8,
};

pub const Options = struct {
    payload_bytes_max: u32 = payload_bytes_limit,
    file_bytes_max: u64 = 1024 * 1024 * 1024,
    /// A member validates its immutable image before journal recovery is
    /// permitted to truncate any torn suffix. Not retained after opening.
    validate_base: ?BaseValidator = null,
};

pub const BaseValidator = struct {
    context: *anyopaque,
    validate: *const fn (*anyopaque, Anchor) anyerror!void,
};

pub const Position = struct {
    index: u64 = 0,
    term: u64 = 0,
};

pub const Anchor = struct {
    position: Position = .{},
    checksum: u64 = 0,
};

pub const CapturedPrefix = struct {
    end_offset: u64,
    committed: Anchor,
    term_limit: u64,
};

/// `noop` opens a leader's term (Raft's current-term commit rule) and is also the
/// linearizable-read barrier; `config` is the replica set configuration, always at
/// index 1. Neither carries an outcome, and neither changes an Engine's data.
pub const Kind = enum(u32) {
    outcome = 1,
    transaction = 2,
    noop = 3,
    config = 4,

    pub fn carries_outcome(self: Kind) bool {
        return self == .outcome or self == .transaction;
    }
};

pub const Entry = struct {
    position: Position,
    kind: Kind,
    /// Borrowed until the next read/scan/close. A caller retaining it must copy it.
    payload: []const u8,
    checksum: u64,
};

const Scan = struct {
    offset: u64 = file_header_len,
    position: Position = .{},
    checksum: u64 = 0,
};

pub const Journal = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    file: std.Io.File,
    buffer: []u8,
    boundaries: []Scan,
    boundary_count: usize = 1,
    identity: Identity,
    protected: Anchor = .{},
    /// A snapshot supplies this anchor; its outcome is no longer in this file.
    base: Anchor = .{},
    payload_bytes_max: u32,
    file_bytes_max: u64,
    tail: Scan = .{},
    durable: Position = .{},
    poisoned: bool = false,
    /// Borrowed read-only handle, bounded at a previously protected commit.
    /// Its owner pins the inode and keeps the protected prefix immutable.
    prefix_end: ?u64 = null,

    /// Open no pathname, repair no suffix, write/sync nothing. The source owner
    /// retains this file until the view closes, including on an opening error.
    pub fn open_prefix(
        gpa: std.mem.Allocator,
        io: std.Io,
        file: std.Io.File,
        identity: Identity,
        options: Options,
        captured: CapturedPrefix,
    ) !Journal {
        try validate_options(identity, options);
        try validate_anchor(captured.committed);
        if (captured.end_offset < file_header_len or
            captured.end_offset > options.file_bytes_max)
        {
            return error.InvalidJournalPrefix;
        }
        const buffer = try gpa.alloc(u8, options.payload_bytes_max);
        errdefer gpa.free(buffer);
        const capacity: usize = @intCast(captured.end_offset / sparse_stride_bytes + 2);
        const boundaries = try gpa.alloc(Scan, capacity);
        errdefer gpa.free(boundaries);
        var self: Journal = .{
            .gpa = gpa,
            .io = io,
            .file = file,
            .buffer = buffer,
            .boundaries = boundaries,
            .identity = identity,
            .protected = captured.committed,
            .payload_bytes_max = options.payload_bytes_max,
            .file_bytes_max = options.file_bytes_max,
            .prefix_end = captured.end_offset,
        };
        self.payload_bytes_max = try self.validate_file(identity);
        self.boundaries[0] = self.initial_scan();
        if (self.base.position.index > 0) {
            if (options.validate_base) |validator| {
                try validator.validate(validator.context, self.base);
            }
        }
        try self.scan_prefix(captured);
        return self;
    }

    fn scan_prefix(self: *Journal, captured: CapturedPrefix) !void {
        if (self.base.position.term > captured.term_limit) {
            return error.JournalTermAheadOfState;
        }
        var scan = self.initial_scan();
        while (scan.offset < captured.end_offset) {
            const before = scan;
            const entry = try self.read_entry(&scan, self.payload_bytes_max) orelse
                return error.CorruptJournal;
            if (entry.position.term > captured.term_limit) return error.JournalTermAheadOfState;
            self.record_boundary(before);
        }
        if (scan.offset != captured.end_offset) return error.InvalidJournalPrefix;
        const actual: Anchor = .{ .position = scan.position, .checksum = scan.checksum };
        if (!std.meta.eql(actual, captured.committed)) return error.CommittedAnchorMismatch;
        self.tail = scan;
        // Durability is supplied by capture's protected, already-synced anchor.
        self.durable = scan.position;
    }

    /// Parent and ancestors must exist; no directory creation or file locking.
    pub fn open(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: Identity,
        options: Options,
    ) !Journal {
        return open_internal(
            gpa,
            io,
            path,
            identity,
            options,
            .{},
            .keep,
            .{},
            std.math.maxInt(u64),
        );
    }

    /// Existing files only; verify the saved anchor before any torn-tail repair.
    pub fn open_protected(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: Identity,
        options: Options,
        anchor_value: Anchor,
        term_limit: u64,
    ) !Journal {
        return open_internal(
            gpa,
            io,
            path,
            identity,
            options,
            anchor_value,
            .existing,
            .{},
            term_limit,
        );
    }

    pub fn create(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: Identity,
        options: Options,
    ) !Journal {
        return create_after(gpa, io, path, identity, options, .{});
    }

    /// Create a separate tail, never replace an active journal. The caller must
    /// durably publish a snapshot covering `base` before installing this file.
    pub fn create_after(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: Identity,
        options: Options,
        base: Anchor,
    ) !Journal {
        try validate_anchor(base);
        const header_len: u64 = if (base.position.index == 0) file_header_len else based_header_len;
        const minimum = header_len + entry_header_len + @as(u64, options.payload_bytes_max) +
            entry_footer_len;
        if (options.file_bytes_max < minimum) return error.InvalidJournalLimit;
        return open_internal(
            gpa,
            io,
            path,
            identity,
            options,
            base,
            .create,
            base,
            std.math.maxInt(u64),
        );
    }

    fn open_internal(
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        identity: Identity,
        options: Options,
        anchor_value: Anchor,
        mode: OpenMode,
        base: Anchor,
        term_limit: u64,
    ) !Journal {
        try validate_options(identity, options);
        try validate_anchor(anchor_value);
        const buffer = try gpa.alloc(u8, options.payload_bytes_max);
        errdefer gpa.free(buffer);
        const capacity: usize = @intCast(options.file_bytes_max / sparse_stride_bytes + 2);
        const boundaries = try gpa.alloc(Scan, capacity);
        errdefer gpa.free(boundaries);
        boundaries[0] = .{};
        const parent_path = std.Io.Dir.path.dirname(path) orelse ".";
        // iterate=true gives a real directory fd, rather than Linux O_PATH (not fsyncable).
        var parent = try std.Io.Dir.cwd().openDir(io, parent_path, .{ .iterate = true });
        defer parent.close(io);
        var created = false;
        const file = try open_file(io, parent, std.Io.Dir.path.basename(path), &created, mode);
        errdefer file.close(io);
        var self = Journal{
            .gpa = gpa,
            .io = io,
            .file = file,
            .buffer = buffer,
            .boundaries = boundaries,
            .identity = identity,
            .protected = anchor_value,
            .payload_bytes_max = options.payload_bytes_max,
            .file_bytes_max = options.file_bytes_max,
        };
        if (created) {
            try write_file_header(io, file, identity, options.payload_bytes_max, base);
        }
        const payload_max = try self.validate_file(identity);
        self.payload_bytes_max = payload_max;
        self.boundaries[0] = self.initial_scan();
        if (self.base.position.index > 0) {
            if (options.validate_base) |validator| {
                try validator.validate(validator.context, self.base);
            }
        }
        try self.recover(payload_max, term_limit);
        // Sync even on reopen: a previous creator may have failed directory sync.
        const directory_file: std.Io.File = .{
            .handle = parent.handle,
            .flags = .{ .nonblocking = false },
        };
        try directory_file.sync(io);
        assert_msg(self.durable.index == self.tail.position.index, "open must fsync its prefix");
        return self;
    }

    pub fn close(self: *Journal) void {
        if (self.prefix_end == null) self.file.close(self.io);
        self.gpa.free(self.buffer);
        self.gpa.free(self.boundaries);
        self.* = undefined;
    }

    /// Predict the exact next anchor without writing bytes or authorizing acknowledgment.
    pub fn preview_append(
        self: *const Journal,
        position: Position,
        kind: Kind,
        payload: []const u8,
    ) !Anchor {
        if (self.prefix_end != null) return error.ReadOnlyJournal;
        if (self.poisoned) return error.JournalPoisoned;
        try validate_position(self.tail.position, position);
        if (payload.len == 0 or payload.len > self.payload_bytes_max) {
            return error.InvalidPayloadSize;
        }
        const len: u64 = entry_header_len + payload.len + entry_footer_len;
        if (len > self.file_bytes_max - self.tail.offset) return error.JournalFull;
        const header = encode_entry_header(position, kind, payload, self.tail.checksum);
        return .{ .position = position, .checksum = Hash.hash(0, &header) };
    }

    /// Success means complete bytes were written, NOT that they are durable.
    pub fn append(self: *Journal, position: Position, kind: Kind, payload: []const u8) !void {
        if (self.prefix_end != null) return error.ReadOnlyJournal;
        if (self.poisoned) return error.JournalPoisoned;
        try validate_position(self.tail.position, position);
        if (payload.len == 0 or payload.len > self.payload_bytes_max) {
            return error.InvalidPayloadSize;
        }
        const frame_len: u64 = entry_header_len + payload.len + entry_footer_len;
        if (frame_len > self.file_bytes_max - self.tail.offset) return error.JournalFull;
        const header = encode_entry_header(position, kind, payload, self.tail.checksum);
        const checksum = Hash.hash(0, &header);
        var footer: [entry_footer_len]u8 = undefined;
        put(u64, &footer, 0, checksum);
        @memcpy(footer[8..16], footer_magic);
        errdefer self.poisoned = true;
        try self.file.writePositionalAll(self.io, &header, self.tail.offset);
        try self.file.writePositionalAll(self.io, payload, self.tail.offset + entry_header_len);
        try self.file.writePositionalAll(
            self.io,
            &footer,
            self.tail.offset + entry_header_len + payload.len,
        );
        self.record_boundary(self.tail);
        self.tail = .{
            .offset = self.tail.offset + frame_len,
            .position = position,
            .checksum = checksum,
        };
        assert_msg(self.durable.index <= self.tail.position.index, "durability exceeds tail");
    }

    pub fn sync(self: *Journal) !void {
        if (self.prefix_end != null) return error.ReadOnlyJournal;
        if (self.poisoned) return error.JournalPoisoned;
        assert_msg(self.durable.index <= self.tail.position.index, "durability exceeds tail");
        errdefer self.poisoned = true;
        try self.file.sync(self.io);
        self.durable = self.tail.position;
        assert_msg(self.durable.index == self.tail.position.index, "fsync must cover the tail");
    }

    /// Scalar anchor for the snapshot boundary or a retained entry. Zero is
    /// available only on a genesis journal; entries below the base are absent.
    pub fn anchor(self: *Journal, index: u64) !Anchor {
        if (self.poisoned) return error.JournalPoisoned;
        if (index < self.base.position.index) return error.JournalPositionMissing;
        if (index == self.base.position.index) return self.base;
        const found = try self.find(index);
        return .{ .position = found.entry.position, .checksum = found.entry.checksum };
    }

    /// Borrowed payload, with the same lifetime as replay's payload.
    pub fn read(self: *Journal, index: u64) !Entry {
        return (try self.find(index)).entry;
    }

    /// Capture a byte boundary under exclusive ledger ownership. Bytes through
    /// this protected anchor cannot be rewritten/truncated by later appends or
    /// branch repair. An owned file handle pins them across pathname replacement.
    pub fn protected_prefix_end(self: *Journal, committed: Anchor) !u64 {
        if (self.poisoned) return error.JournalPoisoned;
        if (committed.position.index > self.protected.position.index) {
            return error.SnapshotNotCommitted;
        }
        if (committed.position.index > self.durable.index) return error.AnchorNotDurable;
        if (!std.meta.eql(try self.anchor(committed.position.index), committed)) {
            return error.CommittedAnchorMismatch;
        }
        return if (committed.position.index == self.base.position.index)
            self.initial_scan().offset
        else
            (try self.find(committed.position.index)).after.offset;
    }

    pub fn protect(self: *Journal, anchor_value: Anchor) !void {
        if (self.prefix_end != null) return error.ReadOnlyJournal;
        if (self.poisoned) return error.JournalPoisoned;
        try validate_anchor(anchor_value);
        if (anchor_value.position.index < self.protected.position.index) {
            return error.CommittedPrefixProtected;
        }
        if (anchor_value.position.index > self.durable.index) return error.AnchorNotDurable;
        if (!std.meta.eql(try self.anchor(anchor_value.position.index), anchor_value)) {
            return error.CommittedAnchorMismatch;
        }
        self.protected = anchor_value;
    }

    /// Remove only an unprotected suffix. Success covers the retained prefix with fsync.
    pub fn truncate_after(self: *Journal, index: u64) !void {
        if (self.prefix_end != null) return error.ReadOnlyJournal;
        if (self.poisoned) return error.JournalPoisoned;
        if (index < self.protected.position.index) return error.CommittedPrefixProtected;
        if (index == self.tail.position.index) {
            if (self.durable.index < index) try self.sync();
            return;
        }
        const retained = if (index == self.base.position.index)
            self.initial_scan()
        else
            (try self.find(index)).after;
        errdefer self.poisoned = true;
        try self.file.setLength(self.io, retained.offset);
        try self.file.sync(self.io);
        self.tail = retained;
        self.durable = retained.position;
        while (self.boundary_count > 1 and
            self.boundaries[self.boundary_count - 1].offset > retained.offset)
        {
            self.boundary_count -= 1;
        }
        assert_msg(self.protected.position.index <= index, "removed a protected prefix");
    }

    const Found = struct { entry: Entry, after: Scan };

    fn find(self: *Journal, index: u64) !Found {
        if (self.poisoned) return error.JournalPoisoned;
        if (index <= self.base.position.index or index > self.tail.position.index) {
            return error.JournalPositionMissing;
        }
        var low: usize = 0;
        var high = self.boundary_count;
        while (low < high) {
            const middle = low + (high - low) / 2;
            if (self.boundaries[middle].position.index < index) {
                low = middle + 1;
            } else high = middle;
        }
        assert_msg(low > 0, "a retained index must follow the base boundary");
        var scan = self.boundaries[low - 1];
        errdefer self.poisoned = true;
        while (scan.offset < self.tail.offset) {
            const entry = try self.read_entry(&scan, self.payload_bytes_max) orelse
                return error.CorruptJournal;
            if (entry.position.index == index) return .{ .entry = entry, .after = scan };
        }
        return error.CorruptJournal;
    }

    fn record_boundary(self: *Journal, scan: Scan) void {
        const previous = self.boundaries[self.boundary_count - 1];
        if (scan.offset - previous.offset < sparse_stride_bytes) return;
        assert_msg(self.boundary_count < self.boundaries.len, "sparse journal index overflow");
        self.boundaries[self.boundary_count] = scan;
        self.boundary_count += 1;
    }

    /// Iterative bounded-memory scan. Callbacks must not reenter/mutate this handle.
    pub fn replay(
        self: *Journal,
        context: *anyopaque,
        apply: *const fn (*anyopaque, Entry) anyerror!void,
    ) !void {
        try self.replay_after(self.base, context, apply);
    }

    /// Validate an exact retained/base anchor once, then traverse its suffix
    /// sequentially. No entry at/below `after` is exposed. Like replay, the
    /// caller owns this handle exclusively and callbacks cannot reenter it.
    pub fn replay_after(
        self: *Journal,
        after: Anchor,
        context: *anyopaque,
        apply: *const fn (*anyopaque, Entry) anyerror!void,
    ) !void {
        if (self.poisoned) return error.JournalPoisoned;
        const tail = self.tail;
        var scan = if (after.position.index == self.base.position.index)
            self.initial_scan()
        else
            (try self.find(after.position.index)).after;
        const actual: Anchor = .{ .position = scan.position, .checksum = scan.checksum };
        if (!std.meta.eql(actual, after)) return error.CommittedAnchorMismatch;
        while (scan.offset < tail.offset) {
            const entry = self.read_entry(&scan, self.payload_bytes_max) catch |err| {
                self.poisoned = true;
                return err;
            } orelse {
                self.poisoned = true;
                return error.CorruptJournal;
            };
            if (scan.offset > tail.offset) return error.CorruptJournal;
            try apply(context, entry);
        }
        if (!std.meta.eql(scan, tail)) return error.CorruptJournal;
        assert_msg(scan.offset == tail.offset, "replay must end at a frame boundary");
        assert_msg(scan.position.index == tail.position.index, "replay must cover its exact tail");
    }

    /// Copy the durable tail into a fresh file based at a committed anchor.
    /// Neither handle may be used concurrently. This does not install the file
    /// or retire any history; snapshot publication owns those operations.
    pub fn copy_tail(self: *Journal, target: *Journal) !void {
        if (self.poisoned or target.poisoned) return error.JournalPoisoned;
        if (!std.meta.eql(self.identity, target.identity)) return error.JournalIdentityMismatch;
        if (!std.meta.eql(self.tail.position, self.durable)) return error.UndurableJournalTail;
        if (!std.meta.eql(target.tail.position, target.base.position)) {
            return error.JournalTargetNotEmpty;
        }
        const base = target.base;
        if (base.position.index > self.protected.position.index) return error.SnapshotNotCommitted;
        if (!std.meta.eql(try self.anchor(base.position.index), base)) {
            return error.CommittedAnchorMismatch;
        }
        var scan = if (base.position.index == self.base.position.index)
            self.initial_scan()
        else
            (try self.find(base.position.index)).after;
        const bytes = self.tail.offset - scan.offset;
        if (bytes > target.file_bytes_max - target.tail.offset) return error.JournalFull;
        while (scan.offset < self.tail.offset) {
            const entry = try self.read_entry(&scan, self.payload_bytes_max) orelse
                return error.CorruptJournal;
            try target.append(entry.position, entry.kind, entry.payload);
            assert_msg(target.tail.checksum == entry.checksum, "tail copying changed an anchor");
        }
        try target.sync();
        assert_msg(std.meta.eql(target.durable, self.durable), "tail copying lost entries");
    }

    fn validate_file(self: *Journal, identity: Identity) !u32 {
        var header: [file_header_len]u8 = undefined;
        if (try self.file.readPositionalAll(self.io, &header, 0) != header.len) {
            return error.InvalidJournalHeader;
        }
        if (!std.mem.eql(u8, header[0..8], file_magic) or
            get(u64, &header, 56) != Hash.hash(0, header[0..56]) or
            get(u32, &header, 52) != 0)
        {
            return error.InvalidJournalHeader;
        }
        const version = get(u32, &header, 8);
        if (version != format_version and version != 2) return error.UnsupportedJournalVersion;
        const expected_len: u32 = if (version == 1) file_header_len else based_header_len;
        if (get(u32, &header, 12) != expected_len) return error.InvalidJournalHeader;
        if (!std.mem.eql(u8, header[16..32], &identity.cluster) or
            !std.mem.eql(u8, header[32..48], &identity.member))
        {
            return error.JournalIdentityMismatch;
        }
        const payload_max = get(u32, &header, 48);
        if (payload_max == 0 or payload_max > self.buffer.len) return error.InvalidPayloadSize;
        if (version == 2) try self.read_base(&header);
        // Honor the stored bound on future appends too, even when opened with a larger buffer.
        return payload_max;
    }

    fn recover(self: *Journal, payload_max: u32, term_limit: u64) !void {
        const file_len = (try self.file.stat(self.io)).size;
        if (file_len > self.file_bytes_max) return error.JournalFull;
        if (self.base.position.term > term_limit) return error.JournalTermAheadOfState;
        if (self.protected.position.index < self.base.position.index) {
            return error.CommittedAnchorMissing;
        }
        var scan = self.initial_scan();
        var matched = self.protected.position.index == self.base.position.index;
        if (matched and !std.meta.eql(self.protected, self.base)) {
            return error.CommittedAnchorMismatch;
        }
        while (scan.offset < file_len) {
            const before = scan;
            // Past the committed anchor, an invalid frame is the torn end: fsync
            // covers a prefix and nothing is acknowledged before it, so the first
            // bad frame and all after it were never durable (cluster VOPR seed
            // 14043005112188110002). At or before the anchor it is damage.
            const entry = (self.read_entry(&scan, payload_max) catch |err| switch (err) {
                error.CorruptJournal => if (matched) break else return err,
                else => return err,
            }) orelse break;
            if (entry.position.term > term_limit) return error.JournalTermAheadOfState;
            self.record_boundary(before);
            if (entry.position.index == self.protected.position.index) {
                const actual: Anchor = .{ .position = entry.position, .checksum = entry.checksum };
                if (!std.meta.eql(actual, self.protected)) return error.CommittedAnchorMismatch;
                matched = true;
            }
        }
        if (!matched) return error.CommittedAnchorMissing;
        if (scan.offset != file_len) try self.file.setLength(self.io, scan.offset);
        self.tail = scan;
        try self.sync();
    }

    fn initial_scan(self: *const Journal) Scan {
        return .{
            .offset = if (self.base.position.index == 0) file_header_len else based_header_len,
            .position = self.base.position,
            .checksum = self.base.checksum,
        };
    }

    fn read_base(self: *Journal, prefix: *const [file_header_len]u8) !void {
        if (self.prefix_end) |end| {
            if (end < based_header_len) return error.InvalidJournalPrefix;
        }
        var header: [based_header_len]u8 = undefined;
        @memcpy(header[0..file_header_len], prefix);
        if (try self.file.readPositionalAll(self.io, header[file_header_len..], file_header_len) !=
            based_header_len - file_header_len)
        {
            return error.InvalidJournalHeader;
        }
        if (get(u64, &header, 88) != Hash.hash(0, header[0..88])) {
            return error.InvalidJournalHeader;
        }
        const base: Anchor = .{
            .position = .{ .index = get(u64, &header, 64), .term = get(u64, &header, 72) },
            .checksum = get(u64, &header, 80),
        };
        validate_anchor(base) catch return error.InvalidJournalHeader;
        if (base.position.index == 0) return error.InvalidJournalHeader;
        self.base = base;
    }

    fn read_entry(self: *Journal, scan: *Scan, payload_max: usize) !?Entry {
        if (self.prefix_end) |end| {
            if (scan.offset > end or end - scan.offset < entry_header_len) {
                return error.InvalidJournalPrefix;
            }
        }
        var header: [entry_header_len]u8 = undefined;
        if (try self.file.readPositionalAll(self.io, &header, scan.offset) != header.len) {
            return null;
        }
        if (!std.mem.eql(u8, header[0..8], entry_magic) or
            get(u64, &header, 56) != Hash.hash(0, header[0..56]) or
            get(u64, &header, 48) != 0 or get(u64, &header, 32) != scan.checksum)
        {
            return error.CorruptJournal;
        }
        const len = get(u32, &header, 8);
        if (len == 0 or len > payload_max) return error.CorruptJournal;
        if (self.prefix_end) |end| {
            if (entry_header_len + @as(u64, len) + entry_footer_len > end - scan.offset) {
                return error.InvalidJournalPrefix;
            }
        }
        const kind = std.enums.fromInt(Kind, get(u32, &header, 12)) orelse
            return error.CorruptJournal;
        const position: Position = .{
            .index = get(u64, &header, 16),
            .term = get(u64, &header, 24),
        };
        validate_position(scan.position, position) catch return error.CorruptJournal;
        const payload = self.buffer[0..len];
        if (try self.file.readPositionalAll(
            self.io,
            payload,
            scan.offset + entry_header_len,
        ) != len) return null;
        var footer: [entry_footer_len]u8 = undefined;
        if (try self.file.readPositionalAll(
            self.io,
            &footer,
            scan.offset + entry_header_len + len,
        ) != footer.len) return null;
        const checksum = Hash.hash(0, &header);
        if (get(u64, &header, 40) != Hash.hash(0, payload) or
            get(u64, &footer, 0) != checksum or
            !std.mem.eql(u8, footer[8..16], footer_magic))
        {
            return error.CorruptJournal;
        }
        scan.* = .{
            .offset = scan.offset + entry_header_len + len + entry_footer_len,
            .position = position,
            .checksum = checksum,
        };
        return .{ .position = position, .kind = kind, .payload = payload, .checksum = checksum };
    }
};

fn validate_options(identity: Identity, options: Options) !void {
    const zero: [16]u8 = @splat(0);
    if (std.mem.eql(u8, &identity.cluster, &zero) or std.mem.eql(u8, &identity.member, &zero)) {
        return error.InvalidJournalIdentity;
    }
    if (options.payload_bytes_max == 0 or options.payload_bytes_max > payload_bytes_limit) {
        return error.InvalidPayloadSize;
    }
    const minimum: u64 = file_header_len + entry_header_len +
        @as(u64, options.payload_bytes_max) + entry_footer_len;
    if (options.file_bytes_max < minimum or options.file_bytes_max > 64 * 1024 * 1024 * 1024) {
        return error.InvalidJournalLimit;
    }
}

const OpenMode = enum { keep, existing, create };

fn open_file(
    io: std.Io,
    parent: std.Io.Dir,
    name: []const u8,
    created: *bool,
    mode: OpenMode,
) !std.Io.File {
    if (mode == .existing) return parent.openFile(io, name, .{ .mode = .read_write });
    if (mode == .create) {
        const file = try parent.createFile(io, name, .{ .read = true, .exclusive = true });
        created.* = true;
        return file;
    }
    return parent.openFile(io, name, .{ .mode = .read_write }) catch |err| switch (err) {
        error.FileNotFound => blk: {
            const file = try parent.createFile(io, name, .{ .read = true, .exclusive = true });
            created.* = true;
            break :blk file;
        },
        else => return err,
    };
}

fn validate_anchor(anchor_value: Anchor) !void {
    if (anchor_value.position.index == 0) {
        if (anchor_value.position.term != 0 or anchor_value.checksum != 0) {
            return error.InvalidCommittedAnchor;
        }
    } else if (anchor_value.position.term == 0) return error.InvalidCommittedAnchor;
}

fn validate_position(previous: Position, next: Position) !void {
    if (previous.index == std.math.maxInt(u64)) return error.JournalIndexExhausted;
    if (next.index != previous.index + 1 or next.term == 0 or next.term < previous.term) {
        return error.InvalidJournalPosition;
    }
}

fn encode_file_header(identity: Identity, payload_max: u32) [file_header_len]u8 {
    var bytes: [file_header_len]u8 = @splat(0);
    @memcpy(bytes[0..8], file_magic);
    put(u32, &bytes, 8, format_version);
    put(u32, &bytes, 12, file_header_len);
    @memcpy(bytes[16..32], &identity.cluster);
    @memcpy(bytes[32..48], &identity.member);
    put(u32, &bytes, 48, payload_max);
    put(u64, &bytes, 56, Hash.hash(0, bytes[0..56]));
    return bytes;
}

fn write_file_header(
    io: std.Io,
    file: std.Io.File,
    identity: Identity,
    payload_max: u32,
    base: Anchor,
) !void {
    if (base.position.index == 0) {
        const header = encode_file_header(identity, payload_max);
        try file.writePositionalAll(io, &header, 0);
        return;
    }
    const header = encode_based_header(identity, payload_max, base);
    try file.writePositionalAll(io, &header, 0);
}

fn encode_based_header(
    identity: Identity,
    payload_max: u32,
    base: Anchor,
) [based_header_len]u8 {
    assert_msg(base.position.index > 0, "a based header needs a nonzero snapshot anchor");
    assert_msg(base.position.term > 0, "a snapshot anchor needs a real term");
    var bytes: [based_header_len]u8 = @splat(0);
    const prefix = encode_file_header(identity, payload_max);
    @memcpy(bytes[0..file_header_len], &prefix);
    put(u32, &bytes, 8, 2);
    put(u32, &bytes, 12, based_header_len);
    put(u64, &bytes, 56, Hash.hash(0, bytes[0..56]));
    put(u64, &bytes, 64, base.position.index);
    put(u64, &bytes, 72, base.position.term);
    put(u64, &bytes, 80, base.checksum);
    put(u64, &bytes, 88, Hash.hash(0, bytes[0..88]));
    return bytes;
}

fn encode_entry_header(
    position: Position,
    kind: Kind,
    payload: []const u8,
    previous_checksum: u64,
) [entry_header_len]u8 {
    assert_msg(payload.len > 0, "empty journal payload");
    assert_msg(payload.len <= payload_bytes_limit, "journal payload exceeds format limit");
    var bytes: [entry_header_len]u8 = @splat(0);
    @memcpy(bytes[0..8], entry_magic);
    put(u32, &bytes, 8, @intCast(payload.len));
    put(u32, &bytes, 12, @backingInt(kind));
    put(u64, &bytes, 16, position.index);
    put(u64, &bytes, 24, position.term);
    put(u64, &bytes, 32, previous_checksum);
    put(u64, &bytes, 40, Hash.hash(0, payload));
    put(u64, &bytes, 56, Hash.hash(0, bytes[0..56]));
    return bytes;
}

fn put(comptime T: type, bytes: []u8, offset: usize, value: T) void {
    std.mem.writeInt(T, bytes[offset..][0..@sizeOf(T)], value, .little);
}

fn get(comptime T: type, bytes: []const u8, offset: usize) T {
    return std.mem.readInt(T, bytes[offset..][0..@sizeOf(T)], .little);
}

const testing = std.testing;
const test_identity: Identity = .{ .cluster = @splat(1), .member = @splat(2) };
const test_options: Options = .{ .payload_bytes_max = 64, .file_bytes_max = 4096 };

const Fixture = struct {
    tmp: testing.TmpDir,
    path: []u8,
    io: std.Io,

    fn init(io: std.Io) !Fixture {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const path = try std.fmt.allocPrint(
            testing.allocator,
            ".zig-cache/tmp/{s}/replication.log",
            .{tmp.sub_path},
        );
        return .{ .tmp = tmp, .path = path, .io = io };
    }

    fn deinit(self: *Fixture) void {
        self.tmp.cleanup();
        testing.allocator.free(self.path);
    }

    fn open(self: *Fixture) !Journal {
        return Journal.open(testing.allocator, self.io, self.path, test_identity, test_options);
    }

    fn create_after(self: *Fixture, base: Anchor) !Journal {
        return Journal.create_after(
            testing.allocator,
            self.io,
            self.path,
            test_identity,
            test_options,
            base,
        );
    }

    fn open_after(self: *Fixture, protected: Anchor) !Journal {
        return Journal.open_protected(
            testing.allocator,
            self.io,
            self.path,
            test_identity,
            test_options,
            protected,
            std.math.maxInt(u64),
        );
    }

    fn write(self: *Fixture, bytes: []const u8) !void {
        const file = try std.Io.Dir.cwd().createFile(self.io, self.path, .{ .read = true });
        defer file.close(self.io);
        try file.writePositionalAll(self.io, bytes, 0);
    }

    fn read(self: *Fixture) ![]u8 {
        const file = try std.Io.Dir.cwd().openFile(self.io, self.path, .{});
        defer file.close(self.io);
        const len = (try file.stat(self.io)).size;
        const bytes = try testing.allocator.alloc(u8, @intCast(len));
        errdefer testing.allocator.free(bytes);
        try testing.expectEqual(bytes.len, try file.readPositionalAll(self.io, bytes, 0));
        return bytes;
    }

    fn seed(self: *Fixture) ![]u8 {
        var journal = try self.open();
        defer journal.close();
        try journal.append(.{ .index = 1, .term = 2 }, .outcome, "first");
        try journal.sync();
        try journal.append(.{ .index = 2, .term = 3 }, .transaction, "whole-txn");
        try journal.sync();
        return self.read();
    }
};

const ReplayCheck = struct {
    count: u64 = 0,

    fn apply(context: *anyopaque, entry: Entry) !void {
        const self: *@This() = @ptrCast(@alignCast(context));
        self.count += 1;
        try testing.expectEqual(self.count, entry.position.index);
        switch (self.count) {
            1 => {
                try testing.expectEqual(Kind.outcome, entry.kind);
                try testing.expectEqual(@as(u64, 2), entry.position.term);
                try testing.expectEqualStrings("first", entry.payload);
            },
            2 => {
                try testing.expectEqual(Kind.transaction, entry.kind);
                try testing.expectEqual(@as(u64, 3), entry.position.term);
                try testing.expectEqualStrings("whole-txn", entry.payload);
            },
            else => return error.UnexpectedEntry,
        }
    }
};

test "journal ordered outcomes survive reopen and repeated replay" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const image = try fixture.seed();
    defer testing.allocator.free(image);
    var journal = try fixture.open();
    defer journal.close();
    try testing.expectEqual(Position{ .index = 2, .term = 3 }, journal.durable);
    for (0..2) |_| {
        var check: ReplayCheck = .{};
        try journal.replay(&check, ReplayCheck.apply);
        try testing.expectEqual(@as(u64, 2), check.count);
    }
}

test "journal every byte cut exposes only complete outcomes and permits append" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const image = try fixture.seed();
    defer testing.allocator.free(image);
    const first_end = file_header_len + entry_header_len + "first".len + entry_footer_len;
    for (file_header_len..image.len + 1) |cut| {
        try fixture.write(image[0..cut]);
        var journal = try fixture.open();
        var check: ReplayCheck = .{};
        try journal.replay(&check, ReplayCheck.apply);
        const expected: u64 = if (cut == image.len) 2 else if (cut >= first_end) 1 else 0;
        try testing.expectEqual(expected, check.count);
        try testing.expectEqual(expected, journal.durable.index);
        const prefix_len = if (expected == 1) first_end else file_header_len;
        const clean_len = if (expected == 2) image.len else prefix_len;
        const actual_len = (try journal.file.stat(journal.io)).size;
        try testing.expectEqual(@as(u64, clean_len), actual_len);
        try journal.append(.{ .index = expected + 1, .term = 4 }, .transaction, "replacement");
        try journal.sync();
        journal.close();
        var reopened = try fixture.open();
        try testing.expectEqual(expected + 1, reopened.durable.index);
        reopened.close();
    }
}

test "journal flipped bytes are refused up to the committed anchor and torn after it" {
    // A complete frame with bad bytes is damage while the committed anchor is
    // still ahead, and a torn append once it is behind: past the anchor nothing
    // was acknowledged, and a crash can leave a full-length frame torn inside.
    //
    // Mutation check: return the error in recover regardless of `matched` and
    // the second open below fails with CorruptJournal.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const image = try fixture.seed();
    defer testing.allocator.free(image);
    const committed = blk: {
        var journal = try fixture.open();
        defer journal.close();
        break :blk try journal.anchor(2);
    };
    const second = file_header_len + entry_header_len + "first".len + entry_footer_len;
    for (file_header_len..image.len) |offset| {
        image[offset] ^= 1;
        try fixture.write(image);
        try testing.expectError(error.CorruptJournal, fixture.open_after(committed));
        // Damage before the anchor must not be silently truncated.
        const actual = try fixture.read();
        try testing.expectEqual(image.len, actual.len);
        testing.allocator.free(actual);

        // Nothing committed: the bad frame and everything after it go.
        var journal = try fixture.open();
        const kept: u64 = if (offset < second) 0 else 1;
        try testing.expectEqual(kept, journal.tail.position.index);
        journal.close();
        image[offset] ^= 1;
    }
}

test "journal short header identities and future version fail without rewriting" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const image = try fixture.seed();
    defer testing.allocator.free(image);
    for (0..file_header_len) |cut| {
        try fixture.write(image[0..cut]);
        try testing.expectError(error.InvalidJournalHeader, fixture.open());
    }
    try fixture.write(image);
    for ([_]Identity{
        .{ .cluster = @splat(3), .member = test_identity.member },
        .{ .cluster = test_identity.cluster, .member = @splat(3) },
    }) |identity| {
        try testing.expectError(error.JournalIdentityMismatch, Journal.open(
            testing.allocator,
            fixture.io,
            fixture.path,
            identity,
            test_options,
        ));
    }
    put(u32, image, 8, 3);
    put(u64, image, 56, Hash.hash(0, image[0..56]));
    try fixture.write(image);
    try testing.expectError(error.UnsupportedJournalVersion, fixture.open());
}

fn repair_entry_checksums(bytes: []u8) void {
    put(u64, bytes, 56, Hash.hash(0, bytes[0..56]));
    const footer_offset = entry_header_len + get(u32, bytes, 8);
    put(u64, bytes, footer_offset, Hash.hash(0, bytes[0..entry_header_len]));
}

test "journal valid checksums reject index gaps term regression and a broken chain" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const image = try fixture.seed();
    defer testing.allocator.free(image);
    const committed = blk: {
        var journal = try fixture.open();
        defer journal.close();
        break :blk try journal.anchor(2);
    };
    const second = file_header_len + entry_header_len + "first".len + entry_footer_len;
    const original = try testing.allocator.dupe(u8, image[second..]);
    defer testing.allocator.free(original);
    const edits = [_]struct { offset: usize, value: u64 }{
        .{ .offset = 16, .value = 4 },
        .{ .offset = 24, .value = 1 },
        .{ .offset = 24, .value = 0 },
        .{ .offset = 32, .value = 0 },
        .{ .offset = 48, .value = 1 },
    };
    for (edits) |edit| {
        @memcpy(image[second..], original);
        put(u64, image[second..], edit.offset, edit.value);
        repair_entry_checksums(image[second..]);
        try fixture.write(image);
        try testing.expectError(error.CorruptJournal, fixture.open_after(committed));
    }
}

test "journal invalid append and bounded capacity leave the valid handle unchanged" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var journal = try fixture.open();
    defer journal.close();
    for ([_]Position{
        .{ .index = 0, .term = 1 }, .{ .index = 2, .term = 1 }, .{ .index = 1, .term = 0 },
    }) |position| {
        try testing.expectError(error.InvalidJournalPosition, journal.append(
            position,
            .outcome,
            "value",
        ));
    }
    const large: [65]u8 = @splat(1);
    try testing.expectError(error.InvalidPayloadSize, journal.append(
        .{ .index = 1, .term = 1 },
        .transaction,
        &large,
    ));
    try testing.expectError(error.InvalidPayloadSize, journal.append(
        .{ .index = 1, .term = 1 },
        .outcome,
        "",
    ));
    journal.file_bytes_max = file_header_len + entry_header_len + 1 + entry_footer_len;
    try journal.append(.{ .index = 1, .term = 2 }, .outcome, "x");
    try testing.expectError(error.JournalFull, journal.append(
        .{ .index = 2, .term = 2 },
        .outcome,
        "y",
    ));
    try testing.expect(!journal.poisoned);
    try testing.expectEqual(@as(u64, 0), journal.durable.index);
    try journal.sync();
    try testing.expectEqual(@as(u64, 1), journal.durable.index);
}

test "journal reopening with larger buffers preserves the stored payload bound" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var first = try fixture.open();
    first.close();
    var journal = try Journal.open(testing.allocator, fixture.io, fixture.path, test_identity, .{
        .payload_bytes_max = 128,
        .file_bytes_max = 4096,
    });
    defer journal.close();
    const large: [65]u8 = @splat(1);
    try testing.expectError(error.InvalidPayloadSize, journal.append(
        .{ .index = 1, .term = 1 },
        .transaction,
        &large,
    ));
}

fn fail_sync(_: ?*anyopaque, _: std.Io.File) std.Io.File.SyncError!void {
    return error.InputOutput;
}

test "journal failed fsync cannot publish durability or be retried on the handle" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var journal = try fixture.open();
    try journal.append(.{ .index = 1, .term = 2 }, .outcome, "first");
    try journal.sync();
    try journal.append(.{ .index = 2, .term = 3 }, .transaction, "whole-txn");
    var vtable = fixture.io.vtable.*;
    vtable.fileSync = fail_sync;
    journal.io = .{ .userdata = fixture.io.userdata, .vtable = &vtable };
    try testing.expectError(error.InputOutput, journal.sync());
    try testing.expectEqual(@as(u64, 1), journal.durable.index);
    try testing.expectError(error.JournalPoisoned, journal.sync());
    try testing.expectError(error.JournalPoisoned, journal.append(
        .{ .index = 3, .term = 3 },
        .outcome,
        "forbidden",
    ));
    journal.close();
    // fsync failure is uncertain, not an undo. Reopen validates and syncs any complete entry.
    var reopened = try fixture.open();
    defer reopened.close();
    var check: ReplayCheck = .{};
    try reopened.replay(&check, ReplayCheck.apply);
    try testing.expectEqual(@as(u64, 2), check.count);
}

fn fail_write(
    _: ?*anyopaque,
    _: std.Io.File,
    _: []const u8,
    _: []const []const u8,
    _: usize,
    _: u64,
) std.Io.File.WritePositionalError!usize {
    return error.NoSpaceLeft;
}

test "journal failed write poisons the handle without advancing the tail" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var journal = try fixture.open();
    var vtable = fixture.io.vtable.*;
    vtable.fileWritePositional = fail_write;
    journal.io = .{ .userdata = fixture.io.userdata, .vtable = &vtable };
    try testing.expectError(error.NoSpaceLeft, journal.append(
        .{ .index = 1, .term = 2 },
        .outcome,
        "first",
    ));
    try testing.expectEqual(@as(u64, 0), journal.tail.position.index);
    try testing.expectError(error.JournalPoisoned, journal.sync());
    journal.close();
    var reopened = try fixture.open();
    defer reopened.close();
    try testing.expectEqual(@as(u64, 0), reopened.durable.index);
}

test "journal allocation failure happens before file creation" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var failing = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
    try testing.expectError(error.OutOfMemory, Journal.open(
        failing.allocator(),
        fixture.io,
        fixture.path,
        test_identity,
        test_options,
    ));
    try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(
        fixture.io,
        fixture.path,
        .{},
    ));
}

fn cancel_partial_write(
    userdata: ?*anyopaque,
    file: std.Io.File,
    header: []const u8,
    data: []const []const u8,
    splat: usize,
    offset: u64,
) std.Io.File.WritePositionalError!usize {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const base = threaded.io();
    const body_offset = file_header_len + entry_header_len;
    if (offset >= body_offset + 3) return error.Canceled;
    if (offset >= body_offset) {
        const partial = data[0][0..3];
        return base.vtable.fileWritePositional(userdata, file, header, &.{partial}, 1, offset);
    }
    return base.vtable.fileWritePositional(userdata, file, header, data, splat, offset);
}

test "journal cancellation after a partial write requires reopen and drops the torn outcome" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var journal = try fixture.open();
    var vtable = fixture.io.vtable.*;
    vtable.fileWritePositional = cancel_partial_write;
    journal.io = .{ .userdata = fixture.io.userdata, .vtable = &vtable };
    try testing.expectError(error.Canceled, journal.append(
        .{ .index = 1, .term = 2 },
        .transaction,
        "whole-txn",
    ));
    try testing.expectEqual(@as(u64, 0), journal.tail.position.index);
    try testing.expectEqual(
        @as(u64, file_header_len + entry_header_len + 3),
        (try journal.file.stat(journal.io)).size,
    );
    try testing.expectError(error.JournalPoisoned, journal.sync());
    journal.close();
    var reopened = try fixture.open();
    defer reopened.close();
    try testing.expectEqual(@as(u64, 0), reopened.durable.index);
    try testing.expectEqual(@as(u64, file_header_len), (try reopened.file.stat(reopened.io)).size);
    try reopened.append(.{ .index = 1, .term = 3 }, .transaction, "whole-txn");
    try reopened.sync();
}

test "journal options and opening bounds fail before changing existing bytes" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const image = try fixture.seed();
    defer testing.allocator.free(image);
    try testing.expectError(error.InvalidJournalIdentity, Journal.open(
        testing.allocator,
        fixture.io,
        fixture.path,
        .{ .cluster = @splat(0), .member = test_identity.member },
        test_options,
    ));
    for ([_]Options{
        .{ .payload_bytes_max = 0 }, .{ .payload_bytes_max = payload_bytes_limit + 1 },
    }) |options| {
        try testing.expectError(error.InvalidPayloadSize, Journal.open(
            testing.allocator,
            fixture.io,
            fixture.path,
            test_identity,
            options,
        ));
    }
    try testing.expectError(error.InvalidJournalLimit, Journal.open(
        testing.allocator,
        fixture.io,
        fixture.path,
        test_identity,
        .{ .payload_bytes_max = 64, .file_bytes_max = 1 },
    ));
    try testing.expectError(error.JournalFull, Journal.open(
        testing.allocator,
        fixture.io,
        fixture.path,
        test_identity,
        .{ .payload_bytes_max = 64, .file_bytes_max = 208 },
    ));
    const actual = try fixture.read();
    defer testing.allocator.free(actual);
    try testing.expectEqualSlices(u8, image, actual);
}

test "journal protected recovery validates anchors before repairing a short tail" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const image = try fixture.seed();
    defer testing.allocator.free(image);
    var log = try fixture.open();
    const committed = try log.anchor(2);
    log.close();
    const cut = image.len - 3;
    try fixture.write(image[0..cut]);
    try testing.expectError(error.CommittedAnchorMissing, Journal.open_protected(
        testing.allocator,
        fixture.io,
        fixture.path,
        test_identity,
        test_options,
        committed,
        3,
    ));
    const unchanged = try fixture.read();
    defer testing.allocator.free(unchanged);
    try testing.expectEqualSlices(u8, image[0..cut], unchanged);
    try fixture.write(image);
    var wrong = committed;
    wrong.checksum ^= 1;
    try testing.expectError(error.CommittedAnchorMismatch, Journal.open_protected(
        testing.allocator,
        fixture.io,
        fixture.path,
        test_identity,
        test_options,
        wrong,
        3,
    ));
    try testing.expectError(error.JournalTermAheadOfState, Journal.open_protected(
        testing.allocator,
        fixture.io,
        fixture.path,
        test_identity,
        test_options,
        .{},
        2,
    ));
}

test "journal protects exact durable anchors and replaces only the losing suffix" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var log = try fixture.open();
    try log.append(.{ .index = 1, .term = 1 }, .outcome, "kept");
    const first = try log.anchor(1);
    try testing.expectError(error.AnchorNotDurable, log.protect(first));
    try log.sync();
    var wrong = first;
    wrong.position.term = 2;
    try testing.expectError(error.CommittedAnchorMismatch, log.protect(wrong));
    try log.protect(first);
    try log.append(.{ .index = 2, .term = 2 }, .outcome, "losing");
    try log.sync();
    try testing.expectError(error.CommittedPrefixProtected, log.truncate_after(0));
    try testing.expectError(error.CommittedPrefixProtected, log.protect(.{}));
    try testing.expectError(error.JournalPositionMissing, log.truncate_after(3));
    try log.truncate_after(1);
    try testing.expectEqual(@as(u64, 1), log.durable.index);
    try log.append(.{ .index = 2, .term = 3 }, .transaction, "replacement");
    try log.sync();
    log.close();
    log = try Journal.open_protected(
        testing.allocator,
        fixture.io,
        fixture.path,
        test_identity,
        test_options,
        first,
        3,
    );
    defer log.close();
    try testing.expectEqualStrings("replacement", (try log.read(2)).payload);
    try testing.expectError(error.CommittedPrefixProtected, log.truncate_after(0));
}

fn fail_set_length(_: ?*anyopaque, _: std.Io.File, _: u64) std.Io.File.SetLengthError!void {
    return error.InputOutput;
}

test "journal truncate or sync failure poisons without publishing a shortened durable tail" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    for (0..2) |stage| {
        var fixture = try Fixture.init(threaded.io());
        defer fixture.deinit();
        const image = try fixture.seed();
        defer testing.allocator.free(image);
        var log = try fixture.open();
        const first = try log.anchor(1);
        try log.protect(first);
        var vtable = fixture.io.vtable.*;
        if (stage == 0) vtable.fileSetLength = fail_set_length else vtable.fileSync = fail_sync;
        log.io = .{ .userdata = fixture.io.userdata, .vtable = &vtable };
        try testing.expectError(error.InputOutput, log.truncate_after(1));
        try testing.expectEqual(@as(u64, 2), log.durable.index);
        try testing.expectError(error.JournalPoisoned, log.anchor(1));
        log.close();
        log = try Journal.open_protected(
            testing.allocator,
            fixture.io,
            fixture.path,
            test_identity,
            test_options,
            first,
            3,
        );
        try testing.expectEqual(@as(u64, if (stage == 0) 2 else 1), log.durable.index);
        log.close();
    }
}

const ReadCounter = struct {
    io: std.Io,
    bytes: usize = 0,
    calls: usize = 0,

    fn read(
        userdata: ?*anyopaque,
        file: std.Io.File,
        data: []const []u8,
        offset: u64,
    ) std.Io.File.ReadPositionalError!usize {
        const self: *ReadCounter = @ptrCast(@alignCast(userdata.?));
        const count = try self.io.vtable.fileReadPositional(self.io.userdata, file, data, offset);
        self.bytes += count;
        self.calls += 1;
        return count;
    }
};

fn measure_sparse_lookup(log: *Journal) !void {
    const io = log.io;
    const boundary_count = log.boundary_count;
    defer log.io = io;
    defer log.boundary_count = boundary_count;
    var counter: ReadCounter = .{ .io = io };
    var vtable = io.vtable.*;
    vtable.fileReadPositional = ReadCounter.read;
    log.io = .{ .userdata = &counter, .vtable = &vtable };
    const indexed = try log.anchor(10000);
    const indexed_bytes = counter.bytes;
    const indexed_calls = counter.calls;
    counter.bytes = 0;
    counter.calls = 0;
    log.boundary_count = 1; // A/B: same file and lookup, only sparse boundaries disabled.
    const linear = try log.anchor(10000);
    try testing.expectEqualDeep(linear, indexed);
    try testing.expect(indexed_bytes <= sparse_stride_bytes + entry_header_len + 64 +
        entry_footer_len);
    try testing.expect(indexed_bytes * 10 < counter.bytes);
    std.debug.print("lookup A/B: indexed {d} bytes/{d} reads; linear {d} bytes/{d} reads\n", .{
        indexed_bytes, indexed_calls, counter.bytes, counter.calls,
    });
}

test "journal sparse lookup and suffix replacement cross derived index boundaries" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const options: Options = .{ .payload_bytes_max = 64, .file_bytes_max = 2 * 1024 * 1024 };
    var log = try Journal.open(testing.allocator, fixture.io, fixture.path, test_identity, options);
    for (1..10001) |index| try log.append(.{ .index = index, .term = 1 }, .outcome, "value");
    try log.sync();
    try testing.expect(log.boundary_count > 10);
    try measure_sparse_lookup(&log);
    const protected = try log.anchor(100);
    try log.protect(protected);
    for ([_]u64{ 1, 100, 800, 1000, 9000, 10000 }) |index| {
        const entry = try log.read(index);
        try testing.expectEqual(index, entry.position.index);
        try testing.expectEqualStrings("value", entry.payload);
    }
    try log.truncate_after(900);
    try testing.expect(log.boundary_count <= 2);
    for (901..2001) |index| try log.append(.{ .index = index, .term = 2 }, .outcome, "new");
    try log.sync();
    log.close();
    log = try Journal.open_protected(
        testing.allocator,
        fixture.io,
        fixture.path,
        test_identity,
        options,
        protected,
        2,
    );
    defer log.close();
    try testing.expectEqualStrings("value", (try log.read(900)).payload);
    try testing.expectEqualStrings("new", (try log.read(901)).payload);
    try testing.expectEqualStrings("new", (try log.read(2000)).payload);
}

test "journal sparse index allocation failure precedes file creation" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    var failing = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 1 });
    try testing.expectError(error.OutOfMemory, Journal.open(
        failing.allocator(),
        fixture.io,
        fixture.path,
        test_identity,
        test_options,
    ));
    try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(
        fixture.io,
        fixture.path,
        .{},
    ));
}

const BasedReplay = struct {
    next: u64,
    count: u64 = 0,

    fn apply(context: *anyopaque, entry: Entry) !void {
        const self: *@This() = @ptrCast(@alignCast(context));
        try testing.expectEqual(self.next, entry.position.index);
        self.next += 1;
        self.count += 1;
    }
};

test "journal sequential suffix starts strictly after an exact anchor" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const image = try fixture.seed();
    defer testing.allocator.free(image);
    var log = try fixture.open();
    defer log.close();
    const first = try log.anchor(1);
    var check: BasedReplay = .{ .next = 2 };
    try log.replay_after(first, &check, BasedReplay.apply);
    try testing.expectEqual(@as(u64, 1), check.count);
    const last = try log.anchor(2);
    check = .{ .next = 3 };
    try log.replay_after(last, &check, BasedReplay.apply);
    try testing.expectEqual(@as(u64, 0), check.count);
    var wrong = first;
    wrong.checksum ^= 1;
    try testing.expectError(error.CommittedAnchorMismatch, log.replay_after(
        wrong,
        &check,
        BasedReplay.apply,
    ));
    wrong = first;
    wrong.position.term += 1;
    try testing.expectError(error.CommittedAnchorMismatch, log.replay_after(
        wrong,
        &check,
        BasedReplay.apply,
    ));
    try testing.expectEqual(@as(u64, 0), check.count);
    try testing.expect(!log.poisoned);
}

test "journal sequential suffix respects retired snapshot bases" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const base: Anchor = .{ .position = .{ .index = 8000, .term = 4 }, .checksum = 1234 };
    var log = try fixture.create_after(base);
    defer log.close();
    try log.append(.{ .index = 8001, .term = 5 }, .noop, "retained");
    try log.sync();
    var check: BasedReplay = .{ .next = 8001 };
    try log.replay_after(base, &check, BasedReplay.apply);
    try testing.expectEqual(@as(u64, 1), check.count);
    check = .{ .next = 8001 };
    try testing.expectError(error.JournalPositionMissing, log.replay_after(
        .{},
        &check,
        BasedReplay.apply,
    ));
    var wrong = base;
    wrong.checksum ^= 1;
    try testing.expectError(error.CommittedAnchorMismatch, log.replay_after(
        wrong,
        &check,
        BasedReplay.apply,
    ));
    try testing.expectEqual(@as(u64, 0), check.count);
    try testing.expect(!log.poisoned);
}

test "journal sequential suffix validates complete later frames without repairing them" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const image = try fixture.seed();
    defer testing.allocator.free(image);
    var log = try fixture.open();
    defer log.close();
    const first = try log.anchor(1);
    const second_payload = file_header_len + entry_header_len + "first".len +
        entry_footer_len + entry_header_len;
    try log.file.writePositionalAll(log.io, "!", second_payload);
    const before = try fixture.read();
    defer testing.allocator.free(before);
    var check: BasedReplay = .{ .next = 2 };
    try testing.expectError(error.CorruptJournal, log.replay_after(
        first,
        &check,
        BasedReplay.apply,
    ));
    try testing.expectEqual(@as(u64, 0), check.count);
    try testing.expect(log.poisoned);
    const after = try fixture.read();
    defer testing.allocator.free(after);
    try testing.expectEqualSlices(u8, before, after);
}

test "journal sequential suffix preserves callback errors and permits retry" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const image = try fixture.seed();
    defer testing.allocator.free(image);
    var log = try fixture.open();
    defer log.close();
    const first = try log.anchor(1);
    const Callback = struct {
        fn fail(context: *anyopaque, entry: Entry) !void {
            const count: *u64 = @ptrCast(@alignCast(context));
            try testing.expectEqual(@as(u64, 2), entry.position.index);
            count.* += 1;
            return error.SessionBusy;
        }
    };
    var count: u64 = 0;
    try testing.expectError(error.SessionBusy, log.replay_after(first, &count, Callback.fail));
    try testing.expectEqual(@as(u64, 1), count);
    try testing.expect(!log.poisoned);
    var check: BasedReplay = .{ .next = 2 };
    try log.replay_after(first, &check, BasedReplay.apply);
    try testing.expectEqual(@as(u64, 1), check.count);
}

test "journal snapshot tail preserves anchors and leaves the original history intact" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var source_fixture = try Fixture.init(threaded.io());
    defer source_fixture.deinit();
    const original = try source_fixture.seed();
    defer testing.allocator.free(original);
    var source = try source_fixture.open();
    defer source.close();
    const base = try source.anchor(1);
    const last = try source.anchor(2);
    try source.protect(last);
    var target_fixture = try Fixture.init(threaded.io());
    defer target_fixture.deinit();
    var target = try target_fixture.create_after(base);
    try source.copy_tail(&target);
    try testing.expectEqualDeep(last, try target.anchor(2));
    try testing.expectEqualDeep(base, try target.anchor(1));
    try testing.expectError(error.JournalPositionMissing, target.anchor(0));
    try testing.expectError(error.JournalPositionMissing, target.read(1));
    const copied = try target_fixture.read();
    defer testing.allocator.free(copied);
    const original_offset = file_header_len + entry_header_len + "first".len + entry_footer_len;
    try testing.expectEqualSlices(u8, original[original_offset..], copied[based_header_len..]);
    target.close();
    target = try target_fixture.open_after(last);
    defer target.close();
    var replay: BasedReplay = .{ .next = 2 };
    try target.replay(&replay, BasedReplay.apply);
    try testing.expectEqual(@as(u64, 1), replay.count);
    try testing.expectError(error.CommittedPrefixProtected, target.truncate_after(1));
    const unchanged = try source_fixture.read();
    defer testing.allocator.free(unchanged);
    try testing.expectEqualSlices(u8, original, unchanged);
}

test "journal snapshot base supports empty tails truncation and subsequent append" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const base: Anchor = .{ .position = .{ .index = 8000, .term = 4 }, .checksum = 1234 };
    var log = try fixture.create_after(base);
    try testing.expectEqualDeep(base.position, log.durable);
    try testing.expectEqual(@as(u64, based_header_len), log.tail.offset);
    try testing.expectError(error.InvalidJournalPosition, log.append(
        .{ .index = 1, .term = 5 },
        .outcome,
        "wrong origin",
    ));
    try log.append(.{ .index = 8001, .term = 4 }, .outcome, "losing");
    try log.sync();
    try log.truncate_after(8000);
    try testing.expectEqual(@as(u64, based_header_len), log.tail.offset);
    try log.append(.{ .index = 8001, .term = 5 }, .outcome, "replacement");
    try log.sync();
    const last = try log.anchor(8001);
    log.close();
    log = try fixture.open_after(base);
    defer log.close();
    try testing.expectEqualDeep(last, try log.anchor(8001));
    try testing.expectEqualStrings("replacement", (try log.read(8001)).payload);
    try log.truncate_after(8000);
    var replay: BasedReplay = .{ .next = 8001 };
    try log.replay(&replay, BasedReplay.apply);
    try testing.expectEqual(@as(u64, 0), replay.count);
}

fn check_based_cut(fixture: *Fixture, image: []const u8, base: Anchor, cut: usize) !void {
    try fixture.write(image[0..cut]);
    if (cut < based_header_len) {
        try testing.expectError(error.InvalidJournalHeader, fixture.open_after(base));
        const unchanged = try fixture.read();
        defer testing.allocator.free(unchanged);
        try testing.expectEqual(cut, unchanged.len);
        return;
    }
    var log = try fixture.open_after(base);
    defer log.close();
    const expected = base.position.index + @as(u64, if (cut == image.len) 1 else 0);
    try testing.expectEqual(expected, log.durable.index);
    try log.append(.{ .index = expected + 1, .term = 6 }, .outcome, "after crash");
    try log.sync();
}

test "journal snapshot header and every torn tail cut recover only complete entries" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const base: Anchor = .{ .position = .{ .index = 91, .term = 5 }, .checksum = 981 };
    var log = try fixture.create_after(base);
    try log.append(.{ .index = 92, .term = 5 }, .transaction, "whole-txn");
    try log.sync();
    log.close();
    const image = try fixture.read();
    defer testing.allocator.free(image);
    for (0..image.len + 1) |cut| try check_based_cut(&fixture, image, base, cut);
}

test "journal snapshot base identity and protected anchor are checked before tail repair" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const base: Anchor = .{ .position = .{ .index = 91, .term = 5 }, .checksum = 981 };
    var log = try fixture.create_after(base);
    try log.append(.{ .index = 92, .term = 5 }, .transaction, "whole-txn");
    try log.sync();
    const last = try log.anchor(92);
    log.close();
    const image = try fixture.read();
    defer testing.allocator.free(image);
    try fixture.write(image[0 .. image.len - 1]);
    var wrong = base;
    wrong.checksum ^= 1;
    try testing.expectError(error.CommittedAnchorMismatch, fixture.open_after(wrong));
    try testing.expectError(error.CommittedAnchorMissing, fixture.open_after(.{}));
    try testing.expectError(error.CommittedAnchorMissing, fixture.open_after(last));
    try testing.expectError(error.JournalTermAheadOfState, Journal.open_protected(
        testing.allocator,
        fixture.io,
        fixture.path,
        test_identity,
        test_options,
        base,
        4,
    ));
    const unchanged = try fixture.read();
    defer testing.allocator.free(unchanged);
    try testing.expectEqualSlices(u8, image[0 .. image.len - 1], unchanged);
}

test "journal snapshot header refuses every flipped byte and impossible checksummed bases" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const base: Anchor = .{ .position = .{ .index = 91, .term = 5 }, .checksum = 981 };
    const original = encode_based_header(test_identity, test_options.payload_bytes_max, base);
    for (0..based_header_len) |offset| {
        var bytes = original;
        bytes[offset] ^= 1;
        try fixture.write(&bytes);
        try testing.expectError(error.InvalidJournalHeader, fixture.open_after(base));
    }
    for ([_]usize{ 64, 72 }) |offset| {
        var bytes = original;
        put(u64, &bytes, offset, 0);
        put(u64, &bytes, 88, Hash.hash(0, bytes[0..88]));
        try fixture.write(&bytes);
        try testing.expectError(error.InvalidJournalHeader, fixture.open_after(base));
    }
}

test "journal snapshot copy rejects uncommitted bases and isolates failed target sync" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var fixture = try Fixture.init(threaded.io());
    defer fixture.deinit();
    const image = try fixture.seed();
    defer testing.allocator.free(image);
    var source = try fixture.open();
    defer source.close();
    var target_fixture = try Fixture.init(threaded.io());
    defer target_fixture.deinit();
    const base = try source.anchor(1);
    var target = try target_fixture.create_after(base);
    defer target.close();
    try testing.expectError(error.SnapshotNotCommitted, source.copy_tail(&target));
    try testing.expectEqualDeep(base.position, target.tail.position);
    try source.protect(base);
    var vtable = fixture.io.vtable.*;
    vtable.fileSync = fail_sync;
    target.io = .{ .userdata = fixture.io.userdata, .vtable = &vtable };
    try testing.expectError(error.InputOutput, source.copy_tail(&target));
    try testing.expect(target.poisoned);
    try testing.expect(!source.poisoned);
    try testing.expectEqualDeep(base.position, target.durable);
    const unchanged = try fixture.read();
    defer testing.allocator.free(unchanged);
    try testing.expectEqualSlices(u8, image, unchanged);
}

test "journal repeated snapshot cuts retain sparse lookup and a replaceable losing suffix" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var first_fixture = try Fixture.init(threaded.io());
    defer first_fixture.deinit();
    var second_fixture = try Fixture.init(threaded.io());
    defer second_fixture.deinit();
    const options: Options = .{ .payload_bytes_max = 64, .file_bytes_max = 2 * 1024 * 1024 };
    const base: Anchor = .{ .position = .{ .index = 1000000, .term = 4 }, .checksum = 1234 };
    var first = try Journal.create_after(
        testing.allocator,
        first_fixture.io,
        first_fixture.path,
        test_identity,
        options,
        base,
    );
    defer first.close();
    for (1000001..1010001) |index| {
        try first.append(.{ .index = index, .term = 4 }, .outcome, "retained");
    }
    try first.sync();
    const cut = try first.anchor(1008000);
    try first.protect(cut);
    var second = try Journal.create_after(
        testing.allocator,
        second_fixture.io,
        second_fixture.path,
        test_identity,
        options,
        cut,
    );
    try first.copy_tail(&second);
    try testing.expect(second.boundary_count > 1);
    try testing.expect(second.tail.offset < first.tail.offset / 3);
    for ([_]u64{ 1008001, 1008800, 1009000, 1010000 }) |index| {
        try testing.expectEqualDeep(try first.anchor(index), try second.anchor(index));
    }
    const committed = try second.anchor(1008500);
    try second.protect(committed);
    try second.truncate_after(1009000);
    try second.append(.{ .index = 1009001, .term = 5 }, .outcome, "new branch");
    try second.sync();
    second.close();
    second = try Journal.open_protected(
        testing.allocator,
        second_fixture.io,
        second_fixture.path,
        test_identity,
        options,
        committed,
        5,
    );
    defer second.close();
    try testing.expectEqualStrings("new branch", (try second.read(1009001)).payload);
    try testing.expectError(error.JournalPositionMissing, second.read(1009002));
    var third_fixture = try Fixture.init(threaded.io());
    defer third_fixture.deinit();
    var third = try third_fixture.create_after(committed);
    defer third.close();
    // This smaller tail fits the ordinary 4 KiB fixture bound only after the cut.
    try testing.expectError(error.JournalFull, second.copy_tail(&third));
    try testing.expectEqualDeep(committed.position, third.tail.position);
}
