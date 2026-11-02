//! Durable local snapshot publication. The active journal's checksummed base
//! selects an immutable archive; term/vote/commit state is never rewritten.
//! One owner serializes methods and holds the ledger lock during publish().
//! Candidate production/semantic validation belongs to the committed builder.
const std = @import("std");
const archive = @import("repl_snapshot.zig");
const journal = @import("repl_journal.zig");
const ledger_mod = @import("repl_ledger.zig");
const assert = @import("assert.zig").assert;

pub const pending_name = "snapshot.pending";
pub const tail_name = "replication.snapshot-tail";
pub const name_bytes_max = 96;
pub const default_bytes_max: u64 = 128 * 1024 * 1024 * 1024;

pub const Phase = enum {
    archive_synced,
    archive_installed,
    archive_durable,
    tail_synced,
    journal_installed,
    journal_durable,
};

/// Optional observation/fault boundary for process-crash and I/O-error gates.
pub const Observer = struct {
    context: *anyopaque,
    observe: *const fn (*anyopaque, Phase) anyerror!void,
};

pub const Prepared = struct {
    owner: *Store,
    io: std.Io,
    file: std.Io.File,
    descriptor: archive.Descriptor,
    slot: usize,

    pub fn close(self: *Prepared) void {
        assert(self.owner.prepared_count > 0);
        assert(self.slot < self.owner.pins.len);
        assert(std.meta.eql(self.owner.pins[self.slot].?, self.descriptor.base));
        self.file.close(self.io);
        self.owner.pins[self.slot] = null;
        self.owner.prepared_count -= 1;
        self.* = undefined;
    }
};

/// Reader owns its handle and borrows Store.buffer until closed. Consume or
/// close it before reusing Store methods that need that buffer.
pub const Opened = struct {
    ledger: ledger_mod.Ledger,
    reader: ?archive.Reader,
};

pub const Store = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    directory_path: []u8,
    directory: std.Io.Dir,
    pending_path: []u8,
    tail_path: []u8,
    buffer: []u8,
    bytes_max: u64,
    prepared_count: u32 = 0,
    pins: [2]?journal.Anchor = .{ null, null },
    observer: ?Observer = null,

    /// The directory must already exist. Use this same spelling when opening
    /// its Ledger, so publication cannot accidentally switch another directory.
    pub fn init(
        gpa: std.mem.Allocator,
        io: std.Io,
        directory_path: []const u8,
        bytes_max: u64,
    ) !Store {
        if (bytes_max < archive.header_len + archive.frame_header_len + 1) {
            return error.InvalidSnapshotLimit;
        }
        const path = try gpa.dupe(u8, directory_path);
        errdefer gpa.free(path);
        const pending = try std.fmt.allocPrint(gpa, "{s}/{s}", .{ path, pending_name });
        errdefer gpa.free(pending);
        const tail = try std.fmt.allocPrint(gpa, "{s}/{s}", .{ path, tail_name });
        errdefer gpa.free(tail);
        const buffer = try gpa.alloc(u8, journal.payload_bytes_limit);
        errdefer gpa.free(buffer);
        const directory = try std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true });
        return .{
            .gpa = gpa,
            .io = io,
            .directory_path = path,
            .directory = directory,
            .pending_path = pending,
            .tail_path = tail,
            .buffer = buffer,
            .bytes_max = bytes_max,
        };
    }

    pub fn deinit(self: *Store) void {
        assert(self.prepared_count == 0);
        self.directory.close(self.io);
        self.gpa.free(self.buffer);
        self.gpa.free(self.tail_path);
        self.gpa.free(self.pending_path);
        self.gpa.free(self.directory_path);
        self.* = undefined;
    }

    /// Validates and durably names the staging image without taking the ledger
    /// lock or replacing active history. The owner must supply a certified
    /// committed Engine image, not arbitrary codec frames or client intent.
    pub fn prepare(self: *Store, cluster: [16]u8) !Prepared {
        const slot = try self.free_slot();
        var reader = try archive.Reader.open(
            self.io,
            self.pending_path,
            cluster,
            self.buffer,
            self.bytes_max,
        );
        var reader_owned = true;
        errdefer if (reader_owned) reader.close();
        try reader.descriptor.require_base(null);
        try reader.file.sync(self.io);
        try self.observe(.archive_synced);
        var name: [name_bytes_max]u8 = undefined;
        const final_name = try archive_name(&name, reader.descriptor.base);
        const existing = try self.reuse_existing(cluster, final_name, reader.descriptor);
        if (existing) |value| {
            reader.close();
            reader = value;
            try self.remove_staging(pending_name);
        } else {
            try self.directory.renamePreserve(pending_name, self.directory, final_name, self.io);
        }
        try self.observe(.archive_installed);
        try self.sync_directory();
        try self.observe(.archive_durable);
        self.prepared_count += 1;
        self.pins[slot] = reader.descriptor.base;
        reader_owned = false;
        return .{
            .owner = self,
            .io = self.io,
            .file = reader.file,
            .descriptor = reader.descriptor,
            .slot = slot,
        };
    }

    /// Caller holds exclusive ledger ownership throughout this method. The
    /// durable voter store is unchanged, including its nominated commit C.
    pub fn publish(self: *Store, ledger: *ledger_mod.Ledger, prepared: *const Prepared) !void {
        const saved = try self.check_publication(ledger, prepared);
        try self.remove_staging(tail_name);
        var tail = try journal.Journal.create_after(
            ledger.journal.gpa,
            self.io,
            self.tail_path,
            ledger.journal.identity,
            .{
                .payload_bytes_max = ledger.journal.payload_bytes_max,
                .file_bytes_max = ledger.journal.file_bytes_max,
            },
            prepared.descriptor.base,
        );
        var tail_owned = true;
        errdefer if (tail_owned) tail.close();
        try ledger.journal.copy_tail(&tail);
        try tail.protect(saved.state.committed);
        try self.observe(.tail_synced);
        // Once rename is attempted, an error cannot prove which pathname is
        // durable. Never keep appending to the possibly unlinked old handle.
        errdefer ledger.fenced = true;
        try self.directory.rename(tail_name, self.directory, ledger_mod.journal_name, self.io);
        try self.observe(.journal_installed);
        try self.sync_directory();
        try self.observe(.journal_durable);
        var old = ledger.journal;
        ledger.journal = tail;
        tail_owned = false;
        old.close();
        assert(std.meta.eql(ledger.journal.protected, saved.state.committed));
        assert(std.meta.eql((try ledger.snapshot()), saved));
    }

    /// Validates the selected archive before Journal recovery can repair a tail.
    /// The validation callback is borrowed only during this call.
    pub fn open_ledger(
        self: *Store,
        identity: journal.Identity,
        options: journal.Options,
    ) !ledger_mod.Ledger {
        var opened = try self.open_with_archive(identity, options);
        if (opened.reader) |*reader| reader.close();
        return opened.ledger;
    }

    /// Retains the already validated image for config loading and Engine open,
    /// avoiding repeated full-file validation of a large base at startup.
    pub fn open_with_archive(
        self: *Store,
        identity: journal.Identity,
        options: journal.Options,
    ) !Opened {
        if (options.validate_base != null) return error.SnapshotValidatorConflict;
        var context: Validation = .{ .store = self, .cluster = identity.cluster };
        errdefer if (context.reader) |*reader| reader.close();
        var checked = options;
        checked.validate_base = .{ .context = &context, .validate = Validation.validate };
        const ledger = try ledger_mod.Ledger.open(
            self.gpa,
            self.io,
            self.directory_path,
            identity,
            checked,
        );
        return .{ .ledger = ledger, .reader = context.reader };
    }

    /// The caller owns the Reader and its buffer. The immutable file handle
    /// remains usable even if a later generation retires its old pathname.
    pub fn open_archive(
        self: *Store,
        base: journal.Anchor,
        cluster: [16]u8,
        buffer: []u8,
    ) !archive.Reader {
        var name: [name_bytes_max]u8 = undefined;
        const basename = try archive_name(&name, base);
        const path = try std.fmt.allocPrint(
            self.gpa,
            "{s}/{s}",
            .{ self.directory_path, basename },
        );
        defer self.gpa.free(path);
        var reader = try archive.Reader.open(self.io, path, cluster, buffer, self.bytes_max);
        errdefer reader.close();
        try reader.descriptor.require_base(base);
        return reader;
    }

    /// Only reserved, unpublished staging names; never active archives/history.
    /// No builder may still be using these names when its owner calls this.
    pub fn discard_staging(self: *Store) !void {
        try self.remove_staging(pending_name);
        try self.remove_staging(tail_name);
        try self.sync_directory();
    }

    /// Remove only canonical owned archives that are neither active nor held
    /// by a prepared publisher. Open reader handles still pin their inodes.
    /// A fenced owner cannot decide which base is active and must reopen first.
    pub fn prune_archives(self: *Store, ledger: *ledger_mod.Ledger) !u64 {
        try self.owns(ledger);
        const active = ledger.journal.base;
        if (active.position.index > 0) {
            var reader = try self.open_archive(
                active,
                ledger.journal.identity.cluster,
                self.buffer,
            );
            reader.close();
        }
        return self.prune_unpinned(active);
    }

    /// `prune_archives` for a ledger this Store opened through
    /// `open_with_archive`, which has already read and hashed the active base.
    /// At startup the second validation was another full read of a multi-GB
    /// image before the member could serve.
    pub fn prune_opened(self: *Store, ledger: *ledger_mod.Ledger) !u64 {
        try self.owns(ledger);
        return self.prune_unpinned(ledger.journal.base);
    }

    fn owns(self: *Store, ledger: *ledger_mod.Ledger) !void {
        _ = try ledger.snapshot();
        if (!std.mem.eql(u8, self.directory_path, ledger.directory_path)) {
            return error.SnapshotDirectoryMismatch;
        }
    }

    /// Immediately after publication the Prepared handle already validates and
    /// pins this exact immutable base. Avoid rescanning a multi-GB image while
    /// holding the live ledger lock. No uncertain publication may reach here.
    pub fn prune_published(
        self: *Store,
        ledger: *ledger_mod.Ledger,
        prepared: *const Prepared,
    ) !u64 {
        _ = try ledger.snapshot();
        if (prepared.owner != self or
            !std.mem.eql(u8, self.directory_path, ledger.directory_path))
        {
            return error.SnapshotDirectoryMismatch;
        }
        if (!std.meta.eql(prepared.descriptor.base, ledger.journal.base)) {
            return error.SnapshotAnchorMismatch;
        }
        return self.prune_unpinned(ledger.journal.base);
    }

    /// Consumes the handle on every path. A job refused by a new transfer pin
    /// must not accumulate one unused durable archive per retry. Caller holds
    /// the ledger lock and serializes Store use; other prepared pins are kept.
    pub fn release_prepared(self: *Store, ledger: *ledger_mod.Ledger, prepared: *Prepared) !void {
        defer prepared.close();
        _ = try ledger.snapshot();
        if (prepared.owner != self or
            !std.mem.eql(u8, self.directory_path, ledger.directory_path))
        {
            return error.SnapshotDirectoryMismatch;
        }
        const base = prepared.descriptor.base;
        if (std.meta.eql(base, ledger.journal.base)) return;
        for (self.pins, 0..) |pin, index| {
            if (index == prepared.slot) continue;
            if (pin) |other| if (std.meta.eql(other, base)) return;
        }
        var buffer: [name_bytes_max]u8 = undefined;
        try self.remove_staging(try archive_name(&buffer, base));
        try self.sync_directory();
    }

    fn prune_unpinned(self: *Store, active: journal.Anchor) !u64 {
        var iterator = self.directory.iterate();
        var removed: u64 = 0;
        while (try iterator.next(self.io)) |entry| {
            if (entry.kind != .file) continue;
            const base = parse_archive_name(entry.name) orelse continue;
            if (std.meta.eql(base, active) or self.is_pinned(base)) continue;
            try self.directory.deleteFile(self.io, entry.name);
            removed += 1;
        }
        if (removed > 0) try self.sync_directory();
        return removed;
    }

    fn check_publication(
        self: *Store,
        ledger: *ledger_mod.Ledger,
        prepared: *const Prepared,
    ) !@import("repl_state.zig").Snapshot {
        const saved = try ledger.snapshot();
        if (prepared.owner != self or
            !std.mem.eql(u8, self.directory_path, ledger.directory_path))
        {
            return error.SnapshotDirectoryMismatch;
        }
        const image = prepared.descriptor;
        if (!std.mem.eql(u8, &image.identity.cluster, &ledger.journal.identity.cluster)) {
            return error.SnapshotIdentityMismatch;
        }
        if (image.base.position.index <= ledger.journal.base.position.index) {
            return error.SnapshotBaseNotAdvanced;
        }
        if (image.base.position.index > saved.state.committed.position.index) {
            return error.SnapshotNotCommitted;
        }
        if (!std.meta.eql(try ledger.journal.anchor(image.base.position.index), image.base)) {
            return error.SnapshotAnchorMismatch;
        }
        if (!std.meta.eql(ledger.journal.tail.position, ledger.journal.durable)) {
            return error.UndurableJournalTail;
        }
        if (!std.meta.eql(ledger.journal.protected, saved.state.committed)) {
            return error.CommittedAnchorMismatch;
        }
        return saved;
    }

    fn reuse_existing(
        self: *Store,
        cluster: [16]u8,
        name: []const u8,
        descriptor: archive.Descriptor,
    ) !?archive.Reader {
        const path = try std.fmt.allocPrint(self.gpa, "{s}/{s}", .{ self.directory_path, name });
        defer self.gpa.free(path);
        var reader = archive.Reader.open(
            self.io,
            path,
            cluster,
            self.buffer,
            self.bytes_max,
        ) catch |err|
            switch (err) {
                error.FileNotFound => return null,
                else => return err,
            };
        errdefer reader.close();
        var comparable = reader.descriptor;
        comparable.identity.snapshot = descriptor.identity.snapshot;
        if (!std.meta.eql(comparable, descriptor)) return error.SnapshotConflict;
        try reader.file.sync(self.io);
        return reader;
    }

    fn remove_staging(self: *Store, name: []const u8) !void {
        self.directory.deleteFile(self.io, name) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
    }

    fn sync_directory(self: *Store) !void {
        const file: std.Io.File = .{
            .handle = self.directory.handle,
            .flags = .{ .nonblocking = false },
        };
        try file.sync(self.io);
    }

    fn observe(self: *Store, phase: Phase) !void {
        if (self.observer) |observer| try observer.observe(observer.context, phase);
    }

    fn free_slot(self: *const Store) !usize {
        for (self.pins, 0..) |pin, index| {
            if (pin == null) return index;
        }
        return error.SnapshotBusy;
    }

    fn is_pinned(self: *const Store, base: journal.Anchor) bool {
        for (self.pins) |pin| {
            if (pin) |anchor| {
                if (std.meta.eql(anchor, base)) return true;
            }
        }
        return false;
    }
};

const Validation = struct {
    store: *Store,
    cluster: [16]u8,
    reader: ?archive.Reader = null,

    fn validate(context: *anyopaque, base: journal.Anchor) !void {
        const self: *Validation = @ptrCast(@alignCast(context));
        self.reader = try self.store.open_archive(base, self.cluster, self.store.buffer);
    }
};

pub fn archive_name(buffer: *[name_bytes_max]u8, base: journal.Anchor) ![]const u8 {
    if (base.position.index == 0 or base.position.term == 0) return error.InvalidSnapshot;
    return std.fmt.bufPrint(buffer, "snapshot-{d}-{d}-{x}.mfs", .{
        base.position.index, base.position.term, base.checksum,
    });
}

pub fn parse_archive_name(name: []const u8) ?journal.Anchor {
    if (name.len < 13 or name.len > name_bytes_max or
        !std.mem.startsWith(u8, name, "snapshot-") or !std.mem.endsWith(u8, name, ".mfs"))
    {
        return null;
    }
    var fields = std.mem.splitScalar(u8, name[9 .. name.len - 4], '-');
    const index = std.fmt.parseInt(u64, fields.next() orelse return null, 10) catch return null;
    const term = std.fmt.parseInt(u64, fields.next() orelse return null, 10) catch return null;
    const checksum = std.fmt.parseInt(u64, fields.next() orelse return null, 16) catch return null;
    if (fields.next() != null) return null;
    const base: journal.Anchor = .{
        .position = .{ .index = index, .term = term },
        .checksum = checksum,
    };
    var buffer: [name_bytes_max]u8 = undefined;
    const canonical = archive_name(&buffer, base) catch return null;
    if (!std.mem.eql(u8, canonical, name)) return null;
    return base;
}
