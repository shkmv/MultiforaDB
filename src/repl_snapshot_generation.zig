//! Received-image generation: validate privately, copy the receiver's voter,
//! then atomically select the complete directory through member.meta. This is
//! not a quorum or peer-authentication layer; the owner certifies the leader.
const std = @import("std");
const meta_mod = @import("repl_meta.zig");
const archive = @import("repl_snapshot.zig");
const store_mod = @import("repl_snapshot_store.zig");
const member_storage = @import("repl_member_storage.zig");
const journal = @import("repl_journal.zig");
const ledger_mod = @import("repl_ledger.zig");
const state_mod = @import("repl_state.zig");
const db = @import("db.zig");
const assert = @import("assert.zig").assert;

pub const incoming_name = "snapshot.incoming";
pub const chunk_bytes_max = 256 * 1024;
const validation_name = "validation";

pub const Limits = struct {
    journal: journal.Options,
    archive_bytes_max: u64 = store_mod.default_bytes_max,
};

pub const Phase = enum {
    receiving,
    validating,
    ready,
    publishing,
    installed,
    uncertain,
    failed,
    discarded,
};
pub const Boundary = enum {
    image_synced,
    image_durable,
    generation_durable,
    pointer_synced,
    pointer_installed,
    pointer_durable,
};
pub const Observer = struct {
    context: *anyopaque,
    observe: *const fn (*anyopaque, Boundary) anyerror!void,
};

pub const ConfigValidator = struct {
    context: *anyopaque,
    validate: *const fn (*anyopaque, []const u8) anyerror!void,
};

pub const PublicationCheck = struct {
    context: *anyopaque,
    check: *const fn (*anyopaque) anyerror!void,
};

pub const Installed = struct {
    meta: meta_mod.Meta,
    ledger: ledger_mod.Ledger,
    storage: member_storage.Storage,
};

pub const Generation = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    root_path: []u8,
    root: std.Io.Dir,
    path: []u8,
    meta: meta_mod.Meta,
    limits: Limits,
    total_bytes: u64,
    received_bytes: u64 = 0,
    retry_buffer: ?[]u8,
    incoming: ?std.Io.File,
    storage: ?member_storage.Storage,
    log: ?journal.Journal = null,
    descriptor: ?archive.Descriptor = null,
    config: ?[]u8 = null,
    phase: Phase = .receiving,
    may_be_selected: bool = false,
    observer: ?Observer = null,
    publication_check: ?PublicationCheck = null,

    /// Exclusively creates a fresh directory; never reuses a failed candidate.
    /// The receiver chooses member/Engine/storage UUIDs, not the sender.
    pub fn create(
        gpa: std.mem.Allocator,
        io: std.Io,
        root_path: []const u8,
        meta: *const meta_mod.Meta,
        limits: *const Limits,
        total_bytes: u64,
    ) !Generation {
        try meta.validate();
        if (meta.storage == null) return error.InvalidStorageGeneration;
        if (limits.journal.validate_base != null) return error.SnapshotValidatorConflict;
        if (total_bytes < archive.header_len + archive.frame_header_len + 1 or
            total_bytes > limits.archive_bytes_max) return error.InvalidSnapshotSize;
        const owned_root = try gpa.dupe(u8, root_path);
        errdefer gpa.free(owned_root);
        const path = try meta_mod.storage_path(gpa, root_path, meta.storage);
        errdefer gpa.free(path);
        var root = try std.Io.Dir.cwd().openDir(io, root_path, .{ .iterate = true });
        errdefer root.close(io);
        var name: [meta_mod.storage_name_len]u8 = undefined;
        const basename = try meta_mod.storage_name(&name, meta.storage.?);
        try root.createDir(io, basename, .default_dir);
        errdefer root.deleteTree(io, basename) catch {};
        var storage = try member_storage.Storage.init(gpa, io, path, limits.archive_bytes_max);
        errdefer storage.deinit();
        const retry_buffer = try gpa.alloc(u8, chunk_bytes_max);
        errdefer gpa.free(retry_buffer);
        const file = try storage.store.directory.createFile(io, incoming_name, .{
            .read = true,
            .exclusive = true,
        });
        return .{
            .gpa = gpa,
            .io = io,
            .root_path = owned_root,
            .root = root,
            .path = path,
            .meta = meta.*,
            .limits = limits.*,
            .total_bytes = total_bytes,
            .incoming = file,
            .retry_buffer = retry_buffer,
            .storage = storage,
        };
    }

    /// Closing never implicitly removes a possibly selected generation.
    pub fn deinit(self: *Generation) void {
        self.close_private();
        self.root.close(self.io);
        self.gpa.free(self.path);
        self.gpa.free(self.root_path);
        self.* = undefined;
    }

    pub fn append_chunk(self: *Generation, offset: u64, bytes: []const u8) !u64 {
        if (self.phase != .receiving) return error.SnapshotGenerationNotReceiving;
        if (bytes.len == 0 or bytes.len > chunk_bytes_max) return error.InvalidSnapshotChunk;
        if (offset > self.received_bytes or bytes.len > self.total_bytes - offset) {
            return error.InvalidSnapshotOffset;
        }
        const file = self.incoming.?;
        if (offset < self.received_bytes) {
            if (bytes.len > self.received_bytes - offset) return error.InvalidSnapshotOffset;
            // Keep the expected bytes separate even when the caller borrows
            // the Store's read buffer. Reading over them would accept a mismatch.
            const buffer = self.retry_buffer.?[0..bytes.len];
            errdefer self.phase = .failed;
            if (try file.readPositionalAll(self.io, buffer, offset) != bytes.len) {
                return error.SnapshotPrefixMissing;
            }
            if (!std.mem.eql(u8, buffer, bytes)) return error.SnapshotChunkMismatch;
            return self.received_bytes;
        }
        errdefer self.phase = .failed;
        try file.writePositionalAll(self.io, bytes, offset);
        // Paced like the writer's; `prepare` still syncs the whole file.
        if ((self.received_bytes + bytes.len) / archive.sync_pace_bytes !=
            self.received_bytes / archive.sync_pace_bytes) try file.sync(self.io);
        self.received_bytes += bytes.len;
        return self.received_bytes;
    }

    /// The owner validates set identity and receiver membership before this
    /// image can be published. All Engine effects are checked privately too.
    pub fn prepare(self: *Generation, validator: ConfigValidator) !archive.Descriptor {
        if (self.phase != .receiving) return error.SnapshotGenerationNotReceiving;
        if (self.received_bytes != self.total_bytes) return error.SnapshotIncomplete;
        self.phase = .validating;
        errdefer self.phase = .failed;
        try self.incoming.?.sync(self.io);
        self.incoming.?.close(self.io);
        self.incoming = null;
        self.gpa.free(self.retry_buffer.?);
        self.retry_buffer = null;
        try self.observe(.image_synced);
        const path = try std.fmt.allocPrint(self.gpa, "{s}/{s}", .{ self.path, incoming_name });
        defer self.gpa.free(path);
        const store = &self.storage.?.store;
        var reader = try archive.Reader.open(
            self.io,
            path,
            self.meta.cluster,
            store.buffer,
            self.limits.archive_bytes_max,
        );
        errdefer reader.close();
        try reader.descriptor.require_base(null);
        const first = (try reader.next()) orelse return error.InvalidSnapshot;
        if (first.kind != .config) return error.InvalidSnapshot;
        self.config = try self.gpa.dupe(u8, first.payload);
        try validator.validate(validator.context, self.config.?);
        reader.rewind();
        try self.validate_image(&reader);
        var name: [store_mod.name_bytes_max]u8 = undefined;
        const basename = try store_mod.archive_name(&name, reader.descriptor.base);
        try store.directory.renamePreserve(incoming_name, store.directory, basename, self.io);
        try meta_mod.sync_dir(self.io, store.directory);
        try self.observe(.image_durable);
        const log_path = try std.fmt.allocPrint(self.gpa, "{s}/{s}", .{
            self.path, ledger_mod.journal_name,
        });
        defer self.gpa.free(log_path);
        self.log = try journal.Journal.create_after(
            self.gpa,
            self.io,
            log_path,
            self.journal_identity(),
            self.limits.journal,
            reader.descriptor.base,
        );
        self.descriptor = reader.descriptor;
        // Kept, not closed: this reader has read and hashed the whole image, and
        // the Engine opened after publication reads it again through
        // `Storage.open_base` -- which reopened and re-hashed a multi-GB file
        // when it found no reader. The handle outlives the rename above.
        self.storage.?.release_reader();
        self.storage.?.reader = reader;
        self.phase = .ready;
        return reader.descriptor;
    }

    /// Caller holds exclusive member and ledger ownership and has authenticated
    /// the current leader. The old pair is untouched. On uncertain pointer I/O
    /// it is fenced until reopen; the candidate must not be discarded.
    pub fn publish(self: *Generation, old: ?*ledger_mod.Ledger, leader_term: u64) !Installed {
        if (self.phase != .ready) return error.SnapshotGenerationNotReady;
        const next = try self.next_voter(old, leader_term);
        self.phase = .publishing;
        errdefer {
            self.phase = if (self.may_be_selected) .uncertain else .failed;
            if (self.may_be_selected) {
                if (old) |ledger| ledger.fenced = true;
            }
        }
        const directory_path = try self.gpa.dupe(u8, self.path);
        errdefer self.gpa.free(directory_path);
        const state_path = try std.fmt.allocPrint(self.gpa, "{s}/{s}", .{
            self.path, ledger_mod.state_name,
        });
        defer self.gpa.free(state_path);
        var state = try state_mod.Store.create_snapshot(
            self.gpa,
            self.io,
            state_path,
            self.journal_identity(),
            &next,
        );
        errdefer state.close();
        try meta_mod.sync_dir(self.io, self.storage.?.store.directory);
        // The root's g-uuid entry must be durable BEFORE the pointer rename,
        // not merely by the pointer operation's final directory fsync.
        try meta_mod.sync_dir(self.io, self.root);
        try self.observe(.generation_durable);
        try self.check_publication();
        self.may_be_selected = true;
        if (old) |ledger| ledger.fenced = true;
        try meta_mod.install_observed(self.io, self.root, &self.meta, .{
            .context = self,
            .observe = observe_pointer,
        });
        const installed: Installed = .{
            .meta = self.meta,
            .ledger = .{ .journal = self.log.?, .state = state, .directory_path = directory_path },
            .storage = self.storage.?,
        };
        self.log = null;
        self.storage = null;
        self.phase = .installed;
        assert(std.meta.eql(installed.ledger.journal.protected, next.state.committed));
        return installed;
    }

    /// Only a never-selected candidate may be removed by its current owner.
    pub fn discard(self: *Generation) !void {
        if (self.may_be_selected) return error.SnapshotGenerationProtected;
        if (try meta_mod.load(self.io, self.root)) |current| {
            if (std.meta.eql(current.storage, self.meta.storage)) {
                return error.SnapshotGenerationProtected;
            }
        }
        self.close_private();
        var name: [meta_mod.storage_name_len]u8 = undefined;
        try self.root.deleteTree(self.io, try meta_mod.storage_name(&name, self.meta.storage.?));
        try meta_mod.sync_dir(self.io, self.root);
        self.phase = .discarded;
    }

    fn next_voter(
        self: *Generation,
        old: ?*ledger_mod.Ledger,
        leader_term: u64,
    ) !state_mod.Snapshot {
        const base = self.descriptor.?.base;
        if (leader_term < base.position.term) return error.StaleSnapshotTerm;
        const current = try meta_mod.load(self.io, self.root);
        if (old) |ledger| {
            const active = current orelse return error.SnapshotAuthorityMissing;
            if (!std.mem.eql(u8, &active.cluster, &self.meta.cluster) or
                !std.mem.eql(u8, &active.member, &self.meta.member))
            {
                return error.SnapshotIdentityMismatch;
            }
            if (std.meta.eql(active.storage, self.meta.storage) or
                std.mem.eql(u8, &active.generation, &self.meta.generation))
            {
                return error.SnapshotGenerationReused;
            }
            const saved = try member_storage.check_selects(self.gpa, self.root_path, active, ledger);
            // `active` and the candidate share cluster and member (above), so the
            // journal's identity is the candidate's too; the state's is extra.
            if (!std.meta.eql(ledger.state.identity, self.journal_identity())) {
                return error.SnapshotIdentityMismatch;
            }
            if (leader_term < saved.state.current_term) return error.StaleSnapshotTerm;
            if (leader_term > saved.state.current_term) return error.SnapshotTermNotObserved;
            return state_mod.with_committed(&saved, &base);
        }
        if (current != null) return error.SnapshotAuthorityMissing;
        try self.check_new_root();
        return .{ .generation = 1, .state = .{ .current_term = leader_term, .committed = base } };
    }

    fn check_new_root(self: *Generation) !void {
        var name: [meta_mod.storage_name_len]u8 = undefined;
        const own = try meta_mod.storage_name(&name, self.meta.storage.?);
        var iterator = self.root.iterate();
        while (try iterator.next(self.io)) |entry| {
            if (!std.mem.eql(u8, entry.name, own)) return error.SnapshotAuthorityMissing;
        }
    }

    fn validate_image(self: *Generation, reader: *archive.Reader) !void {
        const directory = self.storage.?.store.directory;
        try directory.createDir(self.io, validation_name, .default_dir);
        errdefer directory.deleteTree(self.io, validation_name) catch {};
        const path = try std.fmt.allocPrint(self.gpa, "{s}/{s}", .{ self.path, validation_name });
        defer self.gpa.free(path);
        try self.restore_private(path, reader);
        // A successful candidate must not carry unbounded validation garbage.
        try directory.deleteTree(self.io, validation_name);
    }

    fn restore_private(self: *Generation, directory: []const u8, reader: *archive.Reader) !void {
        const initial: state_mod.Snapshot = .{ .generation = 1, .state = .{
            .current_term = reader.descriptor.base.position.term,
            .committed = reader.descriptor.base,
        } };
        var ledger = try ledger_mod.Ledger.create_snapshot(
            self.gpa,
            self.io,
            directory,
            self.journal_identity(),
            self.limits.journal,
            &initial,
        );
        defer ledger.close();
        const path = try std.fmt.allocPrint(self.gpa, "{s}/engine.log", .{directory});
        defer self.gpa.free(path);
        var engine = try db.Engine.open_recovery_options(
            self.gpa,
            self.io,
            path,
            self.meta.engine_identity(),
            &ledger,
            .{ .snapshot_reader = reader },
        );
        defer engine.deinit();
        if (!std.meta.eql(engine.applied, reader.descriptor.base)) {
            return error.SnapshotAnchorMismatch;
        }
    }

    fn journal_identity(self: *const Generation) journal.Identity {
        return .{ .cluster = self.meta.cluster, .member = self.meta.member };
    }

    fn close_private(self: *Generation) void {
        if (self.incoming) |file| file.close(self.io);
        self.incoming = null;
        if (self.retry_buffer) |buffer| self.gpa.free(buffer);
        self.retry_buffer = null;
        if (self.log) |*log| log.close();
        self.log = null;
        if (self.storage) |*storage| storage.deinit();
        self.storage = null;
        if (self.config) |config| self.gpa.free(config);
        self.config = null;
    }

    fn observe(self: *Generation, boundary: Boundary) !void {
        if (self.observer) |value| try value.observe(value.context, boundary);
    }

    fn check_publication(self: *Generation) !void {
        if (self.publication_check) |value| try value.check(value.context);
    }

    fn observe_pointer(context: *anyopaque, phase: meta_mod.Phase) !void {
        const self: *Generation = @ptrCast(@alignCast(context));
        switch (phase) {
            .file_synced => {
                try self.observe(.pointer_synced);
                try self.check_publication();
            },
            .renamed => try self.observe(.pointer_installed),
            .durable => try self.observe(.pointer_durable),
        }
    }
};
