//! Private committed-prefix snapshot construction. Capture is serialized with
//! the ledger; build uses only owned file handles and a new scratch directory.
//! Neither the live Engine nor the live voter/history is changed by building.
const std = @import("std");
const journal = @import("repl_journal.zig");
const ledger_mod = @import("repl_ledger.zig");
const state_mod = @import("repl_state.zig");
const store_mod = @import("repl_snapshot_store.zig");
const archive = @import("repl_snapshot.zig");
const image = @import("repl_snapshot_engine.zig");
const outcome = @import("repl_outcome.zig");
const materialization = @import("materialization.zig");
const db = @import("db.zig");

pub const BuildOptions = struct {
    /// Must not exist. The builder owns and removes only this directory.
    directory: []const u8,
    /// Exclusively created; typically the owner's reserved snapshot.pending.
    output_path: []const u8,
    snapshot_id: [16]u8,
    generation: [16]u8,
    bytes_max: u64,
};

pub const Source = struct {
    io: std.Io,
    file: std.Io.File,
    base_file: ?std.Io.File,
    base: journal.Anchor,
    saved: state_mod.Snapshot,
    identity: journal.Identity,
    end_offset: u64,
    payload_bytes_max: u32,
    file_bytes_max: u64,
    archive_bytes_max: u64,
    used: bool = false,

    /// Caller holds the ledger lock and serializes Store publication/pruning.
    /// No full archive validation or prefix copy occurs under that lock. Bound
    /// concurrent captures in the owner: each capture pins one journal/image.
    pub fn capture(ledger: *ledger_mod.Ledger, store: *store_mod.Store) !Source {
        const saved = try ledger.snapshot();
        if (!std.mem.eql(u8, ledger.directory_path, store.directory_path)) {
            return error.SnapshotDirectoryMismatch;
        }
        if (!std.meta.eql(saved.state.committed, ledger.journal.protected)) {
            return error.CommittedAnchorMismatch;
        }
        if (saved.state.committed.position.index <= ledger.journal.base.position.index) {
            return error.SnapshotNotAdvanced;
        }
        const end_offset = try ledger.journal.protected_prefix_end(saved.state.committed);
        const file = try store.directory.openFile(store.io, ledger_mod.journal_name, .{});
        errdefer file.close(store.io);
        var base_file: ?std.Io.File = null;
        if (ledger.journal.base.position.index > 0) {
            var name: [store_mod.name_bytes_max]u8 = undefined;
            const basename = try store_mod.archive_name(&name, ledger.journal.base);
            base_file = try store.directory.openFile(store.io, basename, .{});
        }
        return .{
            .io = store.io,
            .file = file,
            .base_file = base_file,
            .base = ledger.journal.base,
            .saved = saved,
            .identity = ledger.journal.identity,
            .end_offset = end_offset,
            .payload_bytes_max = ledger.journal.payload_bytes_max,
            .file_bytes_max = ledger.journal.file_bytes_max,
            .archive_bytes_max = store.bytes_max,
        };
    }

    pub fn close(self: *Source) void {
        self.file.close(self.io);
        if (self.base_file) |file| file.close(self.io);
        self.* = undefined;
    }

    /// Single attempt, outside live locks. A failure leaves live authority
    /// untouched; the owner removes an incomplete output before another attempt.
    pub fn build(
        self: *Source,
        gpa: std.mem.Allocator,
        options: *const BuildOptions,
    ) !archive.Descriptor {
        if (self.used) return error.SnapshotSourceConsumed;
        self.used = true;
        const identity: materialization.Identity = .{
            .cluster = self.identity.cluster,
            .member = self.identity.member,
            .generation = options.generation,
        };
        try identity.validate();
        try std.Io.Dir.cwd().createDir(self.io, options.directory, .default_dir);
        defer std.Io.Dir.cwd().deleteTree(self.io, options.directory) catch |err| {
            // Leave the single reserved scratch directory for explicit cleanup;
            // a later create refuses it, rather than accumulating generations.
            std.log.warn("snapshot scratch cleanup failed: {s}", .{@errorName(err)});
        };
        const buffer = try gpa.alloc(u8, journal.payload_bytes_limit);
        defer gpa.free(buffer);
        var reader = try self.open_base(buffer);
        defer if (reader) |*value| value.close();
        var ledger = try self.open_ledger(gpa, options.directory, &reader);
        defer ledger.close();
        const path = try std.fmt.allocPrint(gpa, "{s}/engine.log", .{options.directory});
        defer gpa.free(path);
        var engine = try db.Engine.open_recovery_options(gpa, self.io, path, identity, &ledger, .{
            .snapshot_builder = true,
            .snapshot_reader = if (reader) |*value| value else null,
        });
        defer engine.deinit();
        var facts = try Facts.read(gpa, &ledger.journal, &reader, buffer);
        defer facts.deinit();
        var writer = try archive.Writer.create(self.io, options.output_path, .{
            .identity = .{ .cluster = self.identity.cluster, .snapshot = options.snapshot_id },
            .base = self.saved.state.committed,
            .engine_seq = engine.seq,
            .cluster_time = engine.clock.read(self.io),
            .applied_time = facts.applied_time,
        }, options.bytes_max);
        defer writer.close();
        return image.write(&engine, self.saved.state.committed, &writer, facts.config.?);
    }

    fn open_base(self: *Source, buffer: []u8) !?archive.Reader {
        const file = self.base_file orelse return null;
        self.base_file = null;
        var reader = try archive.Reader.open_file(
            self.io,
            file,
            self.identity.cluster,
            buffer,
            self.archive_bytes_max,
        );
        errdefer reader.close();
        try reader.descriptor.require_base(self.base);
        return reader;
    }

    fn open_ledger(
        self: *Source,
        gpa: std.mem.Allocator,
        directory: []const u8,
        reader: *?archive.Reader,
    ) !ledger_mod.Ledger {
        const directory_path = try gpa.dupe(u8, directory);
        errdefer gpa.free(directory_path);
        var log = try journal.Journal.open_prefix(gpa, self.io, self.file, self.identity, .{
            .payload_bytes_max = self.payload_bytes_max,
            .file_bytes_max = self.file_bytes_max,
            .validate_base = .{ .context = reader, .validate = validate_base },
        }, .{
            .end_offset = self.end_offset,
            .committed = self.saved.state.committed,
            .term_limit = self.saved.state.current_term,
        });
        errdefer log.close();
        if (!std.meta.eql(log.base, self.base)) return error.SnapshotAnchorMismatch;
        const path = try std.fmt.allocPrint(gpa, "{s}/{s}", .{ directory, ledger_mod.state_name });
        defer gpa.free(path);
        // Only the tiny voter copy lives in scratch. The read-only journal view
        // borrows Source's owned inode through Engine recovery and image export.
        const state = try state_mod.Store.create_snapshot(
            gpa,
            self.io,
            path,
            self.identity,
            &self.saved,
        );
        return .{ .journal = log, .state = state, .directory_path = directory_path };
    }
};

fn validate_base(context: *anyopaque, base: journal.Anchor) !void {
    const reader: *?archive.Reader = @ptrCast(@alignCast(context));
    const value = reader.* orelse return error.SnapshotRequired;
    if (!std.meta.eql(value.descriptor.base, base)) return error.SnapshotAnchorMismatch;
}

const Facts = struct {
    gpa: std.mem.Allocator,
    scratch: []u8,
    config: ?[]u8 = null,
    applied_time: u64 = 0,

    fn read(
        gpa: std.mem.Allocator,
        log: *journal.Journal,
        reader: *?archive.Reader,
        scratch: []u8,
    ) !Facts {
        var self: Facts = .{ .gpa = gpa, .scratch = scratch };
        errdefer self.deinit();
        if (reader.*) |*value| {
            self.applied_time = value.descriptor.applied_time.?;
            value.rewind();
            const frame = (try value.next()) orelse return error.InvalidSnapshot;
            if (frame.kind != .config) return error.InvalidSnapshot;
            self.config = try gpa.dupe(u8, frame.payload);
        }
        try log.replay(&self, collect);
        if (self.config == null) return error.MissingReplicaSetConfig;
        return self;
    }

    fn collect(context: *anyopaque, entry: journal.Entry) !void {
        const self: *Facts = @ptrCast(@alignCast(context));
        if (entry.kind == .config) {
            if (entry.position.index != 1 or self.config != null) {
                return error.InvalidSnapshotConfig;
            }
            self.config = try self.gpa.dupe(u8, entry.payload);
        } else if (entry.kind.carries_outcome()) {
            const view = try outcome.open(entry.kind, entry.payload, self.scratch);
            self.applied_time = @max(self.applied_time, view.cluster_time);
        }
    }

    fn deinit(self: *Facts) void {
        if (self.config) |config| self.gpa.free(config);
    }
};
