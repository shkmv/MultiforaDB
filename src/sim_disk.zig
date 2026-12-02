//! The simulated disk behind `sim_io`: files in memory, a page cache that only
//! `fileSync` makes durable, and a crash that keeps an arbitrary, sometimes
//! torn, subset of what was not synced. A Zig port of tests/sim/vopr.js's `SimFS`.
//!
//! shortcut: creating, renaming and deleting are durable at once (no directory
//! fsync is modelled). Model them as pending if a crash test ever needs to see
//! a rename that did not survive.

const std = @import("std");
const Io = std.Io;
const Dir = Io.Dir;
const File = Io.File;
const sim = @import("sim_io.zig");
const assert = @import("assert.zig").assert;

const sector = 512;
const first_fd: i32 = 1 << 20;

const Op = union(enum) {
    write: struct { offset: u64, bytes: []u8 },
    truncate: u64,
};

const Inode = struct {
    machine: sim.MachineId,
    data: std.ArrayListUnmanaged(u8) = .empty,
    durable: std.ArrayListUnmanaged(u8) = .empty,
    pending: std.ArrayListUnmanaged(Op) = .empty,
};

const Handle = union(enum) {
    file: struct { inode: *Inode, offset: u64, machine: sim.MachineId },
    dir: struct { path: []u8, machine: sim.MachineId },
};

pub const Disk = struct {
    gpa: std.mem.Allocator,
    inodes: std.ArrayListUnmanaged(*Inode) = .empty,
    paths: std.StringArrayHashMapUnmanaged(*Inode) = .empty,
    dirs: std.StringArrayHashMapUnmanaged(void) = .empty,
    handles: std.AutoArrayHashMapUnmanaged(i32, Handle) = .empty,
    mounts: std.ArrayListUnmanaged(struct { prefix: []const u8, machine: sim.MachineId }) = .empty,
    next_fd: i32 = first_fd,
    /// Chance an unsynced write or truncate reached the disk before a crash.
    persist_probability: f64 = 0.5,
    /// Chance a write that did reach it is torn at sector granularity.
    torn_probability: f64 = 0.1,

    pub fn init(gpa: std.mem.Allocator) Disk {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *Disk) void {
        for (self.inodes.items) |inode| {
            free_inode(self.gpa, inode);
        }
        self.inodes.deinit(self.gpa);
        for (self.paths.keys()) |k| self.gpa.free(k);
        self.paths.deinit(self.gpa);
        for (self.dirs.keys()) |k| self.gpa.free(k);
        self.dirs.deinit(self.gpa);
        for (self.handles.values()) |h| if (h == .dir) self.gpa.free(h.dir.path);
        self.handles.deinit(self.gpa);
        self.mounts.deinit(self.gpa);
    }

    fn free_inode(gpa: std.mem.Allocator, inode: *Inode) void {
        inode.data.deinit(gpa);
        inode.durable.deinit(gpa);
        for (inode.pending.items) |op| if (op == .write) gpa.free(op.write.bytes);
        inode.pending.deinit(gpa);
        gpa.destroy(inode);
    }

    /// Files under `prefix` belong to `machine`: they revert when it crashes.
    pub fn mount(self: *Disk, prefix: []const u8, machine: sim.MachineId) !void {
        try self.mounts.append(self.gpa, .{ .prefix = prefix, .machine = machine });
        _ = try self.ensure_dir("/");
        _ = try self.ensure_dir(prefix);
    }

    fn machine_of(self: *const Disk, path: []const u8) sim.MachineId {
        for (self.mounts.items) |m| {
            if (std.mem.startsWith(u8, path, m.prefix)) return m.machine;
        }
        return sim.machine_harness;
    }

    fn ensure_dir(self: *Disk, path: []const u8) !bool {
        if (self.dirs.contains(path)) return false;
        try self.dirs.put(self.gpa, try self.gpa.dupe(u8, path), {});
        return true;
    }

    // -- paths --------------------------------------------------------------

    /// `sub` against `dir`, normalised into `buf`. Every path the engine uses
    /// is absolute, so the cwd is the root.
    fn resolve(self: *const Disk, dir: Dir, sub: []const u8, buf: []u8) ![]const u8 {
        const base: []const u8 = if (sub.len > 0 and sub[0] == '/') "/" else if (dir.handle == std.posix.AT.FDCWD)
            "/"
        else if (self.handles.get(dir.handle)) |h| switch (h) {
            .dir => |d| d.path,
            .file => return error.NotDir,
        } else return error.NotDir;
        var out: std.ArrayListUnmanaged(u8) = .initBuffer(buf);
        var parts = std.mem.tokenizeScalar(u8, base, '/');
        var stack: [256][]const u8 = undefined;
        var depth: usize = 0;
        var subs = std.mem.tokenizeScalar(u8, sub, '/');
        while (true) {
            const part = parts.next() orelse subs.next() orelse break;
            if (std.mem.eql(u8, part, ".")) continue;
            if (std.mem.eql(u8, part, "..")) {
                depth -|= 1;
                continue;
            }
            if (depth == stack.len) return error.NameTooLong;
            stack[depth] = part;
            depth += 1;
        }
        if (depth == 0) out.appendAssumeCapacity('/');
        for (stack[0..depth]) |part| {
            if (out.items.len + part.len + 1 > buf.len) return error.NameTooLong;
            out.appendAssumeCapacity('/');
            out.appendSliceAssumeCapacity(part);
        }
        return out.items;
    }

    fn parent(path: []const u8) []const u8 {
        const slash = std.mem.lastIndexOfScalar(u8, path, '/') orelse return "/";
        return if (slash == 0) "/" else path[0..slash];
    }

    fn new_fd(self: *Disk, handle: Handle) !i32 {
        const fd = self.next_fd;
        self.next_fd += 1;
        try self.handles.put(self.gpa, fd, handle);
        return fd;
    }

    fn inode_of(self: *Disk, file: File) !*Inode {
        const h = self.handles.get(file.handle) orelse return error.Unexpected;
        return switch (h) {
            .file => |f| f.inode,
            .dir => error.IsDir,
        };
    }

    pub fn owns(self: *const Disk, fd: i32) bool {
        return self.handles.contains(fd);
    }

    // -- data ---------------------------------------------------------------

    fn write_at(self: *Disk, inode: *Inode, offset: u64, bytes: []const u8) !void {
        if (bytes.len == 0) return;
        try apply(self.gpa, &inode.data, .{ .write = .{ .offset = offset, .bytes = @constCast(bytes) } });
        try inode.pending.append(self.gpa, .{ .write = .{ .offset = offset, .bytes = try self.gpa.dupe(u8, bytes) } });
    }

    fn set_length(self: *Disk, inode: *Inode, len: u64) !void {
        try apply(self.gpa, &inode.data, .{ .truncate = len });
        try inode.pending.append(self.gpa, .{ .truncate = len });
    }

    fn sync(self: *Disk, inode: *Inode) !void {
        for (inode.pending.items) |op| try apply(self.gpa, &inode.durable, op);
        self.drop_pending(inode);
    }

    fn drop_pending(self: *Disk, inode: *Inode) void {
        for (inode.pending.items) |op| if (op == .write) self.gpa.free(op.write.bytes);
        inode.pending.clearRetainingCapacity();
    }

    fn apply(gpa: std.mem.Allocator, buf: *std.ArrayListUnmanaged(u8), op: Op) !void {
        switch (op) {
            .truncate => |len| {
                const old = buf.items.len;
                try buf.resize(gpa, @intCast(len));
                if (len > old) @memset(buf.items[old..], 0);
            },
            .write => |w| {
                const end: usize = @intCast(w.offset + w.bytes.len);
                if (end > buf.items.len) {
                    const old = buf.items.len;
                    try buf.resize(gpa, end);
                    @memset(buf.items[old..], 0);
                }
                @memcpy(buf.items[@intCast(w.offset)..end], w.bytes);
            },
        }
    }

    /// Power loss on `machine`: each of its files becomes its durable image
    /// plus a random subset of its pending operations, some writes torn.
    pub fn crash(self: *Disk, r: std.Random, machine: sim.MachineId) void {
        for (self.inodes.items) |inode| {
            if (inode.machine != machine) continue;
            var image: std.ArrayListUnmanaged(u8) = .empty;
            image.appendSlice(self.gpa, inode.durable.items) catch @panic("sim_disk: out of memory");
            for (inode.pending.items) |op| {
                if (r.float(f64) >= self.persist_probability) continue;
                if (op == .write and r.float(f64) < self.torn_probability) {
                    tear(self.gpa, &image, op.write.offset, op.write.bytes, r);
                } else {
                    apply(self.gpa, &image, op) catch @panic("sim_disk: out of memory");
                }
            }
            self.drop_pending(inode);
            inode.data.deinit(self.gpa);
            inode.data = image;
            inode.durable.clearRetainingCapacity();
            inode.durable.appendSlice(self.gpa, image.items) catch @panic("sim_disk: out of memory");
        }
        var i: usize = 0;
        while (i < self.handles.count()) {
            const h = self.handles.values()[i];
            const owner = switch (h) {
                .file => |f| f.machine,
                .dir => |d| d.machine,
            };
            if (owner != machine) {
                i += 1;
                continue;
            }
            if (h == .dir) self.gpa.free(h.dir.path);
            self.handles.swapRemoveAt(i);
        }
    }

    fn tear(gpa: std.mem.Allocator, image: *std.ArrayListUnmanaged(u8), offset: u64, bytes: []const u8, r: std.Random) void {
        var at: u64 = offset;
        const end = offset + bytes.len;
        while (at < end) {
            const next = @min(end, (at / sector + 1) * sector);
            if (r.boolean()) {
                const piece = bytes[@intCast(at - offset)..@intCast(next - offset)];
                apply(gpa, image, .{ .write = .{ .offset = at, .bytes = @constCast(piece) } }) catch
                    @panic("sim_disk: out of memory");
            }
            at = next;
        }
    }

    /// Bytes on the durable image of `path`, for a harness that inspects disk.
    pub fn durable_len(self: *const Disk, path: []const u8) ?usize {
        const inode = self.paths.get(path) orelse return null;
        return inode.durable.items.len;
    }
};

// ---------------------------------------------------------------------------
// The vtable entries
// ---------------------------------------------------------------------------

fn disk_of(userdata: ?*anyopaque) *Disk {
    return &sim_of(userdata).disk;
}

fn sim_of(userdata: ?*anyopaque) *sim.SimIo {
    const t: *Io.Threaded = @ptrCast(@alignCast(userdata));
    return @fieldParentPtr("threaded", t);
}

pub fn install(v: *Io.VTable) void {
    v.dirCreateDir = dir_create_dir;
    v.dirCreateDirPath = dir_create_dir_path;
    v.dirCreateDirPathOpen = dir_create_dir_path_open;
    v.dirOpenDir = dir_open_dir;
    v.dirStat = dir_stat;
    v.dirStatFile = dir_stat_file;
    v.dirAccess = dir_access;
    v.dirCreateFile = dir_create_file;
    v.dirOpenFile = dir_open_file;
    v.dirClose = dir_close;
    v.dirRead = dir_read;
    v.dirDeleteFile = dir_delete_file;
    v.dirDeleteDir = dir_delete_dir;
    v.dirRename = dir_rename;
    v.dirRenamePreserve = dir_rename_preserve;
    v.fileStat = file_stat;
    v.fileLength = file_length;
    v.fileClose = file_close;
    v.fileWritePositional = file_write_positional;
    v.fileReadPositional = file_read_positional;
    v.fileSeekBy = file_seek_by;
    v.fileSeekTo = file_seek_to;
    v.fileSync = file_sync;
    v.fileSetLength = file_set_length;
    v.fileLock = file_lock;
    v.fileTryLock = file_try_lock;
    v.fileUnlock = file_unlock;
    v.fileDowngradeLock = file_downgrade_lock;
}

fn dir_create_dir(u: ?*anyopaque, dir: Dir, sub: []const u8, _: Dir.Permissions) Dir.CreateDirError!void {
    const d = disk_of(u);
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = d.resolve(dir, sub, &buf) catch return error.NameTooLong;
    if (d.paths.contains(path)) return error.PathAlreadyExists;
    if (!d.dirs.contains(Disk.parent(path))) return error.FileNotFound;
    if (!(d.ensure_dir(path) catch return error.SystemResources)) return error.PathAlreadyExists;
}

fn dir_create_dir_path(u: ?*anyopaque, dir: Dir, sub: []const u8, _: Dir.Permissions) Dir.CreateDirPathError!Dir.CreatePathStatus {
    const d = disk_of(u);
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = d.resolve(dir, sub, &buf) catch return error.NameTooLong;
    if (d.paths.contains(path)) return error.NotDir;
    var created = false;
    var i: usize = 1;
    while (i <= path.len) : (i += 1) {
        if (i == path.len or path[i] == '/') {
            created = (d.ensure_dir(path[0..i]) catch return error.SystemResources) or created;
        }
    }
    return if (created) .created else .existed;
}

fn dir_create_dir_path_open(
    u: ?*anyopaque,
    dir: Dir,
    sub: []const u8,
    permissions: Dir.Permissions,
    options: Dir.OpenOptions,
) Dir.CreateDirPathOpenError!Dir {
    _ = try dir_create_dir_path(u, dir, sub, permissions);
    return dir_open_dir(u, dir, sub, options);
}

fn dir_open_dir(u: ?*anyopaque, dir: Dir, sub: []const u8, _: Dir.OpenOptions) Dir.OpenError!Dir {
    const self = sim_of(u);
    const d = &self.disk;
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = d.resolve(dir, sub, &buf) catch return error.NameTooLong;
    if (!d.dirs.contains(path)) return if (d.paths.contains(path)) error.NotDir else error.FileNotFound;
    const owned = d.gpa.dupe(u8, path) catch return error.SystemResources;
    const fd = d.new_fd(.{ .dir = .{ .path = owned, .machine = self.current_machine() } }) catch
        return error.SystemResources;
    return .{ .handle = fd };
}

fn stat_of(kind: File.Kind, size: u64) File.Stat {
    return .{
        .inode = 0,
        .nlink = 1,
        .size = size,
        .permissions = if (kind == .directory) .default_dir else .default_file,
        .kind = kind,
        .atime = null,
        .mtime = .{ .nanoseconds = 0 },
        .ctime = .{ .nanoseconds = 0 },
        .block_size = sector,
    };
}

fn dir_stat(_: ?*anyopaque, _: Dir) Dir.StatError!Dir.Stat {
    return stat_of(.directory, 0);
}

fn dir_stat_file(u: ?*anyopaque, dir: Dir, sub: []const u8, _: Dir.StatFileOptions) Dir.StatFileError!File.Stat {
    const d = disk_of(u);
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = d.resolve(dir, sub, &buf) catch return error.NameTooLong;
    if (d.dirs.contains(path)) return stat_of(.directory, 0);
    const inode = d.paths.get(path) orelse return error.FileNotFound;
    return stat_of(.file, inode.data.items.len);
}

fn dir_access(u: ?*anyopaque, dir: Dir, sub: []const u8, _: Dir.AccessOptions) Dir.AccessError!void {
    const d = disk_of(u);
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = d.resolve(dir, sub, &buf) catch return error.NameTooLong;
    if (!d.dirs.contains(path) and !d.paths.contains(path)) return error.FileNotFound;
}

fn open_inode(self: *sim.SimIo, inode: *Inode) File.OpenError!File {
    const fd = self.disk.new_fd(.{ .file = .{ .inode = inode, .offset = 0, .machine = self.current_machine() } }) catch
        return error.SystemResources;
    return .{ .handle = fd, .flags = .{ .nonblocking = false } };
}

fn dir_create_file(u: ?*anyopaque, dir: Dir, sub: []const u8, options: Dir.CreateFileOptions) File.OpenError!File {
    const self = sim_of(u);
    const d = &self.disk;
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = d.resolve(dir, sub, &buf) catch return error.NameTooLong;
    if (d.dirs.contains(path)) return error.IsDir;
    if (!d.dirs.contains(Disk.parent(path))) return error.FileNotFound;
    if (d.paths.get(path)) |inode| {
        if (options.exclusive) return error.PathAlreadyExists;
        if (options.truncate) d.set_length(inode, 0) catch return error.SystemResources;
        return open_inode(self, inode);
    }
    const inode = d.gpa.create(Inode) catch return error.SystemResources;
    inode.* = .{ .machine = d.machine_of(path) };
    d.inodes.append(d.gpa, inode) catch return error.SystemResources;
    d.paths.put(d.gpa, d.gpa.dupe(u8, path) catch return error.SystemResources, inode) catch
        return error.SystemResources;
    return open_inode(self, inode);
}

fn dir_open_file(u: ?*anyopaque, dir: Dir, sub: []const u8, _: Dir.OpenFileOptions) File.OpenError!File {
    const self = sim_of(u);
    const d = &self.disk;
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = d.resolve(dir, sub, &buf) catch return error.NameTooLong;
    if (d.dirs.contains(path)) {
        const owned = d.gpa.dupe(u8, path) catch return error.SystemResources;
        const fd = d.new_fd(.{ .dir = .{ .path = owned, .machine = self.current_machine() } }) catch
            return error.SystemResources;
        return .{ .handle = fd, .flags = .{ .nonblocking = false } };
    }
    const inode = d.paths.get(path) orelse return error.FileNotFound;
    return open_inode(self, inode);
}

fn dir_close(u: ?*anyopaque, dirs: []const Dir) void {
    const d = disk_of(u);
    for (dirs) |dir| {
        const kv = d.handles.fetchSwapRemove(dir.handle) orelse continue;
        if (kv.value == .dir) d.gpa.free(kv.value.dir.path);
    }
}

fn dir_read(u: ?*anyopaque, reader: *Dir.Reader, entries: []Dir.Entry) Dir.Reader.Error!usize {
    const d = disk_of(u);
    const h = d.handles.get(reader.dir.handle) orelse return error.Unexpected;
    if (h != .dir) return error.Unexpected;
    const base = h.dir.path;
    if (reader.state == .reset) {
        reader.index = 0;
        reader.state = .reading;
    }
    if (reader.state == .finished) return 0;
    // Children in a stable order: directories, then files, each as created.
    var n: usize = 0;
    var used: usize = 0;
    var ordinal: usize = 0;
    const lists = [_][]const []const u8{ d.dirs.keys(), d.paths.keys() };
    for (lists, 0..) |keys, li| {
        for (keys) |path| {
            const name = child_name(base, path) orelse continue;
            defer ordinal += 1;
            if (ordinal < reader.index) continue;
            if (n == entries.len or used + name.len > reader.buffer.len) return n;
            @memcpy(reader.buffer[used..][0..name.len], name);
            entries[n] = .{
                .name = reader.buffer[used..][0..name.len],
                .kind = if (li == 0) .directory else .file,
                .inode = 0,
            };
            used += name.len;
            n += 1;
            reader.index += 1;
        }
    }
    reader.state = .finished;
    return n;
}

/// The last component of `path` if `path` is directly inside `base`.
fn child_name(base: []const u8, path: []const u8) ?[]const u8 {
    if (!std.mem.startsWith(u8, path, base) or path.len <= base.len) return null;
    var rest = path[base.len..];
    if (!std.mem.eql(u8, base, "/")) {
        if (rest[0] != '/') return null;
        rest = rest[1..];
    }
    if (rest.len == 0 or std.mem.indexOfScalar(u8, rest, '/') != null) return null;
    return rest;
}

fn dir_delete_file(u: ?*anyopaque, dir: Dir, sub: []const u8) Dir.DeleteFileError!void {
    const d = disk_of(u);
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = d.resolve(dir, sub, &buf) catch return error.NameTooLong;
    if (d.dirs.contains(path)) return error.IsDir;
    const kv = d.paths.fetchOrderedRemove(path) orelse return error.FileNotFound;
    d.gpa.free(kv.key);
}

fn dir_delete_dir(u: ?*anyopaque, dir: Dir, sub: []const u8) Dir.DeleteDirError!void {
    const d = disk_of(u);
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = d.resolve(dir, sub, &buf) catch return error.NameTooLong;
    if (!d.dirs.contains(path)) return if (d.paths.contains(path)) error.NotDir else error.FileNotFound;
    const lists = [_][]const []const u8{ d.dirs.keys(), d.paths.keys() };
    for (lists) |keys| for (keys) |p| if (child_name(path, p) != null) return error.DirNotEmpty;
    const kv = d.dirs.fetchOrderedRemove(path).?;
    d.gpa.free(kv.key);
}

fn rename(u: ?*anyopaque, old_dir: Dir, old_sub: []const u8, new_dir: Dir, new_sub: []const u8, replace: bool) !void {
    const d = disk_of(u);
    var old_buf: [std.fs.max_path_bytes]u8 = undefined;
    var new_buf: [std.fs.max_path_bytes]u8 = undefined;
    const old = d.resolve(old_dir, old_sub, &old_buf) catch return error.NameTooLong;
    const new = d.resolve(new_dir, new_sub, &new_buf) catch return error.NameTooLong;
    if (std.mem.eql(u8, old, new)) return;
    if (d.dirs.contains(old)) return rename_dir(d, old, new, replace);
    const inode = d.paths.get(old) orelse return error.FileNotFound;
    if (!d.dirs.contains(Disk.parent(new))) return error.FileNotFound;
    if (d.paths.fetchOrderedRemove(new)) |kv| {
        if (!replace) {
            d.paths.put(d.gpa, kv.key, kv.value) catch return error.SystemResources;
            return error.PathAlreadyExists;
        }
        d.gpa.free(kv.key);
    }
    const kv = d.paths.fetchOrderedRemove(old).?;
    d.gpa.free(kv.key);
    d.paths.put(d.gpa, d.gpa.dupe(u8, new) catch return error.SystemResources, inode) catch
        return error.SystemResources;
}

/// A directory rename moves everything under it.
fn rename_dir(d: *Disk, old: []const u8, new: []const u8, replace: bool) !void {
    if (d.dirs.contains(new)) {
        if (!replace) return error.PathAlreadyExists;
        const lists = [_][]const []const u8{ d.dirs.keys(), d.paths.keys() };
        for (lists) |keys| for (keys) |p| if (child_name(new, p) != null) return error.DirNotEmpty;
        const kv = d.dirs.fetchOrderedRemove(new).?;
        d.gpa.free(kv.key);
    }
    var moved_dirs: std.ArrayListUnmanaged([]u8) = .empty;
    defer moved_dirs.deinit(d.gpa);
    var i: usize = 0;
    while (i < d.dirs.count()) {
        const p = d.dirs.keys()[i];
        if (!under(old, p)) {
            i += 1;
            continue;
        }
        const renamed = std.mem.concat(d.gpa, u8, &.{ new, p[old.len..] }) catch return error.SystemResources;
        d.gpa.free(p);
        d.dirs.orderedRemoveAt(i);
        moved_dirs.append(d.gpa, renamed) catch return error.SystemResources;
    }
    for (moved_dirs.items) |p| d.dirs.put(d.gpa, p, {}) catch return error.SystemResources;
    var moved_files: std.ArrayListUnmanaged(struct { []u8, *Inode }) = .empty;
    defer moved_files.deinit(d.gpa);
    i = 0;
    while (i < d.paths.count()) {
        const p = d.paths.keys()[i];
        if (!under(old, p)) {
            i += 1;
            continue;
        }
        const inode = d.paths.values()[i];
        const renamed = std.mem.concat(d.gpa, u8, &.{ new, p[old.len..] }) catch return error.SystemResources;
        d.gpa.free(p);
        d.paths.orderedRemoveAt(i);
        moved_files.append(d.gpa, .{ renamed, inode }) catch return error.SystemResources;
    }
    for (moved_files.items) |f| d.paths.put(d.gpa, f[0], f[1]) catch return error.SystemResources;
}

fn under(base: []const u8, path: []const u8) bool {
    return std.mem.eql(u8, base, path) or
        (std.mem.startsWith(u8, path, base) and path.len > base.len and path[base.len] == '/');
}

fn dir_rename(u: ?*anyopaque, old_dir: Dir, old_sub: []const u8, new_dir: Dir, new_sub: []const u8) Dir.RenameError!void {
    return rename(u, old_dir, old_sub, new_dir, new_sub, true) catch |err| switch (err) {
        error.PathAlreadyExists => unreachable,
        else => |e| e,
    };
}

fn dir_rename_preserve(u: ?*anyopaque, old_dir: Dir, old_sub: []const u8, new_dir: Dir, new_sub: []const u8) Dir.RenamePreserveError!void {
    return rename(u, old_dir, old_sub, new_dir, new_sub, false);
}

fn file_stat(u: ?*anyopaque, file: File) File.StatError!File.Stat {
    const d = disk_of(u);
    const h = d.handles.get(file.handle) orelse return error.Unexpected;
    return switch (h) {
        .file => |f| stat_of(.file, f.inode.data.items.len),
        .dir => stat_of(.directory, 0),
    };
}

fn file_length(u: ?*anyopaque, file: File) File.LengthError!u64 {
    const inode = disk_of(u).inode_of(file) catch return error.Unexpected;
    return inode.data.items.len;
}

fn file_close(u: ?*anyopaque, files: []const File) void {
    const d = disk_of(u);
    for (files) |f| {
        const kv = d.handles.fetchSwapRemove(f.handle) orelse continue;
        if (kv.value == .dir) d.gpa.free(kv.value.dir.path);
    }
}

/// `header`, then each of `data`, the last one `splat` times: the Writer
/// interface's shape.
fn gather_write(d: *Disk, inode: *Inode, offset: u64, header: []const u8, data: []const []const u8, splat: usize) !usize {
    var at = offset;
    try d.write_at(inode, at, header);
    at += header.len;
    for (data, 0..) |chunk, i| {
        const times = if (i == data.len - 1) splat else 1;
        for (0..times) |_| {
            try d.write_at(inode, at, chunk);
            at += chunk.len;
        }
    }
    return @intCast(at - offset);
}

fn file_write_positional(
    u: ?*anyopaque,
    file: File,
    header: []const u8,
    data: []const []const u8,
    splat: usize,
    offset: u64,
) File.WritePositionalError!usize {
    const self = sim_of(u);
    self.fault_point();
    const inode = self.disk.inode_of(file) catch return error.Unexpected;
    return gather_write(&self.disk, inode, offset, header, data, splat) catch error.SystemResources;
}

fn read_at(inode: *Inode, offset: u64, data: []const []u8) usize {
    var at: usize = @intCast(offset);
    var n: usize = 0;
    for (data) |dest| {
        if (at >= inode.data.items.len) break;
        const take = @min(dest.len, inode.data.items.len - at);
        @memcpy(dest[0..take], inode.data.items[at..][0..take]);
        at += take;
        n += take;
        if (take < dest.len) break;
    }
    return n;
}

fn file_read_positional(u: ?*anyopaque, file: File, data: []const []u8, offset: u64) File.ReadPositionalError!usize {
    const inode = disk_of(u).inode_of(file) catch return error.Unexpected;
    return read_at(inode, offset, data);
}

fn file_seek_by(u: ?*anyopaque, file: File, relative: i64) File.SeekError!void {
    const d = disk_of(u);
    const h = d.handles.getPtr(file.handle) orelse return error.Unexpected;
    if (h.* != .file) return error.Unexpected;
    const next = @as(i64, @intCast(h.file.offset)) + relative;
    if (next < 0) return error.Unexpected;
    h.file.offset = @intCast(next);
}

fn file_seek_to(u: ?*anyopaque, file: File, absolute: u64) File.SeekError!void {
    const d = disk_of(u);
    const h = d.handles.getPtr(file.handle) orelse return error.Unexpected;
    if (h.* != .file) return error.Unexpected;
    h.file.offset = absolute;
}

fn file_sync(u: ?*anyopaque, file: File) File.SyncError!void {
    const self = sim_of(u);
    self.fault_point();
    const h = self.disk.handles.get(file.handle) orelse return error.Unexpected;
    if (h == .dir) return; // directory entries are durable at once (module comment)
    self.disk.sync(h.file.inode) catch return error.NoSpaceLeft;
}

fn file_set_length(u: ?*anyopaque, file: File, len: u64) File.SetLengthError!void {
    const self = sim_of(u);
    self.fault_point();
    const inode = self.disk.inode_of(file) catch return error.Unexpected;
    self.disk.set_length(inode, len) catch return error.InputOutput;
}

fn file_lock(_: ?*anyopaque, _: File, _: File.Lock) File.LockError!void {}

fn file_try_lock(_: ?*anyopaque, _: File, _: File.Lock) File.LockError!bool {
    return true;
}

fn file_unlock(_: ?*anyopaque, _: File) void {}

fn file_downgrade_lock(_: ?*anyopaque, _: File) File.DowngradeLockError!void {}

/// `operate`'s file arms, for a handle this disk owns.
pub fn read_streaming(self: *sim.SimIo, file: File, data: []const []u8) Io.Operation.FileReadStreaming.Error!usize {
    const h = self.disk.handles.getPtr(file.handle) orelse return error.Unexpected;
    if (h.* != .file) return error.IsDir;
    const n = read_at(h.file.inode, h.file.offset, data);
    h.file.offset += n;
    if (n == 0) return error.EndOfStream;
    return n;
}

pub fn write_streaming(
    self: *sim.SimIo,
    file: File,
    header: []const u8,
    data: []const []const u8,
    splat: usize,
) Io.Operation.FileWriteStreaming.Error!usize {
    self.fault_point();
    const h = self.disk.handles.getPtr(file.handle) orelse return error.Unexpected;
    if (h.* != .file) return error.NotOpenForWriting;
    const n = gather_write(&self.disk, h.file.inode, h.file.offset, header, data, splat) catch
        return error.SystemResources;
    h.file.offset += n;
    return n;
}

test "resolve normalises against the root and a directory handle" {
    var d = Disk.init(std.testing.allocator);
    defer d.deinit();
    var buf: [256]u8 = undefined;
    const cwd: Dir = .{ .handle = std.posix.AT.FDCWD };
    try std.testing.expectEqualStrings("/a/b", try d.resolve(cwd, "/a/./c/../b/", &buf));
    try std.testing.expectEqualStrings("/x", try d.resolve(cwd, "x", &buf));
    try std.testing.expectEqualStrings("b", child_name("/a", "/a/b").?);
    try std.testing.expect(child_name("/a", "/a/b/c") == null);
    try std.testing.expect(child_name("/a", "/ab") == null);
}

test "a crash keeps the synced image and a subset of the rest" {
    var d = Disk.init(std.testing.allocator);
    defer d.deinit();
    const inode = try std.testing.allocator.create(Inode);
    inode.* = .{ .machine = 1 };
    try d.inodes.append(std.testing.allocator, inode);
    try d.write_at(inode, 0, "durable!");
    try d.sync(inode);
    try d.write_at(inode, 8, "lost");
    d.persist_probability = 0;
    var prng = std.Random.DefaultPrng.init(1);
    d.crash(prng.random(), 1);
    try std.testing.expectEqualStrings("durable!", inode.data.items);
    try d.write_at(inode, 0, "XXXXXXXX");
    d.persist_probability = 1;
    d.torn_probability = 0;
    d.crash(prng.random(), 1);
    try std.testing.expectEqualStrings("XXXXXXXX", inode.data.items);
    try std.testing.expectEqualStrings("XXXXXXXX", inode.durable.items);
}
