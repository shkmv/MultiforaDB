//! Disk blocks for a range of a file, claimed ahead of the write that needs them.
//!
//! A write into a hole -- a page of a mapped, `ftruncate`d file, or a `write` past
//! the end of a log -- finds out whether the volume has room *when it lands*, and
//! by then the answer has nowhere to go: a store through a mapping is SIGBUS, and a
//! `write` that fails after the record was published is an error for a change that
//! is already visible. Claiming the blocks first moves the failure to a point that
//! can still refuse the write. Both the pager and the log do it, so it lives here.
//!
//! Linux only. macOS has `F_PREALLOCATE`, but it allocates from the physical end of
//! the file and not at an offset, so it is not a drop-in and was not written blind;
//! there the files stay as they were and a full disk is what it always was.

const std = @import("std");
const builtin = @import("builtin");

/// Set once the first time a file system refuses `fallocate`, so the warning is
/// one line and not one per megabyte.
var unsupported_warned: std.atomic.Value(bool) = .init(false);

/// Back `[offset, offset + len)` of `file` with disk blocks, or fail with
/// `NoSpaceLeft`.
///
/// With `keep_size` the file's length is left alone (`FALLOC_FL_KEEP_SIZE`): the
/// blocks are reserved past the end, and a later write there extends the file into
/// space that is already its own. That is what a log wants, because a log's end is
/// its length -- a preallocated, zero-filled tail would read as a corrupt block at
/// the next open. Without it the range must lie inside the file, and a hole inside
/// is what gets filled.
pub fn back_range(file: std.Io.File, offset: u64, len: u64, keep_size: bool) !void {
    switch (builtin.os.tag) {
        .linux => {
            const linux = std.os.linux;
            if (copy_on_write_fs(file)) return;
            const mode: u32 = if (keep_size) 0x01 else 0; // FALLOC_FL_KEEP_SIZE
            while (true) {
                const rc = linux.fallocate(file.handle, mode, @intCast(offset), @intCast(len));
                switch (linux.errno(rc)) {
                    .SUCCESS => return,
                    .INTR => continue,
                    // ENOSPC, and the quota case which is the same shortage with a
                    // different owner.
                    .NOSPC, .DQUOT => return error.NoSpaceLeft,
                    // A file system with no fallocate (some network and FUSE
                    // mounts): the file stays as it was before this call existed.
                    // Say so once, because on such a mount a full disk is back to
                    // being what it was, and an operator should know why.
                    .OPNOTSUPP, .NOSYS, .INVAL => {
                        if (!unsupported_warned.swap(true, .monotonic)) {
                            std.log.warn(
                                "the file system cannot preallocate; running out of space " ++
                                    "will surface at write time instead of being refused up front",
                                .{},
                            );
                        }
                        return;
                    },
                    else => |e| return std.posix.unexpectedErrno(e),
                }
            }
        },
        else => {},
    }
}

/// A file system that writes every rewritten block somewhere new: btrfs,
/// bcachefs, ZFS.
///
/// There `fallocate` cannot keep its promise and costs the write path dearly.
/// The pager dirties a page above the stable mark again after the kernel has
/// written it back, and each such writeback allocates fresh space, so a full
/// disk is still SIGBUS; only the first store into a preallocated block is
/// covered. Meanwhile every log fsync waits for the preallocated extents the
/// mmap has dirtied to be converted: measured on btrfs/NVMe, a 1 GiB bulk load
/// spent 7.2 s of 11.4 s in log fsyncs with it and 1.2 s without. Linux only.
pub fn copy_on_write_fs(file: std.Io.File) bool {
    const linux = std.os.linux;
    // `struct statfs` starts with the word-sized `f_type`; the rest is unread.
    var buf: [64]usize = undefined;
    const rc = linux.syscall2(.fstatfs, @bitCast(@as(isize, file.handle)), @intFromPtr(&buf));
    if (linux.errno(rc) != .SUCCESS) return false;
    const fs_type: u32 = @truncate(buf[0]);
    return switch (fs_type) {
        0x9123683E, // BTRFS_SUPER_MAGIC
        0xCA451A4E, // BCACHEFS_SUPER_MAGIC
        0x2FC12FC1, // ZFS_SUPER_MAGIC
        => true,
        else => false,
    };
}
