// A WASI preview1 shim: exactly the 28 imports the module asks for, and no more.
//
// The import list is not guessed. It comes from the module itself --
// `WebAssembly.Module.imports()` on zig-out/sim/multiforadb.wasm -- so this file
// implements a measured set rather than a plausible one. Anything the engine does
// not actually call is still present, because a missing import is a link error,
// but it fails loudly through `unsupported()` instead of quietly returning 0. A
// silent stub here would surface later as a corrupt database.
//
// Two facts about this module shape the whole file:
//
//   * `std.Io.Dir.cwd()` on WASI is the fixed handle 3 (std/Io/Dir.zig:91) and
//     nothing ever discovers a preopen table -- there is no fd_prestat_get import
//     at all, because the reactor entry point does none of Zig's WASI startup. So
//     fd 3 is simply "the root", and every path the engine passes is absolute
//     (mfdb_open refuses a relative one). Paths are therefore used as given.
//   * Every call must answer synchronously. The wasm module is mid-call; there is
//     nowhere to await. That is why the file system interface is synchronous, and
//     why the OPFS backend needs a Worker and sync access handles.

/// errno values, from the preview1 definition. Only the ones this file returns.
const E = {
    SUCCESS: 0,
    BADF: 8,
    EXIST: 20,
    INVAL: 28,
    ISDIR: 31,
    NOENT: 44,
    NOSYS: 52,
    NOTDIR: 54,
};

const FILETYPE_DIRECTORY = 3;
const FILETYPE_REGULAR_FILE = 4;

/// oflags, passed to path_open.
const O_CREAT = 1 << 0;
const O_DIRECTORY = 1 << 1;
const O_EXCL = 1 << 2;
const O_TRUNC = 1 << 3;

const WHENCE_SET = 0;
const WHENCE_CUR = 1;
const WHENCE_END = 2;

/// The first fd this shim hands out. 0-2 are stdio, 3 is the root directory.
const FIRST_FD = 4;
const ROOT_FD = 3;

const decoder = new TextDecoder();

export class WASI {
    constructor(fs) {
        this.fs = fs;
        this.memory = null; // set by attach(), after instantiation
        this.fds = new Map([[ROOT_FD, { kind: 'dir', path: '/' }]]);
        this.next_fd = FIRST_FD;
        /// Every import the engine turned out not to need, so a test can assert the
        /// list is empty rather than trusting the comment on the stubs below.
        this.unsupported_calls = [];
    }

    /// Bind to the instantiated module and run whatever startup this host needs.
    ///
    /// The reactor entry point is a formality here -- nothing gates on it, since
    /// this shim answers imports from the moment it has a memory -- but calling it
    /// keeps every host's `attach` responsible for its own startup, which is what
    /// lets `Engine.instantiate` stay ignorant of which one it has.
    attach(instance) {
        this.memory = instance.exports.memory;
        instance.exports._initialize?.();
    }

    #u8() {
        return new Uint8Array(this.memory.buffer);
    }

    #view() {
        return new DataView(this.memory.buffer);
    }

    #str(ptr, len) {
        return decoder.decode(this.#u8().subarray(ptr, ptr + len));
    }

    /// Gather an iovec array into one contiguous buffer for a write.
    #gather(iovs, iovs_len) {
        const view = this.#view();
        const mem = this.#u8();
        const parts = [];
        let total = 0;
        for (let i = 0; i < iovs_len; i++) {
            const buf = view.getUint32(iovs + i * 8, true);
            const len = view.getUint32(iovs + i * 8 + 4, true);
            parts.push(mem.subarray(buf, buf + len));
            total += len;
        }
        if (parts.length === 1) return parts[0];
        const out = new Uint8Array(total);
        let at = 0;
        for (const p of parts) {
            out.set(p, at);
            at += p.length;
        }
        return out;
    }

    /// Read from `path` at `at` into an iovec array, returning the byte count.
    ///
    /// `fd_read` and `fd_pread` differ only in whether the file's cursor moves
    /// afterwards, so that is all their callers do; the read itself is one shape.
    #read_into(path, at, iovs, iovs_len) {
        const view = this.#view();
        const mem = this.#u8();
        let read = 0;
        for (let i = 0; i < iovs_len; i++) {
            const buf = view.getUint32(iovs + i * 8, true);
            const len = view.getUint32(iovs + i * 8 + 4, true);
            if (len === 0) continue;
            const n = this.fs.read(path, at + read, mem.subarray(buf, buf + len));
            read += n;
            if (n < len) break; // short read: end of file
        }
        return read;
    }

    #file(fd) {
        const entry = this.fds.get(fd);
        if (!entry || entry.kind !== 'file') return null;
        return entry;
    }

    /// A `filestat` is 64 bytes: dev, ino, filetype+pad, nlink, size, then three
    /// timestamps. The engine reads `size` and `filetype`; the rest is zeroed
    /// rather than invented.
    #write_filestat(ptr, filetype, size) {
        const view = this.#view();
        this.#u8().fill(0, ptr, ptr + 64);
        view.setBigUint64(ptr + 16, BigInt(filetype), true);
        view.setBigUint64(ptr + 24, 1n, true); // nlink
        view.setBigUint64(ptr + 32, BigInt(size), true);
    }

    unsupported(name) {
        this.unsupported_calls.push(name);
        console.warn(`[wasi] the engine called ${name}, which this shim does not implement`);
        return E.NOSYS;
    }

    /// The import object to instantiate with.
    imports() {
        const self = this;
        const wasi = {
            // -- clocks, randomness, environment ----------------------------

            clock_time_get(id, _precision, time_ptr) {
                // id 0 is realtime, 1 monotonic. The engine uses realtime for
                // `hello`'s localTime and the cluster clock, monotonic for cursor
                // idle timeouts, and performance.now() is monotonic in ms.
                const ns = id === 0
                    ? BigInt(Date.now()) * 1_000_000n
                    : BigInt(Math.round(performance.now() * 1e6));
                self.#view().setBigUint64(time_ptr, ns, true);
                return E.SUCCESS;
            },

            clock_res_get(_id, res_ptr) {
                self.#view().setBigUint64(res_ptr, 1000n, true); // 1 microsecond
                return E.SUCCESS;
            },

            random_get(buf, buf_len) {
                crypto.getRandomValues(self.#u8().subarray(buf, buf + buf_len));
                return E.SUCCESS;
            },

            environ_sizes_get(count_ptr, size_ptr) {
                const view = self.#view();
                view.setUint32(count_ptr, 0, true);
                view.setUint32(size_ptr, 0, true);
                return E.SUCCESS;
            },

            environ_get() {
                return E.SUCCESS; // nothing to write: the environment is empty
            },

            // -- files ------------------------------------------------------

            path_open(
                _dirfd, _dirflags, path_ptr, path_len,
                oflags, _rights_base, _rights_inheriting, _fdflags, opened_fd_ptr,
            ) {
                const path = self.#str(path_ptr, path_len);
                if (oflags & O_DIRECTORY) {
                    if (!self.fs.is_dir(path)) return E.NOTDIR;
                    const fd = self.next_fd++;
                    self.fds.set(fd, { kind: 'dir', path });
                    self.#view().setUint32(opened_fd_ptr, fd, true);
                    return E.SUCCESS;
                }
                if (self.fs.is_dir(path)) return E.ISDIR;

                const exists = self.fs.has(path);
                if (!exists && !(oflags & O_CREAT)) return E.NOENT;
                if (exists && oflags & O_EXCL) return E.EXIST;
                if (!exists) self.fs.create(path);
                // TRUNC is how the log's `create` discards a leftover rewrite --
                // see the "Log.create discards a leftover file" test. Getting this
                // wrong would let stale, hash-correct records replay as live ones.
                else if (oflags & O_TRUNC) self.fs.truncate(path, 0);

                const fd = self.next_fd++;
                self.fds.set(fd, { kind: 'file', path, offset: 0 });
                self.#view().setUint32(opened_fd_ptr, fd, true);
                return E.SUCCESS;
            },

            fd_close(fd) {
                if (!self.fds.has(fd)) return E.BADF;
                const entry = self.fds.get(fd);
                if (entry.kind === 'file') self.fs.flush(entry.path);
                self.fds.delete(fd);
                return E.SUCCESS;
            },

            fd_read(fd, iovs, iovs_len, nread_ptr) {
                const f = self.#file(fd);
                if (!f) return E.BADF;
                const n = self.#read_into(f.path, f.offset, iovs, iovs_len);
                f.offset += n;
                self.#view().setUint32(nread_ptr, n, true);
                return E.SUCCESS;
            },

            fd_pread(fd, iovs, iovs_len, offset, nread_ptr) {
                const f = self.#file(fd);
                if (!f) return E.BADF;
                const n = self.#read_into(f.path, Number(offset), iovs, iovs_len);
                self.#view().setUint32(nread_ptr, n, true);
                return E.SUCCESS;
            },

            fd_write(fd, iovs, iovs_len, nwritten_ptr) {
                // fd 1 and 2 are the engine's own warnings (std.debug.print).
                if (fd === 1 || fd === 2) {
                    const text = decoder.decode(self.#gather(iovs, iovs_len));
                    if (text.trim()) console.warn(`[multiforadb] ${text.trimEnd()}`);
                    self.#view().setUint32(nwritten_ptr, text.length, true);
                    return E.SUCCESS;
                }
                const f = self.#file(fd);
                if (!f) return E.BADF;
                const bytes = self.#gather(iovs, iovs_len);
                const n = self.fs.write(f.path, f.offset, bytes);
                f.offset += n;
                self.#view().setUint32(nwritten_ptr, n, true);
                return E.SUCCESS;
            },

            fd_pwrite(fd, iovs, iovs_len, offset, nwritten_ptr) {
                const f = self.#file(fd);
                if (!f) return E.BADF;
                const bytes = self.#gather(iovs, iovs_len);
                const n = self.fs.write(f.path, Number(offset), bytes);
                self.#view().setUint32(nwritten_ptr, n, true);
                return E.SUCCESS;
            },

            fd_seek(fd, offset, whence, newoffset_ptr) {
                const f = self.#file(fd);
                if (!f) return E.BADF;
                const delta = Number(offset);
                let next;
                switch (whence) {
                    case WHENCE_SET: next = delta; break;
                    case WHENCE_CUR: next = f.offset + delta; break;
                    case WHENCE_END: next = self.fs.size(f.path) + delta; break;
                    default: return E.INVAL;
                }
                if (next < 0) return E.INVAL;
                f.offset = next;
                self.#view().setBigUint64(newoffset_ptr, BigInt(next), true);
                return E.SUCCESS;
            },

            fd_sync(fd) {
                const f = self.#file(fd);
                if (!f) return E.BADF;
                // The commit point. Under the memory backend there is nothing
                // below to push to, but the OPFS backend makes this a real flush,
                // which is what the durability lessons turn on.
                self.fs.flush(f.path);
                return E.SUCCESS;
            },

            fd_filestat_get(fd, buf_ptr) {
                const entry = self.fds.get(fd);
                if (!entry) return E.BADF;
                if (entry.kind === 'dir') {
                    self.#write_filestat(buf_ptr, FILETYPE_DIRECTORY, 0);
                } else {
                    self.#write_filestat(buf_ptr, FILETYPE_REGULAR_FILE, self.fs.size(entry.path));
                }
                return E.SUCCESS;
            },

            path_filestat_get(_dirfd, _flags, path_ptr, path_len, buf_ptr) {
                const path = self.#str(path_ptr, path_len);
                if (self.fs.is_dir(path)) {
                    self.#write_filestat(buf_ptr, FILETYPE_DIRECTORY, 0);
                    return E.SUCCESS;
                }
                if (!self.fs.has(path)) return E.NOENT;
                self.#write_filestat(buf_ptr, FILETYPE_REGULAR_FILE, self.fs.size(path));
                return E.SUCCESS;
            },

            fd_filestat_set_size(fd, size) {
                const f = self.#file(fd);
                if (!f) return E.BADF;
                // How the pager grows the data file, and it must happen *before*
                // the range is mapped -- see grow_to's comment on write-then-extend.
                self.fs.truncate(f.path, Number(size));
                return E.SUCCESS;
            },

            fd_fdstat_get(fd, stat_ptr) {
                const entry = self.fds.get(fd);
                if (!entry && fd > 2) return E.BADF;
                const kind = !entry || entry.kind === 'dir' ? FILETYPE_DIRECTORY : FILETYPE_REGULAR_FILE;
                // 24 bytes: filetype, pad, fs_flags, pad, then two rights masks.
                // Rights are handed back as "everything" so nothing is refused on
                // a capability this shim does not model.
                self.#u8().fill(0, stat_ptr, stat_ptr + 24);
                const view = self.#view();
                view.setUint8(stat_ptr, fd <= 2 ? 2 : kind); // 2 = character device
                view.setBigUint64(stat_ptr + 8, ~0n, true);
                view.setBigUint64(stat_ptr + 16, ~0n, true);
                return E.SUCCESS;
            },

            path_unlink_file(_dirfd, path_ptr, path_len) {
                const path = self.#str(path_ptr, path_len);
                return self.fs.remove(path) ? E.SUCCESS : E.NOENT;
            },

            path_create_directory(_dirfd, path_ptr, path_len) {
                self.fs.mkdir(self.#str(path_ptr, path_len));
                return E.SUCCESS;
            },

            /// Linked since P4: `repl_node.zig` exits the process when a member
            /// cannot continue. A module has no process to end, so the call
            /// unwinds out of wasm instead -- the instance is dead either way.
            proc_exit(code) {
                throw new Error(`the engine exited with code ${code}`);
            },

            // -- present because the linker needs them, unused by the engine ---
            //
            // Verified rather than assumed: the engine has no file rename at all
            // (the only "rename" in src/ is the $rename update operator), no
            // symlinks, and never lists a directory. Each of these records itself
            // in `unsupported_calls`, so if one ever fires the smoke test says so
            // instead of the database quietly misbehaving.

            fd_filestat_set_times() {
                return self.unsupported('fd_filestat_set_times');
            },
            fd_readdir() {
                return self.unsupported('fd_readdir');
            },
            path_rename() {
                return self.unsupported('path_rename');
            },
            path_link() {
                return self.unsupported('path_link');
            },
            path_symlink() {
                return self.unsupported('path_symlink');
            },
            path_readlink() {
                return self.unsupported('path_readlink');
            },
            path_remove_directory() {
                return self.unsupported('path_remove_directory');
            },
            /// The engine waits here, and it is reached by exactly one thing: a
            /// change stream's `getMore` with nothing new to report. `maxAwaitTimeMS`
            /// says wait rather than answer empty, so the engine sleeps and looks
            /// again, up to a hundred times.
            ///
            /// This used to be a stub, which cost 100 `unsupported` warnings per
            /// idle poll and turned a wait into a busy-spin against an errno. It
            /// also went unnoticed because `shim-test.js` never polled an idle
            /// stream -- its claim that no unsupported import is ever called was
            /// true only of the paths it walked.
            ///
            /// The honest answer for a browser is "the timer already fired". A
            /// single-threaded tab cannot produce an event while the module holds
            /// the thread, so there is nothing to wait *for*: sleeping would freeze
            /// the page for the whole await and still find nothing. Reporting the
            /// clock as elapsed lets the engine finish its look and answer an empty
            /// batch, which is the truth.
            ///
            /// A subscription is 48 bytes (userdata, then a tagged union) and an
            /// event is 32 (userdata, error, type, then fd_readwrite). Only the
            /// clock arm is answered; anything else is reported as unsupported so a
            /// new caller is not silently told its fd is ready.
            poll_oneoff(in_ptr, out_ptr, nsubscriptions, nevents_ptr) {
                const view = self.#view();
                let produced = 0;
                for (let i = 0; i < nsubscriptions; i++) {
                    const sub = in_ptr + i * 48;
                    const userdata = view.getBigUint64(sub, true);
                    const tag = view.getUint8(sub + 8);
                    if (tag !== 0) return self.unsupported('poll_oneoff (fd subscription)');

                    const event = out_ptr + produced * 32;
                    self.#u8().fill(0, event, event + 32);
                    view.setBigUint64(event, userdata, true);
                    view.setUint16(event + 8, E.SUCCESS, true);
                    view.setUint8(event + 10, 0); // eventtype: clock
                    produced++;
                }
                view.setUint32(nevents_ptr, produced, true);
                return E.SUCCESS;
            },
        };
        return { wasi_snapshot_preview1: wasi };
    }
}
