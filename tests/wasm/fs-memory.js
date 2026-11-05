// A file system in a Uint8Array, behind the interface wasi.js calls.
//
// The volatile backend: everything here dies with the tab. `fs-opfs.js` is the
// other implementation of the same contract and survives a reload.
//
// **The contract**, since there are now two of it:
//
//   static async open(paths)  acquire whatever the backend needs for these paths,
//                             before the module is instantiated
//   has, is_dir, mkdir, create, remove, size, truncate, read, write, flush, list
//                             all synchronous, all callable mid-wasm-call
//   wipe, close               lifecycle
//
// The synchronous half is not a style choice: `wasi.js` answers `fd_pread` while
// the wasm module is mid-call, and there is nowhere to await. The async `open` is
// what lets a backend whose *acquisition* is async (OPFS, whose handles all arrive
// through promises) still satisfy the synchronous half afterwards.
//
// The engine only ever asks for two files (`<db>` and `<db>.data`), so this is not
// a general file system and does not try to be one. Directories exist only far
// enough for path_filestat_get to answer for the mount points.

/// Files grow by doubling, like the ArrayList they are standing in for. A data
/// file that reaches its 256 MiB reservation would otherwise be reallocated once
/// per 8 MiB growth chunk.
const min_capacity = 64 * 1024;

export class MemoryFile {
    constructor() {
        this.data = new Uint8Array(min_capacity);
        this.size = 0;
    }

    #reserve(want) {
        if (want <= this.data.length) return;
        let cap = Math.max(this.data.length, min_capacity);
        while (cap < want) cap *= 2;
        const grown = new Uint8Array(cap);
        grown.set(this.data.subarray(0, this.size));
        this.data = grown;
    }

    truncate(len) {
        this.#reserve(len);
        // Growing a file exposes zeroes, and shrinking then regrowing must not
        // bring the old bytes back -- the pager reads a range it just extended and
        // would take stale content for real content.
        if (len > this.size) this.data.fill(0, this.size, len);
        else this.data.fill(0, len, this.size);
        this.size = len;
    }

    read(offset, out) {
        if (offset >= this.size) return 0;
        const n = Math.min(out.length, this.size - offset);
        out.set(this.data.subarray(offset, offset + n));
        return n;
    }

    write(offset, bytes) {
        const end = offset + bytes.length;
        this.#reserve(end);
        // A write past the end leaves a hole, which reads as zeroes.
        if (offset > this.size) this.data.fill(0, this.size, offset);
        this.data.set(bytes, offset);
        if (end > this.size) this.size = end;
        return bytes.length;
    }
}

export class MemoryFS {
    constructor(dirs = ['/']) {
        this.files = new Map();
        this.dirs = new Set(dirs);
    }

    /// Nothing to acquire: a heap allocation needs no handle. Present so the two
    /// backends are chosen between rather than special-cased, and so the caller
    /// cannot forget the step that the OPFS one genuinely needs.
    static async open(paths) {
        const dirs = ['/'];
        for (const path of paths) {
            const parts = path.split('/').filter((p) => p.length > 0);
            parts.pop();
            let walked = '';
            for (const segment of parts) dirs.push((walked += `/${segment}`));
        }
        return new MemoryFS(dirs);
    }

    has(path) {
        return this.files.has(path);
    }

    is_dir(path) {
        return this.dirs.has(path);
    }

    mkdir(path) {
        this.dirs.add(path);
    }

    create(path) {
        const f = new MemoryFile();
        this.files.set(path, f);
        return f;
    }

    remove(path) {
        return this.files.delete(path);
    }

    size(path) {
        return this.files.get(path)?.size ?? 0;
    }

    truncate(path, len) {
        this.files.get(path).truncate(len);
    }

    read(path, offset, out) {
        return this.files.get(path).read(offset, out);
    }

    write(path, offset, bytes) {
        return this.files.get(path).write(offset, bytes);
    }

    /// Nothing to flush: there is no layer below this one. Present so the OPFS
    /// backend, where this is the durability point, can be swapped in without
    /// wasi.js knowing which it has.
    flush() {}

    /// Start over. The OPFS backend cannot simply be dropped and rebuilt -- its
    /// handles are expensive to reacquire -- so both empty themselves in place.
    wipe() {
        this.files.clear();
    }

    close() {}

    /// What the storage lessons show: the files, and how big they are.
    ///
    /// Deliberately the only method beyond the ones `wasi.js` calls. Anything
    /// richer -- handing back a whole file's bytes, say -- would be the hardest
    /// thing for the planned OPFS backend to provide, so it does not get added
    /// until a lesson genuinely needs it.
    list() {
        return [...this.files.entries()]
            .map(([path, f]) => ({ path, size: f.size }))
            .sort((a, b) => a.path.localeCompare(b.path));
    }
}
