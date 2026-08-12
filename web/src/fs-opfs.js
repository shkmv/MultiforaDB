// The same file system, backed by the Origin Private File System, so a database
// survives closing the tab.
//
// Interchangeable with fs-memory.js, and the interface is unchanged: `wasi.js`
// calls it synchronously from inside a wasm call, where there is nowhere to await.
// What made that possible is `FileSystemSyncAccessHandle`, whose read, write,
// getSize, truncate and flush really are synchronous.
//
// The difficulty is not those methods, it is *getting* one: every step that
// acquires a handle -- `navigator.storage.getDirectory`, `getFileHandle`,
// `createSyncAccessHandle` -- is async. So acquisition is a separate, explicit
// phase. `open()` takes every path the engine will ever name and holds a handle for
// each before the module is instantiated; after that the object answers
// synchronously forever. That precondition is the whole contract, and it is a
// method rather than a comment because a backend that only documented it would be
// one refactor away from being wrong.
//
// It is affordable because the engine names exactly two files, `<db>` and
// `<db>.data`, and never renames, never lists a directory, and only deletes in
// tests. Everything in the storage lessons -- the log growing, the checkpoint
// truncating it, replay after a kill -- happens inside those two.
//
// Requires a worker (sync access handles exist nowhere else) and a secure context,
// which localhost counts as. `available()` is the guard; the caller falls back to
// the memory backend rather than failing to boot.

/// A handle is exclusive: while one is open for a file, `createSyncAccessHandle`
/// on the same file throws NoModificationAllowedError. A reloaded page usually
/// gets the previous worker's handles released before it asks, but "usually" is
/// not a guarantee -- the release is tied to the old worker being torn down, which
/// races the new one starting. So acquisition retries briefly.
const acquire_attempts = 12;
const acquire_delay_ms = 60;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export class OpfsFS {
    constructor(handles, dirs) {
        /// path -> FileSystemSyncAccessHandle
        this.handles = handles;
        this.dirs = dirs;
    }

    /// Whether this backend can work here at all.
    ///
    /// Three things have to hold: OPFS itself, sync access handles (worker-only,
    /// and the property is on the prototype rather than detectable per instance),
    /// and a secure context. Checked rather than assumed because the fallback is a
    /// working tutorial with no persistence, not a broken page.
    static available() {
        return (
            typeof navigator !== 'undefined' &&
            navigator.storage?.getDirectory !== undefined &&
            typeof FileSystemFileHandle !== 'undefined' &&
            'createSyncAccessHandle' in FileSystemFileHandle.prototype
        );
    }

    /// Acquire a handle for every path, creating any missing file or directory.
    ///
    /// A file created here starts empty, and empty is exactly what the engine reads
    /// as "not there yet": `storage.Log.open_mode` writes a fresh header when the
    /// first read returns zero bytes, and `Pager.open` says outright that "a
    /// zero-length file is as good as absent". So pre-creating both files needs no
    /// bookkeeping to pretend they are missing -- the engine's own freshness rules
    /// already cover it.
    static async open(paths) {
        const root = await navigator.storage.getDirectory();
        const handles = new Map();
        const dirs = new Set(['/']);
        try {
            for (const path of paths) {
                const parts = path.split('/').filter((p) => p.length > 0);
                const name = parts.pop();
                let dir = root;
                let walked = '';
                for (const segment of parts) {
                    dir = await dir.getDirectoryHandle(segment, { create: true });
                    walked += `/${segment}`;
                    dirs.add(walked);
                }
                const file = await dir.getFileHandle(name, { create: true });
                handles.set(path, await acquire(file, path));
            }
        } catch (err) {
            // Release whatever was taken, or the next attempt inherits our locks.
            for (const handle of handles.values()) {
                try {
                    handle.close();
                } catch {
                    // Already gone; nothing better to do while unwinding.
                }
            }
            throw err;
        }
        return new OpfsFS(handles, dirs);
    }

    #handle(path) {
        const handle = this.handles.get(path);
        if (handle === undefined) {
            // Reaching here means the engine named a file `open()` was not told
            // about, which no amount of retrying fixes. Loud, because the
            // alternative is a database silently missing a file.
            throw new Error(`fs-opfs: no handle for '${path}' — pass it to OpfsFS.open()`);
        }
        return handle;
    }

    // -- the synchronous interface wasi.js calls -------------------------------

    has(path) {
        return this.handles.has(path);
    }

    is_dir(path) {
        return this.dirs.has(path);
    }

    mkdir(path) {
        // Directories are created during acquisition, when awaiting is still
        // allowed. Recording it keeps `is_dir` honest for a path made later.
        this.dirs.add(path);
    }

    create(path) {
        // The handle already exists; "creating" it is emptying it, which is what
        // `Log.create` means by it -- see the "discards a leftover file" test.
        this.#handle(path).truncate(0);
    }

    remove(path) {
        if (!this.handles.has(path)) return false;
        this.#handle(path).truncate(0);
        return true;
    }

    size(path) {
        return this.#handle(path).getSize();
    }

    truncate(path, len) {
        this.#handle(path).truncate(len);
    }

    read(path, offset, out) {
        return this.#handle(path).read(out, { at: offset });
    }

    write(path, offset, bytes) {
        return this.#handle(path).write(bytes, { at: offset });
    }

    /// The durability point. `fd_sync` reaches here, which is the engine's one
    /// fsync per command -- the moment an acknowledged write becomes something a
    /// reload will still find.
    flush(path) {
        if (path === undefined) {
            for (const handle of this.handles.values()) handle.flush();
            return;
        }
        this.#handle(path).flush();
    }

    list() {
        return [...this.handles.entries()]
            .map(([path, handle]) => ({ path, size: handle.getSize() }))
            .sort((a, b) => a.path.localeCompare(b.path));
    }

    // -- lifecycle -------------------------------------------------------------

    /// Empty every file, for a tutorial that wants to start over.
    ///
    /// Truncated rather than deleted so the handles stay valid: removing the entry
    /// would invalidate them and force the whole async acquisition again.
    wipe() {
        for (const handle of this.handles.values()) {
            handle.truncate(0);
            handle.flush();
        }
    }

    close() {
        for (const handle of this.handles.values()) {
            try {
                handle.flush();
                handle.close();
            } catch {
                // Best effort: a handle that cannot be closed is one the next page
                // load will have to wait out, which `acquire` is written to do.
            }
        }
        this.handles.clear();
    }
}

async function acquire(file, path) {
    let last;
    for (let attempt = 0; attempt < acquire_attempts; attempt++) {
        try {
            return await file.createSyncAccessHandle();
        } catch (err) {
            last = err;
            // Anything other than the exclusivity error will not improve by waiting.
            if (err?.name !== 'NoModificationAllowedError' && err?.name !== 'InvalidStateError') {
                throw err;
            }
            await sleep(acquire_delay_ms);
        }
    }
    throw new Error(
        `fs-opfs: '${path}' is still locked by another tab or a worker that has not ` +
        `finished shutting down (${last?.name ?? 'unknown'})`,
    );
}
