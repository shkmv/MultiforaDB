// The mfdb_* surface, with the byte marshalling folded away.
//
// One class for every host. The browser and the Node harnesses differ in exactly
// one thing -- whose WASI implementation they hand the module -- so that is
// injected (`instantiate`'s `host` option) and nothing else is. Running the Node
// tools against Node's own WASI still proves the module against an implementation
// nobody here wrote, which is the point of having two; it does not require two
// copies of the alloc/dispatch/free contract, which is what it used to have.
//
// Every reply is copied out of wasm memory before returning. `mfdb_reply_ptr`
// borrows the instance's own buffer, which the next call is free to reuse, and
// wasm memory can be detached entirely by a growth -- so a Uint8Array handed to
// the caller would be a use-after-free waiting for a big enough result.

import { WASI } from './wasi.js';
import { MemoryFS } from './fs-memory.js';

export const DB_PATH = '/db/multiforadb.log';

/// The directory the database lives in, and the name a host must mount it under.
/// Derived from DB_PATH so the two cannot drift: `fs-memory.js` pre-creates this
/// directory and Node's WASI preopens the real one at the same name.
export const DB_DIR = DB_PATH.slice(0, DB_PATH.lastIndexOf('/'));

/// A file system with the database's directory already present.
///
/// One place that knows `/db` has to exist before the engine opens a file in it,
/// derived from DB_PATH rather than spelled again.
export function memory_fs() {
    return new MemoryFS(['/', DB_DIR]);
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export class Engine {
    constructor(instance, wasi, fs) {
        this.e = instance.exports;
        this.wasi = wasi;
        this.fs = fs;
        this.handle = -1;
    }

    /// Instantiate from bytes or an already-compiled module.
    ///
    /// `host` lets a caller supply its own WASI implementation: the browser gets
    /// the shim in wasi.js, and the Node harnesses pass Node's own. That is the
    /// only thing that differs between them, so it is the only thing injected --
    /// everything below this line, the whole `mfdb_*` marshalling contract, is
    /// shared rather than written twice.
    static async instantiate(source, { fs = memory_fs(), host = null } = {}) {
        const wasi = host ?? new WASI(fs);
        const module = source instanceof WebAssembly.Module
            ? source
            : await WebAssembly.compile(source);
        const instance = await WebAssembly.instantiate(module, wasi.imports());
        wasi.attach(instance);
        return new Engine(instance, wasi, fs);
    }

    #mem() {
        return new Uint8Array(this.e.memory.buffer);
    }

    #push(bytes) {
        const ptr = this.e.mfdb_alloc(bytes.length);
        if (ptr === 0) throw new Error('out of wasm memory');
        this.#mem().set(bytes, ptr);
        return ptr;
    }

    #take() {
        const ptr = this.e.mfdb_reply_ptr();
        const len = this.e.mfdb_reply_len();
        return this.#mem().slice(ptr, ptr + len);
    }

    error() {
        const ptr = this.e.mfdb_error_ptr();
        const len = this.e.mfdb_error_len();
        if (len === 0) return '';
        return decoder.decode(this.#mem().subarray(ptr, ptr + len));
    }

    open(path = DB_PATH, repl_set = '') {
        const p = encoder.encode(path);
        const r = encoder.encode(repl_set);
        const p_ptr = this.#push(p);
        const r_ptr = r.length ? this.#push(r) : 0;
        this.handle = this.e.mfdb_open(p_ptr, p.length, r_ptr, r.length);
        this.e.mfdb_free(p_ptr, p.length);
        if (r_ptr) this.e.mfdb_free(r_ptr, r.length);
        if (this.handle < 0) throw new Error(`could not open the database: ${this.error()}`);
        return this.handle;
    }

    /// One framed wire message in, the reply frame out. Empty means the request
    /// set moreToCome and the engine deliberately did not answer.
    dispatch(frame) {
        const ptr = this.#push(frame);
        const n = this.e.mfdb_dispatch(this.handle, ptr, frame.length);
        this.e.mfdb_free(ptr, frame.length);
        if (n < 0) throw new Error(this.error());
        return n === 0 ? new Uint8Array(0) : this.#take();
    }

    /// Expire documents under TTL indexes, and reap idle cursors. Returns how
    /// many of each went.
    ///
    /// The server runs both on timers of its own (`ttl_monitor` and
    /// `cursor_monitor` in src/server.zig); a wasm module has no fibers, so
    /// without a caller here a TTL index accepts `expireAfterSeconds` and then
    /// never expires anything. See mfdb_sweep_ttl in src/wasm.zig.
    sweep() {
        const expired = this.e.mfdb_sweep_ttl(this.handle);
        if (expired < 0) throw new Error(this.error());
        const cursors = this.e.mfdb_sweep_cursors(this.handle);
        if (cursors < 0) throw new Error(this.error());
        return { expired, cursors };
    }

    stats() {
        if (this.e.mfdb_stats(this.handle) < 0) throw new Error(this.error());
        return this.#take();
    }

    checkpoint() {
        if (this.e.mfdb_checkpoint(this.handle) < 0) throw new Error(this.error());
    }

    close() {
        this.e.mfdb_close(this.handle);
        this.handle = -1;
    }

    /// Abandon the engine without closing it: no flush, no unmap, nothing given a
    /// chance to become durable. See mfdb_kill in src/wasm.zig -- this is what the
    /// recovery lesson uses, and the whole point is that it is not a clean close.
    kill() {
        this.e.mfdb_kill(this.handle);
        this.handle = -1;
    }

    /// The files as the engine left them, for the storage lessons. Empty when the
    /// host owns its own file system (the Node harnesses, which use real files).
    files() {
        return this.fs?.list() ?? [];
    }
}
