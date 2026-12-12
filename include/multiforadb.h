/*
 * multiforadb.h: the MongoDB-compatible engine as a C library.
 *
 * The design is docs/C_API_DESIGN_REVIEW.md and the implementation is
 * src/capi.zig; this header is hand-written and is the ABI.
 *
 * Usage: open a database and get a handle, send a BSON command document, read
 * a BSON reply document, close. There is no cursor type and no typed CRUD: a
 * cursor is a `getMore` command, as over the wire. A second command layer
 * beside this one would drift from the first.
 *
 * Two contracts the compiler cannot state:
 *
 *   1. A handle is single-threaded. Calls on one handle are not reentrant, and
 *      the caller must ensure happens-before between two of them (any mutex
 *      or thread join it already has does that). For concurrency, open more
 *      handles; do not share one between threads.
 *
 *   2. The reply is borrowed. mfdb_reply() points into the handle's own buffer
 *      and stays valid until the next call on that handle. Copy it if you need
 *      it longer; never free it.
 *
 * There are two kinds of error. A MongoDB error is not an error of this API:
 * it comes back as an ordinary reply document with `ok: 0` and a numeric
 * `code`, the same one a driver would see. mfdb_error() reports only failures
 * that have no reply: a bad handle, a document that does not parse, an engine
 * that could not open.
 */

#ifndef MULTIFORADB_H
#define MULTIFORADB_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Open a database and return its handle, or -1 with mfdb_error() set.
 *
 * `path` names the append-only log; the data file is `<path>.data` beside it.
 * Relative paths resolve against the working directory. `repl_set` may be NULL
 * or "" for a standalone. A name makes `hello` advertise a replica set, which
 * enables retryable writes and transactions in a client.
 *
 * Each handle exclusively locks its database until mfdb_close(). Opening a path
 * held by a server or another handle returns -1 with DatabaseInUse.
 * At most 16 handles may be open in one process.
 */
int32_t mfdb_open(const char *path, const char *repl_set);

/*
 * Close cleanly: flush the log, unmap the data file, release the slot. The
 * handle and any reply borrowed from it are invalid afterwards. Closing an
 * already-closed or never-opened handle is a no-op.
 */
void mfdb_close(int32_t handle);

/*
 * Run one command. `doc` is a BSON document holding the command, its arguments
 * and `$db`. Returns the reply's length in bytes, or -1.
 *
 * A non-negative return is always positive: every command answers, including a
 * failed one. The unacknowledged-write flag that suppresses a reply over the
 * wire belongs to a frame this API does not accept, so a `{w: 0}` write is
 * acknowledged here.
 */
int64_t mfdb_command(int32_t handle, const uint8_t *doc, size_t len);

/*
 * The bytes of this handle's most recent reply, as a BSON document, or NULL if
 * there is none. Borrowed (see contract 2 above). The length is what
 * mfdb_command() returned.
 */
const uint8_t *mfdb_reply(int32_t handle);

/*
 * The most recent failure's name, NUL-terminated, or "" if the last call
 * succeeded. Valid until the next call on this thread.
 */
const char *mfdb_error(void);

/*
 * Expire documents under TTL indexes. Returns how many were removed, or -1.
 *
 * The host must call this. The server runs it on its own timer (a fiber, not
 * engine state), so if the host never calls it, the library accepts
 * `expireAfterSeconds` and expires nothing. Call it at any interval that suits
 * the host; the engine reads the wall clock itself.
 *
 * A non-negative return with a non-empty mfdb_error() means the sweep worked
 * and the checkpoint or compaction after it failed. The expiries are durable
 * either way.
 */
int32_t mfdb_sweep_ttl(int32_t handle);

/*
 * Reap cursors nobody has touched for the registry's idle timeout (ten minutes
 * by default; see mfdb_configure_cursors). Returns how many were reclaimed, or
 * -1. Zero is a success, not a failure. The server runs this on a timer too.
 */
int32_t mfdb_sweep_cursors(int32_t handle);

/*
 * Abort transactions left open past the lifetime limit (sixty seconds, matching
 * mongod's transactionLifetimeLimitSeconds) and reap idle sessions. Returns how
 * many transactions were aborted, or -1. Zero is a success, not a failure.
 *
 * If the host never calls this, the data file grows. An open transaction pins
 * a snapshot, and the engine cannot reclaim space holding any version that
 * snapshot might read. An abandoned transaction therefore costs disk until
 * something ends it. The server has a timer fiber for this; a library handle
 * has no fibers, so the host must call it. Once a minute is enough.
 */
int32_t mfdb_sweep_sessions(int32_t handle);

/*
 * Publish a checkpoint now: everything durable, the log reclaimed. Returns 0,
 * or -1.
 *
 * The engine schedules its own checkpoints from the log's growth, so a host
 * never has to call this. It lets the host make everything durable before
 * exit, since the library has no signal handler to do it.
 */
int32_t mfdb_checkpoint(int32_t handle);

/*
 * Resize the cursor registry and set its idle timeout in milliseconds. Returns
 * 0, or -1. Zero or a negative timeout disables idle expiry.
 *
 * Allowed only before the first cursor is opened. It would drop every cursor,
 * so it refuses with `CursorsOpen` instead.
 * These are the server's --max-open-cursors and --cursor-timeout-ms.
 */
int32_t mfdb_configure_cursors(int32_t handle, uint32_t capacity, int64_t idle_timeout_ms);

/*
 * The library's own version, NUL-terminated. Not the MongoDB version this
 * engine reports to clients; ask `buildInfo` for that.
 */
const char *mfdb_version(void);

#ifdef __cplusplus
}
#endif

#endif /* MULTIFORADB_H */
