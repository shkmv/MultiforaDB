/*
 * multiforadb.h -- the embedded MongoDB-compatible engine as a C library.
 *
 * The design is docs/C_API_DESIGN_REVIEW.md and the implementation is
 * src/capi.zig; this header is hand-written and is the ABI.
 *
 * The shape in one paragraph: open a database and get a handle, send a BSON
 * command document, read a BSON reply document, close. There is no cursor type
 * and no typed CRUD -- a cursor here is a `getMore` command, exactly as it is
 * over the wire, and a second command layer beside this one would drift from
 * the first.
 *
 * Two contracts the compiler cannot state:
 *
 *   1. A handle is single-threaded. Calls on one handle are not reentrant, and
 *      the caller owes happens-before between two of them -- any mutex or
 *      thread join it already has supplies that. Concurrency means more
 *      handles, not more threads on one.
 *
 *   2. The reply is borrowed. mfdb_reply() points into the handle's own buffer
 *      and stays valid until the next call on that handle. Copy it if you need
 *      it longer; never free it.
 *
 * Errors split in two, and the split is the design. A *MongoDB* error is not an
 * error of this API: it comes back as an ordinary reply document with `ok: 0`
 * and a numeric `code`, the same one a driver would see. mfdb_error() reports
 * only the failures that have no reply -- a bad handle, a document that will not
 * parse, an engine that could not open.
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
 * or "" for a standalone; a name makes `hello` advertise a replica set, which
 * is what turns retryable writes and transactions on in a client.
 *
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
 * wire is a property of a frame this API does not accept, so a `{w: 0}` write
 * is simply acknowledged here.
 */
int64_t mfdb_command(int32_t handle, const uint8_t *doc, size_t len);

/*
 * The bytes of this handle's most recent reply, as a BSON document, or NULL if
 * there is none. Borrowed -- see contract 2 above. The length is what
 * mfdb_command() returned.
 */
const uint8_t *mfdb_reply(int32_t handle);

/*
 * The most recent failure's name, NUL-terminated, or "" if the last call
 * succeeded. Valid until the next call on any handle.
 */
const char *mfdb_error(void);

/*
 * Expire documents under TTL indexes. Returns how many were removed, or -1.
 *
 * This is not optional maintenance. The server runs it on a timer of its own
 * (a fiber, not engine state), so a library whose host never calls it accepts
 * `expireAfterSeconds` and then expires nothing. Call it on whatever cadence
 * suits the host; the engine reads the wall clock itself.
 *
 * A non-negative return with a non-empty mfdb_error() means the sweep worked
 * and the checkpoint or compaction behind it did not -- the expiries are
 * durable either way.
 */
int32_t mfdb_sweep_ttl(int32_t handle);

/*
 * Reap cursors nobody has touched for the registry's idle timeout (ten minutes
 * by default; see mfdb_configure_cursors). Returns how many were reclaimed, or
 * -1. Zero is an answer, not a failure. The server's other timer.
 */
int32_t mfdb_sweep_cursors(int32_t handle);

/*
 * Abort transactions left open past the lifetime limit (sixty seconds, matching
 * mongod's transactionLifetimeLimitSeconds) and reap idle sessions. Returns how
 * many transactions were aborted, or -1. Zero is an answer, not a failure.
 *
 * A host that never calls this grows its data file. An open transaction pins a
 * snapshot, and a pinned snapshot stops the engine reclaiming space any version
 * it might read lives in -- so a caller that opens a transaction and abandons it
 * costs disk until something ends it. The server has a timer fiber for this; a
 * library handle has no fibers, so it is yours. Once a minute is ample.
 */
int32_t mfdb_sweep_sessions(int32_t handle);

/*
 * Publish a checkpoint now: everything durable, the log reclaimed. Returns 0,
 * or -1.
 *
 * The engine arms its own from the log's growth, so a host never has to call
 * this. It exists because "make it all durable before I exit" is a thing an
 * embedder wants to say and a library has no signal handler to say it for them.
 */
int32_t mfdb_checkpoint(int32_t handle);

/*
 * Resize the cursor registry and set its idle timeout in milliseconds. Returns
 * 0, or -1. Zero or a negative timeout disables idle expiry.
 *
 * Legal only before the first cursor is opened -- it drops every cursor, so it
 * refuses with `CursorsOpen` rather than doing that behind a caller's back.
 * These are the server's --max-open-cursors and --cursor-timeout-ms.
 */
int32_t mfdb_configure_cursors(int32_t handle, uint32_t capacity, int64_t idle_timeout_ms);

/*
 * The library's own version, NUL-terminated. Not the MongoDB version this
 * engine reports to clients -- ask `buildInfo` for that one.
 */
const char *mfdb_version(void);

#ifdef __cplusplus
}
#endif

#endif /* MULTIFORADB_H */
