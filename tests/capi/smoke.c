/*
 * The C API's lifecycle gate: everything a byte-for-byte diff against the TCP
 * server cannot see.
 *
 * tests/capi/diff.c is the other half: it checks that the replies match the
 * server's. This one checks what only applies to a library: handle validity,
 * that a borrowed reply is borrowed, that an error with no reply is reported
 * out of band while a MongoDB error is not, and that the two sweeps the server
 * runs on timers work when a host calls them.
 *
 * Run: zig build capi-smoke   (or `zig build test`, which depends on it)
 */

/* Expose nanosleep and mkdtemp under strict C11 on POSIX hosts. */
#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "multiforadb.h"
#include "bson.h"

static int failures = 0;

static void check(const char *label, long long got, long long want) {
    int ok = got == want;
    if (!ok) failures++;
    printf("%s  %s", ok ? "ok  " : "FAIL", label);
    if (!ok) printf("\n        got  %lld\n        want %lld", got, want);
    printf("\n");
}

static void check_str(const char *label, const char *got, const char *want) {
    int ok = strcmp(got, want) == 0;
    if (!ok) failures++;
    printf("%s  %s", ok ? "ok  " : "FAIL", label);
    if (!ok) printf("\n        got  \"%s\"\n        want \"%s\"", got, want);
    printf("\n");
}

/* One command, with the reply left borrowed for the caller to read. */
static const uint8_t *run(int32_t h, bson_buf *cmd) {
    int64_t n = mfdb_command(h, cmd->p, cmd->len);
    if (n < 0) {
        printf("FAIL  mfdb_command: %s\n", mfdb_error());
        failures++;
        return NULL;
    }
    return mfdb_reply(h);
}

static void sleep_ms(int ms) {
    struct timespec ts = { ms / 1000, (long)(ms % 1000) * 1000000L };
    nanosleep(&ts, NULL);
}

int main(void) {
    char dir[] = "/tmp/mfdb-capi-XXXXXX";
    if (mkdtemp(dir) == NULL) {
        perror("mkdtemp");
        return 1;
    }
    char path[256];
    snprintf(path, sizeof path, "%s/multiforadb.log", dir);

    printf("ok    mfdb_version: %s\n", mfdb_version());

    int32_t h = mfdb_open(path, NULL);
    if (h < 0) {
        printf("FAIL  mfdb_open: %s\n", mfdb_error());
        return 1;
    }
    check("mfdb_open handle is the first slot", h, 0);
    check_str("mfdb_error is empty after a success", mfdb_error(), "");

    int32_t duplicate = mfdb_open(path, NULL);
    check("second open of the same database is refused", duplicate, -1);
    check_str("second open reports the file owner", mfdb_error(), "DatabaseInUse");
    if (duplicate >= 0) mfdb_close(duplicate);

    char alias[256], alias_lock[272];
    snprintf(alias, sizeof alias, "%s/alias.log", dir);
    if (symlink(path, alias) != 0) return 1;
    int32_t aliased = mfdb_open(alias, NULL);
    check("WAL symlink shares the existing owner's lock", aliased, -1);
    check_str("aliased open reports the file owner", mfdb_error(), "DatabaseInUse");
    if (aliased >= 0) mfdb_close(aliased);
    unlink(alias);
    snprintf(alias_lock, sizeof alias_lock, "%s.lock", alias);
    unlink(alias_lock);

    /* Before any cursor exists, so the registry may still be replaced. A one
     * millisecond idle timeout makes mfdb_sweep_cursors observable; the
     * default is ten minutes and a test cannot wait for it. */
    check("configure_cursors", mfdb_configure_cursors(h, 8, 1), 0);

    {
        BSON_BUF(cmd, 256);
        size_t d = bw_open(&cmd);
        bw_i32(&cmd, "hello", 1);
        bw_str(&cmd, "$db", "admin");
        bw_close(&cmd, d);
        const uint8_t *r = run(h, &cmd);
        check("hello ok", (long long)br_ok(r), 1);
        check("hello maxWireVersion", br_num(r, "maxWireVersion"), 9);
    }

    {
        BSON_BUF(cmd, 512);
        size_t d = bw_open(&cmd);
        bw_str(&cmd, "insert", "users");
        size_t a = bw_arr(&cmd, "documents");
        for (int i = 0; i < 3; i++) {
            char key[4];
            snprintf(key, sizeof key, "%d", i);
            size_t e = bw_doc(&cmd, key);
            bw_i32(&cmd, "_id", i + 1);
            bw_i32(&cmd, "born", 1815 + i * 50);
            bw_close(&cmd, e);
        }
        bw_close(&cmd, a);
        bw_str(&cmd, "$db", "test");
        bw_close(&cmd, d);
        const uint8_t *r = run(h, &cmd);
        check("insert ok", (long long)br_ok(r), 1);
        check("insert n", br_num(r, "n"), 3);
    }

    {
        BSON_BUF(cmd, 512);
        size_t d = bw_open(&cmd);
        bw_str(&cmd, "find", "users");
        size_t f = bw_doc(&cmd, "filter");
        size_t lt = bw_doc(&cmd, "born");
        bw_i32(&cmd, "$lt", 1900);
        bw_close(&cmd, lt);
        bw_close(&cmd, f);
        bw_str(&cmd, "$db", "test");
        bw_close(&cmd, d);
        const uint8_t *r = run(h, &cmd);
        const uint8_t *c = br_find(r, "cursor", NULL);
        const uint8_t *batch = br_find(c, "firstBatch", NULL);
        check("find matched two", br_count(batch), 2);
    }

    /* A MongoDB error is a reply, not an API failure: the reply carries ok: 0
     * and a code, and mfdb_error() stays empty. A host that checked only
     * mfdb_error() would treat this command as a success; that is why the two
     * are separate. */
    {
        BSON_BUF(cmd, 128);
        size_t d = bw_open(&cmd);
        bw_i32(&cmd, "bogusCommand", 1);
        bw_str(&cmd, "$db", "test");
        bw_close(&cmd, d);
        const uint8_t *r = run(h, &cmd);
        check("an unknown command answers ok: 0", (long long)br_ok(r), 0);
        check("...with CommandNotFound", br_num(r, "code"), 59);
        check_str("...and no API-level error", mfdb_error(), "");
    }

    /* The borrowed-reply contract: the pointer is the same buffer and the bytes
     * in it are the next reply's. A host that kept the pointer across a call
     * would be reading this. */
    {
        BSON_BUF(ping, 128);
        size_t d = bw_open(&ping);
        bw_i32(&ping, "ping", 1);
        bw_str(&ping, "$db", "admin");
        bw_close(&ping, d);
        int64_t n1 = mfdb_command(h, ping.p, ping.len);
        const uint8_t *first = mfdb_reply(h);
        uint8_t copy[256];
        memcpy(copy, first, (size_t)n1);

        BSON_BUF(bi, 128);
        size_t d2 = bw_open(&bi);
        bw_i32(&bi, "buildInfo", 1);
        bw_str(&bi, "$db", "admin");
        bw_close(&bi, d2);
        int64_t n2 = mfdb_command(h, bi.p, bi.len);
        const uint8_t *second = mfdb_reply(h);
        check("the reply buffer is reused", first == second, 1);
        check("the borrowed bytes changed under it", memcmp(copy, second, (size_t)(n1 < n2 ? n1 : n2)) != 0, 1);
        check("buildInfo answered", (long long)br_ok(second), 1);
    }

    /* Failures that have no reply, which is all mfdb_error is for. */
    {
        BSON_BUF(cmd, 128);
        size_t d = bw_open(&cmd);
        bw_i32(&cmd, "ping", 1);
        bw_str(&cmd, "$db", "admin");
        bw_close(&cmd, d);
        check("a handle nobody opened is refused", mfdb_command(41, cmd.p, cmd.len), -1);
        check_str("...as BadHandle", mfdb_error(), "BadHandle");
        check("a truncated document is refused", mfdb_command(h, cmd.p, 4), -1);
        printf("ok    ...as %s\n", mfdb_error());
        check("mfdb_reply on a bad handle is NULL", mfdb_reply(41) == NULL, 1);
    }

    /* TTL. The server sweeps on a timer of its own; a library's host is that
     * timer, and without the call the index accepts expireAfterSeconds and
     * expires nothing. */
    {
        BSON_BUF(cmd, 512);
        size_t d = bw_open(&cmd);
        bw_str(&cmd, "createIndexes", "sessions");
        size_t a = bw_arr(&cmd, "indexes");
        size_t e = bw_doc(&cmd, "0");
        size_t k = bw_doc(&cmd, "key");
        bw_i32(&cmd, "created", 1);
        bw_close(&cmd, k);
        bw_str(&cmd, "name", "created_1");
        bw_i32(&cmd, "expireAfterSeconds", 0);
        bw_close(&cmd, e);
        bw_close(&cmd, a);
        bw_str(&cmd, "$db", "test");
        bw_close(&cmd, d);
        check("ttl createIndexes ok", (long long)br_ok(run(h, &cmd)), 1);
    }
    {
        BSON_BUF(cmd, 256);
        size_t d = bw_open(&cmd);
        bw_str(&cmd, "insert", "sessions");
        size_t a = bw_arr(&cmd, "documents");
        size_t e = bw_doc(&cmd, "0");
        bw_i32(&cmd, "_id", 1);
        bw_date(&cmd, "created", 0); /* the epoch, expired by any cutoff */
        bw_close(&cmd, e);
        bw_close(&cmd, a);
        bw_str(&cmd, "$db", "test");
        bw_close(&cmd, d);
        check("ttl insert n", br_num(run(h, &cmd), "n"), 1);
    }
    {
        BSON_BUF(cmd, 256);
        size_t d = bw_open(&cmd);
        bw_str(&cmd, "find", "sessions");
        size_t f = bw_doc(&cmd, "filter");
        bw_close(&cmd, f);
        bw_str(&cmd, "$db", "test");
        bw_close(&cmd, d);
        const uint8_t *before = run(h, &cmd);
        check("ttl doc is there before the sweep", br_count(br_find(br_find(before, "cursor", NULL), "firstBatch", NULL)), 1);
        check("mfdb_sweep_ttl expired it", mfdb_sweep_ttl(h), 1);
        const uint8_t *after = run(h, &cmd);
        check("ttl doc is gone after the sweep", br_count(br_find(br_find(after, "cursor", NULL), "firstBatch", NULL)), 0);
    }

    /* Cursors. The idle timeout is one millisecond, set above, so this reaches
     * the reaping path the browser front-end's test could not. */
    {
        BSON_BUF(cmd, 256);
        size_t d = bw_open(&cmd);
        bw_str(&cmd, "find", "users");
        size_t f = bw_doc(&cmd, "filter");
        bw_close(&cmd, f);
        bw_i32(&cmd, "batchSize", 1);
        bw_str(&cmd, "$db", "test");
        bw_close(&cmd, d);
        const uint8_t *r = run(h, &cmd);
        int64_t id = br_num(br_find(r, "cursor", NULL), "id");
        check("a batched find left a cursor open", id != 0, 1);
        check("a cursor used a moment ago is not reaped", mfdb_sweep_cursors(h), 0);
        sleep_ms(5);
        check("an idle one is", mfdb_sweep_cursors(h), 1);

        BSON_BUF(more, 256);
        size_t d2 = bw_open(&more);
        bw_i64(&more, "getMore", id);
        bw_str(&more, "collection", "users");
        bw_str(&more, "$db", "test");
        bw_close(&more, d2);
        const uint8_t *gm = run(h, &more);
        check("the reaped cursor is gone", (long long)br_ok(gm), 0);
        check("...as CursorNotFound", br_num(gm, "code"), 43);

        /* The registry may not be reconfigured with a cursor live. The engine
         * asserts that, so the API has to refuse before it gets there. */
        BSON_BUF(again, 256);
        size_t d3 = bw_open(&again);
        bw_str(&again, "find", "users");
        size_t f2 = bw_doc(&again, "filter");
        bw_close(&again, f2);
        bw_i32(&again, "batchSize", 1);
        bw_str(&again, "$db", "test");
        bw_close(&again, d3);
        run(h, &again);
        check("configure_cursors refuses with one open", mfdb_configure_cursors(h, 4, 1000), -1);
        check_str("...as CursorsOpen", mfdb_error(), "CursorsOpen");
    }

    check("mfdb_checkpoint", mfdb_checkpoint(h), 0);
    mfdb_close(h);
    /* Closing twice must not fault. The second close has no instance to find,
     * the same lookup a command on a closed handle makes. */
    mfdb_close(h);
    check("a closed handle answers nothing", mfdb_sweep_ttl(h), -1);
    check_str("...as BadHandle", mfdb_error(), "BadHandle");

    /* Reopen: the documents come back from the checkpoint plus the log. */
    {
        int32_t again = mfdb_open(path, NULL);
        check("reopened", again >= 0, 1);
        BSON_BUF(cmd, 256);
        size_t d = bw_open(&cmd);
        bw_str(&cmd, "find", "users");
        size_t f = bw_doc(&cmd, "filter");
        bw_close(&cmd, f);
        bw_str(&cmd, "$db", "test");
        bw_close(&cmd, d);
        const uint8_t *r = run(again, &cmd);
        check("reopen recovers 3 docs", br_count(br_find(br_find(r, "cursor", NULL), "firstBatch", NULL)), 3);

        /* The expiry was a delete and deletes are logged, so replay must not
         * bring it back. A sweep alone does not test this. */
        BSON_BUF(sess, 256);
        size_t d2 = bw_open(&sess);
        bw_str(&sess, "find", "sessions");
        size_t f2 = bw_doc(&sess, "filter");
        bw_close(&sess, f2);
        bw_str(&sess, "$db", "test");
        bw_close(&sess, d2);
        const uint8_t *s = run(again, &sess);
        check("the expired document did not come back", br_count(br_find(br_find(s, "cursor", NULL), "firstBatch", NULL)), 0);
        mfdb_close(again);
    }

    printf(failures == 0 ? "\nCAPI SMOKE OK\n" : "\nCAPI SMOKE FAILED (%d)\n", failures);
    return failures == 0 ? 0 : 1;
}
