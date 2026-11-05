/*
 * The C API's replies against a real TCP server's, body for body.
 *
 * This is the gate the design review aimed at one specific risk. `wire.finish`
 * frames a reply; `capi.zig` writes the same `reply.pairs` as a bare document,
 * one step earlier. That is a second rendering of the same thing, and a second
 * rendering is exactly the drift `wasm.zig`'s header forbids -- it had already
 * happened once, when the two front-ends were copies of the same thirty
 * statements and had diverged on the internal-error text.
 *
 * Comparing decoded fields would not settle it: two renderings can agree on
 * `{ok: 1}` and disagree about field order, integer widths, or a field one of
 * them forgot. Comparing the bytes does.
 *
 * The shape is tests/wasm/wire-diff.js, which does the same job for the wasm
 * front-end, and the command list is deliberately the same one: every command
 * deterministic, explicit `_id`s so no ObjectId is ever generated, and nothing
 * that reports a clock or an uptime. Both sides run as standalones, so no
 * `$clusterTime` or `operationTime` rides along and there is nothing to mask but
 * the one field that must differ.
 *
 * Run: zig build && zig build capi-diff
 */

/* Expose nanosleep, mkdtemp, and kill under strict C11 on POSIX hosts. */
#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "multiforadb.h"
#include "bson.h"

#define PORT 27055
#define SERVER_BIN "zig-out/bin/multiforadb"

static int failures = 0;

static void sleep_ms(int ms) {
    struct timespec ts = { ms / 1000, (long)(ms % 1000) * 1000000L };
    nanosleep(&ts, NULL);
}

/* ---- the server under test on the other side ---------------------------- */

static pid_t spawn_server(const char *db_path) {
    pid_t pid = fork();
    if (pid == 0) {
        char port[16];
        snprintf(port, sizeof port, "%d", PORT);
        /* The server's own logging would interleave with this test's output and
         * says nothing about a reply. */
        freopen("/dev/null", "w", stdout);
        freopen("/dev/null", "w", stderr);
        /* `--repl-set ""` is load-bearing, and it cost this test its first run:
         * the server *defaults* to `multifora`, so every reply carried
         * `$clusterTime` and `operationTime` and every comparison was 125 bytes
         * apart. Both sides standalone is not a way of making the test easier --
         * `add_cluster_time` returns early with no set name, so there is then
         * nothing volatile in a reply at all, and the comparison is against the
         * bytes rather than against a mask. */
        execl(SERVER_BIN, SERVER_BIN, "--port", port, "--db", db_path,
              "--repl-set", "", "--ttl-sweep-secs", "0", (char *)NULL);
        _exit(127);
    }
    return pid;
}

static int connect_once(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_port = htons(PORT);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (connect(fd, (struct sockaddr *)&addr, sizeof addr) != 0) {
        close(fd);
        return -1;
    }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    return fd;
}

/* The server is ready when it accepts, not when it was spawned. */
static int connect_server(int timeout_ms) {
    for (int waited = 0; waited < timeout_ms; waited += 50) {
        int fd = connect_once();
        if (fd >= 0) return fd;
        sleep_ms(50);
    }
    return -1;
}

static int read_exactly(int fd, uint8_t *into, size_t n) {
    size_t at = 0;
    while (at < n) {
        ssize_t got = read(fd, into + at, n - at);
        if (got <= 0) return -1;
        at += (size_t)got;
    }
    return 0;
}

/*
 * One OP_MSG round trip, returning the reply's *body* -- the bytes this API
 * hands back directly. Header is 16 bytes, then a 4-byte flag word, then one
 * section whose kind byte is 0 and whose payload is the document.
 */
static int tcp_command(int fd, const bson_buf *cmd, uint8_t *body, size_t body_cap) {
    static uint32_t request_id = 1;
    uint8_t frame[8192];
    size_t total = 16 + 4 + 1 + cmd->len;
    if (total > sizeof frame) return -1;
    memset(frame, 0, 21);
    for (int i = 0; i < 4; i++) frame[i] = (uint8_t)(total >> (8 * i));
    for (int i = 0; i < 4; i++) frame[4 + i] = (uint8_t)(request_id >> (8 * i));
    frame[12] = 0xDD; /* 2013 = 0x7DD, little endian */
    frame[13] = 0x07;
    memcpy(frame + 21, cmd->p, cmd->len);
    request_id++;
    if (write(fd, frame, total) != (ssize_t)total) return -1;

    uint8_t head[16];
    if (read_exactly(fd, head, 16) != 0) return -1;
    uint32_t reply_len = (uint32_t)br_i32_at(head);
    if (reply_len < 21 || reply_len - 16 > sizeof frame) return -1;
    uint8_t rest[8192];
    if (read_exactly(fd, rest, reply_len - 16) != 0) return -1;
    /* rest = 4 flag bytes, 1 kind byte, then the document. */
    size_t doc_len = (size_t)br_i32_at(rest + 5);
    if (doc_len > body_cap) return -1;
    memcpy(body, rest + 5, doc_len);
    return (int)doc_len;
}

/* ---- the one field that must not match ---------------------------------- */

/*
 * Blank `cursor.id` in place and report what it was.
 *
 * `cursor.Store.init` seeds a random nonce and mixes it into every id, because
 * without it a stale `getMore` addressing a recycled slot reads another client's
 * cursor. Two separate processes agreeing on a nonzero cursor id would mean that
 * nonce was not random -- so this is the one field where identical bytes would
 * be the bug, and the caller asserts they differed.
 */
static int64_t mask_cursor_id(uint8_t *doc) {
    uint8_t type = 0;
    const uint8_t *c = br_find(doc, "cursor", &type);
    if (c == NULL || type != 0x03) return 0;
    const uint8_t *id = br_find(c, "id", &type);
    if (id == NULL || type != 0x12) return 0;
    int64_t was = br_i64_at(id);
    memset((uint8_t *)id, 0, 8);
    return was;
}

/* ---- the corpus --------------------------------------------------------- */

typedef struct {
    int64_t cursor_id;
} side;

static void one_user(bson_buf *b, const char *key, int32_t id, const char *name,
                     int32_t born, const char *tag_a, const char *tag_b) {
    size_t e = bw_doc(b, key);
    bw_i32(b, "_id", id);
    bw_str(b, "name", name);
    bw_i32(b, "born", born);
    size_t t = bw_arr(b, "tags");
    bw_str(b, "0", tag_a);
    if (tag_b) bw_str(b, "1", tag_b);
    bw_close(b, t);
    bw_close(b, e);
}

static void find_sorted(bson_buf *b) {
    bw_str(b, "find", "users");
    size_t f = bw_doc(b, "filter");
    bw_close(b, f);
    size_t s = bw_doc(b, "sort");
    bw_i32(b, "_id", 1);
    bw_close(b, s);
    bw_str(b, "$db", "test");
}

/*
 * The command list, built per side because one entry -- `getMore` -- has to
 * name the cursor id that side opened. The two requests differ there, which is
 * the point: the replies must still match.
 *
 * Returns 0 when `i` is past the end.
 */
static int build(int i, bson_buf *b, const side *st, const char **label) {
    size_t d = bw_open(b);
    switch (i) {
        case 0:
            *label = "insert three";
            bw_str(b, "insert", "users");
            {
                size_t a = bw_arr(b, "documents");
                one_user(b, "0", 1, "ada", 1815, "analytical engine", NULL);
                one_user(b, "1", 2, "grace", 1906, "compiler", "cobol");
                one_user(b, "2", 3, "edsger", 1930, "shortest path", NULL);
                bw_close(b, a);
            }
            bw_str(b, "$db", "test");
            break;
        case 1:
            *label = "find all, sorted";
            find_sorted(b);
            break;
        case 2:
            *label = "find with $lt";
            bw_str(b, "find", "users");
            {
                size_t f = bw_doc(b, "filter");
                size_t lt = bw_doc(b, "born");
                bw_i32(b, "$lt", 1920);
                bw_close(b, lt);
                bw_close(b, f);
                size_t s = bw_doc(b, "sort");
                bw_i32(b, "name", 1);
                bw_close(b, s);
            }
            bw_str(b, "$db", "test");
            break;
        case 3:
            *label = "find by array member";
            bw_str(b, "find", "users");
            {
                size_t f = bw_doc(b, "filter");
                bw_str(b, "tags", "compiler");
                bw_close(b, f);
            }
            bw_str(b, "$db", "test");
            break;
        case 4:
            *label = "find with a projection";
            bw_str(b, "find", "users");
            {
                size_t f = bw_doc(b, "filter");
                bw_close(b, f);
                size_t p = bw_doc(b, "projection");
                bw_i32(b, "name", 1);
                bw_close(b, p);
                size_t s = bw_doc(b, "sort");
                bw_i32(b, "_id", 1);
                bw_close(b, s);
            }
            bw_str(b, "$db", "test");
            break;
        case 5:
            *label = "find with batchSize (opens a cursor)";
            bw_str(b, "find", "users");
            {
                size_t f = bw_doc(b, "filter");
                bw_close(b, f);
                size_t s = bw_doc(b, "sort");
                bw_i32(b, "_id", 1);
                bw_close(b, s);
            }
            bw_i32(b, "batchSize", 2);
            bw_str(b, "$db", "test");
            break;
        case 6:
            *label = "getMore on each side's own cursor";
            bw_i64(b, "getMore", st->cursor_id);
            bw_str(b, "collection", "users");
            bw_str(b, "$db", "test");
            break;
        case 7:
            *label = "count";
            bw_str(b, "count", "users");
            {
                size_t q = bw_doc(b, "query");
                size_t gt = bw_doc(b, "born");
                bw_i32(b, "$gt", 1900);
                bw_close(b, gt);
                bw_close(b, q);
            }
            bw_str(b, "$db", "test");
            break;
        case 8:
            *label = "distinct";
            bw_str(b, "distinct", "users");
            bw_str(b, "key", "born");
            bw_str(b, "$db", "test");
            break;
        case 9:
            *label = "createIndexes";
            bw_str(b, "createIndexes", "users");
            {
                size_t a = bw_arr(b, "indexes");
                size_t e = bw_doc(b, "0");
                size_t k = bw_doc(b, "key");
                bw_i32(b, "born", 1);
                bw_close(b, k);
                bw_str(b, "name", "born_1");
                bw_close(b, e);
                bw_close(b, a);
            }
            bw_str(b, "$db", "test");
            break;
        case 10:
            *label = "listIndexes";
            bw_str(b, "listIndexes", "users");
            bw_str(b, "$db", "test");
            break;
        case 11:
            *label = "find through the new index";
            bw_str(b, "find", "users");
            {
                size_t f = bw_doc(b, "filter");
                bw_i32(b, "born", 1906);
                bw_close(b, f);
            }
            bw_str(b, "$db", "test");
            break;
        case 12:
            *label = "update, one and multi";
            bw_str(b, "update", "users");
            {
                size_t a = bw_arr(b, "updates");
                size_t e0 = bw_doc(b, "0");
                size_t q0 = bw_doc(b, "q");
                bw_str(b, "name", "ada");
                bw_close(b, q0);
                size_t u0 = bw_doc(b, "u");
                size_t set0 = bw_doc(b, "$set");
                bw_str(b, "language", "Note G");
                bw_close(b, set0);
                bw_close(b, u0);
                bw_close(b, e0);
                size_t e1 = bw_doc(b, "1");
                size_t q1 = bw_doc(b, "q");
                size_t gt = bw_doc(b, "born");
                bw_i32(b, "$gt", 1900);
                bw_close(b, gt);
                bw_close(b, q1);
                size_t u1 = bw_doc(b, "u");
                size_t inc = bw_doc(b, "$inc");
                bw_i32(b, "born", 0);
                bw_close(b, inc);
                bw_close(b, u1);
                bw_i32(b, "multi", 1);
                bw_close(b, e1);
                bw_close(b, a);
            }
            bw_str(b, "$db", "test");
            break;
        case 13:
            *label = "findAndModify";
            bw_str(b, "findAndModify", "users");
            {
                size_t q = bw_doc(b, "query");
                bw_i32(b, "_id", 2);
                bw_close(b, q);
                size_t u = bw_doc(b, "update");
                size_t set = bw_doc(b, "$set");
                bw_str(b, "note", "rear admiral");
                bw_close(b, set);
                bw_close(b, u);
                bw_i32(b, "new", 1);
            }
            bw_str(b, "$db", "test");
            break;
        case 14:
            *label = "aggregate $match + $group";
            bw_str(b, "aggregate", "users");
            {
                size_t p = bw_arr(b, "pipeline");
                size_t s0 = bw_doc(b, "0");
                size_t m = bw_doc(b, "$match");
                size_t lt = bw_doc(b, "born");
                bw_i32(b, "$lt", 2000);
                bw_close(b, lt);
                bw_close(b, m);
                bw_close(b, s0);
                size_t s1 = bw_doc(b, "1");
                size_t g = bw_doc(b, "$group");
                bw_head(b, 0x0A, "_id"); /* null */
                size_t min = bw_doc(b, "oldest");
                bw_str(b, "$min", "$born");
                bw_close(b, min);
                size_t sum = bw_doc(b, "n");
                bw_i32(b, "$sum", 1);
                bw_close(b, sum);
                bw_close(b, g);
                bw_close(b, s1);
                bw_close(b, p);
                size_t c = bw_doc(b, "cursor");
                bw_close(b, c);
            }
            bw_str(b, "$db", "test");
            break;
        case 15:
            *label = "aggregate $unwind + $sort";
            bw_str(b, "aggregate", "users");
            {
                size_t p = bw_arr(b, "pipeline");
                size_t s0 = bw_doc(b, "0");
                bw_str(b, "$unwind", "$tags");
                bw_close(b, s0);
                size_t s1 = bw_doc(b, "1");
                size_t so = bw_doc(b, "$sort");
                bw_i32(b, "tags", 1);
                bw_close(b, so);
                bw_close(b, s1);
                bw_close(b, p);
                size_t c = bw_doc(b, "cursor");
                bw_close(b, c);
            }
            bw_str(b, "$db", "test");
            break;
        case 16:
            *label = "delete";
            bw_str(b, "delete", "users");
            {
                size_t a = bw_arr(b, "deletes");
                size_t e = bw_doc(b, "0");
                size_t q = bw_doc(b, "q");
                bw_i32(b, "_id", 3);
                bw_close(b, q);
                bw_i32(b, "limit", 1);
                bw_close(b, e);
                bw_close(b, a);
            }
            bw_str(b, "$db", "test");
            break;
        case 17:
            *label = "find after the delete";
            find_sorted(b);
            break;
        case 18:
            *label = "listCollections";
            bw_i32(b, "listCollections", 1);
            bw_str(b, "$db", "test");
            break;
        case 19:
            *label = "dbStats";
            bw_i32(b, "dbStats", 1);
            bw_str(b, "$db", "test");
            break;
        case 20:
            *label = "a duplicate key";
            bw_str(b, "insert", "users");
            {
                size_t a = bw_arr(b, "documents");
                size_t e = bw_doc(b, "0");
                bw_i32(b, "_id", 1);
                bw_str(b, "name", "clash");
                bw_close(b, e);
                bw_close(b, a);
            }
            bw_str(b, "$db", "test");
            break;
        case 21:
            *label = "a collection that is not there";
            bw_str(b, "find", "nosuch");
            {
                size_t f = bw_doc(b, "filter");
                bw_close(b, f);
            }
            bw_str(b, "$db", "test");
            break;
        case 22:
            *label = "a command that is not there";
            bw_i32(b, "bogusCommand", 1);
            bw_str(b, "$db", "test");
            break;
        case 23:
            *label = "an unsatisfiable writeConcern";
            bw_str(b, "insert", "users");
            {
                size_t a = bw_arr(b, "documents");
                size_t e = bw_doc(b, "0");
                bw_i32(b, "_id", 9);
                bw_close(b, e);
                bw_close(b, a);
                size_t w = bw_doc(b, "writeConcern");
                bw_i32(b, "w", 2);
                bw_close(b, w);
            }
            bw_str(b, "$db", "test");
            break;
        default:
            return 0;
    }
    bw_close(b, d);
    return 1;
}

int main(void) {
    char dir[] = "/tmp/mfdb-capi-diff-XXXXXX";
    if (mkdtemp(dir) == NULL) {
        perror("mkdtemp");
        return 1;
    }
    char lib_path[256], srv_path[256];
    snprintf(lib_path, sizeof lib_path, "%s/lib.log", dir);
    snprintf(srv_path, sizeof srv_path, "%s/srv.log", dir);

    pid_t server = spawn_server(srv_path);
    int fd = connect_server(5000);
    if (fd < 0) {
        printf("FAIL  the server did not accept on %d\n", PORT);
        kill(server, SIGKILL);
        waitpid(server, NULL, 0);
        return 1;
    }

    int32_t h = mfdb_open(lib_path, NULL);
    if (h < 0) {
        printf("FAIL  mfdb_open: %s\n", mfdb_error());
        kill(server, SIGKILL);
        waitpid(server, NULL, 0);
        return 1;
    }

    side lib = { 0 }, srv = { 0 };
    int compared = 0, masked = 0;

    for (int i = 0;; i++) {
        const char *label = "?";
        uint8_t lib_storage[8192], srv_storage[8192];
        bson_buf lib_cmd = { lib_storage, 0, sizeof lib_storage };
        bson_buf srv_cmd = { srv_storage, 0, sizeof srv_storage };
        if (!build(i, &lib_cmd, &lib, &label)) break;
        build(i, &srv_cmd, &srv, &label);

        uint8_t lib_reply[8192], srv_reply[8192];
        int64_t n = mfdb_command(h, lib_cmd.p, lib_cmd.len);
        if (n < 0) {
            printf("FAIL  %s: mfdb_command: %s\n", label, mfdb_error());
            failures++;
            continue;
        }
        memcpy(lib_reply, mfdb_reply(h), (size_t)n);
        int m = tcp_command(fd, &srv_cmd, srv_reply, sizeof srv_reply);
        if (m < 0) {
            printf("FAIL  %s: the server did not answer\n", label);
            failures++;
            continue;
        }

        /* Carry each side's own cursor id forward before it is blanked. */
        int64_t lib_id = mask_cursor_id(lib_reply);
        int64_t srv_id = mask_cursor_id(srv_reply);
        if (lib_id != 0) lib.cursor_id = lib_id;
        if (srv_id != 0) srv.cursor_id = srv_id;
        int has_id = lib_id != 0 || srv_id != 0;
        if (has_id) masked++;

        int same = ((size_t)n == (size_t)m) && memcmp(lib_reply, srv_reply, (size_t)n) == 0;
        if (!same) {
            failures++;
            printf("FAIL  %s: %lld bytes here, %d there", label, (long long)n, m);
            if ((size_t)n == (size_t)m) {
                for (int k = 0; k < m; k++) {
                    if (lib_reply[k] != srv_reply[k]) {
                        printf(" -- first difference at byte %d: %02x vs %02x", k,
                               lib_reply[k], srv_reply[k]);
                        break;
                    }
                }
            }
            printf("\n");
            continue;
        }
        /* Identical ids would mean the nonce is not random, which is the one
         * way this comparison can pass and still be reporting a bug. */
        if (has_id && lib_id == srv_id) {
            failures++;
            printf("FAIL  %s: both sides answered cursor id %lld\n", label, (long long)lib_id);
            continue;
        }
        compared++;
        printf("ok    %s: %lld bytes identical%s\n", label, (long long)n,
               has_id ? " (cursor id masked, and it differed)" : "");
    }

    mfdb_close(h);
    close(fd);
    kill(server, SIGKILL);
    waitpid(server, NULL, 0);

    if (failures == 0) {
        printf("\nCAPI DIFF OK: %d commands, every reply body byte-identical (%d cursor ids masked)\n",
               compared, masked);
    } else {
        printf("\nCAPI DIFF FAILED (%d)\n", failures);
    }
    return failures == 0 ? 0 : 1;
}
