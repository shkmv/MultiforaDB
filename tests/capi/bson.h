/*
 * A BSON writer and reader small enough to read, for the C tests.
 *
 * Not a library and deliberately not one. The C API's whole surface is "here is
 * a BSON document, give me one back", so a test that used a real BSON library
 * would be testing that library's agreement with this engine as much as the
 * engine's own. This encodes exactly the types the tests send and skips exactly
 * the types they might have to walk past.
 *
 * No allocation: every buffer is the caller's, and an overflow is a failed
 * assertion rather than a realloc, because a test that outgrows a fixed buffer
 * has stopped being the small test it was meant to be.
 */

#ifndef CAPI_TEST_BSON_H
#define CAPI_TEST_BSON_H

#include <assert.h>
#include <stdint.h>
#include <string.h>

/*
 * Every helper is `maybe_unused`: this is a header-only set and its two
 * consumers use different halves of it. Without the attribute, -Werror turns
 * "smoke.c does not read arrays" into a build failure, and the fix for that
 * would be to split the header along a line neither file cares about.
 */
#define BSON_FN static __attribute__((unused))

typedef struct {
    uint8_t *p;
    size_t len;
    size_t cap;
} bson_buf;

#define BSON_BUF(name, n)                     \
    static uint8_t name##_storage[n];         \
    bson_buf name = { name##_storage, 0, n }

BSON_FN void bw_bytes(bson_buf *b, const void *src, size_t n) {
    assert(b->len + n <= b->cap);
    memcpy(b->p + b->len, src, n);
    b->len += n;
}

BSON_FN void bw_i32_raw(bson_buf *b, int32_t v) {
    uint8_t t[4] = { (uint8_t)(v), (uint8_t)(v >> 8), (uint8_t)(v >> 16), (uint8_t)(v >> 24) };
    bw_bytes(b, t, 4);
}

BSON_FN void bw_i64_raw(bson_buf *b, int64_t v) {
    uint8_t t[8];
    for (int i = 0; i < 8; i++) t[i] = (uint8_t)(v >> (8 * i));
    bw_bytes(b, t, 8);
}

/* Every element is a type byte, a NUL-terminated key, then the value. */
BSON_FN void bw_head(bson_buf *b, uint8_t type, const char *key) {
    bw_bytes(b, &type, 1);
    bw_bytes(b, key, strlen(key) + 1);
}

/* Open a document (or array): reserve the length, remember where. */
BSON_FN size_t bw_open(bson_buf *b) {
    size_t at = b->len;
    bw_i32_raw(b, 0);
    return at;
}

/* Close it: the terminator, then patch the length that was reserved. */
BSON_FN void bw_close(bson_buf *b, size_t at) {
    uint8_t zero = 0;
    bw_bytes(b, &zero, 1);
    int32_t total = (int32_t)(b->len - at);
    for (int i = 0; i < 4; i++) b->p[at + i] = (uint8_t)(total >> (8 * i));
}

BSON_FN void bw_i32(bson_buf *b, const char *key, int32_t v) {
    bw_head(b, 0x10, key);
    bw_i32_raw(b, v);
}

BSON_FN void bw_i64(bson_buf *b, const char *key, int64_t v) {
    bw_head(b, 0x12, key);
    bw_i64_raw(b, v);
}

BSON_FN void bw_str(bson_buf *b, const char *key, const char *v) {
    bw_head(b, 0x02, key);
    bw_i32_raw(b, (int32_t)(strlen(v) + 1));
    bw_bytes(b, v, strlen(v) + 1);
}

/* A UTC datetime, milliseconds since the epoch -- what a TTL index reads. */
BSON_FN void bw_date(bson_buf *b, const char *key, int64_t ms) {
    bw_head(b, 0x09, key);
    bw_i64_raw(b, ms);
}

BSON_FN size_t bw_doc(bson_buf *b, const char *key) {
    bw_head(b, 0x03, key);
    return bw_open(b);
}

/* An array is a document whose keys are "0", "1", ... -- the caller writes them. */
BSON_FN size_t bw_arr(bson_buf *b, const char *key) {
    bw_head(b, 0x04, key);
    return bw_open(b);
}

/* ---- reading ---------------------------------------------------------- */

BSON_FN int32_t br_i32_at(const uint8_t *p) {
    return (int32_t)((uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24));
}

BSON_FN int64_t br_i64_at(const uint8_t *p) {
    uint64_t v = 0;
    for (int i = 7; i >= 0; i--) v = (v << 8) | p[i];
    return (int64_t)v;
}

/*
 * How many bytes the value of `type` occupies. Only the types these tests can
 * meet: an unknown one aborts rather than guessing a length, because a wrong
 * guess walks the reader into the middle of a value and reports nonsense about
 * a field that was never there.
 */
BSON_FN size_t br_value_len(uint8_t type, const uint8_t *v) {
    switch (type) {
        case 0x01: return 8;                              /* double */
        case 0x02: return 4 + (size_t)br_i32_at(v);       /* string */
        case 0x03: case 0x04: return (size_t)br_i32_at(v); /* doc, array */
        case 0x05: return 5 + (size_t)br_i32_at(v);       /* binary */
        case 0x07: return 12;                             /* ObjectId */
        case 0x08: return 1;                              /* bool */
        case 0x09: case 0x11: case 0x12: return 8;        /* datetime, timestamp, int64 */
        case 0x0A: return 0;                              /* null */
        case 0x10: return 4;                              /* int32 */
        case 0x13: return 16;                             /* decimal128 */
        default: assert(0 && "unhandled BSON type in the test reader"); return 0;
    }
}

/* The value bytes of `key`, or NULL. `type_out` may be NULL. */
BSON_FN const uint8_t *br_find(const uint8_t *doc, const char *key, uint8_t *type_out) {
    size_t total = (size_t)br_i32_at(doc);
    size_t at = 4;
    while (at < total - 1) {
        uint8_t type = doc[at];
        const char *name = (const char *)(doc + at + 1);
        size_t name_len = strlen(name);
        const uint8_t *value = doc + at + 1 + name_len + 1;
        if (strcmp(name, key) == 0) {
            if (type_out) *type_out = type;
            return value;
        }
        at = (size_t)(value - doc) + br_value_len(type, value);
    }
    return NULL;
}

/* `ok` is a double on every reply mongod sends, and so on every reply here. */
BSON_FN double br_ok(const uint8_t *doc) {
    uint8_t type = 0;
    const uint8_t *v = br_find(doc, "ok", &type);
    if (v == NULL) return -1;
    if (type == 0x01) {
        double d;
        memcpy(&d, v, 8);
        return d;
    }
    if (type == 0x10) return (double)br_i32_at(v);
    return -1;
}

/* A numeric field as a long, whichever width it was written in. */
BSON_FN int64_t br_num(const uint8_t *doc, const char *key) {
    uint8_t type = 0;
    const uint8_t *v = br_find(doc, key, &type);
    if (v == NULL) return -1;
    if (type == 0x10) return br_i32_at(v);
    if (type == 0x12 || type == 0x09) return br_i64_at(v);
    if (type == 0x01) {
        double d;
        memcpy(&d, v, 8);
        return (int64_t)d;
    }
    return -1;
}

/* How many elements an array holds -- its keys are "0", "1", ... */
BSON_FN int br_count(const uint8_t *arr) {
    size_t total = (size_t)br_i32_at(arr);
    size_t at = 4;
    int n = 0;
    while (at < total - 1) {
        uint8_t type = arr[at];
        const char *name = (const char *)(arr + at + 1);
        const uint8_t *value = arr + at + 1 + strlen(name) + 1;
        at = (size_t)(value - arr) + br_value_len(type, value);
        n++;
    }
    return n;
}

#endif /* CAPI_TEST_BSON_H */
