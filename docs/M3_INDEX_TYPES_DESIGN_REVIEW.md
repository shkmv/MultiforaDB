# M3 design review: partial and hashed indexes

This is the last item in M3's row. It was written before any code, like the M2
and `arrayFilters` reviews, for the same reason: both times the measurement
disagreed with the plan before the implementation did.

Everything below was measured on 2026-08-10 against mongod 8.3.7 on `:27099`
and this server at `89e47b4` on `:27020`, running the same probe against both.

---

## 1. The two halves are different kinds of gap

PLAN §3 lists them together ("partial + hashed indexes") as one item. They are
not one item.

**Hashed is missing and refused.** `createIndex({a: "hashed"})` is refused:

```
mongod: a_hashed
ours:   ERR [2] invalid index spec
```

The code is wrong (mongod returns 67 for an unknown key direction, and has four
more specific codes), but the outcome is correct. The client gets an error and
knows the state. Queries against the collection keep working, because no index
exists.

**Partial is accepted and ignored.**

```
mongod: listIndexes -> {"key":{"a":1},"name":"a_1","partialFilterExpression":{"a":{"$gte":5}}}
ours:   listIndexes -> {"key":{"a":1},"name":"a_1"}
```

`createIndex` returns `a_1` and reports success. The index is built over
*every* document, not only the ones the filter selects. `listIndexes` omits the
option, and nothing tells the client that the index it has differs from the one
it asked for.

## 2. Ignoring it causes wrong results

An over-inclusive index still answers queries correctly. It holds a superset of
what it should, never a subset, so a scan through it finds everything. Reads are
safe. This is why the problem is smaller than `arrayFilters` was.

It is still not harmless, and `unique` is where it breaks:

```js
// createIndex({a: 1}, {unique: true, partialFilterExpression: {t: true}})
// insertMany([{a: 1, t: false}, {a: 1, t: false}])

mongod: accepted -- neither document is in the index, so neither collides
ours:   ERR [11000] E11000 duplicate key error ... dup key: {a: 1}
```

**A legal insert is refused.** A partial unique index exists to enforce
uniqueness *within a subset*: unique email among active accounts, unique
external id among synced rows. Each such insert is rejected here and accepted by
mongod. The client gets a duplicate-key error for a constraint it deliberately
limited.

Two smaller divergences follow:

- `listIndexes` reports an index specification that differs from the one on
  disk, so a client that compares specs before creating decides wrongly.
- The index holds every document, which is the storage the option exists to
  avoid.

## 3. What the gate can see

Nothing. There is no index-management corpus here. The pinned suite this repo
fetches is crud + aggregate. `tests/e2e/e2e5.js` and `e2e6.js` test indexes,
but neither writes a partial or hashed spec. No test in any suite in the
repository covers the `unique`-plus-partial case above.

So this part of M3 needs its own recorded corpus, as the positional operators
and the update operators did: `tests/spec/indexes/`, with inputs written in
`sources/`, expectations measured from mongod, and run through
`run.js --suite-dir`.

## 4. What the fix must be, from measurement

### Partial

The filter is not an arbitrary query. mongod restricts it, and the restriction
is what makes the planner's job possible:

| | mongod |
|---|---|
| equality, `$gt`/`$gte`/`$lt`/`$lte`, `$exists: true`, `$type` | allowed |
| `$and`, and `$or` from 8.0 | allowed |
| `$regex` | `Error in specification ... ` (67) |
| `partialFilterExpression` that is not a document | TypeMismatch (14) |
| `partialFilterExpression` **with `sparse`** | (67): the two cannot be combined |

The planner rule is the critical one and it is not symmetric. A partial index
may only answer a query whose predicates *imply* the filter. Using it for a query
it does not cover returns too few documents, which is worse than not using an
index at all. Until that implication test exists, the safe rule is **never use a
partial index for a read**: maintain it, enforce `unique` through it, and let
reads fall back to a scan. The results are correct, just without the speedup,
and this is what should land first.

### Hashed

| | mongod |
|---|---|
| `{a: "hashed"}` | allowed, name `a_hashed` |
| `{a: "hashed", b: 1}` | allowed: one hashed component beside range ones |
| `{a: "hashed", b: "hashed"}` | 31303, "A maximum of one index field is allowed to be hashed" |
| `unique` on a hashed index | 16764, "Currently hashed indexes cannot guarantee uniqueness" |
| an array value at the hashed path | 16766, **at insert time**, not at creation |
| `{a: "bogus"}` | 67, "Unknown index plugin" |

A hashed index answers equality only. mongod still returns correct results for a
range query or a sort over a hashed field by not using the index. The planner
rule is the mirror of the partial one and equally conservative: equality
predicates use the index, everything else scans.

The hash does not need to match mongod's. No client-visible result depends on
the value: `listIndexes` reports `"hashed"`, not a hash. It is a private
encoding choice. The tree's ordering then has no meaning, which is why sorts may
not use it.

## 5. Implementation order

The same order as the `arrayFilters` work, for the same reason: the refusal is
small, correct on its own, and stops the wrong answer before the corpus that
measures it exists.

1. **Refuse `partialFilterExpression`.** This repo already has a precedent,
   stated in `cmd_update`: an update spec's `sort` is refused because ignoring
   the field would be the worst of the three possible answers: the client asked
   for a specific document and would silently get a different one. The same
   reasoning applies here. The alternatives are to keep enforcing `unique` over the wrong
   set, or to report the option in `listIndexes` without honouring it, which is
   a larger misreport than the current one.
2. **Record `tests/spec/indexes/`** against mongod: partial creation rules, the
   `unique` subset semantics, hashed creation rules, and the read paths for
   both. All cases start failing.
3. **Partial indexes**: maintained and enforcing `unique`, with the planner not
   reading from them.
4. **Hashed indexes**, equality-only in the planner.
5. **The implication test**, which lets a partial index serve a read. This is a
   planner change, not an index change.

Steps 3 and 4 both need a catalog field. `write_index_catalog` has a `flags`
byte with four bits used. A fifth bit can mean "a partial filter follows" and a
sixth "this key is hashed". Old files never set them and read back identically,
so `catalog_version` stays 1. The free list used the same argument for its own
format change, and it holds here for the same reason.

## Outcome

All five steps landed in that order, which closes M3's row.
`tests/spec/indexes/` is 48/48.

Three things this review got wrong. They are kept here because the purpose of
writing it before the code was to find out which parts would not hold:

1. **`$in` in a partial filter is allowed.** §4 grouped it with `$ne` and
   `$regex`. Recording showed otherwise.
2. **The same key with a different filter is IndexKeySpecsConflict (86)**, not
   the 67 §4 implied. The filter defines *which documents* the index covers, not
   how it behaves, and mongod uses different codes for those two cases.
3. **Hashed needs no flags bit.** §5 proposed a sixth one. Hashed belongs to a
   key *component*, not to an index. The per-component direction byte the
   catalog has always written has only held 0 or 1, so a third value needs no
   format change and `catalog_version` stays 1. Same conclusion, by a better
   route.

The corpus also found a bug this review did not look for: `find({a: null})` did
not match a document with no `a`, with or without an index. See PLAN §6.

§4 also did not say how the implication test would work. It turned out not to
need its own comparison logic. Every operator `check_partial_filter` allows is
*existential* ("some value at this path satisfies it"). So when the query pins a
value, running the real matcher against a stand-in document holding that value
settles `$eq`, `$in`, `$type`, `$exists` and the bounds together. Only two shapes
are exceptions: an array value, whose elements a real document need not have,
and null, which also matches a document without the field. Only ranges need
separate reasoning.

The gates did not cover this well. A corpus recorded from mongod detects an
implication test that says *yes* too readily, because results lose documents.
It cannot detect one that never says yes, because no client can observe which
index a read used. Measured: forcing the test to true takes `partial.json` to
23/7; forcing it to false leaves it at 30/30. The unit test on `plan()` is the
only test that confirms the feature works.

## 6. Not covered

This review does not cover `$or` in a partial filter beyond accepting it, or
`2dsphere`, `text`, `wildcard` or `collation`. None of them is in M3's row, and
each is a milestone-sized item that would come with its own review.
