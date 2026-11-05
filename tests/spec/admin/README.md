# The admin/ops corpus

`dbStats`, `collStats`, `listDatabases` and the `$collStats` aggregation stage,
recorded from mongod 8.3.7.

```sh
mongod --port 27099 --dbpath <dir>
node tests/spec/admin/record.js --mongod-port 27099   # re-record from mongod
node tests/spec/run.js --suite-dir tests/spec/admin   # run against this server
```

**58 pass, 1 fail** — and the one red is on purpose. See "The deliberate red".

## Why this corpus masks values, and where it does not

These commands report *storage*, which is the one thing two engines cannot be
expected to agree on: how many bytes a collection occupies is a fact about
WiredTiger or about this server's slab, and comparing them means nothing. So
`record.js` masks those figures — `storageSize`, `freeStorageSize`,
`indexSize`, `totalIndexSize`, `totalSize`, `sizeOnDisk`, `indexSizes` — as
"present, and a number".

Masking is not softening. A masked field must still be **there**, and
everything that does compare is asserted exactly:

- the field set, including which fields are *absent* — the missing-collection
  reply is told apart from an empty collection's only by the absence of
  `capped`;
- the counters: `collections`, `objects`, `indexes`, `count`, `nindexes`,
  `views`, `numOrphanDocs`, `scaleFactor`;
- **`dataSize` and `size`**, which are the sum of the documents' own BSON sizes
  and came out byte-identical against mongod — 100 for the same three documents;
- `avgObjSize`, whose *type* is the measured difference between the two
  commands (see below);
- every error code and every sentence.

One consequence is worth stating: the *type* of a scaled size (int when the
division is exact, double when it is not) depends on the engine's byte counts,
so the mask for storage figures accepts any numeric type. Non-storage values
are compared by the unified matcher, whose numeric comparisons use value rather
than BSON type identity. The measured int/double distinction below is therefore
not an exact type guarantee of this corpus.

## What measuring settled

**The same quotient, answered two ways, twice.** Over one collection:

| | `dbStats` | `collStats` |
|---|---|---|
| `avgObjSize` of 100 bytes in 3 documents | `33.333333333333336` | `33` |
| a size of 89 bytes at `scale: 1024` | `0.0869140625` | `0` |
| a size of 89 bytes at `scale: 2.5` | `44.5` | `44` |

`dbStats` keeps the remainder; `collStats` integer-divides. Nothing about
either command suggests it, and a tidy-up that unified the two number paths —
the obvious refactor — would silently make one of them wrong.

**They disagree about a bad scale as well.** `dbStats` refuses anything above
2^50 ("Scale factor must be greater than zero and less than or equal to 2^50");
`collStats` parses its `scale` as an int and **saturates**, so `scale: 2^51`
answers ok with `scaleFactor: 2147483647`. Below 1 they refuse with different
sentences, and `collStats`' quotes the *truncated* value — `scale: 0.5` is
refused for being `'0'`.

**A collection that does not exist answers `ok`** from the command, with a
smaller document and a different field order, and **NamespaceNotFound** from the
`$collStats` stage — unless the stage's spec asked for no section at all, in
which case there is nothing it failed to retrieve and a bare `{$collStats: {}}`
answers the document for a namespace that is not there. Three answers to one
question.

**`nameOnly` does not merely trim `listDatabases`' output — it changes what the
filter can see.** `{nameOnly: true, filter: {empty: false}}` answers an empty
list, because the entry being matched has only a `name` by then. It also drops
`totalSize` and `totalSizeMb` from the reply entirely.

**`$collStats` is what `mongosh` sends.** `db.c.stats()` in mongosh 2.x is
`[{$collStats: {storageStats: {}}}]`, not the `collStats` command, so the shell
disagreeing with the command about the same collection is a real failure mode —
which is why one emitter produces both, and why this corpus asserts the
`storageStats` section against the command's own reply.

## The deliberate red

`dbstats.json`, "mongod reports the filesystem and this server does not".

mongod sends `fsUsedSize` and `fsTotalSize`: the filesystem's free space, which
is not something this engine knows. Zig 0.16 has no portable `statfs` — only
the Linux syscall number, no darwin binding — and a hand-declared struct whose
layout is wrong yields a *plausible* number for how much disk is left, which is
the one class of wrong answer a client cannot detect. An absent field it can.

The two fields are stripped from every other case so the divergence is stated
once instead of smeared over the suite. If a portable `statfs` lands, that case
turns green on its own.

## What is refused rather than answered

- **`$collStats: {latencyStats}` and `{queryExecStats}`** — this server keeps no
  per-collection latency histogram and no scan counters, and a section full of
  zeros would say nothing has ever read this collection, which a client cannot
  tell from the truth (amendment A6).
- **`wiredTiger`** is not sent inside `storageStats`: naming a storage engine
  this server does not use would be the one lie in an otherwise measured reply.
  `indexDetails` is sent empty, which says exactly that.
- A **bare `$collStats` over a namespace that does not exist, followed by other
  stages** — the walk below it reads documents through a collection it does not
  have, and ignoring a stage is how a pipeline silently means something else.
  PLAN §6 records it.

## What this corpus cannot see

The names in `listDatabases` do not compare: mongod carries `admin`, `config`
and `local`, and this server has none of them. Every case filters to the
corpus's own database, and the recorder keeps only that entry.

Unknown top-level fields are refused by mongod (IDLUnknownField 40415) and
tolerated here, as on every other command — a stance the `distinct` test
documents and the upstream CRUD corpus depends on. That is a different thing
from ignoring a *known* option, which is the bug this row fixed in
`listDatabases`.
