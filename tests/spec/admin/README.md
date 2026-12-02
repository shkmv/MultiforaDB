# The admin/ops corpus

`dbStats`, `collStats`, `listDatabases` and the `$collStats` aggregation stage,
recorded from mongod 8.3.7.

```sh
mongod --port 27099 --dbpath <dir>
node tests/spec/admin/record.js --mongod-port 27099   # re-record from mongod
node tests/spec/run.js --suite-dir tests/spec/admin   # run against this server
```

**58 pass, 1 fail.** The failure is deliberate. See "The deliberate red".

## Why this corpus masks values, and where it does not

These commands report storage. Two engines cannot be expected to agree on it:
how many bytes a collection occupies depends on WiredTiger or on this server's
slab, and comparing the numbers means nothing. `record.js` therefore masks
these figures as "present, and a number": `storageSize`, `freeStorageSize`,
`indexSize`, `totalIndexSize`, `totalSize`, `sizeOnDisk`, `indexSizes`.

A masked field must still be present. Everything else is asserted exactly:

- the field set, including which fields are absent. The missing-collection
  reply differs from an empty collection's reply only in that `capped` is
  absent;
- the counters: `collections`, `objects`, `indexes`, `count`, `nindexes`,
  `views`, `numOrphanDocs`, `scaleFactor`;
- `dataSize` and `size`. They are the sum of the documents' own BSON sizes and
  are byte-identical to mongod: 100 for the same three documents;
- `avgObjSize`. Its type is the measured difference between the two commands
  (see below);
- every error code and every message.

The type of a scaled size (int when the division is exact, double when it is
not) depends on the engine's byte counts. The mask for storage figures
therefore accepts any numeric type. Non-storage values are compared by the
unified matcher, which compares numbers by value and not by BSON type. The
int/double distinction measured below is therefore not something this corpus
guarantees exactly.

## What the measurements showed

**`dbStats` and `collStats` compute the same quotient differently.** Over one
collection:

| | `dbStats` | `collStats` |
|---|---|---|
| `avgObjSize` of 100 bytes in 3 documents | `33.333333333333336` | `33` |
| a size of 89 bytes at `scale: 1024` | `0.0869140625` | `0` |
| a size of 89 bytes at `scale: 2.5` | `44.5` | `44` |

`dbStats` keeps the remainder. `collStats` uses integer division. Nothing
about either command suggests this. A refactor that merged the two number paths would
make one of them wrong.

**They also disagree about a bad scale.** `dbStats` refuses anything above
2^50 ("Scale factor must be greater than zero and less than or equal to 2^50").
`collStats` parses `scale` as an int and saturates, so `scale: 2^51` returns
ok with `scaleFactor: 2147483647`. Below 1 both refuse, with different
messages. `collStats` quotes the truncated value: `scale: 0.5` is refused as
`'0'`.

**A collection that does not exist** gives three different answers:

- the command returns `ok`, with a smaller document and a different field
  order;
- the `$collStats` stage returns NamespaceNotFound;
- a bare `{$collStats: {}}`, which asks for no section, returns the document
  for the missing namespace, because there is nothing it failed to retrieve.

**`nameOnly` changes what the `listDatabases` filter can see.**
`{nameOnly: true, filter: {empty: false}}` returns an empty list, because the
entry being matched has only a `name` at that point. `nameOnly` also drops
`totalSize` and `totalSizeMb` from the reply.

**`mongosh` sends `$collStats`.** In mongosh 2.x, `db.c.stats()` is
`[{$collStats: {storageStats: {}}}]`, not the `collStats` command. The shell
and the command can therefore disagree about the same collection. For this
reason one emitter produces both replies, and this corpus asserts the
`storageStats` section against the command's own reply.

## The deliberate red

`dbstats.json`, "mongod reports the filesystem and this server does not".

mongod sends `fsUsedSize` and `fsTotalSize`, the filesystem's space figures.
This engine does not know them. Zig 0.16 has no portable `statfs`: it has only
the Linux syscall number and no darwin binding. A hand-declared struct with a
wrong layout would return a plausible but wrong value for free disk space, and
a client cannot detect that. A client can detect an absent field.

The two fields are stripped from every other case, so the divergence shows up
in one case only. If a portable `statfs` becomes available, that case will
pass without other changes.

## What is refused

- **`$collStats: {latencyStats}` and `{queryExecStats}`.** This server keeps no
  per-collection latency histogram and no scan counters. A section of zeros
  would claim that nothing has ever read the collection, and a client could
  not tell that from a real value (amendment A6).
- **`wiredTiger`** is not sent inside `storageStats`, because this server does
  not use that storage engine. `indexDetails` is sent empty.
- **A bare `$collStats` over a namespace that does not exist, followed by other
  stages.** The stages after it would read documents from a collection that
  does not exist, and ignoring a stage changes what the pipeline means. PLAN
  §6 records it.

## What this corpus cannot check

The names in `listDatabases` do not compare: mongod has `admin`, `config` and
`local`, and this server has none of them. Every case filters to the corpus's
own database, and the recorder keeps only that entry.

mongod refuses unknown top-level fields (IDLUnknownField 40415). This server
accepts them, as it does on every other command. The `distinct` test documents
this, and the upstream CRUD corpus depends on it. Ignoring a known option is a
different matter: that was the bug this row fixed in `listDatabases`.
