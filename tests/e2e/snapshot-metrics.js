'use strict';
const fs = require('fs');
const path = require('path');

function storage(db) {
  const root = db + '.repl';
  let metadata;
  try { metadata = fs.readFileSync(path.join(root, 'member.meta')); }
  catch (error) { if (error.code === 'ENOENT') return { root, directory: root }; throw error; }
  if (metadata.length !== 80 && metadata.length !== 96) throw new Error('invalid member metadata');
  return { root, directory: metadata.length === 96 ?
    path.join(root, 'g-' + metadata.subarray(64, 80).toString('hex')) : root,
  generation: metadata.subarray(48, 64).toString('hex') };
}

function journal(db, scan_tail = false) {
  const selected = storage(db);
  const filename = path.join(selected.directory, 'replication.journal');
  let fd;
  try { fd = fs.openSync(filename, 'r'); }
  catch (error) { if (error.code === 'ENOENT') return { ...selected, base: '0' }; throw error; }
  try {
    const bytes = Buffer.alloc(96);
    const length = fs.readSync(fd, bytes, 0, 96, 0);
    const version = bytes.readUInt32LE(8);
    if (length < 64 || bytes.subarray(0, 8).toString() !== 'MFREPL01' ||
      (version !== 1 && version !== 2) || (version === 2 && length < 96)) {
      throw new Error('invalid replication journal header');
    }
    const base = version === 2 ? bytes.readBigUInt64LE(64) : 0n;
    const result = { ...selected, base: String(base), tail: String(base) };
    if (base > 0n) {
      const name = `snapshot-${base}-${bytes.readBigUInt64LE(72)}-` +
        bytes.readBigUInt64LE(80).toString(16) + '.mfs';
      result.image = path.join(selected.directory, name);
    }
    if (!scan_tail) return result;
    const end = fs.fstatSync(fd).size;
    const entry = Buffer.alloc(64);
    const footer = Buffer.alloc(16);
    let offset = version === 2 ? 96 : 64;
    let count = 0;
    while (offset + 80 <= end) {
      if (++count > 10000000) throw new Error('journal scan entry bound');
      if (fs.readSync(fd, entry, 0, 64, offset) !== 64) break;
      const length = entry.readUInt32LE(8);
      if (offset + length + 80 > end) break;
      if (fs.readSync(fd, footer, 0, 16, offset + 64 + length) !== 16 ||
        footer.subarray(8).toString() !== 'MFDONE01') break;
      result.tail = String(entry.readBigUInt64LE(16));
      offset += length + 80;
    }
    return result;
  } finally { fs.closeSync(fd); }
}

function category(filename, db, selected, log) {
  if (filename === db) return 'nativeWal';
  if (filename === db + '.data') return 'nativeData';
  if (filename === log) return 'serverLog';
  if (filename === path.join(selected.directory, 'replication.journal')) return 'journal';
  if (filename === selected.image) return 'image';
  if (filename.includes('/snapshot-build/')) {
    if (filename.endsWith('/engine.log')) return 'builderWal';
    if (filename.endsWith('/engine.log.data')) return 'builderData';
    if (filename.endsWith('/replication.journal')) return 'builderJournal';
    return 'builderOther';
  }
  if (filename.includes('/validation/')) return 'validation';
  if (filename.endsWith('.mfs') || filename.endsWith('/snapshot.pending')) return 'stagedImages';
  if (filename === path.join(selected.root, 'member.meta') ||
    filename === path.join(selected.directory, 'replication.state')) return 'metadata';
  return 'otherTemporary';
}

function inode(stat) { return String(stat.dev) + ':' + String(stat.ino); }
function amount(stat) { return { bytes: stat.size, allocated: stat.blocks * 512, files: 1 }; }

function add(target, value) {
  for (const name of ['bytes', 'allocated', 'files']) target[name] += value[name];
}

function named_files(db, selected, log) {
  const result = { classes: {}, total: { bytes: 0, allocated: 0, files: 0 },
    namespaceBytes: 0, seen: new Set() };
  const stack = [path.dirname(db)];
  const files = log ? [log] : [];
  let entries_seen = 0;
  while (stack.length || files.length) {
    if (files.length === 0) {
      let entries;
      const directory = stack.pop();
      try { entries = fs.readdirSync(directory, { withFileTypes: true }); }
      catch (error) { if (error.code === 'ENOENT') continue; throw error; }
      for (const entry of entries) {
        if (++entries_seen > 20000) throw new Error('member file inventory bound');
        const filename = path.join(directory, entry.name);
        if (entry.isDirectory()) stack.push(filename);
        else if (entry.isFile()) files.push(filename);
        else throw new Error('unexpected non-file in owned fixture: ' + filename);
      }
      continue;
    }
    const filename = files.pop();
    let stat;
    try { stat = fs.statSync(filename); }
    catch (error) { if (error.code === 'ENOENT') continue; throw error; }
    result.namespaceBytes += stat.size;
    const key = inode(stat);
    if (result.seen.has(key)) continue;
    result.seen.add(key);
    const group = category(filename, db, selected, log);
    result.classes[group] ||= { bytes: 0, allocated: 0, files: 0 };
    add(result.classes[group], amount(stat));
    add(result.total, amount(stat));
  }
  return result;
}

function deleted_files(pid, db, log, seen) {
  const total = { bytes: 0, allocated: 0, files: 0 };
  if (!pid) return total;
  const directory = `/proc/${pid}/fd`;
  let names;
  try { names = fs.readdirSync(directory); }
  catch (error) { if (error.code === 'ENOENT') return total; throw error; }
  if (names.length > 20000) throw new Error('open descriptor inventory bound');
  for (const name of names) {
    const filename = path.join(directory, name);
    let target, stat;
    try { target = fs.readlinkSync(filename); stat = fs.statSync(filename); }
    catch (error) { if (error.code === 'ENOENT') continue; throw error; }
    if (!target.endsWith(' (deleted)')) continue;
    target = target.slice(0, -10);
    if (!target.startsWith(path.dirname(db) + '/') && target !== log) continue;
    const key = inode(stat);
    if (seen.has(key)) continue;
    seen.add(key);
    add(total, amount(stat));
  }
  return total;
}

function process_stats(pid) {
  if (!pid) return { running: false };
  let status;
  try { status = fs.readFileSync(`/proc/${pid}/status`, 'utf8'); }
  catch (error) { if (error.code === 'ENOENT') return { running: false }; throw error; }
  const result = { running: true, pid };
  for (const name of ['VmRSS', 'VmHWM', 'RssAnon', 'RssFile']) {
    const match = status.match(new RegExp('^' + name + ':\\s+(\\d+) kB$', 'm'));
    if (!match) throw new Error('missing process metric: ' + name);
    result[name] = Number(match[1]) * 1024;
  }
  return result;
}

function inspect_member(db, log, pid) {
  const selected = journal(db);
  const named = named_files(db, selected, log);
  const unlinked = deleted_files(pid, db, log, named.seen);
  const total = { ...named.total };
  add(total, unlinked);
  return { base: selected.base, generation: selected.generation, classes: named.classes,
    named: named.total, namespaceBytes: named.namespaceBytes, unlinked, total,
    process: process_stats(pid) };
}

module.exports = { journal, inspect_member };
