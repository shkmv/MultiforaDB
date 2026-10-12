// Inputs shared by the reference recorder and the eventual P2 gate.
const db = 'authz_gate';
const other = 'authz_other';
const roles = ['read', 'readWrite', 'dbAdmin', 'userAdmin', 'root', 'none'];
const scoped = [
    ['find', { find: 'c', filter: {}, batchSize: 10 }],
    ['count', { count: 'c', query: {} }],
    ['distinct', { distinct: 'c', key: 'v', query: {} }],
    ['aggregate', { aggregate: 'c', pipeline: [{ $match: {} }], cursor: {} }],
    ['aggregate_collStats', {
        aggregate: 'c', pipeline: [{ $collStats: { count: {} } }], cursor: {},
    }],
    ['aggregate_lookup', {
        aggregate: 'c',
        pipeline: [{ $lookup: {
            from: 'foreign', localField: 'v', foreignField: 'v', as: 'joined',
        } }],
        cursor: {},
    }],
    ['aggregate_unionWith', { aggregate: 'c', pipeline: [{ $unionWith: 'foreign' }], cursor: {} }],
    ['aggregate_out_same_db', { aggregate: 'c', pipeline: [{ $out: 'output' }], cursor: {} }],
    ['aggregate_out_other_db', {
        aggregate: 'c', pipeline: [{ $out: { db: other, coll: 'output' } }], cursor: {},
    }],
    ['aggregate_merge_same_db', { aggregate: 'c', pipeline: [{ $merge: 'output' }], cursor: {} }],
    ['aggregate_merge_other_db', {
        aggregate: 'c',
        pipeline: [{ $merge: { into: { db: other, coll: 'output' } } }], cursor: {},
    }],
    ['dbStats', { dbStats: 1 }],
    ['collStats', { collStats: 'c' }],
    ['listCollections', { listCollections: 1, nameOnly: true }],
    ['listIndexes', { listIndexes: 'c' }],
    ['insert', { insert: 'c', documents: [{ _id: 10, v: 10 }] }],
    ['update', { update: 'c', updates: [{ q: { _id: 1 }, u: { $set: { v: 11 } } }] }],
    ['upsert', {
        update: 'c', updates: [{ q: { _id: 10 }, u: { $set: { v: 10 } }, upsert: true }],
    }],
    ['delete', { delete: 'c', deletes: [{ q: { _id: 1 }, limit: 1 }] }],
    ['findAndModify_update', {
        findAndModify: 'c', query: { _id: 1 }, update: { $set: { v: 11 } },
    }],
    ['findAndModify_remove', { findAndModify: 'c', query: { _id: 1 }, remove: true }],
    ['create', { create: 'created' }],
    ['drop', { drop: 'c' }],
    ['dropDatabase', { dropDatabase: 1 }],
    ['createIndexes', { createIndexes: 'c', indexes: [{ key: { v: 1 }, name: 'v_1' }] }],
    ['dropIndexes', { dropIndexes: 'c', index: 'v_1' }],
    ['createUser', { createUser: 'temporary_gate', pwd: 'local_test', roles: [] }],
    ['createUser_read', { createUser: 'temporary_gate', pwd: 'local_test', roles: ['read'] }],
    ['createUser_root', {
        createUser: 'temporary_gate', pwd: 'local_test', roles: [{ role: 'root', db: 'admin' }],
    }],
    ['dropUser', { dropUser: 'drop_target' }],
    ['usersInfo', { usersInfo: 1 }],
    ['find_system_js', { find: 'system.js', filter: {} }],
    ['insert_system_js', { insert: 'system.js', documents: [{ _id: 'gate', value: 'fixture' }] }],
    ['find_system_users', { find: 'system.users', filter: {} }],
    ['insert_system_users', { insert: 'system.users', documents: [{ _id: 'gate' }] }],
];
const global = [
    ['ping', { ping: 1 }],
    ['hello', { hello: 1 }],
    ['buildInfo', { buildInfo: 1 }],
    ['connectionStatus', { connectionStatus: 1 }],
    ['whatsmyuri', { whatsmyuri: 1 }],
    ['hostInfo', { hostInfo: 1 }],
    ['getCmdLineOpts', { getCmdLineOpts: 1 }],
    ['serverStatus', { serverStatus: 1 }],
    ['getParameter', { getParameter: 1, featureCompatibilityVersion: 1 }],
    ['currentOp', { currentOp: 1 }],
    ['currentOp_own', { currentOp: 1, $ownOps: true }],
    ['killOp_missing', { killOp: 1, op: 2147483647 }],
    ['listDatabases', { listDatabases: 1, nameOnly: true }],
    ['listDatabases_all', { listDatabases: 1, nameOnly: true, authorizedDatabases: false }],
    ['usersInfo_admin', { usersInfo: 1 }],
    ['rename_same_db', { renameCollection: `${db}.c`, to: `${db}.renamed` }],
    ['rename_other_db', { renameCollection: `${db}.c`, to: `${other}.renamed` }],
];

function cases() {
    const out = [];
    for (const database of [db, other]) {
        for (const [name, command] of scoped) {
            out.push({ name: `${name}@${database}`, db: database, command });
        }
    }
    for (const [name, command] of global) out.push({ name: `${name}@admin`, db: 'admin', command });
    return out;
}

module.exports = { db, other, roles, cases };
