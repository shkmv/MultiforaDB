const { MongoClient } = require('mongodb');
const { execSync } = require('child_process');
const SP = process.env.SP;
async function tokenFrom(url) {
  const c = new MongoClient(url, { serverSelectionTimeoutMS: 4000 }); await c.connect();
  const d = c.db('res'); await d.collection('c').drop().catch(()=>{});
  await d.createCollection('c').catch(()=>{});
  const cs = d.collection('c').watch();
  await d.collection('c').insertOne({_id:1});
  const ev = await cs.next();
  const tok = ev._id; await cs.close(); await c.close();
  return tok;
}
async function resume(url, tok, label) {
  const c = new MongoClient(url, { serverSelectionTimeoutMS: 4000 }); await c.connect();
  try {
    const cs = c.db('res').collection('c').watch([], { resumeAfter: tok });
    await cs.tryNext(); await cs.close();
    console.log(label.padEnd(46) + " resumed ok");
  } catch (e) { console.log(label.padEnd(46) + " E " + (e.code ?? "") + " " + String(e.errmsg||e.message).slice(0,54)); }
  await c.close();
}
(async () => {
  const ours = "mongodb://127.0.0.1:27241/?directConnection=true";
  const tok = await tokenFrom(ours);
  await resume(ours, tok, "ours: resume without restart");
  execSync("pkill -f 'multiforadb --port 27241'");
  await new Promise(r => setTimeout(r, 800));
  execSync(`(${process.cwd()}/../../zig-out/bin/multiforadb --port 27241 --db ${SP}/rs.log > ${SP}/rs-srv.log 2>&1 &)`);
  await new Promise(r => setTimeout(r, 2000));
  await resume(ours, tok, "ours: resume AFTER a restart");
  const ref = "mongodb://127.0.0.1:27077/?directConnection=true";
  const rtok = await tokenFrom(ref);
  await resume(ref, rtok, "mongod: resume without restart");
})().catch(e => { console.error(e.message); process.exit(1); });
