// Side-by-side: every arithmetic/trigonometry shape against ours and mongod.
const { MongoClient, BSON } = require('mongodb');
const RAW = require('/private/tmp/claude-501/-Users-shkmv-workspace-sandbox-MultiforaDB/51d0d9a4-4e0e-4353-b012-c7c7b878d6dc/scratchpad/mshapes.json');
const SHAPES = RAW.map(s => ({ l: s.l, e: BSON.EJSON.deserialize(s.e) }));
const OURS = process.env.OURS || 'mongodb://127.0.0.1:27231';
const REF = process.env.REF || 'mongodb://127.0.0.1:27077/?directConnection=true';
const SEED = BSON.EJSON.deserialize({
  _id: 1, i: {$numberInt:"7"}, l: {$numberLong:"7"}, f: {$numberDouble:"2.5"},
  neg: {$numberInt:"-7"}, n: null, s: "x", a: [{$numberInt:"1"}],
  dt: {$date:"2020-01-02T03:04:05.678Z"},
});

async function probe(url) {
  // `promoteValues: false` keeps the BSON wrappers, so an integral double
  // stays a Double and does not arrive as the same JS number an Int32 would.
  // This family's whole difficulty is that `$ceil` of a double is a *double*.
  const c = new MongoClient(url, { serverSelectionTimeoutMS: 4000, promoteValues: false });
  await c.connect();
  const d = c.db('mathdiff');
  await d.collection('c').drop().catch(() => {});
  await d.collection('c').insertOne(SEED);
  const out = [];
  for (const s of SHAPES) {
    try {
      const r = await d.collection('c').aggregate([{ $project: { v: s.e } }]).toArray();
      const v = r[0].v;
      out.push('V ' + (v === undefined ? '<absent>' : BSON.EJSON.stringify(v, { relaxed: false })));
    } catch (err) {
      out.push('E ' + err.code + ' ' + String(err.errmsg || err.message).replace(/^.*caused by :: /, ''));
    }
  }
  await c.close();
  return out;
}

(async () => {
  const [mine, ref] = [await probe(OURS), await probe(REF)];
  let diff = 0;
  SHAPES.forEach((s, i) => {
    if (mine[i] === ref[i]) return;
    diff++;
    console.log('DIFF ' + s.l + '\n  ours: ' + mine[i] + '\n  ref : ' + ref[i]);
  });
  console.log(`\n${SHAPES.length - diff}/${SHAPES.length} identical, ${diff} differ`);
  process.exit(diff ? 1 : 0);
})().catch(e => { console.error(e); process.exit(2); });
