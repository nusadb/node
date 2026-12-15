'use strict';

// Integration tests for the nusadb Node driver against a real server.
// Run: NUSADB_TEST_IMAGE=nusadb/nusadb:latest node test/test.js  (see server.js).

const assert = require('assert');
const net = require('net');

const { connect, Pool, NusaError } = require('../src/index');
const { startServer } = require('./server');

const tests = [];
function test(name, fn) {
  tests.push({ name, fn });
}

test('simple query round trip', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await conn.query('CREATE TABLE node_simple (id INT NOT NULL, name TEXT)');
  const ins = await conn.query("INSERT INTO node_simple VALUES (5, 'alice')");
  assert.strictEqual(ins.rowCount, 1);
  const res = await conn.query('SELECT id, name FROM node_simple');
  assert.deepStrictEqual(res.columns, ['id', 'name']);
  // INT decodes to a JS number (type fidelity), TEXT stays a string.
  assert.deepStrictEqual(res.rows, [[5, 'alice']]);
  await conn.close();
});

test('typed column metadata (protocol 1.1)', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await conn.query(
    'CREATE TABLE node_typed (id INT NOT NULL, name TEXT, ok BOOL, created TIMESTAMP)'
  );
  const res = await conn.query('SELECT id, name, ok, created FROM node_typed');
  assert.deepStrictEqual(res.columns, ['id', 'name', 'ok', 'created']);
  // The driver negotiates minor=1, so the 1.1 server returns per-column type tags.
  assert.deepStrictEqual(res.columnTypes, ['INT', 'TEXT', 'BOOL', 'TIMESTAMP']);
  await conn.close();
});

test('typed value decoding', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await conn.query(
    'CREATE TABLE node_decode (b BOOL, i INT, f FLOAT, n NUMERIC(10,2), d DATE, ts TIMESTAMP, '
      + 'u UUID, j JSON, arr INT[])'
  );
  await conn.query(
    "INSERT INTO node_decode VALUES (true, 42, 1.5, 12.34, DATE '2024-01-15', "
      + "TIMESTAMP '2024-01-15 10:30:00', UUID '00000000-0000-0000-0000-000000000001', "
      + "JSON '{\"k\": 1}', ARRAY[1, 2, 3])"
  );
  const res = await conn.query('SELECT b, i, f, n, d, ts, u, j, arr FROM node_decode');
  const [b, i, f, n, d, ts, u, j, arr] = res.rows[0];
  assert.strictEqual(b, true);
  assert.strictEqual(i, 42);
  assert.strictEqual(f, 1.5);
  // NUMERIC and UUID stay strings (no lossless native JS type), as mainstream drivers do.
  assert.strictEqual(n, '12.34');
  assert.strictEqual(u, '00000000-0000-0000-0000-000000000001');
  assert.ok(d instanceof Date, 'DATE decodes to a Date');
  assert.ok(ts instanceof Date && ts.getTime() === new Date('2024-01-15T10:30:00').getTime());
  assert.deepStrictEqual(j, { k: 1 });
  // An array decodes to a JS array; elements stay strings (the wire array tag carries no element type).
  assert.deepStrictEqual(arr, ['1', '2', '3']);
  await conn.close();
});

test('NULL values decode to null', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await conn.query('CREATE TABLE node_decode_null (b BOOL, i INT, d DATE, arr INT[])');
  await conn.query('INSERT INTO node_decode_null VALUES (NULL, NULL, NULL, NULL)');
  const res = await conn.query('SELECT b, i, d, arr FROM node_decode_null');
  assert.deepStrictEqual(res.rows, [[null, null, null, null]]);
  await conn.close();
});

test('explicit transactions (autocommit: false)', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb', autocommit: false });
  await conn.query('CREATE TABLE node_tx (id INT NOT NULL)');
  await conn.commit();

  // A rolled-back insert leaves no row.
  await conn.query('INSERT INTO node_tx VALUES (1)');
  await conn.rollback();
  let res = await conn.query('SELECT id FROM node_tx');
  assert.strictEqual(res.rows.length, 0, 'rolled-back insert discarded');

  // A committed insert persists, visible to a fresh autocommit connection.
  await conn.query('INSERT INTO node_tx VALUES (2)');
  await conn.commit();
  const other = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  res = await other.query('SELECT id FROM node_tx');
  assert.deepStrictEqual(res.rows, [[2]], 'committed insert persists');
  await other.close();
  await conn.close();
});

test('savepoints (rollback to and release)', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb', autocommit: false });
  await conn.query('CREATE TABLE node_sp (id INT NOT NULL)');
  await conn.commit();

  await conn.query('INSERT INTO node_sp VALUES (1)');
  await conn.savepoint('sp1');
  await conn.query('INSERT INTO node_sp VALUES (2)');
  await conn.rollbackToSavepoint('sp1'); // undoes (2), keeps (1), transaction continues
  await conn.query('INSERT INTO node_sp VALUES (3)');
  await conn.savepoint('sp2');
  await conn.query('INSERT INTO node_sp VALUES (4)');
  await conn.releaseSavepoint('sp2'); // keeps (4)
  await conn.commit();

  const res = await conn.query('SELECT id FROM node_sp ORDER BY id');
  assert.deepStrictEqual(res.rows, [[1], [3], [4]], 'savepoint kept 1,3,4 (2 rolled back)');

  // A savepoint is illegal without an open (non-autocommit) transaction.
  const auto = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await assert.rejects(() => auto.savepoint('nope'), /autocommit/);
  await auto.close();
  await conn.close();
});

test('LISTEN/NOTIFY self-delivery', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await conn.listen('node_chan');
  await conn.notify('node_chan', 'hello');
  const note = await conn.poll(5000);
  assert.ok(note, 'a notification was delivered');
  assert.strictEqual(note.channel, 'node_chan');
  assert.strictEqual(note.payload, 'hello');
  // NOTIFY without a payload delivers an empty string.
  await conn.notify('node_chan');
  const note2 = await conn.poll(5000);
  assert.strictEqual(note2.payload, '');
  // After UNLISTEN, a further NOTIFY is not delivered (poll times out -> null).
  await conn.unlisten('node_chan');
  await conn.notify('node_chan', 'ignored');
  assert.strictEqual(await conn.poll(300), null);
  await conn.close();
});

test('parameterised query with NULL', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await conn.query('CREATE TABLE node_params (id INT NOT NULL, name TEXT)');
  await conn.query('INSERT INTO node_params VALUES ($1, $2)', [1, 'alice']);
  await conn.query('INSERT INTO node_params VALUES ($1, $2)', [2, null]);
  const res = await conn.query('SELECT id, name FROM node_params WHERE id = $1', [2]);
  assert.deepStrictEqual(res.rows, [[2, null]]);
  await conn.close();
});

test('prepared statement reused', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await conn.query('CREATE TABLE node_prep (id INT NOT NULL)');
  const stmt = await conn.prepare('INSERT INTO node_prep VALUES ($1)');
  for (let i = 1; i <= 3; i += 1) await stmt.execute([i]);
  const res = await conn.query('SELECT id FROM node_prep');
  assert.strictEqual(res.rows.length, 3);
  await conn.close();
});

test('executeMany bulk insert', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await conn.query('CREATE TABLE node_batch (id INT NOT NULL, name TEXT)');
  const { rowCount, counts } = await conn.executeMany('INSERT INTO node_batch VALUES ($1, $2)', [
    [1, 'a'],
    [2, 'b'],
    [3, 'c'],
  ]);
  assert.strictEqual(rowCount, 3);
  assert.deepStrictEqual(counts, [1, 1, 1]);
  const res = await conn.query('SELECT count(*) FROM node_batch');
  assert.strictEqual(res.rows[0][0], 3);
  // An empty batch is a no-op.
  assert.deepStrictEqual(await conn.executeMany('INSERT INTO node_batch VALUES ($1, $2)', []), {
    rowCount: 0,
    counts: [],
  });
  await conn.close();
});

test('copy bulk load and export', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await conn.query('CREATE TABLE copy_t (id INT NOT NULL, name TEXT, PRIMARY KEY (id))');

  // COPY FROM STDIN: tab-delimited rows, \N for NULL.
  const loaded = await conn.copyIn('COPY copy_t FROM STDIN', '1\talice\n2\t\\N\n3\tcarol\n');
  assert.strictEqual(loaded, 3);

  const res = await conn.query('SELECT id, name FROM copy_t ORDER BY id');
  assert.deepStrictEqual(res.rows, [[1, 'alice'], [2, null], [3, 'carol']]);

  // COPY TO STDOUT: bytes come back in the same text format.
  const out = await conn.copyOut('COPY copy_t TO STDOUT');
  assert.strictEqual(out.rowCount, 3);
  assert.deepStrictEqual(out.data.toString('utf8').split('\n').filter(Boolean),
    ['1\talice', '2\t\\N', '3\tcarol']);

  // A refused COPY rejects, and the connection stays usable.
  await assert.rejects(() => conn.copyIn('COPY no_such_table FROM STDIN', ''));
  const again = await conn.query('SELECT count(*) FROM copy_t');
  assert.strictEqual(again.rows.length, 1);

  await conn.close();
});

test('bytea round trip', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await conn.query('CREATE TABLE bt (id INT NOT NULL, data BYTEA, PRIMARY KEY (id))');
  const payload = Buffer.from([0xde, 0xad, 0xbe, 0xef, 0x00, 0x7f]);
  await conn.query('INSERT INTO bt VALUES ($1, $2)', [1, payload]);
  await conn.query('INSERT INTO bt VALUES ($1, $2)', [2, Buffer.alloc(0)]);
  await conn.query('INSERT INTO bt VALUES ($1, $2)', [3, null]);
  const res = await conn.query('SELECT id, data FROM bt ORDER BY id');
  assert.ok(Buffer.isBuffer(res.rows[0][1]), 'bytea decodes to a Buffer');
  assert.ok(res.rows[0][1].equals(payload), 'bytea round-trips losslessly');
  assert.strictEqual(res.rows[1][1].length, 0, 'empty bytea is an empty Buffer');
  assert.strictEqual(res.rows[2][1], null, 'null bytea');
  await conn.close();
});

test('query surface', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await conn.query('CREATE TABLE surf_a (id INT NOT NULL, grp TEXT, v INT)');
  await conn.query(
    "INSERT INTO surf_a VALUES (1, 'a', 10), (2, 'a', 30), (3, 'b', 20), (4, 'b', 20), (5, 'a', 10)"
  );
  await conn.query('CREATE TABLE surf_b (id INT NOT NULL, a_id INT, tag TEXT)');
  await conn.query("INSERT INTO surf_b VALUES (10, 1, 'p'), (11, 1, 'q'), (12, 2, 'r')");

  // Each entry: label, SQL, expected row count. The driver is a SQL-text
  // transport, so every query the server accepts round-trips unchanged.
  const cases = [
    ['ORDER BY', 'SELECT id FROM surf_a ORDER BY v DESC, id', 5],
    ['DISTINCT', 'SELECT DISTINCT v FROM surf_a ORDER BY v', 3],
    ['DISTINCT ON', 'SELECT DISTINCT ON (grp) grp, v FROM surf_a ORDER BY grp, v', 2],
    ['LIMIT', 'SELECT id FROM surf_a ORDER BY id LIMIT 2', 2],
    ['OFFSET', 'SELECT id FROM surf_a ORDER BY id LIMIT 2 OFFSET 3', 2],
    [
      'GROUP/HAVING',
      'SELECT grp, count(*) FROM surf_a GROUP BY grp HAVING count(*) > 1 ORDER BY grp',
      2,
    ],
    [
      'window',
      'SELECT id, row_number() OVER (PARTITION BY grp ORDER BY v) FROM surf_a ORDER BY id',
      5,
    ],
    ['CTE', 'WITH g AS (SELECT grp, count(*) c FROM surf_a GROUP BY grp) SELECT count(*) FROM g', 1],
    ['subquery IN', 'SELECT id FROM surf_a WHERE v IN (SELECT max(v) FROM surf_a) ORDER BY id', 1],
    ['UNION', 'SELECT id FROM surf_a WHERE id = 1 UNION SELECT id FROM surf_a WHERE id = 2', 2],
    [
      'INNER JOIN',
      'SELECT surf_a.grp, surf_b.tag FROM surf_a JOIN surf_b ON surf_a.id = surf_b.a_id ORDER BY surf_b.id',
      3,
    ],
    [
      'LEFT JOIN',
      'SELECT surf_a.grp, surf_b.tag FROM surf_a LEFT JOIN surf_b ON surf_a.id = surf_b.a_id ORDER BY surf_a.id, surf_b.id',
      6,
    ],
    [
      'RIGHT JOIN',
      'SELECT surf_a.grp, surf_b.tag FROM surf_a RIGHT JOIN surf_b ON surf_a.id = surf_b.a_id ORDER BY surf_b.id',
      3,
    ],
    [
      'FULL JOIN',
      'SELECT surf_a.grp, surf_b.tag FROM surf_a FULL JOIN surf_b ON surf_a.id = surf_b.a_id ORDER BY surf_a.id, surf_b.id',
      6,
    ],
    ['CROSS JOIN', 'SELECT surf_a.id, surf_b.id FROM surf_a CROSS JOIN surf_b', 15],
    [
      'LATERAL',
      'SELECT surf_a.id, l.tag FROM surf_a JOIN LATERAL (SELECT tag FROM surf_b WHERE surf_b.a_id = surf_a.id LIMIT 1) l ON true ORDER BY surf_a.id',
      2,
    ],
  ];

  for (const [label, sql, expected] of cases) {
    const res = await conn.query(sql);
    assert.strictEqual(
      res.rows.length,
      expected,
      `${label}: expected ${expected} rows, got ${res.rows.length}`
    );
  }
  await conn.close();
});

test('server error surfaces and connection survives', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  await assert.rejects(() => conn.query('SELECT * FROM ghost'), (e) => {
    assert.ok(e instanceof NusaError);
    assert.strictEqual(e.code.length, 5);
    return true;
  });
  const ok = await conn.query('SELECT 1');
  assert.strictEqual(ok.rows.length, 1);
  await conn.close();
});

test('pool reuses connections', async (server) => {
  const pool = new Pool({ maxSize: 2, port: server.port, user: 'u', database: 'nusadb' });
  await pool.withConnection((c) => c.query('CREATE TABLE node_pool (id INT NOT NULL)'));
  assert.strictEqual(pool.idleCount, 1);
  await pool.withConnection(async (c) => {
    await c.query('INSERT INTO node_pool VALUES (7)');
    const res = await c.query('SELECT id FROM node_pool');
    assert.deepStrictEqual(res.rows, [[7]]);
  });
  assert.strictEqual(pool.idleCount, 1);
  await pool.close();
});

test('backend key captured', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', database: 'nusadb' });
  assert.ok(conn.backendKey && conn.backendKey.pid > 0);
  await conn.close();
});

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** Reject instead of hanging the suite. */
function within(ms, promise) {
  let timer;
  const limit = new Promise((_resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`no answer within ${ms} ms`)), ms);
  });
  return Promise.race([promise, limit]).finally(() => clearTimeout(timer));
}

test('concurrent queries on one connection keep their own results', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  const values = Array.from({ length: 20 }, (_, n) => n);
  const plain = await Promise.all(values.map((n) => conn.query(`SELECT ${n} AS v`)));
  assert.deepStrictEqual(plain.map((r) => r.rows), values.map((n) => [[n]]));
  const bound = await Promise.all(values.map((n) => conn.query('SELECT $1 AS v', [n])));
  assert.deepStrictEqual(bound.map((r) => r.rows), values.map((n) => [[n]]));

  // A failure stays with the query that caused it.
  const mixed = await Promise.allSettled([
    conn.query('SELECT 1'),
    conn.query('SELECT nope'),
    conn.query('SELECT 3'),
  ]);
  assert.deepStrictEqual(mixed.map((r) => r.status), ['fulfilled', 'rejected', 'fulfilled']);
  assert.strictEqual(mixed[1].reason.code, '42703');
  assert.deepStrictEqual(mixed[2].value.rows, [[3]]);
  await conn.close();
});

test('a text parameter stays text', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  await conn.query('CREATE TABLE node_text (id INT NOT NULL, t TEXT, v VARCHAR(40), n NUMERIC(30,2), j JSON)');
  const texts = ['00123', '1e5', '1.50', '-7', 't', 'true', 'NaN', 'inf', ' 5 ', '', 'plain'];
  const stmt = await conn.prepare('INSERT INTO node_text (id, t, v) VALUES ($1, $2, $3)');
  for (const [id, text] of texts.entries()) {
    await conn.query('INSERT INTO node_text (id, t, v) VALUES ($1, $2, $3)', [id, text, text]);
    await stmt.execute([id + 100, text, text]);
    const res = await conn.query('SELECT t, v FROM node_text WHERE t = $1 ORDER BY id', [text]);
    assert.deepStrictEqual(res.rows, [[text, text], [text, text]], JSON.stringify(text));
  }
  // A decimal given as text keeps every digit.
  await conn.query('INSERT INTO node_text (id, n) VALUES ($1, $2)', [200, '12345678901234567890.12']);
  const res = await conn.query('SELECT n FROM node_text WHERE id = 200');
  assert.deepStrictEqual(res.rows, [['12345678901234567890.12']]);
  await conn.close();
});

test('a numeric text still works where a number is expected', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  await conn.query('CREATE TABLE node_num (id INT NOT NULL, f FLOAT, ok BOOL)');
  await conn.query('INSERT INTO node_num VALUES ($1, $2, $3)', ['5', '1.5', 'true']);
  assert.deepStrictEqual((await conn.query('SELECT id, f, ok FROM node_num WHERE id = $1', ['5'])).rows,
    [[5, 1.5, true]]);
  assert.deepStrictEqual((await conn.query('SELECT $1 + 1', ['5'])).rows, [[6]]);
  assert.deepStrictEqual((await conn.query('SELECT abs($1)', ['-5'])).rows.length, 1);
  await conn.query('UPDATE node_num SET id = id + $1', ['2']);
  assert.deepStrictEqual((await conn.query('SELECT id FROM node_num')).rows, [[7]]);
  await conn.close();
});

test('Date parameters', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  await conn.query('CREATE TABLE node_dates (id INT NOT NULL, tz TIMESTAMPTZ, ts TIMESTAMP, d DATE)');
  const when = new Date('2026-01-02T03:04:05.678Z');
  const day = new Date('2026-01-02');
  await conn.query('INSERT INTO node_dates VALUES (1, $1, $2, $3)', [when, when, day]);
  const stmt = await conn.prepare('INSERT INTO node_dates VALUES (2, $1, $2, $3)');
  await stmt.execute([when, when, day]);
  const res = await conn.query('SELECT tz, ts, d FROM node_dates ORDER BY id');
  assert.deepStrictEqual(res.rows, [[when, when, day], [when, when, day]]);
  const text = await conn.query('SELECT CAST(tz AS TEXT), CAST(d AS TEXT) FROM node_dates WHERE id = 1');
  assert.deepStrictEqual(text.rows, [['2026-01-02 03:04:05.678+00', '2026-01-02']]);
  const found = await conn.query('SELECT count(*) FROM node_dates WHERE tz = $1 AND ts = $2', [when, when]);
  assert.deepStrictEqual(found.rows, [[2]]);
  await assert.rejects(() => conn.query('SELECT $1', [new Date('nope')]), /invalid Date/);
  assert.strictEqual((await conn.query('SELECT 1')).rowCount, 1);
  await conn.close();
});

test('array, object and big integer parameters', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  await conn.query('CREATE TABLE node_arr (id INT NOT NULL, a INT[], t TEXT[], j JSON, b BIGINT)');
  const words = ['a,b', 'say "hi"', 'back\\slash', null, '', 'NULL', '{x}'];
  await conn.query('INSERT INTO node_arr VALUES ($1, $2, $3, $4, $5)',
    [1, [1, null, 3], words, { k: [1, 'x'] }, 9007199254740993n]);
  await conn.query('INSERT INTO node_arr VALUES ($1, $2, $3, $4, $5)', [2, [], [], [1, 'two'], 1n]);
  const res = await conn.query('SELECT a, t, j, b FROM node_arr ORDER BY id');
  assert.deepStrictEqual(res.rows, [
    [['1', null, '3'], words, { k: [1, 'x'] }, 9007199254740993n],
    [[], [], [1, 'two'], 1],
  ]);
  // An object with a text form of its own, such as a decimal, binds as that text.
  class Decimal { toString() { return '7'; } }
  await conn.query('UPDATE node_arr SET b = $1 WHERE id = 2', [new Decimal()]);
  assert.deepStrictEqual((await conn.query('SELECT b FROM node_arr WHERE id = 2')).rows, [[7]]);
  await conn.close();
});

test('several statements in one query', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  const res = await conn.query('SELECT 1 AS a; SELECT 2 AS b, 3 AS c');
  assert.deepStrictEqual([res.columns, res.rows, res.rowCount], [['b', 'c'], [[2, 3]], 1]);
  assert.deepStrictEqual(res.results.map((r) => [r.columns, r.rows]), [[['a'], [[1]]], [['b', 'c'], [[2, 3]]]]);
  assert.strictEqual((await conn.query('SELECT 1')).results, undefined);
  await conn.close();
});

test('COPY through query() is refused and the connection survives', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  await conn.query('CREATE TABLE node_copy_q (id INT NOT NULL)');
  await assert.rejects(() => within(5000, conn.query('COPY node_copy_q FROM STDIN')), /copyIn/);
  await assert.rejects(() => within(5000, conn.query('COPY node_copy_q TO STDOUT')), /copyOut/);
  assert.deepStrictEqual((await conn.query('SELECT count(*) FROM node_copy_q')).rows, [[0]]);
  await conn.close();
});

test('commit() of a failed transaction rejects', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', autocommit: false });
  await conn.query('CREATE TABLE node_failed_tx (id INT NOT NULL)');
  await conn.commit();
  await conn.query('INSERT INTO node_failed_tx VALUES (1)');
  await assert.rejects(() => conn.query('SELECT nope'));
  await assert.rejects(() => conn.commit(), (e) => e instanceof NusaError && e.code === '25P02');
  // The connection goes on with a new transaction.
  await conn.query('INSERT INTO node_failed_tx VALUES (2)');
  await conn.commit();
  assert.deepStrictEqual((await conn.query('SELECT id FROM node_failed_tx')).rows, [[2]]);
  await conn.close();
});

test('poll() waits while other statements run', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  await conn.listen('node_wait');
  const waiting = conn.poll(null);
  assert.deepStrictEqual((await within(5000, conn.query('SELECT 1'))).rows, [[1]]);
  await conn.notify('node_wait', 'now');
  assert.strictEqual((await within(5000, waiting)).payload, 'now');
  const abandoned = conn.poll(null);
  await conn.close();
  await assert.rejects(() => within(5000, abandoned), /closed/);
});

test('connectTimeout', async () => {
  const silent = net.createServer(() => {});
  await new Promise((resolve) => silent.listen(0, '127.0.0.1', resolve));
  await assert.rejects(
    () => within(5000, connect({ port: silent.address().port, connectTimeout: 200 })),
    { code: 'ETIMEDOUT' }
  );
  silent.close();
  await assert.rejects(() => connect('nusadb://u@127.0.0.1/nusadb'), TypeError);
});

test('the pool hands over a clean session', async (server) => {
  const pool = new Pool({ maxSize: 1, port: server.port, user: 'u' });
  const path = await pool.withConnection(async (c) => {
    await c.query('CREATE TABLE node_pool_clean (id INT NOT NULL)');
    return (await c.query('SHOW search_path')).rows;
  });
  let pid;
  await assert.rejects(() => pool.withConnection(async (c) => {
    pid = c.backendKey.pid;
    await c.query('SET search_path = nowhere');
    await c.listen('node_pool_chan');
    await c.query('BEGIN');
    await c.query('INSERT INTO public.node_pool_clean VALUES (1)');
    throw new Error('work failed');
  }), /work failed/);
  await pool.withConnection(async (c) => {
    assert.strictEqual(c.backendKey.pid, pid, 'the connection is reused, not replaced');
    assert.deepStrictEqual((await c.query('SHOW search_path')).rows, path);
    assert.deepStrictEqual((await c.query('SELECT count(*) FROM node_pool_clean')).rows, [[0]]);
    await c.notify('node_pool_chan', 'x');
    assert.strictEqual(await c.poll(200), null);
  });
  await pool.close();
});

test('the pool replaces a dead connection', async (server) => {
  const pool = new Pool({ maxSize: 1, port: server.port, user: 'u' });
  const query = () => pool.withConnection((c) => c.query('SELECT 1'));
  // Lost while in use, with another caller already waiting.
  const conn = await pool.acquire();
  const waiting = within(5000, query());
  conn._socket.destroy();
  pool.release(conn);
  assert.deepStrictEqual((await waiting).rows, [[1]]);
  // Lost while idle.
  pool._idle[0]._socket.destroy();
  await sleep(50);
  assert.deepStrictEqual((await within(5000, query())).rows, [[1]]);
  await pool.close();
});

test('the pool frees its waiters', async (server) => {
  const pool = new Pool({ maxSize: 1, port: server.port, user: 'u' });
  const conn = await pool.acquire();
  const waiting = assert.rejects(() => within(5000, pool.acquire()), /pool is closed/);
  await pool.close();
  await waiting;
  pool.release(conn);
  assert.strictEqual(conn.isOpen, false, 'a connection released after close() is closed');

  // A second release must not put the connection in twice.
  const twice = new Pool({ maxSize: 2, port: server.port, user: 'u' });
  const c = await twice.acquire();
  twice.release(c);
  twice.release(c);
  assert.strictEqual(twice.idleCount, 1);
  await twice.close();

  // Every caller hears that the server cannot be reached.
  const closed = net.createServer();
  await new Promise((resolve) => closed.listen(0, '127.0.0.1', resolve));
  const { port } = closed.address();
  await new Promise((resolve) => closed.close(resolve));
  const unreachable = new Pool({ maxSize: 1, port });
  const both = await within(5000, Promise.allSettled([unreachable.acquire(), unreachable.acquire()]));
  assert.deepStrictEqual(both.map((r) => r.reason.code), ['ECONNREFUSED', 'ECONNREFUSED']);
});

async function runTrust() {
  const server = await startServer();
  let failures = 0;
  for (const t of tests) {
    try {
      await t.fn(server);
      console.log(`ok   - ${t.name}`);
    } catch (err) {
      failures += 1;
      console.error(`FAIL - ${t.name}\n      ${err && err.stack ? err.stack : err}`);
    }
  }
  server.stop();
  return failures;
}

async function runScram() {
  const server = await startServer({ user: 'alice', password: 'secret' });
  let failures = 0;
  try {
    const conn = await connect({ port: server.port, user: 'alice', database: 'nusadb', password: 'secret' });
    const res = await conn.query('SELECT 1');
    assert.strictEqual(res.rows.length, 1);
    await conn.close();
    console.log('ok   - scram: correct password authenticates');
  } catch (err) {
    failures += 1;
    console.error(`FAIL - scram correct password\n      ${err}`);
  }
  try {
    await assert.rejects(() =>
      connect({ port: server.port, user: 'alice', database: 'nusadb', password: 'wrong' })
    );
    console.log('ok   - scram: wrong password rejected');
  } catch (err) {
    failures += 1;
    console.error(`FAIL - scram wrong password\n      ${err}`);
  }
  server.stop();
  return failures;
}

(async () => {
  const failures = (await runTrust()) + (await runScram());
  if (failures > 0) {
    console.error(`\n${failures} test(s) failed`);
    process.exit(1);
  }
  console.log('\nall tests passed');
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
