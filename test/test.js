'use strict';

// Integration tests for the nusadb Node driver against a real server.
// Run: NUSADB_TEST_IMAGE=nusadb/nusadb:latest node test/test.js  (see server.js).

const assert = require('assert');
const net = require('net');
const { Readable, Writable } = require('stream');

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
  // An array decodes to a JS array, its elements by their own type.
  assert.deepStrictEqual(arr, [1, 2, 3]);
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
    [[1, null, 3], words, { k: [1, 'x'] }, 9007199254740993n],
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

const SLOW = 'SELECT count(*) FROM generate_series(1, 3000) a, generate_series(1, 3000) b, '
  + 'generate_series(1, 100) c';

async function checkCancel(conn) {
  const slow = assert.rejects(() => within(8000, conn.query(SLOW)), { code: '57014' });
  await sleep(300);
  await conn.cancel();
  await slow;
  assert.deepStrictEqual((await conn.query('SELECT 1')).rows, [[1]], 'the connection goes on');
}

test('cancel, timeout and abort signal', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  await checkCancel(conn);

  // With nothing running there is nothing to cancel, and the next statement is left alone.
  await conn.cancel();
  assert.deepStrictEqual((await conn.query('SELECT 2')).rows, [[2]]);

  await assert.rejects(() => within(8000, conn.query(SLOW, null, { timeout: 200 })), { code: 'ETIMEDOUT' });
  const stmt = await conn.prepare(SLOW);
  await assert.rejects(() => within(8000, stmt.execute([], { timeout: 200 })), { code: 'ETIMEDOUT' });

  const abort = new AbortController();
  setTimeout(() => abort.abort(), 200);
  await assert.rejects(() => within(8000, conn.query(SLOW, null, { signal: abort.signal })), { name: 'AbortError' });
  // Aborted before it starts: it never reaches the server.
  await assert.rejects(() => conn.query('CREATE TABLE node_never (id INT)', null, { signal: abort.signal }));
  await assert.rejects(() => conn.query('SELECT * FROM node_never'), { code: '42P01' });

  // A limit that is not reached changes nothing, for this statement or the ones after it.
  for (let i = 0; i < 20; i += 1) {
    assert.deepStrictEqual((await conn.query('SELECT $1', [i], { timeout: 5000 })).rows, [[i]]);
  }
  await conn.close();

  const limited = await connect({ port: server.port, user: 'u', queryTimeout: 200 });
  await assert.rejects(() => within(8000, limited.query(SLOW)), { code: 'ETIMEDOUT' });
  assert.deepStrictEqual((await limited.query('SELECT 1')).rows, [[1]]);
  await limited.close();
});

test('timeouts close to a statement\'s end never hit the next one', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  for (let i = 0; i < 60; i += 1) {
    await conn.query('SELECT count(*) FROM generate_series(1, 20000)', null, { timeout: 1 + (i % 12) })
      .catch((err) => assert.strictEqual(err.code, 'ETIMEDOUT'));
    assert.deepStrictEqual((await conn.query('SELECT 7')).rows, [[7]]);
  }
  await conn.close();
});

test('stream() reads a large result in batches', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  let sum = 0;
  let rows = 0;
  for await (const [n] of conn.stream('SELECT * FROM generate_series(1, 2500)', [], { batchSize: 100 })) {
    rows += 1;
    sum += n;
  }
  assert.deepStrictEqual([rows, sum], [2500, (2500 * 2501) / 2]);

  // Parameters, objects, an exact multiple of the batch, and no rows at all.
  const collect = async (stream) => {
    const out = [];
    for await (const row of stream) out.push(row);
    return out;
  };
  assert.deepStrictEqual(
    await collect(conn.stream('SELECT g AS n, $2 AS t FROM generate_series(1, $1) g', [4, '007'],
      { batchSize: 2, rowMode: 'object' })).then((r) => r.map((x) => x.n)),
    [1, 2, 3, 4]
  );
  assert.deepStrictEqual(await collect(conn.stream('SELECT 1 WHERE false')), []);

  // Leaving early frees the connection; until then nothing else may run on it.
  for await (const row of conn.stream('SELECT * FROM generate_series(1, 5000)', [], { batchSize: 10 })) {
    assert.deepStrictEqual(row, [1]);
    await assert.rejects(() => conn.query('SELECT 1'), /read the stream/);
    break;
  }
  assert.deepStrictEqual((await conn.query('SELECT 3')).rows, [[3]]);

  // An error, at once or after some rows, ends the stream and leaves the connection usable.
  await assert.rejects(() => collect(conn.stream('SELECT nope')), { code: '42703' });
  await assert.rejects(() => collect(conn.stream('SELECT 10 / (3 - g) FROM generate_series(1, 5) g', [], { batchSize: 1 })),
    { code: '22012' });
  await assert.rejects(() => collect(conn.stream('SELECT 1', [], { batchSize: 0 })), RangeError);
  assert.deepStrictEqual((await conn.query('SELECT 4')).rows, [[4]]);
  await conn.close();

  // Inside a transaction the stream does not end it.
  const tx = await connect({ port: server.port, user: 'u', autocommit: false });
  await tx.query('CREATE TABLE node_stream_tx (id INT NOT NULL)');
  await tx.query('INSERT INTO node_stream_tx VALUES (1), (2), (3)');
  assert.strictEqual((await collect(tx.stream('SELECT id FROM node_stream_tx', [], { batchSize: 2 }))).length, 3);
  await tx.rollback();
  await assert.rejects(() => tx.query('SELECT * FROM node_stream_tx'), { code: '42P01' });
  await tx.close();
});

test('notices reach the listener and the option', async (server) => {
  const seen = [];
  const heard = [];
  const conn = await connect({ port: server.port, user: 'u', onNotice: (n) => seen.push(n) });
  conn.on('notice', (n) => heard.push(n));
  await conn.query('DROP TABLE IF EXISTS node_no_such_table');
  await conn.query('CREATE TABLE node_notice (id INT)');
  await conn.query('CREATE TABLE IF NOT EXISTS node_notice (id INT)');
  await sleep(50);
  assert.strictEqual(seen.length, 2);
  assert.deepStrictEqual(heard, seen);
  assert.strictEqual(seen[0].severity, 'NOTICE');
  assert.strictEqual(seen[1].code, '42P07');
  assert.match(seen[1].message, /node_notice/);
  await conn.close();
});

test('notification and close events', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  const got = new Promise((resolve) => conn.once('notification', resolve));
  await conn.listen('node_event');
  await conn.notify('node_event', 'hi');
  assert.strictEqual((await within(5000, got)).payload, 'hi');
  const closed = new Promise((resolve) => conn.once('close', resolve));
  await conn.close();
  assert.ok((await within(5000, closed)) instanceof Error);
});

test('column metadata', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  await conn.query('CREATE TABLE node_meta (id INT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, '
    + 'n NUMERIC(10,2), v VARCHAR(20), a INT[], ip INET, t TEXT)');
  const { fields, columnTypes } = await conn.query('SELECT id, n, v, a, ip, t, 1 + 1 AS two FROM node_meta');
  const [id, n, v, a, ip, t, two] = fields;
  assert.deepStrictEqual(columnTypes, ['INT', 'NUMERIC', 'TEXT', 'ARRAY', 'INET', 'TEXT', 'INT']);
  assert.deepStrictEqual([id.nullable, id.identity, id.source],
    [false, true, { schema: 'public', table: 'node_meta', column: 'id' }]);
  assert.deepStrictEqual([n.precision, n.scale, n.length, n.nullable, n.identity], [10, 2, null, true, false]);
  assert.strictEqual(v.length, 20);
  assert.strictEqual(a.elementType, 'INT');
  assert.strictEqual(ip.type, 'INET');
  assert.strictEqual(t.length, null);
  assert.deepStrictEqual([two.name, two.nullable, two.identity, two.source], ['two', null, null, null]);
  await conn.close();
});

test('array elements decode by their type', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  const value = async (sql) => (await conn.query(`SELECT ${sql} AS v`)).rows[0][0];
  assert.deepStrictEqual(await value('ARRAY[true, NULL, false]'), [true, null, false]);
  assert.deepStrictEqual(await value('ARRAY[[1, 2], [3, 4]]'), [[1, 2], [3, 4]]);
  assert.deepStrictEqual(await value("ARRAY['1', 'a,b']"), ['1', 'a,b']);
  assert.deepStrictEqual(await value('ARRAY[1.5::FLOAT]'), [1.5]);
  assert.deepStrictEqual(await value("ARRAY[TIMESTAMPTZ '2026-01-02 03:04:05+00']"), [new Date('2026-01-02T03:04:05Z')]);
  await conn.close();
});

test('rows as objects', async (server) => {
  const conn = await connect({ port: server.port, user: 'u', rowMode: 'object' });
  assert.deepStrictEqual((await conn.query("SELECT 1 AS a, 'x' AS b")).rows, [{ a: 1, b: 'x' }]);
  assert.deepStrictEqual((await conn.query('SELECT 1 AS a', null, { rowMode: 'array' })).rows, [[1]]);
  const stmt = await conn.prepare('SELECT $1 + 1 AS n');
  assert.deepStrictEqual((await stmt.execute([1])).rows, [{ n: 2 }]);
  await assert.rejects(() => conn.query('SELECT 1', null, { rowMode: 'map' }), TypeError);
  await conn.close();
});

test('a prepared statement can be closed', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  const stmt = await conn.prepare('SELECT $1 + 1');
  assert.deepStrictEqual((await stmt.execute([1])).rows, [[2]]);
  await stmt.close();
  await stmt.close();
  await assert.rejects(() => stmt.execute([1]), /closed/);
  assert.deepStrictEqual((await conn.query('SELECT 1')).rows, [[1]]);
  await conn.close();
});

test('executeMany sends many sets and applies none of them when one fails', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  await conn.query('CREATE TABLE node_many (id INT PRIMARY KEY, t TEXT)');
  // Count what goes out: the call's own transaction rides in its batches, with no query of its own.
  const sent = { syncs: 0, queries: 0 };
  const send = conn._send.bind(conn);
  conn._send = (frame) => {
    for (let at = 0; at < frame.length; at += frame.readUInt32BE(at + 1)) {
      if (frame[at] === 0x59 /* Y */) sent.syncs += 1;
      if (frame[at] === 0x51 /* Q */) sent.queries += 1;
    }
    return send(frame);
  };
  const sets = Array.from({ length: 1201 }, (_, i) => [i, `0${i}`]);
  const { rowCount, counts } = await conn.executeMany('INSERT INTO node_many VALUES ($1, $2)', sets);
  conn._send = send;
  assert.deepStrictEqual([rowCount, counts.length, new Set(counts).size], [1201, 1201, 1]);
  // Prepare (again with the declared types), three batches, close: six round trips, as without it.
  assert.deepStrictEqual(sent, { syncs: 6, queries: 0 });
  assert.deepStrictEqual((await conn.query('SELECT t FROM node_many WHERE id = 1200')).rows, [['01200']]);
  assert.strictEqual(conn._txStatus, 'I');

  // The failing set first, in the middle and last; in one batch and across several.
  for (const size of [4, 1100]) {
    for (const at of [0, Math.floor(size / 2), size - 1]) {
      const failing = Array.from({ length: size }, (_, i) => [5000 + i, 'x']);
      failing[at] = [0, 'taken'];
      await assert.rejects(() => conn.executeMany('INSERT INTO node_many VALUES ($1, $2)', failing),
        { code: '23505' }, `size ${size}, failing at ${at}`);
      assert.deepStrictEqual((await conn.query('SELECT count(*) FROM node_many WHERE id >= 5000')).rows, [[0]],
        `size ${size}, failing at ${at}`);
      assert.strictEqual(conn._txStatus, 'I');
    }
  }
  // A value that cannot be sent, in a later batch, takes back the batches already sent too.
  const unsendable = Array.from({ length: 600 }, (_, i) => [7000 + i, 'y']);
  unsendable[550] = [7550, new Date(Number.NaN)];
  await assert.rejects(() => conn.executeMany('INSERT INTO node_many VALUES ($1, $2)', unsendable), /invalid Date/);
  assert.deepStrictEqual((await conn.query('SELECT count(*) FROM node_many WHERE id >= 7000')).rows, [[0]]);
  // The connection is back outside a transaction and goes on as before.
  assert.deepStrictEqual(await conn.executeMany('INSERT INTO node_many VALUES ($1, $2)', [[8000, 'y']]),
    { rowCount: 1, counts: [1] });
  assert.deepStrictEqual((await conn.query('SELECT t FROM node_many WHERE id = 8000')).rows, [['y']]);
  // Inside a transaction the call is part of it: a failure fails the transaction, which rolls back.
  const again = [[6000, 'a'], [6000, 'b']];
  await assert.rejects(() => conn.transaction((tx) => tx.executeMany('INSERT INTO node_many VALUES ($1, $2)', again)),
    { code: '23505' });
  assert.deepStrictEqual((await conn.query('SELECT count(*) FROM node_many WHERE id = 6000')).rows, [[0]]);
  await conn.transaction(async (tx) => {
    await tx.query("INSERT INTO node_many VALUES (6100, 'a')");
    await tx.executeMany('INSERT INTO node_many VALUES ($1, $2)', [[6101, 'b'], [6102, 'c']]);
  });
  assert.deepStrictEqual((await conn.query('SELECT count(*) FROM node_many WHERE id >= 6100 AND id < 6200')).rows,
    [[3]]);
  await conn.close();
});

// Write `id` of node_hot in an open transaction on a second connection, so a batch touching it hits a
// write conflict (40001) at once, and commit after `ms`. Resolves, once the row is held, to
// `{ released }`, a promise of that commit.
async function holdRow(server, id, ms) {
  const holder = await connect({ port: server.port, user: 'u' });
  await holder.query('BEGIN');
  await holder.query('UPDATE node_hot SET n = n + 1 WHERE id = $1', [id]);
  const released = new Promise((resolve) => setTimeout(resolve, ms))
    .then(() => holder.query('COMMIT'))
    .finally(() => holder.close());
  return { released };
}

test('executeMany runs again after a write conflict, but not inside a transaction', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  const update = 'UPDATE node_hot SET n = n + 10 WHERE id = $1';
  const fresh = async (size) => {
    await conn.query('DROP TABLE IF EXISTS node_hot');
    await conn.query('CREATE TABLE node_hot (id INT PRIMARY KEY, n INT)');
    await conn.executeMany('INSERT INTO node_hot VALUES ($1, 0)', Array.from({ length: size }, (_, i) => [i]));
  };
  const values = async () => (await conn.query('SELECT n FROM node_hot ORDER BY id')).rows.map((r) => r[0]);
  for (const size of [3, 1100]) {
    await fresh(size);
    const { released } = await holdRow(server, 1, 30);
    const { rowCount, counts } = await conn.executeMany(update, Array.from({ length: size }, (_, i) => [i]));
    await released;
    // The counts of the attempt that went through, once each.
    assert.deepStrictEqual([rowCount, counts.length, new Set(counts).size], [size, size, 1], `size ${size}`);
    const n = await values();
    // 11, not 10: the batch saw the holder's commit, so it ran again after it (the server does not wait).
    assert.strictEqual(n[1], 11, `size ${size}`);
    assert.strictEqual(n.filter((v) => v === 10).length, size - 1, `size ${size}`);
    assert.strictEqual(conn._txStatus, 'I');
  }
  // Inside the caller's transaction the conflict is the caller's to retry, with the whole transaction.
  await fresh(3);
  const inTransaction = await holdRow(server, 1, 30);
  await assert.rejects(() => conn.transaction((tx) => tx.executeMany(update, [[0], [1], [2]])), { code: '40001' });
  await inTransaction.released;
  assert.deepStrictEqual(await values(), [0, 1, 0]);
  // The retries are bounded: a row held for longer than they last fails the call, with nothing applied.
  await fresh(3);
  const long = await holdRow(server, 1, 3000);
  const started = Date.now();
  await assert.rejects(() => conn.executeMany(update, [[0], [1], [2]]), { code: '40001' });
  assert.ok(Date.now() - started < 2500, 'gave up before the holder committed');
  assert.strictEqual(conn._txStatus, 'I');
  assert.deepStrictEqual(await values(), [0, 0, 0]);
  await long.released;
  // Any other error is not run again: the batch went out once.
  let batches = 0;
  const send = conn._send.bind(conn);
  conn._send = (frame) => {
    if (frame.includes('BEGIN')) batches += 1;
    return send(frame);
  };
  await assert.rejects(() => conn.executeMany('INSERT INTO node_hot VALUES ($1, 0)', [[5], [0]]), { code: '23505' });
  conn._send = send;
  assert.strictEqual(batches, 1);
  await conn.close();
});

test('transaction() commits, rolls back and takes options', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  await conn.query('CREATE TABLE node_txn (id INT NOT NULL)');
  const count = async () => (await conn.query('SELECT count(*) FROM node_txn')).rows[0][0];
  const result = await conn.transaction(async (tx) => {
    await tx.query('INSERT INTO node_txn VALUES (1)');
    return 'done';
  });
  assert.deepStrictEqual([result, await count()], ['done', 1]);
  await assert.rejects(() => conn.transaction(async (tx) => {
    await tx.query('INSERT INTO node_txn VALUES (2)');
    throw new Error('stop');
  }), /stop/);
  assert.strictEqual(await count(), 1);
  // A failure the work swallows must not look committed.
  await assert.rejects(() => conn.transaction(async (tx) => {
    await tx.query('INSERT INTO node_txn VALUES (3)');
    await tx.query('SELECT nope').catch(() => {});
  }), { code: '25P02' });
  assert.strictEqual(await count(), 1);

  const level = await conn.transaction(
    (tx) => tx.query('SHOW transaction_isolation'), { isolation: 'serializable', readOnly: true }
  );
  assert.deepStrictEqual(level.rows, [['serializable']]);
  await assert.rejects(() => conn.transaction((tx) => tx.query('INSERT INTO node_txn VALUES (4)'), { readOnly: true }),
    { code: '25006' });
  await assert.rejects(() => conn.transaction(async () => {}, { isolation: 'x; DROP TABLE node_txn' }), TypeError);
  await assert.rejects(() => conn.transaction((tx) => tx.transaction(async () => {})), /already open/);
  assert.strictEqual(await count(), 1);
  await conn.close();

  const pool = new Pool({ port: server.port, user: 'u', maxSize: 2 });
  await pool.transaction((tx) => tx.query('INSERT INTO node_txn VALUES (9)'));
  assert.deepStrictEqual((await pool.query('SELECT max(id) FROM node_txn')).rows, [[9]]);
  await pool.close();
});

test('copy from and to streams', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  await conn.query('CREATE TABLE node_copy_s (id INT NOT NULL, t TEXT)');
  async function* lines() {
    for (let i = 0; i < 20000; i += 1) yield `${i}\t${'x'.repeat(50)}\n`;
  }
  assert.strictEqual(await conn.copyIn('COPY node_copy_s FROM STDIN', Readable.from(lines())), 20000);
  let bytes = 0;
  const sink = new Writable({
    write(chunk, _enc, done) {
      bytes += chunk.length;
      setImmediate(done);
    },
  });
  const out = await conn.copyOut('COPY node_copy_s TO STDOUT', sink);
  assert.deepStrictEqual([out.rowCount, out.data], [20000, null]);
  assert.strictEqual(bytes, (await conn.copyOut('COPY node_copy_s TO STDOUT')).data.length);

  // A source or destination that fails rejects, loads nothing and leaves the connection usable.
  async function* broken() {
    yield '99999\tx\n';
    throw new Error('disk gone');
  }
  await assert.rejects(() => within(8000, conn.copyIn('COPY node_copy_s FROM STDIN', broken())), /disk gone/);
  const full = new Writable({ write(_chunk, _enc, done) { done(new Error('disk full')); } });
  await assert.rejects(() => within(8000, conn.copyOut('COPY node_copy_s TO STDOUT', full)), /disk full/);
  await assert.rejects(() => within(8000, conn.copyIn('COPY node_copy_s FROM STDIN', ['not a number\tx\n'])), NusaError);
  assert.deepStrictEqual((await conn.query('SELECT count(*) FROM node_copy_s')).rows, [[20000]]);
  await conn.close();
});

test('a value larger than one network read', async (server) => {
  const conn = await connect({ port: server.port, user: 'u' });
  const text = 'é'.repeat(3 * 1024 * 1024);
  const res = await within(20000, conn.query('SELECT $1 || \'!\' AS v', [text]));
  assert.strictEqual(res.rows[0][0], `${text}!`);
  await conn.close();
});

test('connection URL', async (server) => {
  const conn = await connect(`nusadb://u:p%40ss@127.0.0.1:${server.port}/nusadb?connectTimeout=5000&rowMode=object`);
  assert.deepStrictEqual((await conn.query('SELECT current_user AS who')).rows, [{ who: 'u' }]);
  await conn.close();
  const named = await connect({ url: `nusadb://other@127.0.0.1:1/nusadb`, port: server.port, user: 'u' });
  assert.deepStrictEqual((await named.query('SELECT current_user')).rows, [['u']]);
  await named.close();
  const pool = new Pool({ url: `nusadb://u@127.0.0.1:${server.port}/nusadb`, maxSize: 1 });
  assert.deepStrictEqual((await pool.query('SELECT 1')).rows, [[1]]);
  await pool.close();
  for (const url of ['http://u@h/d', 'nusadb://h/d?connecttimeout=1', 'nusadb://h/d?tls=maybe', 'not a url:secret']) {
    await assert.rejects(() => connect(url), (err) => err instanceof TypeError && !/secret/.test(err.message));
  }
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

async function runTls() {
  const server = await startServer({ user: 'alice', password: 'secret', tls: true });
  let failures = 0;
  try {
    const options = { port: server.port, user: 'alice', password: 'secret' };
    const conn = await connect({ ...options, tls: server.tls });
    assert.strictEqual(conn._socket.encrypted, true);
    assert.deepStrictEqual((await conn.query('SELECT 1')).rows, [[1]]);
    await checkCancel(conn);
    await conn.close();
    // The certificate is checked unless the caller says not to.
    await assert.rejects(() => connect({ ...options, tls: {} }), /self-signed|self signed/);
    const url = `nusadb://alice:secret@127.0.0.1:${server.port}/nusadb`;
    await (await connect(`${url}?tls=skip-verify`)).close();
    await assert.rejects(() => within(8000, connect(`${url}?tls=true`)));
    console.log('ok   - tls: verified connection, cancel over TLS, untrusted certificate refused');
  } catch (err) {
    failures += 1;
    console.error(`FAIL - tls\n      ${err && err.stack ? err.stack : err}`);
  }
  server.stop();
  return failures;
}

(async () => {
  const failures = (await runTrust()) + (await runScram()) + (await runTls());
  if (failures > 0) {
    console.error(`\n${failures} test(s) failed`);
    process.exit(1);
  }
  console.log('\nall tests passed');
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
