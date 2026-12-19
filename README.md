# nusadb — Node.js / TypeScript driver for NusaDB

A zero-dependency Node.js driver (with first-class TypeScript typings) that speaks
the [Nusa Wire Protocol](https://github.com/nusadb/nusadb/blob/master/docs/wire-protocol.md) (`PROTOCOL_VERSION 1.4`)
directly over a socket. SCRAM-SHA-256 uses Node's built-in `crypto`.

## Install

```bash
npm install nusadb
```

Requires Node 16+.

## Usage

```js
const { connect } = require('nusadb');

(async () => {
  const conn = await connect({ host: '127.0.0.1', port: 5678, user: 'nusa-root', database: 'nusadb' });

  await conn.query('CREATE TABLE t (id INT NOT NULL, name TEXT)');
  await conn.query('INSERT INTO t VALUES ($1, $2)', [1, 'alice']);

  const res = await conn.query('SELECT id, name FROM t WHERE id = $1', [1]);
  console.log(res.rows);        // [[1, 'alice']]  (INT -> number, TEXT -> string)
  console.log(res.columns);     // ['id', 'name']
  console.log(res.columnTypes); // ['INT', 'TEXT']  (protocol 1.1 typed metadata)

  await conn.close();
})();
```

### Connection options

`connect()` and `Pool` take an object, a URL, or an object with a `url` whose other fields win:

```js
await connect('nusadb://user:password@127.0.0.1:5678/nusadb?connectTimeout=5000');
await connect({ url: process.env.DATABASE_URL, rowMode: 'object' });
```

| Option | Default | Meaning |
| --- | --- | --- |
| `host`, `port`, `user`, `password`, `database` | `127.0.0.1`, `5678`, ... | where and as whom |
| `tls` | none | options for `tls.connect`; in a URL `true`, `false` or `skip-verify` (encrypts without checking the certificate, for development) |
| `autocommit` | `true` | see [Transactions](#transactions) |
| `connectTimeout` | `0` | milliseconds to connect and authenticate; past it `ETIMEDOUT` |
| `queryTimeout` | `0` | milliseconds a statement may run; past it, it is cancelled and rejects with `ETIMEDOUT` |
| `rowMode` | `'array'` | `'object'` returns rows keyed by column name |
| `onNotice` | none | called with each notice the server sends |

A URL takes `tls`, `autocommit`, `connectTimeout`, `queryTimeout` and `rowMode` as parameters and refuses
any other. A timeout of `0` sets no limit.

### Rows as objects

```js
const { rows } = await conn.query('SELECT id, name FROM t', null, { rowMode: 'object' });
rows[0].name; // 'alice'
```

Of two columns with the same name the last is kept, so give them aliases.

### Column types

`query()` returns `columnTypes`
alongside `columns` — a canonical type name per column (`'INT'`, `'TEXT'`,
`'BOOL'`, `'TIMESTAMP'`, `'NUMERIC'`, …; see `wire-protocol.md` §9.2). Against a
1.0 server (which has no typed metadata) every entry is `null`.

`query()` decodes each cell to its natural JS type by that tag, following mainstream Node SQL driver
conventions:

| NusaDB type | JS type |
| --- | --- |
| `BOOL` | `boolean` |
| `INT` | `number` (a 64-bit value beyond `Number.MAX_SAFE_INTEGER` becomes a `BigInt`, lossless) |
| `FLOAT` | `number` |
| `DATE` / `TIMESTAMP` / `TIMESTAMPTZ` | `Date` |
| `JSON` | parsed object |
| `ARRAY` | `Array`, its elements decoded by their own type |
| `BYTEA` | `Buffer` (and a `Buffer` parameter binds as the `\x<hex>` form the server coerces into BYTEA) |
| `NUMERIC` / `UUID` / `TIME` / `TIMETZ` / `INTERVAL` / `TEXT` | `string` (no lossless native JS type) |

A value that does not parse as its tag falls back to the raw string, so an unexpected wire form
never throws mid-decode. Against a 1.0 (untyped) server every column stays a string.

`fields` tells more about each column: `name`, `type`, `elementType` (of an array), `precision` and
`scale` (of a `NUMERIC`), `length`, `nullable`, `identity` and `source` (the schema, table and column it
reads). What the server does not tell is `null`.

TypeScript typings ship in `src/index.d.ts`:

```ts
import { connect, QueryResult } from 'nusadb';
const conn = await connect({ port: 5678, user: 'nusa-root', database: 'nusadb' });
const res: QueryResult = await conn.query('SELECT 1');
```

### Parameters

Placeholders are positional **`$1`, `$2`, …**. Pass values as the second argument;
`null` is SQL `NULL`. Values are sent in the wire text format:

| JS value | Bound as |
| --- | --- |
| `string`, `number`, `bigint`, `boolean` | the value; text such as `'00123'` stays text for a `TEXT` column |
| `Date` | an instant; for a `TIMESTAMP` or `DATE`, which have no zone, its local time |
| `Array` | a SQL array, or JSON where the parameter is `JSON` |
| `Buffer`, `Uint8Array` | `BYTEA` |
| plain object | JSON |

A text that looks like a number or a boolean, a `Date` and an array need the parameter's type. The
driver asks the server for it, which costs `query()` one more round trip for such values; a prepared
statement asks once.

### Concurrent statements

A connection runs one statement at a time. Calls made without waiting, as in `Promise.all`, are
queued and each gets its own result. Use a pool to run statements in parallel.

### Several statements in one query

For `conn.query('SELECT 1; SELECT 2')` the result is the last statement's, and `results` holds the
result of every statement. Parameters work with a single statement only.

### Prepared statements

```js
const stmt = await conn.prepare('INSERT INTO t VALUES ($1, $2)');
await stmt.execute([1, 'a']);
await stmt.execute([2, 'b']);
await stmt.close(); // frees it on the server
```

### Large results

`stream()` fetches the rows in batches, so the driver never holds the whole result:

```js
for await (const row of conn.stream('SELECT * FROM big', [], { batchSize: 500 })) {
  // ...
}
```

The connection runs nothing else until the loop ends; leaving it early with `break` is fine. Another
statement called on it meanwhile rejects, so use a second connection inside the loop. `queryTimeout`
does not apply to a stream.

### Cancelling a statement

```js
await conn.query(sql, params, { timeout: 2000 });                // rejects with ETIMEDOUT
await conn.query(sql, params, { signal: abortController.signal }); // rejects when aborted
await conn.cancel();                                             // the running one rejects with 57014
```

The server stops the statement, and the connection stays usable. Inside a transaction a cancelled
statement fails the transaction, as any error does. When the server does not react within five
seconds, the connection is closed.

### Batch (bulk insert/update)

`conn.executeMany(sql, paramSets)` runs one statement once per parameter set, reusing a single
prepared statement. It returns `{ rowCount, counts }` (`counts[i]` is the i-th set's affected-row
count). The sets are sent in batches without waiting for each answer. The first set that fails
rejects, and the ones after it do not run.

In autocommit mode, outside a transaction, the call is one transaction: when it rejects, none of its
sets is applied, the ones before the failing set included. This holds on every server version and
costs no extra round trip. Inside a transaction (`transaction()`, or `autocommit: false`) the call is
part of that transaction, and a failing set fails it, as any failed statement does. To keep every set
that succeeds, run `query()` once per set instead.

When that transaction of its own loses a write conflict or a deadlock (code `40001` or `40P01`), the
call runs every set again from the first, as the server does for a single statement in autocommit
mode: up to 50 more attempts, each after a short random pause (below 0.4 ms before the first retry, doubling, at
most 5 ms). `counts` are those of the attempt that went through. Any other error, a broken
connection, or a call inside your transaction is not retried; there the conflict is yours to retry,
with the whole transaction. The sets are read once into an array before the first attempt, so any
iterable can be retried.

```js
const { rowCount } = await conn.executeMany('INSERT INTO t VALUES ($1, $2)', [
  [1, 'a'],
  [2, 'b'],
  [3, 'c'],
]);
```

### Bulk load / export (`COPY`)

For high-throughput load/export, `copyIn` / `copyOut` drive the `COPY` sub-protocol — one round-trip
for the whole dataset. Move bytes in the server's text format (tab-delimited fields, `\N` for SQL
`NULL`, one row per line); you write the `COPY` statement with any `WITH (...)` options.

```js
// Bulk load from a Buffer or string.
const loaded = await conn.copyIn('COPY t (id, name) FROM STDIN', '1\talice\n2\t\\N\n');

// Bulk export: resolves to { rowCount, data } (data is a Buffer).
const { rowCount, data } = await conn.copyOut('COPY t TO STDOUT');

// Large loads and exports: from and to streams, at the pace of the slower side.
await conn.copyIn('COPY t FROM STDIN', fs.createReadStream('t.tsv'));
await conn.copyOut('COPY t TO STDOUT', fs.createWriteStream('t.tsv')); // left open: end it yourself
```

A `COPY` the server refuses (bad SQL, an RLS-protected table) rejects; the connection stays usable.

### Pool

```js
const { Pool } = require('nusadb');
const pool = new Pool({ maxSize: 10, port: 5678, user: 'nusa-root', database: 'nusadb' });
await pool.withConnection((c) => c.query('SELECT 1'));
await pool.query('SELECT 1');                 // the same, for one statement
await pool.transaction(async (tx) => { /* ... */ });
```

A released connection is cleared before the next user gets it: an open transaction is rolled back,
and `SET` values and `LISTEN` subscriptions are dropped. A connection that was lost is replaced.

### Notices

What the server has to say besides a result, such as a procedure's `RAISE NOTICE`, arrives as
`{ severity, code, message }`:

```js
conn.on('notice', (notice) => console.log(notice.severity, notice.message));
```

A pool removes the listeners of a released connection; give it `onNotice` to hear them all. A
connection also emits `close` with the reason when it ends.

### Authentication & TLS

Pass `password` for a server started with `--auth-user`; the driver runs
SCRAM-SHA-256 and verifies the server signature (mutual auth). Pass `tls` (options
forwarded to `tls.connect`) for an implicit TLS 1.3 connection.

## Transactions

`transaction()` commits when the work resolves and rolls back when it rejects:

```js
await conn.transaction(async (tx) => {
  await tx.query('UPDATE account SET balance = balance - 10 WHERE id = 1');
  await tx.query('UPDATE account SET balance = balance + 10 WHERE id = 2');
}, { isolation: 'serializable' }); // also: readOnly: true
```

Every statement called on the connection meanwhile belongs to the transaction, so concurrent work
needs `pool.transaction()`.

By default the connection is in **autocommit** mode: the server runs each statement
on its own implicit transaction. Pass `autocommit: false` for the standard
transactional model — the driver sends `BEGIN` lazily before the first statement,
and `commit()` / `rollback()` end the transaction:

```js
const conn = await connect({ port, user: 'u', database: 'nusadb', autocommit: false });
await conn.query("INSERT INTO t VALUES (1, 'alice')");
await conn.rollback();   // the insert is discarded
await conn.query("INSERT INTO t VALUES (2, 'bob')");
await conn.commit();     // this one persists
```

When a statement of the transaction has failed, the server rolls the transaction back on `COMMIT`, so
`commit()` rejects with the code `25P02`.

Inside a transaction, `savepoint(name)` marks a point you can later undo to with
`rollbackToSavepoint(name)` (the transaction stays open) or forget with `releaseSavepoint(name)`:

```js
await conn.query("INSERT INTO t VALUES (1, 'alice')");
await conn.savepoint('sp1');
await conn.query("INSERT INTO t VALUES (2, 'bob')");
await conn.rollbackToSavepoint('sp1'); // undoes (2), keeps (1); the transaction continues
await conn.commit();
```

## Notifications (LISTEN/NOTIFY)

`listen(channel)` subscribes the connection; a `notify(channel, payload)` from any connection on the
same database is then delivered asynchronously. Collect delivered notifications with `poll(timeoutMs)`
(`0` polls without blocking, `null` blocks) or drain the ones buffered during other queries with
`notifications()`:

```js
await conn.listen('orders');
// ... elsewhere: await other.notify('orders', '42');
const note = await conn.poll(5000); // -> { pid, channel, payload }, or null on timeout
console.log(note.channel, note.payload);
await conn.unlisten('orders');
```

Or listen for the event, which then takes the place of `poll()` and `notifications()`:

```js
conn.on('notification', ({ channel, payload }) => { /* ... */ });
```

## Tests

```bash
NUSADB_TEST_IMAGE=nusadb/nusadb:latest npm test
```

The tests run against a real server: a container of `NUSADB_TEST_IMAGE` (this needs Docker), or
without it a `nusadb-server` binary from a surrounding NusaDB source tree, honouring
`CARGO_TARGET_DIR`.

## Changes

See the [changelog](https://github.com/nusadb/node/blob/master/CHANGELOG.md).

## License

Apache-2.0.
