# Changelog

`nusadb` (the driver) and `nusadb-orm` are released together, with the same version.

## 0.2.1

Upgrade the driver together with a server of 0.1.0-beta.25 or later. Without it, a failing
`executeMany()` there takes back only the sets of its own batch and keeps the batches before it.

`nusadb-orm` 0.2.1 has no code change. It is released with the driver, as every version is, and now
needs `nusadb` 0.2.1.

### Behaviour that changed

- `executeMany()` in autocommit mode, outside a transaction, runs as one transaction: when it rejects,
  none of its sets is applied. Before, the sets ahead of the failing one stayed. This holds on every
  server version, also for a value that cannot be sent, and costs no extra round trip. Inside a
  transaction nothing changes.
- That transaction of its own runs again from the first set when it loses a write conflict or a
  deadlock (`40001`, `40P01`), as the server retried each set before: up to 50 more attempts with a
  short random pause, the server's own budget for one statement. Only a call that brought its own
  transaction, on a usable connection, is retried; any other error is not. `counts` are those of the
  attempt that went through.

## 0.2.0

Upgrade from 0.1.0 is recommended: its ORM could change or lose the wrong rows, see
[Fixed in the ORM](#fixed-in-the-orm).

### Behaviour that changed

Driver:

- The elements of an array are decoded by their type: `INT[]` gives `[1, 2]`, where 0.1.0 gave `['1', '2']`.
- Several statements in one `query()` no longer mix their rows. The result is the last statement's, and
  `results` holds each one.
- `commit()` rejects with the code `25P02` when a statement of the transaction had failed. The server rolls
  such a transaction back, which 0.1.0 reported as success.
- A connection that goes back to the pool is cleared: an open transaction is rolled back, and `SET` values
  and `LISTEN` subscriptions are dropped.

ORM:

- `update()` and `delete()` without a condition are refused. Call `all()` to change every row.
- Repeated `where()` calls all have to hold; only the last one did.
- An empty `$or` matches no row; it matched every row.
- `transaction()` inside a transaction is a savepoint, so a failure in it undoes only its own work.
- `transaction()` rejects when a statement in it had failed, even if the error was caught.
- `sum()` returns a `BigInt`, or the decimal text, when a number would round.
- `count()` and the aggregates cover `distinct`, `groupBy` and set operations.
- A `bigint` column is created as `BIGINT`; it was created as `INT`, which holds 32 bits. `diffSchema()`
  reports tables created by 0.1.0 as `mismatched`.

### Fixed in the ORM

- Transactions started at the same time on one connection ran as one, so a rollback of the second could
  leave its rows stored. They now wait for each other.
- A statement from outside an open transaction joined it and was lost when it rolled back.
- An operand of a set operation keeps its own `orderBy`, `limit` and `offset`.
- `diffSchema()` no longer lists unchanged columns as changed.

### Fixed in the driver

- Statements called without waiting, as in `Promise.all`, each get their own result.
- Text such as `'007'` binds to a `TEXT` column, and a long decimal given as text is not rounded.
- `Date`, array and object parameters bind.
- The pool replaces lost connections and rejects its waiters on `close()`.

### Added to the driver

- `cancel()`, and `timeout` and `signal` for a statement; `queryTimeout` and `connectTimeout`.
- `stream()` for large results, and `copyIn()` / `copyOut()` from and to streams.
- `transaction()` on a connection and a pool, with `isolation` and `readOnly`.
- `nusadb://` URLs, rows as objects (`rowMode: 'object'`), `fields` with details of each column, notices
  and notifications as events, and `close()` on a prepared statement.
- `executeMany()` sends its sets in batches instead of waiting for each answer.

### Added to the ORM

- `Orm.pool()`, with statements and transactions on connections of their own.
- `insertMany()`, `upsert()` and `upsertMany()`.
- Column options `identity`, `default`, `unique`, `references` and `index`, constraints and indexes over
  several columns, and models in a schema.
- `belongsToMany()`, `forUpdate()` / `forShare()`, `stream()`, and `options({ timeout, signal })`.
- `transaction()` takes `isolation` and `readOnly`.
- `diffSchema()` reports missing indexes and columns that are `NOT NULL` on one side only
  (`mismatchedNotNull`); `syncSchema()` adds the missing indexes.
