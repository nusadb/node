# nusadb-orm — a native ORM / query builder for NusaDB

A small, **native** ORM for Node, built on the [`nusadb`](../README.md) driver. It speaks NusaDB's
own SQL (bare table names, `$n` parameters, a constant `LIMIT`, `RETURNING`, double-quoted
identifiers) and decodes results into typed JS values using the protocol 1.1 per-column type
metadata (`columnTypes`) the driver returns. No third-party database dialect or identity is
involved — this is NusaDB's own data-access layer.

## Usage

```js
const { Orm } = require('nusadb-orm');

const orm = await Orm.connect({ host: '127.0.0.1', port: 5678, user: 'nusa-root', database: 'nusadb' });

// A model maps a table; the type map is an optional decode fallback.
const Account = orm.model('account', { id: 'int', name: 'text', balance: 'int', active: 'bool' });

// Create — returns the inserted row, typed (numbers/booleans, not strings).
const a = await Account.insert({ id: 1, name: 'alice', balance: 100, active: true });

// Read — `all()` / `first()` / `count()`; values decoded by the server's column types.
const one = await Account.select().where({ id: 1 }).first();
const top = await Account.select().orderBy('balance', 'desc').limit(1).all();

// where operators: comparison (gt/gte/lt/lte/ne), in/notIn, like/ilike, between, isNull
// (plain value = equality); `$or`/`$and` group keys nest.
const rich = await Account.select()
  .where({ balance: { gt: 100, between: [50, 500] }, name: { ilike: 'a%' }, id: { notIn: [9] } })
  .all();
const either = await Account.select()
  .where({ $or: [{ active: true }, { balance: { gte: 100 } }] })
  .all();
const total = await Account.select().where({ active: true }).count();

// Several where() calls all have to hold (AND); an empty `$or` or `in` matches nothing.
const mine = await Account.select().where({ active: true }).where({ balance: { gt: 100 } }).all();

// Pagination (constant LIMIT/OFFSET, inlined for the server), DISTINCT, and aggregates.
const page = await Account.select().orderBy('id').limit(10).offset(20).all();
const cities = await Account.select().distinct().columns('name').all();
const totalBalance = await Account.select().sum('balance'); // also: avg / min / max (see below)
const richest = await Account.select().max('balance');

// GROUP BY + HAVING with a raw aggregate projection.
const perFlag = await Account.select()
  .selectRaw('active', 'count(*) AS n')
  .groupBy('active')
  .having('count(*) >= ?', [2])
  .all();

// Set operations (UNION / UNION ALL / INTERSECT / EXCEPT); orderBy/limit apply to the whole.
// INTERSECT binds tighter, as in SQL: for the rows a union shares with `c`, write c.intersect(a.union(b)).
const combined = await Account.select()
  .columns('id')
  .where({ id: 1 })
  .union(Account.select().columns('id').where({ id: 2 }))
  .orderBy('id')
  .all();

// Ad-hoc joins (raw ON fragment), with a table name or a model. `'table.column'` names a column of
// either table, and an object renames one. For declared relationships prefer `.include()` (N+1-free).
const owners = await Account.select()
  .columns('account.name', { pet: 'pet.name' })
  .join('pet', '"pet"."owner_id" = "account"."id"')
  .where({ 'pet.id': { gt: 5 } })
  .all();

// Many rows at once, all of them or none; a column left out of a row gets its default.
await Account.insertMany([{ id: 4, name: 'dan', active: true }, { id: 5, name: 'eve', active: false }]);

// Insert, or update the row that has the same primary key.
await Account.upsert({ id: 1, name: 'alice', balance: 120, active: true });
// By another unique key, overwriting only these columns; `update: []` leaves a stored row as it is.
await Account.upsertMany(rows, { on: ['shop', 'sku'], update: ['qty'] });

// Update / delete — `where()` then await.
await Account.update({ balance: 250 }).where({ id: 1 });
await Account.delete().where({ id: 2 });

// Without a condition both are refused; every row has to be asked for.
await Account.update({ active: true }).all();

// Transaction — COMMIT on success, ROLLBACK if the callback throws.
await orm.transaction(async (tx) => {
  await tx.model('account').insert({ id: 10, name: 'dave', balance: 5, active: true });
});

await orm.close();
```

`orm.raw(sql, params)` is an escape hatch returning the underlying driver result.

`count()` and the aggregates cover the rows of the query, including its `distinct`, `groupBy` and set
operations, but not its `limit`/`offset`, so one builder gives both a page and its total. `sum()` is a
number when a number holds it exactly; otherwise it is a BigInt for a whole sum and the decimal text
(such as `'12345678901234567890.12'`) for any other. `avg()` is the nearest number.

### Connection pool

`Orm.connect()` opens one connection. An application that serves several requests at once takes a pool,
whose statements and transactions each get a connection of their own, up to `maxSize` (10 by default):

```js
const orm = Orm.pool({ host: '127.0.0.1', port: 5678, user: 'app', database: 'nusadb', maxSize: 20 });
```

The models and all else work the same. `orm.conn` exists only inside a transaction, as `tx.conn`.
Session state such as `SET` does not carry over from one statement to the next, outside a transaction.

### Transactions

```js
await orm.transaction(work, { isolation: 'serializable', readOnly: true });
```

`isolation` is `'read uncommitted'`, `'read committed'`, `'repeatable read'` or `'serializable'`. From
`'repeatable read'` on, a transaction may fail with the code `40001` when it conflicts with another one;
run it again then.

- What `work` runs through `orm` or a model belongs to the transaction, as does what it runs through `tx`.
- A transaction started inside another one is a savepoint of it. It can fail on its own, and is undone
  together with the outer one, whose options hold for it.
- Without a pool, a transaction or statement from elsewhere in the program waits until the open
  transaction has ended, so it neither joins it nor is lost with it. Do not wait inside a transaction
  for such a statement.
- Statements sent through `orm.conn` directly are not part of this, and neither is a `BEGIN` of your
  own; use `orm.transaction()`.

### Row locks

```js
await orm.transaction(async (tx) => {
  // Take the next job that no other worker has taken.
  const job = await Job.select().where({ state: 'new' }).orderBy('id').forUpdate({ skipLocked: true }).first();
  if (job) await Job.update({ state: 'running' }).where({ id: job.id });
});
```

`forUpdate()` and `forShare()` lock the selected rows until the transaction ends, so they need one. They do
not wait: when another transaction has locked a row, the query fails with the code `40001` and the
transaction has to be run again. `{ noWait: true }` gives the code `55P03` instead, and
`{ skipLocked: true }` leaves the row out. They work on a query of one table, without a join, grouping
or set operation.

### Large results

```js
for await (const row of Account.select().orderBy('id').stream({ batchSize: 500 })) {
  // rows are fetched 500 at a time
}
```

The connection of a stream runs nothing else until the loop ends; a statement sent to it meanwhile is
refused. With a pool, a stream outside a transaction has a connection of its own, and the loop may run
other statements. `stream()` does not load relations.

### Timeouts and cancelling

```js
await Account.select().options({ timeout: 2000 }).all();            // rejects with the code ETIMEDOUT
await Account.update({ active: false }).where({ id: 1 }).options({ signal });
await orm.raw(sql, params, { timeout: 2000, signal });
```

Past the limit, or when the `AbortSignal` is aborted, the statement is cancelled on the server. The
timeout counts for each statement from when it starts, not while it waits for a connection. A stream
takes a signal, but no timeout.

## Relations

Declare `belongsTo` / `hasMany` / `hasOne` / `belongsToMany` on a model, then load related rows eagerly with
`.include(...)` or lazily with `model.loadRelated(rows, name)`. Either way each relation is fetched
with **one batched query** (`WHERE key IN (...)`; two for `belongsToMany`), so loading is N+1-free regardless of how many
parent rows you have.

```js
const User = orm.model('app_user', { id: 'int', name: 'text' });
const Order = orm.model('app_order', { id: 'int', user_id: 'int', total: 'int' });

User.hasMany('orders', Order, { foreignKey: 'user_id' });   // localKey defaults to 'id'
User.hasOne('profile', Profile, { foreignKey: 'user_id' });
Order.belongsTo('user', User, { foreignKey: 'user_id' });

// Many to many, through a table (or model) that links the two: user_role (user_id, role_id).
User.belongsToMany('roles', Role, { through: 'user_role', foreignKey: 'user_id', otherKey: 'role_id' });

// Eager: orders/profile nested onto each user.
const users = await User.select().include('orders', 'profile').orderBy('id').all();
users[0].orders;   // [{ id, user_id, total }, ...] — typed
users[0].profile;  // one row or null (hasOne)

// belongsTo from the other side.
const orders = await Order.select().include('user').all();
orders[0].user;    // the parent user, or null

// Lazy: load onto rows you already have (single row or array).
const bob = await User.select().where({ id: 2 }).first();
await User.loadRelated(bob, 'orders');   // bob.orders now populated
```

A `hasMany` or `belongsToMany` value is an array; `hasOne` / `belongsTo` is a single row or `null`. Relations are
loaded with separate batched queries rather than a `JOIN`, which avoids duplicate-column collisions
(`SELECT *` across tables) and cartesian blow-up from multiple `hasMany` includes.

## Typed results

Each returned row is a plain object whose values are decoded from the server's column types:
`FLOAT` → JS number, `BOOL` → boolean, `DATE` and `TIMESTAMP` → `Date`, `JSON` → the parsed value;
`TEXT`, `NUMERIC`, `UUID` and others → their text. The model's `{ name: type }` map is a fallback
used only when the server does not report a column's type.

A `BIGINT` (model type `'bigint'`) holds 64 bits, an `INT` 32: a value within JS's safe-integer range (±2⁵³) decodes to a **number**, and a larger
value decodes to a **BigInt** so no precision is lost. Typical ids and counters stay plain numbers;
only genuinely 64-bit values become BigInt.

## Schema (DDL)

A model can create and drop its own table. A column is a type such as `'int'`, or an object:

| Key | Meaning |
|---|---|
| `type` | The column type, such as `'text'` or `'numeric(10,2)'` |
| `notNull`, `primaryKey` | Both make it `NOT NULL`; the primary-key columns form one `PRIMARY KEY (...)` |
| `identity` | The server numbers the rows: `true` (or `'always'`), or `'by default'` to allow explicit values |
| `default` | A value, or an expression such as `sql('now()')` |
| `unique`, `index` | A unique constraint, or an index, on this column |
| `references` | A foreign key: a model or table name, or `{ table, column, onDelete, onUpdate }` (`column` is `'id'` by default) |

```js
const Account = orm.model('account', {
  id: { type: 'int', primaryKey: true },
  name: { type: 'text', notNull: true },
  balance: 'int',
});
await Account.createTable();              // or { ifNotExists: true }
await Account.dropTable({ ifExists: true });

const { sql } = require('nusadb-orm');
const Order = orm.model(
  'customer_order',
  {
    id: { type: 'bigint', primaryKey: true, identity: true },
    account_id: { type: 'int', notNull: true, references: { table: Account, onDelete: 'cascade' }, index: true },
    number: { type: 'int', notNull: true },
    state: { type: 'text', notNull: true, default: 'new' },
    created: { type: 'timestamp', default: sql('now()') },
  },
  {
    schema: 'shop',                                  // the table is shop.customer_order
    unique: [['account_id', 'number']],              // constraints over several columns
    indexes: [{ columns: ['state', 'created'] }],    // also: unique, name
  }
);
```

`createTable()` creates the indexes too, all or nothing. It does not create the schema; run
`CREATE SCHEMA` first. The text given to `sql()` is used as it is, so never build it from user input.
An index is named after the schema, table and columns unless it has a `name`; index names are unique in
the whole database. A foreign key over several columns needs a migration with `raw()`.

## Migrations

Versioned schema migrations with up/down and a runner. A migration is `{ version, up, down }`;
applied versions are recorded in a bookkeeping table (default `schema_migrations`) so `migrate()` is
idempotent. Migrations run in ascending `version` order — use a sortable, **non-purely-numeric**
identifier such as `'0001_create_users'`.

```js
const { Orm, Migrator } = require('nusadb-orm');

const migrations = [
  {
    version: '0001_create_users',
    async up(m)   { await m.raw('CREATE TABLE users (id INT NOT NULL, name TEXT NOT NULL, PRIMARY KEY (id))'); },
    async down(m) { await m.raw('DROP TABLE users'); },
  },
  {
    version: '0002_seed_admin',
    async up(m)   { await m.raw('INSERT INTO users (id, name) VALUES ($1, $2)', [1, 'admin']); },
    async down(m) { await m.raw('DELETE FROM users WHERE id = $1', [1]); },
  },
];

const migrator = new Migrator(orm, migrations);   // or { table: 'my_migrations' }
await migrator.migrate();        // apply all pending → ['0001_create_users', '0002_seed_admin']
await migrator.status();         // [{ version, applied }, ...]
await migrator.rollback();       // roll back the last applied (or rollback(n) for the last n)
```

Each `up`/`down` runs inside a transaction (it receives a transactional ORM), so a migration that
throws partway is rolled back as a unit. The bookkeeping table must not use the reserved `nusadb_`
prefix; the version is written as a quoted string literal so all-digit identifiers keep their exact
text (a bound parameter would be type-inferred as an integer).

### Schema auto-diff

A model can compare its declared columns against the live table (via `information_schema`) and
generate the **additive** statements to bring the table in line — useful for authoring a migration
or syncing a dev database:

```js
const Users = orm.model('app_user', {
  id: { type: 'int', primaryKey: true },
  name: { type: 'text', notNull: true },
  email: 'text',           // newly added to the model
});

const diff = await Users.diffSchema();
// { exists, missing: [{ name: 'email', spec }], extra: [], mismatched: [], mismatchedNotNull: [], missingIndexes: [] }

const plan = await Users.migrationPlan();
// { statements: ['ALTER TABLE "app_user" ADD COLUMN "email" TEXT'], diff, relaxedNotNull: [], unsupported: [] }

await Users.syncSchema();  // applies the plan (CREATE TABLE if absent, else ADD COLUMN per missing)
```

Only **additive** changes are generated: a `CREATE TABLE` when the table is absent, or an
`ADD COLUMN` per missing column, and a `CREATE INDEX` per missing index. Dropped columns (`diff.extra`), type changes (`diff.mismatched`)
and columns that are `NOT NULL` on one side only (`diff.mismatchedNotNull`) are **reported, never
applied** — they can lose data or fail on stored rows, so they are left for a human to handle. A
missing `NOT NULL` column without a default is added nullable on an existing table (a `NOT NULL` add
would fail on a populated table) and named in `relaxedNotNull` for a deliberate backfill, after which
`ALTER TABLE ... ALTER COLUMN ... SET NOT NULL` completes it. A missing identity column cannot be added to
an existing table and is named in `unsupported`. The other constraints and the defaults of columns that
exist are not compared.

## Scope

`model()`, `select()` (`where` with comparison/`in`/`notIn`/`like`/`ilike`/`between`/`isNull` operators
and `$or`/`$and` groups, `columns`/`selectRaw`, `distinct`, `join`/`leftJoin`/`rightJoin`/`fullJoin`/
`crossJoin`, `groupBy`/`having`, `orderBy`, `limit`/`offset`, set ops `union`/`unionAll`/`intersect`/
`except`, `all`, `first`, `count`, `sum`/`avg`/`min`/`max`), `insert()`, `insertMany()`, `upsert()`,
`upsertMany()`, `update()` and
`delete()` with `where()` or `all()`, `createTable()` /
`dropTable()`, `transaction()`, `raw()`, row locks
(`forUpdate`/`forShare`), `stream()`, timeouts and cancelling (`options()`), relations
(`belongsTo`/`hasMany`/`hasOne`/`belongsToMany` with eager
`.include()` / lazy `loadRelated()`), `Migrator` (versioned `migrate`/`rollback`/`status`), schema
auto-diff (`diffSchema`/`migrationPlan`/`syncSchema`), a connection pool (`Orm.pool()`), and generic
TypeScript declarations.

Non-additive schema changes (column drops / type changes) are deliberately left to hand-written
migrations.

## TypeScript

The package ships type declarations (`index.d.ts`). Models are generic over a row shape, so reads,
writes, and `where` clauses are typed:

```ts
import { Orm, Migrator } from 'nusadb-orm';

interface User { id: number; name: string; active: boolean }

const orm = await Orm.connect({ host: '127.0.0.1', port: 5678, user: 'app', database: 'nusadb' });
const Users = orm.model<User>('app_user');

const rows: User[] = await Users.select().where({ active: true }).all();
const one: User | null = await Users.select().where({ id: 1 }).first();
const created: User | null = await Users.insert({ id: 1, name: 'alice', active: true });
```

`where` keys are checked against the row's columns and accept either a value (equality) or an
operator object (`{ gt }`, `{ in }`, `{ like }`, …). The declarations are runtime-free — they add
no behavior. A type-level test lives in `types-test.ts`; `npm run typecheck` compiles it with `tsc`
(eagerly-loaded relations attach as `unknown`-typed members, since the row shape does not name them).

## Build & test

```bash
cargo build -p nusadb-server          # the test boots a real server
node drivers/node/orm/test.js
```

`test.js` boots a real `nusadb-server` and exercises insert, typed select/first, an ordered select
with limit, update, delete, a committed + rolled-back transaction, where-operators/count/DDL,
relations (eager `include` + lazy `loadRelated` for `belongsTo`/`hasMany`/`hasOne`), bulk inserts and upserts,
schemas, isolation levels, a connection pool, row locks, streaming, cancelling, migrations
(`migrate`/`rollback`/idempotent/`status`), and schema auto-diff (`diffSchema`/`syncSchema`).

## Changes

See the [changelog](https://github.com/nusadb/node/blob/master/CHANGELOG.md).

## License

Apache-2.0.
