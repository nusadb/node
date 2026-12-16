'use strict';

// Integration test for nusadb-orm against a real nusadb-server.
// Run: NUSADB_TEST_IMAGE=nusadb/nusadb:latest node orm/test.js  (see ../test/server.js).

const assert = require('assert');
const { AsyncResource } = require('async_hooks');
const { Orm, Migrator, sql } = require('./index');
const { startServer } = require('../test/server');

let passed = 0;
let failed = 0;
async function run(name, fn) {
  try {
    await fn();
    passed += 1;
    console.log(`ok   - ${name}`);
  } catch (err) {
    failed += 1;
    console.error(`FAIL - ${name}\n      ${err && err.stack ? err.stack : err}`);
  }
}

// Calls made through this run outside of any transaction of their caller.
const outside = new AsyncResource('test');
const callOutside = (fn) => outside.runInAsyncScope(fn);

(async () => {
  const server = await startServer();
  const orm = await Orm.connect({ port: server.port, user: 'u', database: 'nusadb' });

  // Define the model with column constraints and create the table from it (NORM-v2 DDL).
  const Account = orm.model('account', {
    id: { type: 'int', primaryKey: true },
    name: { type: 'text', notNull: true },
    balance: 'int',
    active: { type: 'bool', notNull: true },
  });
  await Account.createTable();

  await run('insert returns the typed row', async () => {
    const a = await Account.insert({ id: 1, name: 'alice', balance: 100, active: true });
    assert.strictEqual(a.id, 1);
    assert.strictEqual(a.name, 'alice');
    assert.strictEqual(a.balance, 100);
    assert.strictEqual(a.active, true);
  });

  await run('64-bit INT decodes losslessly', async () => {
    // 2^53 + 1 is not representable as a JS number; it must come back as an exact BigInt.
    const big = 9007199254740993n;
    await orm.raw('CREATE TABLE big_int (id INT NOT NULL, n BIGINT NOT NULL)');
    const Big = orm.model('big_int', { id: 'int', n: 'int' });
    await Big.insert({ id: 1, n: big });
    const row = await Big.select().where({ id: 1 }).first();
    assert.strictEqual(typeof row.n, 'bigint');
    assert.strictEqual(row.n, big);
    // A small INT stays an ergonomic plain number.
    assert.strictEqual(typeof row.id, 'number');
    assert.strictEqual(row.id, 1);
  });

  await run('select where + first (typed decode)', async () => {
    const a = await Account.select().where({ id: 1 }).first();
    assert.strictEqual(a.balance, 100); // number, not "100"
    assert.strictEqual(a.active, true); // boolean, not "true"
  });

  await run('ordered select with limit', async () => {
    await Account.insert({ id: 2, name: 'bob', balance: 50, active: false });
    await Account.insert({ id: 3, name: 'carol', balance: 75, active: true });
    const top = await Account.select().orderBy('balance', 'desc').limit(1).all();
    assert.strictEqual(top.length, 1);
    assert.strictEqual(top[0].name, 'alice');
    const all = await Account.select().orderBy('id').all();
    assert.deepStrictEqual(all.map((r) => r.id), [1, 2, 3]);
  });

  await run('limit + offset paginates', async () => {
    // ids 1,2,3 present (alice/bob/carol); page past the first row.
    const page = await Account.select().orderBy('id').limit(2).offset(1).all();
    assert.deepStrictEqual(page.map((r) => r.id), [2, 3]);
    const skipAll = await Account.select().orderBy('id').offset(3).all();
    assert.strictEqual(skipAll.length, 0);
  });

  await run('distinct collapses duplicate rows', async () => {
    const flags = await Account.select().distinct().columns('active').orderBy('active').all();
    assert.deepStrictEqual(flags.map((r) => r.active), [false, true]);
  });

  await run('aggregates: sum / avg / min / max (honour where)', async () => {
    // balances: alice 100, bob 50, carol 75.
    assert.strictEqual(await Account.select().sum('balance'), 225);
    assert.strictEqual(await Account.select().avg('balance'), 75);
    assert.strictEqual(await Account.select().min('balance'), 50);
    assert.strictEqual(await Account.select().max('balance'), 100);
    assert.strictEqual(await Account.select().where({ active: true }).sum('balance'), 175);
    assert.strictEqual(await Account.select().where({ id: { gt: 99 } }).sum('balance'), null);
  });

  await run('inner join with projected columns', async () => {
    const Pet = orm.model('pet', {
      id: { type: 'int', primaryKey: true },
      owner_id: 'int',
      name: 'text',
    });
    await Pet.createTable();
    await Pet.insert({ id: 1, owner_id: 1, name: 'rex' });
    await Pet.insert({ id: 2, owner_id: 3, name: 'whiskers' });
    await Pet.insert({ id: 3, owner_id: 99, name: 'orphan' });

    // Project unambiguous columns only (`balance` lives on account, `owner_id` on pet) — both
    // tables also share `id`/`name`, which would be ambiguous if selected unqualified.
    const joined = await Pet.select()
      .columns('owner_id', 'balance')
      .join('account', '"pet"."owner_id" = "account"."id"')
      .orderBy('balance')
      .all();
    assert.deepStrictEqual(
      joined.map((r) => [r.owner_id, r.balance]),
      [
        [3, 75],
        [1, 100],
      ]
    );

    // LEFT JOIN keeps the orphan pet (owner_id 99 has no account row).
    const left = await Pet.select()
      .columns('owner_id')
      .leftJoin('account', '"pet"."owner_id" = "account"."id"')
      .orderBy('owner_id')
      .all();
    assert.deepStrictEqual(left.map((r) => r.owner_id), [1, 3, 99]);

    await Pet.dropTable();
  });

  await run('where operators: notIn / ilike / between / $or', async () => {
    // accounts: 1 alice/100/true, 2 bob/50/false, 3 carol/75/true.
    const notIn = await Account.select().where({ id: { notIn: [2] } }).orderBy('id').all();
    assert.deepStrictEqual(notIn.map((r) => r.id), [1, 3]);
    const ilike = await Account.select().where({ name: { ilike: 'A%' } }).all();
    assert.deepStrictEqual(ilike.map((r) => r.name), ['alice']);
    const between = await Account.select()
      .where({ balance: { between: [60, 100] } })
      .orderBy('id')
      .all();
    assert.deepStrictEqual(between.map((r) => r.id), [1, 3]);
    const ored = await Account.select()
      .where({ $or: [{ id: 1 }, { name: 'carol' }] })
      .orderBy('id')
      .all();
    assert.deepStrictEqual(ored.map((r) => r.id), [1, 3]);
  });

  await run('groupBy + having with selectRaw aggregate', async () => {
    // active=true has 2 rows (alice, carol), active=false has 1 (bob).
    const groups = await Account.select()
      .selectRaw('active', 'count(*) AS n')
      .groupBy('active')
      .having('count(*) >= ?', [2])
      .all();
    assert.strictEqual(groups.length, 1);
    assert.strictEqual(groups[0].active, true);
    assert.strictEqual(groups[0].n, 2);
  });

  await run('set operations: union / except', async () => {
    const unioned = await Account.select()
      .columns('id')
      .where({ id: 1 })
      .union(Account.select().columns('id').where({ id: 2 }))
      .orderBy('id')
      .all();
    assert.deepStrictEqual(unioned.map((r) => r.id), [1, 2]);

    const excepted = await Account.select()
      .columns('id')
      .where({ id: { in: [1, 2, 3] } })
      .except(Account.select().columns('id').where({ id: 2 }))
      .orderBy('id')
      .all();
    assert.deepStrictEqual(excepted.map((r) => r.id), [1, 3]);
  });

  await run('update', async () => {
    await Account.update({ balance: 250 }).where({ id: 1 });
    const a = await Account.select().where({ id: 1 }).first();
    assert.strictEqual(a.balance, 250);
  });

  await run('delete', async () => {
    await Account.delete().where({ id: 2 });
    assert.strictEqual(await Account.select().where({ id: 2 }).first(), null);
    assert.notStrictEqual(await Account.select().where({ id: 3 }).first(), null);
  });

  await run('transaction commit + rollback', async () => {
    await orm.transaction(async (tx) => {
      await tx.model('account').insert({ id: 10, name: 'dave', balance: 5, active: true });
    });
    assert.notStrictEqual(await Account.select().where({ id: 10 }).first(), null);

    await assert.rejects(
      orm.transaction(async (tx) => {
        await tx.model('account').insert({ id: 99, name: 'ghost', balance: 0, active: false });
        throw new Error('force rollback');
      })
    );
    assert.strictEqual(await Account.select().where({ id: 99 }).first(), null);

    // A failed statement that `work` swallows still rolls back, and must not look committed.
    await assert.rejects(
      orm.transaction(async (tx) => {
        await tx.model('account').insert({ id: 99, name: 'ghost', balance: 0, active: false });
        await tx.raw('SELECT nope').catch(() => {});
      }),
      /rolled back/
    );
    assert.strictEqual(await Account.select().where({ id: 99 }).first(), null);
  });

  // A table of two tenants, filled anew for each of the next tests.
  const Entry = orm.model('entry', {
    id: { type: 'int', primaryKey: true },
    tenant: 'int',
    name: 'text',
  });
  await Entry.createTable();
  const refill = async () => {
    await orm.raw('DELETE FROM entry');
    await orm.raw("INSERT INTO entry VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c'), (4, 2, 'c')");
  };
  const entryIds = async () => (await Entry.select().orderBy('id').all()).map((r) => r.id);
  const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

  await run('repeated where() calls all have to hold', async () => {
    await refill();
    const both = await Entry.select().where({ tenant: 1 }).where({ id: { in: [1, 3] } }).all();
    assert.deepStrictEqual(both.map((r) => r.id), [1]);
    const grouped = await Entry.select()
      .where({ $or: [{ id: 1 }, { id: 3 }] })
      .where({ $or: [{ tenant: 2 }, { name: 'b' }] })
      .all();
    assert.deepStrictEqual(grouped.map((r) => r.id), [3]);

    assert.deepStrictEqual(await Entry.delete().where({ tenant: 1 }).where({ name: 'c' }), []);
    assert.deepStrictEqual(await Entry.update({ name: 'z' }).where({ tenant: 1 }).where({ id: 3 }), []);
    assert.deepStrictEqual(await entryIds(), [1, 2, 3, 4]);
  });

  await run('an $or without alternatives matches nothing', async () => {
    await refill();
    assert.deepStrictEqual(await Entry.select().where({ $or: [] }).all(), []);
    assert.deepStrictEqual(await Entry.delete().where({ $or: [] }), []);
    assert.deepStrictEqual(await Entry.delete().where({ tenant: 1, $or: [] }), []);
    for (const $or of [[{}], [{ id: 1 }, {}], [{ $and: [] }]]) {
      await assert.rejects(async () => Entry.delete().where({ $or }), /no condition/);
    }
    assert.deepStrictEqual(await entryIds(), [1, 2, 3, 4]);
    // No `$or` at all, and an empty `$and`, put no condition on the rows.
    assert.strictEqual(await Entry.select().where({ tenant: 1, $or: undefined }).count(), 2);
    assert.strictEqual(await Entry.select().where({ tenant: 1, $and: [] }).count(), 2);
  });

  await run('count and sum cover the rows the query returns', async () => {
    await refill();
    const tenants = Entry.select().distinct().columns('tenant');
    assert.strictEqual(await tenants.count(), 2);
    assert.strictEqual(await tenants.sum('tenant'), 3);
    assert.strictEqual(await Entry.select().distinct().columns('name').where({ tenant: 2 }).count(), 1);
    assert.strictEqual(await Entry.select().groupBy('tenant').count(), 2);
    const large = Entry.select().selectRaw('name', 'count(*) AS n').groupBy('name');
    assert.strictEqual(await large.having('count(*) >= ?', [2]).count(), 1);
    const one = Entry.select().columns('id').where({ id: 1 });
    const combined = one.union(Entry.select().columns('id').where({ tenant: 2 }));
    assert.strictEqual(await combined.count(), 3);
    assert.strictEqual(await combined.max('id'), 4);
    // A page and the total it is a page of come from one builder.
    assert.strictEqual(await Entry.select().orderBy('id').limit(1).offset(1).count(), 4);
  });

  await run('sum loses no digit', async () => {
    await orm.raw('CREATE TABLE totals (n BIGINT, d NUMERIC(30, 10), f FLOAT)');
    const Totals = orm.model('totals');
    await orm.raw('INSERT INTO totals VALUES (9007199254740992, 12345678901234567890.1234567891, 0.5)');
    await orm.raw('INSERT INTO totals VALUES (1, 0, 0.25)');
    assert.strictEqual(await Totals.select().sum('n'), 9007199254740993n);
    assert.strictEqual(await Totals.select().sum('d'), '12345678901234567890.1234567891');
    assert.strictEqual(await Totals.select().sum('f'), 0.75);
    // What a number holds exactly stays a number, also when the text has trailing zeros.
    await orm.raw('DELETE FROM totals');
    await orm.raw('INSERT INTO totals VALUES (-40, 1.10, 1), (-2, 2.20, 2)');
    assert.strictEqual(await Totals.select().sum('n'), -42);
    assert.strictEqual(await Totals.select().sum('d'), 3.3);
    await orm.raw('UPDATE totals SET d = 0.0000001');
    assert.strictEqual(await Totals.select().sum('d'), 0.0000002);
    await orm.raw('UPDATE totals SET d = 0');
    assert.strictEqual(await Totals.select().sum('d'), 0);
    await orm.raw('DROP TABLE totals');
  });

  await run('a set-operation operand keeps its own clauses', async () => {
    await refill();
    const ids = () => Entry.select().columns('id');
    const last = ids().where({ tenant: 2 }).orderBy('id', 'desc').limit(1);
    const limited = await ids().where({ id: 1 }).unionAll(last).orderBy('id').all();
    assert.deepStrictEqual(limited.map((r) => r.id), [1, 4]);
    const skipped = await ids().where({ id: 1 }).unionAll(ids().orderBy('id').offset(3)).orderBy('id').all();
    assert.deepStrictEqual(skipped.map((r) => r.id), [1, 4]);
    const twoThree = ids().where({ id: 2 }).union(ids().where({ id: 3 }));
    const nested = await ids().except(twoThree).orderBy('id').all();
    assert.deepStrictEqual(nested.map((r) => r.id), [1, 4]);
  });

  await run('intersect binds tighter than union, and an operand is a unit', async () => {
    await refill();
    const id = (n) => Entry.select().columns('id').where({ id: n });
    const chained = await id(1).union(id(2)).intersect(id(2)).orderBy('id').all();
    assert.deepStrictEqual(chained.map((r) => r.id), [1, 2]);
    const shared = await id(2).intersect(id(1).union(id(2))).all();
    assert.deepStrictEqual(shared.map((r) => r.id), [2]);
  });

  await run('update and delete need a condition or all()', async () => {
    await refill();
    const names = async () => (await Entry.select().orderBy('id').all()).map((r) => r.name);
    const unfiltered = [(w) => w, (w) => w.where({}), (w) => w.where(undefined), (w) => w.where({ $and: [] })];
    for (const filter of unfiltered) {
      await assert.rejects(async () => filter(Entry.delete()), /every row of 'entry'/);
      await assert.rejects(async () => filter(Entry.update({ name: 'z' })), /every row of 'entry'/);
    }
    assert.deepStrictEqual(await names(), ['a', 'b', 'c', 'c']);

    // `all()` only lifts the refusal; a condition still counts.
    assert.strictEqual((await Entry.update({ name: 'y' }).where({ id: 1 }).all()).length, 1);
    assert.deepStrictEqual(await names(), ['y', 'b', 'c', 'c']);
    assert.strictEqual((await Entry.update({ name: 'z' }).all()).length, 4);
    assert.deepStrictEqual(await names(), ['z', 'z', 'z', 'z']);
    assert.strictEqual((await Entry.delete().all()).length, 4);
    assert.deepStrictEqual(await names(), []);
  });

  await run('transactions started at the same time do not mix', async () => {
    await refill();
    const first = orm.transaction(async (tx) => {
      await tx.model('entry').insert({ id: 10 });
      await pause(50);
      await Entry.insert({ id: 11 });
    });
    const second = orm.transaction(async () => {
      await Entry.insert({ id: 20 });
      throw new Error('second');
    });
    const third = orm.transaction(() => Entry.insert({ id: 30 }));
    await assert.rejects(second, /second/);
    await Promise.all([first, third]);
    assert.deepStrictEqual(await entryIds(), [1, 2, 3, 4, 10, 11, 30]);
  });

  await run('a statement from outside does not join an open transaction', async () => {
    await refill();
    let started;
    const running = new Promise((resolve) => {
      started = resolve;
    });
    const failing = orm.transaction(async () => {
      await Entry.insert({ id: 10 });
      started();
      await pause(50);
      throw new Error('undo');
    });
    const undone = assert.rejects(failing, /undo/);
    await running;
    // Neither the rollback may take this row, nor may this query see the uncommitted one.
    await Entry.insert({ id: 20 });
    assert.deepStrictEqual(await entryIds(), [1, 2, 3, 4, 20]);
    await undone;
    // Two `Orm`s on one connection share its transactions too.
    const other = new Orm(orm.conn);
    const rolledBack = assert.rejects(
      orm.transaction(async () => {
        await Entry.insert({ id: 30 });
        await pause(20);
        throw new Error('undo');
      })
    );
    await other.model('entry').insert({ id: 31 });
    await rolledBack;
    assert.deepStrictEqual(await entryIds(), [1, 2, 3, 4, 20, 31]);
  });

  await run('a nested transaction is part of the outer one', async () => {
    await refill();
    // Undone with the outer one, whether it was started from `tx` or from `orm`.
    for (const inner of ['tx', 'orm']) {
      await assert.rejects(
        orm.transaction(async (tx) => {
          await Entry.insert({ id: 10 });
          await (inner === 'tx' ? tx : orm).transaction(() => Entry.insert({ id: 11 }));
          throw new Error('outer');
        }),
        /outer/
      );
      assert.deepStrictEqual(await entryIds(), [1, 2, 3, 4]);
    }

    // It can fail on its own; what is around it stays.
    const value = await orm.transaction(async (tx) => {
      await Entry.insert({ id: 10 });
      await assert.rejects(
        tx.transaction(async (deeper) => {
          await deeper.model('entry').insert({ id: 11 });
          throw new Error('inner');
        }),
        /inner/
      );
      // A duplicate key, swallowed: the nested one must not look committed.
      await assert.rejects(
        tx.transaction(async () => {
          await Entry.insert({ id: 12 });
          await Entry.insert({ id: 1 }).then(null, () => {});
        }),
        /rolled back/
      );
      await tx.transaction((deeper) =>
        // The outer handle still works in here.
        deeper.transaction(() => tx.model('entry').insert({ id: 13 }))
      );
      return 'done';
    });
    assert.strictEqual(value, 'done');
    assert.deepStrictEqual(await entryIds(), [1, 2, 3, 4, 10, 13]);
  });

  await run('nested transactions side by side end before the outer one', async () => {
    await refill();
    await assert.rejects(
      orm.transaction((tx) =>
        Promise.all([
          tx.transaction(async () => {
            throw new Error('fails first');
          }),
          tx.transaction(async () => {
            await Entry.insert({ id: 10 });
            await pause(20);
            await Entry.insert({ id: 11 });
          }),
        ])
      ),
      /fails first/
    );
    assert.deepStrictEqual(await entryIds(), [1, 2, 3, 4]);
    await Entry.dropTable();
  });

  await run('every model type creates a column the catalog reports back', async () => {
    const types = ['int', 'bigint', 'text', 'bool', 'float', 'numeric', 'timestamp', 'date', 'time', 'uuid', 'json'];
    const All = orm.model('all_types', Object.fromEntries(types.map((type) => [`c_${type}`, type])));
    await All.createTable();
    assert.deepStrictEqual((await All.diffSchema()).mismatched, []);
    await All.insert({ c_bigint: 9007199254740993n });
    assert.strictEqual((await All.select().first()).c_bigint, 9007199254740993n);
  });

  await run('NORM-v2: where operators + count + DDL', async () => {
    const Item = orm.model('item', {
      id: { type: 'int', primaryKey: true },
      name: { type: 'text', notNull: true },
      qty: 'int',
    });
    await Item.createTable();
    await Item.insert({ id: 1, name: 'apple', qty: 10 });
    await Item.insert({ id: 2, name: 'avocado', qty: 5 });
    await Item.insert({ id: 3, name: 'banana', qty: null });

    const gt = await Item.select().where({ qty: { gt: 6 } }).all();
    assert.deepStrictEqual(gt.map((r) => r.id), [1]);

    const inq = await Item.select().where({ id: { in: [1, 3] } }).orderBy('id').all();
    assert.deepStrictEqual(inq.map((r) => r.id), [1, 3]);

    const like = await Item.select().where({ name: { like: 'a%' } }).orderBy('id').all();
    assert.deepStrictEqual(like.map((r) => r.name), ['apple', 'avocado']);

    const missing = await Item.select().where({ qty: { isNull: true } }).all();
    assert.deepStrictEqual(missing.map((r) => r.id), [3]);

    assert.strictEqual(await Item.select().count(), 3);
    assert.strictEqual(await Item.select().where({ qty: { isNull: false } }).count(), 2);

    await Item.dropTable();
    await assert.rejects(Item.select().all(), 'table is gone after dropTable');
  });

  await run('NORM-v3: relations (belongsTo / hasMany / hasOne, eager + lazy)', async () => {
    const User = orm.model('app_user', {
      id: { type: 'int', primaryKey: true },
      name: { type: 'text', notNull: true },
    });
    const Order = orm.model('app_order', {
      id: { type: 'int', primaryKey: true },
      user_id: { type: 'int', notNull: true },
      total: 'int',
    });
    const Profile = orm.model('app_profile', {
      id: { type: 'int', primaryKey: true },
      user_id: { type: 'int', notNull: true },
      bio: 'text',
    });
    await User.createTable();
    await Order.createTable();
    await Profile.createTable();

    // A user has many orders and one profile; an order belongs to a user.
    User.hasMany('orders', Order, { foreignKey: 'user_id' });
    User.hasOne('profile', Profile, { foreignKey: 'user_id' });
    Order.belongsTo('user', User, { foreignKey: 'user_id' });

    await User.insert({ id: 1, name: 'alice' });
    await User.insert({ id: 2, name: 'bob' });
    await Profile.insert({ id: 1, user_id: 1, bio: 'hi' });
    await Order.insert({ id: 1, user_id: 1, total: 30 });
    await Order.insert({ id: 2, user_id: 1, total: 70 });
    await Order.insert({ id: 3, user_id: 2, total: 5 });

    // Eager hasMany: each user's orders nested correctly, no cross-user leakage.
    const users = await User.select().include('orders', 'profile').orderBy('id').all();
    assert.deepStrictEqual(users.map((u) => u.id), [1, 2]);
    assert.deepStrictEqual(users[0].orders.map((o) => o.id).sort(), [1, 2]);
    assert.deepStrictEqual(users[1].orders.map((o) => o.id), [3]);
    // hasMany values are typed (total decoded to number, not string).
    assert.strictEqual(users[0].orders[0].total, users[0].orders[0].id === 1 ? 30 : 70);

    // Eager hasOne: one row or null.
    assert.strictEqual(users[0].profile.bio, 'hi');
    assert.strictEqual(users[1].profile, null);

    // Eager belongsTo: each order carries its parent user.
    const orders = await Order.select().include('user').orderBy('id').all();
    assert.deepStrictEqual(orders.map((o) => o.user.name), ['alice', 'alice', 'bob']);

    // Lazy load onto an already-fetched row (single + array), via the same batched path.
    const bob = await User.select().where({ id: 2 }).first();
    assert.strictEqual(bob.orders, undefined); // not loaded until asked
    await User.loadRelated(bob, 'orders');
    assert.deepStrictEqual(bob.orders.map((o) => o.id), [3]);

    const onlyOrders = await Order.select().orderBy('id').all();
    await Order.loadRelated(onlyOrders, 'user');
    assert.deepStrictEqual(onlyOrders.map((o) => o.user.id), [1, 1, 2]);

    // Unknown relation is a clear error.
    await assert.rejects(User.select().include('nope').all(), /unknown relation 'nope'/);

    await Order.dropTable();
    await Profile.dropTable();
    await User.dropTable();
  });

  await run('NORM-v3: migrations (migrate / rollback / idempotent / status)', async () => {
    // Numeric-looking versions exercise the leading-zero preservation (quoted-literal bookkeeping).
    const migrations = [
      {
        version: '001_create_widget',
        async up(m) {
          await m.raw('CREATE TABLE widget (id INT NOT NULL, name TEXT NOT NULL, PRIMARY KEY (id))');
        },
        async down(m) {
          await m.raw('DROP TABLE widget');
        },
      },
      {
        version: '002_seed_widget',
        async up(m) {
          await m.raw('INSERT INTO widget (id, name) VALUES ($1, $2)', [1, 'gadget']);
        },
        async down(m) {
          await m.raw('DELETE FROM widget WHERE id = $1', [1]);
        },
      },
    ];
    const migrator = new Migrator(orm, migrations);

    // Reserved-prefix table name is rejected up front.
    assert.throws(() => new Migrator(orm, [], { table: 'nusadb_x' }), /reserved 'nusadb_' prefix/);

    // First run applies both, in order.
    const ran = await migrator.migrate();
    assert.deepStrictEqual(ran, ['001_create_widget', '002_seed_widget']);
    const seeded = await orm.model('widget').select().all();
    assert.deepStrictEqual(seeded.map((r) => r.name), ['gadget']);

    // Versions preserved exactly (leading zeros) in the bookkeeping table.
    const recorded = await orm.raw('SELECT version FROM schema_migrations ORDER BY version');
    assert.deepStrictEqual(recorded.rows.map((r) => r[0]), ['001_create_widget', '002_seed_widget']);

    // Idempotent: re-running applies nothing.
    assert.deepStrictEqual(await migrator.migrate(), []);

    // Status reflects all-applied.
    assert.deepStrictEqual(await migrator.status(), [
      { version: '001_create_widget', applied: true },
      { version: '002_seed_widget', applied: true },
    ]);

    // Roll back the last one (the seed): row gone, table remains, version record removed.
    assert.deepStrictEqual(await migrator.rollback(), ['002_seed_widget']);
    assert.strictEqual(await orm.model('widget').select().count(), 0);
    assert.deepStrictEqual(await migrator.status(), [
      { version: '001_create_widget', applied: true },
      { version: '002_seed_widget', applied: false },
    ]);

    // Re-migrate reapplies only the rolled-back one.
    assert.deepStrictEqual(await migrator.migrate(), ['002_seed_widget']);
    assert.strictEqual(await orm.model('widget').select().count(), 1);

    // Roll back everything (steps covering all), newest first, then clean up.
    assert.deepStrictEqual(await migrator.rollback(2), ['002_seed_widget', '001_create_widget']);
    await assert.rejects(orm.model('widget').select().all(), 'widget table dropped by down()');
    await orm.raw('DROP TABLE schema_migrations');
  });

  await run('NORM-v3: schema auto-diff (diffSchema / migrationPlan / syncSchema)', async () => {
    const Thing = orm.model('thing', {
      id: { type: 'int', primaryKey: true },
      name: { type: 'text', notNull: true },
      qty: 'int',
    });

    // Table absent → plan is a single CREATE TABLE; syncSchema creates it.
    const plan0 = await Thing.migrationPlan();
    assert.strictEqual(plan0.diff.exists, false);
    assert.strictEqual(plan0.statements.length, 1);
    assert.match(plan0.statements[0], /^CREATE TABLE "thing"/);
    const sync0 = await Thing.syncSchema();
    assert.deepStrictEqual(sync0.applied, plan0.statements);
    await Thing.insert({ id: 1, name: 'a', qty: 5 });

    // No drift now → diff clean, plan empty, sync a no-op.
    const diff1 = await Thing.diffSchema();
    assert.strictEqual(diff1.exists, true);
    assert.deepStrictEqual(diff1.missing, []);
    assert.deepStrictEqual(diff1.extra, []);
    assert.deepStrictEqual(diff1.mismatched, []);
    assert.deepStrictEqual((await Thing.syncSchema()).applied, []);

    // Extend the model with new columns (one NOT NULL) → diff reports them missing, plan ADDs them.
    const Thing2 = orm.model('thing', {
      id: { type: 'int', primaryKey: true },
      name: { type: 'text', notNull: true },
      qty: 'int',
      color: 'text',
      weight: { type: 'int', notNull: true },
    });
    const diff2 = await Thing2.diffSchema();
    assert.deepStrictEqual(diff2.missing.map((m) => m.name).sort(), ['color', 'weight']);
    const plan2 = await Thing2.migrationPlan();
    assert.strictEqual(plan2.statements.length, 2);
    assert.ok(plan2.statements.every((s) => /^ALTER TABLE "thing" ADD COLUMN/.test(s)));
    // The NOT NULL column is relaxed to nullable on the existing table, and reported.
    assert.deepStrictEqual(plan2.relaxedNotNull, ['weight']);
    assert.ok(!plan2.statements.some((s) => /NOT NULL/.test(s)));

    const sync2 = await Thing2.syncSchema();
    assert.strictEqual(sync2.applied.length, 2);
    // Columns now present; the row survived and reads back with NULLs for the new columns.
    const row = await Thing2.select().where({ id: 1 }).first();
    assert.strictEqual(row.color, null);
    assert.strictEqual(row.weight, null);
    assert.deepStrictEqual((await Thing2.diffSchema()).missing, []);

    // A column dropped from the model is reported as extra, never auto-dropped.
    const Thing3 = orm.model('thing', { id: { type: 'int', primaryKey: true }, name: 'text' });
    const diff3 = await Thing3.diffSchema();
    assert.deepStrictEqual(diff3.extra.sort(), ['color', 'qty', 'weight']);
    assert.deepStrictEqual((await Thing3.migrationPlan()).statements, []); // additive-only: no drops

    // A type change is reported as a mismatch, never auto-altered.
    const Thing4 = orm.model('thing', { id: { type: 'int', primaryKey: true }, name: 'int' });
    const diff4 = await Thing4.diffSchema();
    assert.deepStrictEqual(
      diff4.mismatched.map((m) => [m.name, m.liveType, m.modelType]),
      [['name', 'text', 'integer']]
    );

    await Thing.dropTable();
  });

  await run('insertMany inserts all rows or none', async () => {
    const Many = orm.model('many', {
      id: { type: 'int', primaryKey: true, identity: true },
      n: { type: 'int', default: 5, unique: true },
      s: 'text',
      f: 'float',
    });
    await Many.createTable();
    const rows = await Many.insertMany([{ n: 1, s: 'a' }, { s: '007', f: 1.5 }, { n: null, f: 2 }]);
    assert.deepStrictEqual(rows, [
      { id: 1, n: 1, s: 'a', f: null },
      { id: 2, n: 5, s: '007', f: 1.5 }, // a column left out gets its default
      { id: 3, n: null, s: null, f: 2 },
    ]);
    assert.deepStrictEqual(await Many.insertMany([]), []);
    await assert.rejects(async () => Many.insertMany({ n: 1 }), /have to be an array/);
    await Many.delete().all();
    const defaults = await Many.insert({});
    assert.strictEqual(defaults.n, 5);
    await Many.dropTable();

    // More rows than fit in one statement, in order.
    const Bulk = orm.model('bulk', { n: { type: 'int', primaryKey: true }, s: 'text' });
    await Bulk.createTable();
    const large = Array.from({ length: 12000 }, (_, i) => ({ n: i, s: `row ${i}` }));
    const inserted = await Bulk.insertMany(large);
    assert.deepStrictEqual(inserted.map((r) => r.n), large.map((r) => r.n));
    assert.strictEqual(await Bulk.select().count(), 12000);
    // The last row fails, in a later statement than the first ones.
    const failing = large.map((r) => ({ n: r.n + 20000 })).concat({ n: 1 });
    await assert.rejects(async () => Bulk.insertMany(failing), (err) => err.code === '23505');
    assert.strictEqual(await Bulk.select().count(), 12000);
    await Bulk.dropTable();
  });

  await run('upsert inserts or updates by key', async () => {
    const Stock = orm.model(
      'stock',
      { id: { type: 'int', primaryKey: true }, shop: 'int', sku: 'text', qty: { type: 'int', default: 9 } },
      { unique: [['shop', 'sku']] }
    );
    await Stock.createTable();
    assert.deepStrictEqual(await Stock.upsert({ id: 1, shop: 1, sku: 'a', qty: 3 }), {
      id: 1, shop: 1, sku: 'a', qty: 3,
    });
    // What is not given stays as it is.
    assert.strictEqual((await Stock.upsert({ id: 1, sku: 'b' })).qty, 3);
    assert.strictEqual((await Stock.upsert({ id: 1, sku: 'c', qty: 8 }, { update: 'qty' })).sku, 'b');
    // By another key than the primary one.
    const byKey = await Stock.upsert({ id: 2, shop: 1, sku: 'b', qty: 4 }, { on: ['shop', 'sku'], update: ['qty'] });
    assert.deepStrictEqual([byKey.id, byKey.qty], [1, 4]);
    // `update: []` leaves a stored row alone.
    assert.strictEqual(await Stock.upsert({ id: 1, qty: 100 }, { update: [] }), null);
    const written = await Stock.upsertMany([{ id: 1, qty: 5 }, { id: 2, qty: 6 }]);
    assert.deepStrictEqual(written.map((r) => [r.id, r.sku, r.qty]), [[1, 'b', 5], [2, null, 6]]);
    assert.deepStrictEqual(await Stock.upsertMany([]), []);

    // Leaving `qty` out of one row would reset its stored value to the default.
    await assert.rejects(async () => Stock.upsertMany([{ id: 1, sku: 'z' }, { id: 2, qty: 1 }]), /same columns/);
    await assert.rejects(async () => Stock.upsert({ qty: 1 }), /column 'id', which the data does not have/);
    await assert.rejects(async () => Stock.upsert({ id: 1 }, { update: ['qty'] }), /column 'qty'/);
    await assert.rejects(async () => orm.model('stock').upsert({ id: 1 }), /declares no primary key/);
    assert.strictEqual((await Stock.select().where({ id: 1 }).first()).qty, 5);
    await Stock.dropTable();
  });

  await run('createTable declares identity, defaults, keys and indexes', async () => {
    const Team = orm.model('team', { id: { type: 'int', primaryKey: true, identity: true }, name: 'text' });
    const Member = orm.model(
      'member',
      {
        id: { type: 'bigint', primaryKey: true, identity: 'by default' },
        team_id: { type: 'int', notNull: true, references: { table: Team, onDelete: 'cascade' }, index: true },
        email: { type: 'text', unique: true },
        role: { type: 'text', notNull: true, default: "it's" },
        level: { type: 'numeric(5,2)', default: -1.5 },
        active: { type: 'bool', default: false },
        settings: { type: 'json', default: { a: [1] } },
        joined: { type: 'timestamp', default: sql('now()') },
        parent: { type: 'bigint', references: 'member' },
      },
      { unique: [['team_id', 'role']], indexes: [{ columns: ['role', 'level'] }, { columns: ['joined'], unique: true, name: 'by_join' }] }
    );
    await Team.createTable();
    await Member.createTable();
    const team = await Team.insert({ name: 'red' });
    assert.strictEqual(team.id, 1);
    await assert.rejects(async () => Team.insert({ id: 9, name: 'no' }), (err) => err.code === '428C9');
    const member = await Member.insert({ id: 7, team_id: 1, email: 'a' });
    assert.ok(member.joined instanceof Date);
    assert.deepStrictEqual(
      { ...member, joined: null },
      { id: 7, team_id: 1, email: 'a', role: "it's", level: '-1.50', active: false, settings: { a: [1] }, joined: null, parent: null }
    );
    for (const [row, code] of [
      [{ team_id: 1, email: 'a', role: 'x' }, '23505'],
      [{ team_id: 1, email: 'b' }, '23505'],
      [{ team_id: 2, email: 'c' }, '23503'],
    ]) {
      await assert.rejects(async () => Member.insert(row), (err) => err.code === code);
    }
    const indexes = await orm.raw("SELECT index_name FROM information_schema.statistics WHERE table_name = 'member'");
    for (const name of ['member_team_id_idx', 'member_role_level_idx', 'by_join']) {
      assert.ok(indexes.rows.some((r) => r[0] === name), name);
    }
    assert.deepStrictEqual(await Member.diffSchema(), {
      exists: true, missing: [], extra: [], mismatched: [], mismatchedNotNull: [], missingIndexes: [],
    });
    await Member.createTable({ ifNotExists: true });
    await Team.delete().where({ id: 1 });
    assert.strictEqual(await Member.select().count(), 0); // ON DELETE CASCADE
    await Member.dropTable();
    await Team.dropTable();

    // The table is not left behind when one of its indexes fails.
    const Broken = orm.model('broken', { id: 'int' }, { indexes: [{ columns: ['nope'] }] });
    await assert.rejects(Broken.createTable());
    assert.strictEqual((await Broken.diffSchema()).exists, false);

    for (const [spec, message] of [
      [{ type: 'int', identity: 'sometimes' }, /unknown identity/],
      [{ type: 'timestamp', default: new Date() }, /write it with sql/],
      [{ type: 'int', references: { table: 'team', onDelete: 'explode; DROP TABLE x' } }, /unknown foreign key action/],
    ]) {
      assert.throws(() => orm.model('bad', { c: spec }).createTableSql(), message);
    }
  });

  await run('diffSchema reports NOT NULL differences and syncSchema leaves them alone', async () => {
    const Strict = orm.model('strictness', {
      a: { type: 'int', primaryKey: true },
      b: { type: 'int', primaryKey: true },
      seq: { type: 'int', identity: true },
      ser: 'serial',
      name: { type: 'text', notNull: true },
      code: { type: 'text', unique: true },
    });
    await Strict.createTable();
    // Keys, identity and serial columns are NOT NULL without the model saying so; a unique one is not.
    assert.deepStrictEqual((await Strict.diffSchema()).mismatchedNotNull, []);

    await orm.raw('ALTER TABLE strictness ALTER COLUMN name DROP NOT NULL');
    await orm.raw('ALTER TABLE strictness ALTER COLUMN code SET NOT NULL');
    const { diff, applied } = await Strict.syncSchema();
    assert.deepStrictEqual(diff.mismatchedNotNull, [
      { name: 'name', modelNotNull: true, liveNotNull: false },
      { name: 'code', modelNotNull: false, liveNotNull: true },
    ]);
    assert.deepStrictEqual(applied, []);
    // A column can differ in both its type and NOT NULL.
    const both = await orm.model('strictness', { name: { type: 'int', notNull: true } }).diffSchema();
    assert.deepStrictEqual([both.mismatched.length, both.mismatchedNotNull.length], [1, 1]);
    await Strict.dropTable();
  });

  await run('syncSchema adds columns with their constraints, and indexes', async () => {
    await orm.raw('CREATE TABLE grown (id INT)');
    await orm.raw('INSERT INTO grown VALUES (1)');
    const Grown = orm.model('grown', {
      id: { type: 'int', index: true },
      state: { type: 'text', notNull: true, default: 'new' },
      code: { type: 'varchar(10)', unique: true },
      owner: { type: 'int', notNull: true },
      seq: { type: 'int', identity: true, index: true },
    });
    const { relaxedNotNull, unsupported, applied } = await Grown.syncSchema();
    assert.deepStrictEqual([relaxedNotNull, unsupported, applied.length], [['owner'], ['seq'], 4]);
    assert.deepStrictEqual(await Grown.select().all(), [{ id: 1, state: 'new', code: null, owner: null }]);
    const again = await Grown.syncSchema();
    assert.deepStrictEqual(again.applied, []);
    // The column that was added nullable stays reported until the table has the constraint.
    const owner = { name: 'owner', modelNotNull: true, liveNotNull: false };
    assert.deepStrictEqual(again.diff.mismatchedNotNull, [owner]);
    await orm.raw('UPDATE grown SET owner = 1');
    await orm.raw('ALTER TABLE grown ALTER COLUMN owner SET NOT NULL');
    assert.deepStrictEqual((await Grown.diffSchema()).mismatchedNotNull, []);
    await Grown.dropTable();

    const spelled = { a: 'varchar(20)', b: 'numeric(10, 2)', c: 'timestamptz', d: 'jsonb', e: 'int[]', f: 'bytea', g: 'smallint', h: 'char(3)', i: 'real', j: 'decimal', k: 'integer' };
    const Spelled = orm.model('spelled', spelled);
    await Spelled.createTable();
    assert.deepStrictEqual((await Spelled.diffSchema()).mismatched, []);
    const Other = orm.model('spelled', { a: 'text', e: 'int' });
    assert.deepStrictEqual((await Other.diffSchema()).mismatched.map((m) => m.name), ['a', 'e']);
    await Spelled.dropTable();
  });

  await run('a model in a schema, and qualified columns', async () => {
    const admin = await Orm.connect({ port: server.port, user: 'nusadb-root', database: 'nusadb' });
    try {
      await admin.raw('CREATE SCHEMA shop');
      // The same table name in both schemas.
      await admin.raw('CREATE TABLE item2 (other TEXT)');
      const Customer = admin.model('customer', { id: { type: 'int', primaryKey: true }, name: 'text' }, { schema: 'shop' });
      const Item = admin.model(
        'item2',
        { id: { type: 'int', primaryKey: true }, customer_id: { type: 'int', references: Customer, index: true }, name: 'text' },
        { schema: 'shop' }
      );
      assert.strictEqual((await Item.diffSchema()).exists, false);
      await Customer.createTable();
      assert.strictEqual((await Item.syncSchema()).applied.length, 2);
      assert.deepStrictEqual((await Item.syncSchema()).applied, []);
      assert.deepStrictEqual((await admin.model('item2', { other: 'text' }).diffSchema()).extra, []);

      await Customer.insertMany([{ id: 1, name: 'ann' }, { id: 2, name: 'ben' }]);
      await Item.insertMany([{ id: 10, customer_id: 1, name: 'pen' }, { id: 11, customer_id: 2, name: 'cup' }]);
      assert.strictEqual((await Item.upsert({ id: 11, name: 'mug' })).customer_id, 2);
      const joined = () => Item.select().join(Customer, '"item2"."customer_id" = "customer"."id"');
      const rows = await joined()
        .columns('item2.name', { customer: 'customer.name' })
        .where({ 'customer.id': { in: [1, 2] }, $or: [{ 'item2.id': 11 }, { 'item2.id': 10 }] })
        .orderBy('customer.name', 'desc')
        .all();
      assert.deepStrictEqual(rows, [{ name: 'mug', customer: 'ben' }, { name: 'pen', customer: 'ann' }]);
      assert.strictEqual(await joined().max('item2.id'), 11);
      assert.strictEqual(await joined().distinct().columns('customer.id').sum('customer.id'), 3);
      assert.strictEqual(await joined().groupBy('customer.id', 'item2.id').count(), 2);
      // Both would be `id`, and only one could be in the row.
      await assert.rejects(joined().columns('item2.id', 'customer.id').all(), /two selected columns are named 'id'/);

      Customer.hasMany('items', Item, { foreignKey: 'customer_id' });
      const [ann] = await Customer.select().include('items').orderBy('id').all();
      assert.deepStrictEqual(ann.items.map((i) => i.id), [10]);
      assert.strictEqual((await Item.update({ name: 'ink' }).where({ 'item2.id': 10 })).length, 1);
      assert.strictEqual((await Item.delete().where({ 'item2.id': 10 })).length, 1);
      assert.strictEqual(await Item.select().count(), 1);
      await Item.dropTable();
      await Customer.dropTable();
      await admin.raw('DROP TABLE item2');

      // A dot that belongs to the column's own name still works.
      await admin.raw('CREATE TABLE dotted (id INT, "dotted.x" INT, "a.b" INT)');
      const Dotted = admin.model('dotted', { id: 'int', 'dotted.x': 'int', 'a.b': 'int' });
      await Dotted.insert({ id: 1, 'dotted.x': 2, 'a.b': 3 });
      assert.strictEqual(await Dotted.select().where({ 'dotted.x': 2, 'a.b': 3 }).count(), 1);
      await Dotted.dropTable();
    } finally {
      await admin.close();
    }
  });

  await run('transaction isolation and readOnly', async () => {
    const level = async (options) =>
      orm.transaction(async (tx) => (await tx.raw('SHOW transaction_isolation')).rows[0][0], options);
    for (const isolation of ['read committed', 'repeatable read', 'serializable']) {
      assert.strictEqual(await level({ isolation }), isolation);
    }
    assert.strictEqual(await level({ isolation: 'SERIALIZABLE', readOnly: false }), 'serializable');
    const insert = () => Account.insert({ id: 500, name: 'x', active: true });
    await assert.rejects(orm.transaction(insert, { readOnly: true }), (err) => err.code === '25006');
    await assert.rejects(orm.transaction(insert, { isolation: 'x; DROP TABLE account' }), /unknown isolation level/);
    await assert.rejects(
      orm.transaction((tx) => tx.transaction(insert, { isolation: 'serializable' })),
      /set by the outer transaction/
    );
    assert.strictEqual(await Account.select().where({ id: 500 }).count(), 0);
  });

  await run('an Orm on a pool runs transactions at the same time', async () => {
    const pooled = Orm.pool({ port: server.port, user: 'u', database: 'nusadb', maxSize: 3 });
    const Job = pooled.model('job', { id: { type: 'int', primaryKey: true }, name: 'text' });
    await Job.createTable();
    const jobIds = async () => (await Job.select().orderBy('id').all()).map((r) => r.id);

    // Each waits for the other to have begun, which they could not on one connection.
    const begun = [0, 1].map(() => {
      let resolve;
      const promise = new Promise((r) => (resolve = r));
      return { promise, resolve };
    });
    const meet = (i, work) =>
      pooled.transaction(async (tx) => {
        await tx.model('job').insert({ id: i });
        begun[i].resolve();
        await begun[1 - i].promise;
        await work(tx);
      });
    const results = await Promise.allSettled([
      meet(0, () => Job.insert({ id: 10 })),
      meet(1, async () => {
        throw new Error('undo');
      }),
    ]);
    assert.deepStrictEqual(results.map((r) => r.status), ['fulfilled', 'rejected']);
    assert.deepStrictEqual(await jobIds(), [0, 10]);

    // A model of the pool joins the caller's transaction; a nested one is a savepoint of it.
    await assert.rejects(
      pooled.transaction(async (tx) => {
        await Job.insert({ id: 20 });
        await pooled.transaction(() => Job.insert({ id: 21 }));
        assert.deepStrictEqual(await jobIds(), [0, 10, 20, 21]);
        assert.strictEqual(await tx.model('job').select().count(), 4);
        throw new Error('undo');
      }),
      /undo/
    );
    assert.deepStrictEqual(await jobIds(), [0, 10]);

    // A handle keeps to its own transaction, even when used inside another one.
    await assert.rejects(
      pooled.transaction(async (outer) => {
        let release;
        const open = new Promise((r) => (release = r));
        let handle;
        const ready = new Promise((r) => (handle = r));
        callOutside(() => pooled.transaction(async (tx) => { handle(tx); await open; }));
        const other = await ready;
        await other.model('job').insert({ id: 30 });
        assert.strictEqual(await outer.model('job').select().where({ id: 30 }).count(), 0);
        release();
        throw new Error('undo');
      }),
      /undo/
    );
    await pause(50);
    assert.deepStrictEqual(await jobIds(), [0, 10, 30]);

    // More work than connections, and no connection lost to failures.
    const many = await Promise.allSettled(
      Array.from({ length: 30 }, (_, i) =>
        pooled.transaction(async () => {
          await Job.insert({ id: 100 + i });
          if (i % 2) throw new Error('odd');
        })
      )
    );
    assert.strictEqual(many.filter((r) => r.status === 'fulfilled').length, 15);
    assert.strictEqual(await Job.select().count(), 18);
    assert.ok(pooled.pool.idleCount <= 3);

    const migrator = new Migrator(pooled, [{ version: '1_x', up: (m) => m.raw('CREATE TABLE mig (id INT)'), down: (m) => m.raw('DROP TABLE mig') }]);
    assert.deepStrictEqual(await migrator.migrate(), ['1_x']);
    assert.deepStrictEqual(await migrator.rollback(), ['1_x']);

    assert.throws(() => pooled.conn, /no connection of its own/);
    await pooled.transaction(async (tx) => assert.strictEqual(tx.conn.isOpen, orm.conn.isOpen));
    await Job.dropTable();
    await pooled.close();
    await assert.rejects(Job.select().all(), /pool is closed/);
  });

  await run('belongsToMany loads through a link table', async () => {
    const Person = orm.model('person', { id: { type: 'int', primaryKey: true }, name: 'text' });
    const Role = orm.model('role', { id: { type: 'int', primaryKey: true }, title: 'text' });
    const Link = orm.model('person_role', { person_id: 'int', role_id: 'int' });
    for (const model of [Person, Role, Link]) await model.createTable();
    await Person.insertMany([{ id: 1, name: 'ann' }, { id: 2, name: 'ben' }, { id: 3, name: 'cy' }]);
    await Role.insertMany([{ id: 10, title: 'admin' }, { id: 20, title: 'editor' }, { id: 30, title: 'unused' }]);
    await Link.insertMany([
      { person_id: 1, role_id: 10 },
      { person_id: 1, role_id: 20 },
      { person_id: 1, role_id: 20 }, // linked twice
      { person_id: 2, role_id: 20 },
      { person_id: 2, role_id: 99 }, // no such role
      { person_id: 2, role_id: null },
    ]);
    Person.belongsToMany('roles', Role, { through: 'person_role', foreignKey: 'person_id', otherKey: 'role_id' });
    Role.belongsToMany('people', Person, { through: Link, foreignKey: 'role_id', otherKey: 'person_id' });

    const titles = (person) => person.roles.map((r) => r.title).sort();
    const people = await Person.select().include('roles').orderBy('id').all();
    assert.deepStrictEqual(people.map(titles), [['admin', 'editor'], ['editor'], []]);
    const editor = await Role.select().where({ id: 20 }).first();
    await Role.loadRelated(editor, 'people');
    assert.deepStrictEqual(editor.people.map((p) => p.name).sort(), ['ann', 'ben']);
    assert.throws(() => Person.belongsToMany('x', Role, { foreignKey: 'a', otherKey: 'b' }), /requires \{ through/);

    // More keys than fit in one statement.
    const owners = Array.from({ length: 10500 }, (_, i) => ({ id: i }));
    await Person.loadRelated(owners, 'roles');
    assert.deepStrictEqual([owners[1].roles.length, owners[2].roles.length, owners[10499].roles], [2, 1, []]);
    for (const model of [Link, Role, Person]) await model.dropTable();
  });

  const pooledOrm = Orm.pool({ port: server.port, user: 'u', database: 'nusadb', maxSize: 3 });
  const Task = pooledOrm.model('task', { id: { type: 'int', primaryKey: true }, state: 'text' });
  await Task.createTable();
  await Task.insertMany(Array.from({ length: 2500 }, (_, i) => ({ id: i, state: 'new' })));

  await run('forUpdate and forShare lock rows', async () => {
    const next = (lock) => Task.select().where({ id: { lt: 3 } }).orderBy('id').forUpdate(lock).first();
    await assert.rejects(next(), /needs one/);
    await pooledOrm.transaction(async () => {
      assert.strictEqual((await next()).id, 0);
      await callOutside(() =>
        pooledOrm.transaction(async () => {
          assert.strictEqual((await next({ skipLocked: true })).id, 1);
          await assert.rejects(next({ noWait: true }), (err) => err.code === '55P03');
        }).then(() => assert.fail('the failed lock must undo the transaction'), (err) => assert.match(err.message, /rolled back/))
      );
      await callOutside(() => assert.rejects(pooledOrm.transaction(() => next()), (err) => err.code === '40001'));
    });
    const shared = () => Task.select().where({ id: 5 }).forShare({ noWait: true }).all();
    await pooledOrm.transaction(async () => {
      await shared();
      assert.strictEqual((await callOutside(() => pooledOrm.transaction(shared))).length, 1);
    });
    assert.throws(() => Task.select().forUpdate({ skipLocked: true, noWait: true }), /exclude each other/);
    // What the server cannot lock is refused, not ignored.
    const one = () => Task.select().where({ id: 1 });
    await assert.rejects(pooledOrm.transaction(() => one().union(one().forUpdate()).all()), (err) => err.code === '0A000');
  });

  await run('stream reads in batches', async () => {
    const ids = [];
    for await (const row of Task.select().orderBy('id').stream({ batchSize: 100 })) {
      // On a pool the loop may run statements of its own.
      if (row.id === 150) await Task.update({ state: 'seen' }).where({ id: row.id });
      ids.push(row.id);
    }
    assert.deepStrictEqual(ids, Array.from({ length: 2500 }, (_, i) => i));
    const [row] = await Task.select().where({ id: 1 }).all();
    for await (const streamed of Task.select().where({ id: 1 }).stream()) assert.deepStrictEqual({ ...streamed }, row);

    // Leaving early, or failing, gives the connection back.
    for (let i = 0; i < 5; i += 1) {
      for await (const { id } of Task.select().orderBy('id').stream({ batchSize: 10 })) if (id === 15) break;
      await assert.rejects(async () => {
        for await (const r of Task.select().columns('nope').stream()) assert.fail(r);
      }, (err) => err.code === '42703');
    }
    assert.strictEqual(await Task.select().count(), 2500);

    // In a transaction it sees that transaction, and one left unread does not block its end.
    await pooledOrm.transaction(async () => {
      await Task.insert({ id: 9000, state: 'mine' });
      const rows = Task.select().orderBy('id', 'desc').stream({ batchSize: 10 });
      assert.strictEqual((await rows.next()).value.id, 9000);
      await assert.rejects(Task.select().count(), /read the stream to its end/);
    });
    assert.strictEqual((await Task.delete().where({ id: 9000 })).length, 1);

    const read = async (query) => {
      for await (const r of query.stream()) void r;
    };
    Task.hasMany('none', Task, { foreignKey: 'id' });
    await assert.rejects(read(Task.select().include('none')), /does not load relations/);
    await assert.rejects(read(Task.select().options({ timeout: 5 })), /no timeout/);
  });

  await run('a timeout or a signal cancels on the server', async () => {
    const slow = () => Task.select().crossJoin('task2').crossJoin('task3');
    await pooledOrm.raw('CREATE TABLE task2 (b INT)');
    await pooledOrm.raw('CREATE TABLE task3 (c INT)');
    await pooledOrm.raw('INSERT INTO task2 SELECT id FROM task');
    await pooledOrm.raw('INSERT INTO task3 SELECT id FROM task');
    const aborted = (err) => err.name === 'AbortError';
    const abortSoon = () => {
      const controller = new AbortController();
      setTimeout(() => controller.abort(), 50);
      return controller.signal;
    };
    await assert.rejects(slow().options({ timeout: 50 }).count(), (err) => err.code === 'ETIMEDOUT');
    await assert.rejects(slow().options({ signal: abortSoon() }).count(), aborted);
    const sql = 'SELECT count(*) FROM task CROSS JOIN task2 CROSS JOIN task3';
    await assert.rejects(pooledOrm.raw(sql, [], { signal: abortSoon() }), aborted);

    const done = AbortSignal.abort ? AbortSignal.abort() : abortSoon();
    await pause(80);
    const limited = [
      () => Task.insert({ id: 8000 }).options({ signal: done }),
      () => Task.insertMany([{ id: 8000 }]).options({ signal: done }),
      () => Task.upsert({ id: 1, state: 'no' }).options({ signal: done }),
      () => Task.update({ state: 'no' }).all().options({ signal: done }),
      () => Task.delete().all().options({ signal: done }),
      () => Task.select().options({ signal: done }).all(),
    ];
    for (const statement of limited) await assert.rejects(async () => statement(), aborted);
    assert.strictEqual(await Task.select().where({ state: { ne: 'no' } }).count(), 2500);

    // A stream stops while the server computes, and between two rows.
    await assert.rejects(async () => {
      for await (const r of Task.select().columns('id').crossJoin('task2').crossJoin('task3').orderBy('id').options({ signal: abortSoon() }).stream()) void r;
    }, aborted);
    const controller = new AbortController();
    let read = 0;
    await assert.rejects(async () => {
      for await (const r of Task.select().options({ signal: controller.signal }).stream({ batchSize: 10 })) {
        read += r ? 1 : 0;
        if (read === 5) controller.abort();
      }
    }, aborted);
    assert.strictEqual(read, 5);
    // Every connection still works.
    const counts = await Promise.all(Array.from({ length: 9 }, () => Task.select().count()));
    assert.deepStrictEqual(new Set(counts), new Set([2500]));
    for (const table of ['task2', 'task3', 'task']) await pooledOrm.model(table).dropTable();
  });
  await pooledOrm.close();

  await orm.close();
  server.stop();

  console.log(`\n${passed} passed, ${failed} failed`);
  if (failed > 0) process.exit(1);
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
