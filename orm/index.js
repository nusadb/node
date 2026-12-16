'use strict';

// nusadb-orm — a small, native ORM / query builder for NusaDB on the `nusadb` Node driver.
//
// Native by design: it emits NusaDB's own SQL (bare table names, `$n` parameters, a constant
// `LIMIT`, `RETURNING`, double-quoted identifiers) and decodes results into typed JS values using
// the protocol 1.1 per-column type metadata (`columnTypes`) the driver returns. No third-party
// database dialect or identity is involved.

const { AsyncLocalStorage } = require('async_hooks');
const { connect } = require('nusadb');

// A connection holds one transaction at a time, so everything an `Orm` sends goes through a scope:
// the connection itself (depth 0), or an open transaction or savepoint on it. `last` settles when
// the transactions started in the scope so far are over; what comes later in the scope waits for it.
const connectionScopes = new WeakMap();

/** The innermost transaction scope the running code was called from. */
const callerScope = new AsyncLocalStorage();

function connectionScope(conn) {
  let scope = connectionScopes.get(conn);
  if (!scope) {
    scope = { conn, depth: 0, finished: false, last: null, outer: null };
    connectionScopes.set(conn, scope);
  }
  return scope;
}

/** `scope`, or the nearest one around it whose transaction is still open. */
function openScope(scope) {
  let open = scope;
  while (open && open.finished) {
    open = open.outer;
  }
  return open || null;
}

/** Quote an SQL identifier (double-quote, doubling any embedded quote). */
function quoteIdent(name) {
  return `"${String(name).replace(/"/g, '""')}"`;
}

/**
 * Quote an SQL string literal (single-quote, doubling any embedded quote). Used for the migration
 * bookkeeping where the value is developer-authored (a migration version / timestamp), not user
 * input: a literal types unambiguously as TEXT and preserves the exact string, whereas a bound `$n`
 * param of an all-digits string (e.g. `'001'`) is type-inferred as an integer and would either be
 * rejected by a TEXT column or lose its leading zeros.
 */
function quoteString(value) {
  return `'${String(value).replace(/'/g, "''")}'`;
}

/** Decode a text cell into a JS value, preferring the server's column type, then the model's. */
function decodeCell(value, typeName) {
  if (value === null || value === undefined) {
    return null;
  }
  // The driver already decodes each cell to its natural JS type by the protocol 1.1 type tag, so an
  // already-typed value (number, boolean, BigInt, Date, Buffer, parsed JSON/array) passes straight
  // through. Only a raw string still needs decoding — the case for an untyped (1.0) server, where the
  // column type comes from the model's decode-fallback map instead.
  if (typeof value !== 'string') {
    return value;
  }
  switch (typeName) {
    case 'BOOL':
      return value === 'true';
    case 'INT': {
      // NusaDB INT is 64-bit. A JS number is exact only within the safe-integer range; beyond it a
      // Number would silently lose precision, so return a lossless BigInt there. Typical
      // ids/counts stay plain numbers; only genuinely 64-bit values become BigInt.
      const n = Number(value);
      return Number.isSafeInteger(n) ? n : BigInt(value);
    }
    case 'FLOAT':
      return Number(value);
    default:
      // TEXT / NUMERIC / DATE / TIME / TIMESTAMP / JSON / UUID / … stay as their text rendering.
      return value;
  }
}

/** A decimal text as its sign, significant digits and exponent, so equal values compare equal. */
function decimalParts(text) {
  const match = /^([+-]?)(\d*)\.?(\d*)(?:e([+-]?\d+))?$/i.exec(text);
  if (!match) {
    return null;
  }
  const [, sign, whole, fraction, exponent] = match;
  const digits = `${whole}${fraction}`.replace(/^0+/, '');
  const significant = digits.replace(/0+$/, '');
  if (!significant) {
    return '0';
  }
  const scale = Number(exponent || 0) - fraction.length + (digits.length - significant.length);
  return `${sign === '-' ? '-' : ''}${significant}e${scale}`;
}

/**
 * A sum as a JS number when the number holds it exactly; otherwise as a BigInt when it is whole and
 * as its decimal text when it is not, so that no digit is lost.
 */
function decodeSum(cell) {
  if (typeof cell !== 'string') {
    return cell;
  }
  const n = Number(cell);
  const exact = decimalParts(cell);
  if (exact === null) {
    return n; // NaN, Infinity
  }
  if (exact === decimalParts(String(n)) && (!Number.isInteger(n) || Number.isSafeInteger(n))) {
    return n;
  }
  return /^[+-]?\d+(\.0*)?$/.test(cell) ? BigInt(cell.split('.')[0]) : cell;
}

/** Turn a driver result into an array of typed plain objects keyed by column name. */
function rowsToObjects(result, model) {
  const { columns, columnTypes, rows } = result;
  return rows.map((row) => {
    const obj = {};
    for (let i = 0; i < columns.length; i += 1) {
      const name = columns[i];
      let type = columnTypes && columnTypes[i];
      if (!type && model && model.columns[name]) {
        type = String(specType(model.columns[name])).toUpperCase();
      }
      obj[name] = decodeCell(row[i], type);
    }
    return obj;
  });
}

// Comparison operators usable in a `where` spec object, mapped to their SQL form.
const COMPARATORS = { gt: '>', gte: '>=', lt: '<', lte: '<=', ne: '<>' };
const OPERATOR_KEYS = new Set([
  ...Object.keys(COMPARATORS),
  'in',
  'notIn',
  'like',
  'ilike',
  'between',
  'isNull',
]);

/** Is `spec` an operator object (`{ gt: 1 }`) rather than a plain equality value? */
function isOperatorSpec(spec) {
  if (spec === null || typeof spec !== 'object' || Array.isArray(spec) || spec instanceof Date) {
    return false;
  }
  const keys = Object.keys(spec);
  return keys.length > 0 && keys.every((k) => OPERATOR_KEYS.has(k));
}

/** Render `col <op> (list…)`, or the `empty` literal when the list is empty, appending params. */
function buildInList(col, op, values, empty, params) {
  const placeholders = (values || []).map((v) => {
    params.push(v);
    return `$${params.length}`;
  });
  return placeholders.length ? `${col} ${op} (${placeholders.join(', ')})` : empty;
}

/** Build the SQL for one column condition, appending any bound values to `params`. */
function buildCondition(column, spec, params) {
  const col = quoteIdent(column);
  if (!isOperatorSpec(spec)) {
    // Plain value: equality, or `IS NULL` when the value is null.
    if (spec === null || spec === undefined) {
      return `${col} IS NULL`;
    }
    params.push(spec);
    return `${col} = $${params.length}`;
  }
  const parts = [];
  for (const [op, val] of Object.entries(spec)) {
    if (op in COMPARATORS) {
      params.push(val);
      parts.push(`${col} ${COMPARATORS[op]} $${params.length}`);
    } else if (op === 'like' || op === 'ilike') {
      params.push(val);
      parts.push(`${col} ${op === 'ilike' ? 'ILIKE' : 'LIKE'} $${params.length}`);
    } else if (op === 'in') {
      // An empty `in` matches nothing.
      parts.push(buildInList(col, 'IN', val, 'FALSE', params));
    } else if (op === 'notIn') {
      // An empty `notIn` excludes nothing.
      parts.push(buildInList(col, 'NOT IN', val, 'TRUE', params));
    } else if (op === 'between') {
      params.push(val[0]);
      const lo = params.length;
      params.push(val[1]);
      parts.push(`${col} BETWEEN $${lo} AND $${params.length}`);
    } else if (op === 'isNull') {
      parts.push(val ? `${col} IS NULL` : `${col} IS NOT NULL`);
    }
  }
  return parts.join(' AND ');
}

/**
 * Build a boolean SQL expression for a condition map (the entries ANDed), appending bound values to
 * `params`. Besides column entries, two logical group keys are supported: `$or` / `$and`, each an
 * array of sub-maps combined with `OR` / `AND` and wrapped in parentheses — e.g.
 * `{ active: true, $or: [{ role: 'admin' }, { age: { gte: 18 } }] }`.
 *
 * An empty `$or` matches nothing, like an empty `in`: dropping it would widen the statement to every
 * row. For the same reason an `$or` alternative without a condition is an error.
 */
function buildClause(where, params) {
  const parts = [];
  for (const [key, val] of Object.entries(where || {})) {
    if (key === '$or' && val) {
      const sub = val.map((w) => buildClause(w, params));
      if (sub.some((clause) => !clause)) {
        throw new Error('nusadb-orm: an $or alternative has no condition, so it would match every row');
      }
      parts.push(sub.length ? `(${sub.join(' OR ')})` : 'FALSE');
    } else if (key === '$or' || key === '$and') {
      const sub = (val || []).map((w) => buildClause(w, params)).filter(Boolean);
      if (sub.length) {
        parts.push(`(${sub.join(' AND ')})`);
      }
    } else {
      parts.push(buildCondition(key, val, params));
    }
  }
  return parts.join(' AND ');
}

/**
 * Build a `WHERE` clause from a condition map, appending bound values to `params`. Each column entry
 * is either a plain value (equality; `null` → `IS NULL`) or an operator object, e.g.
 * `{ balance: { gt: 100 }, name: { like: 'a%' }, id: { in: [1, 2] }, age: { between: [18, 65] },
 * deleted: { isNull: true } }`; `$or`/`$and` group keys nest (see {@link buildClause}).
 */
function buildWhere(where, params) {
  const clause = buildClause(where, params);
  return clause ? ` WHERE ${clause}` : '';
}

/** The condition map of a builder after one more `.where()`: every call has to hold. */
function addWhere(current, added) {
  return current ? { $and: [current, added] } : added;
}

// Model column type → NusaDB DDL type (for createTable). Unknown types pass through upper-cased.
const DDL_TYPES = {
  int: 'INT',
  bigint: 'BIGINT',
  text: 'TEXT',
  bool: 'BOOL',
  boolean: 'BOOL',
  float: 'FLOAT',
  numeric: 'NUMERIC',
  timestamp: 'TIMESTAMP',
  date: 'DATE',
  time: 'TIME',
  uuid: 'UUID',
  json: 'JSON',
};

function ddlType(type) {
  return DDL_TYPES[String(type).toLowerCase()] || String(type).toUpperCase();
}

// Model column type → the canonical `data_type` that `information_schema.columns` reports for it, so
// a model column can be compared against the live table. Mirrors `DDL_TYPES` but in the catalog's
// spelling (e.g. a `BOOL` column reports as `boolean`, an `INT` column as `integer`).
const CATALOG_TYPES = {
  int: 'integer',
  bigint: 'bigint',
  text: 'text',
  bool: 'boolean',
  boolean: 'boolean',
  float: 'double precision',
  numeric: 'numeric',
  timestamp: 'timestamp without time zone',
  date: 'date',
  time: 'time without time zone',
  uuid: 'uuid',
  json: 'json',
};

/** The `information_schema.columns.data_type` a model column of `type` is expected to report as. */
function catalogType(type) {
  const t = String(type).toLowerCase();
  return CATALOG_TYPES[t] || t;
}

/** A column's declared type name, accepting either `'int'` or `{ type: 'int', ... }`. */
function specType(spec) {
  return typeof spec === 'string' ? spec : spec.type;
}

/** A stable string form of a key value, so a 64-bit `BigInt` id and a `Number` id match by value. */
function keyStr(value) {
  return typeof value === 'bigint' ? value.toString() : String(value);
}

/** Distinct non-null values of `key` across `rows`, preserving first-seen order (for an `IN` list). */
function distinctKeys(rows, key) {
  const seen = new Set();
  const out = [];
  for (const row of rows) {
    const v = row[key];
    if (v === null || v === undefined) {
      continue;
    }
    const k = keyStr(v);
    if (!seen.has(k)) {
      seen.add(k);
      out.push(v);
    }
  }
  return out;
}

/**
 * Attach a declared relation onto `rows` in place (NORM-v3, R43-B.01). One batched query per
 * relation — never one-per-row — so eager- and lazy-loading are both N+1-free:
 *
 * - `belongsTo`: collect the parents' foreign-key values, fetch the targets whose local key is
 *   `IN (...)`, and set `row[name]` to the matching target (or `null`).
 * - `hasMany` / `hasOne`: collect the parents' local-key values, fetch the targets whose foreign
 *   key is `IN (...)`, group them by that key, and set `row[name]` to the group (an array for
 *   `hasMany`, the first row or `null` for `hasOne`).
 *
 * We batch via `IN` rather than a `JOIN` deliberately: a `SELECT *` join would collide duplicate
 * column names across tables (both sides tend to have `id`), and multiple `hasMany` includes would
 * produce a cartesian result needing parent de-duplication. The `IN` form needs only the key column
 * names, reuses the existing typed-decoding select path, and avoids that whole bug class.
 */
async function attachRelation(model, rel, name, rows) {
  const target = rel.target;
  if (rel.kind === 'belongsTo') {
    const ids = distinctKeys(rows, rel.foreignKey);
    const byKey = new Map();
    if (ids.length) {
      const targets = await target.select().where({ [rel.localKey]: { in: ids } }).all();
      for (const t of targets) {
        byKey.set(keyStr(t[rel.localKey]), t);
      }
    }
    for (const row of rows) {
      const fk = row[rel.foreignKey];
      row[name] = fk === null || fk === undefined ? null : byKey.get(keyStr(fk)) || null;
    }
  } else {
    // hasMany / hasOne: the foreign key lives on the target rows.
    const ids = distinctKeys(rows, rel.localKey);
    const groups = new Map();
    if (ids.length) {
      const targets = await target.select().where({ [rel.foreignKey]: { in: ids } }).all();
      for (const t of targets) {
        const k = keyStr(t[rel.foreignKey]);
        const group = groups.get(k);
        if (group) {
          group.push(t);
        } else {
          groups.set(k, [t]);
        }
      }
    }
    for (const row of rows) {
      const group = groups.get(keyStr(row[rel.localKey])) || [];
      row[name] = rel.kind === 'hasOne' ? group[0] || null : group;
    }
  }
  return rows;
}

/** Reads. `all()` returns every matching row; `first()` returns one (or `null`). */
class SelectBuilder {
  constructor(model) {
    this.model = model;
    this._where = null;
    this._order = [];
    this._limit = null;
    this._offset = null;
    this._distinct = false;
    this._columns = null;
    this._rawColumns = false;
    this._joins = [];
    this._groupBy = [];
    this._having = [];
    this._setOps = [];
    this._include = [];
  }

  /** Keep the rows matching this condition map; a further call narrows the result (`AND`). */
  where(eq) {
    this._where = addWhere(this._where, eq);
    return this;
  }

  /**
   * Restrict the projection to these columns (default `*`). Accepts column names as varargs or an
   * array; each is quoted as an identifier. Use this with `.join()` so duplicate column names across
   * the joined tables don't collide when the result rows are keyed by column name.
   */
  columns(...cols) {
    this._columns = cols.flat();
    this._rawColumns = false;
    return this;
  }

  /**
   * Project raw SQL expressions verbatim (no quoting) — for aggregates and computed columns under
   * `.groupBy()`, e.g. `.selectRaw('category', 'count(*) AS n')`.
   */
  selectRaw(...exprs) {
    this._columns = exprs.flat();
    this._rawColumns = true;
    return this;
  }

  /** Emit `SELECT DISTINCT` so duplicate result rows are collapsed. */
  distinct() {
    this._distinct = true;
    return this;
  }

  /**
   * Add an `INNER JOIN <table> ON <on>`. The `on` fragment is raw SQL — reference columns with
   * table-qualified, quoted identifiers (e.g. `"orders"."user_id" = "users"."id"`) to avoid
   * ambiguity, and pair with `.columns()` to project specific columns when both sides share a name.
   * For declared model relationships prefer `.include()` (N+1-free), which is the ergonomic path.
   */
  join(table, on) {
    this._joins.push(`INNER JOIN ${quoteIdent(table)} ON ${on}`);
    return this;
  }

  /** Add a `LEFT JOIN <table> ON <on>` (see {@link join} for the `on` form). */
  leftJoin(table, on) {
    this._joins.push(`LEFT JOIN ${quoteIdent(table)} ON ${on}`);
    return this;
  }

  /** Add a `RIGHT JOIN <table> ON <on>` (see {@link join} for the `on` form). */
  rightJoin(table, on) {
    this._joins.push(`RIGHT JOIN ${quoteIdent(table)} ON ${on}`);
    return this;
  }

  /** Add a `FULL JOIN <table> ON <on>` (see {@link join} for the `on` form). */
  fullJoin(table, on) {
    this._joins.push(`FULL JOIN ${quoteIdent(table)} ON ${on}`);
    return this;
  }

  /** Add a `CROSS JOIN <table>` (cartesian product; no `ON` clause). */
  crossJoin(table) {
    this._joins.push(`CROSS JOIN ${quoteIdent(table)}`);
    return this;
  }

  /**
   * Eager-load one or more declared relations on each result row (NORM-v3, R43-B.01). Accepts
   * relation names as varargs or an array: `.include('orders')` / `.include('orders', 'profile')`.
   * Each relation is fetched with a single batched query (N+1-free).
   */
  include(...names) {
    this._include.push(...names.flat());
    return this;
  }

  orderBy(column, direction = 'asc') {
    this._order.push([column, String(direction).toUpperCase() === 'DESC' ? 'DESC' : 'ASC']);
    return this;
  }

  limit(n) {
    this._limit = n;
    return this;
  }

  offset(n) {
    this._offset = n;
    return this;
  }

  /** Group rows by these columns (`GROUP BY`); pair with `.selectRaw()` to project the aggregates. */
  groupBy(...cols) {
    this._groupBy = cols.flat();
    return this;
  }

  /**
   * Add a `HAVING` predicate over the grouped rows (ANDed). `fragment` is raw SQL referencing an
   * aggregate; use `?` for each bound value, supplied in `params`, e.g.
   * `.having('count(*) >= ?', [2])` or a constant `.having('sum(qty) > 0')`.
   */
  having(fragment, params = []) {
    this._having.push({ fragment, params });
    return this;
  }

  /**
   * Combine with another `select()` query via `UNION` (duplicates removed). `orderBy`/`limit`/
   * `offset` on this builder apply to the whole combined result; on `other` they apply to `other`.
   */
  union(other) {
    this._setOps.push(['UNION', other]);
    return this;
  }

  /** Combine via `UNION ALL` (duplicates kept). */
  unionAll(other) {
    this._setOps.push(['UNION ALL', other]);
    return this;
  }

  /**
   * Rows present in both queries (`INTERSECT`). As in SQL it binds tighter than the other set
   * operations: `a.union(b).intersect(c)` is `a` with the rows `b` and `c` share. For the rows the
   * union shares with `c`, write `c.intersect(a.union(b))`.
   */
  intersect(other) {
    this._setOps.push(['INTERSECT', other]);
    return this;
  }

  /** Rows in this query but not in `other` (`EXCEPT`). */
  except(other) {
    this._setOps.push(['EXCEPT', other]);
    return this;
  }

  /**
   * The shared ` FROM <table> [joins] [WHERE ...]` fragment of `all()`, `count()`, and the aggregate
   * terminals; appends any bound `where` values to `params`.
   */
  _fromAndWhere(params) {
    let sql = ` FROM ${quoteIdent(this.model.table)}`;
    for (const j of this._joins) {
      sql += ` ${j}`;
    }
    sql += buildWhere(this._where, params);
    return sql;
  }

  /**
   * Render the core `SELECT … FROM … WHERE … GROUP BY … HAVING …` (no set-ops / `ORDER BY` /
   * `LIMIT` / `OFFSET`), appending its bound values to the shared `params` array so a set-operation
   * operand's placeholders number continuously after the outer query's.
   */
  _buildCore(params) {
    let cols = '*';
    if (this._columns && this._columns.length) {
      cols = this._columns.map((c) => (this._rawColumns ? c : quoteIdent(c))).join(', ');
    }
    let sql = `SELECT ${this._distinct ? 'DISTINCT ' : ''}${cols}`;
    sql += this._fromAndWhere(params);
    if (this._groupBy.length) {
      sql += ` GROUP BY ${this._groupBy.map(quoteIdent).join(', ')}`;
    }
    if (this._having.length) {
      const rendered = this._having.map((h) => {
        let i = 0;
        return h.fragment.replace(/\?/g, () => {
          params.push(h.params[i]);
          i += 1;
          return `$${params.length}`;
        });
      });
      sql += ` HAVING ${rendered.join(' AND ')}`;
    }
    return sql;
  }

  /** {@link _buildCore} combined with the set-operation operands, each with clauses of its own. */
  _buildCombined(params) {
    let sql = this._buildCore(params);
    for (const [op, other] of this._setOps) {
      const ownClauses =
        other._setOps.length || other._order.length || other._limit != null || other._offset != null;
      sql += ` ${op} ${ownClauses ? `(${other._buildQuery(params)})` : other._buildCore(params)}`;
    }
    return sql;
  }

  /** The whole query: {@link _buildCombined} with `ORDER BY` / `LIMIT` / `OFFSET`. */
  _buildQuery(params) {
    let sql = this._buildCombined(params);
    if (this._order.length) {
      const order = this._order.map(([c, d]) => `${quoteIdent(c)} ${d}`).join(', ');
      sql += ` ORDER BY ${order}`;
    }
    if (this._limit != null) {
      // NusaDB requires a constant LIMIT/OFFSET: inline the integers (they are not user data).
      sql += ` LIMIT ${Number(this._limit)}`;
    }
    if (this._offset != null) {
      sql += ` OFFSET ${Number(this._offset)}`;
    }
    return sql;
  }

  async all() {
    const params = [];
    const sql = this._buildQuery(params);
    const res = await this.model.orm.raw(sql, params);
    const objs = rowsToObjects(res, this.model);
    for (const name of this._include) {
      const rel = this.model.relations[name];
      if (!rel) {
        throw new Error(`unknown relation '${name}' on model '${this.model.table}'`);
      }
      await attachRelation(this.model, rel, name, objs);
    }
    return objs;
  }

  async first() {
    this._limit = 1;
    const rows = await this.all();
    return rows.length ? rows[0] : null;
  }

  /**
   * Run an aggregate `SELECT <expr> FROM ...` over the rows of this query and return the first cell.
   * `orderBy`/`limit`/`offset` do not count: a page and its total come from the same builder.
   */
  async _aggregate(expr) {
    const params = [];
    let from;
    if (this._distinct || this._groupBy.length || this._having.length || this._setOps.length) {
      // These decide which rows there are, so aggregate over the query instead of the table.
      const query = Object.create(this);
      if (!this._columns && this._groupBy.length) {
        query._columns = this._groupBy;
      }
      from = ` FROM (${query._buildCombined(params)}) AS selected`;
    } else {
      from = this._fromAndWhere(params);
    }
    const sql = `SELECT ${expr}${from}`;
    const res = await this.model.orm.raw(sql, params);
    if (!res.rows.length) {
      return { cell: null, type: null };
    }
    return { cell: res.rows[0][0], type: res.columnTypes && res.columnTypes[0] };
  }

  /** Count the rows of this query, without its `limit`/`offset`. Returns a JS number. */
  async count() {
    const { cell } = await this._aggregate('count(*)');
    return cell == null ? 0 : Number(cell);
  }

  /**
   * Sum of `column`, or `null` when there are no rows. It is a number when a number holds it
   * exactly; a larger whole sum is a BigInt and a longer decimal one its text.
   */
  async sum(column) {
    const { cell } = await this._aggregate(`sum(${quoteIdent(column)})`);
    return cell == null ? null : decodeSum(cell);
  }

  /** Arithmetic mean of `column` as the nearest number, or `null` when there are no rows. */
  async avg(column) {
    const { cell } = await this._aggregate(`avg(${quoteIdent(column)})`);
    return cell == null ? null : Number(cell);
  }

  /** Minimum of `column` (typed by the server's column type), or `null` when there are no rows. */
  async min(column) {
    const { cell, type } = await this._aggregate(`min(${quoteIdent(column)})`);
    return cell == null ? null : decodeCell(cell, type);
  }

  /** Maximum of `column` (typed by the server's column type), or `null` when there are no rows. */
  async max(column) {
    const { cell, type } = await this._aggregate(`max(${quoteIdent(column)})`);
    return cell == null ? null : decodeCell(cell, type);
  }
}

/** Base for the write builders: awaitable (thenable) so `await Model.insert(...)` runs the query. */
class Writable {
  then(onFulfilled, onRejected) {
    return this._run().then(onFulfilled, onRejected);
  }
}

/**
 * Base for `update()` / `delete()`. Without a condition they would change the whole table, which is
 * more often a forgotten `.where()` than meant, so that has to be asked for with `.all()`.
 */
class FilteredWrite extends Writable {
  constructor(model) {
    super();
    this.model = model;
    this._where = null;
    this._all = false;
  }

  /** Change the rows matching this condition map; a further call narrows them (`AND`). */
  where(eq) {
    this._where = addWhere(this._where, eq);
    return this;
  }

  /** Allow the statement to run without a condition, on every row of the table. */
  all() {
    this._all = true;
    return this;
  }

  /** The `WHERE` clause, or an error when there is no condition and no `.all()`. */
  _buildFilter(params) {
    const clause = buildWhere(this._where, params);
    if (!clause && !this._all) {
      throw new Error(
        `nusadb-orm: this would change every row of '${this.model.table}'; add a where() condition, or all() if that is meant`
      );
    }
    return clause;
  }
}

class InsertBuilder extends Writable {
  constructor(model, data) {
    super();
    this.model = model;
    this.data = data;
  }

  async _run() {
    const cols = Object.keys(this.data);
    const params = cols.map((c) => this.data[c]);
    const placeholders = cols.map((_, i) => `$${i + 1}`);
    const sql =
      `INSERT INTO ${quoteIdent(this.model.table)} (${cols.map(quoteIdent).join(', ')}) ` +
      `VALUES (${placeholders.join(', ')}) RETURNING *`;
    const res = await this.model.orm.raw(sql, params);
    const objs = rowsToObjects(res, this.model);
    return objs.length ? objs[0] : null;
  }
}

class UpdateBuilder extends FilteredWrite {
  constructor(model, data) {
    super(model);
    this.data = data;
  }

  async _run() {
    const params = [];
    const sets = Object.keys(this.data).map((c) => {
      params.push(this.data[c]);
      return `${quoteIdent(c)} = $${params.length}`;
    });
    let sql = `UPDATE ${quoteIdent(this.model.table)} SET ${sets.join(', ')}`;
    sql += this._buildFilter(params);
    sql += ' RETURNING *';
    const res = await this.model.orm.raw(sql, params);
    return rowsToObjects(res, this.model);
  }
}

class DeleteBuilder extends FilteredWrite {
  async _run() {
    const params = [];
    let sql = `DELETE FROM ${quoteIdent(this.model.table)}`;
    sql += this._buildFilter(params);
    sql += ' RETURNING *';
    const res = await this.model.orm.raw(sql, params);
    return rowsToObjects(res, this.model);
  }
}

/** A table mapping: its name plus a `{ column: type }` map used as a decode fallback. */
class Model {
  constructor(orm, table, columns) {
    this.orm = orm;
    this.table = table;
    this.columns = columns || {};
    this.relations = {};
  }

  select() {
    return new SelectBuilder(this);
  }

  /**
   * Declare a `belongsTo` relation (NORM-v3, R43-B.01): this model's `foreignKey` references the
   * `target` model's `localKey` (default `'id'`). Eager-load it with `.select().include(name)` or
   * lazily with `model.loadRelated(rows, name)`. Returns `this` for chaining.
   */
  belongsTo(name, target, opts = {}) {
    if (!opts.foreignKey) {
      throw new Error(`belongsTo('${name}') requires { foreignKey }`);
    }
    this.relations[name] = {
      kind: 'belongsTo',
      target,
      foreignKey: opts.foreignKey,
      localKey: opts.localKey || 'id',
    };
    return this;
  }

  /**
   * Declare a `hasMany` relation (NORM-v3, R43-B.01): the `target` model's `foreignKey` references
   * this model's `localKey` (default `'id'`). The loaded value is an array. Returns `this`.
   */
  hasMany(name, target, opts = {}) {
    if (!opts.foreignKey) {
      throw new Error(`hasMany('${name}') requires { foreignKey }`);
    }
    this.relations[name] = {
      kind: 'hasMany',
      target,
      foreignKey: opts.foreignKey,
      localKey: opts.localKey || 'id',
    };
    return this;
  }

  /** Declare a `hasOne` relation (NORM-v3, R43-B.01): like `hasMany` but the value is one row or `null`. */
  hasOne(name, target, opts = {}) {
    if (!opts.foreignKey) {
      throw new Error(`hasOne('${name}') requires { foreignKey }`);
    }
    this.relations[name] = {
      kind: 'hasOne',
      target,
      foreignKey: opts.foreignKey,
      localKey: opts.localKey || 'id',
    };
    return this;
  }

  /**
   * Lazily load a declared relation onto already-fetched row(s), in place (NORM-v3, R43-B.01).
   * Accepts a single row or an array; one batched query covers them all (N+1-free). Returns the
   * same row(s) for convenience.
   */
  async loadRelated(rowsOrRow, name) {
    const rel = this.relations[name];
    if (!rel) {
      throw new Error(`unknown relation '${name}' on model '${this.table}'`);
    }
    const rows = Array.isArray(rowsOrRow) ? rowsOrRow : [rowsOrRow];
    await attachRelation(this, rel, name, rows);
    return rowsOrRow;
  }

  /** The `CREATE TABLE` SQL for this model's columns (see {@link createTable}). */
  createTableSql(options = {}) {
    const defs = [];
    const pks = [];
    for (const [name, raw] of Object.entries(this.columns)) {
      const spec = typeof raw === 'string' ? { type: raw } : raw;
      let def = `${quoteIdent(name)} ${ddlType(spec.type)}`;
      if (spec.notNull || spec.primaryKey) {
        def += ' NOT NULL';
      }
      defs.push(def);
      if (spec.primaryKey) {
        pks.push(quoteIdent(name));
      }
    }
    if (pks.length) {
      defs.push(`PRIMARY KEY (${pks.join(', ')})`);
    }
    const ifNotExists = options.ifNotExists ? 'IF NOT EXISTS ' : '';
    return `CREATE TABLE ${ifNotExists}${quoteIdent(this.table)} (${defs.join(', ')})`;
  }

  /**
   * Create the table from the model's column definitions (R&I NORM-v2). Each column is `'int'` or
   * `{ type, notNull, primaryKey }`; a `primaryKey` (or `notNull`) column is `NOT NULL`, and the
   * primary-key columns form a `PRIMARY KEY (...)`. Pass `{ ifNotExists: true }` to skip if present.
   */
  async createTable(options = {}) {
    await this.orm.raw(this.createTableSql(options));
  }

  /**
   * Compare the model's declared columns against the live table via `information_schema` (NORM-v3,
   * R43-B.04). Returns `{ exists, missing, extra, mismatched }`: `missing` are model columns absent
   * from the table (candidates for `ADD COLUMN`), `extra` are live columns not in the model, and
   * `mismatched` are columns whose live `data_type` differs from the model's. Only additive changes
   * are ever generated automatically (see {@link migrationPlan}); drops and type changes are
   * reported for a human to decide, since they can lose data.
   */
  async diffSchema() {
    const res = await this.orm.raw(
      'SELECT column_name, data_type, is_nullable FROM information_schema.columns ' +
        `WHERE table_name = ${quoteString(this.table)} ORDER BY ordinal_position`
    );
    const live = new Map();
    for (const row of res.rows) {
      live.set(String(row[0]), {
        dataType: String(row[1]).toLowerCase(),
        nullable: String(row[2]).toUpperCase() === 'YES',
      });
    }
    const missing = [];
    const mismatched = [];
    for (const [name, raw] of Object.entries(this.columns)) {
      const spec = typeof raw === 'string' ? { type: raw } : raw;
      const col = live.get(name);
      if (!col) {
        missing.push({ name, spec });
      } else if (col.dataType !== catalogType(spec.type)) {
        mismatched.push({ name, modelType: catalogType(spec.type), liveType: col.dataType });
      }
    }
    const extra = [...live.keys()].filter(
      (name) => !Object.prototype.hasOwnProperty.call(this.columns, name)
    );
    return { exists: live.size > 0, missing, extra, mismatched };
  }

  /**
   * Build the additive migration statements that bring the live table in line with the model
   * (NORM-v3, R43-B.04): a `CREATE TABLE` when the table is absent, otherwise an `ADD COLUMN` per
   * missing column. A missing `NOT NULL` column is added **nullable** on an existing table (adding a
   * `NOT NULL` column without a default would fail on a populated table); the `relaxedNotNull` list
   * names those so a follow-up backfill + constraint can be done deliberately. Drops (`diff.extra`)
   * and type changes (`diff.mismatched`) are never emitted. Returns `{ statements, diff,
   * relaxedNotNull }`.
   */
  async migrationPlan() {
    const diff = await this.diffSchema();
    const statements = [];
    const relaxedNotNull = [];
    if (!diff.exists) {
      statements.push(this.createTableSql());
    } else {
      for (const { name, spec } of diff.missing) {
        const stmt = `ALTER TABLE ${quoteIdent(this.table)} ADD COLUMN ${quoteIdent(name)} ${ddlType(spec.type)}`;
        if (spec.notNull || spec.primaryKey) {
          relaxedNotNull.push(name);
        }
        statements.push(stmt);
      }
    }
    return { statements, diff, relaxedNotNull };
  }

  /**
   * Apply the additive {@link migrationPlan} (create the table or add missing columns) and return
   * `{ applied, diff, relaxedNotNull }` where `applied` is the statements that ran. A no-op (empty
   * `applied`) when the table already matches the model's columns.
   */
  async syncSchema() {
    const { statements, diff, relaxedNotNull } = await this.migrationPlan();
    for (const stmt of statements) {
      await this.orm.raw(stmt);
    }
    return { applied: statements, diff, relaxedNotNull };
  }

  /** Drop the table. Pass `{ ifExists: true }` to make it a no-op when absent. */
  async dropTable(options = {}) {
    const ifExists = options.ifExists ? 'IF EXISTS ' : '';
    await this.orm.raw(`DROP TABLE ${ifExists}${quoteIdent(this.table)}`);
  }

  insert(data) {
    return new InsertBuilder(this, data);
  }

  update(data) {
    return new UpdateBuilder(this, data);
  }

  delete() {
    return new DeleteBuilder(this);
  }
}

/** The ORM, bound to one NusaDB connection. */
class Orm {
  constructor(conn) {
    this.conn = conn;
  }

  /** Open a connection and return an `Orm` for it. */
  static async connect(options) {
    return new Orm(await connect(options));
  }

  /** Define a model over a table. `columns` is an optional `{ name: type }` decode-fallback map. */
  model(table, columns) {
    return new Model(this, table, columns);
  }

  /**
   * Run a raw SQL statement (escape hatch); returns the driver result. While a transaction is open,
   * a statement from outside it waits for its end, so that it does not become part of it.
   */
  raw(sql, params) {
    const { last } = this._scope();
    const send = () => this.conn.query(sql, params);
    return last ? last.then(send) : send();
  }

  /**
   * Run `work` inside a transaction: `BEGIN`, then `COMMIT` on success or `ROLLBACK` if `work`
   * throws (the error is re-raised). `work` receives an `Orm` bound to the transaction; what it
   * runs through this `Orm` and its models belongs to the transaction as well.
   *
   * A transaction started inside `work` is a savepoint of it: it can fail on its own, and is undone
   * with the outer one. A transaction started elsewhere meanwhile waits for this one to end, since
   * both share one connection.
   */
  transaction(work) {
    const scope = this._scope();
    const run = () => this._runTransaction(scope, work);
    const result = scope.last ? scope.last.then(run) : run();
    const settled = result.then(
      () => {},
      () => {}
    );
    scope.last = settled;
    settled.then(() => {
      if (scope.last === settled) {
        scope.last = null;
      }
    });
    return result;
  }

  /** The scope a statement belongs to: the innermost open transaction of this `Orm` or its caller. */
  _scope() {
    let found = connectionScope(this.conn);
    const consider = (scope) => {
      if (scope && scope.conn === this.conn && scope.depth > found.depth) {
        found = scope;
      }
    };
    consider(openScope(this._transaction));
    for (let s = openScope(callerScope.getStore()); s; s = openScope(s.outer)) {
      consider(s);
    }
    return found;
  }

  async _runTransaction(parent, work) {
    const nested = parent.depth > 0;
    const savepoint = `orm_savepoint_${parent.depth}`;
    const scope = {
      conn: this.conn,
      depth: parent.depth + 1,
      finished: false,
      last: null,
      outer: openScope(callerScope.getStore()),
    };
    const tx = Object.create(this, { _transaction: { value: scope } });
    await this.conn.query(nested ? `SAVEPOINT ${savepoint}` : 'BEGIN');
    try {
      let result;
      try {
        // Awaited inside the scope: a write builder that `work` returns only runs once awaited.
        result = await callerScope.run(scope, async () => await work(tx));
      } finally {
        // `work` may have given up on a nested transaction that still runs: let it end in here.
        while (scope.last) {
          await scope.last;
        }
        scope.finished = true;
      }
      // When a statement failed and `work` went on, the server refuses the RELEASE, and answers the
      // COMMIT with a rollback.
      const failed = nested
        ? await this.conn.query(`RELEASE SAVEPOINT ${savepoint}`).then(
            () => false,
            (err) => {
              if (err.code === '25P02') return true;
              throw err;
            }
          )
        : (await this.conn.query('COMMIT')).command === 'ROLLBACK';
      if (failed) {
        throw new Error('nusadb-orm: a statement of the transaction failed, so it was rolled back');
      }
      return result;
    } catch (err) {
      const undo = nested
        ? [`ROLLBACK TO SAVEPOINT ${savepoint}`, `RELEASE SAVEPOINT ${savepoint}`]
        : ['ROLLBACK'];
      for (const sql of undo) {
        await this.conn.query(sql).catch(() => {});
      }
      throw err;
    }
  }

  /** Close the underlying connection. */
  async close() {
    await this.conn.close();
  }
}

/**
 * Versioned schema migrations (NORM-v3, R43-B.02). A migration is `{ version, up, down? }`: `version`
 * is a string identifier (use a sortable, non-purely-numeric form such as `'0001_create_users'` —
 * the runner applies migrations in ascending `version` order), `up(orm)` applies the change, and the
 * optional `down(orm)` reverses it. Both callbacks receive a transactional ORM, so a migration that
 * throws midway is rolled back as a unit. Applied versions are recorded in a bookkeeping table
 * (default `schema_migrations`) so `migrate()` is idempotent — already-applied migrations are
 * skipped.
 *
 * The bookkeeping table name must not start with the reserved `nusadb_` system-catalog prefix.
 */
class Migrator {
  constructor(orm, migrations, options = {}) {
    this.orm = orm;
    this.table = options.table || 'schema_migrations';
    if (/^nusadb_/i.test(this.table)) {
      throw new Error(`migration table '${this.table}' must not use the reserved 'nusadb_' prefix`);
    }
    const seen = new Set();
    for (const m of migrations || []) {
      if (!m || typeof m.version !== 'string' || m.version === '') {
        throw new Error('each migration needs a non-empty string `version`');
      }
      if (typeof m.up !== 'function') {
        throw new Error(`migration '${m.version}' needs an up() function`);
      }
      if (seen.has(m.version)) {
        throw new Error(`duplicate migration version '${m.version}'`);
      }
      seen.add(m.version);
    }
    // Apply in ascending version order, deterministically, regardless of array order.
    this.migrations = [...(migrations || [])].sort((a, b) => {
      if (a.version < b.version) return -1;
      return a.version > b.version ? 1 : 0;
    });
  }

  /** Create the bookkeeping table if absent (idempotent). */
  async _ensureTable() {
    await this.orm.raw(
      `CREATE TABLE IF NOT EXISTS ${quoteIdent(this.table)} ` +
        `(version TEXT NOT NULL, applied_at TEXT NOT NULL, PRIMARY KEY (version))`
    );
  }

  /** The set of already-applied versions (ensures the bookkeeping table first). */
  async _appliedVersions() {
    await this._ensureTable();
    const res = await this.orm.raw(`SELECT version FROM ${quoteIdent(this.table)}`);
    return new Set(res.rows.map((r) => String(r[0])));
  }

  /** Apply every pending migration in version order. Returns the versions applied this run. */
  async migrate() {
    const applied = await this._appliedVersions();
    const ran = [];
    for (const m of this.migrations) {
      if (applied.has(m.version)) {
        continue;
      }
      await this.orm.transaction(async (tx) => {
        await m.up(tx);
        await tx.raw(
          `INSERT INTO ${quoteIdent(this.table)} (version, applied_at) ` +
            `VALUES (${quoteString(m.version)}, ${quoteString(new Date().toISOString())})`
        );
      });
      ran.push(m.version);
    }
    return ran;
  }

  /**
   * Roll back the last `steps` applied migrations (default 1), newest first, running each `down()`.
   * Returns the versions rolled back. Throws if a migration to roll back has no `down()`.
   */
  async rollback(steps = 1) {
    const applied = await this._appliedVersions();
    const appliedInOrder = this.migrations.filter((m) => applied.has(m.version));
    const toRollback = appliedInOrder.slice(-steps).reverse();
    const done = [];
    for (const m of toRollback) {
      if (typeof m.down !== 'function') {
        throw new Error(`migration '${m.version}' has no down() — cannot roll back`);
      }
      await this.orm.transaction(async (tx) => {
        await m.down(tx);
        await tx.raw(
          `DELETE FROM ${quoteIdent(this.table)} WHERE version = ${quoteString(m.version)}`
        );
      });
      done.push(m.version);
    }
    return done;
  }

  /** Each known migration with whether it has been applied, in version order. */
  async status() {
    const applied = await this._appliedVersions();
    return this.migrations.map((m) => ({ version: m.version, applied: applied.has(m.version) }));
  }
}

module.exports = { Orm, Model, Migrator, quoteIdent, quoteString };
