'use strict';

// nusadb-orm — a small, native ORM / query builder for NusaDB on the `nusadb` Node driver.
//
// Native by design: it emits NusaDB's own SQL (bare table names, `$n` parameters, a constant
// `LIMIT`, `RETURNING`, double-quoted identifiers) and decodes results into typed JS values using
// the protocol 1.1 per-column type metadata (`columnTypes`) the driver returns. No third-party
// database dialect or identity is involved.

const { AsyncLocalStorage } = require('async_hooks');
const { connect, Pool } = require('nusadb');

// A connection holds one transaction at a time, so everything an `Orm` sends goes through a scope:
// its source, which is the connection or the pool it was made with (depth 0), or an open transaction
// or savepoint. `last` settles when the transactions started in the scope so far are over; what comes
// later in the scope waits for it. A pool's own scope has no connection, and nothing waits in it.
const sourceScopes = new WeakMap();

/** The innermost transaction scope the running code was called from. */
const callerScope = new AsyncLocalStorage();

function sourceScope(source) {
  let scope = sourceScopes.get(source);
  if (!scope) {
    const conn = isPool(source) ? null : source;
    scope = {
      source,
      conn,
      depth: 0,
      finished: false,
      last: null,
      streams: new Set(),
      parent: null,
      outer: null,
    };
    sourceScopes.set(source, scope);
  }
  return scope;
}

function isPool(source) {
  return typeof source.acquire === 'function';
}

/** `scope`, or the nearest one along `link` whose transaction is still open. */
function openScope(scope, link) {
  let open = scope;
  while (open && open.finished) {
    open = open[link];
  }
  return open || null;
}

function isWithin(scope, ancestor) {
  for (let s = scope; s; s = s.parent) {
    if (s === ancestor) {
      return true;
    }
  }
  return false;
}

const ISOLATION_LEVELS = ['read uncommitted', 'read committed', 'repeatable read', 'serializable'];

/** The `BEGIN` for the options of a transaction. */
function beginSql({ isolation, readOnly } = {}) {
  let begin = 'BEGIN';
  if (isolation !== undefined) {
    const level = String(isolation).toLowerCase();
    if (!ISOLATION_LEVELS.includes(level)) {
      throw new TypeError(`nusadb-orm: unknown isolation level '${isolation}'`);
    }
    begin += ` ISOLATION LEVEL ${level.toUpperCase()}`;
  }
  if (readOnly !== undefined) {
    begin += readOnly ? ' READ ONLY' : ' READ WRITE';
  }
  return begin;
}

// Parameters sent in one statement. The protocol allows 65535; smaller statements take less memory
// at a time and are not slower per row.
const MAX_PARAMS = 10000;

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

/** Quote a table name, with its schema when it has one. */
function quoteTable(table, schema) {
  return schema ? `${quoteIdent(schema)}.${quoteIdent(table)}` : quoteIdent(table);
}

/** Split `table.column` when it names one of `tables`; any other name is a plain column. */
function splitColumn(name, tables) {
  const text = String(name);
  const table = tables.find((t) => text.startsWith(`${t}.`) && text.length > t.length + 1);
  return table === undefined ? { column: text } : { table, column: text.slice(table.length + 1) };
}

/** A piece of SQL to be used as it is, such as the default `sql('now()')`. */
class SqlExpression {
  constructor(text) {
    this.text = String(text);
  }
}

function sql(text) {
  return new SqlExpression(text);
}

/** A column default as SQL: an `sql()` expression, or a value written as a literal. */
function defaultSql(name, value, type) {
  if (value instanceof SqlExpression) {
    return value.text;
  }
  if (value === null) {
    return 'NULL';
  }
  if (/^jsonb?$/i.test(type)) {
    return quoteString(JSON.stringify(value));
  }
  if (typeof value === 'boolean') {
    return value ? 'TRUE' : 'FALSE';
  }
  if (typeof value === 'bigint' || Number.isFinite(value)) {
    return String(value);
  }
  if (typeof value === 'string') {
    return quoteString(value);
  }
  throw new TypeError(`nusadb-orm: the default of column '${name}' has no literal form; write it with sql()`);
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
function buildCondition(column, spec, params, quoteColumn) {
  const col = quoteColumn(column);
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
function buildClause(where, params, quoteColumn) {
  const parts = [];
  for (const [key, val] of Object.entries(where || {})) {
    if (key === '$or' && val) {
      const sub = val.map((w) => buildClause(w, params, quoteColumn));
      if (sub.some((clause) => !clause)) {
        throw new Error('nusadb-orm: an $or alternative has no condition, so it would match every row');
      }
      parts.push(sub.length ? `(${sub.join(' OR ')})` : 'FALSE');
    } else if (key === '$or' || key === '$and') {
      const sub = (val || []).map((w) => buildClause(w, params, quoteColumn)).filter(Boolean);
      if (sub.length) {
        parts.push(`(${sub.join(' AND ')})`);
      }
    } else {
      parts.push(buildCondition(key, val, params, quoteColumn));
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
function buildWhere(where, params, quoteColumn) {
  const clause = buildClause(where, params, quoteColumn);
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
  int4: 'integer',
  bigint: 'bigint',
  int8: 'bigint',
  int2: 'smallint',
  bool: 'boolean',
  float: 'double precision',
  float8: 'double precision',
  double: 'double precision',
  float4: 'real',
  decimal: 'numeric',
  varchar: 'character varying',
  char: 'character',
  varbit: 'bit varying',
  timestamp: 'timestamp without time zone',
  timestamptz: 'timestamp with time zone',
  time: 'time without time zone',
  timetz: 'time with time zone',
};

/** The `information_schema.columns.data_type` a model column of `type` is expected to report as. */
function catalogType(type) {
  // The catalog reports a length or precision in columns of its own, and any array as `ARRAY`.
  const t = String(type).toLowerCase().replace(/\([^)]*\)/g, ' ').replace(/\s+/g, ' ').trim();
  return t.endsWith(']') ? 'array' : CATALOG_TYPES[t] || t;
}

/** Whether a model column is `NOT NULL` in the database, which a key, identity or serial column always is. */
function isNotNull(spec) {
  return Boolean(
    spec.notNull || spec.primaryKey || spec.identity || /^(small|big)?serial$/i.test(String(spec.type).trim())
  );
}

/** A column's declared type name, accepting either `'int'` or `{ type: 'int', ... }`. */
function specType(spec) {
  return typeof spec === 'string' ? spec : spec.type;
}

const FOREIGN_KEY_ACTIONS = ['no action', 'restrict', 'cascade', 'set null', 'set default'];

/** The `REFERENCES` clause of a column; `references` is a table name, a model, or an object. */
function referencesSql(references) {
  const ref =
    typeof references === 'string' || references instanceof Model ? { table: references } : references;
  const table = ref.table instanceof Model ? ref.table._tableSql() : quoteTable(ref.table, ref.schema);
  let clause = `REFERENCES ${table} (${quoteIdent(ref.column || 'id')})`;
  for (const [event, action] of [['DELETE', ref.onDelete], ['UPDATE', ref.onUpdate]]) {
    if (action === undefined) {
      continue;
    }
    if (!FOREIGN_KEY_ACTIONS.includes(String(action).toLowerCase())) {
      throw new TypeError(`nusadb-orm: unknown foreign key action '${action}'`);
    }
    clause += ` ON ${event} ${action.toUpperCase()}`;
  }
  return clause;
}

/** The definition of one column, for `CREATE TABLE` and `ADD COLUMN`. */
function columnSql(name, spec, notNull) {
  let def = `${quoteIdent(name)} ${ddlType(spec.type)}`;
  if (spec.identity) {
    const mode = spec.identity === true ? 'always' : String(spec.identity).toLowerCase();
    if (mode !== 'always' && mode !== 'by default') {
      throw new TypeError(`nusadb-orm: unknown identity '${spec.identity}' of column '${name}'`);
    }
    def += ` GENERATED ${mode.toUpperCase()} AS IDENTITY`;
  }
  if (notNull) {
    def += ' NOT NULL';
  }
  if (spec.default !== undefined) {
    def += ` DEFAULT ${defaultSql(name, spec.default, spec.type)}`;
  }
  if (spec.unique) {
    def += ' UNIQUE';
  }
  if (spec.references) {
    def += ` ${referencesSql(spec.references)}`;
  }
  return def;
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
async function attachRelation(rel, name, rows, options) {
  const target = rel.target;
  if (rel.kind === 'belongsToMany') {
    await attachThrough(rel, name, rows, options);
    return rows;
  }
  if (rel.kind === 'belongsTo') {
    const ids = distinctKeys(rows, rel.foreignKey);
    const byKey = new Map();
    if (ids.length) {
      const targets = await selectByKeys(target, rel.localKey, ids, options);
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
      const targets = await selectByKeys(target, rel.foreignKey, ids, options);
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

/** The rows of `model` whose `column` is one of `keys`, in as few statements as possible. */
async function selectByKeys(model, column, keys, options) {
  const rows = [];
  for (let i = 0; i < keys.length; i += MAX_PARAMS) {
    const part = keys.slice(i, i + MAX_PARAMS);
    const found = await model.select().where({ [column]: { in: part } }).options(options).all();
    for (const row of found) {
      rows.push(row);
    }
  }
  return rows;
}

/** {@link attachRelation} for `belongsToMany`: one query for the links, one for their targets. */
async function attachThrough(rel, name, rows, options) {
  const links = await selectByKeys(rel.through, rel.foreignKey, distinctKeys(rows, rel.localKey), options);
  const targets = await selectByKeys(rel.target, rel.targetKey, distinctKeys(links, rel.otherKey), options);
  const byKey = new Map(targets.map((target) => [keyStr(target[rel.targetKey]), target]));
  const groups = new Map();
  for (const link of links) {
    const target = byKey.get(keyStr(link[rel.otherKey]));
    if (target) {
      const key = keyStr(link[rel.foreignKey]);
      // A set, as a link table without a unique key may hold a link twice.
      groups.set(key, (groups.get(key) || new Set()).add(target));
    }
  }
  for (const row of rows) {
    row[name] = [...(groups.get(keyStr(row[rel.localKey])) || [])];
  }
}

/** The limits of a statement, as the driver takes them. */
function statementOptions({ timeout, signal } = {}) {
  return { timeout, signal };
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
    this._joinedTables = [];
    this._groupBy = [];
    this._having = [];
    this._setOps = [];
    this._include = [];
    this._lock = '';
    this._options = {};
  }

  /** Keep the rows matching this condition map; a further call narrows the result (`AND`). */
  where(eq) {
    this._where = addWhere(this._where, eq);
    return this;
  }

  /**
   * Restrict the projection to these columns (default `*`). Accepts column names as varargs or an
   * array; each is quoted as an identifier. With `.join()`, name a column both tables have as
   * `'table.column'`, and rename one of two columns of the same name with an object:
   * `.columns('pet.name', { owner: 'account.name' })`.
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
   * `table` is a table name, or a model, which brings its schema along.
   * For declared model relationships prefer `.include()` (N+1-free), which is the ergonomic path.
   */
  join(table, on) {
    return this._join('INNER', table, ` ON ${on}`);
  }

  /** Add a `LEFT JOIN <table> ON <on>` (see {@link join} for the `on` form). */
  leftJoin(table, on) {
    return this._join('LEFT', table, ` ON ${on}`);
  }

  /** Add a `RIGHT JOIN <table> ON <on>` (see {@link join} for the `on` form). */
  rightJoin(table, on) {
    return this._join('RIGHT', table, ` ON ${on}`);
  }

  /** Add a `FULL JOIN <table> ON <on>` (see {@link join} for the `on` form). */
  fullJoin(table, on) {
    return this._join('FULL', table, ` ON ${on}`);
  }

  /** Add a `CROSS JOIN <table>` (cartesian product; no `ON` clause). */
  crossJoin(table) {
    return this._join('CROSS', table, '');
  }

  _join(kind, table, on) {
    const isModel = table instanceof Model;
    this._joins.push(`${kind} JOIN ${isModel ? table._tableSql() : quoteIdent(table)}${on}`);
    this._joinedTables.push(isModel ? table.table : String(table));
    return this;
  }

  _quoteColumn(name) {
    return this.model._quoteColumn(name, this._joinedTables);
  }

  /** The name a selected column has in the result. */
  _resultName(name) {
    return this.model._splitColumn(name, this._joinedTables).column;
  }

  /** The projection of `.columns()` as `{ name, sql, plain }`, `name` being the result key. */
  _projection() {
    return this._columns.flatMap((entry) => {
      if (typeof entry === 'object' && entry !== null) {
        return Object.entries(entry).map(([name, column]) => ({
          name,
          sql: `${this._quoteColumn(column)} AS ${quoteIdent(name)}`,
          plain: false,
        }));
      }
      const name = this._resultName(entry);
      return [{ name, sql: this._quoteColumn(entry), plain: name === String(entry) }];
    });
  }

  /** Rows are keyed by column name, so of two columns with one name the first would get lost. */
  _checkProjection() {
    if (!this._columns || this._rawColumns) {
      return;
    }
    const seen = new Map();
    for (const { name, plain } of this._projection()) {
      if (seen.has(name) && !(plain && seen.get(name))) {
        throw new Error(
          `nusadb-orm: two selected columns are named '${name}'; rename one, as in columns({ other: 'table.${name}' })`
        );
      }
      seen.set(name, plain);
    }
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

  /**
   * Lock the selected rows until the transaction ends (`FOR UPDATE`), so that no other transaction
   * changes or locks them. It does not wait: a row another transaction has locked fails the query with
   * the code `40001`, or `55P03` with `noWait`; `skipLocked` leaves such rows out. Only in a
   * transaction, and on a query of one table without grouping or set operations.
   */
  forUpdate(options) {
    return this._lockRows('UPDATE', options);
  }

  /** Like {@link forUpdate}, but other transactions may lock the rows with `forShare()` too. */
  forShare(options) {
    return this._lockRows('SHARE', options);
  }

  _lockRows(strength, { skipLocked = false, noWait = false } = {}) {
    if (skipLocked && noWait) {
      throw new Error('nusadb-orm: skipLocked and noWait exclude each other');
    }
    this._lock = ` FOR ${strength}${skipLocked ? ' SKIP LOCKED' : ''}${noWait ? ' NOWAIT' : ''}`;
    return this;
  }

  /**
   * Limit the statements of this query: `timeout` in milliseconds for each, and an AbortSignal as
   * `signal`. Past a limit the statement is cancelled on the server and the query rejects.
   */
  options(options) {
    this._options = statementOptions(options);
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
    let sql = ` FROM ${this.model._tableSql()}`;
    for (const j of this._joins) {
      sql += ` ${j}`;
    }
    sql += buildWhere(this._where, params, (name) => this._quoteColumn(name));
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
      cols = (this._rawColumns ? this._columns : this._projection().map((c) => c.sql)).join(', ');
    }
    let sql = `SELECT ${this._distinct ? 'DISTINCT ' : ''}${cols}`;
    sql += this._fromAndWhere(params);
    if (this._groupBy.length) {
      sql += ` GROUP BY ${this._groupBy.map((c) => this._quoteColumn(c)).join(', ')}`;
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
        other._setOps.length ||
        other._order.length ||
        other._limit != null ||
        other._offset != null ||
        other._lock;
      sql += ` ${op} ${ownClauses ? `(${other._buildQuery(params)})` : other._buildCore(params)}`;
    }
    return sql;
  }

  /** The whole query: {@link _buildCombined} with `ORDER BY` / `LIMIT` / `OFFSET` / `FOR UPDATE`. */
  _buildQuery(params) {
    let sql = this._buildCombined(params);
    if (this._order.length) {
      const order = this._order.map(([c, d]) => `${this._quoteColumn(c)} ${d}`).join(', ');
      sql += ` ORDER BY ${order}`;
    }
    if (this._limit != null) {
      // NusaDB requires a constant LIMIT/OFFSET: inline the integers (they are not user data).
      sql += ` LIMIT ${Number(this._limit)}`;
    }
    if (this._offset != null) {
      sql += ` OFFSET ${Number(this._offset)}`;
    }
    return sql + this._lock;
  }

  /** Refuse a query that would not do what it says. */
  _check() {
    this._checkProjection();
    if (this._lock && this.model.orm._scope().depth === 0) {
      throw new Error('nusadb-orm: a row lock ends with its transaction, so it needs one; use transaction()');
    }
  }

  async all() {
    this._check();
    const params = [];
    const sql = this._buildQuery(params);
    const res = await this.model.orm.raw(sql, params, this._options);
    const objs = rowsToObjects(res, this.model);
    for (const name of this._include) {
      const rel = this.model.relations[name];
      if (!rel) {
        throw new Error(`unknown relation '${name}' on model '${this.model.table}'`);
      }
      await attachRelation(rel, name, objs, this._options);
    }
    return objs;
  }

  /**
   * Iterate over the rows without holding them all in memory: `for await (const row of query.stream())`.
   * `batchSize` rows (1000 by default) are fetched at a time. The connection runs nothing else until
   * the loop ends, so outside of a transaction use an `Orm` on a pool, where the stream has its own.
   */
  async *stream({ batchSize } = {}) {
    this._check();
    if (this._include.length) {
      throw new Error('nusadb-orm: stream() does not load relations; use loadRelated() on batches of rows');
    }
    if (this._options.timeout) {
      throw new Error('nusadb-orm: a stream has no timeout; use a signal');
    }
    const params = [];
    const sql = this._buildQuery(params);
    yield* this.model.orm._stream(sql, params, batchSize, this._options.signal);
  }

  async first() {
    this._limit = 1;
    const rows = await this.all();
    return rows.length ? rows[0] : null;
  }

  /**
   * Run `SELECT <fn>(<column>) FROM ...` (`*` without a column) over the rows of this query and return the first cell.
   * `orderBy`/`limit`/`offset` do not count: a page and its total come from the same builder.
   */
  async _aggregate(fn, column) {
    const params = [];
    let from;
    let argument = column === undefined ? '*' : this._quoteColumn(column);
    if (this._distinct || this._groupBy.length || this._having.length || this._setOps.length) {
      if (column !== undefined) {
        argument = quoteIdent(this._resultName(column));
      }
      // These decide which rows there are, so aggregate over the query instead of the table.
      const query = Object.create(this);
      if (!this._columns && this._groupBy.length) {
        query._columns = this._groupBy;
      }
      from = ` FROM (${query._buildCombined(params)}) AS selected`;
    } else {
      from = this._fromAndWhere(params);
    }
    const sql = `SELECT ${fn}(${argument})${from}`;
    const res = await this.model.orm.raw(sql, params, this._options);
    if (!res.rows.length) {
      return { cell: null, type: null };
    }
    return { cell: res.rows[0][0], type: res.columnTypes && res.columnTypes[0] };
  }

  /** Count the rows of this query, without its `limit`/`offset`. Returns a JS number. */
  async count() {
    const { cell } = await this._aggregate('count');
    return cell == null ? 0 : Number(cell);
  }

  /**
   * Sum of `column`, or `null` when there are no rows. It is a number when a number holds it
   * exactly; a larger whole sum is a BigInt and a longer decimal one its text.
   */
  async sum(column) {
    const { cell } = await this._aggregate('sum', column);
    return cell == null ? null : decodeSum(cell);
  }

  /** Arithmetic mean of `column` as the nearest number, or `null` when there are no rows. */
  async avg(column) {
    const { cell } = await this._aggregate('avg', column);
    return cell == null ? null : Number(cell);
  }

  /** Minimum of `column` (typed by the server's column type), or `null` when there are no rows. */
  async min(column) {
    const { cell, type } = await this._aggregate('min', column);
    return cell == null ? null : decodeCell(cell, type);
  }

  /** Maximum of `column` (typed by the server's column type), or `null` when there are no rows. */
  async max(column) {
    const { cell, type } = await this._aggregate('max', column);
    return cell == null ? null : decodeCell(cell, type);
  }
}

/** Base for the write builders: awaitable (thenable) so `await Model.insert(...)` runs the query. */
class Writable {
  /** Limit each statement: `timeout` in milliseconds, and an AbortSignal as `signal`. */
  options(options) {
    this._options = statementOptions(options);
    return this;
  }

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
    const clause = buildWhere(this._where, params, (name) => this.model._quoteColumn(name));
    if (!clause && !this._all) {
      throw new Error(
        `nusadb-orm: this would change every row of '${this.model.table}'; add a where() condition, or all() if that is meant`
      );
    }
    return clause;
  }
}

/** Inserts `rows` in as few statements as possible, all of them or none. */
class InsertManyBuilder extends Writable {
  constructor(model, rows, conflict = null) {
    super();
    this.model = model;
    this.rows = rows;
    this.conflict = conflict;
  }

  async _run() {
    if (!Array.isArray(this.rows)) {
      throw new TypeError('nusadb-orm: the rows to insert have to be an array');
    }
    const columns = [...new Set(this.rows.flatMap((row) => Object.keys(row)))];
    const onConflict = this.conflict && this.rows.length ? this._onConflict(columns) : '';
    // A row without any column takes a statement of its own (`DEFAULT VALUES`).
    const size = columns.length ? Math.max(1, Math.floor(MAX_PARAMS / columns.length)) : 1;
    const chunks = [];
    for (let i = 0; i < this.rows.length; i += size) {
      chunks.push(this.rows.slice(i, i + size));
    }
    const insertAll = async (orm) => {
      const inserted = [];
      for (const chunk of chunks) {
        const params = [];
        const statement = this._statement(chunk, columns, params);
        const res = await orm.raw(`${statement}${onConflict} RETURNING *`, params, this._options);
        for (const row of rowsToObjects(res, this.model)) {
          inserted.push(row);
        }
      }
      return inserted;
    };
    return chunks.length > 1 ? this.model.orm.transaction(insertAll) : insertAll(this.model.orm);
  }

  _statement(rows, columns, params) {
    const into = `INSERT INTO ${this.model._tableSql()}`;
    if (!columns.length) {
      return `${into} DEFAULT VALUES`;
    }
    const values = rows.map((row) => {
      const cells = columns.map((c) => {
        // A column only other rows have keeps its default here.
        if (!Object.prototype.hasOwnProperty.call(row, c)) {
          return 'DEFAULT';
        }
        params.push(row[c]);
        return `$${params.length}`;
      });
      return `(${cells.join(', ')})`;
    });
    return `${into} (${columns.map(quoteIdent).join(', ')}) VALUES ${values.join(', ')}`;
  }

  /** The `ON CONFLICT` clause of an upsert; `columns` are those the rows have. */
  _onConflict(columns) {
    const on = this.conflict.on === undefined ? this.model._primaryKey() : [this.conflict.on].flat();
    const update =
      this.conflict.update === undefined
        ? columns.filter((c) => !on.includes(c))
        : [this.conflict.update].flat();
    if (!on.length) {
      throw new Error(
        `nusadb-orm: upsert on '${this.model.table}' needs { on: [columns] }, as the model declares no primary key`
      );
    }
    const absent = [...on, ...update].find((c) => !columns.includes(c));
    if (absent !== undefined) {
      throw new Error(`nusadb-orm: the upsert uses the column '${absent}', which the data does not have`);
    }
    // A column left out of a row would overwrite the stored value with the column's default.
    if (this.rows.some((row) => Object.keys(row).length !== columns.length)) {
      throw new Error('nusadb-orm: the rows of an upsert have to have the same columns');
    }
    const target = ` ON CONFLICT (${on.map(quoteIdent).join(', ')})`;
    if (!update.length) {
      return `${target} DO NOTHING`;
    }
    const sets = update.map((c) => `${quoteIdent(c)} = excluded.${quoteIdent(c)}`);
    return `${target} DO UPDATE SET ${sets.join(', ')}`;
  }
}

/** Inserts one row and resolves to it, or to `null` when an upsert left the stored row as it is. */
class InsertBuilder extends InsertManyBuilder {
  constructor(model, data, conflict) {
    super(model, [data], conflict);
  }

  async _run() {
    const rows = await super._run();
    return rows.length ? rows[0] : null;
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
    let sql = `UPDATE ${this.model._tableSql()} SET ${sets.join(', ')}`;
    sql += this._buildFilter(params);
    sql += ' RETURNING *';
    const res = await this.model.orm.raw(sql, params, this._options);
    return rowsToObjects(res, this.model);
  }
}

class DeleteBuilder extends FilteredWrite {
  async _run() {
    const params = [];
    let sql = `DELETE FROM ${this.model._tableSql()}`;
    sql += this._buildFilter(params);
    sql += ' RETURNING *';
    const res = await this.model.orm.raw(sql, params, this._options);
    return rowsToObjects(res, this.model);
  }
}

/** A table mapping: its name plus a `{ column: type }` map used as a decode fallback. */
class Model {
  constructor(orm, table, columns, options = {}) {
    this.orm = orm;
    this.table = table;
    this.schema = options.schema || null;
    this.columns = columns || {};
    this.unique = options.unique || [];
    this.indexes = options.indexes || [];
    this.relations = {};
  }

  _tableSql() {
    return quoteTable(this.table, this.schema);
  }

  /** Split `table.column`, unless the model has a column of that very name. */
  _splitColumn(name, joinedTables = []) {
    return Object.prototype.hasOwnProperty.call(this.columns, name)
      ? { column: String(name) }
      : splitColumn(name, [this.table, ...joinedTables]);
  }

  _quoteColumn(name, joinedTables) {
    const { table, column } = this._splitColumn(name, joinedTables);
    return table === undefined ? quoteIdent(column) : `${quoteIdent(table)}.${quoteIdent(column)}`;
  }

  /** The declared columns as `[name, spec]`, a bare type name turned into a spec. */
  _specs() {
    return Object.entries(this.columns).map(([name, raw]) => [
      name,
      typeof raw === 'string' ? { type: raw } : raw,
    ]);
  }

  _primaryKey() {
    return this._specs()
      .filter(([, spec]) => spec.primaryKey)
      .map(([name]) => name);
  }

  /**
   * The declared indexes as `{ name, columns, unique }`. An index name is unique in the whole
   * database, so the default one holds the schema and the table.
   */
  _indexes() {
    const single = this._specs()
      .filter(([, spec]) => spec.index)
      .map(([name]) => ({ columns: [name] }));
    return [...single, ...this.indexes].map(({ name, columns, unique = false }) => ({
      name:
        name ||
        [this.schema, this.table, ...columns, unique ? 'key' : 'idx'].filter(Boolean).join('_'),
      columns,
      unique,
    }));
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
   * Declare a `belongsToMany` relation: many rows of this model go with many of `target`, linked by the
   * table `through` (a name or a model). Its `foreignKey` references this model's `localKey`, and its
   * `otherKey` the target's `targetKey` (both default to `'id'`). The loaded value is an array.
   */
  belongsToMany(name, target, opts = {}) {
    if (!opts.through || !opts.foreignKey || !opts.otherKey) {
      throw new Error(`belongsToMany('${name}') requires { through, foreignKey, otherKey }`);
    }
    this.relations[name] = {
      kind: 'belongsToMany',
      target,
      through: opts.through instanceof Model ? opts.through : new Model(this.orm, opts.through),
      foreignKey: opts.foreignKey,
      otherKey: opts.otherKey,
      localKey: opts.localKey || 'id',
      targetKey: opts.targetKey || 'id',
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
    await attachRelation(rel, name, rows);
    return rowsOrRow;
  }

  /** The `CREATE TABLE` SQL for this model's columns (see {@link createTable}). */
  createTableSql(options = {}) {
    const defs = this._specs().map(([name, spec]) =>
      columnSql(name, spec, spec.notNull || spec.primaryKey)
    );
    const pks = this._primaryKey();
    if (pks.length) {
      defs.push(`PRIMARY KEY (${pks.map(quoteIdent).join(', ')})`);
    }
    for (const columns of this.unique) {
      defs.push(`UNIQUE (${columns.map(quoteIdent).join(', ')})`);
    }
    const ifNotExists = options.ifNotExists ? 'IF NOT EXISTS ' : '';
    return `CREATE TABLE ${ifNotExists}${this._tableSql()} (${defs.join(', ')})`;
  }

  /** The `CREATE INDEX` statements for this model's indexes, which {@link createTable} runs too. */
  createIndexSql(options = {}) {
    return this._indexes().map(({ name, columns, unique }) => {
      const ifNotExists = options.ifNotExists ? 'IF NOT EXISTS ' : '';
      const on = `${this._tableSql()} (${columns.map(quoteIdent).join(', ')})`;
      return `CREATE ${unique ? 'UNIQUE ' : ''}INDEX ${ifNotExists}${quoteIdent(name)} ON ${on}`;
    });
  }

  /**
   * Create the table from the model's column definitions, with its indexes. Each column is `'int'` or
   * `{ type, notNull, primaryKey, identity, default, unique, references, index }`; a `primaryKey` (or
   * `notNull`) column is `NOT NULL`, and the primary-key columns form a `PRIMARY KEY (...)`. Pass
   * `{ ifNotExists: true }` to skip what is present.
   */
  async createTable(options = {}) {
    const statements = [this.createTableSql(options), ...this.createIndexSql(options)];
    const runAll = async (orm) => {
      for (const statement of statements) {
        await orm.raw(statement);
      }
    };
    await (statements.length > 1 ? this.orm.transaction(runAll) : runAll(this.orm));
  }

  /**
   * Compare the model's declared columns against the live table via `information_schema` (NORM-v3,
   * R43-B.04). Returns `{ exists, missing, extra, mismatched, mismatchedNotNull, missingIndexes }`: `missing` are model columns absent
   * from the table (candidates for `ADD COLUMN`), `extra` are live columns not in the model,
   * `mismatched` are columns whose live `data_type` differs from the model's, `mismatchedNotNull` are
   * columns that are `NOT NULL` on one side only, and `missingIndexes` names the declared indexes the
   * table lacks. Only additive changes are ever generated automatically (see {@link migrationPlan});
   * the others are reported for a human to decide, since they can lose data or fail on stored rows.
   */
  async diffSchema() {
    // Without a schema, the table is the one its bare name finds: in the current schema or `public`.
    const res = await this.orm.raw(
      'SELECT column_name, data_type, is_nullable, table_schema, current_schema() ' +
        'FROM information_schema.columns ' +
        `WHERE table_name = ${quoteString(this.table)} ORDER BY ordinal_position`
    );
    const candidates = this.schema ? [this.schema] : [res.rows.length && res.rows[0][4], 'public'];
    const schema = candidates.find((name) => res.rows.some((row) => row[3] === name));
    const live = new Map();
    for (const row of res.rows.filter((r) => r[3] === schema)) {
      live.set(String(row[0]), {
        dataType: String(row[1]).toLowerCase(),
        nullable: String(row[2]).toUpperCase() === 'YES',
      });
    }
    const missing = [];
    const mismatched = [];
    const mismatchedNotNull = [];
    for (const [name, spec] of this._specs()) {
      const col = live.get(name);
      if (!col) {
        missing.push({ name, spec });
        continue;
      }
      if (col.dataType !== catalogType(spec.type)) {
        mismatched.push({ name, modelType: catalogType(spec.type), liveType: col.dataType });
      }
      if (col.nullable === isNotNull(spec)) {
        mismatchedNotNull.push({ name, modelNotNull: isNotNull(spec), liveNotNull: !col.nullable });
      }
    }
    const extra = [...live.keys()].filter(
      (name) => !Object.prototype.hasOwnProperty.call(this.columns, name)
    );
    let missingIndexes = this._indexes().map((index) => index.name);
    if (live.size && missingIndexes.length) {
      const found = await this.orm.raw(
        'SELECT index_name FROM information_schema.statistics ' +
          `WHERE table_schema = ${quoteString(schema)} AND table_name = ${quoteString(this.table)}`
      );
      const present = new Set(found.rows.map((row) => String(row[0])));
      missingIndexes = missingIndexes.filter((name) => !present.has(name));
    }
    return { exists: live.size > 0, missing, extra, mismatched, mismatchedNotNull, missingIndexes };
  }

  /**
   * Build the additive migration statements that bring the live table in line with the model
   * (NORM-v3, R43-B.04): a `CREATE TABLE` when the table is absent, otherwise an `ADD COLUMN` per
   * missing column; then a `CREATE INDEX` per missing index. A missing `NOT NULL` column without a
   * default is added **nullable** on an existing table (it would fail on a populated one); the
   * `relaxedNotNull` list names those so a follow-up backfill + constraint can be done deliberately.
   * `unsupported` names the missing identity columns, which cannot be added to an existing table.
   * Drops (`diff.extra`), type changes (`diff.mismatched`) and `NOT NULL` changes
   * (`diff.mismatchedNotNull`) are never emitted, and the other constraints and the defaults of columns
   * that exist are not compared. Returns `{ statements, diff, relaxedNotNull,
   * unsupported }`.
   */
  async migrationPlan() {
    const diff = await this.diffSchema();
    if (!diff.exists) {
      const statements = [this.createTableSql(), ...this.createIndexSql()];
      return { statements, diff, relaxedNotNull: [], unsupported: [] };
    }
    const statements = [];
    const relaxedNotNull = [];
    const unsupported = [];
    for (const { name, spec } of diff.missing) {
      if (spec.identity) {
        unsupported.push(name);
        continue;
      }
      const required = Boolean(spec.notNull || spec.primaryKey);
      const filled = spec.default !== undefined && spec.default !== null;
      if (required && !filled) {
        relaxedNotNull.push(name);
      }
      statements.push(
        `ALTER TABLE ${this._tableSql()} ADD COLUMN ${columnSql(name, spec, required && filled)}`
      );
    }
    const indexSql = this.createIndexSql();
    this._indexes().forEach((index, i) => {
      if (diff.missingIndexes.includes(index.name) && !index.columns.some((c) => unsupported.includes(c))) {
        statements.push(indexSql[i]);
      }
    });
    return { statements, diff, relaxedNotNull, unsupported };
  }

  /**
   * Apply the additive {@link migrationPlan} (create the table, or add missing columns and indexes)
   * and return it with `applied`, the statements that ran, in place of `statements`. A no-op (empty
   * `applied`) when the table already has the model's columns and indexes.
   */
  async syncSchema() {
    const { statements, ...plan } = await this.migrationPlan();
    for (const stmt of statements) {
      await this.orm.raw(stmt);
    }
    return { applied: statements, ...plan };
  }

  /** Drop the table. Pass `{ ifExists: true }` to make it a no-op when absent. */
  async dropTable(options = {}) {
    const ifExists = options.ifExists ? 'IF EXISTS ' : '';
    await this.orm.raw(`DROP TABLE ${ifExists}${this._tableSql()}`);
  }

  /** Insert one row; a column left out gets its default. */
  insert(data) {
    return new InsertBuilder(this, data);
  }

  /** Insert an array of rows, all of them or none, and return them in order. */
  insertMany(rows) {
    return new InsertManyBuilder(this, rows);
  }

  /**
   * Insert a row, or update the one that has the same key. `on` names the column(s) of the key, by
   * default the model's primary key; it needs a primary key or unique constraint. `update` names the
   * columns to overwrite, by default all others given; with `[]` a stored row is left as it is and the
   * result is `null`.
   */
  upsert(data, { on, update } = {}) {
    return new InsertBuilder(this, data, { on, update });
  }

  /** {@link upsert} for an array of rows with the same columns; returns the rows written. */
  upsertMany(rows, { on, update } = {}) {
    return new InsertManyBuilder(this, rows, { on, update });
  }

  update(data) {
    return new UpdateBuilder(this, data);
  }

  delete() {
    return new DeleteBuilder(this);
  }
}

/** The ORM, on one NusaDB connection or on a pool of them. */
class Orm {
  constructor(source) {
    this._source = source;
    this.pool = isPool(source) ? source : null;
  }

  /** Open a connection and return an `Orm` for it. */
  static async connect(options) {
    return new Orm(await connect(options));
  }

  /**
   * An `Orm` on a pool of connections, opened as they are needed: statements and transactions run at
   * the same time, each on a connection of its own. Takes the connection options and `maxSize`.
   */
  static pool(options) {
    return new Orm(new Pool(options));
  }

  /** The connection; of a pooled `Orm`, only its transactions have one. */
  get conn() {
    const scope = openScope(this._transaction, 'parent') || sourceScope(this._source);
    if (!scope.conn) {
      throw new Error('nusadb-orm: an Orm on a pool has no connection of its own; use raw() or transaction()');
    }
    return scope.conn;
  }

  /**
   * Define a model over a table. `columns` is an optional `{ name: type }` map, or `{ name: spec }` for
   * {@link Model#createTable}. `options`: the `schema` of the table, `unique` (lists of columns) and
   * `indexes` (`{ columns, unique, name }`).
   */
  model(table, columns, options) {
    return new Model(this, table, columns, options);
  }

  /**
   * Run a raw SQL statement (escape hatch); returns the driver result. While a transaction is open on
   * the connection, a statement from outside it waits for its end, so that it does not become part of
   * it; on a pool it takes another connection. `options` are those of the driver's `query()`, such as
   * `timeout` (milliseconds) and `signal` (an AbortSignal).
   */
  raw(text, params, options) {
    const { conn, last } = this._scope();
    if (!conn) {
      return this.pool.withConnection((own) => own.query(text, params, options));
    }
    const send = () => conn.query(text, params, options);
    return last ? last.then(send) : send();
  }

  /** The rows of a query as objects, read in batches; see {@link SelectBuilder#stream}. */
  async *_stream(text, params, batchSize, signal) {
    const scope = this._scope();
    const conn = scope.conn || (await this.pool.acquire());
    let rows;
    let cancelling;
    const cancel = () => {
      cancelling = conn.cancel().catch(() => {});
    };
    const checkSignal = () => {
      if (signal && signal.aborted) {
        // Node 16 does not give a reason.
        throw signal.reason === undefined
          ? Object.assign(new Error('nusadb-orm: the stream was aborted'), {
              name: 'AbortError',
              code: 'ABORT_ERR',
            })
          : signal.reason;
      }
    };
    try {
      if (scope.last) {
        await scope.last;
      }
      checkSignal();
      rows = conn.stream(text, params, { batchSize, rowMode: 'object' });
      scope.streams.add(rows);
      if (signal) {
        signal.addEventListener('abort', cancel);
      }
      for await (const row of rows) {
        checkSignal();
        yield row;
        checkSignal();
      }
    } catch (err) {
      checkSignal(); // rather than the server's answer to the cancel
      throw err;
    } finally {
      if (signal) {
        signal.removeEventListener('abort', cancel);
      }
      scope.streams.delete(rows);
      // A cancel still under way could hit the next statement of the connection.
      await cancelling;
      if (!scope.conn) {
        this.pool.release(conn);
      }
    }
  }

  /**
   * Run `work` inside a transaction: `BEGIN`, then `COMMIT` on success or `ROLLBACK` if `work`
   * throws (the error is re-raised). `work` receives an `Orm` bound to the transaction; what it
   * runs through this `Orm` and its models belongs to the transaction as well. `options`:
   * `isolation` (such as `'serializable'`) and `readOnly`.
   *
   * A transaction started inside `work` is a savepoint of it: it can fail on its own, and is undone
   * with the outer one, whose `options` hold for it. A transaction started elsewhere meanwhile gets
   * another connection of the pool, or waits for this one to end when there is only one connection.
   */
  transaction(work, options) {
    const scope = this._scope();
    if (!scope.conn) {
      return this.pool.withConnection((conn) => this._runTransaction(scope, conn, work, options));
    }
    const run = () => this._runTransaction(scope, scope.conn, work, options);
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

  /**
   * The scope a statement belongs to. That is the transaction this `Orm` is bound to, or the one the
   * calling code runs in; of both, the inner one if one is inside the other, else this `Orm`'s own.
   */
  _scope() {
    const bound = openScope(this._transaction, 'parent');
    const own = bound && bound.depth > 0 ? bound : null;
    let caller = openScope(callerScope.getStore(), 'outer');
    while (caller) {
      if (caller.source === this._source && (!own || isWithin(caller, own))) {
        return caller;
      }
      caller = openScope(caller.outer, 'outer');
    }
    return own || sourceScope(this._source);
  }

  async _runTransaction(parent, conn, work, options) {
    const nested = parent.depth > 0;
    const begin = beginSql(options);
    if (nested && begin !== 'BEGIN') {
      throw new Error(
        'nusadb-orm: isolation and readOnly are set by the outer transaction, not by one inside it'
      );
    }
    const savepoint = `orm_savepoint_${parent.depth}`;
    const scope = {
      source: this._source,
      conn,
      depth: parent.depth + 1,
      finished: false,
      last: null,
      streams: new Set(),
      parent,
      outer: openScope(callerScope.getStore(), 'outer'),
    };
    const tx = Object.create(this, { _transaction: { value: scope } });
    await conn.query(nested ? `SAVEPOINT ${savepoint}` : begin);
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
        // A stream that was not read to its end would keep the connection from ending the transaction.
        for (const rows of scope.streams) {
          await rows.return();
        }
        scope.finished = true;
      }
      // When a statement failed and `work` went on, the server refuses the RELEASE, and answers the
      // COMMIT with a rollback.
      const failed = nested
        ? await conn.query(`RELEASE SAVEPOINT ${savepoint}`).then(
            () => false,
            (err) => {
              if (err.code === '25P02') return true;
              throw err;
            }
          )
        : (await conn.query('COMMIT')).command === 'ROLLBACK';
      if (failed) {
        throw new Error('nusadb-orm: a statement of the transaction failed, so it was rolled back');
      }
      return result;
    } catch (err) {
      const undo = nested
        ? [`ROLLBACK TO SAVEPOINT ${savepoint}`, `RELEASE SAVEPOINT ${savepoint}`]
        : ['ROLLBACK'];
      for (const sql of undo) {
        await conn.query(sql).catch(() => {});
      }
      throw err;
    }
  }

  /** Close the connection, or the pool: its connections in use close when their work is done. */
  async close() {
    await this._source.close();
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

module.exports = { Orm, Model, Migrator, sql, quoteIdent, quoteString };
